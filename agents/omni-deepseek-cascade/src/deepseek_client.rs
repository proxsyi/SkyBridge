//! Provider-aware OpenAI-compatible (`/v1/chat/completions`) streaming CUA client.
//!
//! Supports DashScope (default), OpenAI, Gemini OpenAI-compat, OpenRouter (with HTTP 400
//! mandatory-reasoning fallback), DeepSeek Direct (`thinking: {type: disabled}`), and
//! Local/OpenAI-compatible servers (Ollama, LM Studio, vLLM — keyless supported).

use crate::config::{loggable_url, redact_endpoint_secrets, AgentServerConfig, SecretApiKey};
use crate::cua_client::{
    check_growth, model_send_error, CuaDeltaSink, CuaFrameInput, CuaStreamOutcome, CuaTurnTelemetry,
    InferenceWindow, RefusedRequestError, RetryableRequestError, MAX_REPLY_BYTES,
};
use crate::providers::ProviderId;
use anyhow::{Context, Result};
use futures_util::StreamExt;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// Vendor dialect for OpenAI-compatible Chat Completions requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenAiCompatVendor {
    DashScope,
    OpenAi,
    Gemini,
    OpenRouter,
    DeepSeek,
    Ollama,
    Generic,
}

impl OpenAiCompatVendor {
    pub fn from_provider(provider: ProviderId, endpoint_url: &str) -> Self {
        match provider {
            ProviderId::Dashscope => Self::DashScope,
            ProviderId::Openai => Self::OpenAi,
            ProviderId::Gemini => Self::Gemini,
            ProviderId::Openrouter => Self::OpenRouter,
            ProviderId::Deepseek => Self::DeepSeek,
            ProviderId::Local | ProviderId::OpenAiCompatible => {
                let lower = endpoint_url.to_ascii_lowercase();
                if lower.contains(":11434") || lower.contains("ollama") {
                    Self::Ollama
                } else {
                    Self::Generic
                }
            }
            ProviderId::Anthropic => Self::Generic,
        }
    }
}

/// The least reasoning OpenRouter offers for models that cannot turn it off, with room for it.
fn use_minimal_reasoning(body: &mut Value) {
    body["reasoning"] = json!({ "effort": "low", "exclude": true });
    body["max_tokens"] = json!(2560);
}

fn explicitly_requires_reasoning(body: &str) -> bool {
    let Ok(error) = serde_json::from_str::<Value>(body) else { return false };
    let Some(message) = error.pointer("/error/message").and_then(Value::as_str) else { return false };
    let message = message.trim().trim_end_matches('.');
    message.eq_ignore_ascii_case("reasoning is mandatory for this endpoint and cannot be disabled")
        || message.eq_ignore_ascii_case("reasoning is mandatory for this model")
        || message.eq_ignore_ascii_case("reasoning is mandatory")
}

/// Persistent connection-pooled streaming CUA client for OpenAI-compatible chat/vision endpoints.
#[derive(Clone)]
pub struct DeepSeekCuaClient {
    pub(crate) frame_floor: Option<crate::realtime_socket::FrameFloor>,
    http: reqwest::Client,
    endpoint_url: String,
    api_key: SecretApiKey,
    model: String,
    vendor: OpenAiCompatVendor,
    profile_reasoning_off: bool,
    /// Set while OpenRouter says the model cannot run without reasoning.
    reasoning_required: Arc<AtomicBool>,
    tools_unsupported: Arc<AtomicBool>,
}

impl DeepSeekCuaClient {
    pub fn new(config: &AgentServerConfig) -> Result<Self> {
        let vendor = OpenAiCompatVendor::from_provider(config.provider, config.cua_http_url());
        Self::with_vendor(
            config.cua_http_url().to_owned(),
            config.api_key().clone(),
            config.cua_model.clone(),
            vendor,
        )
    }

    pub fn with_params(
        endpoint_url: String,
        api_key: SecretApiKey,
        model: String,
    ) -> Result<Self> {
        Self::with_vendor(endpoint_url, api_key, model, OpenAiCompatVendor::DashScope)
    }

    pub fn with_vendor(
        endpoint_url: String,
        api_key: SecretApiKey,
        model: String,
        vendor: OpenAiCompatVendor,
    ) -> Result<Self> {
        let selected = std::env::var("SKY_BRIDGE_REASONING_OFF_ENDPOINT").ok();
        Self::with_profile_options(endpoint_url, api_key, model, vendor, selected.as_deref())
    }

    fn with_profile_options(
        endpoint_url: String,
        api_key: SecretApiKey,
        model: String,
        vendor: OpenAiCompatVendor,
        selected: Option<&str>,
    ) -> Result<Self> {
        let profile_reasoning_off = !endpoint_url.is_empty() && selected == Some(endpoint_url.as_str());
        let builder = reqwest::Client::builder();
        // Keep credentials for local profiles on the selected loopback connection.
        let builder = if endpoint_url.starts_with("http://127.0.0.1:") {
            builder.no_proxy()
        } else {
            builder
        };
        let http = builder
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(8)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            // A redirect would resend the screenshots to a server the user did not choose.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("failed to build rustls reqwest client for CUA")?;
        Ok(Self {
            frame_floor: None,
            http,
            endpoint_url,
            api_key,
            model,
            vendor,
            profile_reasoning_off,
            reasoning_required: Arc::default(),
            tools_unsupported: Arc::default(),
        })
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    fn redact(&self, text: &str) -> String {
        redact_endpoint_secrets(text, self.api_key.expose(), &self.endpoint_url)
    }

    pub fn vendor(&self) -> OpenAiCompatVendor {
        self.vendor
    }

    /// Map `Skydive.app` `session.reasoning_effort` (`"none" | "minimal" | "low" | "medium" | "high" | "xhigh"`)
    /// to DashScope's static `enable_thinking` flag (`false` by default; `true` for `"high"` / `"xhigh"`).
    pub fn reasoning_effort_enables_thinking(reasoning_effort: &str) -> bool {
        matches!(
            reasoning_effort.trim().to_ascii_lowercase().as_str(),
            "high" | "xhigh"
        )
    }

    /// Only explicit high effort requests thinking. Task text never changes the setting.
    pub fn select_adaptive_thinking(
        session_reasoning_effort: &str,
        _subgoal_text: &str,
        _is_post_action_verification: bool,
    ) -> bool {
        Self::reasoning_effort_enables_thinking(session_reasoning_effort)
    }

    /// Build the vendor-appropriate JSON request body (`stream: true`).
    pub fn build_request_body(&self, messages: Vec<Value>) -> Value {
        self.build_request_body_with_thinking(messages, false)
    }

    /// Build the vendor-appropriate JSON request body with explicit thinking control.
    pub fn build_request_body_with_thinking(
        &self,
        messages: Vec<Value>,
        enable_thinking: bool,
    ) -> Value {
        let supports_thinking = matches!(
            self.vendor,
            OpenAiCompatVendor::DashScope | OpenAiCompatVendor::DeepSeek
                | OpenAiCompatVendor::OpenRouter | OpenAiCompatVendor::Ollama
        );
        let max_tokens = if enable_thinking && supports_thinking { 2048 } else { 512 };
        let mut body = json!({
            "model": self.model,
            "messages": null,
            "stream": true,
            "temperature": 0.0,
            "max_tokens": max_tokens
        });
        // `json!` serializes interpolated values by reference, which would copy owned
        // screenshots. Fill the placeholder by move; its slot keeps the key order.
        body["messages"] = Value::Array(messages);
        match self.vendor {
            OpenAiCompatVendor::DashScope => {
                body["enable_thinking"] = json!(enable_thinking);
                body["stream_options"] = json!({ "include_usage": true });
            }
            OpenAiCompatVendor::DeepSeek => {
                body["thinking"] = json!({ "type": if enable_thinking { "enabled" } else { "disabled" } });
                body["stream_options"] = json!({ "include_usage": true });
            }
            OpenAiCompatVendor::OpenRouter => {
                body["reasoning"] = json!({ "enabled": enable_thinking });
                body["usage"] = json!({ "include": true });
                if !enable_thinking && self.reasoning_required.load(Ordering::Relaxed) {
                    use_minimal_reasoning(&mut body);
                }
            }
            OpenAiCompatVendor::Ollama => {
                body["think"] = json!(enable_thinking);
                if !enable_thinking {
                    body["reasoning_effort"] = json!("none");
                }
            }
            OpenAiCompatVendor::OpenAi | OpenAiCompatVendor::Gemini => {
                body["stream_options"] = json!({ "include_usage": true });
            }
            OpenAiCompatVendor::Generic if self.profile_reasoning_off && !enable_thinking => {
                body["model_options"] = json!({"reasoning": {"enabled": false}});
            }
            OpenAiCompatVendor::Generic => {}
        }
        body
    }

    /// Stream a single vision-action turn with default fast non-thinking mode.
    pub async fn stream_turn<S>(
        &self,
        turn_index: usize,
        frame: &CuaFrameInput,
        messages: Vec<Value>,
        cancel: CancellationToken,
        sink: &mut S,
    ) -> Result<CuaStreamOutcome>
    where
        S: CuaDeltaSink + ?Sized,
    {
        self.stream_turn_with_thinking(turn_index, frame, messages, false, cancel, sink)
            .await
    }

    /// Stream a single vision-action turn with explicit thinking control.
    pub async fn stream_turn_with_thinking<S>(
        &self,
        turn_index: usize,
        frame: &CuaFrameInput,
        messages: Vec<Value>,
        enable_thinking: bool,
        cancel: CancellationToken,
        sink: &mut S,
    ) -> Result<CuaStreamOutcome>
    where
        S: CuaDeltaSink + ?Sized,
    {
        let started_at = Instant::now();
        let mut telemetry = CuaTurnTelemetry {
            turn_index,
            width: frame.width,
            height: frame.height,
            capture_ntp_ms: frame.capture_ntp_ms,
            ..CuaTurnTelemetry::default()
        };

        let mut headers = HeaderMap::with_capacity(4);
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
        match self.vendor {
            OpenAiCompatVendor::DashScope => {
                headers.insert(
                    "x-dashscope-dataInspection",
                    HeaderValue::from_static("disable"),
                );
            }
            OpenAiCompatVendor::OpenRouter => {
                headers.insert("X-Title", HeaderValue::from_static("SkyBridge"));
            }
            _ => {}
        }
        if !self.api_key.is_empty() {
            let mut auth_val = HeaderValue::from_str(&format!("Bearer {}", self.api_key.expose()))
                .context("invalid characters in CUA API key header")?;
            auth_val.set_sensitive(true);
            headers.insert(AUTHORIZATION, auth_val);
        }

        let mut body = self.build_request_body_with_thinking(messages, enable_thinking);
        if sink.accepts_tools() && !self.tools_unsupported.load(Ordering::Relaxed) {
            body["tools"] = crate::hybrid::specs(false);
            body["parallel_tool_calls"] = json!(false);
        }
        let mut openrouter_reasoning_fallback_used = body["reasoning"]["effort"].is_string();
        let mut window = if self.vendor == OpenAiCompatVendor::Generic {
            InferenceWindow::interactive()
        } else {
            InferenceWindow::new()
        };
        let mut already_sent = false;
        let response = loop {
            let request = self
                .http
                .post(&self.endpoint_url)
                .headers(headers.clone())
                .json(&body);
            crate::cua_client::admit_http_frame(&self.frame_floor, frame.capture_ntp_ms, already_sent)?;
            already_sent = true;
            let send_fut = request.send();

            let send_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    telemetry.total_ms = elapsed_ms(started_at);
                    return Ok(CuaStreamOutcome::Cancelled {
                        partial_content: String::new(),
                        telemetry,
                    });
                }
                res = window.wait(send_fut) => res?,
            };

            let resp = send_res.map_err(|err| {
                model_send_error(err, |detail| {
                    let scrubbed = self.redact(detail);
                    format!("CUA HTTP request to {} failed: {scrubbed}", loggable_url(&self.endpoint_url))
                })
            })?;
            let status = resp.status();
            if openrouter_reasoning_fallback_used && !enable_thinking {
                // Remember it only while the server accepts it, in case the 400 meant something else.
                self.reasoning_required
                    .store(status.as_u16() != 400, Ordering::Relaxed);
            }
            if status.is_success() {
                break resp;
            }
            let Some(err_body) = crate::cua_client::read_error_body(resp, &cancel, &window).await? else {
                telemetry.total_ms = elapsed_ms(started_at);
                return Ok(CuaStreamOutcome::Cancelled {
                    partial_content: String::new(),
                    telemetry,
                });
            };

            crate::cua_client::check_quota(&err_body)?;
            // Only a definite parameter rejection may downgrade this endpoint.
            if matches!(status.as_u16(), 400 | 422) && body.get("tools").is_some() {
                let lower = err_body.to_ascii_lowercase();
                if lower.contains("parallel_tool_calls") && body.get("parallel_tool_calls").is_some() {
                    body.as_object_mut().unwrap().remove("parallel_tool_calls");
                    continue;
                }
                if lower.contains("tool")
                    && [
                        "unsupported",
                        "not supported",
                        "does not support",
                        "not allowed",
                        "unknown parameter",
                        "unrecognized",
                    ]
                    .iter()
                    .any(|s| lower.contains(s))
                {
                    self.tools_unsupported.store(true, Ordering::Relaxed);
                    let fields = body.as_object_mut().unwrap();
                    fields.remove("tools");
                    fields.remove("parallel_tool_calls");
                    if !body["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|m| m["role"] == "tool")
                    {
                        continue;
                    }
                }
            }
            // OpenRouter quirk (from freefall): some models reject `reasoning: {enabled: false}`
            // with HTTP 400 "reasoning is mandatory". Retry once with minimal reasoning + headroom.
            if self.vendor == OpenAiCompatVendor::OpenRouter
                && status.as_u16() == 400
                && !openrouter_reasoning_fallback_used
                && err_body.to_ascii_lowercase().contains("reasoning")
            {
                // A retired observation can prevent the retry. Keep a definitive
                // rejection for the next fresh turn, not a generic parameter error.
                if !enable_thinking && explicitly_requires_reasoning(&err_body) {
                    self.reasoning_required.store(true, Ordering::Relaxed);
                }
                openrouter_reasoning_fallback_used = true;
                use_minimal_reasoning(&mut body);
                warn!(
                    turn = turn_index,
                    model = %self.model,
                    "OpenRouter model requires reasoning; retrying with effort=low, exclude=true"
                );
                continue;
            }

            let error = format!(
                "CUA HTTP {} error: {}",
                status.as_u16(),
                self.redact(&err_body)
            );
            if matches!(status.as_u16(), 408 | 429) || status.is_server_error() {
                return Err(RetryableRequestError(error).into());
            }
            return Err(RefusedRequestError(error).into());
        };

        // Use the shape actually accepted, including a text-only compatibility retry.
        let mut delivery = HttpDelivery {
            sink,
            tools: body.get("tools").is_some(),
            function_reply: false,
        };
        let mut byte_stream = response.bytes_stream();
        let mut sse_decoder = crate::cua_client::SseDecoder::default();
        let mut json_buffer = Vec::<u8>::new();
        let mut accumulated = String::with_capacity(256);
        let mut saw_done = false;
        let mut saw_finish_reason = false;
        // Some servers ignore `stream` and send one JSON object. An event never starts with `{`.
        let mut json_reply = None;

        while !saw_done {
            let next_chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    telemetry.total_ms = elapsed_ms(started_at);
                    return Ok(CuaStreamOutcome::Cancelled {
                        partial_content: accumulated,
                        telemetry,
                    });
                }
                item = window.wait(byte_stream.next()) => item?,
            };

            let chunk = next_chunk.transpose().map_err(|err| {
                let scrubbed = self.redact(&err.without_url().to_string());
                anyhow::anyhow!("CUA SSE stream read error: {scrubbed}")
            })?;
            if let Some(bytes) = &chunk {
                if json_reply.is_none() {
                    json_reply = bytes.iter().find(|b| !b.is_ascii_whitespace()).map(|&b| b == b'{');
                }
                if json_reply == Some(true) {
                    check_growth(json_buffer.len(), bytes.len(), MAX_REPLY_BYTES)?;
                    json_buffer.extend_from_slice(bytes);
                    continue;
                }
            } else if json_reply == Some(true) {
                break;
            }

            // At clean EOF, finish a trailing line and event even without a final blank line.
            // A read failure or cancellation never takes this path.
            for &byte in chunk.as_deref().unwrap_or(b"\r\r") {
                let Some(data_str) = sse_decoder.push(byte)? else {
                    continue;
                };
                if cancel.is_cancelled() {
                    telemetry.total_ms = elapsed_ms(started_at);
                    return Ok(CuaStreamOutcome::Cancelled {
                        partial_content: accumulated,
                        telemetry,
                    });
                }
                window.check()?;
                if data_str == "[DONE]" {
                    saw_done = true;
                    break;
                }
                let before = accumulated.len();
                saw_finish_reason |= process_sse_json_payload(
                    data_str,
                    saw_finish_reason,
                    started_at,
                    &mut telemetry,
                    &mut accumulated,
                    &mut delivery,
                )
                .await
                .map_err(|err| {
                    anyhow::anyhow!("CUA SSE stream read error: {}", self.redact(&err.to_string()))
                })?;
                window.delivered(&accumulated[before..]);
            }
            if chunk.is_none() {
                break;
            }
        }

        if json_reply == Some(true) && !cancel.is_cancelled() {
            process_json_reply(
                &json_buffer,
                started_at,
                &mut telemetry,
                &mut accumulated,
                &mut delivery,
            )
            .await
            .map_err(|err| {
                anyhow::anyhow!("CUA JSON reply error: {}", self.redact(&err.to_string()))
            })?;
            // The object is whole, so the reply is too, even without a `finish_reason`.
            saw_finish_reason = true;
        }

        if cancel.is_cancelled() {
            telemetry.total_ms = elapsed_ms(started_at);
            return Ok(CuaStreamOutcome::Cancelled {
                partial_content: accumulated,
                telemetry,
            });
        }

        // Some compatible servers close after `finish_reason` without sending `[DONE]`.
        // With neither, the stream was cut short and must not flush a partial command.
        if !saw_done && !saw_finish_reason {
            anyhow::bail!("CUA SSE stream ended without a [DONE] terminator or finish_reason");
        }

        if delivery.tools {
            if telemetry.reply_cut_off {
                // Nothing was dispatched, including complete lines before the cutoff.
                // Do not put those commands into history as if they had run.
                accumulated.clear();
            } else if delivery.function_reply {
                anyhow::ensure!(accumulated.trim().is_empty(), "Mixed command and function reply");
            } else if !accumulated.is_empty() {
                delivery.sink.on_delta(&accumulated).await?;
            }
        }
        telemetry.total_ms = elapsed_ms(started_at);
        if telemetry.first_line_ms.is_none() && !accumulated.trim().is_empty() {
            telemetry.first_line_ms = Some(telemetry.total_ms);
        }

        debug!(
            turn = turn_index,
            vendor = ?self.vendor,
            ttft_ms = ?telemetry.ttft_ms,
            first_line_ms = ?telemetry.first_line_ms,
            total_ms = telemetry.total_ms,
            cached_tokens = telemetry.cached_tokens,
            prompt_tokens = telemetry.prompt_tokens,
            completion_tokens = telemetry.completion_tokens,
            reasoning_tokens = telemetry.reasoning_tokens,
            "CUA turn stream finished"
        );

        Ok(CuaStreamOutcome::Completed {
            raw_content: accumulated,
            telemetry,
        })
    }
}

/// A later SSE event can change the entire choice from text to a function call.
/// The parser already bounds and accumulates text, so defer only its delivery.
/// Tool fragments are inert until the orchestrator accepts the completed response.
struct HttpDelivery<'a, S: ?Sized> {
    sink: &'a mut S,
    tools: bool,
    function_reply: bool,
}

#[async_trait::async_trait]
impl<S: CuaDeltaSink + ?Sized> CuaDeltaSink for HttpDelivery<'_, S> {
    fn accepts_tools(&self) -> bool { self.tools }

    fn tool_delta(&mut self, calls: &Value, finish: Option<&str>) -> Result<()> {
        if self.tools {
            self.function_reply |= calls.as_array().is_some_and(|items| !items.is_empty())
                || finish == Some("tool_calls");
            self.sink.tool_delta(calls, finish)?;
        }
        Ok(())
    }

    async fn on_delta(&mut self, delta: &str) -> Result<()> {
        if !self.tools {
            self.sink.on_delta(delta).await?;
        }
        Ok(())
    }
}

async fn process_sse_json_payload<S>(
    data_str: &str,
    text_closed: bool,
    started_at: Instant,
    telemetry: &mut CuaTurnTelemetry,
    accumulated: &mut String,
    sink: &mut S,
) -> Result<bool>
where
    S: CuaDeltaSink + ?Sized,
{
    let payload: Value = serde_json::from_str(data_str)
        .with_context(|| "invalid JSON chunk in CUA SSE stream")?;
    let content = "/choices/0/delta/content";
    if text_closed && (!payload["choices"][0]["delta"]["tool_calls"].is_null() || payload.pointer(content).and_then(Value::as_str).is_some_and(|s| !s.is_empty())) {
        anyhow::bail!("content arrived after finish_reason");
    }
    process_payload(&payload, content, started_at, telemetry, accumulated, sink).await
}

/// Handles an ordinary completion, which holds the whole reply.
async fn process_json_reply<S>(
    body: &[u8],
    started_at: Instant,
    telemetry: &mut CuaTurnTelemetry,
    accumulated: &mut String,
    sink: &mut S,
) -> Result<()>
where
    S: CuaDeltaSink + ?Sized,
{
    let payload: Value = serde_json::from_slice(body).context("the reply is not valid JSON")?;
    let content = "/choices/0/message/content";
    process_payload(&payload, content, started_at, telemetry, accumulated, sink).await?;
    if !payload
        .pointer("/choices/0/message")
        .is_some_and(Value::is_object)
    {
        anyhow::bail!("the reply has no message");
    }
    Ok(())
}

/// Returns whether the payload says that the reply has ended.
async fn process_payload<S>(
    payload: &Value,
    content_path: &str,
    started_at: Instant,
    telemetry: &mut CuaTurnTelemetry,
    accumulated: &mut String,
    sink: &mut S,
) -> Result<bool>
where
    S: CuaDeltaSink + ?Sized,
{
    if crate::cua_client::exhausted(&payload["error"])
        || crate::cua_client::exhausted(&payload["choices"][0]["error"]) {
        anyhow::bail!(crate::cua_client::LIMIT);
    }
    // An error event is a failed turn even when the provider still sends `[DONE]`.
    // Some compatible servers include `"error": null` on healthy chunks.
    if let Some(error) = payload.get("error").filter(|error| !error.is_null()) {
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| error.to_string());
        anyhow::bail!("CUA provider error: {message}");
    }

    // A failed event can also carry complete command lines. Never forward those to the sink.
    if payload.get("type").and_then(Value::as_str) == Some("error") {
        anyhow::bail!("CUA provider returned an error event");
    }
    if payload
        .pointer("/choices/0/error")
        .is_some_and(|error| !error.is_null())
    {
        anyhow::bail!("CUA provider returned an error choice");
    }
    let choice = &payload["choices"][0];
    if !payload["refusal"].is_null()
        || !choice["refusal"].is_null()
        || [&choice["message"], &choice["delta"]]
            .iter()
            .any(|part| !part["error"].is_null() || !part["refusal"].is_null())
    {
        anyhow::bail!("CUA provider returned an error or refusal in the reply");
    }
    let finish_reason = payload
        .pointer("/choices/0/finish_reason")
        .and_then(Value::as_str)
        .filter(|reason| !reason.is_empty());
    if finish_reason == Some("error") {
        anyhow::bail!("CUA provider reported finish_reason=error");
    }

    let (part, other) = if content_path.contains("/delta/") {
        (&choice["delta"], &choice["message"])
    } else {
        (&choice["message"], &choice["delta"])
    };
    if !other["tool_calls"].is_null() || !other["function_call"].is_null()
        || !part["function_call"].is_null() || finish_reason == Some("function_call")
    {
        anyhow::bail!("Unexpected function envelope");
    }
    let calls = &part["tool_calls"];
    if !sink.accepts_tools() && (finish_reason == Some("tool_calls")
        || (!calls.is_null() && !calls.as_array().is_some_and(Vec::is_empty)))
    {
        anyhow::bail!("No live tool executor");
    }
    sink.tool_delta(calls, finish_reason)?;
    if let Some(usage) = payload.get("usage") {
        if let Some(pt) = usage.get("prompt_tokens").and_then(Value::as_u64) {
            telemetry.prompt_tokens = pt as u32;
        }
        if let Some(ct) = usage.get("completion_tokens").and_then(Value::as_u64) {
            telemetry.completion_tokens = ct as u32;
        }
        let cached = usage
            .pointer("/prompt_tokens_details/cached_tokens")
            .and_then(Value::as_u64)
            .or_else(|| usage.get("prompt_cache_hit_tokens").and_then(Value::as_u64));
        if let Some(c) = cached {
            telemetry.cached_tokens = c as u32;
            telemetry.cached_tokens_reported = true;
        }
        if let Some(img) = usage
            .pointer("/prompt_tokens_details/image_tokens")
            .and_then(Value::as_u64)
        {
            telemetry.image_tokens = u32::try_from(img).unwrap_or(u32::MAX);
            telemetry.image_tokens_reported = true;
        }
        if let Some(rt) = usage
            .pointer("/completion_tokens_details/reasoning_tokens")
            .and_then(Value::as_u64)
        {
            telemetry.reasoning_tokens = rt as u32;
        }
    }

    if let Some(content_delta) = payload.pointer(content_path).and_then(Value::as_str) {
        if !content_delta.is_empty() {
            check_growth(accumulated.len(), content_delta.len(), MAX_REPLY_BYTES)?;
            let now_ms = elapsed_ms(started_at);
            if telemetry.ttft_ms.is_none() {
                telemetry.ttft_ms = Some(now_ms);
            }
            telemetry.chunk_count += 1;
            accumulated.push_str(content_delta);
            if telemetry.first_line_ms.is_none() && content_delta.contains('\n') {
                telemetry.first_line_ms = Some(now_ms);
            }
            sink.on_delta(content_delta).await?;
        }
    }

    match finish_reason {
        Some(
            "length" | "content_filter" | "insufficient_system_resource" | "aborted" | "cancelled"
            | "incomplete",
        ) => {
            telemetry.reply_cut_off = true;
            Ok(true)
        }
        reason => Ok(reason.is_some()),
    }
}

fn elapsed_ms(started_at: Instant) -> f64 {
    started_at.elapsed().as_secs_f64() * 1_000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cua_client::FnDeltaSink;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn profile_reasoning_off_is_scoped_to_the_selected_http_endpoint() {
        let endpoint = "http://127.0.0.1:9/p/test/v1/chat/completions";
        let make = |selected| DeepSeekCuaClient::with_profile_options(
            endpoint.into(), Default::default(), "test".into(), OpenAiCompatVendor::Generic, selected,
        ).unwrap();
        let other = make(Some("http://127.0.0.1:9/p/other/v1/chat/completions"));
        assert!(other.build_request_body(Vec::new()).get("model_options").is_none());
        let client = make(Some(endpoint));
        let body = client.build_request_body(Vec::new());
        assert_eq!(body["model_options"], json!({"reasoning":{"enabled":false}}));
        assert!(client.build_request_body_with_thinking(Vec::new(), true).get("model_options").is_none());
    }

    #[test]
    fn vision_envelope_preserves_http_image_storage() {
        let client = DeepSeekCuaClient::with_vendor(
            "http://127.0.0.1:9/v1/chat/completions".into(),
            Default::default(),
            "local".into(),
            OpenAiCompatVendor::Generic,
        ).unwrap();
        let url = format!("data:image/jpeg;base64,{}", "AAAA".repeat(8192));
        let messages = vec![json!({"role":"user","content":[
            {"type":"image_url","image_url":{"url":url}}
        ]})];
        let expected = json!({"model":"local","messages":messages,"stream":true,
            "temperature":0.0,"max_tokens":512});
        let original = messages[0]["content"][0]["image_url"]["url"].as_str().unwrap().as_ptr();
        let body = client.build_request_body(messages);
        assert_eq!(body.to_string(), expected.to_string());
        assert_eq!(body["messages"][0]["content"][0]["image_url"]["url"].as_str().unwrap().as_ptr(), original);
    }

    #[test]
    fn request_body_respects_vendor_specific_thinking_controls() {
        let ds = DeepSeekCuaClient::with_params(
            "http://127.0.0.1:9/v1/chat/completions".into(),
            SecretApiKey::new("test_placeholder_key"),
            "deepseek-v4.1-flash-1214".into(),
        )
        .unwrap();
        let body = ds.build_request_body(vec![json!({"role": "user", "content": "hi"})]);
        assert_eq!(body.get("enable_thinking"), Some(&Value::Bool(false)));
        assert_eq!(body.get("stream"), Some(&Value::Bool(true)));
        assert_eq!(
            body.pointer("/stream_options/include_usage"),
            Some(&Value::Bool(true))
        );

        let openai = DeepSeekCuaClient::with_vendor(
            "https://api.openai.com/v1/chat/completions".into(),
            SecretApiKey::new("test_key"),
            "gpt-4o".into(),
            OpenAiCompatVendor::OpenAi,
        )
        .unwrap();
        let oai_body = openai.build_request_body(vec![json!({"role": "user", "content": "hi"})]);
        assert!(oai_body.get("enable_thinking").is_none());
        let high = openai.build_request_body_with_thinking(
            vec![json!({"role": "user", "content": "hi"})], true,
        );
        assert_eq!(high, oai_body, "unsupported controls must not raise the token budget");

        let deepseek_direct = DeepSeekCuaClient::with_vendor(
            "https://api.deepseek.com/chat/completions".into(),
            SecretApiKey::new("test_key"),
            "deepseek-flash".into(),
            OpenAiCompatVendor::DeepSeek,
        )
        .unwrap();
        let dsd_body =
            deepseek_direct.build_request_body(vec![json!({"role": "user", "content": "hi"})]);
        assert!(dsd_body.get("enable_thinking").is_none());
        assert_eq!(dsd_body.pointer("/thinking/type"), Some(&json!("disabled")));

        let or = DeepSeekCuaClient::with_vendor(
            "https://openrouter.ai/api/v1/chat/completions".into(),
            SecretApiKey::new("test_key"),
            "anthropic/claude-sonnet-4".into(),
            OpenAiCompatVendor::OpenRouter,
        )
        .unwrap();
        let or_body = or.build_request_body(vec![json!({"role": "user", "content": "hi"})]);
        assert_eq!(or_body.pointer("/reasoning/enabled"), Some(&json!(false)));
        assert_eq!(or_body.pointer("/usage/include"), Some(&json!(true)));

        let ollama = DeepSeekCuaClient::with_vendor(
            "http://127.0.0.1:11434/v1/chat/completions".into(),
            SecretApiKey::new(""),
            "qwen3-vl:4b-instruct".into(),
            OpenAiCompatVendor::Ollama,
        )
        .unwrap();
        let ol_body = ollama.build_request_body(vec![json!({"role": "user", "content": "hi"})]);
        assert_eq!(ol_body.get("think"), Some(&json!(false)));
        assert_eq!(ol_body.get("reasoning_effort"), Some(&json!("none")));
    }

    #[tokio::test]
    async fn streams_sse_chunks_immediately_and_extracts_cache_telemetry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 4096];
            let _ = socket.read(&mut req_buf).await.unwrap();

            let response_head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
            socket.write_all(response_head.as_bytes()).await.unwrap();

            let chunks = [
                "data: {\"choices\":[{\"delta\":{\"content\":\"move\"}}]}\n\n",
                "data: {\"choices\":[{\"delta\":{\"content\":\"467,162\\nclick\"}}]}\n\n",
                "data: {\"choices\":[{\"delta\":{\"content\":\" left\"}}],\"usage\":{\"prompt_tokens\":1923,\"completion_tokens\":8,\"prompt_tokens_details\":{\"cached_tokens\":1920,\"image_tokens\":407},\"completion_tokens_details\":{\"reasoning_tokens\":0}}}\n\n",
                "data: [DONE]\n\n",
            ];
            for c in chunks {
                socket.write_all(c.as_bytes()).await.unwrap();
                socket.flush().await.unwrap();
            }
        });

        let client = DeepSeekCuaClient::with_params(
            format!("http://{addr}/compatible-mode/v1/chat/completions"),
            SecretApiKey::new("test_placeholder_key"),
            "deepseek-v4.1-flash-1214".into(),
        )
        .unwrap();

        let frame = CuaFrameInput {
            width: 1056,
            height: 612,
            capture_ntp_ms: 4_006_332_000_100,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let mut received_deltas = Vec::new();
        let mut sink = FnDeltaSink(|delta: &str| {
            received_deltas.push(delta.to_owned());
            Ok(())
        });
        let outcome = client
            .stream_turn(
                1,
                &frame,
                vec![json!({"role": "user", "content": "click"})],
                CancellationToken::new(),
                &mut sink,
            )
            .await
            .unwrap();

        match outcome {
            CuaStreamOutcome::Completed {
                raw_content,
                telemetry,
            } => {
                assert_eq!(raw_content, "move467,162\nclick left");
                assert_eq!(received_deltas, vec!["move", "467,162\nclick", " left"]);
                assert_eq!(telemetry.prompt_tokens, 1923);
                assert_eq!(telemetry.cached_tokens, 1920);
                assert_eq!(telemetry.image_tokens, 407);
                assert!(telemetry.image_tokens_reported);
                assert_eq!(telemetry.completion_tokens, 8);
                assert_eq!(telemetry.reasoning_tokens, 0);
                assert!(telemetry.ttft_ms.is_some());
                assert!(telemetry.first_line_ms.is_some());
            }
            CuaStreamOutcome::Cancelled { .. } => panic!("unexpected cancellation"),
        }
    }

    async fn reject_mixed_http(body: &'static str) {
        #[derive(Default)]
        struct Executor {
            writes: usize,
            fragments: crate::hybrid::Fragments,
        }
        #[async_trait::async_trait]
        impl CuaDeltaSink for Executor {
            fn accepts_tools(&self) -> bool { true }
            fn tool_delta(&mut self, calls: &Value, finish: Option<&str>) -> Result<()> {
                self.fragments.push(calls, finish)
            }
            async fn on_delta(&mut self, _: &str) -> Result<()> {
                self.writes += 1;
                Ok(())
            }
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1/chat/completions", listener.local_addr().unwrap());
        let app = axum::Router::new().route("/v1/chat/completions", axum::routing::post(
            move |axum::Json(request): axum::Json<Value>| async move {
                assert_eq!(request["tools"][1]["function"]["name"], "look");
                body
            },
        ));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = DeepSeekCuaClient::with_vendor(
            endpoint, Default::default(), "fixture".into(), OpenAiCompatVendor::Generic,
        ).unwrap();
        let frame = CuaFrameInput {width: 1, height: 1, capture_ntp_ms: 1, jpeg_bytes: Vec::new()};
        let mut executor = Executor::default();
        let result = client.stream_turn(1, &frame, vec![json!({"role":"user","content":"fixture"})],
            CancellationToken::new(), &mut executor).await;
        server.abort();
        assert_eq!(executor.writes, 0, "mixed reply reached the command sink");
        assert!(result.unwrap_err().to_string().contains("Mixed command and function reply"));
    }

    #[tokio::test]
    async fn mixed_http_json_click_and_tool_never_write() {
        reject_mixed_http(r#"{"choices":[{"message":{"content":"click left\n","tool_calls":[{"id":"a","type":"function","function":{"name":"look","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#).await;
    }

    #[tokio::test]
    async fn mixed_http_sse_click_before_tool_never_writes() {
        reject_mixed_http(concat!(
            r#"data: {"choices":[{"delta":{"content":"click left\n"}}]}"#, "\n\n",
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","type":"function","function":{"name":"look","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
            "\n\ndata: [DONE]\n\n",
        )).await;
    }

    async fn run_sse_fixture(body: &'static str, cancel_on_delta: bool) -> Result<CuaStreamOutcome> {
        capture_sse_fixture(body, cancel_on_delta, &mut String::new()).await
    }

    async fn capture_sse_fixture(
        body: &'static str,
        cancel_on_delta: bool,
        sent: &mut String,
    ) -> Result<CuaStreamOutcome> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 8192];
            let _ = socket.read(&mut req_buf).await.unwrap();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let client = DeepSeekCuaClient::with_vendor(
            format!("http://{addr}/v1/chat/completions"),
            SecretApiKey::default(),
            "fixture".into(),
            OpenAiCompatVendor::Generic,
        )?;
        let frame = CuaFrameInput {
            width: 1056,
            height: 612,
            capture_ntp_ms: 1,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let cancel = CancellationToken::new();
        let on_delta = cancel.clone();
        let mut sink = FnDeltaSink(move |delta: &str| {
            sent.push_str(delta);
            if cancel_on_delta {
                on_delta.cancel();
            }
            Ok(())
        });
        let messages = vec![json!({"role": "user", "content": "click"})];
        client.stream_turn(1, &frame, messages, cancel, &mut sink).await
    }

    #[tokio::test]
    async fn classifies_stream_endings() {
        for body in [
            "data: {\"error\":null,\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: [DONE]",
            "data: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\n\n",
        ] {
            let outcome = run_sse_fixture(body, false).await.unwrap();
            assert!(matches!(outcome, CuaStreamOutcome::Completed { raw_content, .. } if raw_content == "a"));
        }
        for (body, expected) in [
            (
                "data: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":null}]}\n\n",
                "without a [DONE]",
            ),
            (
                "data: {\"error\":{\"message\":\"fixture failure\"}}\n\ndata: [DONE]\n\n",
                "fixture failure",
            ),
        ] {
            let Err(err) = run_sse_fixture(body, false).await else {
                panic!("invalid stream reported success");
            };
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    #[tokio::test]
    async fn classifies_stream_endings_rejects_late_commands() {
        let body = concat!(
            r#"data: {"choices":[{"delta":{"content":"press a\n"},"finish_reason":"stop"}]}"#,
            "\n\n",
            r#"data: {"choices":[{"delta":{"content":"press b\n"}}]}"#,
            "\n\ndata: [DONE]\n\n",
        );
        let mut sent = String::new();
        let result = capture_sse_fixture(body, false, &mut sent).await;
        assert_eq!(sent, "press a\n");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn late_sse_error_discards_the_entire_event() {
        let body = concat!(
            r#"data: {"choices":[{"delta":{"content":"press a\npress b\n"}}]}"#,
            "\r\nevent: error\r\n\r\n",
        );
        let mut sent = String::new();
        let err = capture_sse_fixture(body, false, &mut sent).await.unwrap_err();
        assert!(err.to_string().contains("SSE provider error event"), "{err}");
        assert_eq!(sent, "");
    }

    #[tokio::test]
    async fn rejected_chat_content_never_reaches_the_sink() {
        let mut outcomes = Vec::new();
        for (field, marker) in [("delta", "refusal"), ("message", "error")] {
            let payload = json!({"choices": [{(field): {"content": "press a\n", (marker): "private"}}]});
            let body = payload.to_string();
            let mut sent = String::new();
            let mut sink = FnDeltaSink(|delta: &str| {
                sent.push_str(delta);
                Ok(())
            });
            let mut telemetry = CuaTurnTelemetry::default();
            let mut accumulated = String::new();
            let start = Instant::now();
            let result = if field == "message" {
                process_json_reply(body.as_bytes(), start, &mut telemetry, &mut accumulated, &mut sink).await
            } else {
                process_sse_json_payload(&body, false, start, &mut telemetry, &mut accumulated, &mut sink)
                    .await.map(|_| ())
            };
            outcomes.push((result.is_err_and(|e| !e.to_string().contains("private")), sent, accumulated));
        }
        assert_eq!(outcomes, vec![(true, String::new(), String::new()); 2]);
    }

    #[tokio::test]
    async fn image_usage_distinguishes_missing_from_zero() {
        let mut reported = Vec::new();
        for details in [json!({}), json!({"image_tokens": 0})] {
            let payload = json!({"choices": [], "usage": {"prompt_tokens_details": details}});
            let mut telemetry = CuaTurnTelemetry::default();
            let mut sink = FnDeltaSink(|_: &str| Ok(()));
            process_sse_json_payload(
                &payload.to_string(), false, Instant::now(), &mut telemetry,
                &mut String::new(), &mut sink,
            ).await.unwrap();
            assert_eq!(telemetry.image_tokens, 0);
            reported.push(serde_json::to_value(telemetry).unwrap()["image_tokens_reported"].clone());
        }
        assert_eq!(reported, [json!(false), json!(true)]);
    }

    #[tokio::test]
    async fn failed_replies_send_no_commands() {
        let content = "press a\npress b\n";
        for field in ["message", "delta"] {
            let payload = json!({"choices": [{(field): {"content": content}, "finish_reason": "error"}]});
            let body = payload.to_string();
            let mut sent = String::new();
            let mut sink = FnDeltaSink(|delta: &str| {
                sent.push_str(delta);
                Ok(())
            });
            let mut telemetry = CuaTurnTelemetry::default();
            let mut accumulated = String::new();
            let start = Instant::now();
            let err = if field == "message" {
                process_json_reply(body.as_bytes(), start, &mut telemetry, &mut accumulated, &mut sink)
                    .await
                    .unwrap_err()
            } else {
                process_sse_json_payload(&body, false, start, &mut telemetry, &mut accumulated, &mut sink)
                    .await
                    .unwrap_err()
            };
            assert!(err.to_string().contains("finish_reason=error"));
            assert!(sent.is_empty() && accumulated.is_empty(), "{field}");
        }
    }

    #[tokio::test]
    async fn reply_bound_rejects_openai_delta_before_delivery() {
        let held = 4 * 1024 * 1024 - 1;
        let mut accumulated = "a".repeat(held);
        let mut telemetry = CuaTurnTelemetry::default();
        let mut deliveries = 0;
        let mut sink = FnDeltaSink(|_: &str| {
            deliveries += 1;
            Ok(())
        });
        let result = process_sse_json_payload(
            r#"{"choices":[{"delta":{"content":"b\n"}}]}"#,
            false,
            Instant::now(),
            &mut telemetry,
            &mut accumulated,
            &mut sink,
        )
        .await;
        assert_eq!(deliveries, 0);
        assert_eq!(accumulated.len(), held);
        assert_eq!(result.unwrap_err().to_string(), "CUA provider response is too large");
    }

    #[tokio::test]
    async fn accepts_one_json_completion_instead_of_a_stream() {
        for (reason, cut_off) in [
            ("\"stop\"", false),
            ("\"length\"", true),
            ("\"incomplete\"", true),
            ("null", false),
        ] {
            let body = format!(
                "{{\n  \"choices\": [{{\n    \"message\": {{\"content\": \"press a\\npress b\"}},\n    \"finish_reason\": {reason}\n  }}],\n  \"usage\": {{\"prompt_tokens\": 9}}\n}}"
            );
            let outcome = run_sse_fixture(body.leak(), false).await.unwrap();
            let CuaStreamOutcome::Completed {
                raw_content,
                telemetry,
            } = outcome
            else {
                panic!("unexpected cancellation");
            };
            assert_eq!(raw_content, "press a\npress b");
            assert_eq!(telemetry.reply_cut_off, cut_off);
            assert_eq!(telemetry.prompt_tokens, 9);
        }
        for (body, expected) in [
            (
                r#"{"choices":[{"message":{"content":"press a\npress b\n"},"finish_reason":"error"}]}"#,
                "finish_reason=error",
            ),
            (
                r#"{"choices":[{"error":{"message":"fixture failure"}}]}"#,
                "error choice",
            ),
            (
                r#"{"error":{"message":"fixture failure"}}"#,
                "fixture failure",
            ),
            (
                r#"{"choices":[{"message":{"content":"pre"#,
                "not valid JSON",
            ),
            (r#"{"status":"ok"}"#, "no message"),
        ] {
            let err = run_sse_fixture(body, false).await.unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    #[tokio::test]
    async fn cancellation_stops_remaining_buffered_events() {
        let body = "data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\ndata: [DONE]\n\n";
        let outcome = run_sse_fixture(body, true).await.unwrap();
        assert!(matches!(outcome, CuaStreamOutcome::Cancelled { partial_content, .. } if partial_content == "a"));
    }

    #[test]
    fn reasoning_hint_requires_a_definitive_message() {
        assert!(!explicitly_requires_reasoning(
            r#"{"error":{"message":"unsupported reasoning parameter","detail":"reasoning is mandatory"}}"#,
        ));
        assert!(explicitly_requires_reasoning(
            r#"{"error":{"message":"Reasoning is mandatory."}}"#,
        ));
    }

    #[tokio::test]
    async fn openrouter_remembers_that_reasoning_is_mandatory() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attempts_server = attempts.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let n = attempts_server.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"}") {
                        if socket.read_buf(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
                    }
                    let request = String::from_utf8_lossy(&request);
                    if n == 2 {
                        let resp = "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if n == 4 || request.contains("\"enabled\":false") {
                        let body = "{\"error\":{\"message\":\"Reasoning is mandatory for this endpoint and cannot be disabled.\"}}";
                        let resp = format!(
                            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else {
                        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
                        let _ = socket.write_all(head.as_bytes()).await;
                        let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\ndata: [DONE]\n\n";
                        let _ = socket.write_all(sse.as_bytes()).await;
                    }
                    let _ = socket.flush().await;
                });
            }
        });

        let client = DeepSeekCuaClient::with_vendor(
            format!("http://{addr}/api/v1/chat/completions"),
            SecretApiKey::new("test_or_key"),
            "openai/o3".into(),
            OpenAiCompatVendor::OpenRouter,
        )
        .unwrap();

        let frame = CuaFrameInput {
            width: 1024,
            height: 640,
            capture_ntp_ms: 1000,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let mut outcomes = Vec::new();
        for _ in 0..4 {
            let before = attempts.load(Ordering::SeqCst);
            let mut sink = FnDeltaSink(|_delta: &str| Ok(()));
            let messages = vec![json!({"role": "user", "content": "verify"})];
            outcomes.push(
                client
                    .stream_turn(1, &frame, messages, CancellationToken::new(), &mut sink)
                    .await,
            );
            assert!(attempts.load(Ordering::SeqCst) - before <= 2);
        }
        // 400, then 429 for the changed request. The second turn starts with that request.
        // The third gets a 400 for it, so the fourth tries without reasoning first.
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 6);
        let failure = |turn: usize| outcomes[turn].as_ref().unwrap_err();
        assert!(failure(0).is::<RetryableRequestError>());
        assert!(failure(2).is::<RefusedRequestError>());
        for turn in [1, 3] {
            assert!(matches!(
                outcomes[turn].as_ref().unwrap(),
                CuaStreamOutcome::Completed { raw_content, .. } if raw_content == "finish\n"
            ));
        }

        // A fresh client gets the mandatory-reasoning rejection. Retire the picture
        // as soon as the server sees that POST. Do not resubmit it or resample it.
        let mut guarded = DeepSeekCuaClient::with_vendor(
            format!("http://{addr}/api/v1/chat/completions"),
            Default::default(), "fixture".into(), OpenAiCompatVendor::OpenRouter,
        ).unwrap();
        let seen = attempts.clone();
        guarded.frame_floor = Some(std::sync::Arc::new(move || {
            Some(if seen.load(Ordering::SeqCst) == 6 { 1000 } else { 1001 })
        }));
        let mut sink = FnDeltaSink(|_: &str| Ok(()));
        let messages = vec![json!({"role":"user", "content":"fixture"})];
        let error = guarded.stream_turn(1, &frame, messages, CancellationToken::new(), &mut sink)
            .await.unwrap_err();
        assert_eq!(attempts.load(Ordering::SeqCst), 7);
        assert_eq!(error.to_string(), "Screen frame retired before HTTP compatibility retry");
        assert!(!error.is::<crate::realtime_socket::RetiredFrame>());
        assert!(!error.is::<RetryableRequestError>());

        // A new task on the pooled client should need just one fresh POST.
        let fresh = CuaFrameInput { capture_ntp_ms: 1002, ..frame };
        let messages = vec![json!({"role":"user", "content":"next task"})];
        let outcome = guarded.clone().stream_turn(2, &fresh, messages, CancellationToken::new(), &mut sink)
            .await.unwrap();
        assert!(matches!(outcome, CuaStreamOutcome::Completed { .. }));
        assert_eq!(attempts.load(Ordering::SeqCst), 8);
    }
}
