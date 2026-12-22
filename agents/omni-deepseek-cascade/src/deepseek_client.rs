//! Provider-aware OpenAI-compatible (`/v1/chat/completions`) streaming CUA client.
//!
//! Supports DashScope (default), OpenAI, Gemini OpenAI-compat, OpenRouter (with HTTP 400
//! mandatory-reasoning fallback), DeepSeek Direct (`thinking: {type: disabled}`), and
//! Local/OpenAI-compatible servers (Ollama, LM Studio, vLLM — keyless supported).

use crate::config::{loggable_url, redact_endpoint_secrets, AgentServerConfig, SecretApiKey};
use crate::cua_client::{CuaDeltaSink, CuaFrameInput, CuaStreamOutcome, CuaTurnTelemetry};
use crate::providers::ProviderId;
use anyhow::{Context, Result};
use futures_util::StreamExt;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

const MAX_PRE_STREAM_ATTEMPTS: usize = 8;
const RETRY_BACKOFF_SCHEDULE_MS: [u64; 7] = [400, 800, 1400, 2000, 2800, 3600, 4500];

fn retry_backoff_for_attempt(attempt: usize) -> Duration {
    let ms = RETRY_BACKOFF_SCHEDULE_MS
        .get(attempt)
        .copied()
        .unwrap_or(4500);
    Duration::from_millis(ms)
}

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

/// Persistent connection-pooled streaming CUA client for OpenAI-compatible chat/vision endpoints.
#[derive(Clone)]
pub struct DeepSeekCuaClient {
    http: reqwest::Client,
    endpoint_url: String,
    api_key: SecretApiKey,
    model: String,
    vendor: OpenAiCompatVendor,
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
        let http = reqwest::Client::builder()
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
            http,
            endpoint_url,
            api_key,
            model,
            vendor,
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

    /// Keep thinking disabled by default for sub-second CUA execution across desktop screenshots.
    pub fn select_adaptive_thinking(
        _session_reasoning_effort: &str,
        _subgoal_text: &str,
        _is_post_action_verification: bool,
    ) -> bool {
        false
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
        let max_tokens = if enable_thinking { 2048 } else { 512 };
        let mut body = json!({
            "model": self.model,
            "messages": messages,
            "stream": true,
            "temperature": 0.0,
            "max_tokens": max_tokens
        });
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
            let auth_val = HeaderValue::from_str(&format!("Bearer {}", self.api_key.expose()))
                .context("invalid characters in CUA API key header")?;
            headers.insert(AUTHORIZATION, auth_val);
        }

        let mut body = self.build_request_body_with_thinking(messages, enable_thinking);
        let mut openrouter_reasoning_fallback_used = false;
        let response = 'retry: {
            let mut last_err: Option<anyhow::Error> = None;
            for attempt in 0..MAX_PRE_STREAM_ATTEMPTS {
                let send_fut = self
                    .http
                    .post(&self.endpoint_url)
                    .headers(headers.clone())
                    .json(&body)
                    .send();

                let send_res = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        telemetry.total_ms = elapsed_ms(started_at);
                        return Ok(CuaStreamOutcome::Cancelled {
                            partial_content: String::new(),
                            telemetry,
                        });
                    }
                    res = send_fut => res,
                };

                match send_res {
                    Ok(resp) => {
                        let status = resp.status();
                        if status.is_success() {
                            break 'retry resp;
                        }
                        let err_body = resp.text().await.unwrap_or_default();
                        let scrubbed = self.redact(&err_body);

                        // OpenRouter quirk (from freefall): some models reject `reasoning: {enabled: false}`
                        // with HTTP 400 "reasoning is mandatory". Retry once with minimal reasoning + headroom.
                        if self.vendor == OpenAiCompatVendor::OpenRouter
                            && status.as_u16() == 400
                            && !openrouter_reasoning_fallback_used
                            && err_body.to_ascii_lowercase().contains("reasoning")
                        {
                            openrouter_reasoning_fallback_used = true;
                            body["reasoning"] = json!({ "effort": "low", "exclude": true });
                            body["max_tokens"] = json!(2560);
                            warn!(
                                turn = turn_index,
                                model = %self.model,
                                "OpenRouter model requires reasoning; retrying with effort=low, exclude=true"
                            );
                            continue;
                        }

                        let is_retryable = status.as_u16() == 429
                            || status.as_u16() == 408
                            || status.is_server_error();
                        let err = anyhow::anyhow!(
                            "CUA HTTP {} error: {}",
                            status.as_u16(),
                            scrubbed
                        );
                        if !is_retryable || attempt + 1 >= MAX_PRE_STREAM_ATTEMPTS {
                            return Err(err);
                        }
                        let backoff = retry_backoff_for_attempt(attempt);
                        warn!(
                            turn = turn_index,
                            attempt = attempt + 1,
                            max_attempts = MAX_PRE_STREAM_ATTEMPTS,
                            http_status = status.as_u16(),
                            backoff_ms = backoff.as_millis() as u64,
                            error = %scrubbed,
                            "transient CUA HTTP status; backing off and retrying"
                        );
                        last_err = Some(err);
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                telemetry.total_ms = elapsed_ms(started_at);
                                return Ok(CuaStreamOutcome::Cancelled {
                                    partial_content: String::new(),
                                    telemetry,
                                });
                            }
                            _ = tokio::time::sleep(backoff) => {}
                        }
                    }
                    Err(transport_err) => {
                        let scrubbed =
                            self.redact(&transport_err.without_url().to_string());
                        let err = anyhow::anyhow!("CUA HTTP request to {} failed: {scrubbed}", loggable_url(&self.endpoint_url));
                        if attempt + 1 >= MAX_PRE_STREAM_ATTEMPTS {
                            return Err(err);
                        }
                        let backoff = retry_backoff_for_attempt(attempt);
                        warn!(
                            turn = turn_index,
                            attempt = attempt + 1,
                            max_attempts = MAX_PRE_STREAM_ATTEMPTS,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %scrubbed,
                            "transient CUA transport error; backing off and retrying"
                        );
                        last_err = Some(err);
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                telemetry.total_ms = elapsed_ms(started_at);
                                return Ok(CuaStreamOutcome::Cancelled {
                                    partial_content: String::new(),
                                    telemetry,
                                });
                            }
                            _ = tokio::time::sleep(backoff) => {}
                        }
                    }
                }
            }
            return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("CUA retry exhausted")));
        };

        let mut byte_stream = response.bytes_stream();
        let mut sse_buffer = Vec::<u8>::with_capacity(4096);
        let mut accumulated = String::with_capacity(256);
        let mut saw_done = false;
        let mut saw_finish_reason = false;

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
                item = byte_stream.next() => item,
            };

            let Some(chunk_res) = next_chunk else {
                break;
            };
            let chunk = chunk_res.map_err(|err| {
                let scrubbed = self.redact(&err.without_url().to_string());
                anyhow::anyhow!("CUA SSE stream read error: {scrubbed}")
            })?;
            sse_buffer.extend_from_slice(&chunk);

            while let Some(newline_pos) = sse_buffer.iter().position(|&b| b == b'\n') {
                let mut line_bytes = sse_buffer.drain(..=newline_pos).collect::<Vec<u8>>();
                while matches!(line_bytes.last(), Some(b'\n' | b'\r')) {
                    line_bytes.pop();
                }
                if line_bytes.is_empty() {
                    continue;
                }
                let line = String::from_utf8_lossy(&line_bytes);
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with(':') {
                    continue;
                }
                let Some(data_str) = trimmed.strip_prefix("data:").map(str::trim) else {
                    continue;
                };
                if data_str == "[DONE]" {
                    saw_done = true;
                    break;
                }
                // Re-check cancellation per *parsed SSE event*, not just per network chunk:
                // a server/proxy that coalesces several events into one buffered chunk must
                // not be able to defeat cancellation for every event after the first.
                if cancel.is_cancelled() {
                    telemetry.total_ms = elapsed_ms(started_at);
                    return Ok(CuaStreamOutcome::Cancelled {
                        partial_content: accumulated,
                        telemetry,
                    });
                }
                saw_finish_reason |= process_sse_json_payload(
                    data_str,
                    started_at,
                    &mut telemetry,
                    &mut accumulated,
                    sink,
                )
                .await
                .map_err(|err| {
                    anyhow::anyhow!(
                        "CUA SSE stream read error: {}",
                        self.redact(&err.to_string())
                    )
                })?;
            }
        }

        // Process any trailing unterminated SSE data line if the server closed without `\n`.
        if !saw_done && !sse_buffer.is_empty() && !cancel.is_cancelled() {
            let line = String::from_utf8_lossy(&sse_buffer);
            if let Some(data_str) = line.trim().strip_prefix("data:").map(str::trim) {
                if data_str == "[DONE]" {
                    saw_done = true;
                } else if !data_str.is_empty() {
                    saw_finish_reason |= process_sse_json_payload(
                        data_str,
                        started_at,
                        &mut telemetry,
                        &mut accumulated,
                        sink,
                    )
                    .await
                    .map_err(|err| {
                        anyhow::anyhow!(
                            "CUA SSE stream read error: {}",
                            self.redact(&err.to_string())
                        )
                    })?;
                }
            }
        }

        if !saw_done && cancel.is_cancelled() {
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

async fn process_sse_json_payload<S>(
    data_str: &str,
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

    // An error event is a failed turn even when the provider still sends `[DONE]`.
    // Some compatible servers include `"error": null` on healthy chunks.
    if let Some(error) = payload.get("error").filter(|error| !error.is_null()) {
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| error.to_string());
        anyhow::bail!("CUA SSE provider error event: {message}");
    }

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
        }
        if let Some(img) = usage
            .pointer("/prompt_tokens_details/image_tokens")
            .and_then(Value::as_u64)
        {
            telemetry.image_tokens = img as u32;
        }
        if let Some(rt) = usage
            .pointer("/completion_tokens_details/reasoning_tokens")
            .and_then(Value::as_u64)
        {
            telemetry.reasoning_tokens = rt as u32;
        }
    }

    if let Some(content_delta) = payload
        .pointer("/choices/0/delta/content")
        .and_then(Value::as_str)
    {
        if !content_delta.is_empty() {
            let now_ms = elapsed_ms(started_at);
            if telemetry.ttft_ms.is_none() {
                telemetry.ttft_ms = Some(now_ms);
            }
            telemetry.chunk_count += 1;
            accumulated.push_str(content_delta);
            if telemetry.first_line_ms.is_none() && accumulated.contains('\n') {
                telemetry.first_line_ms = Some(now_ms);
            }
            sink.on_delta(content_delta).await?;
        }
    }

    match payload
        .pointer("/choices/0/finish_reason")
        .and_then(Value::as_str)
    {
        Some("error") => anyhow::bail!("CUA SSE provider reported finish_reason=error"),
        Some(
            "length" | "content_filter" | "insufficient_system_resource" | "aborted" | "cancelled",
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
                assert_eq!(telemetry.completion_tokens, 8);
                assert_eq!(telemetry.reasoning_tokens, 0);
                assert!(telemetry.ttft_ms.is_some());
                assert!(telemetry.first_line_ms.is_some());
            }
            CuaStreamOutcome::Cancelled { .. } => panic!("unexpected cancellation"),
        }
    }

    async fn run_sse_fixture(body: &'static str, cancel_on_delta: bool) -> Result<CuaStreamOutcome> {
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
        let mut sink = FnDeltaSink(move |_: &str| {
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
    async fn cancellation_stops_remaining_buffered_events() {
        let body = "data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\ndata: [DONE]\n\n";
        let outcome = run_sse_fixture(body, true).await.unwrap();
        assert!(matches!(outcome, CuaStreamOutcome::Cancelled { partial_content, .. } if partial_content == "a"));
    }

    #[tokio::test]
    async fn openrouter_retries_once_when_reasoning_is_mandatory() {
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
                    let mut req_buf = vec![0u8; 8192];
                    let _ = socket.read(&mut req_buf).await;
                    if n == 1 {
                        let body = "{\"error\":{\"message\":\"reasoning is mandatory for this model\"}}";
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
        let mut sink = FnDeltaSink(|_delta: &str| Ok(()));
        let outcome = client
            .stream_turn(
                1,
                &frame,
                vec![json!({"role": "user", "content": "verify"})],
                CancellationToken::new(),
                &mut sink,
            )
            .await
            .unwrap();
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
        match outcome {
            CuaStreamOutcome::Completed { raw_content, .. } => assert_eq!(raw_content, "finish\n"),
            CuaStreamOutcome::Cancelled { .. } => panic!("unexpected cancel"),
        }
    }

    #[tokio::test]
    async fn retries_transient_http_429_and_503_then_succeeds() {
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
                    let mut req_buf = vec![0u8; 8192];
                    let _ = socket.read(&mut req_buf).await;
                    if n == 1 {
                        let body = "{\"error\":{\"message\":\"Too many requests.\",\"type\":\"Throttling.ServiceOverloaded\"}}";
                        let resp = format!(
                            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    } else if n == 2 {
                        let body = "{\"error\":{\"message\":\"Backend overloaded\"}}";
                        let resp = format!(
                            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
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

        let client = DeepSeekCuaClient::with_params(
            format!("http://{addr}/compatible-mode/v1/chat/completions"),
            SecretApiKey::new("test_placeholder_key"),
            "deepseek-v4.1-flash-1214".into(),
        )
        .unwrap();

        let frame = CuaFrameInput {
            width: 1056,
            height: 612,
            capture_ntp_ms: 4_006_332_000_999,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let mut sink = FnDeltaSink(|_delta: &str| Ok(()));
        let outcome = client
            .stream_turn(
                1,
                &frame,
                vec![json!({"role": "user", "content": "verify"})],
                CancellationToken::new(),
                &mut sink,
            )
            .await
            .unwrap();

        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
        match outcome {
            CuaStreamOutcome::Completed { raw_content, .. } => {
                assert_eq!(raw_content, "finish\n");
            }
            CuaStreamOutcome::Cancelled { .. } => panic!("unexpected cancellation"),
        }
    }
}
