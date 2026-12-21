//! Native Anthropic Messages API (`/v1/messages`) streaming CUA client.
//!
//! Converts the shared OpenAI-compatible `CuaConversationHistory` messages into Anthropic's
//! native `system` + `messages` format (with base64 `image` blocks ordered before `text`),
//! streams `content_block_delta` (`text_delta`) tokens directly into `CuaDeltaSink`, and
//! tracks prompt/cache/output token telemetry.

use crate::config::{loggable_url, redact_endpoint_secrets, AgentServerConfig, SecretApiKey};
use crate::cua_client::{CuaDeltaSink, CuaFrameInput, CuaStreamOutcome, CuaTurnTelemetry};
use anyhow::{Context, Result};
use futures_util::StreamExt;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, CONTENT_TYPE};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

const ANTHROPIC_VERSION: &str = "2023-06-01";
const MAX_PRE_STREAM_ATTEMPTS: usize = 6;
const RETRY_BACKOFF_SCHEDULE_MS: [u64; 5] = [400, 900, 1600, 2600, 4000];

fn retry_backoff_for_attempt(attempt: usize) -> Duration {
    let ms = RETRY_BACKOFF_SCHEDULE_MS
        .get(attempt)
        .copied()
        .unwrap_or(4000);
    Duration::from_millis(ms)
}

#[derive(Clone)]
pub struct AnthropicCuaClient {
    http: reqwest::Client,
    endpoint_url: String,
    api_key: SecretApiKey,
    model: String,
}

impl AnthropicCuaClient {
    pub fn new(config: &AgentServerConfig) -> Result<Self> {
        Self::with_params(
            config.cua_http_url().to_owned(),
            config.api_key().clone(),
            config.cua_model.clone(),
        )
    }

    pub fn with_params(
        endpoint_url: String,
        api_key: SecretApiKey,
        model: String,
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
            .context("failed to build rustls reqwest client for Anthropic CUA")?;
        Ok(Self {
            http,
            endpoint_url,
            api_key,
            model,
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

    /// Redact provider error events. Other errors keep their original type and context.
    fn redact_error(&self, err: anyhow::Error) -> anyhow::Error {
        let text = err.to_string();
        let scrubbed = self.redact(&text);
        if scrubbed == text {
            err
        } else {
            anyhow::anyhow!(scrubbed)
        }
    }

    /// Convert OpenAI-format `messages` into an Anthropic `/v1/messages` streaming request body.
    pub fn build_request_body(&self, openai_messages: Vec<Value>) -> Value {
        let mut system_parts = Vec::new();
        let mut anthropic_messages = Vec::with_capacity(openai_messages.len());

        for msg in openai_messages {
            let role = msg.get("role").and_then(Value::as_str).unwrap_or("user");
            if role == "system" {
                if let Some(text) = msg.get("content").and_then(Value::as_str) {
                    if !text.trim().is_empty() {
                        system_parts.push(text.to_owned());
                    }
                }
                continue;
            }
            let mapped_role = if role == "assistant" {
                "assistant"
            } else {
                "user"
            };
            let content = convert_content_to_anthropic(msg.get("content"));
            anthropic_messages.push(json!({
                "role": mapped_role,
                "content": content,
            }));
        }

        let mut body = json!({
            "model": self.model,
            "max_tokens": 1024,
            "temperature": 0.0,
            "stream": true,
            "messages": anthropic_messages,
        });
        if !system_parts.is_empty() {
            body["system"] = json!(system_parts.join("\n\n"));
        }
        body
    }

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
        headers.insert(
            "anthropic-version",
            HeaderValue::from_static(ANTHROPIC_VERSION),
        );
        if !self.api_key.is_empty() {
            let key_val = HeaderValue::from_str(self.api_key.expose())
                .context("invalid characters in ANTHROPIC_API_KEY header")?;
            headers.insert("x-api-key", key_val);
        }

        let body = self.build_request_body(messages);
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
                        let code = status.as_u16();
                        let is_retryable =
                            code == 429 || code == 408 || code == 529 || status.is_server_error();
                        let err = anyhow::anyhow!("Anthropic CUA HTTP {code} error: {scrubbed}");
                        if !is_retryable || attempt + 1 >= MAX_PRE_STREAM_ATTEMPTS {
                            return Err(err);
                        }
                        let backoff = retry_backoff_for_attempt(attempt);
                        warn!(
                            turn = turn_index,
                            attempt = attempt + 1,
                            http_status = code,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %scrubbed,
                            "transient Anthropic CUA HTTP status; backing off and retrying"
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
                        let err = anyhow::anyhow!("Anthropic CUA HTTP request to {} failed: {scrubbed}", loggable_url(&self.endpoint_url));
                        if attempt + 1 >= MAX_PRE_STREAM_ATTEMPTS {
                            return Err(err);
                        }
                        let backoff = retry_backoff_for_attempt(attempt);
                        warn!(
                            turn = turn_index,
                            attempt = attempt + 1,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %scrubbed,
                            "transient Anthropic CUA transport error; backing off and retrying"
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
            return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Anthropic CUA retry exhausted")));
        };

        let mut byte_stream = response.bytes_stream();
        let mut sse_buffer = Vec::<u8>::with_capacity(4096);
        let mut accumulated = String::with_capacity(256);
        let mut saw_done = false;
        let mut saw_stop_reason = false;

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
                anyhow::anyhow!("Anthropic CUA SSE stream read error: {scrubbed}")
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
                let Some(data_str) = trimmed.strip_prefix("data:").map(str::trim) else {
                    continue;
                };
                if data_str.is_empty() {
                    continue;
                }
                // One network chunk can hold several events, so check before each of them.
                if cancel.is_cancelled() {
                    telemetry.total_ms = elapsed_ms(started_at);
                    return Ok(CuaStreamOutcome::Cancelled {
                        partial_content: accumulated,
                        telemetry,
                    });
                }
                match process_anthropic_sse_payload(
                    data_str,
                    started_at,
                    &mut telemetry,
                    &mut accumulated,
                    sink,
                )
                .await
                .map_err(|err| self.redact_error(err))?
                {
                    SseProgress::Continue => {}
                    SseProgress::StopReason => saw_stop_reason = true,
                    SseProgress::Stopped => {
                        saw_done = true;
                        break;
                    }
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
        // Without either marker the stream was cut short and must not flush a partial command.
        if !saw_done && !saw_stop_reason {
            anyhow::bail!("Anthropic CUA SSE stream ended without message_stop or stop_reason");
        }

        telemetry.total_ms = elapsed_ms(started_at);
        if telemetry.first_line_ms.is_none() && !accumulated.trim().is_empty() {
            telemetry.first_line_ms = Some(telemetry.total_ms);
        }

        debug!(
            turn = turn_index,
            ttft_ms = ?telemetry.ttft_ms,
            total_ms = telemetry.total_ms,
            prompt_tokens = telemetry.prompt_tokens,
            cached_tokens = telemetry.cached_tokens,
            completion_tokens = telemetry.completion_tokens,
            "Anthropic CUA turn stream finished"
        );

        Ok(CuaStreamOutcome::Completed {
            raw_content: accumulated,
            telemetry,
        })
    }
}

fn convert_content_to_anthropic(content: Option<&Value>) -> Value {
    let Some(val) = content else {
        return json!([]);
    };
    if let Some(text) = val.as_str() {
        return json!(text);
    }
    if let Some(parts) = val.as_array() {
        // Anthropic recommends placing images before text in each user turn.
        let mut images = Vec::new();
        let mut texts = Vec::new();
        for part in parts {
            match part.get("type").and_then(Value::as_str) {
                Some("image_url") => {
                    if let Some(url) = part.pointer("/image_url/url").and_then(Value::as_str) {
                        if let Some((media_type, b64)) = parse_data_url(url) {
                            images.push(json!({
                                "type": "image",
                                "source": {
                                    "type": "base64",
                                    "media_type": media_type,
                                    "data": b64,
                                }
                            }));
                        }
                    }
                }
                Some("text") => {
                    if let Some(t) = part.get("text").and_then(Value::as_str) {
                        texts.push(json!({ "type": "text", "text": t }));
                    }
                }
                _ => {}
            }
        }
        images.extend(texts);
        return Value::Array(images);
    }
    json!([])
}

fn parse_data_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (header, data) = rest.split_once(',')?;
    let media_type = header.strip_suffix(";base64")?;
    Some((media_type, data))
}

enum SseProgress {
    Continue,
    /// `message_delta` carried a `stop_reason`: no more content follows.
    StopReason,
    /// `message_stop` was received.
    Stopped,
}

async fn process_anthropic_sse_payload<S>(
    data_str: &str,
    started_at: Instant,
    telemetry: &mut CuaTurnTelemetry,
    accumulated: &mut String,
    sink: &mut S,
) -> Result<SseProgress>
where
    S: CuaDeltaSink + ?Sized,
{
    let payload: Value = serde_json::from_str(data_str)
        .with_context(|| "invalid JSON chunk in Anthropic SSE stream")?;
    let event_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
    match event_type {
        "message_start" => {
            if let Some(usage) = payload.pointer("/message/usage") {
                if let Some(it) = usage.get("input_tokens").and_then(Value::as_u64) {
                    telemetry.prompt_tokens = it as u32;
                }
                if let Some(ct) = usage
                    .get("cache_read_input_tokens")
                    .and_then(Value::as_u64)
                {
                    telemetry.cached_tokens = ct as u32;
                }
            }
        }
        "content_block_delta" => {
            if payload.pointer("/delta/type").and_then(Value::as_str) == Some("text_delta") {
                if let Some(text) = payload.pointer("/delta/text").and_then(Value::as_str) {
                    if !text.is_empty() {
                        let now_ms = elapsed_ms(started_at);
                        if telemetry.ttft_ms.is_none() {
                            telemetry.ttft_ms = Some(now_ms);
                        }
                        telemetry.chunk_count += 1;
                        accumulated.push_str(text);
                        if telemetry.first_line_ms.is_none() && accumulated.contains('\n') {
                            telemetry.first_line_ms = Some(now_ms);
                        }
                        sink.on_delta(text).await?;
                    }
                }
            }
        }
        "message_delta" => {
            if let Some(ot) = payload
                .pointer("/usage/output_tokens")
                .and_then(Value::as_u64)
            {
                telemetry.completion_tokens = ot as u32;
            }
            if let Some(reason) = payload
                .pointer("/delta/stop_reason")
                .and_then(Value::as_str)
            {
                telemetry.reply_cut_off =
                    matches!(reason, "max_tokens" | "model_context_window_exceeded" | "refusal");
                return Ok(SseProgress::StopReason);
            }
        }
        "message_stop" => return Ok(SseProgress::Stopped),
        "error" => {
            let msg = payload
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("unknown Anthropic SSE error");
            anyhow::bail!("Anthropic SSE error event: {msg}");
        }
        _ => {}
    }
    Ok(SseProgress::Continue)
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
    fn converts_openai_multimodal_messages_to_anthropic_format() {
        let client = AnthropicCuaClient::with_params(
            "http://127.0.0.1:9/v1/messages".into(),
            SecretApiKey::new("test_key"),
            "claude-sonnet-4-20250514".into(),
        )
        .unwrap();
        let body = client.build_request_body(vec![
            json!({"role": "system", "content": "Output og commands"}),
            json!({
                "role": "user",
                "content": [
                    {"type": "text", "text": "Click button"},
                    {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64,/9j/4AAQ"}}
                ]
            }),
        ]);
        assert_eq!(body["system"], "Output og commands");
        assert_eq!(body["messages"][0]["role"], "user");
        // Image block placed before text block
        assert_eq!(body["messages"][0]["content"][0]["type"], "image");
        assert_eq!(
            body["messages"][0]["content"][0]["source"]["media_type"],
            "image/jpeg"
        );
        assert_eq!(
            body["messages"][0]["content"][0]["source"]["data"],
            "/9j/4AAQ"
        );
        assert_eq!(body["messages"][0]["content"][1]["type"], "text");
        assert_eq!(body["messages"][0]["content"][1]["text"], "Click button");
    }

    #[tokio::test]
    async fn classifies_stream_endings_and_buffered_cancellation() {
        const A: &str = "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"a\"}}\n\n";
        const B: &str = "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"b\"}}\n\n";
        const REASON: &str =
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n";
        const LIMIT: &str =
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"}}\n\n";
        const STOP: &str = "data: {\"type\":\"message_stop\"}\n\n";
        for (body, cancel_on_delta, expected) in [
            (format!("{A}{STOP}"), false, "completed:a"),
            (format!("{A}{REASON}"), false, "completed:a"),
            (format!("{A}{LIMIT}{STOP}"), false, "limit:a"),
            (A.to_owned(), false, "error"),
            (format!("{A}{B}{STOP}"), true, "cancelled:a"),
        ] {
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
            let client = AnthropicCuaClient::with_params(
                format!("http://{addr}/v1/messages"),
                SecretApiKey::default(),
                "fixture".into(),
            )
            .unwrap();
            let frame = CuaFrameInput {
                width: 640,
                height: 360,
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
            let outcome = match client.stream_turn(1, &frame, messages, cancel, &mut sink).await {
                Ok(CuaStreamOutcome::Completed {
                    raw_content,
                    telemetry,
                }) if telemetry.reply_cut_off => format!("limit:{raw_content}"),
                Ok(CuaStreamOutcome::Completed { raw_content, .. }) => {
                    format!("completed:{raw_content}")
                }
                Ok(CuaStreamOutcome::Cancelled {
                    partial_content, ..
                }) => format!("cancelled:{partial_content}"),
                Err(_) => "error".to_owned(),
            };
            assert_eq!(outcome, expected);
        }
    }

    #[tokio::test]
    async fn streams_anthropic_messages_sse_and_telemetry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = vec![0u8; 4096];
            let n = socket.read(&mut req_buf).await.unwrap();
            let req_text = String::from_utf8_lossy(&req_buf[..n]).to_ascii_lowercase();
            assert!(req_text.contains("x-api-key: test_anthropic_key"));
            assert!(req_text.contains("anthropic-version: 2023-06-01"));

            let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
            socket.write_all(head.as_bytes()).await.unwrap();
            let events = [
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1200,\"cache_read_input_tokens\":900}}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"move300,200\\n\"}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"click left\\n\"}}\n\n",
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":9}}\n\n",
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ];
            for ev in events {
                socket.write_all(ev.as_bytes()).await.unwrap();
                socket.flush().await.unwrap();
            }
        });

        let client = AnthropicCuaClient::with_params(
            format!("http://{addr}/v1/messages"),
            SecretApiKey::new("test_anthropic_key"),
            "claude-sonnet-4-20250514".into(),
        )
        .unwrap();
        let frame = CuaFrameInput {
            width: 1024,
            height: 640,
            capture_ntp_ms: 1000,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let mut received = Vec::new();
        let mut sink = FnDeltaSink(|d: &str| {
            received.push(d.to_owned());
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
                assert_eq!(raw_content, "move300,200\nclick left\n");
                assert_eq!(received, vec!["move300,200\n", "click left\n"]);
                assert_eq!(telemetry.prompt_tokens, 1200);
                assert_eq!(telemetry.cached_tokens, 900);
                assert_eq!(telemetry.completion_tokens, 9);
            }
            CuaStreamOutcome::Cancelled { .. } => panic!("unexpected cancel"),
        }
    }
}
