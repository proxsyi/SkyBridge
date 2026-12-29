//! Streaming CUA client for Realtime WebSocket endpoints.
//!
//! Each turn is one out-of-band text response on the session's shared socket. Errors use fixed
//! text, because provider messages may echo the prompt, the endpoint or the key.

use crate::config::AgentServerConfig;
use crate::cua_client::{
    check_growth, CuaDeltaSink, CuaFrameInput, CuaStreamOutcome, CuaTurnTelemetry,
    InferenceWindow, MAX_REPLY_BYTES,
};
use crate::realtime_socket::Hub;
use crate::realtime_wire;
use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::debug;

/// Includes any wait for a handshake another caller already started.
const PRECONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Clones share one socket.
#[derive(Clone)]
pub struct RealtimeClient {
    hub: Hub,
    pub(crate) frame_floor: Option<crate::realtime_socket::FrameFloor>,
    /// Set for one turn. Used only if the provider accepted the observation extension.
    pub(crate) observations: Option<crate::realtime_socket::Observations>,
    endpoint_url: String,
    model: String,
}

impl RealtimeClient {
    pub(crate) fn new(config: &AgentServerConfig) -> Result<Self> {
        let endpoint_url = config.cua_http_url().to_owned();
        let model = config.cua_model.clone();
        Ok(Self {
            frame_floor: None,
            observations: None,
            hub: Hub::with_duplex(
                endpoint_url.clone(),
                model.clone(),
                config.api_key().clone(),
                std::env::var("SKY_BRIDGE_REALTIME_DUPLEX_OBSERVATIONS")
                    .is_ok_and(|value| value == "1"),
            ),
            endpoint_url,
            model,
        })
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    pub(crate) fn prepare_replacement(&self) -> Option<crate::realtime_socket::Replacement> {
        self.hub.prepare_replacement()
    }

    /// Opens the shared socket without sending a model request.
    pub(crate) async fn preconnect(&self) -> Result<()> {
        self.hub.preconnect().await
    }

    /// Makes one bounded attempt in the background. On failure the next turn connects as usual.
    pub(crate) fn start_preconnect(&self) -> JoinHandle<()> {
        let client = self.clone();
        tokio::spawn(async move {
            match timeout(PRECONNECT_TIMEOUT, client.preconnect()).await {
                Ok(Ok(())) => debug!("CUA Realtime preconnect succeeded"),
                _ => debug!("CUA Realtime preconnect failed"),
            }
        })
    }

    /// Makes one request and never asks for a retry. Realtime requests have no thinking control,
    /// so `_enable_thinking` has no effect. Every early return drops the feed, which cancels the
    /// unfinished response.
    pub async fn stream_turn_with_thinking<S>(
        &self,
        turn_index: usize,
        frame: &CuaFrameInput,
        messages: Vec<Value>,
        _enable_thinking: bool,
        cancel: CancellationToken,
        sink: &mut S,
    ) -> Result<CuaStreamOutcome>
    where
        S: CuaDeltaSink + ?Sized,
    {
        let started_at = Instant::now();
        let mut window = InferenceWindow::new();
        let mut telemetry = CuaTurnTelemetry {
            turn_index,
            width: frame.width,
            height: frame.height,
            capture_ntp_ms: frame.capture_ntp_ms,
            ..CuaTurnTelemetry::default()
        };
        let mut accumulated = String::with_capacity(256);
        let mut text_done = false;

        // Turn numbers repeat across tasks and retries, but the socket outlives both.
        let tag = uuid::Uuid::new_v4().to_string();
        let request = realtime_wire::request(messages, &tag)
            .map_err(|_| anyhow!("CUA Realtime request could not be built"))?;

        let check = self.frame_floor.clone().map(|floor| (frame.capture_ntp_ms, floor));
        let started = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Ok(cancelled(accumulated, telemetry, started_at));
            }
            started = window.wait(self.hub.start_checked(tag, request, check)) => started?,
        };
        let mut feed = started.map_err(|err| {
            if err.is::<crate::realtime_socket::RetiredFrame>() {
                err
            } else {
                anyhow!("CUA Realtime request failed to start")
            }
        })?;
        // Runs beside the loop below, which can wait on a delivery. Ends with this turn.
        let _observer = self
            .observations
            .clone()
            .and_then(|source| feed.observe(source, frame.capture_ntp_ms));

        loop {
            let received = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Ok(cancelled(accumulated, telemetry, started_at));
                }
                received = window.wait(feed.recv()) => received?,
            };
            let event =
                received.map_err(|_| anyhow!("CUA Realtime stream ended before the reply did"))?;

            match event.get("type").and_then(Value::as_str) {
                Some("response.output_text.delta" | "response.output_text.done") if text_done => {
                    bail!("CUA Realtime text continued after it was final")
                }
                // The deltas already delivered this text, so it is only checked here.
                Some("response.output_text.done") => {
                    let text = event
                        .get("text")
                        .and_then(Value::as_str)
                        .context("CUA Realtime final text event has no text")?;
                    if text != accumulated {
                        bail!("CUA Realtime final text does not match the streamed text");
                    }
                    text_done = true;
                }
                Some("response.output_text.delta") => {
                    let delta = event
                        .get("delta")
                        .and_then(Value::as_str)
                        .context("CUA Realtime text event has no text")?;
                    if delta.is_empty() {
                        continue;
                    }
                    check_growth(accumulated.len(), delta.len(), MAX_REPLY_BYTES)?;
                    let now_ms = elapsed_ms(started_at);
                    telemetry.ttft_ms.get_or_insert(now_ms);
                    telemetry.chunk_count += 1;
                    accumulated.push_str(delta);
                    if delta.contains('\n') {
                        telemetry.first_line_ms.get_or_insert(now_ms);
                    }
                    if cancel.is_cancelled() {
                        return Ok(cancelled(accumulated, telemetry, started_at));
                    }
                    let mut delivery = sink.on_delta(delta);
                    tokio::select! {
                        biased;
                        delivered = &mut delivery => delivered?,
                        _ = cancel.cancelled() => {
                            // Cancel only this response now. The sink may own a serialized
                            // native write, so let that same future finish before cleanup.
                            drop(feed);
                            delivery.await?;
                            return Ok(cancelled(accumulated, telemetry, started_at));
                        }
                    }
                    window.delivered(delta);
                }
                Some("response.done") => {
                    record_usage(&event, &mut telemetry);
                    match event.pointer("/response/status").and_then(Value::as_str) {
                        Some("completed") => {
                            realtime_wire::validate_output(&event, &accumulated)?;
                        }
                        Some("incomplete") => telemetry.reply_cut_off = true,
                        // The caller did not cancel, so this must not look like a clean preemption.
                        Some("cancelled") => bail!("CUA Realtime provider cancelled the response"),
                        Some("failed") => bail!("CUA Realtime provider failed the response"),
                        _ => bail!("CUA Realtime response ended with an unknown status"),
                    }
                    break;
                }
                _ => bail!("CUA Realtime stream returned an unexpected event"),
            }
        }

        telemetry.total_ms = elapsed_ms(started_at);
        if telemetry.first_line_ms.is_none() && !accumulated.trim().is_empty() {
            telemetry.first_line_ms = Some(telemetry.total_ms);
        }
        debug!(
            turn = turn_index,
            ttft_ms = ?telemetry.ttft_ms,
            first_line_ms = ?telemetry.first_line_ms,
            total_ms = telemetry.total_ms,
            prompt_tokens = telemetry.prompt_tokens,
            cached_tokens = telemetry.cached_tokens,
            completion_tokens = telemetry.completion_tokens,
            reply_cut_off = telemetry.reply_cut_off,
            "CUA Realtime turn stream finished"
        );
        Ok(CuaStreamOutcome::Completed {
            raw_content: accumulated,
            telemetry,
        })
    }
}

fn cancelled(
    partial_content: String,
    mut telemetry: CuaTurnTelemetry,
    started_at: Instant,
) -> CuaStreamOutcome {
    telemetry.total_ms = elapsed_ms(started_at);
    CuaStreamOutcome::Cancelled {
        partial_content,
        telemetry,
    }
}

/// Counts the provider left out stay at zero.
fn record_usage(event: &Value, telemetry: &mut CuaTurnTelemetry) {
    let count = |path: &str| {
        event
            .pointer("/response/usage")?
            .pointer(path)?
            .as_u64()
            .map(|n| u32::try_from(n).unwrap_or(u32::MAX))
    };
    telemetry.prompt_tokens = count("/input_tokens").unwrap_or(0);
    telemetry.completion_tokens = count("/output_tokens").unwrap_or(0);
    let images = count("/input_token_details/image_tokens");
    telemetry.image_tokens = images.unwrap_or(0);
    telemetry.image_tokens_reported = images.is_some();
    telemetry.reasoning_tokens = count("/output_token_details/reasoning_tokens").unwrap_or(0);
    if let Some(cached) = count("/input_token_details/cached_tokens") {
        telemetry.cached_tokens = cached;
        telemetry.cached_tokens_reported = true;
    }
}

fn elapsed_ms(started_at: Instant) -> f64 {
    started_at.elapsed().as_secs_f64() * 1_000.0
}
