use crate::capabilities::HostCapabilities;
use crate::frame_sampler::{AdaptiveFrameSampler, SampledTurnFrame};
use anyhow::Result;
use async_trait::async_trait;
use sky_bridge_protocol::{
    truncate_utf8_bytes, BootstrapSessionOffer, ClientEvent, CommandResultItem, DecodedVideoFrame,
    MAX_SPOKEN_SUMMARY_BYTES, OgTurnStreamer, OgTurnSummary, Point, SessionHandle,
    SkyBridgeAgentBackend, SkyBridgeSessionHandler, TaskRecord, TaskSource,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace, warn};

/// High-level normalized client events delivered to an Agent Server's `SkyBridgeAgent` loop.
#[derive(Clone, Debug)]
pub enum AgentInputEvent {
    SessionReady,
    TextPrompt {
        event_id: Option<String>,
        text: String,
        submission_id: Option<String>,
        is_bootstrap: bool,
    },
    AudioPcm16kMono {
        samples: Vec<i16>,
    },
    VideoFrame(Arc<DecodedVideoFrame>),
    /// Fired ONLY when physical user HID input interrupts an active 3-phase `LiveTyping` (`op: "begin"`)
    /// stream. Benign post-submit Return-key `input.nack` packets are automatically absorbed into the
    /// `+51 ms` `ClientPictureFence` without aborting the Agent's turn!
    UserPhysicalTakeover,
    AudioClear,
    SessionClosed {
        reason: String,
    },
}

/// Consolidated execution outcome of one CUA turn, automatically merging `computer.command.results`
/// with any asynchronous `ClientEvent::PeerError` diagnostics emitted by `Skydive.app`.
#[derive(Clone, Debug)]
pub struct TurnReceipt {
    pub summary: OgTurnSummary,
    pub formatted_outcome: String,
    pub peer_errors: Vec<String>,
}

/// Active streaming `og` turn handle bound to a sampled `capture_ntp_ms`.
pub struct ActiveTurnExecution {
    streamer: OgTurnStreamer,
    peer_errors: Arc<StdMutex<Vec<String>>>,
}

impl ActiveTurnExecution {
    pub async fn push_delta(&mut self, delta: &str) -> Result<()> {
        if !delta.is_empty() {
            let _ = self.streamer.push_delta(delta).await?;
        }
        Ok(())
    }

    pub async fn finish_with_timeout(self, timeout: Duration) -> Result<TurnReceipt> {
        let summary = self.streamer.finish_with_timeout(timeout).await?;
        let peer_errors = {
            let mut guard = self.peer_errors.lock().unwrap();
            std::mem::take(&mut *guard)
        };
        let mut formatted_outcome = format_turn_outcome(&summary);
        if !peer_errors.is_empty() {
            formatted_outcome.push_str(&format!(
                " [Client PeerError: {}]",
                peer_errors.join(" | ")
            ));
        }
        Ok(TurnReceipt {
            summary,
            formatted_outcome,
            peer_errors,
        })
    }
}

/// Ergonomic session helper context hiding WebRTC, `STIME` SEI, `+51 ms` picture fences,
/// `batch_seq` chunking, `PeerError` race correlation, and `TaskStateStore` `base_revision` bookkeeping.
#[derive(Clone)]
pub struct AgentSessionContext {
    session_id: String,
    offer: BootstrapSessionOffer,
    capabilities: Arc<HostCapabilities>,
    handle: SessionHandle,
    sampler: AdaptiveFrameSampler,
    turn_peer_errors: Arc<StdMutex<Vec<String>>>,
}

impl AgentSessionContext {
    pub fn new(
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
        sampler: AdaptiveFrameSampler,
    ) -> Self {
        let capabilities = Arc::new(HostCapabilities::from_offer(&offer));
        Self {
            session_id,
            offer,
            capabilities,
            handle,
            sampler,
            turn_peer_errors: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn raw_offer(&self) -> &BootstrapSessionOffer {
        &self.offer
    }

    pub fn capabilities(&self) -> &HostCapabilities {
        &self.capabilities
    }

    pub fn handle(&self) -> &SessionHandle {
        &self.handle
    }

    pub fn sampler(&self) -> &AdaptiveFrameSampler {
        &self.sampler
    }

    /// Sample a settled post-action (or `0 ms` initial) video frame automatically honoring
    /// cold-start `computer.inspect`, `+51 ms` `nack` fences, and `64x36` L1 animation settling.
    pub async fn sample_settled_frame(
        &self,
        prev_turn_ntp_ms: Option<i64>,
        cancel: &CancellationToken,
    ) -> Result<Option<SampledTurnFrame>> {
        self.sampler
            .sample_turn_frame(&self.handle, prev_turn_ntp_ms, cancel)
            .await
    }

    /// Start a streaming `og` turn pinned to `capture_ntp_ms`, resetting per-turn `PeerError` collection.
    pub fn begin_og_turn(&self, capture_ntp_ms: i64) -> ActiveTurnExecution {
        self.turn_peer_errors.lock().unwrap().clear();
        ActiveTurnExecution {
            streamer: self.handle.new_og_turn_streamer(capture_ntp_ms),
            peer_errors: Arc::clone(&self.turn_peer_errors),
        }
    }

    pub fn record_peer_error(
        &self,
        code: String,
        command_id: Option<String>,
        message: Option<String>,
    ) {
        let detail = match (&command_id, &message) {
            (Some(cid), Some(msg)) => format!("{code} ({cid}): {msg}"),
            (None, Some(msg)) => format!("{code}: {msg}"),
            (Some(cid), None) => format!("{code} ({cid})"),
            (None, None) => code,
        };
        let mut guard = self.turn_peer_errors.lock().unwrap();
        if guard.len() < 8 && !guard.contains(&detail) {
            guard.push(detail);
        }
    }

    /// Microsecond-grade atomic preemption:
    /// 1. Cancels in-flight 3-phase `op: "begin"` commands (`op: "cancelled"`) and releases held modifiers.
    /// 2. Optionally sends `computer.stop` so `Skydive.app` halts any remaining queued commands.
    /// 3. Advances the `+51 ms` `ClientPictureFence` (`mark_nack_fence()`) when `advance_fence` is true.
    pub async fn preempt_in_flight(
        &self,
        emit_stop_command: bool,
        advance_fence: bool,
    ) -> Result<()> {
        let _ = self.handle.abort_in_flight().await;
        if emit_stop_command {
            let _ = self.handle.send_stop().await;
        }
        if advance_fence {
            let _ = self.handle.mark_nack_fence();
        }
        Ok(())
    }

    pub async fn set_cursor_pill(&self, label_id: &str, text: Option<&str>) -> Result<()> {
        self.handle.update_cursor_label(label_id, text).await
    }

    pub async fn print_screen_note(
        &self,
        at: Point,
        text: &str,
        bg_color: Option<&str>,
        size: Option<f64>,
        capture_ntp_ms: Option<i64>,
    ) -> Result<()> {
        let effective_size = size.unwrap_or(self.capabilities.default_text1_size);
        self.handle
            .print_screen_note(
                at,
                text,
                bg_color,
                None,
                Some(effective_size),
                capture_ntp_ms,
            )
            .await
    }

    pub async fn clear_annotations(&self) -> Result<()> {
        self.handle.clear_annotations(None).await
    }

    pub async fn start_task(
        &self,
        title: String,
        goal_text: &str,
        source: TaskSource,
        submission_id: Option<String>,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        let request_text = match source {
            TaskSource::SpokenSummary => truncate_utf8_bytes(goal_text, MAX_SPOKEN_SUMMARY_BYTES),
            TaskSource::Typed => goal_text.to_owned(),
        };
        let task_id = self.handle.allocate_task_id().await;
        let record = TaskRecord::new_active(task_id, title, request_text, source, submission_id);
        self.handle.upsert_task(record, origin_event_id).await?;
        Ok(task_id)
    }

    pub async fn finish_task(&self, task_id: u64, origin_event_id: Option<String>) -> Result<()> {
        let _ = self.handle.finish_task(task_id, origin_event_id).await?;
        Ok(())
    }

    /// Persist a Markdown summary note strictly to local disk (`~/Documents/Skydive/*.md`).
    ///
    /// IMPORTANT: Deliberately avoids writing unencrypted `upsert_files` (`TUQx...`) into
    /// `memory.update`, preventing `Skydive.app`'s `primary.sqlite3` from triggering AEAD
    /// decryption rejections when switching back to Official OpenAI!
    pub fn save_local_markdown_note(
        &self,
        file_slug: &str,
        title: &str,
        body: &str,
    ) -> Option<PathBuf> {
        let dir = self.capabilities.local_notes_dir.as_ref()?;
        let markdown = format!("# {}\n\n{}\n", title.trim(), body.trim());
        if std::fs::create_dir_all(dir).is_ok() {
            let safe_slug: String = file_slug
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let path = dir.join(format!("{safe_slug}.md"));
            if std::fs::write(&path, markdown.as_bytes()).is_ok() {
                return Some(path);
            }
        }
        None
    }
}

const UNCERTAIN_OUTCOME: &str = "Uncertain command result; do not replay dispatched actions.";

pub fn format_turn_outcome(summary: &OgTurnSummary) -> String {
    if summary.uncertain_action {
        return UNCERTAIN_OUTCOME.to_owned();
    }
    format_execution_outcome(&summary.results, summary.had_stale_context)
}

pub fn format_execution_outcome(results: &[CommandResultItem], had_stale_context: bool) -> String {
    if results.is_empty() {
        return "dispatched".to_owned();
    }
    if results.iter().any(CommandResultItem::has_uncertain_effects) {
        return UNCERTAIN_OUTCOME.to_owned();
    }
    let total = results.len();
    // A stale_context code contradicts a succeeded status, so it is not evidence of success.
    let is_success = |r: &CommandResultItem| {
        r.status == "succeeded" && r.code.as_deref() != Some("stale_context")
    };
    let succeeded = results.iter().filter(|r| is_success(r)).count();
    if had_stale_context {
        format!(
            "skipped stale_context ({succeeded}/{total} succeeded; observe a fresh frame before acting; \
             do not replay confirmed or uncertain effects)"
        )
    } else if succeeded == total {
        format!("completed ({succeeded}/{total} succeeded)")
    } else {
        let codes = results
            .iter()
            .filter(|r| !is_success(r))
            .map(|r| {
                if let Some(c) = r.code.as_deref() {
                    format!("{}:{c}", r.status)
                } else {
                    r.status.clone()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        format!("partial ({succeeded}/{total} succeeded; {codes})")
    }
}

/// High-level trait implemented by any pure Agent Server using `sky-bridge-server-kit`.
#[async_trait]
pub trait SkyBridgeAgent: Send + Sync + 'static {
    async fn run_session(
        &self,
        ctx: AgentSessionContext,
        events: mpsc::UnboundedReceiver<AgentInputEvent>,
    ) -> Result<()>;
}

/// Adapter turning any `SkyBridgeAgent` into a `sky_bridge_protocol::SkyBridgeAgentBackend` while
/// automatically handling protocol-level `PeerError` aggregation, `CommandResults` interruption
/// fences, cold-bootstrap prompt extraction, and `InputNack` filtering.
pub struct AgentKitBackend<A: SkyBridgeAgent> {
    agent: Arc<A>,
    sampler: AdaptiveFrameSampler,
}

impl<A: SkyBridgeAgent> AgentKitBackend<A> {
    pub fn new(agent: Arc<A>, sampler: AdaptiveFrameSampler) -> Self {
        Self { agent, sampler }
    }

    pub fn agent(&self) -> &Arc<A> {
        &self.agent
    }
}

#[async_trait]
impl<A: SkyBridgeAgent> SkyBridgeAgentBackend for AgentKitBackend<A> {
    async fn on_session_started(
        &self,
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
        let ctx = AgentSessionContext::new(session_id, offer, handle, self.sampler.clone());
        let (tx, rx) = mpsc::unbounded_channel();
        let agent = Arc::clone(&self.agent);
        let ctx_for_loop = ctx.clone();
        tokio::spawn(async move {
            if let Err(err) = agent.run_session(ctx_for_loop, rx).await {
                warn!(%err, "SkyBridgeAgent session loop exited with error");
            }
        });

        Ok(Arc::new(KitSessionDemuxer {
            ctx,
            tx,
            bootstrap_dispatched: StdMutex::new(false),
        }))
    }
}

struct KitSessionDemuxer {
    ctx: AgentSessionContext,
    tx: mpsc::UnboundedSender<AgentInputEvent>,
    bootstrap_dispatched: StdMutex<bool>,
}

#[async_trait]
impl SkyBridgeSessionHandler for KitSessionDemuxer {
    async fn on_event(&self, event: ClientEvent) -> Result<()> {
        match event {
            ClientEvent::SessionReady => {
                let _ = self.tx.send(AgentInputEvent::SessionReady);
                let should_send_bootstrap = {
                    let mut flag = self.bootstrap_dispatched.lock().unwrap();
                    if !*flag {
                        *flag = true;
                        true
                    } else {
                        false
                    }
                };
                if should_send_bootstrap {
                    if let Some((text, submission_id)) =
                        self.ctx.capabilities().initial_typed_prompt.clone()
                    {
                        let _ = self.tx.send(AgentInputEvent::TextPrompt {
                            event_id: None,
                            text,
                            submission_id,
                            is_bootstrap: true,
                        });
                    } else if let Some(orphan_id) = self.ctx.handle().active_task_id().await {
                        let _ = self.ctx.handle().finish_task(orphan_id, None).await;
                    }
                }
            }
            ClientEvent::TextPrompt {
                event_id,
                text,
                submission_id,
                ..
            } => {
                let _ = self.tx.send(AgentInputEvent::TextPrompt {
                    event_id: Some(event_id),
                    text,
                    submission_id,
                    is_bootstrap: false,
                });
            }
            ClientEvent::AudioPcm16kMono { samples } => {
                let _ = self.tx.send(AgentInputEvent::AudioPcm16kMono { samples });
            }
            ClientEvent::VideoFrame(frame) => {
                let _ = self.tx.send(AgentInputEvent::VideoFrame(frame));
            }
            ClientEvent::CommandResults { results, .. } => {
                if results.iter().any(|r| r.status == "interrupted") {
                    let _ = self.ctx.handle().mark_nack_fence();
                    let _ = self.ctx.handle().abort_in_flight().await;
                }
            }
            ClientEvent::InputNack { .. } => {
                if self.ctx.handle().has_in_flight_begins().await {
                    let _ = self.ctx.preempt_in_flight(false, true).await;
                    let _ = self.tx.send(AgentInputEvent::UserPhysicalTakeover);
                } else {
                    let fence_ntp = self.ctx.handle().mark_nack_fence();
                    trace!(
                        session_id = %self.ctx.session_id(),
                        fence_ntp,
                        "absorbed non-begin computer.input.nack into +51 ms picture fence"
                    );
                }
            }
            ClientEvent::AudioClear => {
                let _ = self.ctx.preempt_in_flight(false, true).await;
                let _ = self.tx.send(AgentInputEvent::AudioClear);
            }
            ClientEvent::PeerError {
                code,
                command_id,
                message,
                ..
            } => {
                warn!(
                    session_id = %self.ctx.session_id(),
                    %code,
                    ?command_id,
                    ?message,
                    "Skydive client reported PeerError"
                );
                self.ctx.record_peer_error(code, command_id, message);
            }
            ClientEvent::ToolResult { call_id, .. } => {
                debug!(session_id = %self.ctx.session_id(), %call_id, "received client tool.result.submit");
            }
            ClientEvent::TelemetryReport { records, .. } => {
                debug!(session_id = %self.ctx.session_id(), count = records.len(), "received client telemetry.report");
            }
            ClientEvent::MemoryUpdated {
                outcome, revision, ..
            } => {
                debug!(session_id = %self.ctx.session_id(), %outcome, ?revision, "client committed memory.update");
            }
        }
        Ok(())
    }

    async fn on_closed(&self, reason: String) -> Result<()> {
        let _ = self.tx.send(AgentInputEvent::SessionClosed { reason });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_receipt_is_not_success_or_batch_retry() {
        let item = |id: &str, code: Option<&str>| CommandResultItem {
            command_id: id.to_owned(),
            status: "succeeded".to_owned(),
            timestamp: 0.0,
            code: code.map(str::to_owned),
            output: None,
        };
        let results = [item("a", None), item("b", Some("stale_context"))];

        assert_eq!(
            format_execution_outcome(&results, true),
            "skipped stale_context (1/2 succeeded; observe a fresh frame before acting; \
             do not replay confirmed or uncertain effects)"
        );
    }
}
