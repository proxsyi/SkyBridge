//! # `sky-bridge-protocol`
//!
//! Standalone, 100% agent-agnostic Rust SDK implementing the complete **Skydive Transceiver v1**
//! (`https+skydive-v1://` -> HTTP `201 Created` SDP signaling + WebRTC `opus/48000/2` +
//! `H264/90000` `42e01f` with Annex-B `STIME\x03` / `SVIEW\x01` SEI + pre-negotiated SCTP
//! DataChannel `"skydive-events"` `id = 0`) server gateway and client simulator.

pub mod audio_codec;
pub mod bootstrap;
pub mod cert;
pub mod events;
pub mod h264_sei;
pub mod guardian;
pub mod og_compiler;
pub mod outcome_verifier;
pub mod proxy;
pub mod session_traffic;
pub mod sim_client;
pub mod task_store;
pub mod webrtc_peer;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::oneshot;

pub use bootstrap::{axum_router, serve_gateway, serve_router};
pub use cert::{
    CA_CERT_FILENAME, CA_KEY_FILENAME, DEFAULT_CERT_SUBDIR, LEAF_CERT_FILENAME, LEAF_KEY_FILENAME,
    LEAF_VALIDITY_DAYS, LocalTlsCertBundle, MAX_ACCEPTED_LEAF_VALIDITY_DAYS,
    build_rustls_tls_acceptor, default_cert_dir, ensure_local_tls_certs, generate_local_tls_certs,
    load_rustls_tls_acceptor, parse_cert_chain_pem, parse_x509_validity_unix,
};
pub use proxy::{
    PerAppSplitProxy, PerAppSplitProxyConfig, ProcessIdentity, ProxyGatewayOptions, ProxyStats,
    RunningSocks5Proxy, RunningSplitProxy, Socks5LoopbackProxy, Socks5Stats,
    connect_verified_upstream_bypassing_etc_hosts, lookup_local_tcp_owner,
    resolve_ipv4_bypassing_etc_hosts, resolve_or_init_tls_acceptor, serve_gateway_with_proxies,
};
pub use events::{
    BootstrapAnswerEnvelope, BootstrapOfferEnvelope, BootstrapSessionOffer, ClientEvent,
    ClientWireEvent, CommandBatchOutcome, CommandExtensions, CommandPayload, CommandPreview,
    CommandResultItem, CommandUpdate, CoordinateAxis, DrawStyle, FrameTelemetryMetrics,
    FrameTokenTotals, HistorySession, MAX_DATACHANNEL_EVENT_BYTES, MAX_SPOKEN_SUMMARY_BYTES,
    MAX_TYPED_INPUT_BYTES, Point, ServerErrorBody, ServerWireEvent, SessionCloseReason,
    TaskRecord, TaskSource, TaskState, TaskStateCheckpoint, TaskStateFile, TaskStateMutation,
    TaskStateMutationChunk, TaskStateSnapshot, TimingExtensions, unix_now_sec,
};
pub use h264_sei::{
    DecodedVideoFrame, FrameBuffer, H264AccessUnitDecoder, H264FrameEncoder, H264RtpDepacketizer,
    NTP_UNIX_OFFSET_SEC, STIME_V3_UUID, SVIEW_V1_UUID, SkyBridgeSeiMetadata,
    annexb_contains_vcl_slice, build_stime_v3_annexb, build_sview_v1_annexb, current_ntp_q32_32,
    parse_sky_bridge_sei_annexb, rbsp_escape, rbsp_unescape, stime_q32_32_to_ntp_ms,
    unix_ns_to_ntp_q32_32,
};
pub use og_compiler::{
    OgCompiledLine, OgTurnStreamer, OgTurnSummary, TurnCommandTimes,
    build_screen_note_ink_commands, compile_og_line, sanitize_ink_label_lines,
};
pub use task_store::{TaskStateStore, truncate_utf8_bytes};

use crate::webrtc_peer::{SessionInner, close_session_inner};

/// HTTP/HTTPS + WebRTC signaling gateway configuration.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub host: String,
    pub port: u16,
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
    /// Optional STUN/TURN URLs (leave empty on localhost/LAN for sub-5ms host-candidate ICE gathering).
    pub ice_urls: Vec<String>,
    /// Optional fixed local UDP port (`127.0.0.1:<port>`) for WebRTC ICE `UDPMuxDefault`.
    /// When set, all WebRTC sessions multiplex media & DataChannel traffic onto this single fixed
    /// loopback UDP port (enabling clean SSH UDP-over-TCP tunneling without a TURN server).
    pub udp_mux_port: Option<u16>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8765,
            tls_cert_path: None,
            tls_key_path: None,
            ice_urls: Vec::new(),
            udp_mux_port: None,
        }
    }
}

/// Pluggable backend factory implemented by any custom agent orchestrator.
#[async_trait]
pub trait SkyBridgeAgentBackend: Send + Sync + 'static {
    async fn on_session_started(
        &self,
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> Result<Arc<dyn SkyBridgeSessionHandler>>;
}

/// Per-session event handler receiving decoded audio, H.264 frames with `STIME\x03` `capture_ntp_ms`,
/// typed prompts, command execution results, and barge-in signals.
#[async_trait]
pub trait SkyBridgeSessionHandler: Send + Sync + 'static {
    async fn on_event(&self, event: ClientEvent) -> Result<()>;

    async fn on_closed(&self, reason: String) -> Result<()> {
        let _ = reason;
        Ok(())
    }
}

/// Thread-safe handle allowing an agent orchestrator to inspect fresh video frames, stream 4-phase
/// `computer.commands` (`begin` / `delta` / `ready` / `cancelled`),
/// manage HUD tasks (`memory.update`), and preempt in-flight commands on barge-in.
#[derive(Clone)]
pub struct SessionHandle {
    pub(crate) inner: Arc<SessionInner>,
}

/// A shared, irreversible admission fence for sessions owned by one profile.
#[derive(Default)]
pub struct DispatchGate(std::sync::Mutex<bool>, std::sync::Mutex<Option<std::time::Instant>>);

pub const LIMIT_CODE: &str = "rate_limit_exceeded";
pub const LIMIT_MESSAGE: &str = "Your limits have been reached. Switch models in SkyBridge Settings.";

impl DispatchGate {
    /// Short-lived notice for the usage poll, not a dispatch or authorization decision.
    pub fn limit_reached(&self) -> bool {
        self.1.lock().unwrap_or_else(|e| e.into_inner())
            .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(60))
    }

    /// Prevent new command admissions. Already admitted writes can still finish.
    pub fn retire(&self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = true;
    }
}

impl SessionHandle {
    /// Bind once during session setup, before giving the backend its handle.
    pub fn bind_dispatch_gate(&self, gate: Arc<DispatchGate>) -> anyhow::Result<()> {
        self.inner.dispatch_gate.set(gate).map_err(|_| anyhow::anyhow!("dispatch gate already bound"))
    }

    /// True from the moment transport teardown starts, before receipt waiters are dropped.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn session_id(&self) -> &str {
        &self.inner.session_id
    }

    /// Latest decoded H.264 frame whose `capture_ntp_ms` passes the post-nack `+51 ms` freshness fence.
    pub fn latest_frame(&self) -> Option<Arc<DecodedVideoFrame>> {
        self.inner.frames.latest_fresh()
    }

    /// Latest decoded H.264 frame regardless of the post-nack freshness fence.
    pub fn latest_frame_unfiltered(&self) -> Option<Arc<DecodedVideoFrame>> {
        self.inner.frames.latest_unfiltered()
    }

    /// Await a decoded H.264 frame with `capture_ntp_ms > after_ntp_ms` AND `>= min_fresh_ntp_ms()`.
    pub async fn wait_fresh_frame(
        &self,
        after_ntp_ms: i64,
        timeout: Duration,
    ) -> Option<Arc<DecodedVideoFrame>> {
        self.inner.frames.wait_fresh_after(after_ntp_ms, timeout).await
    }

    /// Give a lost peer time to disconnect before reporting a video stall. Even a
    /// repeated timestamp indicates traffic, but never authorizes another action.
    pub async fn wait_for_video_or_disconnect_timeout(&self) {
        use crate::webrtc_peer::{ICE_DISCONNECT, ICE_KEEPALIVE};
        let _ = tokio::time::timeout(
            ICE_DISCONNECT + ICE_KEEPALIVE,
            self.inner.frames.wait_for_arrival(),
        )
        .await;
    }

    /// Advance the post-interruption frame fence to `latest_seen_ntp_ms + 51`.
    pub fn mark_nack_fence(&self) -> i64 {
        self.inner.frames.mark_nack_fence()
    }

    /// Distinguish interruptions even when no video frame arrives between them.
    pub fn input_epoch(&self) -> u64 {
        self.inner.input_epoch()
    }

    pub fn min_fresh_ntp_ms(&self) -> i64 {
        self.inner.frames.min_fresh_ntp_ms()
    }

    /// Send a `computer.commands` packet with strictly monotonic 1-indexed `batch_seq`.
    /// Returns `Some(oneshot::Receiver<CommandBatchOutcome>)` iff `updates` contains `>= 1` terminal (`ready`/`cancelled`) update.
    pub async fn send_command_updates(
        &self,
        updates: Vec<CommandUpdate>,
    ) -> Result<Option<oneshot::Receiver<CommandBatchOutcome>>> {
        let (_seq, rx) = self.inner.send_command_updates(updates, true, None).await?;
        Ok(rx)
    }

    /// Send a `computer.commands` packet without registering a `computer.command.results` waiter; returns assigned `batch_seq`.
    pub async fn send_command_updates_nowait(&self, updates: Vec<CommandUpdate>) -> Result<u64> {
        let (seq, _) = self.inner.send_command_updates(updates, false, None).await?;
        Ok(seq)
    }

    /// Create an incremental `"og"` SSE -> `begin`/`delta`/`ready` streamer pinned to `capture_ntp_ms`.
    pub fn new_og_turn_streamer(&self, capture_ntp_ms: i64) -> OgTurnStreamer {
        OgTurnStreamer::new(self.clone(), capture_ntp_ms)
    }

    /// Request immediate screen inspection (`computer.inspect`) and an H.264 IDR keyframe (RTCP `PLI`),
    /// required by `Skydive.app` when starting a typed-only session without live voice streaming
    /// or when `ScreenCaptureKit` pauses frame emission on a completely static desktop.
    pub async fn request_screen_inspect(&self) -> Result<()> {
        self.inner.request_screen_inspect().await
    }

    /// Returns `true` iff at least one 3-phase `op: "begin"` command (e.g. `LiveTyping`) is
    /// currently open on the wire without a matching `ready` or `cancelled` terminal update.
    pub async fn has_in_flight_begins(&self) -> bool {
        !self.inner.in_flight_begins.lock().await.is_empty()
    }

    /// Cancel any `begin`'d-but-unfinalized commands (`op: "cancelled"`) and release any held modifiers.
    pub async fn abort_in_flight(&self) -> Result<()> {
        self.inner.abort_in_flight().await
    }

    /// Emit `computer.stop` (`CommandPayload::Stop {}`) immediately so the client halts any queued desktop actions.
    pub async fn send_stop(&self) -> Result<()> {
        let ntp = self.latest_frame_unfiltered().map(|f| f.capture_ntp_ms);
        let cmd_id = format!("cmd_stop_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let _ = self
            .send_command_updates_nowait(vec![CommandUpdate::Ready {
                command_id: cmd_id,
                input_video_capture_ntp_ms: ntp,
                command: CommandPayload::Stop {},
            }])
            .await?;
        Ok(())
    }

    /// Apply a rejection while the caller holds its task replacement lock.
    pub fn record_peer_error(
        &self,
        current: Option<(u64, &guardian::TaskInputPolicy)>,
        command_id: Option<&str>,
        detail: String,
        feedback: &mut Vec<String>,
    ) {
        if let Some((task_id, policy)) = current {
            if command_id.is_some_and(|id| self.inner.issued_by_prior_task(id, task_id)) {
                return;
            }
            policy.revoke_submission();
        }
        if feedback.len() < 8 && !feedback.contains(&detail) {
            feedback.push(detail);
        }
    }

    /// Allocate a monotonically increasing task ID from `TaskStateStore`.
    pub async fn allocate_task_id(&self) -> u64 {
        self.inner.tasks.lock().await.allocate_task_id()
    }

    /// Upsert a `TaskRecord` (`typed` or `spoken_summary <= 512 B`) and emit `memory.update` (`TaskStateMutation`).
    pub async fn upsert_task(
        &self,
        task: TaskRecord,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        self.inner.upsert_task(task, origin_event_id).await
    }

    /// Install an active `record` and close the task it supersedes in one `memory.update` revision.
    /// Call this instead of `cancel_task` followed by `upsert_task`, which exposes an idle state.
    pub async fn replace_task(
        &self,
        record: TaskRecord,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        self.inner.replace_task(record, origin_event_id).await
    }

    /// Returns the ID of any currently `TaskState::Active` task in `TaskStateStore`.
    pub async fn active_task_id(&self) -> Option<u64> {
        self.inner.tasks.lock().await.active_task().map(|t| t.id)
    }

    /// Transition `task_id` to `TaskState::Done` and emit `memory.update`.
    pub async fn finish_task(
        &self,
        task_id: u64,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        self.inner.finish_task(task_id, origin_event_id, None).await
    }

    /// Close an interrupted task without a success update or a transient error.
    pub async fn cancel_task(
        &self,
        task_id: u64,
        origin_event_id: Option<String>,
        superseded: bool,
    ) -> Result<Option<u64>> {
        let reason = if superseded { task_store::SUPERSEDED_REASON } else { "Cancelled" };
        self.inner.finish_task(task_id, origin_event_id, Some(reason)).await
    }

    /// End the active display without reporting either success or failure.
    pub async fn wait_for_input(&self, task_id: u64) -> Result<()> {
        self.inner.finish_task(task_id, None, Some("Waiting for your reply")).await?
            .ok_or_else(|| anyhow::anyhow!("missing task during handoff"))?;
        Ok(())
    }

    /// Report a short public error before closing its task. Keep the reason on the
    /// final update even for clients that do not display transient errors.
    pub async fn fail_task(
        &self,
        task_id: u64,
        origin_event_id: Option<String>,
        code: &'static str,
        message: &'static str,
    ) -> Result<Option<u64>> {
        let notice = self.send_error(message, Some(code), origin_event_id.as_deref()).await;
        let finished = self.inner.finish_task(task_id, origin_event_id, Some(message)).await?;
        notice?;
        Ok(finished)
    }

    /// Delete `task_id` from `TaskStateStore` (`delete_task_ids`) and emit `memory.update`.
    pub async fn delete_task(
        &self,
        task_id: u64,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        self.inner.delete_task(task_id, origin_event_id).await
    }

    /// Upsert a `TaskStateFile` (`upsert_files` in `memory.update` for `SkydiveNotesWindow`).
    pub async fn upsert_file(
        &self,
        file: TaskStateFile,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        self.inner.upsert_file(file, origin_event_id).await
    }

    /// Upsert a UTF-8 Markdown note file into `TaskStateStore` (`upsert_files`) and emit `memory.update`.
    pub async fn upsert_markdown_note(
        &self,
        file_id: impl Into<String>,
        owner_task_id: Option<u64>,
        markdown: &str,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        self.inner
            .upsert_markdown_note(file_id.into(), owner_task_id, markdown, origin_event_id)
            .await
    }

    /// Delete a note file (`delete_file_ids`) and emit `memory.update`.
    pub async fn delete_file(
        &self,
        file_id: &str,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        self.inner.delete_file(file_id, origin_event_id).await
    }

    /// Upsert a structured history item (`upsert_items`) and emit `memory.update`.
    pub async fn upsert_item(
        &self,
        item: serde_json::Value,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        self.inner.upsert_item(item, origin_event_id).await
    }

    /// Delete a history item (`delete_item_ids`) and emit `memory.update`.
    pub async fn delete_item(
        &self,
        item_id: &str,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        self.inner.delete_item(item_id, origin_event_id).await
    }

    /// Print a native `Skydive.app` note with a background only for an explicit color
    /// directly onto the user's desktop screen!
    pub async fn print_screen_note(
        &self,
        at: Point,
        text: &str,
        bg_color: Option<&str>,
        text_color: Option<&str>,
        size: Option<f64>,
        capture_ntp_ms: Option<i64>,
    ) -> Result<()> {
        let ntp = capture_ntp_ms.or_else(|| self.latest_frame_unfiltered().map(|f| f.capture_ntp_ms));
        let payloads = build_screen_note_ink_commands(at, text, bg_color, text_color, size);
        if payloads.is_empty() {
            return Ok(());
        }
        let prefix = format!("cmd_note_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let updates: Vec<CommandUpdate> = payloads
            .into_iter()
            .enumerate()
            .map(|(i, command)| CommandUpdate::Ready {
                command_id: format!("{prefix}_{}", i + 1),
                input_video_capture_ntp_ms: ntp,
                command,
            })
            .collect();
        let _ = self.send_command_updates_nowait(updates).await?;
        Ok(())
    }

    /// Clear all on-screen ink strokes, floating `text1` notes, platters, and shapes (`computer.annotations.clear`).
    pub async fn clear_annotations(&self, capture_ntp_ms: Option<i64>) -> Result<()> {
        let ntp = capture_ntp_ms.or_else(|| self.latest_frame_unfiltered().map(|f| f.capture_ntp_ms));
        let cmd_id = format!("cmd_clear_{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
        let _ = self
            .send_command_updates_nowait(vec![CommandUpdate::Ready {
                command_id: cmd_id,
                input_video_capture_ntp_ms: ntp,
                command: CommandPayload::AnnotationsClear {},
            }])
            .await?;
        Ok(())
    }

    /// Update the floating Skydive HUD pill/cursor status label (`computer.label.updated`).
    pub async fn update_cursor_label(&self, label_id: &str, title: Option<&str>) -> Result<()> {
        self.inner
            .send_wire_event(&ServerWireEvent::ComputerLabelUpdated {
                label_id: label_id.to_string(),
                title: title.map(str::to_string),
            })
            .await
    }

    pub async fn send_safety_started(&self, check_id: &str) -> Result<()> {
        self.inner
            .send_wire_event(&ServerWireEvent::ComputerSafetyStarted {
                check_id: check_id.to_string(),
            })
            .await
    }

    pub async fn send_safety_finished(
        &self,
        check_id: &str,
        outcome: &str,
        explanation: Option<&str>,
    ) -> Result<()> {
        self.inner
            .send_wire_event(&ServerWireEvent::ComputerSafetyFinished {
                check_id: check_id.to_string(),
                outcome: outcome.to_string(),
                explanation: explanation.map(str::to_string),
            })
            .await
    }

    pub async fn send_inspect_started(&self, capture_ntp_ms: i64) -> Result<()> {
        self.inner
            .send_wire_event(&ServerWireEvent::ComputerInspectStarted {
                input_video_capture_ntp_ms: capture_ntp_ms,
            })
            .await
    }

    pub async fn send_frame_telemetry(
        &self,
        frame_id: u64,
        capture_ntp_ms: i64,
        service_metrics: BTreeMap<String, f64>,
        engine_metrics: BTreeMap<String, f64>,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
    ) -> Result<()> {
        self.inner
            .send_telemetry(
                frame_id,
                capture_ntp_ms,
                service_metrics,
                engine_metrics,
                input_tokens,
                output_tokens,
            )
            .await
    }

    pub async fn send_error(
        &self,
        message: &str,
        code: Option<&str>,
        client_event_id: Option<&str>,
    ) -> Result<()> {
        if code == Some(LIMIT_CODE) {
            if let Some(gate) = self.inner.dispatch_gate.get() {
                *gate.1.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::time::Instant::now());
            }
        }
        self.inner.send_error(message, code, client_event_id).await
    }

    pub async fn close_session(&self, reason: SessionCloseReason) -> Result<()> {
        close_session_inner(&self.inner, reason).await?;
        Ok(())
    }
}

async fn wait_for_handshake<T>(
    changed: &tokio::sync::Notify,
    mut state: impl FnMut() -> Option<T>,
) -> T {
    loop {
        // A broadcast stores no permit for future waiters. Subscribe before reading state.
        let notified = changed.notified();
        if let Some(outcome) = state() {
            return outcome;
        }
        notified.await;
    }
}

#[cfg(test)]
#[test]
fn handshake_wakeup_during_state_check_is_not_lost() {
    use futures_util::FutureExt;
    use std::sync::atomic::{AtomicBool, Ordering};

    let changed = tokio::sync::Notify::new();
    let ready = AtomicBool::new(false);
    let wait = wait_for_handshake(&changed, || {
        let observed = ready.load(Ordering::Acquire);
        if !observed {
            // Publish after the stale read but before the waiter can suspend.
            ready.store(true, Ordering::Release);
            changed.notify_waiters();
        }
        observed.then_some(())
    });
    assert_eq!(wait.now_or_never(), Some(()), "lost handshake broadcast");
}
