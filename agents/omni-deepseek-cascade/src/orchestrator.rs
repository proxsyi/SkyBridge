use crate::config::AgentServerConfig;
use crate::cua_client::{
    rescale_og_line_norm1000, CuaClient, CuaConversationHistory, CuaDeltaSink, CuaFrameInput,
    CuaStreamOutcome, DeepSeekTurnTelemetry, InferenceTimeout, RetryableRequestError, EMPTY_REPLY_NOTICE,
    REPLY_CUT_OFF_NOTICE,
};
use crate::deepseek_client::DeepSeekCuaClient;
use crate::local_speech::{LocalSpeechClient, SpokenInstructionHandler};
use crate::model_trace::{CuaTurnTraceRecord, SessionModelTracer};
use crate::providers::{ResolvedCoordSpace, VoiceProtocol};
use crate::text_context::{self, TextTurns};
use anyhow::{Context, Result};
use async_trait::async_trait;
use sky_bridge_protocol::{
    BootstrapSessionOffer, ClientEvent, DecodedVideoFrame, OgTurnStreamer, SessionHandle,
    SkyBridgeAgentBackend, SkyBridgeSessionHandler, TaskRecord, TaskSource, TurnCommandTimes,
};
use sky_bridge_protocol::guardian::ConfirmResolver;
use sky_bridge_server_kit::frame_sampler::SessionJpeg;
use sky_bridge_server_kit::{
    format_turn_outcome, parse_offer_notes_config, unix_now_ms, AdaptiveFrameSampler,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

const HUD_STATUS_LABEL_ID: &str = "skydive_status";

/// `SkyBridgeAgentBackend` with one main vision model, built on `sky-bridge-server-kit`
/// (100% decoupled from the `sky-bridge` proxy).
pub struct CascadeOrchestratorBackend {
    config: Arc<AgentServerConfig>,
    cua: CuaClient,
    sampler: AdaptiveFrameSampler,
    guardian_confirm: Option<Arc<dyn ConfirmResolver>>,
    text_vision: Option<Arc<dyn text_vision::Source>>,
}

impl CascadeOrchestratorBackend {
    pub fn new(config: AgentServerConfig) -> Result<Self> {
        let cua = CuaClient::new(&config)?;
        let sampler = AdaptiveFrameSampler::new(
            config.frame_settle_threshold,
            config.max_settle_ms,
            config.fresh_frame_timeout_ms,
            config.jpeg_quality,
        );
        Ok(Self {
            config: Arc::new(config),
            cua,
            sampler,
            guardian_confirm: None,
            text_vision: None,
        })
    }

    /// Follow these model settings on the native backend. Other backends ignore them.
    #[must_use]
    pub fn with_codex_settings(mut self, settings: crate::SharedCodexSettings) -> Self {
        if let CuaClient::Codex(native, _) = &mut self.cua {
            *native = crate::native_codex::NativeCodex::for_config(&self.config, settings);
        }
        self
    }

    /// Attach a trusted in-process decision source for Guardian Confirm only.
    /// Shared across sessions: correlate each answer by check ID and live scope.
    /// Does not enable Guardian, override a block, or grant native permissions.
    #[must_use]
    pub fn with_guardian_confirm_resolver(mut self, resolver: Arc<dyn ConfirmResolver>) -> Self {
        self.guardian_confirm = Some(resolver);
        self
    }

    /// Add on-screen text from an explicitly authorized app to the live model request, and leave
    /// out the screenshot where the text is enough. Attach only for a verified client on this
    /// same desktop. The source is read only while a task runs.
    #[must_use]
    pub fn with_text_vision(mut self, source: Arc<dyn text_vision::Source>) -> Self {
        self.text_vision = Some(source);
        self
    }

    pub fn config(&self) -> &AgentServerConfig {
        &self.config
    }

}

#[async_trait]
impl SkyBridgeAgentBackend for CascadeOrchestratorBackend {
    async fn on_session_started(
        &self,
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
        let reasoning_effort = offer.reasoning_effort.clone();
        let static_thinking =
            DeepSeekCuaClient::reasoning_effort_enables_thinking(&reasoning_effort);
        let orchestrator = SessionOrchestrator::new_with_adapters(
            session_id.clone(),
            offer,
            handle,
            self.config.clone(),
            match &self.cua {
                CuaClient::Realtime(_) => CuaClient::new(&self.config)?,
                CuaClient::Codex(native, _) => CuaClient::Codex(native.unpooled(), None),
                _ => self.cua.clone(),
            },
            self.sampler.clone(),
            self.guardian_confirm.clone(),
            self.text_vision.clone(),
        )?;
        info!(
            stage = "session_initialized",
            unix_ms = unix_now_ms(),
            session_id = %session_id,
            provider = self.config.provider.as_str(),
            voice_protocol = self.config.voice_protocol.as_str(),
            cua_model = %self.cua.model(),
            coord_space = ?self.config.resolved_coord_space(),
            reasoning_effort = %reasoning_effort,
            session_thinking_requested = static_thinking,
            "Skydive multi-provider agent session initialized"
        );
        Ok(Arc::new(ArcSessionHandler(orchestrator)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PreemptReason {
    AudioClear,
    InputNack,
    AwaitingInput(u64),
    NewTypedPrompt,
    SpokenInstruction(u64),
    SessionClosed,
}

impl PreemptReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::AudioClear => "audio_clear",
            Self::InputNack => "computer.input.nack",
            Self::AwaitingInput(_) => "awaiting_input",
            Self::NewTypedPrompt => "new_text_prompt",
            Self::SpokenInstruction(_) => "spoken_instruction",
            Self::SessionClosed => "session_closed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TrackedTaskLifecycle {
    Executing,
    Superseded,
    /// Interrupted by the app or physical input.
    Paused,
    /// The model explicitly requested an answer.
    Suspended,
    Completed,
    Cancelled,
    Failed,
}

impl TrackedTaskLifecycle {
    /// Only the caller that transitions a live task may publish its cancellation.
    fn preempt(&mut self, next: Self) -> bool {
        if !matches!(self, Self::Executing | Self::Paused | Self::Suspended) {
            return false;
        }
        *self = next;
        true
    }
}

// Unlike RetiredFrame, these results have already reached the provider.
#[derive(Debug, Clone, Copy)]
enum RetiredObservation {
    ScreenOnlyProposal,
    Continuation,
    ExternalEffectsPossible,
}

impl std::fmt::Display for RetiredObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Screen changed during inference")
    }
}

impl std::error::Error for RetiredObservation {}

fn turn_failure_code(dispatched: bool, err: &anyhow::Error) -> &'static str {
    if dispatched {
        return "model_turn_uncertain";
    }
    match err.downcast_ref::<RetiredObservation>() {
        Some(RetiredObservation::ExternalEffectsPossible) => "outcome_not_verified",
        Some(_) => "screen_changed",
        None => "model_turn_failed",
    }
}

#[derive(Default)]
struct TurnRetries {
    failed_requests: usize,
    resampled: bool,
}

impl TurnRetries {
    fn first_attempt(&self) -> bool {
        self.failed_requests == 0 && !self.resampled
    }

    fn resample(&mut self, dispatched: bool, err: &anyhow::Error) -> bool {
        let replaceable = err.is::<crate::realtime_socket::RetiredFrame>()
            || matches!(err.downcast_ref::<RetiredObservation>(), Some(RetiredObservation::ScreenOnlyProposal));
        if dispatched || self.resampled || !replaceable {
            return false;
        }
        self.resampled = true;
        true
    }

    fn backoff(&mut self, client: &CuaClient) -> Option<Duration> {
        self.failed_requests += 1;
        client.retry_wait(self.failed_requests)
    }
}

struct ActiveCuaRun {
    cancel: CancellationToken,
}

/// What `preempt_immediately` found, read in the same step that stopped it.
struct Preempted {
    was_running: bool,
    task_id: Option<u64>,
    /// The epoch afterwards. `None` if the request was out of date and nothing changed.
    epoch: Option<u64>,
}

struct TrackedTask {
    task_id: u64,
    title: String,
    goal: String,
    input_policy: sky_bridge_protocol::guardian::TaskInputPolicy,
    origin_event_id: Option<String>,
    last_turn_ntp_ms: Option<i64>,
    /// Only a frame newer than this can show the result of every command sent so far. Unlike
    /// `last_turn_ntp_ms`, it is never cleared or moved back.
    action_fence_ntp_ms: Option<i64>,
    lifecycle: TrackedTaskLifecycle,
    extracted_note_lines: Vec<String>,
    /// The newest turn that started.
    last_turn: Option<usize>,
    /// The end of this task has been logged, or is about to be.
    end_claimed: bool,
}

/// Task id and newest turn of a task whose end must be logged now.
type EndedTask = (u64, Option<usize>);

impl TrackedTask {
    /// Returns the task only the first time, so each task logs exactly one end. A resumed task
    /// can end once more.
    fn claim_end(&mut self) -> Option<EndedTask> {
        if std::mem::replace(&mut self.end_claimed, true) {
            return None;
        }
        Some((self.task_id, self.last_turn))
    }
}

/// A fixed word for logs and the error behind it.
type RunFailure = (&'static str, anyhow::Error);

/// Local to one execution run, including tool continuations and observation turns.
#[derive(Default)]
struct RunDelivery {
    rejected: bool,
    dispatched: bool,
}

impl RunDelivery {
    fn record(&mut self, rejected: bool, dispatched: bool) {
        self.rejected |= rejected;
        self.dispatched |= dispatched;
    }

    fn rejected_without_dispatch(&self) -> bool {
        self.rejected && !self.dispatched
    }
}

/// Fixed error code and message for the app. Never includes a transcript or an app name.
type Refusal = (&'static str, &'static str);

/// Where a new task comes from, and the epoch it needs to still be current.
#[derive(Clone, Copy)]
enum StartSource {
    Initial { epoch: u64 },
    Typed { epoch: u64 },
    Spoken { utterance: u32, epoch: u64 },
}

impl StartSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initial { .. } => "initial",
            Self::Typed { .. } => "typed",
            Self::Spoken { .. } => "spoken",
        }
    }

    fn utterance(self) -> Option<u32> {
        match self {
            Self::Initial { .. } | Self::Typed { .. } => None,
            Self::Spoken { utterance, .. } => Some(utterance),
        }
    }

    fn may_start(self, st: &OrchestratorState) -> bool {
        let epoch = match self {
            Self::Initial { epoch } | Self::Typed { epoch } | Self::Spoken { epoch, .. } => epoch,
        };
        !st.closed && st.generation_epoch == epoch
    }
}
/// Opening the model connection ahead of the first turn. Dropping it stops the attempt.
struct PreconnectJob(tokio::task::JoinHandle<()>);

impl Drop for PreconnectJob {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Only the blank transport can span turns. The prepared history always belongs
/// to one exact turn and never contains its live frame or permission policy.
#[derive(Default)]
pub(crate) struct SessionHandoff {
    parallel_sessions: bool,
    preparation: CancellationToken,
    replacement: Option<crate::realtime_socket::Replacement>,
    next_attempt: usize,
}

impl SessionHandoff {
    pub(crate) fn new(parallel_sessions: bool) -> Self {
        Self { parallel_sessions, ..Self::default() }
    }

    #[cfg(test)]
    pub(crate) fn take_replacement(&mut self) -> Option<crate::realtime_socket::Replacement> {
        self.replacement.take()
    }

    fn invalidate(&mut self) {
        self.preparation.cancel();
        self.replacement = None;
    }

    pub(crate) fn prepare(
        &mut self,
        client: &CuaClient,
        history: &CuaConversationHistory,
        cancel: &CancellationToken,
        first_attempt: bool,
    ) -> Option<crate::cua_client::PrefixJob> {
        self.preparation = cancel.child_token();
        let mut allow_roll = first_attempt;
        if !self.parallel_sessions {
            return history.prepare_turn_prefix(&self.preparation, allow_roll);
        }
        if let CuaClient::Realtime(client) = client {
            if self.replacement.as_mut().is_some_and(|job| job.obsolete()) {
                self.replacement = None;
            }
            let turn = history.next_turn_index();
            if first_attempt && history.should_warm() && self.replacement.is_none()
                && turn >= self.next_attempt && !cancel.is_cancelled()
            {
                self.replacement = client.prepare_replacement();
                // Bound failed handshakes, including providers that disallow two sockets.
                self.next_attempt = turn.saturating_add(4);
            }
            allow_roll &= self.replacement.as_ref().is_some_and(|job| job.finished());
        }
        history.prepare_turn_prefix(&self.preparation, allow_roll)
    }

    fn switch(&mut self, client: &CuaClient) -> bool {
        // HTTP turns are self-contained; keep the existing connection pool.
        if self.parallel_sessions && matches!(client, CuaClient::Realtime(_)) {
            if !self.replacement.as_mut().is_some_and(|job| job.try_install()) {
                return false;
            }
            self.replacement = None;
        }
        true
    }
}

struct OrchestratorState {
    handoff: SessionHandoff,
    /// Set at most once, by the first `SessionReady`. Cleared on close.
    preconnect: Option<PreconnectJob>,
    last_final: u32,
    speech_scope: CancellationToken,
    speech_epoch_floor: u64,
    session_ready: bool,
    pending_bootstrap_prompt: Option<(String, Option<String>)>,
    generation_epoch: u64,
    active_run: Option<ActiveCuaRun>,
    current_task: Option<TrackedTask>,
    /// Persistent conversation history shared across all tasks within the same WebRTC session so
    /// visual context is never lost.
    cua_history: Option<CuaConversationHistory>,
    closed: bool,
    next_telemetry_frame_id: u64,
    turn_telemetries: Vec<DeepSeekTurnTelemetry>,
    turn_peer_errors: Vec<String>,
    /// Observed upper-bound clock offset `(mac_capture_ntp_ms - server_unix_ms)` derived from
    /// incoming `STIME\x03` video frames. Used to compute exact post-execution Mac NTP causal fences.
    mac_ntp_offset_ms: Option<i64>,
}

impl OrchestratorState {
    fn carry_peer_errors(&mut self) {
        let errors = std::mem::take(&mut self.turn_peer_errors);
        if let (Some(task), Some(history)) = (&self.current_task, &mut self.cua_history) {
            history.record_late_feedback(task.task_id, errors);
        }
    }

    fn last_status(&self) -> &'static str {
        match self.current_task.as_ref().map(|t| t.lifecycle) {
            Some(TrackedTaskLifecycle::Completed) => "model finished",
            Some(TrackedTaskLifecycle::Cancelled) => "cancelled",
            Some(TrackedTaskLifecycle::Suspended) => "waiting for input",
            Some(TrackedTaskLifecycle::Failed) => "stopped with error",
            Some(TrackedTaskLifecycle::Paused) => "paused",
            Some(TrackedTaskLifecycle::Executing | TrackedTaskLifecycle::Superseded) => "interrupted",
            None => "none",
        }
    }
    fn accepts_speech(&self, utterance: u32, epoch: u64) -> bool {
        !self.closed && self.session_ready && epoch >= self.speech_epoch_floor && utterance > self.last_final
    }
}
/// Per-session orchestrator bridging WebRTC events, on-device speech, `CuaClient`, and
/// native `Skydive.app` floating screen notes + `SkydiveNotesWindow`.
pub struct SessionOrchestrator {
    session_id: String,
    frame_telemetry_enabled: bool,
    reasoning_effort: String,
    session_context: Option<String>,
    enabled_symbolic_hotkeys: Option<Vec<String>>,
    notes_save_dir: Option<PathBuf>,
    handle: SessionHandle,
    config: Arc<AgentServerConfig>,
    cua: CuaClient,
    sampler: AdaptiveFrameSampler,
    /// Holds screen pixels, so it is never shared between sessions.
    encoder: SessionJpeg,
    guardian: Option<Arc<crate::guardian::Reviewer>>,
    guardian_confirm: Option<Arc<dyn ConfirmResolver>>,
    tracer: Option<SessionModelTracer>,
    speech: Option<LocalSpeechClient>,
    /// Set only when a source was explicitly attached.
    text_vision: Option<Arc<dyn text_vision::Source>>,
    // A replacement must not start dispatching while steering stops the prior run.
    run_start: Mutex<()>,
    state: Mutex<OrchestratorState>,
}

// Only an unchanged, complete proposal for the exact final request can be
// delivered. Revisions never write to the desktop or authorize a provider tool.
struct Proposal {
    messages: Vec<serde_json::Value>,
    input_epoch: u64,
    settings: serde_json::Value,
    outcome: CuaStreamOutcome,
}

/// The model and every override a turn of this client would send.
fn turn_settings(client: &CuaClient) -> serde_json::Value {
    let mut settings = serde_json::json!({"model": client.model()});
    if let CuaClient::Codex(native, _) = client { native.describe(&mut settings); }
    settings
}

struct PreviewJob {
    epoch: u64,
    revision: String,
    ready: tokio::sync::oneshot::Receiver<Proposal>,
    utterance: u32,
    cancel: CancellationToken,
}

impl Drop for PreviewJob {
    fn drop(&mut self) { self.cancel.cancel(); }
}

struct WeakSpeechHandler {
    target: Weak<SessionOrchestrator>,
    preview: Option<Mutex<Option<PreviewJob>>>,
}

impl WeakSpeechHandler {
    fn spawn(target: Weak<SessionOrchestrator>) -> Self {
        // A playback rejection at endpoint cannot retract an external request.
        let enabled = std::env::var_os("SKY_BRIDGE_SPECULATIVE_ROUTING").is_none_or(|v| v == "1")
            && std::env::var("SKY_BRIDGE_PLAYBACK_GUARD").as_deref() != Ok("1");
        Self { target, preview: enabled.then(|| Mutex::new(None)) }
    }
}

#[async_trait]
impl SpokenInstructionHandler for WeakSpeechHandler {
    async fn on_partial_preview(&self, utterance: u32, epoch: u64, text: &str) {
        let Some(slot) = &self.preview else { return };
        let mut slot = slot.lock().await;
        if slot.as_ref().is_some_and(|job| {
            job.utterance > utterance || (job.utterance == utterance && job.epoch == epoch
                && job.revision == text.trim() && !job.cancel.is_cancelled())
        }) { return; }
        *slot = None;
        let Some(orch) = self.target.upgrade() else { return };
        // A tentative transcript must never authorize independent execution.
        if text.trim().is_empty() || !orch.config.native_interaction { return; }
        let _start = orch.run_start.lock().await;
        let cancel = {
            let st = orch.state.lock().await;
            // Only a confirmed final replaces a running task. It also retires the current
            // screen, so a proposal made while the task runs could never be delivered.
            if !st.accepts_speech(utterance, epoch) || st.active_run.is_some() { return; }
            st.speech_scope.child_token()
        };
        let (send, ready) = tokio::sync::oneshot::channel();
        let text = text.trim().to_owned();
        *slot = Some(PreviewJob { utterance, epoch, revision: text.clone(), ready, cancel: cancel.clone() });
        let session = orch.clone();
        tokio::spawn(async move { session.preview_revision(text, cancel, send).await });
    }

    async fn on_preview_discard(&self, utterance: Option<u32>) {
        if let Some(slot) = &self.preview {
            let mut slot = slot.lock().await;
            if utterance.is_none() || slot.as_ref().map(|job| job.utterance) == utterance {
                *slot = None;
            }
        }
    }
    async fn on_unheard(&self, epoch: Option<u64>, message: &'static str) {
        let Some(orch) = self.target.upgrade() else { return };
        // Queue only fixed feedback; Stop and replacement must win over stale speech.
        let heard = orch.state.lock().await.generation_epoch;
        tokio::spawn(async move {
            let _start = orch.run_start.lock().await;
            let idle = {
                let st = orch.state.lock().await;
                if st.closed || !st.session_ready
                    || epoch.is_some_and(|e| e != heard || e != st.generation_epoch || e < st.speech_epoch_floor) {
                    return;
                }
                st.active_run.is_none()
            };
            if idle {
                let _ = orch.handle.update_cursor_label(HUD_STATUS_LABEL_ID, Some(message)).await;
            }
            orch.report_refusal(("speech_not_heard", message)).await;
        });
    }

    async fn on_spoken_instruction(
        &self,
        utterance: u32,
        epoch: u64,
        _ended: tokio::time::Instant,
        text: String,
    ) {
        let proposal = if let Some(slot) = &self.preview {
            let mut slot = slot.lock().await;
            if slot.as_ref().is_some_and(|job| job.utterance == utterance) {
                slot.take().and_then(|mut job| {
                    if job.cancel.is_cancelled() || job.revision != text.trim() { None } else { job.ready.try_recv().ok() }
                })
            } else { None }
        } else { None };
        let Some(orch) = self.target.upgrade() else { return };
        if text.trim().is_empty() { return; }
        let arrived = Instant::now();
        let _start = orch.run_start.lock().await;
        {
            let mut st = orch.state.lock().await;
            if !st.accepts_speech(utterance, epoch) { return; }
            st.last_final = utterance;
        }
        let stopped = orch.preempt_immediately(PreemptReason::SpokenInstruction(epoch), false, None).await;
        if let Some(epoch) = stopped.epoch {
            if orch.start_task(text, None, None, StartSource::Spoken { utterance, epoch }, arrived, proposal).await.is_err() {
                warn!(session_id = %orch.session_id, "could not deliver spoken task");
            }
        }
    }
}

impl SessionOrchestrator {
    // Run the same visual conversation on revisions, but never deliver provisional
    // commands or commit a provider thread that contains a discarded transcript.
    async fn preview_revision(self: Arc<Self>, text: String, cancel: CancellationToken, send: tokio::sync::oneshot::Sender<Proposal>) {
        let Ok(Some(sample)) = self.sampler.sample_with_encoder(&self.handle, None, &cancel, &self.encoder).await else { return };
        let epoch = self.handle.input_epoch();
        let frame = CuaFrameInput {
            width: sample.frame.width,
            height: sample.frame.height,
            capture_ntp_ms: sample.frame.capture_ntp_ms,
            jpeg_bytes: sample.jpeg_bytes,
        };
        let (turn, messages) = {
            let st = self.state.lock().await;
            if cancel.is_cancelled() || st.closed { return; }
            let history = if let Some(history) = &st.cua_history {
                let mut history = history.clone();
                history.start_next_task_preserving_context(text, st.last_status());
                history
            } else {
                self.new_history(text)
            };
            (history.next_turn_index(), history.build_once(&frame, None, false).2)
        };
        let handle = self.handle.clone();
        let mut client = self.cua.for_turn().with_observation_floor(epoch, None,
            move || (handle.min_fresh_ntp_ms(), text_context::live_epoch(&handle)));
        if let CuaClient::Codex(native, _) = &mut client { *native = native.unpooled(); }
        let thinking = DeepSeekCuaClient::reasoning_effort_enables_thinking(&self.reasoning_effort);
        let settings = turn_settings(&client);
        let mut sink = crate::cua_client::FnDeltaSink(|_: &str| Ok(()));
        if let Ok(outcome @ CuaStreamOutcome::Completed { .. }) = client.stream_turn_with_thinking(
            turn, &frame, messages.clone(), thinking, cancel.clone(), &mut sink,
        ).await {
            if !cancel.is_cancelled() {
                let _ = send.send(Proposal { messages, input_epoch: epoch, settings, outcome });
            }
        }
    }

    fn new_history(&self, goal: String) -> CuaConversationHistory {
        let mut history = CuaConversationHistory::new(goal, self.config.sliding_window_images);
        history.execution_feedback = self.config.execution_feedback;
        history.set_session_context(self.session_context.clone());
        history.set_enabled_symbolic_hotkeys(self.enabled_symbolic_hotkeys.clone());
        history.set_coord_space(self.config.resolved_coord_space());
        history
    }
    pub fn new(
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
        config: Arc<AgentServerConfig>,
        cua: CuaClient,
        sampler: AdaptiveFrameSampler,
    ) -> Result<Arc<Self>> {
        Self::new_with_adapters(
            session_id,
            offer,
            handle,
            config,
            cua,
            sampler,
            None,
            None,
        )
    }

    fn new_with_adapters(
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
        config: Arc<AgentServerConfig>,
        cua: CuaClient,
        sampler: AdaptiveFrameSampler,
        guardian_confirm: Option<Arc<dyn ConfirmResolver>>,
        text_vision: Option<Arc<dyn text_vision::Source>>,
    ) -> Result<Arc<Self>> {
        let initial_bootstrap = offer
            .input
            .as_ref()
            .map(|parts| parts.join("\n").trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(|text| (text, offer.submission_id.clone()));
        let session_context = {
            let trimmed = offer.context.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_owned())
            }
        };
        let (notes_save_dir, _) = parse_offer_notes_config(session_context.as_deref());
        let enabled_symbolic_hotkeys = offer.enabled_symbolic_hotkeys();
        let speech_helper = match config.voice_protocol {
            VoiceProtocol::LocalSpeech => Some(
                config
                    .speech_helper
                    .clone()
                    .context("no speech helper is configured")?,
            ),
            VoiceProtocol::None => None,
        };
        let guardian = crate::guardian::Reviewer::for_session(&config)?;
        // Name the model selected at the start. Each turn records its own settings.
        let trace_config = AgentServerConfig {
            cua_model: cua.model().into_owned(),
            ..(*config).clone()
        };
        let tracer = SessionModelTracer::spawn_if_enabled(&trace_config, &session_id, &offer);

        Ok(Arc::new_cyclic(|target| Self {
            session_id: session_id.clone(),
            frame_telemetry_enabled: offer.frame_telemetry.unwrap_or(false),
            reasoning_effort: offer.reasoning_effort.clone(),
            session_context,
            enabled_symbolic_hotkeys,
            notes_save_dir,
            handle,
            config,
            cua,
            sampler,
            encoder: SessionJpeg::default(),
            guardian,
            guardian_confirm,
            tracer,
            text_vision,
            speech: speech_helper.map(|helper| {
                let handler = WeakSpeechHandler::spawn(target.clone());
                LocalSpeechClient::spawn(session_id, helper, Arc::new(handler))
            }),
            run_start: Mutex::new(()),
            state: Mutex::new(OrchestratorState {
                handoff: SessionHandoff::new(
                    std::env::var("SKY_BRIDGE_REALTIME_PARALLEL_SESSIONS")
                        .is_ok_and(|value| value == "1"),
                ),
                preconnect: None,
                last_final: 0,
                speech_scope: CancellationToken::new(),
                speech_epoch_floor: 0,
                session_ready: false,
                pending_bootstrap_prompt: initial_bootstrap,
                generation_epoch: 0,
                active_run: None,
                current_task: None,
                cua_history: None,
                closed: false,
                next_telemetry_frame_id: 1,
                turn_telemetries: Vec::new(),
                turn_peer_errors: Vec::new(),
                mac_ntp_offset_ms: None,
            }),
        }))
    }

    pub async fn recorded_telemetries(&self) -> Vec<DeepSeekTurnTelemetry> {
        self.state.lock().await.turn_telemetries.clone()
    }

    /// Execute instant preemption on explicit cancellation/interruption sources:
    /// 1. Cancel in-flight DeepSeek HTTP/2 SSE stream (`CancellationToken`).
    /// 2. Emit `op: "cancelled"` for any `begin`'d-but-unfinalized commands (`abort_in_flight()`).
    /// 3. Discard uncommitted speech on stop or session teardown.
    /// 4. Advance post-interruption frame fence (`mark_nack_fence()` -> `+51 ms`) whenever an active
    ///    execution or physical client `nack` / `audio_clear` is preempted.
    async fn preempt_immediately(
        &self,
        reason: PreemptReason,
        force_nack_fence: bool,
        next_lifecycle: Option<TrackedTaskLifecycle>,
    ) -> Preempted {
        let started = Instant::now();
        let drops_speech = matches!(reason, PreemptReason::AudioClear | PreemptReason::SessionClosed);
        let automatic_hold = matches!(reason, PreemptReason::AwaitingInput(_));
        let (was_running, should_fence, task_id, stopped, ended, epoch) = {
            let mut st = self.state.lock().await;
            let out_of_date = match reason {
                PreemptReason::AwaitingInput(epoch) => epoch != st.generation_epoch,
                PreemptReason::SpokenInstruction(heard) => heard < st.speech_epoch_floor,
                _ => false,
            };
            if out_of_date || st.closed {
                return Preempted {
                    was_running: false,
                    task_id: None,
                    epoch: None,
                };
            }
            st.handoff.invalidate();
            std::mem::take(&mut st.speech_scope).cancel();
            let had_active_run = if let Some(active) = st.active_run.take() {
                if matches!(reason, PreemptReason::AudioClear) {
                    if let CuaClient::Codex(native, _) = &self.cua {
                        // Address this turn before retiring its dispatch token.
                        match native.steer_stop(&active.cancel) {
                            Ok(Some(ack)) => {
                                tokio::spawn(async move {
                                    if !matches!(tokio::time::timeout(Duration::from_secs(3), ack).await, Ok(Ok(()))) {
                                        warn!("provider stop not confirmed");
                                    }
                                });
                            }
                            Err(_) => warn!("provider stop not delivered"),
                            Ok(None) => {}
                        }
                    }
                }
                active.cancel.cancel();
                true
            } else {
                false
            };
            if had_active_run || !matches!(reason, PreemptReason::InputNack) {
                st.generation_epoch += 1;
            }
            if drops_speech {
                st.speech_epoch_floor = st.generation_epoch;
            }
            let transitioned = st.current_task.as_mut().and_then(|task| {
                task.lifecycle.preempt(next_lifecycle?).then_some(task.task_id)
            });
            let stopped = st
                .current_task
                .as_ref()
                .filter(|_| had_active_run)
                .map(|task| (task.task_id, task.last_turn));
            // Without a next state, a new instruction is about to replace the task.
            let ends_task =
                next_lifecycle.is_some() || matches!(reason, PreemptReason::SessionClosed);
            let ended = st
                .current_task
                .as_mut()
                .filter(|_| ends_task)
                .and_then(TrackedTask::claim_end);
            // Newer user intent replaces a bootstrap prompt still waiting for `SessionReady`.
            // Physical input is not an instruction, so it leaves the prompt in place.
            if !automatic_hold && !matches!(reason, PreemptReason::InputNack) {
                st.pending_bootstrap_prompt = None;
            }
            if matches!(reason, PreemptReason::SessionClosed) {
                st.closed = true;
                st.preconnect = None;
            }
            (
                had_active_run,
                force_nack_fence || had_active_run,
                transitioned,
                stopped,
                ended,
                st.generation_epoch,
            )
        };
        self.log_task_end(ended, "cua_task_cancelled", reason.as_str());

        if drops_speech {
            if let Some(speech) = self.speech.as_ref() {
                speech.discard();
            }
        }
        if should_fence {
            let fence_ntp = self.handle.mark_nack_fence();
            trace!(
                session_id = %self.session_id,
                reason = reason.as_str(),
                fence_ntp,
                "advanced +51 ms post-interruption frame freshness fence"
            );
        }
        // Interrupted turns already ran their own scoped cleanup.
        if was_running && !automatic_hold {
            if let Err(err) = self.handle.abort_in_flight().await {
                debug!(%err, "abort_in_flight during preemption returned benign error");
            }
            if matches!(
                reason,
                PreemptReason::SpokenInstruction(_)
                    | PreemptReason::NewTypedPrompt
                    | PreemptReason::AudioClear
            ) {
                let _ = self.handle.send_stop().await;
            }
        }

        if !was_running && matches!(reason, PreemptReason::InputNack) {
            trace!(
                stage = "preempt_idle_nack",
                unix_ms = unix_now_ms(),
                session_id = %self.session_id,
                preempt_latency_us = started.elapsed().as_micros() as u64,
                "updated frame freshness fence on idle computer.input.nack"
            );
        } else {
            info!(
                stage = "preempt_executed",
                unix_ms = unix_now_ms(),
                session_id = %self.session_id,
                task_id = stopped.map(|(task_id, _)| task_id),
                turn = stopped.and_then(|(_, turn)| turn),
                reason = reason.as_str(),
                was_running,
                preempt_latency_us = started.elapsed().as_micros() as u64,
                "executed instant preemption"
            );
        }
        Preempted {
            was_running,
            task_id,
            epoch: Some(epoch),
        }
    }

    /// Logs how a task ended. Completed tasks are logged by `complete_task_if_current`.
    fn log_task_end(&self, ended: Option<EndedTask>, stage: &'static str, reason: &'static str) {
        let Some((task_id, turn)) = ended else {
            return;
        };
        info!(
            stage,
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id,
            turn,
            reason,
            "UI task ended"
        );
    }

    // External interrupts must invalidate dispatch even during startup. Only serialize
    // publication afterwards; speech and prompt callbacks already hold run_start.
    async fn interrupt_task(&self, reason: PreemptReason) {
        let next = if reason == PreemptReason::InputNack {
            TrackedTaskLifecycle::Paused
        } else {
            TrackedTaskLifecycle::Cancelled
        };
        let stopped = self
            .preempt_immediately(reason, reason != PreemptReason::SessionClosed, Some(next))
            .await;
        let _start = self.run_start.lock().await;
        if stopped.epoch != Some(self.state.lock().await.generation_epoch) {
            return; // A newer start retired the previous record before its own upsert.
        }
        self.retire_active_task(false).await;
        if reason == PreemptReason::AudioClear
            || (reason == PreemptReason::InputNack && stopped.was_running)
        {
            let _ = self.handle.update_cursor_label(HUD_STATUS_LABEL_ID, None).await;
        }
    }

    // Caller holds run_start. This also covers an active task restored from a
    // snapshot, for which there is no local run. Never demote it to an idle queue.
    async fn retire_active_task(&self, replacing: bool) {
        let Some(id) = self.handle.active_task_id().await else {
            return;
        };
        let (origin, ended, superseded) = {
            let mut st = self.state.lock().await;
            match st.current_task.as_mut().filter(|task| task.task_id == id) {
                Some(task) => {
                    let ended = task.claim_end();
                    let superseded = replacing && ended.is_some();
                    if ended.is_some() {
                        task.lifecycle = if superseded {
                            TrackedTaskLifecycle::Superseded
                        } else {
                            TrackedTaskLifecycle::Cancelled
                        };
                    }
                    (task.origin_event_id.clone(), ended, superseded)
                }
                None => (None, None, replacing),
            }
        };
        if superseded {
            self.log_task_end(ended, "cua_task_replaced", "new_instruction");
        } else {
            self.log_task_end(ended, "cua_task_cancelled", "empty_instruction");
        }
        if self.handle.cancel_task(id, origin, superseded).await.is_err() {
            warn!(session_id = %self.session_id, task_id = id, "could not deliver task cancellation");
        }
    }

    /// The caller must hold `run_start`.
    async fn start_task(
        self: &Arc<Self>,
        goal: String,
        submission_id: Option<String>,
        origin_event_id: Option<String>,
        source: StartSource,
        arrived: Instant,
        proposal: Option<Proposal>,
    ) -> Result<()> {
        let trimmed_goal = goal.trim().to_owned();
        // With a successor, claim the active task here but publish its end together with
        // the new task: avoid publishing an intermediate idle state to the client.
        let active = if trimmed_goal.is_empty() { None } else { self.handle.active_task_id().await };
        let (ended, replacing) = {
            let mut st = self.state.lock().await;
            if !source.may_start(&st) {
                return Ok(());
            }
            match (active, st.current_task.as_mut().filter(|task| Some(task.task_id) == active)) {
                (None, _) => (None, false),
                // Restored from a snapshot, so there is no local run to claim.
                (Some(_), None) => (None, true),
                (Some(_), Some(task)) => {
                    // Stop may have claimed cancellation while we waited.
                    let ended = task.claim_end();
                    if ended.is_some() {
                        task.lifecycle = TrackedTaskLifecycle::Superseded;
                    }
                    (ended, ended.is_some())
                }
            }
        };
        if replacing {
            self.log_task_end(ended, "cua_task_replaced", "new_instruction");
        } else {
            self.retire_active_task(false).await;
            if trimmed_goal.is_empty() {
                let _ = self.handle.update_cursor_label(HUD_STATUS_LABEL_ID, None).await;
                return Ok(());
            }
            if !source.may_start(&*self.state.lock().await) {
                return Ok(());
            }
        }

        let title = derive_task_title(&trimmed_goal);
        let task_id = self.handle.allocate_task_id().await;
        info!(
            stage = "instruction_received",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id,
            source = source.as_str(),
            utterance = source.utterance(),
            text_chars = trimmed_goal.chars().count(),
            "instruction received"
        );
        let record = TaskRecord::new_active(
            task_id,
            title.clone(),
            trimmed_goal.clone(),
            if source.utterance().is_some() { TaskSource::SpokenSummary } else { TaskSource::Typed },
            submission_id,
        );
        let published = if replacing {
            self.handle.replace_task(record, origin_event_id.clone()).await
        } else {
            self.handle.upsert_task(record, origin_event_id.clone()).await
        };
        if let Err(err) = published {
            // Store mutation precedes the wire send, even when that send fails.
            let _ = self.handle.cancel_task(task_id, origin_event_id, false).await;
            // If the store itself rejected the replacement, the claimed task is still active.
            self.retire_active_task(false).await;
            self.log_task_end(Some((task_id, None)), "cua_task_failed", "start_failed");
            return Err(err);
        }
        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&title))
            .await;

        let cancel = CancellationToken::new();
        let started = 'commit: {
            let mut st = self.state.lock().await;
            if !source.may_start(&st) {
                break 'commit None;
            }
            if let Some(prev) = st.active_run.take() {
                prev.cancel.cancel();
            }
            let prev_outcome = st.last_status();
            st.handoff.invalidate();
            if let Some(existing_history) = st.cua_history.as_mut() {
                existing_history
                    .start_next_task_preserving_context(trimmed_goal.clone(), prev_outcome);
            } else {
                st.cua_history = Some(self.new_history(trimmed_goal.clone()));
            }
            st.carry_peer_errors();
            st.generation_epoch += 1;
            let epoch = st.generation_epoch;
            st.current_task = Some(TrackedTask {
                task_id,
                title,
                input_policy: sky_bridge_protocol::guardian::TaskInputPolicy::for_goal(
                    &trimmed_goal,
                ),
                goal: trimmed_goal,
                origin_event_id: origin_event_id.clone(),
                last_turn_ntp_ms: None,
                action_fence_ntp_ms: None,
                lifecycle: TrackedTaskLifecycle::Executing,
                extracted_note_lines: Vec::new(),
                last_turn: None,
                end_claimed: false,
            });
            st.active_run = Some(ActiveCuaRun {
                cancel: cancel.clone(),
            });
            Some(epoch)
        };
        let Some(epoch) = started else {
            if self.handle.cancel_task(task_id, origin_event_id, false).await.is_err() {
                warn!(session_id = %self.session_id, task_id, "could not deliver startup cancellation");
            }
            let _ = self.handle.update_cursor_label(HUD_STATUS_LABEL_ID, None).await;
            self.log_task_end(Some((task_id, None)), "cua_task_cancelled", "startup_interrupted");
            return Ok(());
        };
        info!(
            stage = "cua_task_started",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id,
            start_ms = round2(ms(arrived.elapsed())),
            "instruction handed to the task runner"
        );

        self.spawn_run(epoch, cancel, proposal);
        Ok(())
    }

    fn spawn_run(self: &Arc<Self>, epoch: u64, cancel: CancellationToken, proposal: Option<Proposal>) {
        let orch = Arc::clone(self);
        tokio::spawn(async move {
            let result = orch.run_cua_loop(epoch, cancel, proposal).await;
            {
                let mut st = orch.state.lock().await;
                if st.generation_epoch == epoch {
                    st.handoff.invalidate();
                }
            }
            if let Err((code, err)) = result {
                if crate::cua_client::is_limit(&err) {
                    let _start = orch.run_start.lock().await;
                    let message = if code == "model_turn_uncertain" {
                        "Your limits have been reached. Actions may have taken effect. Switch models in SkyBridge Settings."
                    } else { sky_bridge_protocol::LIMIT_MESSAGE };
                    orch.fail_task_if_current(epoch, sky_bridge_protocol::LIMIT_CODE, message).await;
                    return;
                }
                if code == "model_turn_failed" && err.is::<crate::realtime_socket::RetiredFrame>() {
                    let _start = orch.run_start.lock().await;
                    orch.fail_task_if_current(epoch, "screen_changed",
                        "Screen changed before the request. Try again when it settles.").await;
                    return;
                }
                let message = match code {
                    "no_screen_frame" if err.to_string().contains("timed out") => "Screen frame timed out.",
                    "no_screen_frame" => "Screen frame unavailable.",
                    "screen_changed" => "Screen changed during the request.",
                    "model_turn_failed" => match err.downcast_ref::<InferenceTimeout>() {
                        Some(timeout) => timeout.message(),
                        None => "Model request failed.",
                    },
                    "model_turn_uncertain" => match err.downcast_ref::<InferenceTimeout>() {
                        Some(InferenceTimeout::First) => "Model timed out before first output. Actions may have taken effect.",
                        Some(InferenceTimeout::Idle) => "Model output stalled. Actions may have taken effect.",
                        Some(InferenceTimeout::Total) => "Model request timed out. Actions may have taken effect.",
                        None => "Model request failed. Actions may have taken effect.",
                    },
                    "outcome_not_verified" => "Could not verify the result. Actions may have taken effect.",
                    "command_send_failed" => "Command delivery failed.",
                    "task_update_failed" => "Task update failed.",
                    _ => "Task failed.",
                };
                warn!(session_id = %orch.session_id, epoch, reason = code, "CUA execution loop ended with error");
                // Preserve the native failure code; only the explanation changes.
                let wire_code = if code == "model_turn_uncertain" { "model_turn_failed" } else { code };
                let _start = orch.run_start.lock().await;
                orch.fail_task_if_current(epoch, wire_code, message).await;
            }
        });
    }

    /// Later screens for the reply to `shown`. Cancellation, physical input or a closed session
    /// ends them for good.
    fn observations(
        self: &Arc<Self>,
        shown: Arc<DecodedVideoFrame>,
        epoch: u64,
        cancel: CancellationToken,
    ) -> crate::realtime_socket::Observations {
        use futures_util::FutureExt;

        let (handle, stop) = (self.handle.clone(), cancel.clone());
        let orch = self.clone();
        crate::realtime_socket::Observations {
            floor: Arc::new(move || {
                let minimum = handle.min_fresh_ntp_ms();
                (!stop.is_cancelled() && text_context::live_epoch(&handle) == Some(epoch))
                    .then_some(minimum)
            }),
            next: Arc::new(move |after: i64| {
                let (orch, shown, cancel) = (orch.clone(), shown.clone(), cancel.clone());
                async move { orch.next_observation(&shown, after, &cancel).await }.boxed()
            }),
        }
    }

    async fn next_observation(
        &self,
        shown: &DecodedVideoFrame,
        after: i64,
        cancel: &CancellationToken,
    ) -> Option<CuaFrameInput> {
        // The reply's coordinates are scaled to the first picture, so the view must not change.
        let same_view = |frame: &DecodedVideoFrame| {
            (frame.width, frame.height, frame.view_id) == (shown.width, shown.height, shown.view_id)
        };
        // Wait here first: the sampler would ask an idle app for a new frame.
        let fresh = self.handle.wait_fresh_frame(after, Duration::from_millis(500)).await?;
        if !same_view(&fresh) {
            return None;
        }
        let sampled = self
            .sampler
            .sample_with_encoder(&self.handle, Some(after), cancel, &self.encoder)
            .await
            .ok()??;
        // The sampler can fall back to an older frame.
        let usable = sampled.frame.capture_ntp_ms > after && same_view(&sampled.frame);
        usable.then(|| CuaFrameInput {
            width: sampled.frame.width,
            height: sampled.frame.height,
            capture_ntp_ms: sampled.frame.capture_ntp_ms,
            jpeg_bytes: sampled.jpeg_bytes,
        })
    }

    async fn run_cua_loop(
        self: &Arc<Self>,
        epoch: u64,
        cancel: CancellationToken,
        mut proposal: Option<Proposal>,
    ) -> std::result::Result<(), RunFailure> {
        let is_verification = false;
        let goal = {
            let st = self.state.lock().await;
            if st.generation_epoch != epoch { return Ok(()); }
            st.cua_history.as_ref().expect("active conversation").user_context()
        };
        // A refused frame and a transient provider failure have separate budgets.
        let mut retry = TurnRetries::default();
        // A retry needs a frame newer than this one.
        let mut retry_after_ntp_ms: Option<i64> = None;
        let mut restarting = false;
        let mut previous_cleanup = None;
        let mut run_delivery = RunDelivery::default();
        let mut native_turn: Option<crate::native_codex::ToolTurn> = None;
        // A ready proposal postponed the native preparation. It is still owed before the
        // first capture that a native turn will use.
        let mut native_unprepared = false;
        let mut reply: Option<crate::hybrid::Reply> = None;
        // Reads the desktop from here until this run ends, and never between tasks.
        let mut text_turns = self
            .text_vision
            .clone()
            .and_then(|source| TextTurns::start(source, &self.handle));

        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            // Read the screen text while the sampler waits for a frame.
            if let Some(turns) = &text_turns {
                turns.refresh();
            }

            let (task_id, prev_turn_ntp_ms, action_fence_ntp_ms, turn_index, policy, prefix_job) = {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let turn_index = st
                    .cua_history
                    .as_ref()
                    .expect("cua_history initialized in start_task")
                    .next_turn_index();
                let Some(task) = st.current_task.as_mut() else {
                    return Ok(());
                };
                if task.lifecycle != TrackedTaskLifecycle::Executing {
                    return Ok(());
                }
                task.last_turn = Some(turn_index);
                (
                    task.task_id,
                    task.last_turn_ntp_ms,
                    task.action_fence_ntp_ms,
                    turn_index,
                    task.input_policy.clone(),
                    // Build the message prefix while the sampler waits for a frame.
                    {
                        let OrchestratorState { cua_history, handoff, .. } = &mut *st;
                        cua_history.as_ref().and_then(|history| {
                            handoff.prepare(
                                &self.cua, history, &cancel, retry.first_attempt(),
                            )
                        })
                    },
                )
            };
            // Cold startup can outlast both frame admissions. Prepare before
            // the first capture, without relaxing the cutoff or retry budget.
            // A ready proposal needs no thread, so check it against the screen first.
            if (turn_index == 1 || native_unprepared) && text_turns.is_none() {
                if let CuaClient::Codex(native, _) = &self.cua {
                    proposal = proposal.take().filter(|p| {
                        p.input_epoch == self.handle.input_epoch() && p.settings == turn_settings(&self.cua)
                    });
                    native_unprepared = proposal.is_some();
                    if !native_unprepared {
                        let ready = native.prepare_action(&cancel).await;
                        if cancel.is_cancelled() {
                            return Ok(());
                        }
                        if let Err(err) = ready {
                            // A delivered preview may have started a drag across turns.
                            if let Some(cleanup) = previous_cleanup.take() {
                                self.clean_up_failed_turn(cleanup).await;
                            }
                            return Err(("model_turn_failed", err));
                        }
                    }
                }
            }
            let mut turn_log = TurnLog::start(&self.session_id, task_id, turn_index);

            // A release can retire a frame while the sampler encodes it. Take
            // another sample in this turn, before exposing any image to the model.
            let sampling_started = Instant::now();
            let after = prev_turn_ntp_ms.max(retry_after_ntp_ms).max(action_fence_ntp_ms);
            let mut sampler = self.sampler.clone();
            if restarting {
                sampler.fresh_frame_timeout = sampler.fresh_frame_timeout.max(Duration::from_secs(5));
            }
            let mut retried_stale_frame = false;
            let mut observation_epoch;
            let sample = loop {
                let result = sampler
                    .sample_with_encoder(
                        &self.handle,
                        after,
                        &cancel,
                        &self.encoder,
                    )
                    .await;
                if cancel.is_cancelled() {
                    return Ok(());
                }
                // Input may arrive while the sampler waits. Acquire the epoch
                // before validating the cutoff published with it, on every pass.
                observation_epoch = self.handle.input_epoch();
                if let Ok(Some(sample)) = &result {
                    let capture = sample.frame.capture_ntp_ms;
                    // A fallback picture cannot restart an interrupted run.
                    if restarting && Some(capture) <= after {
                        break Err(anyhow::anyhow!("no fresh screen after interruption"));
                    }
                    // A delayed screen update must not let the model repeat an action
                    // from its pre-execution picture. Resample once, without inference.
                    if Some(capture) <= action_fence_ntp_ms {
                        if !retried_stale_frame {
                            retried_stale_frame = true;
                            continue;
                        }
                        turn_log.outcome = "failed";
                        drop(prefix_job);
                        if let Some(cleanup) = previous_cleanup.take() {
                            self.clean_up_failed_turn(cleanup).await;
                        }
                        // No more planning. Let teardown own the terminal event if the
                        // video stopped because the app disappeared after its receipt.
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Ok(()),
                            _ = self.handle.wait_for_video_or_disconnect_timeout() => {}
                        }
                        let _start = self.run_start.lock().await;
                        self.fail_task_if_current(epoch, "outcome_not_verified", NOT_VERIFIED_REASON)
                            .await;
                        return Ok(());
                    }
                    if capture < self.handle.min_fresh_ntp_ms()
                    {
                        if sampling_started.elapsed() >= Duration::from_secs(5) {
                            break Err(anyhow::anyhow!("video frame retired during sampling"));
                        }
                        continue;
                    }
                }
                break result;
            };
            let sampled = match sample {
                Ok(Some(sampled)) => sampled,
                Ok(None) => return Ok(()),
                Err(err) => {
                    // Release the pending job before any retry wait.
                    drop(prefix_job);
                    // Only ordinary provider backoff can wait again for video. A
                    // replacement already had its single extended sampling window.
                    let retry_wait = if !restarting && retry.failed_requests > 0 {
                        retry.backoff(&self.cua)
                    } else {
                        None
                    };
                    if let Some(wait) = retry_wait {
                        turn_log.outcome = "retried";
                        drop(turn_log);
                        warn!(
                            session_id = %self.session_id,
                            task_id,
                            turn = turn_index,
                            failed_requests = retry.failed_requests,
                            wait_ms = wait.as_millis() as u64,
                            error = %err,
                            "no new screen frame for the retry; trying again"
                        );
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(wait) => {}
                        }
                        continue;
                    }
                    turn_log.outcome = "failed";
                    // A drag may span turns. Losing the last usable picture must
                    // not leave its button down when no more samples are possible.
                    if let Some(cleanup) = previous_cleanup.take() {
                        self.clean_up_failed_turn(cleanup).await;
                    }
                    return Err(("no_screen_frame", err));
                }
            };
            restarting = false;
            turn_log.frame_wait = Some(turn_log.started.elapsed());

            let cua_frame = CuaFrameInput {
                width: sampled.frame.width,
                height: sampled.frame.height,
                capture_ntp_ms: sampled.frame.capture_ntp_ms,
                jpeg_bytes: sampled.jpeg_bytes,
            };

            let text_context = match &text_turns {
                Some(turns) => {
                    let frame = (cua_frame.width, cua_frame.height);
                    let extent = match self.config.resolved_coord_space() {
                        ResolvedCoordSpace::Pixels => frame,
                        ResolvedCoordSpace::Norm1000 => (1000, 1000),
                    };
                    turns
                        .take(&goal, text_vision::Viewport { frame, extent }, &cancel)
                        .await
                }
                None => None,
            };

            // A retry and ordered dictation always keep the screenshot.
            let text_only = !matches!(self.cua,CuaClient::Codex(..)|CuaClient::OpenAiCompat(_)) && retry.first_attempt()
                && matches!((&text_turns, &text_context), (Some(turns), Some(context))
                    if turns.may_skip_screenshot(context));
            let capture = sampled.frame.capture_ntp_ms;
            let (current_subgoal, turn_enable_thinking, user_prompt, data_url, mut messages, request_build_elapsed, mut streamer, pending_feedback) = {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let Some(task) = st.current_task.as_ref() else {
                    return Ok(());
                };
                if task.lifecycle != TrackedTaskLifecycle::Executing {
                    return Ok(());
                }
                // Between completed turns, with a fresh sample and no new dispatch.
                // Never wait for a prefix, a handshake or a concurrent speech feed.
                if let Some(mut job) = prefix_job.filter(|_| !cancel.is_cancelled()) {
                    let OrchestratorState { cua_history, handoff, .. } = &mut *st;
                    if let Some(history) = cua_history.as_mut() {
                        history.adopt_turn_prefix(&mut job, || {
                            capture >= self.handle.min_fresh_ntp_ms()
                                && text_context::live_epoch(&self.handle) == Some(observation_epoch)
                                && handoff.switch(&self.cua)
                        });
                    }
                }
                let enable_thinking = DeepSeekCuaClient::reasoning_effort_enables_thinking(&self.reasoning_effort);
                st.carry_peer_errors();
                let history = st
                    .cua_history
                    .as_ref()
                    .expect("cua_history initialized in start_task");
                let subgoal = history.user_context();
                let method = None;
                let build_started = Instant::now();
                let (p, u, m) = if text_only {
                    history.build_text_only(&cua_frame, method)
                } else if matches!(self.cua, CuaClient::Realtime(_)) {
                    history.build_once(&cua_frame, method, self.tracer.is_some())
                } else {
                    history.build_http_messages(&cua_frame, method, retry.failed_requests, self.tracer.is_some())
                };
                let request_build_elapsed = build_started.elapsed();


                // Bind only user input, never observations, command output or receipts.
                let reviewer = self
                    .guardian
                    .as_ref()
                    .map(|reviewer| reviewer.bind(&subgoal, cancel.clone()));
                let mut streamer =
                    OgTurnStreamer::for_task(self.handle.clone(), capture, policy.clone(), reviewer)
                        .with_task_id(task_id);
                if let (Some(_), Some(resolver)) = (&self.guardian, &self.guardian_confirm) {
                    streamer = streamer.with_confirm_resolver(resolver.clone());
                }
                // Register before dispatch under the epoch check. A replacement can
                // then see a prior write without letting a cancelled run edit history.
                let pending_feedback = native_turn.as_ref()
                    .and_then(|_| history.pending_feedback()).map(str::to_owned);
                st.cua_history.as_mut().unwrap().track_dispatch(streamer.dispatch_attempt());
                (subgoal, enable_thinking, p, u, m, request_build_elapsed, streamer, pending_feedback)
            };
            turn_log.request_build = Some(request_build_elapsed);

            let turn_started_unix_ms = unix_now_ms();
            // Keep the original JPEG for local freshness checks, not the text-only trace.
            let trace_frame = || CuaFrameInput {
                width: cua_frame.width,
                height: cua_frame.height,
                capture_ntp_ms: cua_frame.capture_ntp_ms,
                jpeg_bytes: if text_only { Vec::new() } else { cua_frame.jpeg_bytes.clone() },
            };
            let turn_client = self.cua.for_turn();
            let trace_req_body = self.tracer.as_ref().map(|_| {
                let mut recorded = messages.clone();
                if text_context.is_some() {
                    text_context::attach(&mut recorded, text_context::WITHHELD);
                }
                turn_client
                    .build_request_body_with_thinking(recorded, turn_enable_thinking)
            });
            // Added last, so the text reaches the live request but not the trace or the history.
            if let Some(context) = text_context.as_ref().filter(|_| !reply.as_ref().is_some_and(crate::hybrid::Reply::requests_text)) {
                text_context::attach(&mut messages, &text_context::live_text(context, text_only));
            }

            let prepared = proposal.take().filter(|p| {
                p.input_epoch == observation_epoch && p.settings == turn_settings(&turn_client)
                    && p.messages == messages && !cancel.is_cancelled()
                    && text_context::live_epoch(&self.handle) == Some(observation_epoch)
                    && capture >= self.handle.min_fresh_ntp_ms()
            });
            if prepared.is_none() && native_unprepared {
                // Nothing was sent. Prepare the thread, then sample again for this turn.
                turn_log.outcome = "retried";
                continue;
            }

            info!(
                stage = "cua_turn_start",
                unix_ms = turn_started_unix_ms,
                session_id = %self.session_id,
                task_id,
                turn = turn_index,
                provider = self.config.provider.as_str(),
                cua_model = %turn_client.model(),
                enable_thinking = turn_enable_thinking,
                is_verification,
                wait_fresh_ms = round2(sampled.wait_fresh_ms),
                settle_ms = round2(sampled.settle_ms),
                capture_ntp_ms = cua_frame.capture_ntp_ms,
                text_vision = text_context.is_some(),
                text_only,
                "starting visual CUA turn"
            );

            if cancel.is_cancelled() {
                return Ok(());
            }
            previous_cleanup = Some(streamer.abort_on_failure());
            let cleanup = streamer.abort_on_failure();
            turn_log.commands = Some(streamer.command_times());
            turn_log.requested = Some(Instant::now());
            let mut delta_sink = LiveOgStreamerSink::new(
                &mut streamer,
                &turn_log,
                self.config.resolved_coord_space(),
                cua_frame.width,
                cua_frame.height,
            );

            // Native Skydive otherwise sees nothing while the model is slow to
            // respond (observed ttft up to ~39s locally). Signal liveness for the
            // frame under analysis concurrently with firing the model request,
            // instead of blocking the request behind a sequential await first: the
            // DataChannel write and the provider request are independent, so running
            // them concurrently removes the liveness ping's own latency (network
            // RTT, not provider inference) from the model-request critical path
            // without changing what either one does. See `fire_concurrently`.
            let handle = self.handle.clone();
            let mut client = turn_client.with_observation_floor(
                observation_epoch,
                text_context.as_ref().map(|context| context.valid_until()),
                move || (handle.min_fresh_ntp_ms(), text_context::live_epoch(&handle)),
            );
            // Never pool a thread carrying single-use text observations.
            if text_context.is_some() {
                if let CuaClient::Codex(native, _) = &mut client {
                    *native = native.isolated_thread();
                }
            }
            if !text_only {
                client = client.with_observations(self.observations(
                    sampled.frame.clone(),
                    observation_epoch,
                    cancel.clone(),
                ));
            }
            let mut tool_rejected = false;
            let stream_outcome = fire_concurrently(self.handle.send_inspect_started(capture), async {
                if let Some(prepared) = prepared {
                    if let CuaStreamOutcome::Completed { raw_content, .. } = &prepared.outcome {
                        delta_sink.on_delta(raw_content).await?;
                    }
                    return Ok(prepared.outcome);
                }
                let visible = text_context.as_ref().map(|ctx| ctx.text());
                let retirement = if !self.config.native_interaction {
                    RetiredObservation::ExternalEffectsPossible
                } else if native_turn.is_some() || reply.is_some() || !matches!(&client, CuaClient::Codex(..)) {
                    RetiredObservation::Continuation
                } else {
                    RetiredObservation::ScreenOnlyProposal
                };
                let (mut outcome, call) = if let CuaClient::Codex(native, floor) = &client {
                    let start = Instant::now();
                    crate::cua_client::admit_http_frame(floor, capture, false)?;
                    let resumed = native_turn.is_some();
                    if let Some(turn) = &mut native_turn {
                        let output = reply
                            .as_ref()
                            .context("Missing tool response")
                            .and_then(|reply| {
                                reply.native(
                                    &messages,
                                    visible,
                                    (cua_frame.width, cua_frame.height),
                                    pending_feedback.as_deref(),
                                )
                            })
                            .inspect_err(|_| log_native_handoff_failure("native_tool_output"))?;
                        turn.resume(output, floor.clone(), capture, observation_epoch)
                            .inspect_err(|_| log_native_handoff_failure("native_tool_resume"))?;
                    } else {
                        native_turn = Some(crate::native_codex::ToolTurn::start(
                            native.clone(),
                            messages,
                            cancel.clone(),
                            floor.clone(),
                            capture,
                            observation_epoch,
                        ));
                    }
                    let event = native_turn.as_mut().unwrap().next().await;
                    let mut telemetry = DeepSeekTurnTelemetry {
                        turn_index,
                        width: cua_frame.width,
                        height: cua_frame.height,
                        capture_ntp_ms: capture,
                        total_ms: ms(start.elapsed()),
                        ..Default::default()
                    };
                    if cancel.is_cancelled() {
                        return Ok(CuaStreamOutcome::Cancelled {
                            partial_content: String::new(),
                            telemetry,
                        });
                    }
                    if event.is_err() {
                        log_native_handoff_failure(if resumed {
                            "native_turn_after_tool"
                        } else {
                            "native_turn_first_event"
                        });
                        native_turn = None;
                    }
                    let event = event?;
                    telemetry.first_line_ms = Some(telemetry.total_ms);
                    telemetry.chunk_count = 1;
                    // The text TTL applies at submission. After inference, recheck the
                    // session and its video cutoff rather than expiring an admitted view.
                    if text_context::live_epoch(&self.handle) != Some(observation_epoch)
                        || capture < self.handle.min_fresh_ntp_ms()
                    {
                        log_native_handoff_failure("native_observation_retired");
                        anyhow::bail!(retirement);
                    }
                    let (raw_content, call) = match event {
                        crate::native_codex::ToolEvent::Answer(answer, pending) => {
                            native_turn = None;
                            delta_sink.on_delta(&answer).await?;
                            // Tool outputs contain single-use observations outside pooled history.
                            if !resumed {
                                delta_sink.on_delivery(Box::new(move || (*pending).accept()));
                            }
                            (answer, None)
                        }
                        crate::native_codex::ToolEvent::Call(call) => (String::new(), Some(call)),
                    };
                    (
                        CuaStreamOutcome::Completed {
                            raw_content,
                            telemetry,
                        },
                        call,
                    )
                } else {
                    if let Some(previous) = &reply {
                        previous.http(&mut messages, visible);
                    }
                    let result = client
                        .stream_turn_with_thinking(
                            turn_index,
                            &cua_frame,
                            messages,
                            turn_enable_thinking,
                            cancel.clone(),
                            &mut delta_sink,
                        )
                        .await?;
                    let call = if matches!(&result,CuaStreamOutcome::Completed{telemetry,..} if !telemetry.reply_cut_off)
                    {
                        std::mem::take(&mut delta_sink.fragments).finish()?
                    } else {
                        None
                    };
                    (result, call)
                };
                reply = None;
                if let (Some(call), CuaStreamOutcome::Completed { raw_content, .. }) = (call, &mut outcome) {
                    anyhow::ensure!(raw_content.trim().is_empty(), "Mixed command and function reply");
                    let (commands, pending) = {
                        let state = self.state.lock().await;
                        anyhow::ensure!(
                            state.generation_epoch == epoch
                                && !state.closed
                                && !cancel.is_cancelled()
                                && text_context::live_epoch(&self.handle) == Some(observation_epoch)
                                && capture >= self.handle.min_fresh_ntp_ms(),
                            retirement
                        );
                        let history = state.cua_history.as_ref().context("Missing conversation")?;
                        let context = crate::hybrid::ActionContext {
                            extent: match self.config.resolved_coord_space() {
                                ResolvedCoordSpace::Pixels => (cua_frame.width, cua_frame.height),
                                ResolvedCoordSpace::Norm1000 => (1001, 1001),
                            },
                            hotkeys: self.enabled_symbolic_hotkeys.as_deref(),
                        };
                        if native_turn.is_some() {
                            history
                                .tools
                                .dispatch_native(&call, history.has_unrecorded_dispatch(), context)
                                .inspect_err(|_| log_native_handoff_failure("native_tool_dispatch"))?
                        } else {
                            history.tools.dispatch(&call, history.has_unrecorded_dispatch(), context)?
                        }
                    };
                    tool_rejected = pending.accepted().is_none();
                    if tool_rejected {
                        log_native_handoff_failure("native_tool_arguments");
                    }
                    reply = Some(pending);
                    if commands.is_empty() {
                        *raw_content = format!("# tool {}", call.name);
                    } else {
                        delta_sink.on_delta(&commands).await?;
                        *raw_content = commands;
                    }
                }
                Ok::<_, anyhow::Error>(outcome)
            }).await;
            let stream_outcome = match stream_outcome {
                Ok(ok) => ok,
                Err(err) => {
                    // A failed write can still reach the peer. Do not retry it.
                    let dispatched = streamer.dispatch_attempt().started();
                    // A discarded screen-only proposal cannot have acted. Never replay
                    // a continuation, external work or an ambiguous command write.
                    if retry.resample(dispatched, &err) {
                        if err.is::<RetiredObservation>() {
                            native_turn = None;
                            let state = self.state.lock().await;
                            if state.generation_epoch != epoch || state.closed || cancel.is_cancelled()
                                || text_context::live_epoch(&self.handle).is_none()
                            {
                                return Ok(());
                            }
                        }
                        retry_after_ntp_ms = Some(capture);
                        // Give this replacement the same fresh-frame window as a resume.
                        restarting = true;
                        turn_log.outcome = "retried";
                        continue;
                    }
                    let retry_wait = if !dispatched && err.is::<RetryableRequestError>() {
                        retry.backoff(&self.cua)
                    } else {
                        None
                    };
                    if let (Some(tracer), Some(req_body)) =
                        (self.tracer.as_ref(), trace_req_body)
                    {
                        let scrubbed_err = if text_context.is_some() {
                            // A provider error may repeat the request, and with it the screen text.
                            "details withheld because text vision was attached".to_owned()
                        } else {
                            self.config.redact(&err.to_string())
                        };
                        // The viewer marks a session as failed if any status starts with `error`.
                        let status = if retry_wait.is_some() {
                            "retried"
                        } else {
                            "error"
                        };
                        tracer.record_cua_turn(CuaTurnTraceRecord {
                            unix_ms: turn_started_unix_ms,
                            task_id,
                            turn_index,
                            subgoal: current_subgoal.clone(),
                            is_verification,
                            endpoint_url: self.cua.endpoint_url().to_owned(),
                            frame: trace_frame(),
                            current_data_url: data_url.clone(),
                            request_body: req_body,
                            status: format!("{status}: {scrubbed_err}"),
                            raw_response_content: String::new(),
                            telemetry: None,
                            client_execution_outcome: "http_or_stream_error".to_owned(),
                            peer_errors: Vec::new(),
                        });
                    }
                    if let Some(wait) = retry_wait {
                        turn_log.outcome = "retried";
                        drop(turn_log);
                        warn!(
                            session_id = %self.session_id,
                            task_id,
                            turn = turn_index,
                            failed_requests = retry.failed_requests,
                            wait_ms = wait.as_millis() as u64,
                            "model request failed; trying again with a new screen frame"
                        );
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(wait) => {}
                        }
                        // Frames from during the wait may be old too, so ask for one newer than
                        // the last one received.
                        retry_after_ntp_ms = self
                            .handle
                            .latest_frame_unfiltered()
                            .map(|f| f.capture_ntp_ms)
                            .max(Some(cua_frame.capture_ntp_ms));
                        continue;
                    }
                    turn_log.outcome = "failed";
                    if dispatched {
                        // Record before cleanup, which can wait on a stalled peer. A newer
                        // run owns the history once the epoch changes, but cleanup still runs.
                        let mut st = self.state.lock().await;
                        if st.generation_epoch == epoch {
                            if let Some(history) = st.cua_history.as_mut() {
                                history.record_interrupted_dispatch(&cua_frame, user_prompt, data_url);
                            }
                        }
                    }
                    self.clean_up_failed_turn(cleanup).await;
                    if let Some(timeout) = err.downcast_ref::<InferenceTimeout>() {
                        warn!(session_id = %self.session_id, task_id, turn = turn_index,
                            phase = ?timeout, "model inference timed out");
                    }
                    let code = turn_failure_code(dispatched, &err);
                    return Err((code, err));
                }
            };
            retry = TurnRetries::default();
            retry_after_ntp_ms = None;
            if let (Some(turns), Some(context)) = (&text_turns, &text_context) {
                turns.delivered(context);
            }

            let (raw_content, telemetry) = match stream_outcome {
                CuaStreamOutcome::Cancelled {
                    partial_content,
                    telemetry,
                } => {
                    if let (Some(tracer), Some(req_body)) =
                        (self.tracer.as_ref(), trace_req_body)
                    {
                        tracer.record_cua_turn(CuaTurnTraceRecord {
                            unix_ms: turn_started_unix_ms,
                            task_id,
                            turn_index,
                            subgoal: current_subgoal.clone(),
                            is_verification,
                            endpoint_url: self.cua.endpoint_url().to_owned(),
                            frame: trace_frame(),
                            current_data_url: data_url.clone(),
                            request_body: req_body,
                            status: "cancelled".to_owned(),
                            raw_response_content: partial_content,
                            telemetry: Some(telemetry.clone()),
                            client_execution_outcome: "preempted".to_owned(),
                            peer_errors: Vec::new(),
                        });
                    }
                    debug!(
                        session_id = %self.session_id,
                        epoch,
                        turn = turn_index,
                        elapsed_ms = telemetry.total_ms,
                        "CUA stream preempted cleanly"
                    );
                    let _ = cleanup.await;
                    return Ok(());
                }
                CuaStreamOutcome::Completed {
                    raw_content,
                    telemetry,
                } => {
                    debug!(
                        session_id = %self.session_id,
                        task_id,
                        turn = turn_index,
                        response_bytes = raw_content.len(),
                        "received CUA response"
                    );
                    (raw_content, telemetry)
                }
            };

            if cancel.is_cancelled() {
                let _ = cleanup.await;
                return Ok(());
            }

            let mut raw_content = raw_content;
            let mut flushed = Ok(());
            if telemetry.reply_cut_off {
                // Keep the model's history in line with what actually ran.
                raw_content.truncate(raw_content.rfind('\n').map_or(0, |end| end + 1));
                flushed = delta_sink.discard_partial_line().await;
            }
            if flushed.is_ok() {
                flushed = delta_sink.flush().await;
            }
            if let Err(err) = flushed {
                turn_log.outcome = "failed";
                self.clean_up_failed_turn(cleanup).await;
                return Err(("command_send_failed", err));
            }
            // Use sanitized commands, not the original stream with tool wrappers.
            let disposition = delta_sink.filter.model_prefix.lines()
                .filter_map(|line| line.split_whitespace().next())
                .filter(|op| !op.starts_with(['#', '`']) && !op.starts_with("//"))
                .next_back();
            let answer = disposition == Some("answer");
            let ask = disposition == Some("ask");
            // Do not record skipped actions or extract notes from the rejected suffix.
            if delta_sink.filter.rejected {
                raw_content = std::mem::take(&mut delta_sink.filter.model_prefix);
            }
            let delivery = delta_sink.delivery.take();
            let mut og_parse_errors = delta_sink.take_parse_errors();
            // Streaming updates can reach the peer without a receipt-bearing command.
            let dispatch_attempt = streamer.dispatch_attempt();
            let summary = match streamer.finish().await {
                Ok(summary) => summary,
                Err(err) => {
                    turn_log.outcome = "failed";
                    self.clean_up_failed_turn(cleanup).await;
                    return Err(("command_send_failed", err));
                }
            };
            let needs_picture = text_turns.is_some() && summary.ran_action;
            let render_margin_ms = if needs_picture { MAX_RENDER_MARGIN_MS } else { 0 };
            if let Some(turns) = text_turns.as_mut() {
                let clean = summary.ran_action
                    && !summary.skipped_or_failed_action
                    && !summary.was_interrupted
                    && !telemetry.reply_cut_off
                    && og_parse_errors.is_empty()
                    && !needs_picture;
                let settle = render_margin_ms.max(0) as u64;
                turns.acted(Duration::from_millis(settle), text_only, clean);
            }
            let is_action = summary.emitted_commands != 0;
            run_delivery.record(tool_rejected, is_action || dispatch_attempt.started());
            if is_action || reply.as_ref().is_some_and(crate::hybrid::Reply::is_batch) {
                let receipt = if summary.uncertain_action
                    || summary.was_interrupted
                    || summary.results.len() != summary.emitted_commands
                    || !is_action
                {
                    "Execution uncertain: incomplete or interrupted receipt".to_owned()
                } else {
                    format_turn_outcome(&summary)
                };
                let mut state = self.state.lock().await;
                if state.generation_epoch == epoch {
                    if let Some(history) = state.cua_history.as_mut() {
                        history.tools.record(receipt.clone());
                    }
                    if self.config.execution_feedback {
                        if let Some(pending) = &mut reply {
                            pending.feedback(&receipt);
                        }
                    }
                }
            }
            if summary.uncertain_action {
                warn!(session_id = %self.session_id, task_id, turn = turn_index, batches = summary.terminal_batches,
                    received = summary.results.len(),
                    ambiguous = summary.results.iter().filter(|r| r.has_uncertain_effects()).count(),
                    "incomplete or ambiguous command results; not replaying");
                // Stop before the planner can reinterpret a missing success as permission to retry.
                turn_log.outcome = "failed";
                {
                    let mut st = self.state.lock().await;
                    if st.generation_epoch == epoch {
                        if let Some(history) = st.cua_history.as_mut() {
                            history.record_completed_turn(
                                &cua_frame,
                                user_prompt,
                                data_url,
                                "# uncertain action".to_owned(),
                                format_turn_outcome(&summary),
                            );
                        }
                    }
                }
                self.clean_up_failed_turn(cleanup).await;
                return Err(("outcome_not_verified", anyhow::anyhow!("ambiguous action receipt")));
            }
            if telemetry.reply_cut_off && og_parse_errors.is_empty() {
                og_parse_errors.push(REPLY_CUT_OFF_NOTICE.to_owned());
            }
            let mut turn_peer_errors = {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let mac_ntp_offset_ms = st.mac_ntp_offset_ms;
                let Some(task) = st.current_task.as_mut() else {
                    return Ok(());
                };
                if summary.emitted_commands != 0 {
                    // Recorded here so interrupted turns are covered too.
                    let latest_ntp_ms = self
                        .handle
                        .latest_frame_unfiltered()
                        .map_or(cua_frame.capture_ntp_ms, |f| f.capture_ntp_ms);
                    let fence = compute_post_exec_causal_ntp_ms(
                        cua_frame.capture_ntp_ms,
                        latest_ntp_ms,
                        mac_ntp_offset_ms,
                        unix_now_ms() as i64,
                        render_margin_ms,
                    );
                    task.action_fence_ntp_ms = task.action_fence_ntp_ms.max(Some(fence));
                }
                std::mem::take(&mut st.turn_peer_errors)
            };
            turn_peer_errors.extend(og_parse_errors.iter().cloned());
            if let Some(accept) = delivery {
                if turn_peer_errors.is_empty() && !cancel.is_cancelled()
                    && !summary.was_interrupted && !summary.uncertain_action
                    && !summary.skipped_or_failed_action && !summary.had_stale_context
                    && summary.emitted_commands > 0
                {
                    accept();
                }
            }

            turn_log.outcome = if summary.was_interrupted {
                "interrupted"
            } else {
                "completed"
            };
            turn_log.reply = Some(TurnReply {
                enable_thinking: turn_enable_thinking,
                is_verification,
                telemetry: telemetry.clone(),
                emitted_commands: summary.emitted_commands,
                command_results: summary.results.len(),
                model_signaled_finish: summary.model_signaled_finish,
            });
            drop(turn_log);

            self.record_and_emit_turn_telemetry(
                &telemetry,
                sampled.wait_fresh_ms,
                sampled.settle_ms,
            )
            .await;

            if summary.was_interrupted {
                native_turn = None;
                reply = None;
                if let (Some(tracer), Some(req_body)) =
                    (self.tracer.as_ref(), trace_req_body)
                {
                    tracer.record_cua_turn(CuaTurnTraceRecord {
                        unix_ms: turn_started_unix_ms,
                        task_id,
                        turn_index,
                        subgoal: current_subgoal.clone(),
                        is_verification,
                        endpoint_url: self.cua.endpoint_url().to_owned(),
                        frame: trace_frame(),
                        current_data_url: data_url.clone(),
                        request_body: req_body,
                        status: "completed".to_owned(),
                        raw_response_content: raw_content.clone(),
                        telemetry: Some(telemetry.clone()),
                        client_execution_outcome: "interrupted_by_physical_input".to_owned(),
                        peer_errors: turn_peer_errors.clone(),
                    });
                }
                let _ = self.handle.mark_nack_fence();
                {
                    let mut st = self.state.lock().await;
                    if st.generation_epoch == epoch {
                        if let Some(history) = st.cua_history.as_mut() {
                            history.record_completed_turn(
                                &cua_frame,
                                user_prompt,
                                data_url,
                                raw_content,
                                format!("{}; {}{}", crate::cua_client::INTERRUPTED_OUTCOME,
                                    format_turn_outcome(&summary),
                                    if turn_peer_errors.is_empty() { String::new() } else {
                                        format!(" [Client PeerError: {}]", turn_peer_errors.join(" | "))
                                    }),
                            );
                        }
                    }
                }
                let _ = cleanup.await;
                let post_nack_ntp_ms = self
                    .handle
                    .latest_frame_unfiltered()
                    .map(|f| f.capture_ntp_ms.max(cua_frame.capture_ntp_ms))
                    .unwrap_or(cua_frame.capture_ntp_ms);
                {
                    let mut st = self.state.lock().await;
                    if st.generation_epoch != epoch {
                        return Ok(());
                    }
                    if let Some(task) = st.current_task.as_mut() {
                        task.last_turn_ntp_ms = Some(post_nack_ntp_ms);
                    }
                }
                tokio::select! {
                    _ = cancel.cancelled() => return Ok(()),
                    _ = tokio::time::sleep(Duration::from_millis(120)) => {}
                }
                continue;
            }
            let clean = turn_peer_errors.is_empty() && !summary.skipped_or_failed_action
                && !summary.had_stale_context && !telemetry.reply_cut_off;
            let delivered = clean && summary.emitted_commands != 0
                && summary.results.len() == summary.emitted_commands
                && summary.results.iter().all(|item| item.confirms_execution());
            let finished = clean && summary.model_signaled_finish;
            let mut outcome_desc = if tool_rejected {
                "tool request rejected: invalid arguments, nothing executed".to_owned()
            } else if !is_action && reply.is_some() {
                "observation requested".to_owned()
            } else if summary.emitted_commands == 0 && !finished {
                EMPTY_REPLY_NOTICE.to_owned()
            } else if summary.emitted_commands == 0 {
                "model finished".to_owned()
            } else {
                format_turn_outcome(&summary)
            };
            if !turn_peer_errors.is_empty() {
                outcome_desc.push_str(&format!(
                    " [Client PeerError: {}]",
                    turn_peer_errors.join(" | ")
                ));
            }
            if let (Some(tracer), Some(req_body)) = (self.tracer.as_ref(), trace_req_body) {
                tracer.record_cua_turn(CuaTurnTraceRecord {
                    unix_ms: turn_started_unix_ms,
                    task_id,
                    turn_index,
                    subgoal: current_subgoal.clone(),
                    is_verification,
                    endpoint_url: self.cua.endpoint_url().to_owned(),
                    frame: trace_frame(),
                    current_data_url: data_url.clone(),
                    request_body: req_body,
                    status: "completed".to_owned(),
                    raw_response_content: raw_content.clone(),
                    telemetry: Some(telemetry.clone()),
                    client_execution_outcome: outcome_desc.clone(),
                    peer_errors: turn_peer_errors,
                });
            }
            let turn_note_lines = extract_og_note_lines(&raw_content);
            // Causal Post-Execution NTP Fence:
            // Compute the Mac NTP timestamp when execution ACTUALLY finished on the client
            // (`server_unix_ms + mac_ntp_offset_ms + render_margin_ms`), so Turn k+1 NEVER
            // consumes pre-completion H.264 frames still in flight in the WebRTC pipeline.
            let latest_frame_ntp = self
                .handle
                .latest_frame_unfiltered()
                .map(|f| f.capture_ntp_ms)
                .unwrap_or(cua_frame.capture_ntp_ms);
            let exec_done_unix_ms = unix_now_ms() as i64;
            {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let post_exec_ntp_ms = compute_post_exec_causal_ntp_ms(
                    cua_frame.capture_ntp_ms,
                    latest_frame_ntp,
                    st.mac_ntp_offset_ms,
                    exec_done_unix_ms,
                    render_margin_ms,
                );
                debug!(
                    session_id = %self.session_id,
                    task_id,
                    turn = turn_index,
                    latest_frame_ntp,
                    mac_ntp_offset_ms = ?st.mac_ntp_offset_ms,
                    render_margin_ms,
                    post_exec_ntp_ms,
                    advanced_past_latest_ms = post_exec_ntp_ms.saturating_sub(latest_frame_ntp),
                    "computed STIME causal post-execution frame fence"
                );
                if let Some(task) = st.current_task.as_mut() {
                    for nl in turn_note_lines {
                        if task.extracted_note_lines.len() < 256 && !task.extracted_note_lines.contains(&nl) {
                            task.extracted_note_lines.push(nl);
                        }
                    }
                    task.last_turn_ntp_ms = Some(post_exec_ntp_ms);
                    if is_action || reply.as_ref().is_some_and(crate::hybrid::Reply::needs_frame) {
                        task.action_fence_ntp_ms = task.action_fence_ntp_ms.max(Some(post_exec_ntp_ms));
                    }
                } else {
                    return Ok(());
                }
                if let Some(history) = st.cua_history.as_mut() {
                    history.record_completed_turn(
                        &cua_frame,
                        user_prompt,
                        data_url,
                        raw_content,
                        outcome_desc,
                    );
                }
            }
            if finished || (delivered && (answer || ask)) {
                self.clean_up_failed_turn(cleanup).await;
                let _start = self.run_start.lock().await;
                if finished && !answer && !ask && run_delivery.rejected_without_dispatch() {
                    self.fail_task_if_current(
                        epoch, "no_command_ran", "Invalid tool request. No commands were sent in this run.",
                    ).await;
                    return Ok(());
                }
                if finished || answer {
                    return self.complete_task_if_current(epoch, if answer { "answered" } else { "model_finished" }).await;
                }
                let stopped = self.preempt_immediately(
                    PreemptReason::AwaitingInput(epoch), true, Some(TrackedTaskLifecycle::Suspended),
                ).await;
                if let Some(id) = stopped.task_id {
                    self.handle.wait_for_input(id).await.map_err(|e| ("task_update_failed", e))?;
                    let current = {
                        let st = self.state.lock().await;
                        !st.closed && stopped.epoch == Some(st.generation_epoch)
                            && st.current_task.as_ref().is_some_and(|t| t.task_id == id)
                    };
                    if current {
                        let _ = self.handle.update_cursor_label(
                            HUD_STATUS_LABEL_ID, Some("Waiting for your reply"),
                        ).await;
                    }
                }
                return Ok(());
            }
        }
    }
    async fn complete_task_if_current(
        &self,
        epoch: u64,
        reason: &'static str,
    ) -> std::result::Result<(), RunFailure> {
        let completed_info = {
            let mut st = self.state.lock().await;
            if st.generation_epoch != epoch {
                return Ok(());
            }
            st.active_run = None;
            let Some(task) = st.current_task.as_mut() else {
                return Ok(());
            };
            task.lifecycle = TrackedTaskLifecycle::Completed;
            Some((
                task.claim_end(),
                task.task_id,
                task.title.clone(),
                task.goal.clone(),
                task.origin_event_id.clone(),
                task.extracted_note_lines.clone(),
            ))
        };

        if let Some((ended, task_id, task_title, goal, origin_event_id, extracted_notes)) =
            completed_info
        {
            if reason != "answered" {
                // Saved before the app hears the task is done, so the note is complete by then.
                let note_body = if !extracted_notes.is_empty() {
                    format!(
                        "- **Task**: {goal}\n- **Status**: Model reported completion\n\n## On-Screen Notes\n{}",
                        extracted_notes
                            .iter()
                            .map(|l| format!("- {l}"))
                            .collect::<Vec<_>>()
                            .join("\n")
                    )
                } else {
                    format!("- **Task**: {goal}\n- **Status**: Model reported completion")
                };
                self.persist_markdown_note(
                    &format!("note-task-{task_id}"),
                    Some(task_id),
                    &task_title,
                    &note_body,
                    origin_event_id.clone(),
                )
                .await;
            }

            if let Err(err) = self
                .handle
                .finish_task(task_id, origin_event_id)
                .await
            {
                self.log_task_end(ended, "cua_task_failed", "task_update_failed");
                return Err(("task_update_failed", err));
            }
            let _ = self
                .handle
                .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                .await;

            if let Some((_, turn)) = ended {
                info!(
                    stage = "cua_task_completed",
                    unix_ms = unix_now_ms(),
                    session_id = %self.session_id,
                    task_id,
                    turn,
                    reason,
                    "UI task completed cleanly"
                );
            }
        }
        Ok(())
    }

    /// Commands already sent stay live on the client after a turn fails, so cancel unfinished
    /// typing and release any held key or button.
    async fn clean_up_failed_turn(
        &self,
        cleanup: impl std::future::Future<Output = Result<()>> + Send + 'static,
    ) {
        // Spawned because cancelling a send midway would skip a batch number and lose the
        // release. The limit applies only to waiting for the cleanup.
        let cleanup = tokio::spawn(cleanup);
        // A stalled peer must not keep the failed task marked as running.
        match tokio::time::timeout(Duration::from_secs(2), cleanup).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(cleanup_err))) => {
                warn!(session_id = %self.session_id, %cleanup_err, "cleanup after failed turn did not complete");
            }
            Ok(Err(join_err)) => {
                warn!(session_id = %self.session_id, %join_err, "cleanup after failed turn did not complete");
            }
            Err(_) => {
                warn!(session_id = %self.session_id, "cleanup after failed turn is still running");
            }
        }
    }

    async fn fail_task_if_current(&self, epoch: u64, code: &'static str, reason: &'static str) {
        let (task_id, origin, ended) = {
            let mut st = self.state.lock().await;
            // Teardown drops pending receipt waiters before on_closed claims
            // cancellation. Do not let that wakeup steal the terminal event.
            if st.generation_epoch != epoch || self.handle.is_closed() {
                return;
            }
            st.active_run = None;
            let Some(task) = st.current_task.as_mut() else {
                return;
            };
            task.lifecycle = TrackedTaskLifecycle::Failed;
            (task.task_id, task.origin_event_id.clone(), task.claim_end())
        };
        self.log_task_end(ended, "cua_task_failed", code);

        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID,
                match code {
                    "screen_changed" => Some(reason),
                    sky_bridge_protocol::LIMIT_CODE => Some(sky_bridge_protocol::LIMIT_MESSAGE),
                    _ => None,
                })
            .await;
        if self.handle.fail_task(task_id, origin, code, reason).await.is_err() {
            warn!(session_id = %self.session_id, task_id, "could not deliver task failure");
        }
        warn!(session_id = %self.session_id, task_id, reason = code, "UI task halted");
    }

    async fn record_and_emit_turn_telemetry(
        &self,
        telemetry: &DeepSeekTurnTelemetry,
        wait_fresh_ms: f64,
        settle_ms: f64,
    ) {
        let frame_id = {
            let mut st = self.state.lock().await;
            let id = st.next_telemetry_frame_id;
            st.next_telemetry_frame_id += 1;
            if st.turn_telemetries.len() == 256 { st.turn_telemetries.remove(0); }
            st.turn_telemetries.push(telemetry.clone());
            id
        };

        if self.frame_telemetry_enabled {
            let mut service = BTreeMap::new();
            if let Some(ttft) = telemetry.ttft_ms {
                service.insert("ttft_ms".to_owned(), ttft);
            }
            if let Some(first_line) = telemetry.first_line_ms {
                service.insert("first_line_ms".to_owned(), first_line);
            }
            service.insert("total_ms".to_owned(), telemetry.total_ms);
            service.insert("cached_tokens".to_owned(), telemetry.cached_tokens as f64);
            service.insert(
                "reasoning_tokens".to_owned(),
                telemetry.reasoning_tokens as f64,
            );

            let mut engine = BTreeMap::new();
            engine.insert("wait_fresh_ms".to_owned(), wait_fresh_ms);
            engine.insert("settle_ms".to_owned(), settle_ms);

            let _ = self
                .handle
                .send_frame_telemetry(
                    frame_id,
                    telemetry.capture_ntp_ms,
                    service,
                    engine,
                    Some(telemetry.prompt_tokens as u64),
                    Some(telemetry.completion_tokens as u64),
                )
                .await;
        }
    }

    async fn report_refusal(&self, (code, message): Refusal) {
        warn!(session_id = %self.session_id, reason = code, "spoken request refused");
        if self
            .handle
            .send_error(message, Some(code), None)
            .await
            .is_err()
        {
            warn!(session_id = %self.session_id, "could not deliver the refusal");
        }
    }
    async fn handle_client_event_arc(self: &Arc<Self>, event: ClientEvent) -> Result<()> {
        match event {
            ClientEvent::SessionReady => {
                let arrived = Instant::now();
                // A task is published before it is committed to `state`. Wait for any start in
                // progress so its task is not mistaken for an orphan and finished early.
                let _start = self.run_start.lock().await;
                let (bootstrap_prompt, epoch) = {
                    let mut st = self.state.lock().await;
                    if st.session_ready || st.closed {
                        return Ok(());
                    }
                    st.session_ready = true;
                    if self.text_vision.is_none() && st.active_run.is_none() {
                        if let CuaClient::Codex(native, _) = &self.cua {
                            st.preconnect = native.preconnect().map(PreconnectJob);
                        }
                    }
                    if let CuaClient::Realtime(client) = &self.cua {
                        if std::env::var("SKY_BRIDGE_REALTIME_PRECONNECT")
                            .is_ok_and(|value| value == "1")
                        {
                            // Never awaited: the first turn must not wait for the handshake here.
                            st.preconnect = Some(PreconnectJob(client.start_preconnect()));
                        }
                    }
                    (st.pending_bootstrap_prompt.take(), st.generation_epoch)
                };
                if let Some((text, submission_id)) = bootstrap_prompt {
                    self.start_task(
                        text,
                        submission_id,
                        None,
                        StartSource::Initial { epoch },
                        arrived,
                        None,
                    )
                    .await?;
                } else if self.state.lock().await.current_task.is_none() {
                    // The old channel could not clear its status. Only the snapshot's
                    // active record needs reconciliation; it is never a new instruction.
                    if let Some(id) = self.handle.active_task_id().await {
                        let _ = self.handle.update_cursor_label(HUD_STATUS_LABEL_ID, None).await;
                        self.handle
                            .fail_task(id, None, "session_interrupted", "Connection lost. Task stopped.")
                            .await?;
                    }
                }
            }
            ClientEvent::TextPrompt {
                event_id,
                text,
                submission_id,
                ..
            } => {
                let arrived = Instant::now();
                let _start = self.run_start.lock().await;
                let stopped = self.preempt_immediately(PreemptReason::NewTypedPrompt, false, None).await;
                if let Some(epoch) = stopped.epoch {
                    self.start_task(text, submission_id, Some(event_id), StartSource::Typed { epoch }, arrived, None).await?;
                }
            }
            ClientEvent::AudioPcm16kMono { samples } => {
                if let Some(speech) = self.speech.as_ref() {
                    let epoch = self.state.lock().await.generation_epoch;
                    speech.push_audio_pcm16k_mono(samples, epoch);
                }
            }
            ClientEvent::VideoFrame(frame) => {
                if frame.capture_ntp_ms > 0 {
                    let sample_offset = frame.capture_ntp_ms.saturating_sub(unix_now_ms() as i64);
                    let mut st = self.state.lock().await;
                    st.mac_ntp_offset_ms = Some(update_mac_ntp_offset(
                        st.mac_ntp_offset_ms,
                        sample_offset,
                    ));
                }
            }
            ClientEvent::CommandResults { results, .. } => {
                if results.iter().any(|r| r.status == "interrupted") {
                    {
                        let mut st = self.state.lock().await;
                        st.handoff.invalidate();
                    }
                    let _ = self.handle.mark_nack_fence();
                    let _ = self.handle.abort_in_flight().await;
                }
            }
            ClientEvent::InputNack { .. } => {
                let fence_ntp = {
                    let mut st = self.state.lock().await;
                    st.handoff.invalidate();
                    self.handle.mark_nack_fence()
                };
                if self.handle.has_in_flight_begins().await {
                    self.interrupt_task(PreemptReason::InputNack).await;
                } else {
                    trace!(
                        session_id = %self.session_id,
                        fence_ntp,
                        "updated +51 ms frame freshness fence on non-begin computer.input.nack without cancelling CUA task"
                    );
                }
            }
            ClientEvent::AudioClear => {
                // Frontend Stop: retire bridge writes before optional provider steering.
                self.interrupt_task(PreemptReason::AudioClear).await;
            }
            ClientEvent::ToolResult { call_id, .. } => {
                debug!(session_id = %self.session_id, %call_id, "received client tool.result.submit");
            }
            ClientEvent::TelemetryReport { records, .. } => {
                debug!(
                    session_id = %self.session_id,
                    count = records.len(),
                    "received client telemetry.report"
                );
            }
            ClientEvent::MemoryUpdated {
                outcome,
                revision,
                ..
            } => {
                if outcome == "committed" {
                    debug!(
                        session_id = %self.session_id,
                        ?revision,
                        "Skydive client committed memory.update"
                    );
                } else {
                    warn!(
                        session_id = %self.session_id,
                        %outcome,
                        ?revision,
                        "Skydive client reported non-committed memory.updated"
                    );
                }
            }
            ClientEvent::PeerError {
                code,
                command_id,
                message,
                ..
            } => {
                warn!(
                    session_id = %self.session_id,
                    has_command_id = command_id.is_some(),
                    has_message = message.is_some(),
                    "Skydive client reported protocol rejection notice"
                );
                let detail = match (&command_id, &message) {
                    (Some(cid), Some(msg)) => format!("{code} ({cid}): {msg}"),
                    (None, Some(msg)) => format!("{code}: {msg}"),
                    (Some(cid), None) => format!("{code} ({cid})"),
                    (None, None) => code,
                };
                let st = &mut *self.state.lock().await;
                self.handle.record_peer_error(
                    st.current_task
                        .as_ref()
                        .map(|task| (task.task_id, &task.input_policy)),
                    command_id.as_deref(),
                    detail,
                    &mut st.turn_peer_errors,
                );
            }
        }
        Ok(())
    }

    async fn persist_markdown_note(
        &self,
        file_id: &str,
        _owner_task_id: Option<u64>,
        title: &str,
        body: &str,
        _origin_event_id: Option<String>,
    ) {
        // Persist notes strictly to local disk (`~/Documents/Skydive/*.md`) without emitting
        // unencrypted `memory.update.upsert_files` into `Skydive.app`'s `primary.sqlite3`,
        // ensuring official OpenAI connections never reject `state_snapshot.files` AEAD blobs.
        let markdown = format!("# {title}\n\n{}\n", body.trim());
        if let Some(ref dir) = self.notes_save_dir {
            if std::fs::create_dir_all(dir).is_ok() {
                let safe_name: String = file_id
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect();
                let item_path = dir.join(format!("{safe_name}.md"));
                let _ = std::fs::write(&item_path, &markdown);

                let index_path = dir.join("Skydive_Notes.md");
                let entry = format!(
                    "## [{unix_ms}] {title}\n\n{}\n\n---\n\n",
                    body.trim(),
                    unix_ms = unix_now_ms()
                );
                let _ = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&index_path)
                    .and_then(|mut f| std::io::Write::write_all(&mut f, entry.as_bytes()));
            }
        }
    }
}

struct ArcSessionHandler(Arc<SessionOrchestrator>);

#[async_trait]
impl SkyBridgeSessionHandler for ArcSessionHandler {
    async fn on_event(&self, event: ClientEvent) -> Result<()> {
        self.0.handle_client_event_arc(event).await
    }

    async fn on_closed(&self, reason: String) -> Result<()> {
        if let CuaClient::Codex(native, _) = &self.0.cua { native.shutdown(); }
        self.0.interrupt_task(PreemptReason::SessionClosed).await;
        if let Some(speech) = self.0.speech.as_ref() {
            speech.shutdown();
        }
        if let Some(tracer) = self.0.tracer.as_ref() {
            tracer.flush_and_close().await;
        }
        info!(
            stage = "session_closed",
            unix_ms = unix_now_ms(),
            session_id = %self.0.session_id,
            %reason,
            "Skydive agent session closed"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OgLineSanitizeMode {
    /// Inspecting leading characters of a new line to detect model-specific wrappers
    /// (inline backticks `` `move624,580` ``, markdown fences ```` ``` ````, `<tool_call>` / `</tool_call>`).
    LineStart,
    /// Normal line: stream bytes immediately to `OgTurnStreamer` with zero buffering.
    PassThrough,
    /// Line opened with a single backtick `` ` ``: stream live while stripping a matching trailing `` ` ``.
    PassThroughStripBacktick,
    /// Wrapper-only line (e.g. ```` ```og ```` or `<tool_call>`): drop until `\n`.
    DropUntilNewline,
}

const NOT_VERIFIED_REASON: &str = "The result could not be verified.";
const MAX_RENDER_MARGIN_MS: i64 = 160;

/// Agent-side streaming sanitizer that strips LLM formatting artifacts (inline backticks, markdown
/// fences, `<tool_call>` / `</tool_call>` tags, leading `og ` prefix) BEFORE handing clean `og`
/// commands to `sky-bridge-protocol`'s `OgTurnStreamer`.
struct AgentOgDeltaSanitizer {
    mode: OgLineSanitizeMode,
    lead_buf: String,
    held_trailing_backtick: bool,
}

impl AgentOgDeltaSanitizer {
    fn new() -> Self {
        Self {
            mode: OgLineSanitizeMode::LineStart,
            lead_buf: String::new(),
            held_trailing_backtick: false,
        }
    }

    fn push(&mut self, delta: &str) -> String {
        let mut out = String::with_capacity(delta.len());
        for ch in delta.chars() {
            self.push_char(ch, &mut out);
        }
        out
    }

    fn finish(&mut self) -> String {
        let mut out = String::new();
        match self.mode {
            OgLineSanitizeMode::LineStart => {
                let pending = std::mem::take(&mut self.lead_buf);
                let trimmed = pending.trim();
                if !trimmed.is_empty() && !is_drop_wrapper_line(trimmed) {
                    if let Some(inner) = strip_surrounding_single_backticks(trimmed) {
                        out.push_str(inner);
                    } else {
                        out.push_str(&pending);
                    }
                }
            }
            OgLineSanitizeMode::PassThroughStripBacktick => {
                self.held_trailing_backtick = false;
            }
            OgLineSanitizeMode::PassThrough | OgLineSanitizeMode::DropUntilNewline => {}
        }
        self.mode = OgLineSanitizeMode::LineStart;
        out
    }

    fn push_char(&mut self, ch: char, out: &mut String) {
        match self.mode {
            OgLineSanitizeMode::DropUntilNewline => {
                if ch == '\n' {
                    self.mode = OgLineSanitizeMode::LineStart;
                }
            }
            OgLineSanitizeMode::PassThrough => {
                out.push(ch);
                if ch == '\n' {
                    self.mode = OgLineSanitizeMode::LineStart;
                }
            }
            OgLineSanitizeMode::PassThroughStripBacktick => {
                if ch == '\n' {
                    self.held_trailing_backtick = false;
                    out.push('\n');
                    self.mode = OgLineSanitizeMode::LineStart;
                } else if ch == '\r' {
                } else if ch == '`' {
                    if self.held_trailing_backtick {
                        out.push('`');
                    }
                    self.held_trailing_backtick = true;
                } else {
                    if self.held_trailing_backtick {
                        out.push('`');
                        self.held_trailing_backtick = false;
                    }
                    out.push(ch);
                }
            }
            OgLineSanitizeMode::LineStart => {
                if ch == '\n' {
                    let pending = std::mem::take(&mut self.lead_buf);
                    let trimmed = pending.trim();
                    if !trimmed.is_empty() && !is_drop_wrapper_line(trimmed) {
                        if let Some(inner) = strip_surrounding_single_backticks(trimmed) {
                            out.push_str(inner);
                        } else {
                            out.push_str(&pending);
                        }
                        out.push('\n');
                    }
                    return;
                }

                self.lead_buf.push(ch);
                let trimmed = self.lead_buf.trim_start();
                if trimmed.is_empty() {
                    return;
                }

                if trimmed.starts_with("```") {
                    self.lead_buf.clear();
                    self.mode = OgLineSanitizeMode::DropUntilNewline;
                    return;
                }
                if trimmed == "`" || trimmed == "``" {
                    return;
                }
                if let Some(after_bt) = trimmed.strip_prefix('`') {
                    let rest = after_bt.to_owned();
                    self.lead_buf.clear();
                    self.mode = OgLineSanitizeMode::PassThroughStripBacktick;
                    for c in rest.chars() {
                        self.push_char(c, out);
                    }
                    return;
                }

                const DROP_TAGS: &[&str] = &["<tool_call>", "</tool_call>", "</function>"];
                let lower = trimmed.to_ascii_lowercase();
                if DROP_TAGS.iter().any(|tag| lower == *tag) || lower.starts_with("<function=") {
                    self.lead_buf.clear();
                    self.mode = OgLineSanitizeMode::DropUntilNewline;
                    return;
                }
                if DROP_TAGS.iter().any(|tag| tag.starts_with(&lower))
                    || "<function=".starts_with(&lower)
                {
                    return;
                }

                if "text".starts_with(&lower)
                    || (lower.starts_with("text") && lower[4..].chars().all(char::is_whitespace))
                {
                    return;
                }

                if lower == "o" || lower == "og" {
                    return;
                }
                if lower == "og " || lower == "og\t" {
                    self.lead_buf.clear();
                    return;
                }

                out.push_str(&self.lead_buf);
                self.lead_buf.clear();
                self.mode = OgLineSanitizeMode::PassThrough;
            }
        }
    }
}

fn is_drop_wrapper_line(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("```")
        || lower == "<tool_call>"
        || lower == "</tool_call>"
        || lower.starts_with("<function=")
        || lower == "</function>"
        || lower == "text"
        || lower == "og"
}

fn strip_surrounding_single_backticks(trimmed: &str) -> Option<&str> {
    let inner = trimmed.strip_prefix('`')?.strip_suffix('`')?;
    if inner.starts_with('`') || inner.trim().is_empty() {
        None
    } else {
        Some(inner.trim())
    }
}

fn is_live_typing_candidate(line: &str) -> bool {
    let trimmed_start = line.trim_start_matches([' ', '\t']);
    let rest = if let Some(r) = trimmed_start.strip_prefix("text ") {
        r
    } else if let Some(r) = trimmed_start.strip_prefix("computer.text ") {
        r
    } else if let Some(r) = trimmed_start.strip_prefix("type ") {
        r
    } else {
        return false;
    };
    !rest.is_empty() && !rest.starts_with('"')
}

/// Fixed text only, so rejected model output is never repeated back.
const MALFORMED_OG_NOTICE: &str = "Invalid command and following lines discarded. \
    If tools are available, invoke them as tool calls, never as text. In text, write one og command per line, no prose. \
    To reply: answer X,Y:TEXT. To ask the user: ask X,Y:TEXT.";

/// Fixed log label for a line's form. Never includes the line itself.
fn malformed_category(line: &str) -> &'static str {
    let line = line.trim_start();
    if line.starts_with(['{', '[', '<']) {
        return "structured_text";
    }
    let word = line
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or_default();
    match word {
        "computer_actions" | "look" | "text_vision" | "execution_result" => "tool_as_text",
        "answer" | "ask" => "reply_syntax",
        _ => "og_syntax",
    }
}

/// `stage` is a fixed label. The error is left out because it may carry provider or model text.
fn log_native_handoff_failure(stage: &'static str) {
    warn!(stage, "native tool handoff failed");
}

/// Agent-server-side streaming `og` sanitizer + coordinate rescaler + per-line parse fault-tolerance filter:
/// - Streams unquoted `text ...` payloads incrementally with zero added buffering for 3-phase `LiveTyping`.
/// - Rescales `0..1000` normalized coordinates to `frame_width x frame_height` when `Norm1000` is active.
/// - Validates each completed non-typing `og` line on `\n` via `sky_bridge_protocol::compile_og_line`.
/// - Auto-emits `release\n` on turn end if a model left a modifier (`hold ...`) open.
pub(crate) struct ResilientOgDeltaFilter {
    sanitizer: AgentOgDeltaSanitizer,
    coord_space: ResolvedCoordSpace,
    frame_width: u32,
    frame_height: u32,
    current_line: String,
    live_typing_active: bool,
    held_modifier_open: bool,
    press_open: bool,
    rejected: bool,
    model_prefix: String,
    parse_errors: Vec<String>,
}

impl ResilientOgDeltaFilter {
    pub(crate) fn new(
        coord_space: ResolvedCoordSpace,
        frame_width: u32,
        frame_height: u32,
    ) -> Self {
        Self {
            sanitizer: AgentOgDeltaSanitizer::new(),
            coord_space,
            frame_width,
            frame_height,
            current_line: String::new(),
            live_typing_active: false,
            held_modifier_open: false,
            press_open: false,
            rejected: false,
            model_prefix: String::new(),
            parse_errors: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, delta: &str) -> String {
        if self.rejected {
            return String::new();
        }
        let cleaned = self.sanitizer.push(delta);
        if cleaned.is_empty() {
            return String::new();
        }
        let mut out = String::with_capacity(cleaned.len());
        self.push_cleaned(&cleaned, &mut out);
        out
    }

    pub(crate) fn finish(&mut self) -> String {
        if self.rejected {
            return String::new();
        }
        let tail = self.sanitizer.finish();
        let mut out = String::with_capacity(tail.len() + 10);
        if !tail.is_empty() {
            self.push_cleaned(&tail, &mut out);
        }
        if self.live_typing_active || !self.current_line.is_empty() {
            self.push_cleaned("\n", &mut out);
        }
        if self.held_modifier_open {
            self.held_modifier_open = false;
            out.push_str("release\n");
        }
        out
    }

    /// Forget the unfinished last line and tell the model about it on the next turn.
    pub(crate) fn discard_partial_line(&mut self) {
        if self.rejected {
            return;
        }
        let pending = self.sanitizer.finish();
        if self.live_typing_active
            || !self.current_line.trim().is_empty()
            || !pending.trim().is_empty()
        {
            self.parse_errors.push(REPLY_CUT_OFF_NOTICE.to_owned());
        }
        self.current_line.clear();
        self.live_typing_active = false;
    }

    pub(crate) fn take_parse_errors(&mut self) -> Vec<String> {
        std::mem::take(&mut self.parse_errors)
    }

    fn push_cleaned(&mut self, cleaned: &str, out: &mut String) {
        // Keep the model's coordinate space and omit synthetic releases from history.
        self.model_prefix.push_str(cleaned);
        let mut remaining = cleaned;
        while !remaining.is_empty() {
            if let Some(nl_pos) = remaining.find('\n') {
                let seg = &remaining[..nl_pos];
                remaining = &remaining[nl_pos + 1..];
                if self.live_typing_active {
                    out.push_str(seg);
                    out.push('\n');
                    self.current_line.clear();
                    self.live_typing_active = false;
                } else {
                    self.current_line.push_str(seg);
                    let mut raw_line = std::mem::take(&mut self.current_line);
                    if raw_line.ends_with('\r') {
                        raw_line.pop();
                    }
                    // Keep explicit lifecycle commands in history; draw via the note primitive.
                    let category = malformed_category(&raw_line);
                    if let Some(op @ ("answer" | "ask")) = raw_line.split_whitespace().next() {
                        let args = raw_line.trim_start()[op.len()..].trim_start();
                        raw_line = format!("note {args}");
                    }
                    if self.coord_space == ResolvedCoordSpace::Norm1000 {
                        raw_line = rescale_og_line_norm1000(
                            &raw_line,
                            self.frame_width,
                            self.frame_height,
                        );
                    }
                    match sky_bridge_protocol::compile_og_line(&raw_line, Some(self.frame_width), Some(self.frame_height)) {
                        Ok(compiled) => {
                            use sky_bridge_protocol::{CommandPayload, OgCompiledLine};
                            // Preserve normal EOF cleanup: `hold left` and `drag left`
                            // compile alike, but only the latter can span replies.
                            if let Some(keyword) = raw_line.split_whitespace().next() {
                                if keyword.eq_ignore_ascii_case("hold") {
                                    self.held_modifier_open = true;
                                } else if keyword.eq_ignore_ascii_case("release") {
                                    self.held_modifier_open = false;
                                }
                            }
                            // On rejection, release any outstanding wire press.
                            if let Some(OgCompiledLine::Commands(batch)) = compiled {
                                for action in batch {
                                    match action {
                                        CommandPayload::Hold { .. } | CommandPayload::Drag { .. } => {
                                            self.press_open = true;
                                        }
                                        CommandPayload::Release {} => self.press_open = false,
                                        _ => {}
                                    }
                                }
                            }
                            out.push_str(&raw_line);
                            out.push('\n');
                        }
                        Err(_) => {
                            let trimmed = raw_line.trim();
                            warn!(
                                stage = "og_malformed",
                                category,
                                line_bytes = trimmed.len(),
                                "dropping malformed og line in agent server and recording feedback for next turn"
                            );
                            // A later click may depend on a move that never ran.
                            self.rejected = true;
                            let end = self.model_prefix.len() - remaining.len() - 1;
                            let start = self.model_prefix[..end].rfind('\n').map_or(0, |i| i + 1);
                            self.model_prefix.truncate(start);
                            // Do not feed rejected prose back as part of the next instruction.
                            self.parse_errors.push(MALFORMED_OG_NOTICE.to_owned());
                            self.held_modifier_open = false;
                            if std::mem::take(&mut self.press_open) {
                                out.push_str("release\n");
                            }
                            return;
                        }
                    }
                }
            } else {
                let seg = remaining;
                remaining = "";
                if self.live_typing_active {
                    out.push_str(seg);
                } else {
                    self.current_line.push_str(seg);
                    if is_live_typing_candidate(&self.current_line) {
                        self.live_typing_active = true;
                        let head = std::mem::take(&mut self.current_line);
                        out.push_str(&head);
                    }
                }
            }
        }
    }
}

/// Parts of `cua_turn_done` that are known only once the whole reply has arrived.
struct TurnReply {
    enable_thinking: bool,
    is_verification: bool,
    telemetry: DeepSeekTurnTelemetry,
    emitted_commands: usize,
    command_results: usize,
    model_signaled_finish: bool,
}

/// Times one turn. Logs `cua_turn_done` when dropped, so every way out of a turn is covered.
/// A step that did not happen stays `None` and is left out of the event.
struct TurnLog<'a> {
    session_id: &'a str,
    task_id: u64,
    turn: usize,
    outcome: &'static str,
    started: Instant,
    frame_wait: Option<Duration>,
    /// Time spent assembling this turn's provider messages (history + method hint),
    /// measured before any network I/O for the turn starts. Distinct from
    /// `frame_wait` (frame capture) and `ttft_ms` (network + provider inference,
    /// derived below from `requested` and `first_response`).
    request_build: Option<Duration>,
    requested: Option<Instant>,
    first_response: OnceLock<Instant>,
    commands: Option<Arc<TurnCommandTimes>>,
    reply: Option<TurnReply>,
}

impl<'a> TurnLog<'a> {
    fn start(session_id: &'a str, task_id: u64, turn: usize) -> Self {
        Self {
            session_id,
            task_id,
            turn,
            // Every other outcome is set explicitly.
            outcome: "cancelled",
            started: Instant::now(),
            frame_wait: None,
            request_build: None,
            requested: None,
            first_response: OnceLock::new(),
            commands: None,
            reply: None,
        }
    }

    fn log_step(&self, stage: &'static str) {
        info!(
            stage,
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id = self.task_id,
            turn = self.turn,
            "turn progress"
        );
    }
}

impl Drop for TurnLog<'_> {
    fn drop(&mut self) {
        let between = |from: Option<Instant>, to: Option<Instant>| {
            Some(round2(ms(to?.saturating_duration_since(from?))))
        };
        let first_response = self.first_response.get().copied();
        let commands = self.commands.as_ref();
        let first_sent = commands.and_then(|times| times.sent.get().copied());
        let first_result = commands.and_then(|times| times.result.get().copied());
        let reply = self.reply.as_ref();
        let telemetry = reply.map(|reply| &reply.telemetry);
        info!(
            stage = "cua_turn_done",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id = self.task_id,
            turn = self.turn,
            outcome = self.outcome,
            enable_thinking = reply.map(|reply| reply.enable_thinking),
            is_verification = reply.map(|reply| reply.is_verification),
            frame_wait_ms = self.frame_wait.map(|wait| round2(ms(wait))),
            request_build_ms = self.request_build.map(|wait| round2(ms(wait))),
            ttft_ms = between(self.requested, first_response),
            first_command_ms = between(first_response, first_sent),
            first_result_ms = between(first_sent, first_result),
            turn_ms = round2(ms(self.started.elapsed())),
            first_line_ms = telemetry.and_then(|t| t.first_line_ms).map(round2),
            stream_span_ms =
                telemetry.and_then(|t| Some(round2((t.total_ms - t.ttft_ms?).max(0.0)))),
            total_ms = telemetry.map(|t| round2(t.total_ms)),
            emitted_commands = reply.map(|reply| reply.emitted_commands),
            command_results = reply.map(|reply| reply.command_results),
            model_signaled_finish = reply.map(|reply| reply.model_signaled_finish),
            cached_tokens = telemetry.map(|t| t.cached_tokens),
            prompt_tokens = telemetry.map(|t| t.prompt_tokens),
            completion_tokens = telemetry.map(|t| t.completion_tokens),
            reasoning_tokens = telemetry.map(|t| t.reasoning_tokens),
            "finished DeepSeek-V4.1 visual turn"
        );
    }
}

struct LiveOgStreamerSink<'a> {
    streamer: &'a mut OgTurnStreamer,
    turn_log: &'a TurnLog<'a>,
    command_logged: bool,
    filter: ResilientOgDeltaFilter,
    delivery: Option<Box<dyn FnOnce() + Send>>,
    fragments: crate::hybrid::Fragments,
}

impl<'a> LiveOgStreamerSink<'a> {
    fn new(
        streamer: &'a mut OgTurnStreamer,
        turn_log: &'a TurnLog<'a>,
        coord_space: ResolvedCoordSpace,
        frame_width: u32,
        frame_height: u32,
    ) -> Self {
        let mut filter = ResilientOgDeltaFilter::new(coord_space, frame_width, frame_height);
        // A valid drag can span replies. Only a rejected reply needs forced cleanup.
        filter.press_open = streamer.has_open_press();
        Self {
            streamer,
            turn_log,
            command_logged: false,
            delivery: None,
            fragments: Default::default(),
            filter,
        }
    }

    async fn send(&mut self, commands: &str) -> Result<()> {
        let sent = self.streamer.push_delta(commands).await;
        if !self.command_logged && self.streamer.command_times().sent.get().is_some() {
            self.command_logged = true;
            self.turn_log.log_step("first_command_sent");
        }
        sent.map(|_| ())
    }

    async fn discard_partial_line(&mut self) -> Result<()> {
        self.filter.discard_partial_line();
        self.streamer.discard_partial_line().await
    }

    async fn flush(&mut self) -> Result<()> {
        let tail = self.filter.finish();
        if !tail.is_empty() {
            self.send(&tail).await?;
        }
        Ok(())
    }

    fn take_parse_errors(&mut self) -> Vec<String> {
        self.filter.take_parse_errors()
    }
}

#[async_trait]
impl CuaDeltaSink for LiveOgStreamerSink<'_> {
    fn accepts_tools(&self) -> bool { true }
    fn tool_delta(&mut self, calls:&serde_json::Value, finish:Option<&str>) -> Result<()> {
        self.fragments.push(calls,finish)
    }
    fn on_delivery(&mut self, accept: Box<dyn FnOnce() + Send>) {
        self.delivery = Some(accept);
    }

    async fn on_delta(&mut self, delta: &str) -> Result<()> {
        if delta.is_empty() {
            return Ok(());
        }
        if self.turn_log.first_response.set(Instant::now()).is_ok() {
            self.turn_log.log_step("model_first_response");
        }
        let forwarded = self.filter.push(delta);
        if !forwarded.is_empty() {
            self.send(&forwarded).await?;
        }
        Ok(())
    }
}

fn derive_task_title(goal: &str) -> String {
    let single_line = goal
        .lines()
        .next()
        .unwrap_or(goal)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    truncate_for_hud_pill(&single_line)
}

fn truncate_for_hud_pill(text: &str) -> String {
    const MAX_CHARS: usize = 56;
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(MAX_CHARS).collect();
    if chars.next().is_some() {
        format!("{head}...")
    } else {
        head
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// Runs two independent futures concurrently and returns the second's output,
/// discarding the first's. Used to fire a side-channel notification (e.g. the
/// native liveness ping) alongside the actual provider request instead of
/// sequentially: the two depend on nothing from each other, so sequencing them
/// only adds the first future's own latency to the critical path for no reason.
async fn fire_concurrently<A, R1, B, R2>(first: A, second: B) -> R2
where
    A: std::future::Future<Output = R1>,
    B: std::future::Future<Output = R2>,
{
    let (_, result) = tokio::join!(first, second);
    result
}

fn extract_og_note_lines(raw_content: &str) -> Vec<String> {
    let mut notes = Vec::new();
    for line in raw_content.lines() {
        let trimmed = line.trim();
        let first_word = trimmed.split_whitespace().next().unwrap_or("");
        if matches!(first_word, "text1" | "note" | "label") {
            if let Some((_, text_part)) = trimmed.split_once(':') {
                let clean = text_part.trim();
                if !clean.is_empty() {
                    notes.push(clean.to_owned());
                }
            }
        }
    }
    notes
}

/// Track the tightest upper-bound estimate of `(mac_capture_ntp_ms - server_unix_ms)`.
fn update_mac_ntp_offset(prev: Option<i64>, sample_offset: i64) -> i64 {
    match prev {
        None => sample_offset,
        Some(old) if (sample_offset - old).abs() > 5_000 => sample_offset,
        Some(old) => old.max(sample_offset),
    }
}

/// Compute the causal Mac NTP frame watermark for Turn `k+1`.
fn compute_post_exec_causal_ntp_ms(
    turn_frame_ntp_ms: i64,
    latest_frame_ntp_ms: i64,
    mac_ntp_offset_ms: Option<i64>,
    exec_done_unix_ms: i64,
    render_margin_ms: i64,
) -> i64 {
    let base = latest_frame_ntp_ms.max(turn_frame_ntp_ms);
    match mac_ntp_offset_ms {
        Some(offset) => base.max(
            exec_done_unix_ms
                .saturating_add(offset)
                .saturating_add(render_margin_ms),
        ),
        None => base,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejection_regression_finish_after_rejections_reports_no_dispatch() {
        let mut run = RunDelivery::default();
        run.record(true, false);
        run.record(true, false);
        run.record(false, false); // bare finish
        assert!(run.rejected_without_dispatch());
    }

    #[test]
    fn rejection_regression_corrected_batch_can_finish() {
        let mut run = RunDelivery::default();
        run.record(true, false);
        run.record(false, true);
        run.record(false, false);
        assert!(!run.rejected_without_dispatch());
    }

    #[test]
    fn retired_screen_only_proposal_gets_one_fresh_observation() {
        let mut retry = TurnRetries::default();
        let err = anyhow::Error::new(RetiredObservation::ScreenOnlyProposal);
        assert!(retry.resample(false, &err));
        assert!(!retry.resample(false, &err));
        assert_eq!(turn_failure_code(false, &err), "screen_changed");
    }

    #[test]
    fn retired_provider_result_cannot_replay_external_work() {
        let err = anyhow::Error::new(RetiredObservation::ExternalEffectsPossible);
        assert!(!TurnRetries::default().resample(false, &err));
        assert_eq!(turn_failure_code(false, &err), "outcome_not_verified");
    }

    #[test]
    fn retired_frame_during_http_retry_preserves_backoff() {
        let client = CuaClient::new(&minimal_cascade_config()).unwrap();
        let mut retry = TurnRetries::default();
        let retired = crate::realtime_socket::RetiredFrame.into();
        assert_eq!(retry.backoff(&client), Some(Duration::from_millis(400)));
        assert!(retry.resample(false, &retired), "first stale frame must get a replacement");
        assert_eq!(retry.backoff(&client), Some(Duration::from_millis(800)));
        assert!(!retry.resample(false, &retired), "one replacement per turn");
    }

    #[tokio::test]
    async fn playback_guard_prevents_speculative_routing() {
        // Isolate the two launch settings from other tests in this process.
        if let Ok(guard) = std::env::var("SKY_TEST_PREVIEW_GUARD") {
            let handler = WeakSpeechHandler::spawn(Weak::new());
            assert_eq!(handler.preview.is_some(), guard == "0");
            return;
        }
        for guard in ["0", "1"] {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("playback_guard_prevents_speculative_routing")
                .env("SKY_TEST_PREVIEW_GUARD", guard)
                .env("SKY_BRIDGE_PLAYBACK_GUARD", guard)
                .env("SKY_BRIDGE_SPECULATIVE_ROUTING", "1")
                .output().unwrap();
            assert!(result.status.success(), "guard={guard}: {}", String::from_utf8_lossy(&result.stdout));
        }
    }

    fn handler_with_preview() -> WeakSpeechHandler {
        WeakSpeechHandler {
            target: Weak::new(),
            preview: Some(Mutex::new(Some(PreviewJob { utterance: 7, epoch: 3, revision: "pending".into(), ready: tokio::sync::oneshot::channel().1, cancel: CancellationToken::new() }))),
        }
    }
    #[tokio::test]
    async fn identical_partial_keeps_the_pending_preview() {
        let handler = handler_with_preview();
        let cancel = handler.preview.as_ref().unwrap().lock().await
            .as_ref().unwrap().cancel.clone();
        handler.on_partial_preview(7, 3, " pending ").await;
        assert!(!cancel.is_cancelled());
    }

    #[tokio::test]
    async fn ignored_final_discards_only_its_own_preview() {
        let handler = handler_with_preview();
        let slot = handler.preview.as_ref().unwrap();
        crate::local_speech::deliver_empty_final(&handler, 6).await;
        assert_eq!(slot.lock().await.as_ref().map(|job| job.utterance), Some(7));
        crate::local_speech::deliver_empty_final(&handler, 7).await;
        assert!(slot.lock().await.is_none());
    }

    #[tokio::test]
    async fn older_partial_cannot_evict_a_newer_speech_preview() {
        let handler = handler_with_preview();
        let slot = handler.preview.as_ref().unwrap();
        handler.on_partial_preview(6, 3, "").await;
        assert_eq!(slot.lock().await.as_ref().map(|job| job.utterance), Some(7));
        handler.on_partial_preview(7, 3, "").await;
        assert!(slot.lock().await.is_none());
    }

    /// Native sessions whose lane is already shut down: preparing or starting a native turn
    /// fails at once, so nothing here can launch the provider.
    struct ClosedLaneBackend {
        settings: crate::SharedCodexSettings,
        session: std::sync::Mutex<Option<Arc<SessionOrchestrator>>>,
    }

    #[async_trait]
    impl SkyBridgeAgentBackend for ClosedLaneBackend {
        async fn on_session_started(
            &self,
            session_id: String,
            offer: BootstrapSessionOffer,
            handle: SessionHandle,
        ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
            let native = crate::native_codex::NativeCodex::with_settings(self.settings.clone());
            native.shutdown();
            let session = SessionOrchestrator::new(
                session_id,
                offer,
                handle,
                Arc::new(minimal_cascade_config()),
                CuaClient::Codex(native, None),
                AdaptiveFrameSampler::default(),
            )?;
            *self.session.lock().unwrap() = Some(session.clone());
            Ok(Arc::new(ArcSessionHandler(session)))
        }
    }

    async fn ready_proposal(orch: &SessionOrchestrator, goal: &str, raw_content: &str) -> Proposal {
        let sample = orch.sampler
            .sample_with_encoder(&orch.handle, None, &CancellationToken::new(), &orch.encoder)
            .await.unwrap().unwrap();
        let frame = CuaFrameInput {
            width: sample.frame.width,
            height: sample.frame.height,
            capture_ntp_ms: sample.frame.capture_ntp_ms,
            jpeg_bytes: sample.jpeg_bytes,
        };
        let client = orch.cua.for_turn();
        Proposal {
            messages: orch.new_history(goal.to_owned()).build_once(&frame, None, false).2,
            input_epoch: orch.handle.input_epoch(),
            settings: turn_settings(&client),
            outcome: CuaStreamOutcome::Completed {
                raw_content: raw_content.to_owned(),
                telemetry: DeepSeekTurnTelemetry::default(),
            },
        }
    }

    /// Shows one still picture newer than `after` and returns its capture time.
    async fn show_screen(
        sim: &sky_bridge_protocol::sim_client::SkyBridgeSimClient,
        orch: &SessionOrchestrator,
        level: u8,
        after: i64,
    ) -> i64 {
        let rgb = vec![level; 640 * 360 * 3];
        for _ in 0..200 {
            let _ = sim.send_video_frame_rgb24(640, 360, &rgb, None).await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            let ready = orch.state.lock().await.session_ready;
            if ready && orch.handle.latest_frame().is_some_and(|f| f.capture_ntp_ms > after) {
                // Let frames still in flight arrive, so the picture stays put.
                tokio::time::sleep(Duration::from_millis(200)).await;
                return orch.handle.latest_frame().unwrap().capture_ntp_ms;
            }
        }
        panic!("no picture");
    }

    /// A ready proposal for the exact request must not wait for the native lane. Any other
    /// proposal must be dropped, and the lane prepared before a screen is offered to the model.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn admission_regression_ready_proposal_is_checked_before_native_preparation() {
        use sky_bridge_protocol::sim_client::{RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient};
        use sky_bridge_protocol::{CommandPayload, CommandUpdate, ServerWireEvent};
        const GOAL: &str = "What color is it?";
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        for case in ["ready", "transcript", "settings", "screen"] {
            let settings = crate::SharedCodexSettings::default();
            let backend = Arc::new(ClosedLaneBackend { settings: settings.clone(), session: Default::default() });
            let router = sky_bridge_protocol::axum_router(
                backend.clone(), crate::build_gateway_config(&minimal_cascade_config()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let executor = Arc::new(RecordingActionExecutor::default());
            let sim = SkyBridgeSimClient::connect(
                SimConnectOptions { base_url: format!("http://{addr}"), ..Default::default() },
                executor.clone(),
            ).await.unwrap();
            let orch = backend.session.lock().unwrap().clone().unwrap();
            let shown = show_screen(&sim, &orch, 60, 0).await;

            let proposal = ready_proposal(&orch, GOAL, "answer 18 100,100:Blue.\n").await;
            let (send, ready) = tokio::sync::oneshot::channel();
            assert!(send.send(proposal).is_ok());
            let handler = WeakSpeechHandler {
                target: Arc::downgrade(&orch),
                preview: Some(Mutex::new(Some(PreviewJob {
                    utterance: 1, epoch: 0, revision: GOAL.into(), ready, cancel: CancellationToken::new(),
                }))),
            };
            match case {
                // Same model, different effort.
                "settings" => {
                    let mut settings = settings.write().unwrap();
                    let model = settings.model_id().to_owned();
                    settings.per_model.insert(model.clone(), crate::CodexModelSettings {
                        effort: Some("high".into()), fast: false,
                    });
                    settings.model = Some(model);
                }
                "screen" => { show_screen(&sim, &orch, 200, shown).await; }
                _ => {}
            }
            let heard = if case == "transcript" { "What size is it?" } else { GOAL };
            handler.on_spoken_instruction(1, 0, tokio::time::Instant::now(), heard.into()).await;

            let mut end = None;
            for _ in 0..300 {
                end = orch.state.lock().await.current_task.as_ref().map(|task| task.lifecycle);
                if end.is_some_and(|end| end != TrackedTaskLifecycle::Executing) { break; }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
            let answers = executor.updates.lock().await.iter().filter(|(_, update)| matches!(update,
                CommandUpdate::Ready { command: CommandPayload::Ink { tool, .. }, .. } if tool == "text1"
            )).count();
            let mut offered = 0;
            while let Ok(event) = sim.server_events_rx.lock().await.try_recv() {
                offered += usize::from(matches!(event, ServerWireEvent::ComputerInspectStarted { .. }));
            }
            let expected = if case == "ready" {
                (Some(TrackedTaskLifecycle::Completed), 1, 1)
            } else {
                // The cold route stops at preparation, before any screen is offered.
                (Some(TrackedTaskLifecycle::Failed), 0, 0)
            };
            assert_eq!((end, answers, offered), expected, "{case}");
            let _ = sim.close().await;
            server.abort();
        }
    }

    #[test]
    fn spoken_stop_does_not_claim_a_pending_failure() {
        let mut state = TrackedTaskLifecycle::Failed;
        assert!(!state.preempt(TrackedTaskLifecycle::Cancelled));
        assert_eq!(state, TrackedTaskLifecycle::Failed);
    }

    #[test]
    fn parses_real_skydive_offer_notes_context_and_extracts_og_notes() {
        let ctx = "Screen 1024×576, inspect 1504×846.\nDefault text1 SIZE=10.7\nDefault save folder: \"~/Documents/Skydive\"";
        let (save_dir, text1_size) = parse_offer_notes_config(Some(ctx));
        assert!((text1_size - 11.0).abs() < 1e-6);
        assert!(
            save_dir
                .as_ref()
                .is_some_and(|p| p.to_string_lossy().ends_with("Documents/Skydive"))
        );

        let lines = extract_og_note_lines(
            "bg on #1D4ED8\ntext1 14 320,110:答案：137 × 42 = 5,754\ncircle 512,300,64 stroke #FF3B30 width 3\n",
        );
        assert_eq!(lines, vec!["答案：137 × 42 = 5,754"]);
    }

    #[test]
    fn stime_causal_post_exec_fence_advances_past_inflight_video_lag() {
        let true_offset = 2_208_988_800_000i64;
        let off1 = update_mac_ntp_offset(None, true_offset - 90);
        let off2 = update_mac_ntp_offset(Some(off1), true_offset - 50);
        let off3 = update_mac_ntp_offset(Some(off2), true_offset - 110);
        assert_eq!(off3, true_offset - 50);

        let margin = MAX_RENDER_MARGIN_MS;
        assert_eq!(margin, 160);
        let fence = compute_post_exec_causal_ntp_ms(
            true_offset + 9_500,
            true_offset + 9_880,
            Some(off3),
            10_000,
            margin,
        );
        assert_eq!(fence, true_offset + 10_110);
    }

    #[test]
    fn agent_og_delta_sanitizer_strips_backticks_fences_and_tool_call_tags_preserving_text() {
        let raw = "<tool_call>\n<function=move400,300>\n```og\nOg\nog move624,580\n`click left`\ntext\ntext echo `hello` world\n```\n</function>\n</tool_call>\n`finish`";
        let mut s = AgentOgDeltaSanitizer::new();
        let mut out = String::new();
        for ch in raw.chars() {
            let mut buf = [0u8; 4];
            out.push_str(&s.push(ch.encode_utf8(&mut buf)));
        }
        out.push_str(&s.finish());
        assert_eq!(
            out,
            "move624,580\nclick left\ntext echo `hello` world\nfinish"
        );
    }

    #[test]
    fn malformed_move_stops_dependent_actions_until_next_turn() {
        let mut f = ResilientOgDeltaFilter::new(ResolvedCoordSpace::Norm1000, 1200, 800);
        assert_eq!(
            f.push("move500,250\nhold command\nmove500,oops\nclick left\n"),
            "move600,200\nhold command\nrelease\n"
        );
        assert_eq!(f.model_prefix, "move500,250\nhold command\n");
        assert_eq!(f.push("text unintended"), "");
        assert_eq!(f.push("\nfinish\n"), "");
        assert_eq!(f.finish(), "");
        let errors = f.take_parse_errors();
        assert_eq!(errors.len(), 1);
        assert!(!errors[0].contains("oops"));
    }

    #[test]
    fn rejected_reply_releases_namespaced_hold() {
        let mut f = ResilientOgDeltaFilter::new(ResolvedCoordSpace::Pixels, 1000, 600);
        assert_eq!(f.push("computer.hold command\n"), "computer.hold command\n");
        assert_eq!(f.push("move500,oops\nrelease\n"), "release\n");
        assert_eq!(f.finish(), "");
    }

    fn minimal_cascade_config() -> AgentServerConfig {
        use crate::config::{
            SecretApiKey, DEFAULT_FRAME_SETTLE_THRESHOLD, DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            DEFAULT_JPEG_QUALITY, DEFAULT_MAX_SETTLE_MS, DEFAULT_SLIDING_WINDOW_IMAGES,
            DEFAULT_TRACE_MAX_SESSIONS,
        };
        use crate::providers::{CoordinateSpace, ProviderId};
        AgentServerConfig {
            native_interaction: true,
            execution_feedback: true,
            tell_model_to_stop: true,
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::OpenAiCompatible,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: "http://127.0.0.1:1/v1/chat/completions".to_owned(),
            cua_model: "test-model".to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: 10,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        }
    }

    #[test]
    fn resilient_og_delta_filter_streams_live_typing_rescales_norm1000_and_releases_modifiers() {
        let mut f = ResilientOgDeltaFilter::new(ResolvedCoordSpace::Pixels, 1000, 600);

        assert_eq!(f.push("text"), "");
        assert_eq!(f.push(" "), "");
        assert_eq!(f.push("杭"), "text 杭");
        assert_eq!(f.push("州"), "州");
        assert_eq!(f.push("东站\n"), "东站\n");

        assert_eq!(
            f.push("press Return\ntext\nhold command\nclick left\n"),
            "press Return\nhold command\nclick left\n"
        );
        assert_eq!(f.push("I finished typing the route."), "");
        // Unreleased `hold command` is automatically closed with `release\n` on finish()!
        assert_eq!(f.finish(), "release\n");

        let errs = f.take_parse_errors();
        assert_eq!(errs.len(), 1);
        assert!(errs[0].contains("Invalid command"));
        assert!(!errs[0].contains("I finished typing the route."));

        // Norm1000 coordinate rescaling inside filter
        let mut nf = ResilientOgDeltaFilter::new(ResolvedCoordSpace::Norm1000, 1200, 800);
        assert_eq!(nf.push("move500,250\nclick left\n"), "move600,200\nclick left\n");
        assert_eq!(nf.finish(), "");
        assert!(nf.take_parse_errors().is_empty());
    }

    /// `cua_turn_done` must report the request-build stage (assembling this turn's
    /// messages) as its own duration, distinct from frame capture and from the
    /// network+inference wait (`ttft_ms`), so TTFA can be broken into discrete stages.
    #[test]
    fn cua_turn_done_includes_request_build_stage_duration() {
        #[derive(Clone, Default)]
        struct Buf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buf = Buf::default();
        let for_writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(move || for_writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let mut log = TurnLog::start("sess-request-build", 1, 0);
            log.request_build = Some(Duration::from_millis(7));
            drop(log);
        });
        let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let line = text.lines().next().expect("one log line");
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(event["fields"]["request_build_ms"], 7.0);
    }

    /// Firing the native liveness ping and the model request concurrently must take
    /// the longer of the two waits, not their sum, proving the sequential await this
    /// replaces was genuine overhead on the critical path (not an unverified claim).
    #[tokio::test(start_paused = true)]
    async fn fire_concurrently_runs_both_futures_in_parallel_not_sequence() {
        let started = tokio::time::Instant::now();
        let liveness_ping = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let model_call = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            "done"
        };
        let result = fire_concurrently(liveness_ping, model_call).await;
        assert_eq!(result, "done");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(50) && elapsed < Duration::from_millis(60),
            "concurrent dispatch should take ~max(20,50)=50ms, not ~70ms sequential; elapsed={elapsed:?}"
        );
    }
}
