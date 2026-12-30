use crate::config::AgentServerConfig;
use crate::cua_client::{
    rescale_og_line_norm1000, CuaClient, CuaConversationHistory, CuaDeltaSink, CuaFrameInput,
    CuaStreamOutcome, DeepSeekTurnTelemetry, InferenceTimeout, RetryableRequestError, EMPTY_REPLY_NOTICE,
    PARSE_GUIDANCE, REPLY_CUT_OFF_NOTICE, UNACTED_FINISH_NOTICE,
};
use crate::deepseek_client::DeepSeekCuaClient;
use crate::local_speech::{LocalSpeechClient, SpokenInstructionHandler};
use crate::model_trace::{CuaTurnTraceRecord, SessionModelTracer};
use crate::providers::{ResolvedCoordSpace, VoiceProtocol};
use crate::spoken_intent::{
    route_with_pending, EarlyAction, PreviewJob, PreviewKey, SpokenIntent, SpokenIntentClassifier,
    SpokenIntentInput,
};
use crate::text_context::{self, TextTurns};
use anyhow::{Context, Result};
use async_trait::async_trait;
use sky_bridge_protocol::{
    BootstrapSessionOffer, ClientEvent, DecodedVideoFrame, OgTurnStreamer, SessionHandle,
    SkyBridgeAgentBackend, SkyBridgeSessionHandler, TaskRecord, TaskSource, TurnCommandTimes,
};
use sky_bridge_protocol::guardian::ConfirmResolver;
use sky_bridge_protocol::named_app::{classify_task, DraftClassifier, DraftRules, Frontmost, LocalTask};
use sky_bridge_protocol::outcome_verifier::{
    NoopOutcomeVerifier, OutcomeVerifier, VerificationEvidence, VerificationInput,
    VerificationOutcome,
};
use sky_bridge_server_kit::frame_sampler::SessionJpeg;
use sky_bridge_server_kit::{
    format_turn_outcome, parse_offer_notes_config, unix_now_ms, AdaptiveFrameSampler,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

#[path = "activation.rs"]
mod activation;
pub use activation::{AppActivation, AppTarget};

const HUD_STATUS_LABEL_ID: &str = "skydive_status";

#[derive(Clone)]
struct LocalChecks {
    frontmost: Frontmost,
    classifier: Arc<dyn DraftClassifier>,
    activation: Option<Arc<dyn AppActivation>>,
}

/// `SkyBridgeAgentBackend` with one main vision model, built on `sky-bridge-server-kit`
/// (100% decoupled from the `sky-bridge` proxy).
pub struct CascadeOrchestratorBackend {
    config: Arc<AgentServerConfig>,
    cua: CuaClient,
    sampler: AdaptiveFrameSampler,
    /// `None` asks the session's own model.
    spoken_intent: Option<Arc<dyn SpokenIntentClassifier>>,
    local_checks: Option<LocalChecks>,
    /// Off by default (#19). Sessions only call it when `verifier_attached` is set.
    /// See `sky_bridge_protocol::outcome_verifier`.
    outcome_verifier: Arc<dyn OutcomeVerifier>,
    verifier_attached: bool,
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
            spoken_intent: None,
            local_checks: None,
            outcome_verifier: Arc::new(NoopOutcomeVerifier),
            verifier_attached: false,
            guardian_confirm: None,
            text_vision: None,
        })
    }

    /// Follow these model settings on the native backend. Other backends ignore them.
    #[must_use]
    pub fn with_codex_settings(mut self, settings: crate::SharedCodexSettings) -> Self {
        if let CuaClient::Codex(native, _) = &mut self.cua {
            *native = crate::native_codex::NativeCodex::with_settings(settings);
        }
        self
    }

    /// Only the embedded same-Mac profile owns a local foreground observer.
    #[must_use]
    pub fn with_frontmost(self, observer: Frontmost) -> Self {
        self.with_local_classifier(observer, Arc::new(DraftRules))
    }

    /// Replace draft interpretation without replacing the same-host input guard.
    #[must_use]
    pub fn with_local_classifier(
        mut self,
        frontmost: Frontmost,
        classifier: Arc<dyn DraftClassifier>,
    ) -> Self {
        self.local_checks = Some(LocalChecks {
            frontmost,
            classifier,
            activation: None,
        });
        self
    }

    /// Attach only to a local profile whose signaling peer was authenticated.
    #[must_use]
    pub fn with_app_activation(mut self, desktop: Arc<dyn AppActivation>) -> Self {
        if let Some(checks) = self.local_checks.as_mut() {
            checks.activation = Some(desktop);
        }
        self
    }

    /// Override final transcript classification for sessions on this backend.
    #[must_use]
    pub fn with_spoken_intent_classifier(
        mut self,
        classifier: Arc<dyn SpokenIntentClassifier>,
    ) -> Self {
        self.spoken_intent = Some(classifier);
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

    /// Require confirmation before planner-driven completion in new sessions.
    /// Any other answer fails the task, including `Skipped` and a timeout.
    #[must_use]
    pub fn with_outcome_verifier(mut self, verifier: Arc<dyn OutcomeVerifier>) -> Self {
        self.outcome_verifier = verifier;
        self.verifier_attached = true;
        self
    }

    pub fn config(&self) -> &AgentServerConfig {
        &self.config
    }

    /// The attached verifier, or the no-op default that sessions never call.
    pub fn outcome_verifier(&self) -> &Arc<dyn OutcomeVerifier> {
        &self.outcome_verifier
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
        let orchestrator = SessionOrchestrator::new_with_classifier(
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
            self.spoken_intent.clone(),
            self.local_checks.clone(),
            self.verifier_attached.then(|| self.outcome_verifier.clone()),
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
    CommandInterrupted(u64),
    AwaitingInput(u64),
    NewTypedPrompt,
    SpokenInstruction(DecisionFence),
    SessionClosed,
}

impl PreemptReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::AudioClear => "audio_clear",
            Self::InputNack => "computer.input.nack",
            Self::CommandInterrupted(_) => "command_interrupted",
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
    /// Interrupted by the app or physical input.
    Paused,
    /// Stopped by a spoken request, and held until the user continues.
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
        if dispatched || self.resampled || !err.is::<crate::realtime_socket::RetiredFrame>() {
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
    /// What the app was told, to show the task as active again when it resumes.
    record: TaskRecord,
    /// The goal was held and then continued.
    resumed: bool,
    method: Option<String>,
    input_policy: sky_bridge_protocol::guardian::TaskInputPolicy,
    local_task: Option<LocalTask>,
    focus: Option<AppTarget>,
    turns_started: usize,
    origin_event_id: Option<String>,
    last_turn_ntp_ms: Option<i64>,
    /// Only a frame newer than this can show the result of every command sent so far. Unlike
    /// `last_turn_ntp_ms`, it is never cleared or moved back.
    action_fence_ntp_ms: Option<i64>,
    /// The client ran an action for this task. Kept across interrupted turns.
    commands_ran: bool,
    /// The client reported skipping or failing an action for this task. Missing results do not
    /// count. Kept across turns.
    commands_not_run: bool,
    lifecycle: TrackedTaskLifecycle,
    extracted_note_lines: Vec<String>,
    /// The newest turn that started.
    last_turn: Option<usize>,
    /// The end of this task has been logged, or is about to be.
    end_claimed: bool,
    idle_start: Option<IdleStart>,
}

/// A task that a spoken instruction started while nothing was running, held or queued. Speech
/// that followed the instruction before the run began had no other task to refer to.
struct IdleStart {
    utterance: u32,
    /// From the epoch the instruction was decided in up to, but not including, that of its run.
    before_run: std::ops::Range<u64>,
}

impl IdleStart {
    fn preceded(&self, utterance: u32, heard: u64) -> bool {
        self.utterance.checked_add(1) == Some(utterance) && self.before_run.contains(&heard)
    }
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

/// Fixed error code and message for the app. Never includes a transcript or an app name.
type Refusal = (&'static str, &'static str);

const QUEUE_FULL: Refusal = (
    "queue_full",
    "The queue is full. The newest request was not added.",
);
const CONTINUE_NOT_READY: Refusal = (
    "continue_not_ready",
    "Could not continue: the session is not ready.",
);
const CONTINUE_INTERRUPTED: Refusal = (
    "continue_interrupted",
    "Could not continue: the session changed while work was held.",
);
const CONTINUE_APP_CHANGED: Refusal = (
    "continue_app_changed",
    "Could not continue: the front app changed or could not be checked.",
);

const SPEECH_NOT_ROUTED: Refusal = (
    "speech_not_routed",
    "Could not interpret the spoken request. It was not applied.",
);

const MAX_QUEUED_INSTRUCTIONS: usize = 4;
/// Utterances that may wait while an earlier one is being decided.
const MAX_UNDECIDED_SPEECH: usize = 4;
/// Time for one decision, which is usually one short model request.
const DECISION_TIMEOUT: Duration = Duration::from_secs(4);
/// Total lifetime of a final, including queueing, classification and reclassification.
const MAX_DECISION_WAIT: Duration = Duration::from_secs(5);
/// A longer incomplete utterance is refused, never shortened.
const MAX_PENDING_SPEECH_BYTES: usize = 4096;
/// Method hint for a resumed goal that has no spoken correction.
const RESUMED_METHOD: &str = "keep the current method";

#[derive(Clone)]
struct QueuedInstruction {
    text: String,
    utterance: u32,
}

/// The conditions under which held work may continue.
struct WorkHold {
    /// Read after the cancellation that caused the hold.
    epoch: u64,
    /// The suspended goal, still in `current_task`. `None` when only the queue is held.
    task_id: Option<u64>,
    /// Never logged. `None` without an observer or a reliable answer.
    frontmost: Option<(String, String)>,
}

/// The state a spoken decision was made against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DecisionFence {
    epoch: u64,
    stop_safe_transitions: u64,
}

impl DecisionFence {
    /// Only stops may cross a queue start or physical interruption. A typed replacement,
    /// clear or other invalidation always wins. Check under the same lock as the action.
    fn still_applies(self, st: &OrchestratorState, stops_work: bool) -> bool {
        let stop_safe_transitions = st.stop_safe_transitions - self.stop_safe_transitions;
        !st.closed
            && st.generation_epoch == self.epoch + stop_safe_transitions
            && (stop_safe_transitions == 0 || stops_work)
    }
}

/// Where a new task comes from, and the epoch it needs to still be current.
#[derive(Clone, Copy)]
enum StartSource {
    Initial { epoch: u64 },
    Typed,
    /// `idle_epoch` is the epoch of the decision, if the session was idle since before the
    /// instruction ended.
    Spoken { utterance: u32, epoch: u64, idle_epoch: Option<u64> },
    /// `held` is set when the queue starts from a hold instead of after a completed task.
    Queued { utterance: u32, epoch: u64, held: bool },
}

impl StartSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initial { .. } => "initial",
            Self::Typed => "typed",
            Self::Spoken { .. } => "spoken",
            Self::Queued { .. } => "queued",
        }
    }

    fn utterance(self) -> Option<u32> {
        match self {
            Self::Initial { .. } | Self::Typed => None,
            Self::Spoken { utterance, .. } | Self::Queued { utterance, .. } => Some(utterance),
        }
    }

    fn may_start(self, st: &OrchestratorState) -> bool {
        !st.closed
            && match self {
                Self::Typed => true,
                Self::Initial { epoch } | Self::Spoken { epoch, .. } => st.generation_epoch == epoch,
                Self::Queued { epoch, held, .. } => {
                    st.generation_epoch == epoch
                        && st.hold.is_some() == held
                        && !st.queue.is_empty()
                }
            }
    }
}

/// Final replies arrive serially, but a recognizer may complete them out of order.
#[derive(Default)]
struct SpeechOrder(u32);

impl SpeechOrder {
    fn accept(&mut self, id: u32, intent: SpokenIntent) -> bool {
        if id > self.0 {
            // A pending addition or an ignored correction does not replace work.
            // Commit steering and queued starts only when they actually take effect.
            if matches!(intent, SpokenIntent::Instruction | SpokenIntent::Stop
                | SpokenIntent::Pause | SpokenIntent::StopEverything) {
                self.0 = id;
            }
            return true;
        }
        matches!(intent, SpokenIntent::Stop | SpokenIntent::Pause | SpokenIntent::StopEverything)
    }
}

/// Opening the Realtime connection ahead of the first turn. Dropping it stops the attempt.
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
        remaining_turns: usize,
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
            if first_attempt && history.should_warm(remaining_turns) && self.replacement.is_none()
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
    speech_order: SpeechOrder,
    /// Cancelled and replaced whenever speech that is not an instruction yet must be dropped.
    undecided_speech: CancellationToken,
    speech_epoch_floor: u64,
    session_ready: bool,
    pending_bootstrap_prompt: Option<(String, Option<String>)>,
    generation_epoch: u64,
    /// When a run last completed or failed. Unlike other ends, that does not advance the epoch.
    run_ended: Option<tokio::time::Instant>,
    active_run: Option<ActiveCuaRun>,
    current_task: Option<TrackedTask>,
    /// Persistent conversation history shared across all tasks within the same WebRTC session so
    /// visual context is never lost.
    cua_history: Option<CuaConversationHistory>,
    /// Spoken instructions waiting for the current work, oldest first.
    queue: VecDeque<QueuedInstruction>,
    /// Set while work waits for `SpokenIntent::Continue`. Never set during an active run.
    hold: Option<WorkHold>,
    /// Epoch advances due only to queue starts or a physical interruption of live typing.
    stop_safe_transitions: u64,
    closed: bool,
    next_telemetry_frame_id: u64,
    turn_telemetries: Vec<DeepSeekTurnTelemetry>,
    turn_peer_errors: Vec<String>,
    /// Observed upper-bound clock offset `(mac_capture_ntp_ms - server_unix_ms)` derived from
    /// incoming `STIME\x03` video frames. Used to compute exact post-execution Mac NTP causal fences.
    mac_ntp_offset_ms: Option<i64>,
}

impl OrchestratorState {
    /// Call after the epoch has advanced. Repeating it keeps the original hold.
    fn hold_work(&mut self, task_id: Option<u64>, observer: Option<Frontmost>) {
        if self.hold.is_some() || (task_id.is_none() && self.queue.is_empty()) {
            return;
        }
        self.hold = Some(WorkHold {
            epoch: self.generation_epoch,
            task_id,
            frontmost: observer.and_then(|observe| observe()),
        });
    }

    fn suspended_task(&self) -> Option<&TrackedTask> {
        let task_id = self.hold.as_ref()?.task_id?;
        self.current_task
            .as_ref()
            .filter(|task| task.task_id == task_id)
    }

    fn routing_goal(&self) -> Option<String> {
        self.current_task
            .as_ref()
            .filter(|_| self.active_run.is_some())
            .or_else(|| self.suspended_task())
            .map(|task| task.goal.clone())
    }

    /// Everything a routing decision for `text` depends on.
    fn preview_key(&self, utterance: u32, epoch: u64, text: &str) -> PreviewKey {
        PreviewKey {
            utterance,
            epoch,
            generation: self.generation_epoch,
            transitions: self.stop_safe_transitions,
            text: text.to_owned(),
            goal: self.routing_goal(),
            held: self.hold.is_some(),
            queued: self.queue.len(),
        }
    }

    /// Whether held work may continue now.
    fn check_hold(&self, observer: Option<Frontmost>) -> std::result::Result<(), Refusal> {
        if !self.session_ready || self.closed {
            return Err(CONTINUE_NOT_READY);
        }
        let Some(hold) = self
            .hold
            .as_ref()
            .filter(|hold| hold.epoch == self.generation_epoch)
        else {
            return Err(CONTINUE_INTERRUPTED);
        };
        if let Some(observe) = observer {
            let now = observe();
            if now.is_none() || now != hold.frontmost {
                return Err(CONTINUE_APP_CHANGED);
            }
        }
        Ok(())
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
    /// `None` asks `cua`.
    spoken_intent: Option<Arc<dyn SpokenIntentClassifier>>,
    local_checks: Option<LocalChecks>,
    /// Set only when a verifier was explicitly attached.
    outcome_verifier: Option<Arc<dyn OutcomeVerifier>>,
    /// Set only when a source was explicitly attached.
    text_vision: Option<Arc<dyn text_vision::Source>>,
    // A replacement must not start dispatching while steering stops the prior run.
    run_start: Mutex<()>,
    state: Mutex<OrchestratorState>,
}

/// One accepted final transcript that still needs a decision.
struct HeardInstruction {
    utterance: u32,
    /// The run that was active when the speech started.
    epoch: u64,
    /// When the speech ended.
    ended: tokio::time::Instant,
    text: String,
    arrived: Instant,
    /// Cancelled once this utterance must no longer take effect.
    superseded: CancellationToken,
    /// An early routing request for this exact text. It only counts if its key still matches.
    preview: Option<PreviewJob>,
}

type SpeechDecision = (SpokenIntent, DecisionFence, PreviewKey);

/// The latest incomplete final. It does nothing unless the very next final completes it.
struct PendingSpeech {
    /// The utterance, and the state its `Wait` decision was made against.
    key: PreviewKey,
    arrived: Instant,
    superseded: CancellationToken,
}

impl PendingSpeech {
    /// Whether the given utterance may still complete this one. Check before asking for a
    /// decision, and again under the lock that accepts it.
    fn may_join(&self, st: &OrchestratorState, utterance: u32, epoch: u64) -> bool {
        !st.closed
            && !self.superseded.is_cancelled()
            && self.arrived.elapsed() <= MAX_DECISION_WAIT
            && self.key.utterance.checked_add(1) == Some(utterance)
            && self.key.epoch == epoch
            && epoch >= st.speech_epoch_floor
            && st.preview_key(self.key.utterance, epoch, &self.key.text) == self.key
    }

    /// Returns once this can no longer be completed.
    async fn expired(&self) {
        let deadline = tokio::time::Instant::from_std(self.arrived + MAX_DECISION_WAIT);
        tokio::select! {
            _ = self.superseded.cancelled() => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }
}

/// Applies finals in order except for a confirmed Stop Everything during active work. The speech
/// worker must stay free to handle a cancellation while a decision is pending.
struct WeakSpeechHandler {
    /// Audio callbacks are serial. Retain the exact prefix until its own final, never a timer.
    committed: Mutex<BTreeMap<u32, (Instant, String)>>,
    preview_input: std::sync::atomic::AtomicU64,
    routing: Arc<Mutex<bool>>,
    target: Weak<SessionOrchestrator>,
    undecided: tokio::sync::mpsc::Sender<HeardInstruction>,
    /// The routing request for the newest preview. `None` unless speculative routing is enabled.
    preview: Option<Mutex<Option<PreviewJob>>>,
}

impl WeakSpeechHandler {
    fn spawn(target: Weak<SessionOrchestrator>) -> Self {
        let (undecided, mut heard) =
            tokio::sync::mpsc::channel::<HeardInstruction>(MAX_UNDECIDED_SPEECH);
        let session = target.clone();
        let routing = Arc::new(Mutex::new(false));
        let busy = routing.clone();
        // Ends with the speech worker, which owns the only sender.
        tokio::spawn(async move {
            let mut pending: Option<PendingSpeech> = None;
            loop {
                let next = match &pending {
                    Some(incomplete) => tokio::select! {
                        biased;
                        _ = incomplete.expired() => None,
                        next = heard.recv() => Some(next),
                    },
                    None => Some(heard.recv().await),
                };
                let Some(next) = next else {
                    pending = None;
                    *busy.lock().await = false;
                    continue;
                };
                let Some(first) = next else { break };
                let Some(orch) = session.upgrade() else { break };
                let mut retained = busy.lock().await;
                orch.route_finals(first, &mut heard, &mut pending).await;
                *retained = pending.is_some();
            }
        });
        // A later playback overlap can invalidate the entire utterance. A preview
        // already sent to the provider cannot be recalled.
        let speculative = std::env::var_os("SKY_BRIDGE_SPECULATIVE_ROUTING").is_none_or(|v| v == "1")
            && std::env::var("SKY_BRIDGE_PLAYBACK_GUARD").as_deref() != Ok("1");
        Self {
            committed: Default::default(),
            preview_input: Default::default(),
            routing,
            target,
            undecided,
            preview: speculative.then(|| Mutex::new(None)),
        }
    }

    /// Take only this final’s matching request. A job for another utterance stays.
    async fn take_preview(&self, utterance: u32, text: &str) -> Option<PreviewJob> {
        let mut slot = self.preview.as_ref()?.lock().await;
        if slot.as_ref()?.utterance() != utterance {
            return None;
        }
        slot.take()?.for_final(text)
    }
}

/// Never guess where a revised prefix ends. A correction can be issued as a fresh instruction.
fn clause_remainder<'a>(prefix: &str, transcript: &'a str) -> Option<&'a str> {
    let separator = |c: char| c.is_whitespace() || ",.!?;:，。！？；：".contains(c);
    let words = prefix.trim_end_matches(separator);
    if words.is_empty() { return None; }
    let tail = transcript.strip_prefix(words)?;
    (tail.is_empty() || tail.starts_with(separator)).then(|| tail.trim_start_matches(separator))
}

#[async_trait]
impl SpokenInstructionHandler for WeakSpeechHandler {
    async fn on_partial_preview(&self, utterance: u32, epoch: u64, text: &str) {
        let target = self.target.upgrade();
        if let Some(orch) = target.as_ref().filter(|_| !text.trim().is_empty()) {
            let mut st = orch.state.lock().await;
            if epoch == st.generation_epoch {
                st.handoff.invalidate();
            }
        }
        let Some(preview) = &self.preview else {
            return;
        };
        let mut slot = preview.lock().await;
        // A previous utterance awaiting its final can still receive partials.
        // Never let one cancel speculative routing for newer speech.
        if slot.as_ref().is_some_and(|job| job.utterance() > utterance) {
            return;
        }
        // Dropping the job cancels it. The older revision is obsolete even if this one is skipped.
        *slot = None;
        // Finals arrive trimmed, and only an exact match can be reused.
        let text = text.trim();
        let Some(orch) = target else { return };
        // A custom classifier only ever sees final transcripts.
        if text.is_empty() || orch.spoken_intent.is_some() {
            return;
        }
        let (key, superseded) = {
            let st = orch.state.lock().await;
            if st.closed || !st.session_ready || epoch < st.speech_epoch_floor || epoch != st.generation_epoch {
                return;
            }
            (
                st.preview_key(utterance, epoch, text),
                st.undecided_speech.clone(),
            )
        };
        if self.committed.lock().await.contains_key(&utterance) {
            return;
        }
        self.preview_input.store(orch.handle.input_epoch(), std::sync::atomic::Ordering::Relaxed);
        *slot = Some(PreviewJob::start(key, orch.cua.clone(), superseded));
    }

    async fn on_natural_pause(&self, utterance: u32, epoch: u64) -> bool {
        let Some(preview) = &self.preview else { return true };
        let Some((key, action)) = preview.lock().await.as_ref().and_then(PreviewJob::early) else { return false };
        if key.utterance != utterance || key.epoch != epoch || key.text.len() > MAX_PENDING_SPEECH_BYTES {
            return true;
        }
        let Some(orch) = self.target.upgrade() else { return true };
        let Ok(retained) = self.routing.try_lock() else { return true };
        if *retained || self.undecided.capacity() != MAX_UNDECIDED_SPEECH { return true; }
        let Ok(start) = orch.run_start.try_lock() else { return true };
        let Ok(st) = orch.state.try_lock() else { return true };
        let input = self.preview_input.load(std::sync::atomic::Ordering::Relaxed);
        if st.closed || !st.session_ready || st.generation_epoch != epoch
            || st.speech_epoch_floor > epoch || st.speech_order.0 >= utterance
            || st.preview_key(utterance, epoch, &key.text) != key
            || text_context::live_epoch(&orch.handle) != Some(input)
        { return true; }
        let Ok(mut committed) = self.committed.try_lock() else { return true };
        committed.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(90));
        if committed.len() >= MAX_UNDECIDED_SPEECH || committed.contains_key(&utterance) { return true; }
        if action == EarlyAction::Pause {
            if st.active_run.is_none() { return true; }
            let fence = DecisionFence { epoch, stop_safe_transitions: st.stop_safe_transitions };
            drop(st);
            drop(start);
            if orch.stop_work(fence, TrackedTaskLifecycle::Suspended).await {
                committed.insert(utterance, (Instant::now(), key.text));
            }
            return true;
        }
        // No general planner or arbitrary command text here. A protected session waits for
        // ordinary final routing and review. Never scroll into a running or suspended task.
        if orch.guardian.is_some() || st.active_run.is_some() || st.hold.is_some()
            || !st.queue.is_empty() || key.goal.is_some() { return true; }
        let Some(frame) = orch.handle.latest_frame() else { return true };
        if frame.received_at.elapsed() > Duration::from_millis(500) { return true; }
        let mut turn = orch.handle.new_og_turn_streamer(frame.capture_ntp_ms);
        let attempt = turn.dispatch_attempt();
        let sent = tokio::time::timeout(Duration::from_millis(40),
            turn.speech_scroll(action == EarlyAction::ScrollDown, input)).await;
        if !attempt.started() && !matches!(sent, Ok(Ok(1))) { return true; }
        // A timed-out write can already have reached the peer. Never replay that prefix.
        committed.insert(utterance, (Instant::now(), key.text));
        drop(st);
        drop(start);
        tokio::spawn(async move {
            let receipt = turn.finish_with_timeout(Duration::from_secs(2)).await;
            if !matches!(receipt, Ok(ref r) if r.ran_action && !r.uncertain_action && !r.was_interrupted) {
                orch.report_refusal(("speech_scroll_uncertain", "Could not confirm the scroll. It will not be repeated.")).await;
            }
        });
        true
    }

    async fn on_preview_discard(&self, utterance: Option<u32>) {
        // A global preview invalidation can leave older finals waiting on the helper.
        if let Some(id) = utterance { self.committed.lock().await.remove(&id); }
        if let Some(preview) = &self.preview {
            let mut slot = preview.lock().await;
            if utterance.is_none() || slot.as_ref().map(PreviewJob::utterance) == utterance {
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
        ended: tokio::time::Instant,
        text: String,
    ) {
        let arrived = Instant::now();
        let prefix = self.committed.lock().await.remove(&utterance);
        let text = if let Some((_, prefix)) = prefix {
            self.take_preview(utterance, "").await;
            match clause_remainder(&prefix, &text) {
                Some("") => return,
                Some(rest) => rest.to_owned(),
                None => {
                    if let Some(orch) = self.target.upgrade() {
                        tokio::spawn(async move {
                            orch.report_refusal(("speech_revision", "Recognition changed after an early action. Please repeat the correction.")).await;
                        });
                    }
                    return;
                }
            }
        } else { text };
        let preview = self.take_preview(utterance, &text).await;
        let Some(orch) = self.target.upgrade() else {
            return;
        };
        let superseded = {
            let mut st = orch.state.lock().await;
            // A final can race the discard sent to the recognizer.
            if st.closed || epoch < st.speech_epoch_floor {
                return;
            }
            st.handoff.invalidate();
            st.undecided_speech.clone()
        };
        let heard = HeardInstruction {
            utterance,
            epoch,
            ended,
            text,
            arrived,
            superseded,
            preview,
        };
        if self.undecided.try_send(heard).is_err() {
            warn!(session_id = %orch.session_id, utterance, "too much undecided speech; utterance dropped");
            tokio::spawn(async move { orch.report_refusal(SPEECH_NOT_ROUTED).await });
        }
    }
}

impl SessionOrchestrator {
    pub fn new(
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
        config: Arc<AgentServerConfig>,
        cua: CuaClient,
        sampler: AdaptiveFrameSampler,
    ) -> Result<Arc<Self>> {
        Self::new_with_classifier(
            session_id,
            offer,
            handle,
            config,
            cua,
            sampler,
            None,
            None,
            None,
            None,
            None,
        )
    }

    fn new_with_classifier(
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
        config: Arc<AgentServerConfig>,
        cua: CuaClient,
        sampler: AdaptiveFrameSampler,
        spoken_intent: Option<Arc<dyn SpokenIntentClassifier>>,
        local_checks: Option<LocalChecks>,
        outcome_verifier: Option<Arc<dyn OutcomeVerifier>>,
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
            spoken_intent,
            local_checks,
            outcome_verifier,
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
                speech_order: SpeechOrder::default(),
                undecided_speech: CancellationToken::new(),
                speech_epoch_floor: 0,
                session_ready: false,
                pending_bootstrap_prompt: initial_bootstrap,
                generation_epoch: 0,
                run_ended: None,
                active_run: None,
                current_task: None,
                cua_history: None,
                queue: VecDeque::new(),
                hold: None,
                stop_safe_transitions: 0,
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
    /// 3. Drop speech that has not become an instruction yet (`undecided_speech`, `discard()`).
    /// 4. Advance post-interruption frame fence (`mark_nack_fence()` -> `+51 ms`) whenever an active
    ///    execution or physical client `nack` / `audio_clear` is preempted.
    async fn preempt_immediately(
        &self,
        reason: PreemptReason,
        force_nack_fence: bool,
        next_lifecycle: Option<TrackedTaskLifecycle>,
    ) -> Preempted {
        let started = Instant::now();
        // Real macOS `Skydive.app` emits `computer.input.nack` continuously at ~30 Hz whenever
        // the user moves their physical mouse/trackpad, so it must not drop a sentence. A spoken
        // instruction must not drop the next one either.
        let drops_speech = !matches!(
            reason,
            PreemptReason::SpokenInstruction(_) | PreemptReason::InputNack
                | PreemptReason::AwaitingInput(_)
        );
        let automatic_hold = matches!(
            reason, PreemptReason::CommandInterrupted(_) | PreemptReason::AwaitingInput(_)
        );
        let (was_running, should_fence, task_id, stopped, ended, epoch) = {
            let mut st = self.state.lock().await;
            let out_of_date = match reason {
                PreemptReason::CommandInterrupted(epoch) | PreemptReason::AwaitingInput(epoch) => {
                    epoch != st.generation_epoch
                }
                PreemptReason::SpokenInstruction(decided) => {
                    !decided.still_applies(&st, next_lifecycle.is_some())
                }
                _ => false,
            };
            // Work that is already held keeps its hold, which depends on the epoch.
            let already_held = next_lifecycle == Some(TrackedTaskLifecycle::Suspended)
                && st.active_run.is_none()
                && st.hold.is_some();
            if out_of_date || already_held {
                return Preempted {
                    was_running: false,
                    task_id: None,
                    epoch: None,
                };
            }
            st.handoff.invalidate();
            // A command interruption holds work, but is not newer user intent. Discard
            // unfinished audio as before, while letting finalized stops resolve.
            if drops_speech && !automatic_hold {
                std::mem::take(&mut st.undecided_speech).cancel();
            }
            if let Some(task) = &st.current_task {
                task.input_policy.revoke_submission();
            }
            let had_active_run = if let Some(active) = st.active_run.take() {
                active.cancel.cancel();
                true
            } else {
                false
            };
            if had_active_run || !matches!(reason, PreemptReason::InputNack) {
                st.generation_epoch += 1;
                if automatic_hold || matches!(reason, PreemptReason::InputNack) {
                    st.stop_safe_transitions += 1;
                }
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
            if st.closed || next_lifecycle == Some(TrackedTaskLifecycle::Cancelled) {
                st.queue.clear();
                st.hold = None;
            } else if next_lifecycle.is_some() {
                st.hold_work(transitioned, self.frontmost_observer());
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
        let end_reason = match reason {
            PreemptReason::SpokenInstruction(_) => "spoken_stop",
            _ => reason.as_str(),
        };
        self.log_task_end(ended, "cua_task_cancelled", end_reason);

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

    fn frontmost_observer(&self) -> Option<Frontmost> {
        self.local_checks.as_ref().map(|checks| checks.frontmost)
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

    /// Ends a task that was stopped for a new instruction that then did not start. The queue has
    /// nothing left to wait for, so it is held.
    async fn end_stopped_task(&self, stage: &'static str, reason: &'static str) {
        let ended = {
            let mut st = self.state.lock().await;
            let running = st.active_run.is_some();
            if !running {
                st.hold_work(None, self.frontmost_observer());
            }
            st.current_task
                .as_mut()
                .filter(|_| !running)
                .and_then(TrackedTask::claim_end)
        };
        self.log_task_end(ended, stage, reason);
    }

    async fn start_or_replace_cua_task(
        self: &Arc<Self>,
        goal: String,
        submission_id: Option<String>,
        origin_event_id: Option<String>,
        source: StartSource,
        arrived: Instant,
    ) -> Result<()> {
        let _start = self.run_start.lock().await;
        self.start_task(goal, submission_id, origin_event_id, source, arrived)
            .await
    }

    /// The caller must hold `run_start`.
    async fn start_task(
        self: &Arc<Self>,
        goal: String,
        submission_id: Option<String>,
        origin_event_id: Option<String>,
        source: StartSource,
        arrived: Instant,
    ) -> Result<()> {
        let trimmed_goal = goal.trim().to_owned();
        if trimmed_goal.is_empty() {
            self.end_stopped_task("cua_task_cancelled", "empty_instruction")
                .await;
            return Ok(());
        }
        // Something newer may have happened while waiting for `run_start`.
        if !source.may_start(&*self.state.lock().await) {
            return Ok(());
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
            TaskSource::Typed,
            submission_id,
        );
        if let Err(err) = self
            .handle
            .upsert_task(record.clone(), origin_event_id.clone())
            .await
        {
            self.end_stopped_task("cua_task_replaced", "new_instruction")
                .await;
            self.log_task_end(Some((task_id, None)), "cua_task_failed", "start_failed");
            return Err(err);
        }
        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&title))
            .await;

        let cancel = CancellationToken::new();
        let mut refusal = None;
        let started = 'commit: {
            let mut st = self.state.lock().await;
            if !source.may_start(&st) {
                break 'commit None;
            }
            // Publishing the task can yield long enough for focus to change.
            if matches!(source, StartSource::Queued { held: true, .. }) {
                if let Err(reason) = st.check_hold(self.frontmost_observer()) {
                    refusal = Some(reason);
                    break 'commit None;
                }
            }
            if let Some(id) = source.utterance() {
                st.speech_order.0 = st.speech_order.0.max(id);
            }
            // A new objective always ends a hold. Other queued items stay.
            st.hold = None;
            if matches!(source, StartSource::Queued { .. }) {
                st.queue.pop_front();
                st.stop_safe_transitions += 1;
            }
            if let Some(prev) = st.active_run.take() {
                prev.cancel.cancel();
            }
            let prev_outcome = match st.current_task.as_ref().map(|t| t.lifecycle) {
                Some(TrackedTaskLifecycle::Completed) => "completed",
                // The user dropped a suspended goal by starting another one.
                Some(TrackedTaskLifecycle::Cancelled | TrackedTaskLifecycle::Suspended) => {
                    "cancelled"
                }
                Some(TrackedTaskLifecycle::Failed) => "stopped with error",
                Some(TrackedTaskLifecycle::Paused) => "paused",
                Some(TrackedTaskLifecycle::Executing) => "replaced by new instruction",
                None => "none",
            };
            st.handoff.invalidate();
            if let Some(existing_history) = st.cua_history.as_mut() {
                existing_history
                    .start_next_task_preserving_context(trimmed_goal.clone(), prev_outcome);
            } else {
                let mut history = CuaConversationHistory::new(
                    trimmed_goal.clone(),
                    self.config.sliding_window_images,
                );
                history.set_session_context(self.session_context.clone());
                history.set_enabled_symbolic_hotkeys(self.enabled_symbolic_hotkeys.clone());
                history.set_coord_space(self.config.resolved_coord_space());
                st.cua_history = Some(history);
            }
            st.turn_peer_errors.clear();
            st.generation_epoch += 1;
            let epoch = st.generation_epoch;
            let replaced = st.current_task.as_mut().and_then(TrackedTask::claim_end);
            st.current_task = Some(TrackedTask {
                task_id,
                title,
                input_policy: sky_bridge_protocol::guardian::TaskInputPolicy::for_goal(
                    &trimmed_goal,
                ),
                focus: self.local_checks.as_ref().and_then(|_| AppTarget::parse(&trimmed_goal)),
                local_task: self.local_checks.as_ref().map(|checks| {
                    classify_task(
                        trimmed_goal.clone(),
                        checks.frontmost,
                        checks.classifier.clone(),
                    )
                }),
                goal: trimmed_goal,
                record,
                resumed: false,
                method: None,
                turns_started: 0,
                origin_event_id,
                last_turn_ntp_ms: None,
                action_fence_ntp_ms: None,
                commands_ran: false,
                commands_not_run: false,
                lifecycle: TrackedTaskLifecycle::Executing,
                extracted_note_lines: Vec::new(),
                last_turn: None,
                end_claimed: false,
                idle_start: match source {
                    StartSource::Spoken { utterance, idle_epoch: Some(idle), .. } => {
                        Some(IdleStart { utterance, before_run: idle..epoch })
                    }
                    _ => None,
                },
            });
            st.active_run = Some(ActiveCuaRun {
                cancel: cancel.clone(),
            });
            Some((epoch, replaced))
        };
        let Some((epoch, replaced)) = started else {
            let _ = self
                .handle
                .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                .await;
            let _ = self.handle.finish_task(task_id, None).await;
            self.log_task_end(Some((task_id, None)), "cua_task_cancelled", "superseded");
            if let Some(reason) = refusal {
                self.report_refusal(reason).await;
            }
            return Ok(());
        };
        self.log_task_end(replaced, "cua_task_replaced", "new_instruction");
        info!(
            stage = "cua_task_started",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id,
            start_ms = round2(ms(arrived.elapsed())),
            "instruction handed to the task runner"
        );

        self.spawn_run(epoch, cancel);
        Ok(())
    }

    fn spawn_run(self: &Arc<Self>, epoch: u64, cancel: CancellationToken) {
        let orch = Arc::clone(self);
        tokio::spawn(async move {
            let result = orch.run_cua_loop(epoch, cancel).await;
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
                // A blocked trailing key can surface during streaming, flush or finish.
                if err.is::<sky_bridge_protocol::named_app::ManualReturn>() && code != "model_turn_uncertain" {
                    // Recheck the epoch and publish under the same lock as Stop and replacement.
                    let _start = orch.run_start.lock().await;
                    orch.fail_task_if_current(epoch, "manual_return",
                        "Check the address and focus. Press Return yourself only if correct.").await;
                    return;
                }
                // Provider and parser errors may include private content. Only send fixed text.
                let message = match code {
                    "no_screen_frame" if err.to_string().contains("timed out") => "Screen frame timed out.",
                    "no_screen_frame" => "Screen frame unavailable.",
                    "focus_guardian" => "Guardian cannot authorize app activation.",
                    "focus_failed" => "Could not verify app focus.",
                    "draft_intent_failed" => "Could not verify draft intent.",
                    "draft_incomplete" => "Could not verify the unsent draft.",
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
                orch.fail_task_if_current(epoch, wire_code, message).await;
            } else if orch.start_next_queued(epoch).await.is_err() {
                warn!(session_id = %orch.session_id, "could not start the next queued item");
            }
        });
    }

    /// Starts the oldest queued item, but only right after the task of `epoch` completed.
    async fn start_next_queued(self: &Arc<Self>, epoch: u64) -> Result<()> {
        let _start = self.run_start.lock().await;
        let next = {
            let st = self.state.lock().await;
            let completed = st
                .current_task
                .as_ref()
                .is_some_and(|task| task.lifecycle == TrackedTaskLifecycle::Completed);
            st.queue.front().filter(|_| completed).cloned()
        };
        let Some(QueuedInstruction { text, utterance }) = next else {
            return Ok(());
        };
        let source = StartSource::Queued {
            utterance,
            epoch,
            held: false,
        };
        self.start_task(text, None, None, source, Instant::now())
            .await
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
    ) -> std::result::Result<(), RunFailure> {
        // Resolve before sampling, outside both the state lock and the retry loop.
        // A replacement run has its own epoch; steering shares the original future.
        let (local_task, focus, steered, goal) = {
            let st = self.state.lock().await;
            if st.generation_epoch != epoch {
                return Ok(());
            }
            let Some(task) = st.current_task.as_ref() else {
                return Ok(());
            };
            (
                task.local_task.clone(),
                task.focus,
                task.method.is_some() || task.resumed,
                task.goal.clone(),
            )
        };
        if let Some(target) = focus {
            if self.config.guardian.is_some() {
                return Err(("focus_guardian", anyhow::anyhow!("unsupported local review")));
            }
            // A method correction or a resume starts a new run, not a new authorization.
            let desktop = self.local_checks.as_ref()
                .and_then(|checks| checks.activation.as_deref())
                .filter(|_| !steered)
                .ok_or_else(|| ("focus_failed", anyhow::anyhow!("activation unavailable")))?;
            let verified = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                verified = activation::verify(desktop, target, &self.handle, &cancel) => verified,
            };
            if !verified {
                return Err(("focus_failed", anyhow::anyhow!("unverified application")));
            }
            return self.complete_task_if_current(epoch, "app_frontmost").await;
        }
        let local = match local_task {
            Some(task) => tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                result = task => {
                    Some(result.map_err(|err| ("draft_intent_failed", anyhow::Error::new(err)))?)
                }
            },
            None => None,
        };
        let max_turns = self.config.max_cua_turns.max(8);
        let mut consecutive_empty_turns = 0usize;
        let mut consecutive_parse_error_turns = 0usize;
        let mut consecutive_interrupted_turns = 0usize;
        let mut is_verification = false;
        let mut asked_to_confirm_finish = false;

        // A refused frame and a transient provider failure have separate budgets.
        let mut retry = TurnRetries::default();
        // A retry needs a frame newer than this one.
        let mut retry_after_ntp_ms: Option<i64> = None;
        // A paused client may need to restart capture. Give only the first observation
        // after resume or steering the startup window, not every subsequent turn.
        let mut restarting = steered;
        let mut previous_cleanup = None;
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
                    .expect("cua_history initialized in start_or_replace_cua_task")
                    .next_turn_index();
                let Some(task) = st.current_task.as_mut() else {
                    return Ok(());
                };
                if task.lifecycle != TrackedTaskLifecycle::Executing {
                    return Ok(());
                }
                if retry.first_attempt() {
                    if task.turns_started >= max_turns {
                        break;
                    }
                    task.turns_started += 1;
                }
                task.last_turn = Some(turn_index);
                let remaining_turns = max_turns.saturating_sub(task.turns_started);
                (
                    task.task_id,
                    task.last_turn_ntp_ms,
                    // A finish needs a post-action frame even without an attached verifier.
                    task.action_fence_ntp_ms,
                    turn_index,
                    task.input_policy.clone(),
                    // Build the message prefix while the sampler waits for a frame.
                    {
                        let OrchestratorState { cua_history, handoff, .. } = &mut *st;
                        cua_history.as_ref().and_then(|history| {
                            handoff.prepare(
                                &self.cua, history, &cancel, retry.first_attempt(), remaining_turns,
                            )
                        })
                    },
                )
            };
            // Cold startup can outlast both frame admissions. Prepare before
            // the first capture, without relaxing the cutoff or retry budget.
            if turn_index == 1 && text_turns.is_none() {
                if let CuaClient::Codex(native, _) = &self.cua {
                    let ready = native.prepare_action(&cancel).await;
                    if cancel.is_cancelled() {
                        return Ok(());
                    }
                    ready.map_err(|err| ("model_turn_failed", err))?;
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
                        || (local.is_some() && !policy.accept_observation(&self.handle, capture))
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
            let text_only = retry.first_attempt()
                && policy.dictation_hint().is_none()
                && matches!((&text_turns, &text_context), (Some(turns), Some(context))
                    if turns.may_skip_screenshot(context));
            let capture = sampled.frame.capture_ntp_ms;
            let (current_subgoal, turn_enable_thinking, user_prompt, data_url, mut messages, request_build_elapsed, mut streamer) = {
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
                let task = st.current_task.as_ref().expect("checked executing task");
                // Method corrections inform planning, never expand dispatch permission.
                let subgoal = match &task.method {
                    Some(method) => format!(
                        "{}\nMethod only (keep all constraints): {method}",
                        task.goal
                    ),
                    None => task.goal.clone(),
                };

                let enable_thinking = DeepSeekCuaClient::select_adaptive_thinking(
                    &self.reasoning_effort,
                    &subgoal,
                    is_verification,
                );
                let history = st
                    .cua_history
                    .as_ref()
                    .expect("cua_history initialized in start_or_replace_cua_task");
                // Any method hint also warns that interrupted actions may have taken effect.
                let method = policy
                    .dictation_hint()
                    .or(task.method.as_deref())
                    .or(task.resumed.then_some(RESUMED_METHOD));
                // Measured narrowly around just assembling this turn's messages, not
                // the state-lock wait: the "request build" telemetry stage.
                let build_started = Instant::now();
                let (p, u, m) = if text_only {
                    history.build_text_only(&cua_frame, method)
                } else if matches!(self.cua, CuaClient::Realtime(_)) {
                    history.build_once(&cua_frame, method, self.tracer.is_some())
                } else {
                    history.build_http_messages(&cua_frame, method, retry.failed_requests, self.tracer.is_some())
                };
                let request_build_elapsed = build_started.elapsed();
                if retry.first_attempt() {
                    st.turn_peer_errors.clear();
                }

                // Only the original user goal and accepted method carry authorization.
                // Never bind history, planner guidance or retry feedback.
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
                st.cua_history.as_mut().unwrap().track_dispatch(streamer.dispatch_attempt());
                (subgoal, enable_thinking, p, u, m, request_build_elapsed, streamer)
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
            if let Some(context) = &text_context {
                text_context::attach(&mut messages, &text_context::live_text(context, text_only));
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

            if let Some(request) = &local {
                streamer = streamer.with_local_request(request, prev_turn_ntp_ms);
            }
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
                    *native = native.unpooled();
                }
            }
            // Text-only turns never gain a picture. Guarded drafts and ordered dictation accept
            // each picture as evidence for one step, so theirs stays fixed for the whole reply.
            if !text_only && local.is_none() && policy.dictation_hint().is_none() {
                client = client.with_observations(self.observations(
                    sampled.frame.clone(),
                    observation_epoch,
                    cancel.clone(),
                ));
            }
            let stream_outcome = fire_concurrently(
                self.handle.send_inspect_started(capture),
                client.stream_turn_with_thinking(
                    turn_index,
                    &cua_frame,
                    messages,
                    turn_enable_thinking,
                    cancel.clone(),
                    &mut delta_sink,
                ),
            )
            .await;
            let stream_outcome = match stream_outcome {
                Ok(ok) => ok,
                Err(err) => {
                    // A failed write can still reach the peer. Do not retry it.
                    let dispatched = streamer.dispatch_attempt().started();
                    // Only a definite pre-admission refusal may resample provider input.
                    // Allow one replacement per turn, never retry an ambiguous send.
                    if retry.resample(dispatched, &err) {
                        retry_after_ntp_ms = Some(capture);
                        // Input retired the screen during preparation or connection setup.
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
                    let code = if dispatched {
                        "model_turn_uncertain"
                    } else {
                        "model_turn_failed"
                    };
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
            let (standalone_note, answer) = {
                let mut ops = delta_sink.filter.model_prefix.lines()
                    .filter_map(|line| line.split_whitespace().next())
                    .filter(|op| !op.starts_with(['#', '`']) && !op.starts_with("//"));
                let first = ops.next();
                let alone = ops.next().is_none();
                let answer = alone && first == Some("answer");
                (answer || (alone && matches!(first.map(str::to_ascii_lowercase).as_deref(),
                    Some("note" | "computer.note"))), answer)
            };
            // Do not record skipped actions or extract notes from the rejected suffix.
            if delta_sink.filter.rejected {
                raw_content = std::mem::take(&mut delta_sink.filter.model_prefix);
            }
            let delivery = delta_sink.delivery.take();
            let mut og_parse_errors = delta_sink.take_parse_errors();
            if delta_sink.filter.rejected || !og_parse_errors.is_empty() {
                policy.revoke_submission();
            }
            let feedback = streamer.dispatch_attempt();
            let summary = match streamer.finish().await {
                Ok(summary) => summary,
                Err(err) => {
                    turn_log.outcome = "failed";
                    self.clean_up_failed_turn(cleanup).await;
                    return Err(("command_send_failed", err));
                }
            };
            let needs_picture = text_turns.is_some() && feedback.needs_visual_feedback();
            let render_margin_ms = if needs_picture {
                MAX_RENDER_MARGIN_MS
            } else {
                post_action_render_margin_ms(&raw_content)
            };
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
            if policy.dictation_pending() && summary.emitted_commands != 0 && !summary.ran_action {
                self.clean_up_failed_turn(cleanup).await;
                return Err(("draft_incomplete", anyhow::anyhow!("unconfirmed dictation step")));
            }
            if telemetry.reply_cut_off
                && !summary.model_signaled_finish
                && og_parse_errors.is_empty()
            {
                // Nothing was discarded, but the reply is still incomplete. Without this, an empty
                // turn would also count toward completion.
                og_parse_errors.push(REPLY_CUT_OFF_NOTICE.to_owned());
            }
            let (mut turn_peer_errors, commands_ran, only_unrun_commands, resumed) = {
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
                task.commands_ran |= summary.ran_action && !standalone_note;
                task.commands_not_run |= summary.skipped_or_failed_action;
                let commands_ran = task.commands_ran;
                let only_unrun_commands = !commands_ran && task.commands_not_run;
                let resumed = task.resumed;
                (
                    std::mem::take(&mut st.turn_peer_errors),
                    commands_ran,
                    only_unrun_commands,
                    resumed,
                )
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
                consecutive_interrupted_turns += 1;
                let _ = self.handle.mark_nack_fence();
                // Keep the receipt even when this interruption triggers a hold. Cleanup
                // may await the peer; never hold the state lock across that wait.
                {
                    let mut st = self.state.lock().await;
                    if st.generation_epoch == epoch {
                        if let Some(history) = st.cua_history.as_mut() {
                            history.record_completed_turn(
                                &cua_frame,
                                user_prompt,
                                data_url,
                                raw_content,
                                crate::cua_client::INTERRUPTED_OUTCOME,
                            );
                        }
                    }
                }
                let _ = cleanup.await;
                if consecutive_interrupted_turns >= 2 {
                    let stopped = self
                        .preempt_immediately(
                            PreemptReason::CommandInterrupted(epoch),
                            true,
                            Some(TrackedTaskLifecycle::Paused),
                        )
                        .await;
                    if !stopped.was_running {
                        return Ok(());
                    }
                    self.show_task_stopped(task_id).await;
                    return Ok(());
                }
                warn!(
                    session_id = %self.session_id,
                    task_id,
                    turn = turn_index,
                    "command batch interrupted by transient physical input; settling 120 ms and retrying on fresh frame"
                );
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
            consecutive_interrupted_turns = 0;

            // Give the planner one opportunity to recover from a premature finish.
            // Repeating the claim does not establish that the goal was already satisfied.
            if summary.model_signaled_finish
                && summary.emitted_commands == 0
                && og_parse_errors.is_empty()
                && !commands_ran
                && !asked_to_confirm_finish
            {
                asked_to_confirm_finish = true;
                consecutive_empty_turns = 0;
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
                        client_execution_outcome: UNACTED_FINISH_NOTICE.to_owned(),
                        peer_errors: turn_peer_errors,
                    });
                }
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                if let Some(task) = st.current_task.as_mut() {
                    // The screen may not change, so do not wait for a newer frame.
                    task.last_turn_ntp_ms = None;
                }
                if let Some(history) = st.cua_history.as_mut() {
                    history.record_completed_turn(
                        &cua_frame,
                        user_prompt,
                        data_url,
                        raw_content,
                        UNACTED_FINISH_NOTICE.to_owned(),
                    );
                }
                continue;
            }

            // The model reports the goal done. That is its own claim, not independent verification,
            // so it cannot stand in for actions the client explicitly did not run.
            if summary.model_signaled_finish
                && summary.emitted_commands == 0
                && og_parse_errors.is_empty()
            {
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
                        client_execution_outcome: if only_unrun_commands {
                            "finish rejected: an action was skipped or failed and no successful action was confirmed"
                        } else if !commands_ran && self.outcome_verifier.is_none() {
                            NOT_VERIFIED_REASON
                        } else {
                            "model reported finish (before any independent check)"
                        }
                        .to_owned(),
                        peer_errors: turn_peer_errors,
                    });
                }
                if only_unrun_commands || (!commands_ran && self.outcome_verifier.is_none()) {
                    // A command without a result may still hold a key or button.
                    self.clean_up_failed_turn(cleanup).await;
                    // A replacement must not start midway and have its status label cleared.
                    let _start = self.run_start.lock().await;
                    let (code, reason) = if only_unrun_commands {
                        ("actions_not_run", ACTIONS_NOT_RUN_REASON)
                    } else {
                        ("outcome_not_verified", NOT_VERIFIED_REASON)
                    };
                    self.fail_task_if_current(epoch, code, reason).await;
                    return Ok(());
                }
                return self
                    .complete_verified_task(
                        epoch,
                        &cancel,
                        &cua_frame,
                        true,
                        "model_finished",
                        cleanup,
                    )
                    .await;
            }

            if summary.emitted_commands == 0 {
                if !og_parse_errors.is_empty() {
                    let outcome_desc = format!(
                        "0 commands executed [OgParseError: {}{PARSE_GUIDANCE}]",
                        og_parse_errors.join(" | ")
                    );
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
                            client_execution_outcome: outcome_desc.clone(),
                            peer_errors: turn_peer_errors,
                        });
                    }
                    {
                        let mut st = self.state.lock().await;
                        if st.generation_epoch != epoch {
                            return Ok(());
                        }
                        if let Some(task) = st.current_task.as_mut() {
                            task.last_turn_ntp_ms = None;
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
                    consecutive_empty_turns = 0;
                    consecutive_parse_error_turns += 1;
                    if consecutive_parse_error_turns >= 3 {
                        let reason = if telemetry.reply_cut_off {
                            "Model reply cut off."
                        } else {
                            "Invalid model command."
                        };
                        self.fail_task_if_current(epoch, "invalid_replies", reason)
                            .await;
                        return Ok(());
                    }
                    continue;
                }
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
                        client_execution_outcome: "empty_commands".to_owned(),
                        peer_errors: turn_peer_errors,
                    });
                }
                consecutive_empty_turns += 1;
                // Silence after navigation is not evidence of an edit.
                if policy.dictation_pending() {
                    // Keep the post-action frame fence on a premature finish.
                    if consecutive_empty_turns >= 2 {
                        return Err(("draft_incomplete", anyhow::anyhow!("missing dictation step")));
                    }
                    continue;
                }
                if !commands_ran {
                    if consecutive_empty_turns >= 3 {
                        // A command without a result may still hold a key or button.
                        self.clean_up_failed_turn(cleanup).await;
                        self.fail_task_if_current(epoch, "no_command_ran", NOTHING_RAN_REASON)
                            .await;
                        return Ok(());
                    }
                    let mut st = self.state.lock().await;
                    if st.generation_epoch != epoch {
                        return Ok(());
                    }
                    if let Some(history) = st.cua_history.as_mut() {
                        history.record_completed_turn(
                            &cua_frame,
                            user_prompt,
                            data_url,
                            raw_content,
                            EMPTY_REPLY_NOTICE.to_owned(),
                        );
                    }
                    continue;
                }
                if consecutive_empty_turns >= 2 {
                    // Silence is not a claim of success, but it must not bypass the verifier.
                    return self
                        .complete_verified_task(
                            epoch,
                            &cancel,
                            &cua_frame,
                            false,
                            "no_more_commands",
                            cleanup,
                        )
                        .await;
                }
                continue;
            }
            consecutive_empty_turns = 0;
            consecutive_parse_error_turns = 0;

            // A delivered standalone reply yields the floor. It is not evidence of
            // desktop success. Mixed action turns still require normal verification.
            let await_input = summary.ran_action
                && !summary.had_stale_context
                && !telemetry.reply_cut_off
                && !summary.skipped_or_failed_action
                && turn_peer_errors.is_empty()
                && standalone_note;
            let mut outcome_desc = format_turn_outcome(&summary);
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
                        if !task.extracted_note_lines.contains(&nl) {
                            task.extracted_note_lines.push(nl);
                        }
                    }
                    task.last_turn_ntp_ms = Some(post_exec_ntp_ms);
                    if summary.emitted_commands != 0 || self.outcome_verifier.is_some() {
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
            if await_input {
                let _ = cleanup.await;
                let _start = self.run_start.lock().await;
                // An answer can close a conversation, never certify prior desktop work.
                if answer && !resumed && turn_index == 1 && !commands_ran && !only_unrun_commands
                    && !policy.dictation_pending() && !summary.model_signaled_finish
                    && summary.results.len() == summary.emitted_commands
                {
                    return self.complete_task_if_current(epoch, "answered").await;
                }
                let stopped = self.preempt_immediately(
                    PreemptReason::AwaitingInput(epoch), true, Some(TrackedTaskLifecycle::Suspended),
                ).await;
                if let Some(id) = stopped.task_id {
                    // Close the active client record before showing the wait status. The
                    // original record stays resumable; do not save a success note.
                    self.handle.wait_for_input(id).await.map_err(|e| ("task_update_failed", e))?;
                    let current = {
                        let st = self.state.lock().await;
                        !st.closed && stopped.epoch == Some(st.generation_epoch)
                            && st.suspended_task().is_some_and(|t| t.task_id == id)
                    };
                    if current {
                        let _ = self.handle.update_cursor_label(
                            HUD_STATUS_LABEL_ID, Some("Waiting for your reply"),
                        ).await;
                    }
                }
                return Ok(());
            }
            is_verification = true;
        }

        self.fail_task_if_current(
            epoch,
            "turn_limit",
            "Turn limit reached.",
        )
        .await;
        Ok(())
    }

    /// Completes the task, but only after an attached verifier confirms the result. Without one,
    /// require a reported success on a fresh frame. No command is ever resent from here.
    async fn complete_verified_task(
        &self,
        epoch: u64,
        cancel: &CancellationToken,
        frame: &CuaFrameInput,
        reported_success: bool,
        reason: &'static str,
        cleanup: impl std::future::Future<Output = Result<()>> + Send + 'static,
    ) -> std::result::Result<(), RunFailure> {
        if !reported_success && self.outcome_verifier.is_none() {
            if cancel.is_cancelled() {
                return Ok(());
            }
            // A command without a result may still hold a key or button.
            self.clean_up_failed_turn(cleanup).await;
            // A replacement must not start midway and have its status label cleared.
            let _start = self.run_start.lock().await;
            self.fail_task_if_current(epoch, "incomplete_response", INCOMPLETE_RESPONSE_REASON)
                .await;
            return Ok(());
        };
        let (goal, fence_ntp_ms, ran_action, skipped_or_failed_action) = {
            let st = self.state.lock().await;
            if st.generation_epoch != epoch {
                return Ok(());
            }
            let Some(task) = st.current_task.as_ref() else {
                return Ok(());
            };
            (
                task.goal.clone(),
                task.action_fence_ntp_ms,
                task.commands_ran,
                task.commands_not_run,
            )
        };
        // The sampler can fall back to an older frame, and physical input can retire this one at
        // any time, including while the verifier runs.
        let is_fresh = || {
            // Without a fence, no command was sent and any frame passes.
            !frame.jpeg_bytes.is_empty()
                && Some(frame.capture_ntp_ms) > fence_ntp_ms
                && frame.capture_ntp_ms >= self.handle.min_fresh_ntp_ms()
        };
        let outcome = if !is_fresh() {
            "stale_frame"
        } else if let Some(verifier) = self.outcome_verifier.as_deref() {
            let check = verifier.verify_with_evidence(
                VerificationInput {
                    request: &goal,
                    reported_success,
                },
                VerificationEvidence {
                    jpeg_bytes: &frame.jpeg_bytes,
                    capture_ntp_ms: frame.capture_ntp_ms,
                    ran_action,
                    skipped_or_failed_action,
                },
            );
            use futures_util::FutureExt;
            let check = std::panic::AssertUnwindSafe(check).catch_unwind();
            let checked = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                checked = tokio::time::timeout(VERIFICATION_TIMEOUT, check) => checked,
            };
            match checked {
                Ok(Ok(VerificationOutcome::Verified)) if is_fresh() => "verified",
                Ok(Ok(VerificationOutcome::Verified)) => "stale_frame",
                Ok(Ok(VerificationOutcome::Unverified)) => "unverified",
                Ok(Ok(VerificationOutcome::Skipped)) => "skipped",
                Ok(Err(_)) => "verifier_failed",
                Err(_) => "timed_out",
            }
        } else {
            // Freshness is necessary, not independent proof that the goal was met.
            "reported"
        };
        if cancel.is_cancelled() {
            return Ok(());
        }
        if matches!(outcome, "verified" | "reported") {
            // Checks the epoch again in the same step that marks the task completed.
            return self.complete_task_if_current(epoch, reason).await;
        }
        warn!(session_id = %self.session_id, epoch, outcome, "task result was not verified");
        // A command without a result may still hold a key or button.
        self.clean_up_failed_turn(cleanup).await;
        // A replacement must not start midway and have its status label cleared.
        let _start = self.run_start.lock().await;
        self.fail_task_if_current(epoch, "outcome_not_verified", NOT_VERIFIED_REASON)
            .await;
        Ok(())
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
            st.run_ended = Some(tokio::time::Instant::now());
            let Some(task) = st.current_task.as_mut() else {
                return Ok(());
            };
            if task.input_policy.dictation_pending() {
                return Err(("draft_incomplete", anyhow::anyhow!("missing dictation receipt")));
            }
            task.lifecycle = TrackedTaskLifecycle::Completed;
            Some((
                task.claim_end(),
                task.task_id,
                task.title.clone(),
                task.goal.clone(),
                task.origin_event_id.clone(),
                task.extracted_note_lines.clone(),
                task.focus.is_none(),
            ))
        };

        if let Some((ended, task_id, task_title, goal, origin_event_id, extracted_notes, save_note)) =
            completed_info
        {
            // Local navigation grants no authority to write a note to an offer-supplied path.
            if save_note && reason != "answered" {
                // Saved before the app hears the task is done, so the note is complete by then.
                let note_body = if !extracted_notes.is_empty() {
                    format!(
                        "- **Task**: {goal}\n- **Status**: Completed\n\n## On-Screen Notes\n{}",
                        extracted_notes
                            .iter()
                            .map(|l| format!("- {l}"))
                            .collect::<Vec<_>>()
                            .join("\n")
                    )
                } else {
                    format!("- **Task**: {goal}\n- **Status**: Completed")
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
            st.run_ended = Some(tokio::time::Instant::now());
            let Some(task) = st.current_task.as_mut() else {
                return;
            };
            task.lifecycle = TrackedTaskLifecycle::Failed;
            let failed = (task.task_id, task.origin_event_id.clone(), task.claim_end());
            // The next item may depend on this one, so the user decides what happens to it.
            st.hold_work(None, self.frontmost_observer());
            failed
        };
        self.log_task_end(ended, "cua_task_failed", code);

        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID,
                match code {
                    "manual_return" => Some("Check address & focus · Return if correct"),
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

    // Look ahead by one final during active work. Only a clear-all decision supersedes
    // every older intent: a pause must not discard a pending Stop Everything.
    async fn route_finals(
        self: &Arc<Self>,
        first: HeardInstruction,
        inbox: &mut tokio::sync::mpsc::Receiver<HeardInstruction>,
        pending: &mut Option<PendingSpeech>,
    ) {
        let route = |heard: HeardInstruction, prior: Option<PendingSpeech>| async move {
            let decision = self.decide(&heard, prior.as_ref()).await;
            (heard, prior, decision)
        };
        let mut head_id = first.utterance;
        let mut head = Box::pin(route(first, pending.take().filter(|_| self.spoken_intent.is_none())));
        let mut speculative = false;
        loop {
            let active = self.state.lock().await.active_run.is_some();
            let next = tokio::select! {
                biased;
                result = &mut head => return self.apply_routed(result, speculative, pending).await,
                next = inbox.recv(), if active => next,
            };
            let Some(next) = next else {
                return self.apply_routed(head.await, speculative, pending).await;
            };
            // A late recognition must see the result of the newer instruction first.
            if next.utterance <= head_id {
                self.apply_routed(head.await, speculative, pending).await;
                let prior = pending.take().filter(|_| self.spoken_intent.is_none());
                return self.apply_final(route(next, prior).await, pending).await;
            }
            let next_id = next.utterance;
            let mut lookahead = Box::pin(route(next, None));
            tokio::select! {
                biased;
                result = &mut lookahead => {
                    if let Some((SpokenIntent::StopEverything, fence, _)) = &result.2 {
                        // The stop may expire waiting for the state lock. Only an accepted
                        // clear supersedes the head and any words it could still join.
                        if self.accept_clear(&result.0, *fence).await {
                            pending.take();
                            return;
                        }
                        continue;
                    }
                    self.apply_routed(head.await, speculative, pending).await;
                    return self.apply_routed(result, true, pending).await;
                }
                result = &mut head => {
                    self.apply_routed(result, speculative, pending).await;
                    // Move the in-flight decision, preserving its request and timeout.
                    head = lookahead;
                    head_id = next_id;
                    speculative = true;
                }
            }
        }
    }

    async fn apply_routed(
        self: &Arc<Self>,
        result: (HeardInstruction, Option<PendingSpeech>, Option<SpeechDecision>),
        speculative: bool,
        pending: &mut Option<PendingSpeech>,
    ) {
        if !speculative {
            return self.apply_final(result, pending).await;
        }
        let (heard, _, decision) = result;
        // An intervening Wait requires the actual pending words. Other changes to the
        // routing context invalidate speculation too. Never retry a failed classification.
        let previous = pending.take().filter(|_| self.spoken_intent.is_none());
        let Some((intent, fence, key)) = decision else { return };
        if heard.arrived.elapsed() > MAX_DECISION_WAIT {
            if !heard.superseded.is_cancelled() {
                self.report_refusal(SPEECH_NOT_ROUTED).await;
            }
            return;
        }
        let valid = {
            let st = self.state.lock().await;
            if st.closed || heard.superseded.is_cancelled() { return; }
            let stops = matches!(intent, SpokenIntent::Stop | SpokenIntent::Pause | SpokenIntent::StopEverything);
            (stops && fence.still_applies(&st, true)) || (previous.is_none()
                && st.preview_key(heard.utterance, heard.epoch, &heard.text) == key)
        };
        let decision = if valid {
            Some((intent, fence, key))
        } else {
            self.decide(&heard, previous.as_ref()).await
        };
        self.apply_final((heard, previous, decision), pending).await;
    }

    async fn apply_final(
        self: &Arc<Self>,
        (heard, previous, decision): (HeardInstruction, Option<PendingSpeech>, Option<SpeechDecision>),
        pending: &mut Option<PendingSpeech>,
    ) {
        let Some(decision) = decision else { return };
        let utterance = heard.utterance;
        if self.handle_spoken_instruction(heard, previous, decision, pending).await.is_err() {
            warn!(session_id = %self.session_id, utterance, "error processing spoken instruction");
        }
    }

    async fn accept_clear(&self, heard: &HeardInstruction, decided: DecisionFence) -> bool {
        let accepted = {
            let mut st = self.state.lock().await;
            !heard.superseded.is_cancelled()
                && decided.still_applies(&st, true)
                && heard.arrived.elapsed() < MAX_DECISION_WAIT
                && st.speech_order.accept(heard.utterance, SpokenIntent::StopEverything)
        };
        if accepted && self.stop_work(decided, TrackedTaskLifecycle::Cancelled).await {
            return true;
        }
        if !heard.superseded.is_cancelled() {
            self.report_refusal(SPEECH_NOT_ROUTED).await;
        }
        false
    }

    async fn handle_spoken_instruction(
        self: &Arc<Self>,
        heard: HeardInstruction,
        previous: Option<PendingSpeech>,
        (mut intent, decided, key): SpeechDecision,
        pending: &mut Option<PendingSpeech>,
    ) -> Result<()> {
        if intent == SpokenIntent::StopEverything {
            self.accept_clear(&heard, decided).await;
            return Ok(());
        }
        let HeardInstruction {
            utterance,
            epoch,
            ended,
            mut text,
            arrived,
            superseded,
            ..
        } = heard;
        let (accepted, idle) = {
            let mut st = self.state.lock().await;
            // Later speech began after this ended, so it cannot have been about an older run.
            // Only an advancing epoch can end this, and that also voids the decision.
            let idle = st.active_run.is_none()
                && st.hold.is_none()
                && st.queue.is_empty()
                && !st.run_ended.is_some_and(|at| at > ended);
            if intent == SpokenIntent::Join {
                // The decision took time, so the pending words may be out of date by now.
                let first = previous.filter(|first| {
                    !superseded.is_cancelled()
                        && decided.still_applies(&st, false)
                        && first.may_join(&st, utterance, epoch)
                });
                if let Some(first) = first {
                    text = format!("{} {text}", first.key.text);
                    intent = SpokenIntent::Instruction;
                }
            }
            // A queued final can begin classification after the interruption and get a
            // new decision fence. Its original audio epoch still cannot resume work.
            let stops = matches!(intent, SpokenIntent::Stop | SpokenIntent::Pause | SpokenIntent::StopEverything);
            let fresh_wait = intent != SpokenIntent::Wait
                || (!superseded.is_cancelled()
                    && arrived.elapsed() <= MAX_DECISION_WAIT
                    && decided.still_applies(&st, false)
                    && st.preview_key(utterance, epoch, &text) == key);
            // A decision can wait for the state lock after the classifier returns.
            let accepted = arrived.elapsed() < MAX_DECISION_WAIT && fresh_wait
                && intent != SpokenIntent::Join
                && (epoch >= st.speech_epoch_floor || stops)
                && st.speech_order.accept(utterance, intent);
            (accepted, idle)
        };
        if !accepted {
            if intent != SpokenIntent::Ignore {
                self.report_refusal(SPEECH_NOT_ROUTED).await;
            }
            warn!(utterance, "ignored overtaken speech instruction");
            return Ok(());
        }
        match intent {
            SpokenIntent::Stop | SpokenIntent::Pause => {
                self.stop_work(decided, TrackedTaskLifecycle::Suspended)
                    .await;
                return Ok(());
            }
            SpokenIntent::StopEverything => unreachable!("clear handled before ordinary routing"),
            SpokenIntent::Continue => return self.continue_held_work(decided).await,
            // An unjoined `Join` was refused above.
            SpokenIntent::Ignore | SpokenIntent::Join => return Ok(()),
            SpokenIntent::Wait => {
                if text.len() > MAX_PENDING_SPEECH_BYTES {
                    self.report_refusal(SPEECH_NOT_ROUTED).await;
                } else {
                    *pending = Some(PendingSpeech { key, arrived, superseded });
                }
                return Ok(());
            }
            SpokenIntent::Queue => {
                if self.queue_instruction(decided, utterance, &text).await {
                    return Ok(());
                }
            }
            SpokenIntent::Steer => {
                self.steer_active_run(epoch, decided, utterance, &text).await;
                return Ok(());
            }
            SpokenIntent::Instruction => {}
        }
        let stopped = self
            .preempt_immediately(PreemptReason::SpokenInstruction(decided), false, None)
            .await;
        let Some(epoch) = stopped.epoch else {
            self.report_refusal(SPEECH_NOT_ROUTED).await;
            return Ok(());
        };
        let idle_epoch = idle.then_some(decided.epoch);
        let source = StartSource::Spoken { utterance, epoch, idle_epoch };
        self.start_or_replace_cua_task(text, None, None, source, arrived)
            .await
    }

    /// Returns false when there is nothing to wait for, so the caller starts it right away.
    async fn queue_instruction(&self, decided: DecisionFence, utterance: u32, text: &str) -> bool {
        let queued = {
            // Do not reorder the front while a queued start is publishing it.
            let _start = self.run_start.lock().await;
            let mut st = self.state.lock().await;
            if utterance <= st.speech_order.0 || !decided.still_applies(&st, false) {
                drop(st);
                drop(_start);
                self.report_refusal(SPEECH_NOT_ROUTED).await;
                return true;
            }
            if st.active_run.is_none() && st.hold.is_none() && st.queue.is_empty() {
                return false;
            }
            if st.queue.len() < MAX_QUEUED_INSTRUCTIONS {
                let index = st.queue.partition_point(|item| item.utterance < utterance);
                st.queue.insert(index, QueuedInstruction {
                    text: text.to_owned(),
                    utterance,
                });
                Some(st.queue.len())
            } else {
                None
            }
        };
        match queued {
            Some(queued) => info!(
                stage = "instruction_queued",
                unix_ms = unix_now_ms(),
                session_id = %self.session_id,
                utterance,
                queued,
                "instruction waits for the current work"
            ),
            None => self.report_refusal(QUEUE_FULL).await,
        }
        true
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

    /// Resumes the suspended goal, or starts the queue if only that is held. On any doubt
    /// everything stays held.
    async fn continue_held_work(self: &Arc<Self>, decided: DecisionFence) -> Result<()> {
        let _start = self.run_start.lock().await;
        let observer = self.frontmost_observer();
        let checked = {
            let st = self.state.lock().await;
            if !decided.still_applies(&st, false) || st.hold.is_none() {
                drop(st);
                drop(_start);
                self.report_refusal(CONTINUE_NOT_READY).await;
                return Ok(());
            }
            st.check_hold(observer).map(|()| {
                (
                    st.generation_epoch,
                    st.suspended_task().map(|task| task.record.clone()),
                    st.queue.front().cloned(),
                )
            })
        };
        let (held_epoch, record, next) = match checked {
            Ok(held) => held,
            Err(refusal) => {
                self.report_refusal(refusal).await;
                return Ok(());
            }
        };
        let Some(record) = record else {
            let Some(QueuedInstruction { text, utterance }) = next else {
                return Ok(());
            };
            self.handle.mark_nack_fence();
            let source = StartSource::Queued {
                utterance,
                epoch: held_epoch,
                held: true,
            };
            return self
                .start_task(text, None, None, source, Instant::now())
                .await;
        };

        let task_id = record.id;
        let title = record.title.clone();
        let shown = self.handle.upsert_task(record, None).await;
        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&title))
            .await;
        let cancel = CancellationToken::new();
        let resumed = {
            let mut st = self.state.lock().await;
            let allowed = match shown {
                Ok(_) => st.check_hold(observer),
                Err(_) => Err(CONTINUE_NOT_READY),
            };
            allowed.map(|()| {
                st.hold = None;
                st.generation_epoch += 1;
                st.turn_peer_errors.clear();
                st.active_run = Some(ActiveCuaRun {
                    cancel: cancel.clone(),
                });
                let fence_ntp = self.handle.mark_nack_fence();
                self.fence_stopped_commands(&mut st);
                if let Some(task) = st.current_task.as_mut() {
                    task.input_policy.revoke_submission();
                    task.lifecycle = TrackedTaskLifecycle::Executing;
                    task.resumed = true;
                    task.end_claimed = false;
                    // Speech from before the start is older than this explicit resume.
                    task.idle_start = None;
                }
                (st.generation_epoch, fence_ntp)
            })
        };
        match resumed {
            Ok((epoch, fence_ntp)) => {
                info!(
                    stage = "cua_task_resumed",
                    unix_ms = unix_now_ms(),
                    session_id = %self.session_id,
                    task_id,
                    fence_ntp,
                    "continuing the held task from a fresh screen"
                );
                self.spawn_run(epoch, cancel);
            }
            Err(refusal) => {
                let _ = self
                    .handle
                    .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                    .await;
                let _ = self.handle.finish_task(task_id, None).await;
                self.report_refusal(refusal).await;
            }
        }
        Ok(())
    }

    /// A stopped turn never recorded its own fence, though its commands may have run.
    fn fence_stopped_commands(&self, st: &mut OrchestratorState) {
        let stopped_ntp_ms = compute_post_exec_causal_ntp_ms(
            0,
            self.handle
                .latest_frame_unfiltered()
                .map_or(0, |f| f.capture_ntp_ms),
            st.mac_ntp_offset_ms,
            unix_now_ms() as i64,
            MAX_RENDER_MARGIN_MS,
        );
        if let Some(task) = st.current_task.as_mut() {
            task.action_fence_ntp_ms = task.action_fence_ntp_ms.max(Some(stopped_ntp_ms));
        }
    }

    /// Asks for a decision without holding any lock, so typed input and cancellation go ahead.
    /// `None` means the utterance must be dropped. The user is told, unless newer input
    /// overtook it. Running and held work stays as it is. The key is the state that was decided on.
    async fn decide(
        self: &Arc<Self>,
        heard: &HeardInstruction,
        previous: Option<&PendingSpeech>,
    ) -> Option<(SpokenIntent, DecisionFence, PreviewKey)> {
        use futures_util::FutureExt;
        let (decided, key, pending) = {
            // Either decision may be parked while the other needs state. Never leave
            // a parked waiter at the front of the mutex queue.
            let st = loop {
                if let Ok(st) = self.state.try_lock() {
                    break st;
                }
                if heard.superseded.is_cancelled() {
                    return None;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            };
            // From here on, the fence taken in this same lock also catches newer input.
            if heard.superseded.is_cancelled() {
                return None;
            }
            let decided = DecisionFence {
                epoch: st.generation_epoch,
                stop_safe_transitions: st.stop_safe_transitions,
            };
            let key = st.preview_key(heard.utterance, heard.epoch, &heard.text);
            let pending = previous
                .filter(|first| first.may_join(&st, heard.utterance, heard.epoch))
                .map(|first| first.key.text.as_str());
            (decided, key, pending)
        };
        if let Some(preview) = &heard.preview {
            if pending.is_some() {
                // It was asked without the pending words, so it cannot decide about them.
                preview.cancel();
            } else {
                // The same question about the same state, so wait for its answer instead of asking
                // twice. The fence above covers this wait like that of a new request.
                // Reserve the original decision timeout for a failed preview, including Stop.
                let cutoff = heard.arrived + (MAX_DECISION_WAIT - DECISION_TIMEOUT);
                let intent = tokio::select! {
                    biased;
                    _ = heard.superseded.cancelled() => return None,
                    intent = preview.decision(&key) => intent,
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(cutoff)) => {
                        preview.cancel();
                        None
                    }
                };
                if let Some(intent) =
                    intent.filter(|_| heard.arrived.elapsed() <= MAX_DECISION_WAIT)
                {
                    debug!(stage = "speech_route_reused", utterance = heard.utterance);
                    return Some((intent, decided, key));
                }
            }
        }
        let goal = key.goal.clone();
        let input = SpokenIntentInput {
            transcript: &heard.text,
            active_goal: goal.as_deref(),
            held: key.held,
            queued: key.queued,
        };
        let decision = async move {
            match &self.spoken_intent {
                Some(classifier) => Ok(classifier.classify(input).await),
                None => {
                    route_with_pending(&self.cua, input, heard.superseded.clone(), pending).await
                }
            }
        };
        let decision = std::panic::AssertUnwindSafe(decision).catch_unwind();
        // Native setup counts against the same hard freshness deadline. Let a
        // completed label use the remaining time rather than dropping it at 4s.
        let request_budget = if matches!(self.cua, CuaClient::Codex(..)) {
            MAX_DECISION_WAIT
        } else {
            DECISION_TIMEOUT
        };
        let deadline = heard.arrived + MAX_DECISION_WAIT;
        let failure = if Instant::now() >= deadline {
            "waited_too_long"
        } else {
            tokio::select! {
                biased;
                _ = heard.superseded.cancelled() => return None,
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => "waited_too_long",
                decision = tokio::time::timeout(request_budget, decision) => match decision {
                    Ok(Ok(Ok(_))) if Instant::now() >= deadline => "waited_too_long",
                    Ok(Ok(Ok(intent))) => return Some((intent, decided, key)),
                    Ok(Ok(Err(failure))) => failure,
                    Ok(Err(_)) => "panicked",
                    Err(_) => "timed_out",
                },
            }
        };
        warn!(session_id = %self.session_id, utterance = heard.utterance, failure, "no spoken decision; utterance dropped");
        let refusal = if failure == sky_bridge_protocol::LIMIT_CODE {
            (sky_bridge_protocol::LIMIT_CODE, sky_bridge_protocol::LIMIT_MESSAGE)
        } else if matches!(self.cua, CuaClient::Codex(..)) && matches!(failure, "timed_out" | "waited_too_long") {
            ("speech_not_routed", "Codex took too long. Check for earlier actions or type your request.")
        } else {
            SPEECH_NOT_ROUTED
        };
        // Routing can park one decision while applying another. A parked decision
        // must not own or queue for the lock used to start or stop a task.
        let orch = self.clone();
        let superseded = heard.superseded.clone();
        tokio::spawn(async move {
            let _start = orch.run_start.lock().await;
            let limit = refusal.0 == sky_bridge_protocol::LIMIT_CODE;
            let show_label = {
                let st = orch.state.lock().await;
                let current = decided.still_applies(&st, false);
                if superseded.is_cancelled() || st.closed || (limit && !current) {
                    return;
                }
                // A queued start can advance the epoch without superseding this
                // request. Report its failure without overwriting the new task.
                current && (st.active_run.is_none() || limit)
            };
            orch.report_refusal(refusal).await;
            if show_label {
                let _ = orch.handle.update_cursor_label(HUD_STATUS_LABEL_ID, Some(refusal.1)).await;
            }
        });
        None
    }

    /// Changes the method of the run that heard the correction, or of a task started from idle
    /// whose instruction the correction followed. Any other stale or idle correction is consumed
    /// without starting anything.
    async fn steer_active_run(
        self: &Arc<Self>,
        heard: u64,
        decided: DecisionFence,
        utterance: u32,
        method: &str,
    ) {
        let _start = self.run_start.lock().await;
        let cancel = CancellationToken::new();
        let (epoch, task_id) = {
            let mut st = self.state.lock().await;
            // Spoken before the run began. The decision must still have been made about this run,
            // and with a queue the correction could mean another task.
            let early = decided.still_applies(&st, false)
                && st.queue.is_empty()
                && st
                    .current_task
                    .as_ref()
                    .and_then(|task| task.idle_start.as_ref())
                    .is_some_and(|start| {
                        start.before_run.end == st.generation_epoch && start.preceded(utterance, heard)
                    });
            let can_steer = (st.generation_epoch == heard || early) && st.active_run.is_some();
            let Some(task) = st.current_task.as_mut().filter(|task| {
                can_steer && task.lifecycle == TrackedTaskLifecycle::Executing && !task.end_claimed
            }) else {
                drop(st);
                drop(_start);
                self.report_refusal(SPEECH_NOT_ROUTED).await;
                return;
            };
            task.input_policy.revoke_submission();
            // Keep just the latest correction. Never truncate a user constraint.
            if method.len() > 256 || method.contains(char::is_control) {
                drop(st);
                drop(_start);
                if early {
                    // The task began without a correction that was already being spoken.
                    self.stop_work(decided, TrackedTaskLifecycle::Suspended).await;
                }
                self.report_refusal(SPEECH_NOT_ROUTED).await;
                return;
            }
            task.method = Some(method.to_owned());
            let task_id = task.task_id;
            let active = st.active_run.as_mut().expect("checked active run");
            active.cancel.cancel();
            active.cancel = cancel.clone();
            st.handoff.invalidate();
            st.speech_order.0 = st.speech_order.0.max(utterance);
            st.generation_epoch += 1;
            st.turn_peer_errors.clear();
            (st.generation_epoch, task_id)
        };

        // Invalidate buffered wire updates and unfinished typing before sampling.
        // A cancelled stream cannot undo a command already accepted by the client.
        let aborted = self.handle.abort_in_flight().await;
        let stopped = self.handle.send_stop().await;
        if aborted.is_err() || stopped.is_err() {
            self.fail_task_if_current(
                epoch,
                "steering_stop_failed",
                "Could not stop previous actions.",
            )
            .await;
            return;
        }
        let fence_ntp = self.handle.mark_nack_fence();
        let mut st = self.state.lock().await;
        if st.generation_epoch != epoch || cancel.is_cancelled() {
            return;
        }
        self.fence_stopped_commands(&mut st);
        info!(
            stage = "cua_task_steered",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id, utterance, fence_ntp,
            "continuing task with a corrected method"
        );
        self.spawn_run(epoch, cancel);
    }

    /// `Suspended` holds the goal and the queue. `Cancelled` clears both.
    async fn stop_work(&self, decided: DecisionFence, next: TrackedTaskLifecycle) -> bool {
        let stopped = self
            .preempt_immediately(PreemptReason::SpokenInstruction(decided), false, Some(next))
            .await;
        if let Some(task_id) = stopped.task_id {
            self.show_task_stopped(task_id).await;
        }
        stopped.epoch.is_some()
    }

    /// Shows a stopped task as ended in the app. A new instruction can start while the old task
    /// is being stopped, so only the task that was stopped may be touched, and only if it has not
    /// resumed since.
    async fn show_task_stopped(&self, task_id: u64) {
        let _start = self.run_start.lock().await;
        let running = {
            let st = self.state.lock().await;
            st.current_task
                .as_ref()
                .filter(|_| st.active_run.is_some())
                .map(|task| task.task_id)
        };
        if running == Some(task_id) {
            return;
        }
        if running.is_none() {
            let _ = self
                .handle
                .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                .await;
        }
        let _ = self.handle.finish_task(task_id, None).await;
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
                    )
                    .await?;
                } else if let Some(orphan_id) = self.handle.active_task_id().await {
                    let has_local_task = self.state.lock().await.current_task.is_some();
                    if !has_local_task {
                        let _ = self.handle.finish_task(orphan_id, None).await;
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
                self.preempt_immediately(PreemptReason::NewTypedPrompt, false, None)
                    .await;
                self.start_or_replace_cua_task(
                    text,
                    submission_id,
                    Some(event_id),
                    StartSource::Typed,
                    arrived,
                )
                .await?;
            }
            ClientEvent::AudioPcm16kMono { samples } => {
                if let Some(speech) = self.speech.as_ref() {
                    let epoch = {
                        let mut st = self.state.lock().await;
                        if st.session_ready && !st.closed && st.preconnect.is_none() && self.spoken_intent.is_none() {
                            if let CuaClient::Codex(native, _) = &self.cua {
                                st.preconnect = Some(PreconnectJob(native.prepare_speech()));
                            }
                        }
                        st.generation_epoch
                    };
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
                        if let Some(task) = &st.current_task {
                            task.input_policy.revoke_submission();
                        }
                    }
                    let _ = self.handle.mark_nack_fence();
                    let _ = self.handle.abort_in_flight().await;
                }
            }
            ClientEvent::InputNack { .. } => {
                let fence_ntp = {
                    let mut st = self.state.lock().await;
                    st.handoff.invalidate();
                    match &st.current_task {
                        Some(task) => task.input_policy.physical_input(&self.handle),
                        None => self.handle.mark_nack_fence(),
                    }
                };
                // Real macOS `Skydive.app` emits `computer.input.nack` continuously at ~30 Hz on
                // any physical HID event — including the `Return` key release or Submit click
                // ~3 ms AFTER `input.text.append`, and minor trackpad movement while waiting for
                // the first H.264 frame or DeepSeek-V4.1 TTFT.
                // Only preempt the active CUA turn when an unfinalized 3-phase `op: "begin"`
                // (`LiveTyping`) command is currently streaming on the wire; otherwise advance the
                // `+51 ms` `ClientPictureFence` and let the active turn sample/retry on fresh frames!
                if self.handle.has_in_flight_begins().await {
                    let stopped = self
                        .preempt_immediately(
                            PreemptReason::InputNack,
                            true,
                            Some(TrackedTaskLifecycle::Paused),
                        )
                        .await;
                    if stopped.was_running {
                        let _ = self
                            .handle
                            .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                            .await;
                    }
                } else {
                    trace!(
                        session_id = %self.session_id,
                        fence_ntp,
                        "updated +51 ms frame freshness fence on non-begin computer.input.nack without cancelling CUA task"
                    );
                }
            }
            ClientEvent::AudioClear => {
                self.preempt_immediately(
                    PreemptReason::AudioClear,
                    true,
                    Some(TrackedTaskLifecycle::Paused),
                )
                .await;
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
        self.0
            .preempt_immediately(PreemptReason::SessionClosed, false, None)
            .await;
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

const NOTHING_RAN_REASON: &str = "no command ran for this goal";
const ACTIONS_NOT_RUN_REASON: &str =
    "The app reported an action failure or skip. No successful action was confirmed.";
const NOT_VERIFIED_REASON: &str = "The result could not be verified.";
const INCOMPLETE_RESPONSE_REASON: &str =
    "The model stopped responding before confirming the task was complete.";
/// A stalled verifier must not keep a finished task open.
const VERIFICATION_TIMEOUT: Duration = Duration::from_secs(10);
/// The largest margin `post_action_render_margin_ms` returns, for when the commands are unknown.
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
                    // Keep the model's disposition in model_prefix. The client draws both
                    // kinds of reply using the existing note command.
                    if raw_line.split_whitespace().next() == Some("answer") {
                        let args = raw_line.trim_start()["answer".len()..].trim_start();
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
                                line_bytes = trimmed.len(),
                                "dropping malformed og line in agent server and recording feedback for next turn"
                            );
                            // A later click may depend on a move that never ran.
                            self.rejected = true;
                            let end = self.model_prefix.len() - remaining.len() - 1;
                            let start = self.model_prefix[..end].rfind('\n').map_or(0, |i| i + 1);
                            self.model_prefix.truncate(start);
                            // Do not feed rejected prose back as part of the next instruction.
                            self.parse_errors.push(
                                "Invalid command and following lines discarded. Check the screen and continue from the first unperformed step. Never replay uncertain actions.".to_owned()
                            );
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

/// Action-aware post-execution render margin (milliseconds) added to the Mac NTP causal fence.
fn post_action_render_margin_ms(raw_og_commands: &str) -> i64 {
    let mut has_text_or_return = false;
    let mut has_mutating = false;
    for raw_line in raw_og_commands.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("text ")
            || lower == "press return"
            || lower == "press enter"
            || lower.starts_with("hotkey ")
        {
            has_text_or_return = true;
            has_mutating = true;
        } else if lower.starts_with("click ")
            || lower == "double_click"
            || lower.starts_with("press ")
            || lower.starts_with("scroll ")
            || lower.starts_with("drag ")
        {
            has_mutating = true;
        }
    }
    if has_text_or_return {
        MAX_RENDER_MARGIN_MS
    } else if has_mutating {
        80
    } else {
        0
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

    #[test]
    fn committed_clause_is_not_replayed_with_the_continuation() {
        let rest = clause_remainder("Scroll down", "Scroll down, then show me the date.");
        assert_eq!(rest, Some("then show me the date."));
    }

    fn handler_with_preview() -> WeakSpeechHandler {
        let key = PreviewKey {
            utterance: 7, epoch: 3, generation: 3, transitions: 0,
            text: "draft".to_owned(), goal: None, held: false, queued: 0,
        };
        let cua = CuaClient::OpenAiCompat(
            DeepSeekCuaClient::with_params(
                "http://127.0.0.1:1/".into(), Default::default(), "fixture".into(),
            ).unwrap(),
        );
        // No session or provider is needed: a blank revision can only invalidate work.
        let job = PreviewJob::start(key, cua, CancellationToken::new());
        WeakSpeechHandler {
            committed: Default::default(),
            preview_input: Default::default(),
            routing: Default::default(),
            target: Weak::new(),
            undecided: tokio::sync::mpsc::channel(1).0,
            preview: Some(Mutex::new(Some(job))),
        }
    }

    #[tokio::test]
    async fn ignored_final_discards_only_its_own_preview() {
        let handler = handler_with_preview();
        let slot = handler.preview.as_ref().unwrap();
        crate::local_speech::deliver_empty_final(&handler, 6).await;
        assert_eq!(slot.lock().await.as_ref().map(PreviewJob::utterance), Some(7));
        crate::local_speech::deliver_empty_final(&handler, 7).await;
        assert!(slot.lock().await.is_none());
    }

    #[tokio::test]
    async fn older_partial_cannot_evict_a_newer_speech_preview() {
        let handler = handler_with_preview();
        let slot = handler.preview.as_ref().unwrap();
        handler.on_partial_preview(6, 3, "").await;
        assert_eq!(slot.lock().await.as_ref().map(PreviewJob::utterance), Some(7));
        handler.on_partial_preview(7, 3, "").await;
        assert!(slot.lock().await.is_none());
    }

    #[test]
    fn out_of_order_speech_cannot_redirect_new_work_but_can_stop_it() {
        let mut order = SpeechOrder::default();
        assert!(order.accept(5, SpokenIntent::Ignore));
        assert!(order.accept(3, SpokenIntent::Instruction));
        assert!(!order.accept(1, SpokenIntent::Instruction));
        assert!(order.accept(2, SpokenIntent::Stop));
        assert!(order.accept(4, SpokenIntent::Instruction));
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

        let margin =
            post_action_render_margin_ms("move400,310\nclick left\ntext 2048\npress Return");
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

    /// #19 seam: unconfigured sessions default to the no-op, reporting `Skipped`
    /// (proving "off by default"), and `with_outcome_verifier` can replace
    /// it (proving the role is independently swappable).
    #[tokio::test]
    async fn outcome_verifier_defaults_to_noop_and_is_independently_swappable() {
        use sky_bridge_protocol::outcome_verifier::{VerificationInput, VerificationOutcome};

        let default_backend = CascadeOrchestratorBackend::new(minimal_cascade_config()).unwrap();
        let default_input = VerificationInput {
            request: "irrelevant to the default seam",
            reported_success: false,
        };
        assert_eq!(
            default_backend.outcome_verifier().verify(default_input).await,
            VerificationOutcome::Skipped,
            "unconfigured sessions must report skipped verification, not a verdict"
        );

        struct AlwaysUnverified;
        #[async_trait]
        impl OutcomeVerifier for AlwaysUnverified {
            async fn verify(&self, _input: VerificationInput<'_>) -> VerificationOutcome {
                VerificationOutcome::Unverified
            }
        }
        let swapped_backend = CascadeOrchestratorBackend::new(minimal_cascade_config())
            .unwrap()
            .with_outcome_verifier(Arc::new(AlwaysUnverified));
        let swapped_input = VerificationInput {
            request: "irrelevant to the swapped seam",
            reported_success: true,
        };
        assert_eq!(
            swapped_backend.outcome_verifier().verify(swapped_input).await,
            VerificationOutcome::Unverified,
            "the role must be independently replaceable, exactly like DraftClassifier/SpokenIntentClassifier"
        );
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
