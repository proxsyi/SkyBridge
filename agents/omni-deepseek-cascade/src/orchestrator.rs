use crate::config::AgentServerConfig;
use crate::cua_client::{
    rescale_og_line_norm1000, CuaClient, CuaConversationHistory, CuaDeltaSink, CuaFrameInput,
    CuaStreamOutcome, DeepSeekTurnTelemetry,
};
use crate::deepseek_client::DeepSeekCuaClient;
use crate::model_trace::{CuaTurnTraceRecord, SessionModelTracer};
use crate::omni_client::{
    unix_now_ms, OmniClientConfig, OmniControlEvent, OmniRealtimeClient, OmniSessionBridge,
    ScreenNoteAction, ScreenNoteControlCall, UiResumePolicy, UiTaskControlArgs, UiTaskControlCall,
    UiTaskIntent,
};
use crate::providers::{ResolvedCoordSpace, VoiceProtocol};
use anyhow::Result;
use async_trait::async_trait;
use sky_bridge_protocol::{
    truncate_utf8_bytes, BootstrapSessionOffer, ClientEvent, DecodedVideoFrame,
    MAX_SPOKEN_SUMMARY_BYTES, OgTurnStreamer, Point, SessionHandle, SkyBridgeAgentBackend,
    SkyBridgeSessionHandler, TaskRecord, TaskSource,
};
use sky_bridge_server_kit::{
    format_execution_outcome, parse_offer_notes_config, AdaptiveFrameSampler,
    HttpSidecarTtsObserver, TtsObserver,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

const HUD_STATUS_LABEL_ID: &str = "skydive_status";
const OMNI_THUMBNAIL_MAX_WIDTH: u32 = 1056;
const OMNI_THUMBNAIL_QUALITY: u8 = 80;
const MAX_MULTI_CLAUSE_IDLE_WAIT: Duration = Duration::from_secs(12);

/// Pure dual-model `SkyBridgeAgentBackend` built on `sky-bridge-server-kit` (100% decoupled from
/// `sky-bridge` proxy & OS audio drivers).
pub struct CascadeOrchestratorBackend {
    config: Arc<AgentServerConfig>,
    cua: CuaClient,
    sampler: AdaptiveFrameSampler,
    tts_sidecar: Option<Arc<dyn TtsObserver>>,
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
        let tts_sidecar = config
            .bridge_sidecar_url
            .as_deref()
            .map(|url| HttpSidecarTtsObserver::new(url) as Arc<dyn TtsObserver>);
        Ok(Self {
            config: Arc::new(config),
            cua,
            sampler,
            tts_sidecar,
        })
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
        let orchestrator = SessionOrchestrator::new(
            session_id.clone(),
            offer,
            handle,
            self.config.clone(),
            self.cua.clone(),
            self.sampler.clone(),
            self.tts_sidecar.clone(),
        )?;
        info!(
            stage = "session_initialized",
            unix_ms = unix_now_ms(),
            session_id = %session_id,
            provider = self.config.provider.as_str(),
            voice_protocol = self.config.voice_protocol.as_str(),
            omni_model = %self.config.omni_model,
            cua_model = %self.config.cua_model,
            coord_space = ?self.config.resolved_coord_space(),
            reasoning_effort = %reasoning_effort,
            adaptive_thinking_enabled = true,
            static_thinking_hint = static_thinking,
            "Skydive multi-provider agent session initialized"
        );
        Ok(Arc::new(ArcSessionHandler(orchestrator)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PreemptReason {
    SpeechBargeInOnTypedTask,
    AudioClear,
    InputNack,
    CommandInterrupted,
    NewTypedPrompt,
    VoiceControlIntent,
    SessionClosed,
}

impl PreemptReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::SpeechBargeInOnTypedTask => "speech_started",
            Self::AudioClear => "audio_clear",
            Self::InputNack => "computer.input.nack",
            Self::CommandInterrupted => "command_interrupted",
            Self::NewTypedPrompt => "new_text_prompt",
            Self::VoiceControlIntent => "ui_task_control",
            Self::SessionClosed => "session_closed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TrackedTaskLifecycle {
    Executing,
    PausedForBargeIn,
    PausedExplicit,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Clone, Debug)]
struct QueuedSubGoal {
    call_id: String,
    goal: String,
    completion_criteria: Option<String>,
    exact_text: Vec<String>,
    authoritative_transcript: Option<String>,
}

struct ActiveCuaRun {
    cancel: CancellationToken,
}

struct TrackedTask {
    task_id: u64,
    active_call_id: Option<String>,
    title: String,
    active_subgoal: String,
    full_goal: String,
    voice_triggered: bool,
    origin_utterance_epoch: u64,
    origin_event_id: Option<String>,
    pending_subgoals: VecDeque<QueuedSubGoal>,
    trailing_readout_note: Option<String>,
    last_turn_ntp_ms: Option<i64>,
    /// A command was sent for the active sub-goal. Kept across pauses and interrupted turns.
    commands_sent: bool,
    lifecycle: TrackedTaskLifecycle,
    emitted_custom_annotations: bool,
    extracted_note_lines: Vec<String>,
}

struct OrchestratorState {
    session_ready: bool,
    pending_bootstrap_prompt: Option<(String, Option<String>)>,
    generation_epoch: u64,
    active_run: Option<ActiveCuaRun>,
    pre_ttft_verify_cancel: Option<(CancellationToken, Arc<AtomicBool>)>,
    current_task: Option<TrackedTask>,
    /// Persistent GUI subagent conversation history shared across all `ui_task_control` and
    /// `TextPrompt` tasks within the same WebRTC session so visual context is never lost.
    cua_history: Option<CuaConversationHistory>,
    user_currently_speaking: bool,
    utterance_settled: bool,
    utterance_epoch: u64,
    omni_tool_in_flight: bool,
    has_auto_screen_note: bool,
    note_counter: u64,
    last_omni_thumb_at: Option<Instant>,
    last_omni_thumb_ntp_ms: Option<i64>,
    next_telemetry_frame_id: u64,
    turn_telemetries: Vec<DeepSeekTurnTelemetry>,
    turn_peer_errors: Vec<String>,
    /// Observed upper-bound clock offset `(mac_capture_ntp_ms - server_unix_ms)` derived from
    /// incoming `STIME\x03` video frames. Used to compute exact post-execution Mac NTP causal fences.
    mac_ntp_offset_ms: Option<i64>,
}

/// Per-session orchestrator bridging WebRTC events, `OmniRealtimeClient`, `CuaClient`,
/// native `Skydive.app` floating screen notes + `SkydiveNotesWindow`, and Bridge speaker playout.
pub struct SessionOrchestrator {
    session_id: String,
    frame_telemetry_enabled: bool,
    reasoning_effort: String,
    session_context: Option<String>,
    enabled_symbolic_hotkeys: Option<Vec<String>>,
    notes_save_dir: Option<PathBuf>,
    default_text1_size: f64,
    handle: SessionHandle,
    config: Arc<AgentServerConfig>,
    cua: CuaClient,
    sampler: AdaptiveFrameSampler,
    tts_sidecar: Option<Arc<dyn TtsObserver>>,
    tracer: Option<SessionModelTracer>,
    omni: OnceLock<OmniRealtimeClient>,
    subgoal_notify: Arc<Notify>,
    state: Mutex<OrchestratorState>,
}

struct WeakOmniBridge {
    target: Weak<SessionOrchestrator>,
}

#[async_trait]
impl OmniSessionBridge for WeakOmniBridge {
    async fn on_tts_pcm24k_mono(&self, samples: Vec<i16>) {
        if let Some(orch) = self.target.upgrade() {
            if let Some(sidecar) = orch.tts_sidecar.as_ref() {
                sidecar.on_tts_pcm24k(&samples);
            }
            if let Err(err) = orch.handle.push_tts_pcm24k_mono(&samples).await {
                debug!(%err, "failed pushing 24kHz TTS samples to SessionHandle");
            }
        }
    }

    async fn on_hud_stash_label(&self, stash: String) {
        if let Some(orch) = self.target.upgrade() {
            let pill = truncate_for_hud_pill(&stash);
            let _ = orch
                .handle
                .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&pill))
                .await;
        }
    }

    async fn on_control_event(&self, event: OmniControlEvent) {
        if let Some(orch) = self.target.upgrade() {
            if let Err(err) = orch.handle_omni_event(event).await {
                warn!(%err, "error processing Qwen-Omni control event");
            }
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
        tts_sidecar: Option<Arc<dyn TtsObserver>>,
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
        let (notes_save_dir, default_text1_size) =
            parse_offer_notes_config(session_context.as_deref());
        let enabled_symbolic_hotkeys = offer.enabled_symbolic_hotkeys();
        let tracer = SessionModelTracer::spawn_if_enabled(&config, &session_id, &offer);

        let orch = Arc::new(Self {
            session_id,
            frame_telemetry_enabled: offer.frame_telemetry.unwrap_or(false),
            reasoning_effort: offer.reasoning_effort.clone(),
            session_context,
            enabled_symbolic_hotkeys,
            notes_save_dir,
            default_text1_size,
            handle,
            config: config.clone(),
            cua,
            sampler,
            tts_sidecar,
            tracer: tracer.clone(),
            omni: OnceLock::new(),
            subgoal_notify: Arc::new(Notify::new()),
            state: Mutex::new(OrchestratorState {
                session_ready: false,
                pending_bootstrap_prompt: initial_bootstrap,
                generation_epoch: 0,
                active_run: None,
                pre_ttft_verify_cancel: None,
                current_task: None,
                cua_history: None,
                user_currently_speaking: false,
                utterance_settled: true,
                utterance_epoch: 1,
                omni_tool_in_flight: false,
                has_auto_screen_note: false,
                note_counter: 0,
                last_omni_thumb_at: None,
                last_omni_thumb_ntp_ms: None,
                next_telemetry_frame_id: 1,
                turn_telemetries: Vec::new(),
                turn_peer_errors: Vec::new(),
                mac_ntp_offset_ms: None,
            }),
        });

        let bridge = Arc::new(WeakOmniBridge {
            target: Arc::downgrade(&orch),
        });
        let omni_client = OmniRealtimeClient::spawn(
            OmniClientConfig::from_server_config_with_tracer(&config, tracer),
            bridge,
        )?;
        let _ = orch.omni.set(omni_client);

        Ok(orch)
    }

    fn omni(&self) -> &OmniRealtimeClient {
        self.omni
            .get()
            .expect("OmniRealtimeClient initialized in SessionOrchestrator::new")
    }

    pub async fn recorded_telemetries(&self) -> Vec<DeepSeekTurnTelemetry> {
        self.state.lock().await.turn_telemetries.clone()
    }

    /// Execute instant preemption on explicit cancellation/interruption sources:
    /// 1. Cancel in-flight DeepSeek HTTP/2 SSE stream (`CancellationToken`).
    /// 2. Emit `op: "cancelled"` for any `begin`'d-but-unfinalized commands (`abort_in_flight()`).
    /// 3. Flush queued `48 kHz` WebRTC TTS samples (`clear_tts_queue()`).
    /// 4. Suppress incoming TTS deltas and send `response.cancel` to Qwen-Omni (`cancel_response()`).
    /// 5. Advance post-interruption frame fence (`mark_nack_fence()` -> `+51 ms`) whenever an active
    ///    execution or physical client `nack` / `audio_clear` is preempted.
    async fn preempt_immediately(
        &self,
        reason: PreemptReason,
        force_nack_fence: bool,
        next_lifecycle: Option<TrackedTaskLifecycle>,
    ) -> bool {
        let started = Instant::now();
        let (was_running, should_fence) = {
            let mut st = self.state.lock().await;
            let had_active_run = if let Some(active) = st.active_run.take() {
                active.cancel.cancel();
                true
            } else {
                false
            };
            if had_active_run || !matches!(reason, PreemptReason::InputNack) {
                st.generation_epoch += 1;
                st.pre_ttft_verify_cancel = None;
            }
            if let (Some(task), Some(new_state)) = (st.current_task.as_mut(), next_lifecycle) {
                if matches!(
                    task.lifecycle,
                    TrackedTaskLifecycle::Executing | TrackedTaskLifecycle::PausedForBargeIn
                ) {
                    task.lifecycle = new_state;
                }
            }
            (had_active_run, force_nack_fence || had_active_run)
        };
        if was_running || !matches!(reason, PreemptReason::InputNack) {
            self.subgoal_notify.notify_waiters();
        }

        // Real macOS `Skydive.app` emits `computer.input.nack` continuously at ~30 Hz whenever
        // the user moves their physical mouse/trackpad, even when no CUA task is running.
        // Never flush TTS voiceover on an idle mouse move, and never send `response.cancel`
        // to Qwen-Omni on `InputNack` (physical cursor movement must not abort live voice/tool turns;
        // audio interruptions arrive separately via `speech_started` / `audio.clear`).
        if was_running || !matches!(reason, PreemptReason::InputNack) {
            if let Some(sidecar) = self.tts_sidecar.as_ref() {
                sidecar.on_tts_flush();
            }
            self.handle.clear_tts_queue();
        }
        // CRITICAL (#106 fix + real-hardware 30 Hz InputNack isolation): Never send `response.cancel`
        // to Qwen-Omni on `VoiceControlIntent`, `SpeechBargeInOnTypedTask`, or `InputNack`.
        if !matches!(
            reason,
            PreemptReason::SpeechBargeInOnTypedTask
                | PreemptReason::VoiceControlIntent
                | PreemptReason::InputNack
        ) {
            self.omni().cancel_response();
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
        if was_running || matches!(reason, PreemptReason::CommandInterrupted) {
            if let Err(err) = self.handle.abort_in_flight().await {
                debug!(%err, "abort_in_flight during preemption returned benign error");
            }
            if matches!(
                reason,
                PreemptReason::VoiceControlIntent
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
                reason = reason.as_str(),
                was_running,
                preempt_latency_us = started.elapsed().as_micros() as u64,
                "executed instant preemption"
            );
        }
        was_running
    }

    async fn start_or_replace_cua_task(
        self: &Arc<Self>,
        call_id: Option<String>,
        goal: String,
        completion_criteria: Option<String>,
        exact_text: Vec<String>,
        authoritative_transcript: Option<String>,
        source: TaskSource,
        voice_triggered: bool,
        submission_id: Option<String>,
        origin_event_id: Option<String>,
    ) -> Result<()> {
        let trimmed_goal = goal.trim().to_owned();
        if trimmed_goal.is_empty() {
            return Ok(());
        }

        let title = derive_task_title(&trimmed_goal);
        let request_text = match source {
            TaskSource::SpokenSummary => {
                truncate_utf8_bytes(&trimmed_goal, MAX_SPOKEN_SUMMARY_BYTES)
            }
            TaskSource::Typed => trimmed_goal.clone(),
        };

        let task_id = self.handle.allocate_task_id().await;
        let record = TaskRecord::new_active(
            task_id,
            title.clone(),
            request_text,
            source,
            submission_id,
        );
        self.handle
            .upsert_task(record, origin_event_id.clone())
            .await?;
        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&title))
            .await;

        let cancel = CancellationToken::new();
        let (epoch, clear_prev_auto_note) = {
            let mut st = self.state.lock().await;
            if let Some(prev) = st.active_run.take() {
                prev.cancel.cancel();
            }
            let prev_outcome = match st.current_task.as_ref().map(|t| t.lifecycle) {
                Some(TrackedTaskLifecycle::Completed) => "completed",
                Some(TrackedTaskLifecycle::Cancelled) => "cancelled",
                Some(TrackedTaskLifecycle::Failed) => "stopped with error",
                Some(TrackedTaskLifecycle::PausedForBargeIn)
                | Some(TrackedTaskLifecycle::PausedExplicit) => "paused",
                Some(TrackedTaskLifecycle::Executing) => "replaced by new instruction",
                None => "none",
            };
            if let Some(existing_history) = st.cua_history.as_mut() {
                existing_history.start_next_task_preserving_context(
                    trimmed_goal.clone(),
                    completion_criteria,
                    exact_text,
                    authoritative_transcript,
                    prev_outcome,
                );
            } else {
                let mut history = CuaConversationHistory::new(
                    trimmed_goal.clone(),
                    completion_criteria,
                    exact_text,
                    self.config.sliding_window_images,
                );
                history.set_authoritative_transcript(authoritative_transcript);
                history.set_session_context(self.session_context.clone());
                history.set_enabled_symbolic_hotkeys(self.enabled_symbolic_hotkeys.clone());
                history.set_coord_space(self.config.resolved_coord_space());
                st.cua_history = Some(history);
            }
            st.turn_peer_errors.clear();
            let clear_auto = std::mem::replace(&mut st.has_auto_screen_note, false);
            st.generation_epoch += 1;
            let epoch = st.generation_epoch;
            let origin_utt = st.utterance_epoch;
            st.current_task = Some(TrackedTask {
                task_id,
                active_call_id: call_id,
                title: title.clone(),
                active_subgoal: trimmed_goal.clone(),
                full_goal: trimmed_goal,
                voice_triggered,
                origin_utterance_epoch: origin_utt,
                origin_event_id,
                pending_subgoals: VecDeque::new(),
                trailing_readout_note: None,
                last_turn_ntp_ms: None,
                commands_sent: false,
                lifecycle: TrackedTaskLifecycle::Executing,
                emitted_custom_annotations: false,
                extracted_note_lines: Vec::new(),
            });
            st.active_run = Some(ActiveCuaRun {
                cancel: cancel.clone(),
            });
            (epoch, clear_auto)
        };

        if clear_prev_auto_note {
            let _ = self.handle.clear_annotations(None).await;
        }

        let orch = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(err) = orch.run_cua_loop(epoch, cancel).await {
                let scrubbed = orch.config.redact(&err.to_string());
                warn!(session_id = %orch.session_id, epoch, error = %scrubbed, "CUA execution loop ended with error");
                orch.fail_task_if_current(epoch, &scrubbed).await;
            }
        });

        Ok(())
    }

    /// Enqueue a subsequent clause onto the currently active voice task without cancelling
    /// its in-flight `DeepSeek-V4.1` CUA turn! Returns `Ok(true)` if appended to an active task,
    /// or `Ok(false)` if no unfinished task was active (caller should start a new task).
    async fn try_append_subgoal_to_active_task(&self, call: &UiTaskControlCall) -> Result<bool> {
        let subgoal_text = call
            .args
            .goal
            .clone()
            .filter(|g| !g.trim().is_empty())
            .unwrap_or_else(|| call.authoritative_transcript.clone());
        let trimmed = subgoal_text.trim().to_owned();
        if trimmed.is_empty() {
            return Ok(true);
        }

        let updated_task_record = {
            let mut st = self.state.lock().await;
            if st.active_run.is_none() {
                return Ok(false);
            }
            let Some(task) = st.current_task.as_mut() else {
                return Ok(false);
            };
            if task.lifecycle != TrackedTaskLifecycle::Executing {
                return Ok(false);
            }

            if !task.full_goal.contains(&trimmed) {
                task.full_goal = format!("{}，{}", task.full_goal, trimmed);
            }
            task.title = derive_task_title(&task.full_goal);
            task.pending_subgoals.push_back(QueuedSubGoal {
                call_id: call.call_id.clone(),
                goal: trimmed.clone(),
                completion_criteria: call.args.completion_criteria.clone(),
                exact_text: call.args.exact_text.clone(),
                authoritative_transcript: Some(call.authoritative_transcript.clone()),
            });

            let req = truncate_utf8_bytes(&task.full_goal, MAX_SPOKEN_SUMMARY_BYTES);
            let record_tuple = (
                TaskRecord::new_active(
                    task.task_id,
                    task.title.clone(),
                    req,
                    TaskSource::SpokenSummary,
                    None,
                ),
                task.origin_event_id.clone(),
                task.pending_subgoals.len(),
            );

            // If an intermediate `is_verification == true` HTTP request is currently waiting
            // pre-TTFT (`0` tokens pushed to `OgTurnStreamer`), atomically cancel it so the CUA
            // loop immediately coalesces into this newly appended sub-goal without wasting ~1.1s!
            if let Some((vc, armed)) = st.pre_ttft_verify_cancel.take() {
                if armed.swap(false, Ordering::AcqRel) {
                    vc.cancel();
                }
            }

            Some(record_tuple)
        };

        let Some((record, origin_ev, queue_depth)) = updated_task_record else {
            return Ok(false);
        };

        info!(
            stage = "cua_subgoal_enqueued",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            task_id = record.id,
            queue_depth,
            appended_subgoal = %trimmed,
            "appended mid-utterance clause to active CUA task queue without preemption"
        );

        let _ = self.handle.upsert_task(record.clone(), origin_ev).await;
        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&record.title))
            .await;
        self.subgoal_notify.notify_waiters();
        Ok(true)
    }

    async fn resume_paused_cua_task(self: &Arc<Self>, only_barge_in_pause: bool) -> Result<bool> {
        let cancel = CancellationToken::new();
        let maybe_epoch_and_title = {
            let mut st = self.state.lock().await;
            let allowed = match st.current_task.as_ref() {
                None => return Ok(false),
                Some(task) => {
                    if only_barge_in_pause {
                        task.lifecycle == TrackedTaskLifecycle::PausedForBargeIn
                    } else {
                        matches!(
                            task.lifecycle,
                            TrackedTaskLifecycle::PausedForBargeIn
                                | TrackedTaskLifecycle::PausedExplicit
                        )
                    }
                }
            };
            if !allowed {
                return Ok(false);
            }
            if let Some(prev) = st.active_run.take() {
                prev.cancel.cancel();
            }
            let title = {
                let task = st.current_task.as_mut().expect("checked above");
                task.lifecycle = TrackedTaskLifecycle::Executing;
                task.title.clone()
            };
            st.generation_epoch += 1;
            let epoch = st.generation_epoch;
            st.active_run = Some(ActiveCuaRun {
                cancel: cancel.clone(),
            });
            Some((epoch, title))
        };

        let Some((epoch, title)) = maybe_epoch_and_title else {
            return Ok(false);
        };

        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, Some(&title))
            .await;

        let orch = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(err) = orch.run_cua_loop(epoch, cancel).await {
                let scrubbed = orch.config.redact(&err.to_string());
                warn!(session_id = %orch.session_id, epoch, error = %scrubbed, "resumed CUA loop ended with error");
                orch.fail_task_if_current(epoch, &scrubbed).await;
            }
        });

        Ok(true)
    }

    async fn run_cua_loop(self: &Arc<Self>, epoch: u64, cancel: CancellationToken) -> Result<()> {
        // Scale turn budget generously across multi-clause pipelines.
        let max_turns = self.config.max_cua_turns.max(8);
        let mut consecutive_empty_turns = 0usize;
        let mut consecutive_parse_error_turns = 0usize;
        let mut consecutive_interrupted_turns = 0usize;
        let mut subgoal_turn_count = 0usize;
        let mut last_reply_cut_off = false;
        let mut asked_to_confirm_finish = false;

        for _step in 0..max_turns {
            if cancel.is_cancelled() {
                return Ok(());
            }

            let (task_id, prev_turn_ntp_ms) = {
                let st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let Some(task) = st.current_task.as_ref() else {
                    return Ok(());
                };
                if task.lifecycle != TrackedTaskLifecycle::Executing {
                    return Ok(());
                }
                (task.task_id, task.last_turn_ntp_ms)
            };

            let Some(sampled) = self
                .sampler
                .sample_turn_frame(&self.handle, prev_turn_ntp_ms, &cancel)
                .await?
            else {
                return Ok(());
            };

            let cua_frame = CuaFrameInput {
                width: sampled.frame.width,
                height: sampled.frame.height,
                capture_ntp_ms: sampled.frame.capture_ntp_ms,
                jpeg_bytes: sampled.jpeg_bytes,
            };

            let (
                current_subgoal,
                is_verification,
                turn_enable_thinking,
                turn_index,
                user_prompt,
                data_url,
                messages,
                turn_cancel,
                pre_ttft_guard,
            ) = {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let mut coalesced_next: Option<QueuedSubGoal> = None;
                let subgoal = {
                    let Some(task) = st.current_task.as_mut() else {
                        return Ok(());
                    };
                    if task.lifecycle != TrackedTaskLifecycle::Executing {
                        return Ok(());
                    }

                    // Intermediate Verification Coalescing (#106 fix):
                    // When an action sub-goal finishes (`subgoal_turn_count > 0`) and `pending_subgoals`
                    // ALREADY has a queued `Append` clause waiting, skip the standalone intermediate
                    // `is_verification` turn and advance directly to the coalesced `Append` sub-goal
                    // on the fresh settled post-action frame (verifying once at the end of the task)!
                    if subgoal_turn_count > 0
                        && !last_reply_cut_off
                        && !task.pending_subgoals.is_empty()
                    {
                        let coalesced = drain_and_coalesce_subgoals(&mut task.pending_subgoals);
                        info!(
                            stage = "cua_subgoal_dequeued",
                            unix_ms = unix_now_ms(),
                            session_id = %self.session_id,
                            task_id = task.task_id,
                            skipped_intermediate_verify = true,
                            coalesced_subgoal = %coalesced.goal,
                            "skipping intermediate standalone verification and advancing directly to coalesced sub-goal"
                        );
                        task.active_call_id = Some(coalesced.call_id.clone());
                        task.active_subgoal = coalesced.goal.clone();
                        task.commands_sent = false;
                        task.last_turn_ntp_ms = None;
                        subgoal_turn_count = 0;
                        asked_to_confirm_finish = false;
                        consecutive_empty_turns = 0;
                        consecutive_parse_error_turns = 0;
                        coalesced_next = Some(coalesced);
                    }
                    task.active_subgoal.clone()
                };
                if let Some(coalesced) = coalesced_next {
                    if let Some(history) = st.cua_history.as_mut() {
                        history.advance_to_subgoal(
                            coalesced.goal,
                            coalesced.completion_criteria,
                            coalesced.exact_text,
                            coalesced.authoritative_transcript,
                        );
                    }
                }

                let is_verify = subgoal_turn_count > 0;
                let enable_thinking = DeepSeekCuaClient::select_adaptive_thinking(
                    &self.reasoning_effort,
                    &subgoal,
                    is_verify,
                );
                let history = st
                    .cua_history
                    .as_ref()
                    .expect("cua_history initialized in start_or_replace_cua_task");
                let idx = history.next_turn_index();
                let (p, u, m) = history.build_messages(&cua_frame);
                st.turn_peer_errors.clear();

                let (tc, guard) = if is_verify {
                    let vc = cancel.child_token();
                    let armed = Arc::new(AtomicBool::new(true));
                    st.pre_ttft_verify_cancel = Some((vc.clone(), Arc::clone(&armed)));
                    (vc.clone(), Some((armed, vc)))
                } else {
                    st.pre_ttft_verify_cancel = None;
                    (cancel.clone(), None)
                };

                (subgoal, is_verify, enable_thinking, idx, p, u, m, tc, guard)
            };

            let turn_started_unix_ms = unix_now_ms();
            let trace_req_body = self.tracer.as_ref().map(|_| {
                self.cua
                    .build_request_body_with_thinking(messages.clone(), turn_enable_thinking)
            });

            info!(
                stage = "cua_turn_start",
                unix_ms = turn_started_unix_ms,
                session_id = %self.session_id,
                task_id,
                turn = turn_index,
                provider = self.config.provider.as_str(),
                cua_model = self.cua.model(),
                subgoal = %current_subgoal,
                enable_thinking = turn_enable_thinking,
                is_verification,
                wait_fresh_ms = round2(sampled.wait_fresh_ms),
                settle_ms = round2(sampled.settle_ms),
                capture_ntp_ms = cua_frame.capture_ntp_ms,
                "starting visual CUA turn"
            );

            let mut streamer = self
                .handle
                .new_og_turn_streamer(sampled.frame.capture_ntp_ms);
            let mut delta_sink = LiveOgStreamerSink::new(
                &mut streamer,
                pre_ttft_guard,
                self.config.resolved_coord_space(),
                cua_frame.width,
                cua_frame.height,
            );

            let stream_outcome = self
                .cua
                .stream_turn_with_thinking(
                    turn_index,
                    &cua_frame,
                    messages,
                    turn_enable_thinking,
                    turn_cancel,
                    &mut delta_sink,
                )
                .await;

            {
                let mut st = self.state.lock().await;
                st.pre_ttft_verify_cancel = None;
            }
            let stream_outcome = match stream_outcome {
                Ok(ok) => ok,
                Err(err) => {
                    if let (Some(tracer), Some(req_body)) =
                        (self.tracer.as_ref(), trace_req_body.clone())
                    {
                        let scrubbed_err = self.config.redact(&err.to_string());
                        tracer.record_cua_turn(CuaTurnTraceRecord {
                            unix_ms: turn_started_unix_ms,
                            task_id,
                            turn_index,
                            subgoal: current_subgoal.clone(),
                            is_verification,
                            endpoint_url: self.cua.endpoint_url().to_owned(),
                            frame: cua_frame.clone(),
                            current_data_url: data_url.clone(),
                            request_body: req_body,
                            status: format!("error: {scrubbed_err}"),
                            raw_response_content: String::new(),
                            telemetry: None,
                            client_execution_outcome: "http_or_stream_error".to_owned(),
                            peer_errors: Vec::new(),
                        });
                    }
                    self.clean_up_failed_turn().await;
                    return Err(err);
                }
            };

            let (raw_content, telemetry) = match stream_outcome {
                CuaStreamOutcome::Cancelled {
                    partial_content,
                    telemetry,
                } => {
                    if let (Some(tracer), Some(req_body)) =
                        (self.tracer.as_ref(), trace_req_body.clone())
                    {
                        tracer.record_cua_turn(CuaTurnTraceRecord {
                            unix_ms: turn_started_unix_ms,
                            task_id,
                            turn_index,
                            subgoal: current_subgoal.clone(),
                            is_verification,
                            endpoint_url: self.cua.endpoint_url().to_owned(),
                            frame: cua_frame.clone(),
                            current_data_url: data_url.clone(),
                            request_body: req_body,
                            status: "cancelled".to_owned(),
                            raw_response_content: partial_content,
                            telemetry: Some(telemetry.clone()),
                            client_execution_outcome: if !cancel.is_cancelled() {
                                "coalesced_pre_ttft".to_owned()
                            } else {
                                "preempted".to_owned()
                            },
                            peer_errors: Vec::new(),
                        });
                    }
                    if !cancel.is_cancelled() {
                        // Cancelled cleanly pre-TTFT (0 DataChannel packets sent) because a new
                        // `Append` clause arrived while waiting on intermediate verification!
                        {
                            let mut st = self.state.lock().await;
                            if let Some(task) = st.current_task.as_mut() {
                                // Post-action frame already settled; grab latest frame in 0.0ms!
                                task.last_turn_ntp_ms = None;
                            }
                        }
                        info!(
                            stage = "cua_intermediate_verify_coalesced",
                            unix_ms = unix_now_ms(),
                            session_id = %self.session_id,
                            task_id,
                            turn = turn_index,
                            elapsed_ms = round2(telemetry.total_ms),
                            "coalesced pre-TTFT intermediate verification into newly appended sub-goal"
                        );
                        continue;
                    }
                    debug!(
                        session_id = %self.session_id,
                        epoch,
                        turn = turn_index,
                        elapsed_ms = telemetry.total_ms,
                        "CUA stream preempted cleanly"
                    );
                    let _ = self.handle.abort_in_flight().await;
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
                        raw_content = %raw_content,
                        "CUA raw og output"
                    );
                    (raw_content, telemetry)
                }
            };

            if cancel.is_cancelled() {
                let _ = self.handle.abort_in_flight().await;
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
                self.clean_up_failed_turn().await;
                return Err(err);
            }
            let mut og_parse_errors = delta_sink.take_parse_errors();
            let summary = match streamer.finish_with_timeout(Duration::from_secs(10)).await {
                Ok(summary) => summary,
                Err(err) => {
                    self.clean_up_failed_turn().await;
                    return Err(err);
                }
            };
            // A step whose reply was cut off still needs its own check before the next step starts.
            last_reply_cut_off = telemetry.reply_cut_off;
            if telemetry.reply_cut_off
                && !summary.model_signaled_finish
                && og_parse_errors.is_empty()
            {
                // Nothing was discarded, but the reply is still incomplete. Without this, an empty
                // turn would also count toward completion.
                og_parse_errors.push(REPLY_CUT_OFF_NOTICE.to_owned());
            }
            let (mut turn_peer_errors, commands_sent) = {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return Ok(());
                }
                let commands_sent = st.current_task.as_mut().is_some_and(|task| {
                    task.commands_sent |= summary.emitted_commands > 0;
                    task.commands_sent
                });
                (std::mem::take(&mut st.turn_peer_errors), commands_sent)
            };
            turn_peer_errors.extend(og_parse_errors.iter().cloned());

            let stream_span_ms = telemetry
                .ttft_ms
                .map(|ttft| (telemetry.total_ms - ttft).max(0.0))
                .unwrap_or(0.0);
            info!(
                stage = "cua_turn_done",
                unix_ms = unix_now_ms(),
                session_id = %self.session_id,
                task_id,
                turn = turn_index,
                enable_thinking = turn_enable_thinking,
                is_verification,
                ttft_ms = round2(telemetry.ttft_ms.unwrap_or(0.0)),
                first_line_ms = round2(telemetry.first_line_ms.unwrap_or(0.0)),
                stream_span_ms = round2(stream_span_ms),
                total_ms = round2(telemetry.total_ms),
                emitted_commands = summary.emitted_commands,
                model_signaled_finish = summary.model_signaled_finish,
                cached_tokens = telemetry.cached_tokens,
                prompt_tokens = telemetry.prompt_tokens,
                completion_tokens = telemetry.completion_tokens,
                reasoning_tokens = telemetry.reasoning_tokens,
                "finished DeepSeek-V4.1 visual turn"
            );

            self.record_and_emit_turn_telemetry(
                &telemetry,
                sampled.wait_fresh_ms,
                sampled.settle_ms,
            )
            .await;

            if summary.was_interrupted {
                if let (Some(tracer), Some(req_body)) =
                    (self.tracer.as_ref(), trace_req_body.clone())
                {
                    tracer.record_cua_turn(CuaTurnTraceRecord {
                        unix_ms: turn_started_unix_ms,
                        task_id,
                        turn_index,
                        subgoal: current_subgoal.clone(),
                        is_verification,
                        endpoint_url: self.cua.endpoint_url().to_owned(),
                        frame: cua_frame.clone(),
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
                let _ = self.handle.abort_in_flight().await;
                if consecutive_interrupted_turns >= 2 {
                    self.preempt_immediately(
                        PreemptReason::CommandInterrupted,
                        true,
                        Some(TrackedTaskLifecycle::PausedExplicit),
                    )
                    .await;
                    let _ = self
                        .handle
                        .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                        .await;
                    let _ = self.handle.finish_task(task_id, None).await;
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
                    if let Some(history) = st.cua_history.as_mut() {
                        history.record_completed_turn(
                            &cua_frame,
                            user_prompt,
                            data_url,
                            raw_content,
                            "interrupted by transient physical user input; re-observe fresh screen and retry".to_owned(),
                        );
                    }
                }
                tokio::select! {
                    _ = cancel.cancelled() => return Ok(()),
                    _ = tokio::time::sleep(Duration::from_millis(120)) => {}
                }
                continue;
            }
            consecutive_interrupted_turns = 0;

            // Models sometimes answer `finish` before doing anything. Ask once for a second look
            // before accepting a goal that no command has worked on.
            if summary.model_signaled_finish
                && summary.emitted_commands == 0
                && og_parse_errors.is_empty()
                && !commands_sent
                && !asked_to_confirm_finish
            {
                asked_to_confirm_finish = true;
                consecutive_empty_turns = 0;
                if let (Some(tracer), Some(req_body)) =
                    (self.tracer.as_ref(), trace_req_body.clone())
                {
                    tracer.record_cua_turn(CuaTurnTraceRecord {
                        unix_ms: turn_started_unix_ms,
                        task_id,
                        turn_index,
                        subgoal: current_subgoal.clone(),
                        is_verification,
                        endpoint_url: self.cua.endpoint_url().to_owned(),
                        frame: cua_frame.clone(),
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

            // Current sub-goal visually verified on post-action (or already-complete) screenshot!
            if summary.model_signaled_finish
                && summary.emitted_commands == 0
                && og_parse_errors.is_empty()
            {
                if let (Some(tracer), Some(req_body)) =
                    (self.tracer.as_ref(), trace_req_body.clone())
                {
                    tracer.record_cua_turn(CuaTurnTraceRecord {
                        unix_ms: turn_started_unix_ms,
                        task_id,
                        turn_index,
                        subgoal: current_subgoal.clone(),
                        is_verification,
                        endpoint_url: self.cua.endpoint_url().to_owned(),
                        frame: cua_frame.clone(),
                        current_data_url: data_url.clone(),
                        request_body: req_body,
                        status: "completed".to_owned(),
                        raw_response_content: raw_content.clone(),
                        telemetry: Some(telemetry.clone()),
                        client_execution_outcome: "subgoal verified (finish)".to_owned(),
                        peer_errors: turn_peer_errors,
                    });
                }
                if asked_to_confirm_finish {
                    // The request for a second look is settled, so it must not reach the next task.
                    let mut st = self.state.lock().await;
                    if let Some(history) = st.cua_history.as_mut() {
                        history.replace_outcome(UNACTED_FINISH_NOTICE, "finish checked again");
                    }
                }
                match self
                    .advance_subgoal_or_wait_utterance(epoch, &cua_frame, user_prompt, data_url, &cancel)
                    .await
                {
                    SubGoalTransition::NextSubGoalReady => {
                        consecutive_empty_turns = 0;
                        consecutive_parse_error_turns = 0;
                        subgoal_turn_count = 0;
                        asked_to_confirm_finish = false;
                        continue;
                    }
                    SubGoalTransition::AllDone => {
                        self.complete_task_if_current(epoch).await?;
                        return Ok(());
                    }
                    SubGoalTransition::Aborted => {
                        return Ok(());
                    }
                }
            }

            if summary.emitted_commands == 0 {
                if !og_parse_errors.is_empty() {
                    let outcome_desc = format!(
                        "0 commands executed [OgParseError: {} — output ONLY valid newline-delimited og DSL commands]",
                        og_parse_errors.join(" | ")
                    );
                    if let (Some(tracer), Some(req_body)) =
                        (self.tracer.as_ref(), trace_req_body.clone())
                    {
                        tracer.record_cua_turn(CuaTurnTraceRecord {
                            unix_ms: turn_started_unix_ms,
                            task_id,
                            turn_index,
                            subgoal: current_subgoal.clone(),
                            is_verification,
                            endpoint_url: self.cua.endpoint_url().to_owned(),
                            frame: cua_frame.clone(),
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
                            "the model's replies kept being cut off before a complete command"
                                .to_owned()
                        } else {
                            format!(
                                "repeated invalid og command output ({})",
                                og_parse_errors.join(" | ")
                            )
                        };
                        self.fail_task_if_current(epoch, &reason).await;
                        return Ok(());
                    }
                    continue;
                }
                if let (Some(tracer), Some(req_body)) =
                    (self.tracer.as_ref(), trace_req_body.clone())
                {
                    tracer.record_cua_turn(CuaTurnTraceRecord {
                        unix_ms: turn_started_unix_ms,
                        task_id,
                        turn_index,
                        subgoal: current_subgoal.clone(),
                        is_verification,
                        endpoint_url: self.cua.endpoint_url().to_owned(),
                        frame: cua_frame.clone(),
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
                if !commands_sent {
                    let mut st = self.state.lock().await;
                    if st.generation_epoch != epoch {
                        return Ok(());
                    }
                    // Silence before any command is not success. A spoken request may still be
                    // unfinished, so those keep the behaviour below.
                    if !st.current_task.as_ref().is_some_and(|t| t.voice_triggered) {
                        if consecutive_empty_turns >= 3 {
                            drop(st);
                            self.fail_task_if_current(
                                epoch,
                                "the model did not run any command for this goal",
                            )
                            .await;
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
                }
                if consecutive_empty_turns >= 2 {
                    match self
                        .advance_subgoal_or_wait_utterance(
                            epoch,
                            &cua_frame,
                            user_prompt,
                            data_url,
                            &cancel,
                        )
                        .await
                    {
                        SubGoalTransition::NextSubGoalReady => {
                            consecutive_empty_turns = 0;
                            consecutive_parse_error_turns = 0;
                            subgoal_turn_count = 0;
                            asked_to_confirm_finish = false;
                            continue;
                        }
                        SubGoalTransition::AllDone => {
                            self.complete_task_if_current(epoch).await?;
                            return Ok(());
                        }
                        SubGoalTransition::Aborted => return Ok(()),
                    }
                }
                continue;
            }
            consecutive_empty_turns = 0;
            consecutive_parse_error_turns = 0;
            subgoal_turn_count += 1;

            let mut outcome_desc =
                format_execution_outcome(&summary.results, summary.had_stale_context);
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
                    frame: cua_frame.clone(),
                    current_data_url: data_url.clone(),
                    request_body: req_body,
                    status: "completed".to_owned(),
                    raw_response_content: raw_content.clone(),
                    telemetry: Some(telemetry.clone()),
                    client_execution_outcome: outcome_desc.clone(),
                    peer_errors: turn_peer_errors,
                });
            }
            let (turn_has_annotations, turn_note_lines) =
                inspect_og_annotations_and_notes(&raw_content);
            // Causal Post-Execution NTP Fence:
            // Compute the Mac NTP timestamp when execution ACTUALLY finished on the client
            // (`server_unix_ms + mac_ntp_offset_ms + render_margin_ms`), so Turn k+1 NEVER
            // consumes pre-completion H.264 frames still in flight in the WebRTC pipeline.
            let latest_frame_ntp = self
                .handle
                .latest_frame_unfiltered()
                .map(|f| f.capture_ntp_ms)
                .unwrap_or(cua_frame.capture_ntp_ms);
            let render_margin_ms = post_action_render_margin_ms(&raw_content);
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
                    if turn_has_annotations {
                        task.emitted_custom_annotations = true;
                    }
                    for nl in turn_note_lines {
                        if !task.extracted_note_lines.contains(&nl) {
                            task.extracted_note_lines.push(nl);
                        }
                    }
                    task.last_turn_ntp_ms = Some(post_exec_ntp_ms);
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

            // Issue 2a (#110 fix): When a voice-triggered task completes an action turn while the
            // user is STILL mid-utterance (`!utterance_settled`) and no `Append` sub-goal has been
            // enqueued yet, park cleanly until either the next `Append` clause arrives (so we skip
            // intermediate verification and run the next clause directly!) or the utterance settles
            // (eliminating back-to-back mid-speech verification bursts and DashScope HTTP 429 load).
            if !is_verification
                && !self.park_if_voice_utterance_still_ongoing(epoch, &cancel).await
            {
                return Ok(());
            }
        }

        self.fail_task_if_current(
            epoch,
            &format!("reached maximum visual turn budget ({max_turns})"),
        )
        .await;
        Ok(())
    }

    async fn park_if_voice_utterance_still_ongoing(
        &self,
        epoch: u64,
        cancel: &CancellationToken,
    ) -> bool {
        const MAX_MID_UTTERANCE_PARK: Duration = Duration::from_secs(6);
        let park_started = Instant::now();
        let deadline = tokio::time::Instant::now() + MAX_MID_UTTERANCE_PARK;
        let mut logged_park = false;

        loop {
            if cancel.is_cancelled() {
                return false;
            }
            let notified = self.subgoal_notify.notified();
            let should_park = {
                let st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return false;
                }
                let Some(task) = st.current_task.as_ref() else {
                    return false;
                };
                if task.lifecycle != TrackedTaskLifecycle::Executing {
                    return false;
                }
                task.voice_triggered
                    && task.pending_subgoals.is_empty()
                    && (st.user_currently_speaking
                        || !st.utterance_settled
                        || st.omni_tool_in_flight)
            };

            if !should_park || tokio::time::Instant::now() >= deadline {
                if logged_park {
                    let has_queued = {
                        let st = self.state.lock().await;
                        st.current_task
                            .as_ref()
                            .is_some_and(|t| !t.pending_subgoals.is_empty())
                    };
                    info!(
                        stage = "cua_resumed_after_mid_utterance_park",
                        unix_ms = unix_now_ms(),
                        session_id = %self.session_id,
                        parked_ms = round2(park_started.elapsed().as_secs_f64() * 1000.0),
                        has_queued_subgoals = has_queued,
                        "resuming CUA loop after ongoing voice utterance advanced or settled"
                    );
                }
                return true;
            }

            if !logged_park {
                logged_park = true;
                info!(
                    stage = "cua_parked_for_ongoing_utterance",
                    unix_ms = unix_now_ms(),
                    session_id = %self.session_id,
                    "parking intermediate verification while user continues speaking next clause"
                );
            }

            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return false,
                _ = notified => {}
                _ = tokio::time::sleep(rem) => break,
            }
        }
        true
    }

    /// Called when the current sub-goal emits `finish` (`0` mutating commands):
    /// - If queued `Append` sub-goals are waiting, coalesces them into a single batch and returns
    ///   `NextSubGoalReady` immediately (`0.0 ms` initial frame grab on the already-settled screen!).
    /// - If the user is still dictating mid-utterance (`user_currently_speaking || !utterance_settled || omni_tool_in_flight`),
    ///   waits silently without premature `Tina` TTS until either the next clause arrives or the
    ///   utterance settles!
    async fn advance_subgoal_or_wait_utterance(
        &self,
        epoch: u64,
        verified_frame: &CuaFrameInput,
        verified_prompt: String,
        verified_data_url: String,
        cancel: &CancellationToken,
    ) -> SubGoalTransition {
        let mut maybe_verify_inputs = Some((verified_prompt, verified_data_url));
        let wait_deadline = tokio::time::Instant::now() + MAX_MULTI_CLAUSE_IDLE_WAIT;

        loop {
            if cancel.is_cancelled() {
                return SubGoalTransition::Aborted;
            }

            // Prepare notification subscription BEFORE locking state to prevent lost wakeups!
            let notified = self.subgoal_notify.notified();

            let should_wait = {
                let mut st = self.state.lock().await;
                if st.generation_epoch != epoch {
                    return SubGoalTransition::Aborted;
                }
                let utterance_pending = st.user_currently_speaking
                    || !st.utterance_settled
                    || st.omni_tool_in_flight;
                let (has_pending, voice_triggered) = {
                    let Some(task) = st.current_task.as_ref() else {
                        return SubGoalTransition::Aborted;
                    };
                    if task.lifecycle != TrackedTaskLifecycle::Executing {
                        return SubGoalTransition::Aborted;
                    }
                    (!task.pending_subgoals.is_empty(), task.voice_triggered)
                };

                if has_pending {
                    let coalesced = {
                        let task = st.current_task.as_mut().unwrap();
                        let coalesced = drain_and_coalesce_subgoals(&mut task.pending_subgoals);
                        info!(
                            stage = "cua_subgoal_dequeued",
                            unix_ms = unix_now_ms(),
                            session_id = %self.session_id,
                            task_id = task.task_id,
                            coalesced_subgoal = %coalesced.goal,
                            "advancing warm CUA loop to coalesced appended sub-goal"
                        );
                        task.active_call_id = Some(coalesced.call_id.clone());
                        task.active_subgoal = coalesced.goal.clone();
                        task.commands_sent = false;
                        task.last_turn_ntp_ms = None;
                        coalesced
                    };
                    if let Some(history) = st.cua_history.as_mut() {
                        if let Some((vp, vu)) = maybe_verify_inputs.take() {
                            history.record_completed_turn(
                                verified_frame,
                                vp,
                                vu,
                                "finish".to_owned(),
                                "subgoal verified".to_owned(),
                            );
                        }
                        history.advance_to_subgoal(
                            coalesced.goal,
                            coalesced.completion_criteria,
                            coalesced.exact_text,
                            coalesced.authoritative_transcript,
                        );
                    }
                    return SubGoalTransition::NextSubGoalReady;
                }

                voice_triggered && utterance_pending
            };

            if !should_wait || tokio::time::Instant::now() >= wait_deadline {
                return SubGoalTransition::AllDone;
            }

            let rem = wait_deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return SubGoalTransition::Aborted,
                _ = notified => {}
                _ = tokio::time::sleep(rem) => return SubGoalTransition::AllDone,
            }
        }
    }

    async fn complete_task_if_current(&self, epoch: u64) -> Result<()> {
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
                task.task_id,
                task.title.clone(),
                task.full_goal.clone(),
                task.trailing_readout_note.clone(),
                task.origin_event_id.clone(),
                task.voice_triggered,
                task.extracted_note_lines.clone(),
            ))
        };

        if let Some((
            task_id,
            task_title,
            full_goal,
            readout_note,
            origin_event_id,
            voice_triggered,
            extracted_notes,
        )) = completed_info
        {
            let _ = self
                .handle
                .finish_task(task_id, origin_event_id.clone())
                .await?;
            let _ = self
                .handle
                .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                .await;
            self.omni().notify_task_lifecycle_reset();

            let note_body = if !extracted_notes.is_empty() {
                format!(
                    "- **Task**: {full_goal}\n- **Status**: Completed\n\n## On-Screen Notes\n{}",
                    extracted_notes
                        .iter()
                        .map(|l| format!("- {l}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                )
            } else {
                format!("- **Task**: {full_goal}\n- **Status**: Completed")
            };
            self.persist_markdown_note(
                &format!("note-task-{task_id}"),
                Some(task_id),
                &task_title,
                &note_body,
                origin_event_id,
            )
            .await;

            info!(
                stage = "cua_task_completed",
                unix_ms = unix_now_ms(),
                session_id = %self.session_id,
                task_id,
                goal = %full_goal,
                voice_triggered,
                "UI task completed cleanly"
            );

            if voice_triggered || self.omni().audio_chunks_sent() > 0 {
                // Push the latest post-verification screenshot (e.g. Calculator showing `5,754` or
                // Ticket `#SD-2048` showing `✓ 已提交`) right before requesting Tina's spoken summary!
                if let Some(latest) = self.handle.latest_frame_unfiltered() {
                    self.maybe_offer_omni_thumbnail(&latest, true).await;
                }
                let announcement = if readout_note.is_some()
                    || full_goal.contains("计算")
                    || full_goal.contains("结果")
                {
                    format!(
                        "Task completed: {full_goal}. Inspect the latest screen image and state the exact computed result shown on screen concisely."
                    )
                } else {
                    format!("Task completed: {full_goal}")
                };
                self.omni().announce_system_update(announcement);
            }
        }
        Ok(())
    }

    /// Commands already sent stay live on the client after a turn fails, so cancel unfinished
    /// typing and release any held key or button.
    async fn clean_up_failed_turn(&self) {
        // Spawned because cancelling a send midway would skip a batch number and lose the
        // release. The limit applies only to waiting for the cleanup.
        let handle = self.handle.clone();
        let cleanup = tokio::spawn(async move { handle.abort_in_flight().await });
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

    async fn fail_task_if_current(&self, epoch: u64, reason: &str) {
        let failed_info = {
            let mut st = self.state.lock().await;
            if st.generation_epoch != epoch {
                return;
            }
            st.active_run = None;
            let Some(task) = st.current_task.as_mut() else {
                return;
            };
            task.lifecycle = TrackedTaskLifecycle::Failed;
            Some((task.task_id, task.full_goal.clone(), task.voice_triggered))
        };

        if let Some((task_id, goal, voice_triggered)) = failed_info {
            let _ = self
                .handle
                .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                .await;
            let _ = self.handle.finish_task(task_id, None).await;
            let _ = self
                .handle
                .send_error(reason, Some("cua_execution_error"), None)
                .await;
            self.omni().notify_task_lifecycle_reset();
            warn!(session_id = %self.session_id, task_id, %reason, "UI task halted");
            if voice_triggered || self.omni().audio_chunks_sent() > 0 {
                if let Some(latest) = self.handle.latest_frame_unfiltered() {
                    self.maybe_offer_omni_thumbnail(&latest, true).await;
                }
                self.omni().announce_system_update(format!(
                    "Task '{goal}' stopped because of an error: {reason}. Inspect the current screen honestly and do not assume any unseen window opened."
                ));
            }
        }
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

    async fn maybe_offer_omni_thumbnail(&self, frame: &DecodedVideoFrame, force_on_speech: bool) {
        if matches!(
            self.config.voice_protocol,
            VoiceProtocol::None | VoiceProtocol::LocalSpeech
        ) {
            return;
        }
        let should_encode = {
            let mut st = self.state.lock().await;
            if st.last_omni_thumb_ntp_ms == Some(frame.capture_ntp_ms) && !force_on_speech {
                false
            } else if force_on_speech {
                st.last_omni_thumb_at = Some(Instant::now());
                st.last_omni_thumb_ntp_ms = Some(frame.capture_ntp_ms);
                true
            } else {
                let elapsed_ok = match st.last_omni_thumb_at {
                    None => true,
                    Some(prev) => {
                        prev.elapsed() >= Duration::from_millis(self.config.omni_image_interval_ms)
                    }
                };
                if elapsed_ok {
                    st.last_omni_thumb_at = Some(Instant::now());
                    st.last_omni_thumb_ntp_ms = Some(frame.capture_ntp_ms);
                    true
                } else {
                    false
                }
            }
        };

        if should_encode {
            if let Ok(jpeg) =
                frame.encode_jpeg_scaled(OMNI_THUMBNAIL_MAX_WIDTH, OMNI_THUMBNAIL_QUALITY)
            {
                if force_on_speech {
                    self.omni().push_screen_jpeg_on_speech(jpeg);
                } else {
                    self.omni().push_screen_jpeg(jpeg);
                }
            }
        }
    }

    async fn handle_omni_event(self: &Arc<Self>, event: OmniControlEvent) -> Result<()> {
        match event {
            OmniControlEvent::SessionReady { session_id } => {
                debug!(
                    skydive_session = %self.session_id,
                    omni_session = %session_id,
                    "Qwen-Omni Realtime session established"
                );
            }
            OmniControlEvent::SpeechStarted { .. } => {
                // Always flush any playing Tina TTS voiceover immediately on user speech
                // (both Bridge speaker sidecar and WebRTC Opus playout queue).
                if let Some(sidecar) = self.tts_sidecar.as_ref() {
                    sidecar.on_tts_flush();
                }
                self.handle.clear_tts_queue();

                let (continuing_multi_clause, preempt_typed_task) = {
                    let mut st = self.state.lock().await;
                    if st.utterance_settled {
                        st.utterance_epoch += 1;
                    }
                    st.user_currently_speaking = true;
                    st.utterance_settled = false;
                    let continuing = st.current_task.as_ref().is_some_and(|t| {
                        t.voice_triggered && t.lifecycle == TrackedTaskLifecycle::Executing
                    });
                    let preempt_typed = st.current_task.as_ref().is_some_and(|t| {
                        !t.voice_triggered && t.lifecycle == TrackedTaskLifecycle::Executing
                    });
                    (continuing, preempt_typed)
                };

                if continuing_multi_clause {
                    info!(
                        stage = "mid_utterance_speech_continued",
                        unix_ms = unix_now_ms(),
                        session_id = %self.session_id,
                        "continuing active voice CUA execution in parallel with ongoing user speech"
                    );
                } else if preempt_typed_task {
                    self.preempt_immediately(
                        PreemptReason::SpeechBargeInOnTypedTask,
                        false,
                        Some(TrackedTaskLifecycle::PausedForBargeIn),
                    )
                    .await;
                }

                if let Some(latest) = self.handle.latest_frame_unfiltered() {
                    self.maybe_offer_omni_thumbnail(&latest, true).await;
                }
            }
            OmniControlEvent::SpeechStopped { .. } => {
                let mut st = self.state.lock().await;
                st.user_currently_speaking = false;
                drop(st);
                self.subgoal_notify.notify_waiters();
            }
            OmniControlEvent::UserTranscriptCompleted { transcript, .. } => {
                debug!(
                    session_id = %self.session_id,
                    transcript = %transcript,
                    "Qwen-Omni user speech transcript completed"
                );
            }
            OmniControlEvent::SpokenInstruction { text } => {
                if crate::local_speech::is_stop_instruction(&text) {
                    self.cancel_current_task().await;
                    return Ok(());
                }
                self.preempt_immediately(PreemptReason::VoiceControlIntent, false, None)
                    .await;
                self.start_or_replace_cua_task(
                    None,
                    text,
                    None,
                    Vec::new(),
                    None,
                    TaskSource::Typed,
                    false,
                    None,
                    None,
                )
                .await?;
            }
            OmniControlEvent::ToolCallStarted { call_id, name } => {
                {
                    let mut st = self.state.lock().await;
                    st.omni_tool_in_flight = true;
                }
                debug!(
                    session_id = %self.session_id,
                    %call_id,
                    %name,
                    has_fresh_frame = self.handle.latest_frame().is_some(),
                    "pre-warmed frame slot on Qwen-Omni ToolCallStarted"
                );
            }
            OmniControlEvent::UiTaskControl(call) => {
                self.apply_voice_task_control(call).await?;
            }
            OmniControlEvent::ScreenNoteControl(call) => {
                self.apply_screen_note_control(call).await?;
            }
            OmniControlEvent::ToolCallCompleted { call_id, args, .. } => {
                let mut st = self.state.lock().await;
                st.omni_tool_in_flight = false;
                let OrchestratorState {
                    current_task,
                    cua_history,
                    ..
                } = &mut *st;
                if let (Some(task), Some(final_args)) = (current_task.as_mut(), args) {
                    enrich_subgoal_metadata(task, cua_history.as_mut(), &call_id, final_args);
                }
                drop(st);
                self.subgoal_notify.notify_waiters();
            }
            OmniControlEvent::TrailingReadoutRequested { note } => {
                let mut st = self.state.lock().await;
                if let Some(task) = st.current_task.as_mut() {
                    task.trailing_readout_note = Some(note);
                }
            }
            OmniControlEvent::UtteranceSettled => {
                {
                    let mut st = self.state.lock().await;
                    st.user_currently_speaking = false;
                    st.utterance_settled = true;
                    st.omni_tool_in_flight = false;
                }
                self.subgoal_notify.notify_waiters();
            }
            OmniControlEvent::AssistantTranscriptDone { transcript } => {
                debug!(
                    session_id = %self.session_id,
                    transcript = %transcript,
                    "Qwen-Omni Tina voice transcript done"
                );
                let _ = self
                    .handle
                    .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                    .await;
                self.maybe_display_spoken_reply_as_screen_note(&transcript)
                    .await;
            }
            OmniControlEvent::ResponseDone => {
                let mut st = self.state.lock().await;
                st.omni_tool_in_flight = false;
                drop(st);
                self.subgoal_notify.notify_waiters();
            }
            OmniControlEvent::Warning { message } => {
                warn!(session_id = %self.session_id, %message, "Qwen-Omni warning");
            }
        }
        Ok(())
    }

    async fn apply_voice_task_control(self: &Arc<Self>, call: UiTaskControlCall) -> Result<()> {
        info!(
            stage = "voice_task_control_dispatch",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            call_id = %call.call_id,
            intent = call.args.intent.as_str(),
            early_from_delta = call.early_from_delta,
            goal = ?call.args.goal,
            speech_stopped_to_tool_ms = ?call.speech_stopped_to_tool_ms,
            "dispatching Qwen-Omni ui_task_control"
        );

        match call.args.intent {
            UiTaskIntent::Append | UiTaskIntent::Start | UiTaskIntent::Replace => {
                let (has_active_voice_task, is_same_utterance) = {
                    let st = self.state.lock().await;
                    match st.current_task.as_ref() {
                        Some(t)
                            if t.voice_triggered && t.lifecycle == TrackedTaskLifecycle::Executing =>
                        {
                            (true, st.utterance_epoch == t.origin_utterance_epoch)
                        }
                        _ => (false, false),
                    }
                };
                let is_correction = is_correction_or_override_speech(&call.authoritative_transcript)
                    || call
                        .args
                        .goal
                        .as_deref()
                        .is_some_and(is_correction_or_override_speech);
                let is_continuation =
                    is_explicit_continuation_speech(&call.authoritative_transcript);

                // Seamless multi-clause pipelining ONLY when continuing clauses of the SAME
                // ongoing utterance (`is_same_utterance`) or explicitly continuing ("然后/接着/继续/一直")
                // without correction words. Any new standalone voice command or correction ("点歪了/不对/换")
                // IMMEDIATELY preempts the active DeepSeek CUA turn (`< 50 µs` + `computer.stop`)!
                let should_append_without_preempt = has_active_voice_task
                    && call.args.intent != UiTaskIntent::Replace
                    && !is_correction
                    && (is_same_utterance || is_continuation);

                if should_append_without_preempt
                    && self.try_append_subgoal_to_active_task(&call).await?
                {
                    return Ok(());
                }

                self.preempt_immediately(PreemptReason::VoiceControlIntent, true, None)
                    .await;
                let goal = call
                    .args
                    .goal
                    .filter(|g| !g.trim().is_empty())
                    .unwrap_or_else(|| call.authoritative_transcript.clone());
                self.start_or_replace_cua_task(
                    Some(call.call_id),
                    goal,
                    call.args.completion_criteria,
                    call.args.exact_text,
                    Some(call.authoritative_transcript),
                    TaskSource::SpokenSummary,
                    true,
                    None,
                    None,
                )
                .await?;
            }
            UiTaskIntent::Pause => {
                self.preempt_immediately(
                    PreemptReason::VoiceControlIntent,
                    false,
                    Some(TrackedTaskLifecycle::PausedExplicit),
                )
                .await;
                let _ = self
                    .handle
                    .update_cursor_label(HUD_STATUS_LABEL_ID, Some("Paused"))
                    .await;
                let title = self
                    .state
                    .lock()
                    .await
                    .current_task
                    .as_ref()
                    .map(|t| t.title.clone());
                if let Some(t) = title {
                    self.omni()
                        .announce_system_update(format!("Paused task: {t}"));
                }
            }
            UiTaskIntent::Resume => {
                let resumed = self.resume_paused_cua_task(false).await?;
                if !resumed {
                    self.omni()
                        .announce_system_update("There is no paused task to resume.");
                }
            }
            UiTaskIntent::Cancel => {
                self.cancel_current_task().await;
            }
            UiTaskIntent::Status => {
                let status_summary = {
                    let st = self.state.lock().await;
                    match st.current_task.as_ref() {
                        Some(t) => format!(
                            "Current task '{}' is {:?} on turn {}.",
                            t.title,
                            t.lifecycle,
                            st.cua_history
                                .as_ref()
                                .map(|h| h.next_turn_index().saturating_sub(1))
                                .unwrap_or(0)
                        ),
                        None => "No UI task is currently active.".to_owned(),
                    }
                };
                self.omni().announce_system_update(status_summary);
                if call.args.resume_policy == Some(UiResumePolicy::ResumeAfterReply) {
                    let _ = self.resume_paused_cua_task(true).await?;
                }
            }
            UiTaskIntent::ContinueUnrelated => {
                let _ = self.resume_paused_cua_task(true).await?;
            }
        }
        Ok(())
    }

    async fn cancel_current_task(&self) {
        self.preempt_immediately(
            PreemptReason::VoiceControlIntent,
            false,
            Some(TrackedTaskLifecycle::Cancelled),
        )
        .await;
        let task_to_close = {
            let mut st = self.state.lock().await;
            st.current_task.as_mut().map(|t| {
                t.lifecycle = TrackedTaskLifecycle::Cancelled;
                (t.task_id, t.title.clone())
            })
        };
        self.omni().notify_task_lifecycle_reset();
        let _ = self
            .handle
            .update_cursor_label(HUD_STATUS_LABEL_ID, None)
            .await;
        if let Some((task_id, title)) = task_to_close {
            let _ = self.handle.finish_task(task_id, None).await;
            self.omni()
                .announce_system_update(format!("Cancelled task: {title}"));
        } else {
            self.omni()
                .announce_system_update("Cancelled; no active UI task was running.");
        }
    }

    async fn handle_client_event_arc(self: &Arc<Self>, event: ClientEvent) -> Result<()> {
        match event {
            ClientEvent::SessionReady => {
                let bootstrap_prompt = {
                    let mut st = self.state.lock().await;
                    st.session_ready = true;
                    st.pending_bootstrap_prompt.take()
                };
                if let Some((text, submission_id)) = bootstrap_prompt {
                    self.start_or_replace_cua_task(
                        None,
                        text,
                        None,
                        Vec::new(),
                        None,
                        TaskSource::Typed,
                        false,
                        submission_id,
                        None,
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
                self.preempt_immediately(PreemptReason::NewTypedPrompt, false, None)
                    .await;
                self.start_or_replace_cua_task(
                    None,
                    text,
                    None,
                    Vec::new(),
                    None,
                    TaskSource::Typed,
                    false,
                    submission_id,
                    Some(event_id),
                )
                .await?;
            }
            ClientEvent::AudioPcm16kMono { samples } => {
                if self.omni().audio_chunks_sent() == 0 {
                    if let Some(latest) = self.handle.latest_frame_unfiltered() {
                        self.maybe_offer_omni_thumbnail(&latest, false).await;
                    }
                }
                self.omni().push_audio_pcm16k_mono(&samples);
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
                self.maybe_offer_omni_thumbnail(&frame, false).await;
            }
            ClientEvent::CommandResults { results, .. } => {
                if results.iter().any(|r| r.status == "interrupted") {
                    let _ = self.handle.mark_nack_fence();
                    let _ = self.handle.abort_in_flight().await;
                }
            }
            ClientEvent::InputNack { .. } => {
                // Real macOS `Skydive.app` emits `computer.input.nack` continuously at ~30 Hz on
                // any physical HID event — including the `Return` key release or Submit click
                // ~3 ms AFTER `input.text.append`, and minor trackpad movement while waiting for
                // the first H.264 frame or DeepSeek-V4.1 TTFT.
                // Only preempt the active CUA turn when an unfinalized 3-phase `op: "begin"`
                // (`LiveTyping`) command is currently streaming on the wire; otherwise advance the
                // `+51 ms` `ClientPictureFence` and let the active turn sample/retry on fresh frames!
                if self.handle.has_in_flight_begins().await {
                    let was_running = self
                        .preempt_immediately(
                            PreemptReason::InputNack,
                            true,
                            Some(TrackedTaskLifecycle::PausedExplicit),
                        )
                        .await;
                    if was_running {
                        let _ = self
                            .handle
                            .update_cursor_label(HUD_STATUS_LABEL_ID, None)
                            .await;
                    }
                } else {
                    let fence_ntp = self.handle.mark_nack_fence();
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
                    Some(TrackedTaskLifecycle::PausedForBargeIn),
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
                    %code,
                    ?command_id,
                    ?message,
                    "Skydive client reported protocol rejection notice"
                );
                let detail = match (&command_id, &message) {
                    (Some(cid), Some(msg)) => format!("{code} ({cid}): {msg}"),
                    (None, Some(msg)) => format!("{code}: {msg}"),
                    (Some(cid), None) => format!("{code} ({cid})"),
                    (None, None) => code,
                };
                let mut st = self.state.lock().await;
                if st.turn_peer_errors.len() < 8 && !st.turn_peer_errors.contains(&detail) {
                    st.turn_peer_errors.push(detail);
                }
            }
        }
        Ok(())
    }

    async fn apply_screen_note_control(
        self: &Arc<Self>,
        call: ScreenNoteControlCall,
    ) -> Result<()> {
        info!(
            stage = "screen_note_control_dispatch",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            call_id = %call.call_id,
            action = ?call.args.action,
            title = ?call.args.title,
            "dispatching Qwen-Omni screen_note_control"
        );

        match call.args.action {
            ScreenNoteAction::ClearAnnotations => {
                {
                    let mut st = self.state.lock().await;
                    st.has_auto_screen_note = false;
                }
                let _ = self.handle.clear_annotations(None).await;
                self.omni()
                    .announce_system_update("Cleared all on-screen notes and annotations.");
            }
            ScreenNoteAction::SaveNote | ScreenNoteAction::PrintNote => {
                let raw_body = call
                    .args
                    .content
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| call.authoritative_transcript.clone());
                let title = call
                    .args
                    .title
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "Skydive Note".to_owned());

                let (note_seq, owner_task_id) = {
                    let mut st = self.state.lock().await;
                    st.note_counter += 1;
                    let owner = st.current_task.as_ref().map(|t| t.task_id);
                    (st.note_counter, owner)
                };
                let file_id = format!("note-{note_seq}");

                if call.args.action == ScreenNoteAction::PrintNote {
                    let anchor = self.default_note_anchor(call.args.x, call.args.y);
                    let wrapped = wrap_screen_note_text(&title, &raw_body, 36);
                    let bg_color = call.args.color.as_deref().unwrap_or("#1D4ED8");
                    let _ = self
                        .handle
                        .print_screen_note(
                            anchor,
                            &wrapped,
                            Some(bg_color),
                            None,
                            Some(self.default_text1_size),
                            None,
                        )
                        .await;
                    let mut st = self.state.lock().await;
                    // User explicitly requested this note on screen -> keep it visible (`has_auto_screen_note = false`).
                    st.has_auto_screen_note = false;
                }

                self.persist_markdown_note(&file_id, owner_task_id, &title, &raw_body, None)
                    .await;
                self.omni()
                    .announce_system_update(format!("Displayed and saved note: {title}"));
            }
        }
        Ok(())
    }

    async fn maybe_display_spoken_reply_as_screen_note(&self, transcript: &str) {
        let trimmed = transcript.trim();
        if trimmed.is_empty() {
            return;
        }

        let (should_print, clear_prev, note_seq, owner_task_id, title) = {
            let mut st = self.state.lock().await;
            // Do not overlay an auto-note while CUA clicks are actively executing or if the
            // completed task already drew custom ink/text1 notes itself.
            if st.active_run.is_some() || st.user_currently_speaking {
                return;
            }
            if st
                .current_task
                .as_ref()
                .is_some_and(|t| t.emitted_custom_annotations)
            {
                return;
            }
            let clear_prev = st.has_auto_screen_note;
            st.has_auto_screen_note = true;
            st.note_counter += 1;
            let seq = st.note_counter;
            let (owner, title) = match st.current_task.as_ref() {
                Some(t) => (Some(t.task_id), t.title.clone()),
                None => (None, "Skydive Screen Answer".to_owned()),
            };
            (true, clear_prev, seq, owner, title)
        };

        if !should_print {
            return;
        }
        if clear_prev {
            let _ = self.handle.clear_annotations(None).await;
        }

        let anchor = self.default_note_anchor(None, None);
        let wrapped = wrap_screen_note_text("", trimmed, 36);
        if let Err(err) = self
            .handle
            .print_screen_note(
                anchor,
                &wrapped,
                Some("#1E3A8A"),
                None,
                Some(self.default_text1_size),
                None,
            )
            .await
        {
            debug!(%err, "failed printing automatic floating screen note");
        }

        let file_id = match owner_task_id {
            Some(tid) => format!("note-task-{tid}"),
            None => format!("note-qa-{note_seq}"),
        };
        self.persist_markdown_note(&file_id, owner_task_id, &title, trimmed, None)
            .await;
    }

    fn default_note_anchor(&self, explicit_x: Option<i32>, explicit_y: Option<i32>) -> Point {
        let (frame_w, frame_h) = self
            .handle
            .latest_frame_unfiltered()
            .map(|f| (f.width as i32, f.height as i32))
            .unwrap_or((1024, 576));
        let default_x = (frame_w - 380).max(48);
        let default_y = 88.min((frame_h - 80).max(48));
        Point {
            x: explicit_x.unwrap_or(default_x),
            y: explicit_y.unwrap_or(default_y),
        }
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SubGoalTransition {
    NextSubGoalReady,
    AllDone,
    Aborted,
}

fn drain_and_coalesce_subgoals(queue: &mut VecDeque<QueuedSubGoal>) -> QueuedSubGoal {
    let mut first = queue.pop_front().expect("non-empty subgoal queue");
    while let Some(next) = queue.pop_front() {
        first.call_id = next.call_id;
        if next.goal.contains(&first.goal) {
            first.goal = next.goal;
        } else if !first.goal.contains(&next.goal) {
            first.goal = format!("{}，然后 {}", first.goal, next.goal);
        }
        if let Some(nc) = next.completion_criteria {
            first.completion_criteria = match first.completion_criteria.take() {
                Some(prev) => Some(format!("{prev}; {nc}")),
                None => Some(nc),
            };
        }
        for lit in next.exact_text {
            if !lit.is_empty() && !first.exact_text.contains(&lit) {
                first.exact_text.push(lit);
            }
        }
        if let Some(ntr) = next.authoritative_transcript {
            first.authoritative_transcript = Some(ntr);
        }
    }
    first
}

fn enrich_subgoal_metadata(
    task: &mut TrackedTask,
    cua_history: Option<&mut CuaConversationHistory>,
    call_id: &str,
    final_args: UiTaskControlArgs,
) {
    if task.active_call_id.as_deref() == Some(call_id) {
        if let Some(history) = cua_history {
            history.enrich_pending_metadata(final_args.completion_criteria, final_args.exact_text);
        }
        return;
    }
    for queued in &mut task.pending_subgoals {
        if queued.call_id == call_id {
            if queued.completion_criteria.is_none() {
                queued.completion_criteria = final_args.completion_criteria;
            }
            for lit in final_args.exact_text {
                if !lit.is_empty() && !queued.exact_text.contains(&lit) {
                    queued.exact_text.push(lit);
                }
            }
            break;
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
        self.0.omni().shutdown();
        if let Some(tracer) = self.0.tracer.as_ref() {
            tracer.flush_and_close().await;
        }
        info!(session_id = %self.0.session_id, %reason, "Skydive agent session closed");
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

/// Shown to the model after a reply with no command, before any command has run.
const EMPTY_REPLY_NOTICE: &str = "your reply contained no command, so nothing happened. Reply with at least one command";

/// Shown to the model when it reports success before running any command.
const UNACTED_FINISH_NOTICE: &str = "finish not accepted yet: no command has been run for this goal. Look at the current screen again. If the goal still needs an action, do it now; output finish only if the screen already shows the finished result";

/// Shown to the model on the turn after a cut-off reply.
const REPLY_CUT_OFF_NOTICE: &str = "your reply was cut off before it was finished, so any unfinished last line was not run; check the screen, send shorter replies, and split long text across several turns";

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
struct ResilientOgDeltaFilter {
    sanitizer: AgentOgDeltaSanitizer,
    coord_space: ResolvedCoordSpace,
    frame_width: u32,
    frame_height: u32,
    current_line: String,
    live_typing_active: bool,
    held_modifier_open: bool,
    parse_errors: Vec<String>,
}

impl ResilientOgDeltaFilter {
    fn new(coord_space: ResolvedCoordSpace, frame_width: u32, frame_height: u32) -> Self {
        Self {
            sanitizer: AgentOgDeltaSanitizer::new(),
            coord_space,
            frame_width,
            frame_height,
            current_line: String::new(),
            live_typing_active: false,
            held_modifier_open: false,
            parse_errors: Vec::new(),
        }
    }

    fn push(&mut self, delta: &str) -> String {
        let cleaned = self.sanitizer.push(delta);
        if cleaned.is_empty() {
            return String::new();
        }
        let mut out = String::with_capacity(cleaned.len());
        self.push_cleaned(&cleaned, &mut out);
        out
    }

    fn finish(&mut self) -> String {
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
    fn discard_partial_line(&mut self) {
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

    fn take_parse_errors(&mut self) -> Vec<String> {
        std::mem::take(&mut self.parse_errors)
    }

    fn push_cleaned(&mut self, cleaned: &str, out: &mut String) {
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
                    if self.coord_space == ResolvedCoordSpace::Norm1000 {
                        raw_line = rescale_og_line_norm1000(
                            &raw_line,
                            self.frame_width,
                            self.frame_height,
                        );
                    }
                    match sky_bridge_protocol::compile_og_line(&raw_line) {
                        Ok(_) => {
                            let first_kw = raw_line
                                .trim()
                                .split_whitespace()
                                .next()
                                .unwrap_or("")
                                .to_ascii_lowercase();
                            if first_kw == "hold" {
                                self.held_modifier_open = true;
                            } else if first_kw == "release" {
                                self.held_modifier_open = false;
                            }
                            out.push_str(&raw_line);
                            out.push('\n');
                        }
                        Err(err) => {
                            let trimmed = raw_line.trim();
                            warn!(
                                raw_line = %trimmed,
                                %err,
                                "dropping malformed og line in agent server and recording feedback for next turn"
                            );
                            if self.parse_errors.len() < 6 {
                                self.parse_errors.push(format!(
                                    "ignored malformed og line {trimmed:?} ({err})"
                                ));
                            }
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

struct LiveOgStreamerSink<'a> {
    streamer: &'a mut OgTurnStreamer,
    pre_ttft_guard: Option<(Arc<AtomicBool>, CancellationToken)>,
    filter: ResilientOgDeltaFilter,
}

impl<'a> LiveOgStreamerSink<'a> {
    fn new(
        streamer: &'a mut OgTurnStreamer,
        pre_ttft_guard: Option<(Arc<AtomicBool>, CancellationToken)>,
        coord_space: ResolvedCoordSpace,
        frame_width: u32,
        frame_height: u32,
    ) -> Self {
        Self {
            streamer,
            pre_ttft_guard,
            filter: ResilientOgDeltaFilter::new(coord_space, frame_width, frame_height),
        }
    }

    async fn discard_partial_line(&mut self) -> Result<()> {
        self.filter.discard_partial_line();
        self.streamer.discard_partial_line().await
    }

    async fn flush(&mut self) -> Result<()> {
        let tail = self.filter.finish();
        if !tail.is_empty() {
            let _ = self.streamer.push_delta(&tail).await?;
        }
        Ok(())
    }

    fn take_parse_errors(&mut self) -> Vec<String> {
        self.filter.take_parse_errors()
    }
}

#[async_trait]
impl CuaDeltaSink for LiveOgStreamerSink<'_> {
    async fn on_delta(&mut self, delta: &str) -> Result<()> {
        if delta.is_empty() {
            return Ok(());
        }
        if let Some((armed, verify_cancel)) = &self.pre_ttft_guard {
            if !armed.swap(false, Ordering::AcqRel) && verify_cancel.is_cancelled() {
                return Ok(());
            }
        }
        let forwarded = self.filter.push(delta);
        if !forwarded.is_empty() {
            let _ = self.streamer.push_delta(&forwarded).await?;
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

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// Detect explicit user course-correction / interruption utterances ("点歪了", "不对", "换一个", etc.)
/// that MUST preempt an actively running GUI turn immediately even if Omni classified `intent = "append"`.
fn is_correction_or_override_speech(text: &str) -> bool {
    let lower = text.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    const CORRECTION_CUES: &[&str] = &[
        "点歪", "点错", "不对", "错了", "不是这个", "别点", "不要", "算了", "停一下", "停下",
        "换一个", "换成", "改成", "改为", "重新", "重来", "wrong", "wait", "stop", "instead",
        "not that",
    ];
    CORRECTION_CUES.iter().any(|cue| lower.contains(cue))
}

/// Detect explicit sequential continuation utterances ("然后...", "接着...", "继续...", "一直...")
/// spoken as a follow-up step to an ongoing GUI task.
fn is_explicit_continuation_speech(text: &str) -> bool {
    let trimmed = text.trim().to_ascii_lowercase();
    const CONTINUATION_PREFIXES: &[&str] = &[
        "然后", "接着", "随后", "顺便", "再把", "继续", "一直", "then ", "and then", "keep ",
        "continue",
    ];
    CONTINUATION_PREFIXES
        .iter()
        .any(|p| trimmed.starts_with(p))
}

fn wrap_screen_note_text(title: &str, body: &str, max_chars_per_line: usize) -> String {
    let limit = max_chars_per_line.max(16);
    let mut lines = Vec::new();
    let clean_title = title.trim();
    if !clean_title.is_empty() {
        lines.push(clean_title.to_owned());
    }
    for raw_line in body.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut current = String::new();
        let mut count = 0usize;
        for ch in trimmed.chars() {
            current.push(ch);
            count += 1;
            if count >= limit && (ch.is_whitespace() || matches!(ch, '，' | '。' | '；' | ',' | '.' | ';') || count >= limit + 4) {
                lines.push(current.trim().to_owned());
                current.clear();
                count = 0;
            }
        }
        if !current.trim().is_empty() {
            lines.push(current.trim().to_owned());
        }
    }
    lines.truncate(6);
    lines.join("\n")
}

fn inspect_og_annotations_and_notes(raw_content: &str) -> (bool, Vec<String>) {
    let mut has_annotations = false;
    let mut notes = Vec::new();
    for line in raw_content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let first_word = trimmed.split_whitespace().next().unwrap_or("");
        if matches!(
            first_word,
            "text1"
                | "note"
                | "bg"
                | "pen"
                | "pen2"
                | "pen3"
                | "pen4"
                | "pen5"
                | "pen6"
                | "pen7"
                | "eraser"
                | "erase"
                | "selection"
                | "label"
                | "platter"
                | "box"
                | "fill"
                | "rect"
                | "circle"
                | "arc"
                | "line"
                | "polyline"
                | "canvas"
        ) {
            has_annotations = true;
        }
        if matches!(first_word, "text1" | "note" | "label") {
            if let Some((_, text_part)) = trimmed.split_once(':') {
                let clean = text_part.trim();
                if !clean.is_empty() {
                    notes.push(clean.to_owned());
                }
            }
        }
    }
    (has_annotations, notes)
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
        160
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
    fn correction_and_continuation_speech_classifiers_distinguish_interrupt_vs_append() {
        assert!(is_correction_or_override_speech("点歪了。 创建一个新游戏。"));
        assert!(is_correction_or_override_speech("不对，打开 Safari"));
        assert!(!is_correction_or_override_speech("然后点击提交工单"));
        assert!(is_explicit_continuation_speech("然后点击提交工单"));
        assert!(is_explicit_continuation_speech("继续玩。"));
        assert!(!is_explicit_continuation_speech("打开 Chrome 浏览器"));
    }

    #[test]
    fn coalesces_multiple_queued_subgoals_preserving_literals_and_order() {
        let mut q = VecDeque::new();
        q.push_back(QueuedSubGoal {
            call_id: "c2".into(),
            goal: "在备注框输入 Skydive Virtual Screen OK".into(),
            completion_criteria: Some("备注框已填入文本".into()),
            exact_text: vec!["Skydive Virtual Screen OK".into()],
            authoritative_transcript: Some("在备注框输入 Skydive Virtual Screen OK".into()),
        });
        q.push_back(QueuedSubGoal {
            call_id: "c3".into(),
            goal: "点击提交工单".into(),
            completion_criteria: Some("工单已提交".into()),
            exact_text: Vec::new(),
            authoritative_transcript: Some("在备注框输入 Skydive Virtual Screen OK 然后点击提交工单".into()),
        });

        let merged = drain_and_coalesce_subgoals(&mut q);
        assert!(q.is_empty());
        assert_eq!(
            merged.goal,
            "在备注框输入 Skydive Virtual Screen OK，然后 点击提交工单"
        );
        assert_eq!(merged.exact_text, vec!["Skydive Virtual Screen OK"]);
        assert_eq!(
            merged.completion_criteria.as_deref(),
            Some("备注框已填入文本; 工单已提交")
        );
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

        let (has_ann, lines) = inspect_og_annotations_and_notes(
            "bg on #1D4ED8\ntext1 14 320,110:答案：137 × 42 = 5,754\ncircle 512,300,64 stroke #FF3B30 width 3\n",
        );
        assert!(has_ann);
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
    fn resilient_og_delta_filter_streams_live_typing_rescales_norm1000_and_releases_modifiers() {
        let mut f = ResilientOgDeltaFilter::new(ResolvedCoordSpace::Pixels, 1000, 600);

        assert_eq!(f.push("text"), "");
        assert_eq!(f.push(" "), "");
        assert_eq!(f.push("杭"), "text 杭");
        assert_eq!(f.push("州"), "州");
        assert_eq!(f.push("东站\n"), "东站\n");

        assert_eq!(
            f.push("press Return\nbogus_action 123\ntext\nhold command\nclick left\n"),
            "press Return\nhold command\nclick left\n"
        );
        assert_eq!(f.push("I finished typing the route."), "");
        // Unreleased `hold command` is automatically closed with `release\n` on finish()!
        assert_eq!(f.finish(), "release\n");

        let errs = f.take_parse_errors();
        assert_eq!(errs.len(), 2);
        assert!(errs[0].contains("bogus_action 123"));
        assert!(errs[1].contains("I finished typing the route."));

        // Norm1000 coordinate rescaling inside filter
        let mut nf = ResilientOgDeltaFilter::new(ResolvedCoordSpace::Norm1000, 1200, 800);
        assert_eq!(nf.push("move500,250\nclick left\n"), "move600,200\nclick left\n");
        assert_eq!(nf.finish(), "");
        assert!(nf.take_parse_errors().is_empty());
    }
}
