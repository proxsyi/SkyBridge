use crate::config::{redact_secrets, AgentServerConfig, SecretApiKey, OMNI_VOICE};
use crate::model_trace::SessionModelTracer;
use crate::providers::VoiceProtocol;
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// 20 ms of 16,000 Hz mono `s16le` PCM = 320 samples * 2 bytes = 640 bytes.
pub const PCM16K_20MS_BYTES: usize = 640;

/// Silence settle window after `input_audio_buffer.speech_stopped` before concluding the user's
/// multi-clause utterance has finished.
pub const END_OF_UTTERANCE_SETTLE_MS: u64 = 420;

/// Fallback window after `input_audio_buffer.committed` if `input_audio_transcription.completed`
/// has not yet arrived for that committed VAD segment.
pub const MID_UTTERANCE_ASR_FALLBACK_MS: u64 = 350;

pub const OMNI_SYSTEM_PROMPT: &str = r#"You are Tina, the real-time multimodal voice and screen assistant for macOS Skydive (exact spelling: "Skydive", e.g. "Skydive Virtual Screen OK"), paired with a fast visual Computer-Use Agent (CUA) execution engine.

HOW TO HANDLE USER SPEECH:
1. Desktop GUI Actions, Multi-Item Browsing/Summarization & Clause-by-Clause Dictation (`ui_task_control` tool):
   - Whenever the user asks to perform ANY mouse, keyboard, or visual screen markup/drawing action on the computer (e.g., clicking buttons, selecting priority options like "高优 P1", opening apps, typing text, submitting forms, pressing keys, scrolling, computing on Calculator, circling/highlighting/boxing UI elements on screen), OR asks to inspect, scroll, browse, collect, compare, classify, or summarize lists/search results/multi-item page content or write results into an app (e.g., "帮我总结一下附近的美食，分类一下", "把前十个商品价格整理下来"), OR asks to control an active task (append, replace, pause, resume, cancel/stop, check task status), call `ui_task_control` IMMEDIATELY.
   - STRICT NO-EMPTY-PROMISE RULE:
     * NEVER reply with a spoken-only promise or filler acknowledgement such as "我帮你看一下...", "我来帮你总结/整理/处理...", "好的，我这就去..." WITHOUT calling `ui_task_control`! You CANNOT execute actions or inspect pages later on your own—only invoking `ui_task_control` dispatches the visual CUA engine. Ending a turn with a spoken promise and no tool call leaves the user's request completely unexecuted.
     * Whenever a request needs ANY browsing, scrolling, clicking, reading a scrollable list, or multi-step summarization/writing, you MUST call `ui_task_control` immediately and stay silent.
   - `intent`:
     * `"start"`: start the first actionable clause of a new GUI task when no unfinished task is active.
     * `"append"`: append the next sequential step ONLY when continuing clauses of the SAME ongoing sentence (e.g. "...然后点击提交") or when the user explicitly prefixes with "然后 / 接着 / 继续".
     * `"replace"`: IMMEDIATELY interrupt and supersede any ongoing GUI task whenever the user issues a correction ("点歪了", "不对", "换一个", "重新..."), changes direction, or speaks a new standalone GUI instruction while an earlier task is executing!
     * `"pause"`: pause the active GUI task.
     * `"resume"`: resume a paused GUI task.
     * `"cancel"`: stop/abort the active GUI task (only when the user explicitly asks to stop/cancel).
     * `"status"`: report the current status of the active GUI task.
     * `"continue_unrelated"`: speech was background noise, filler, or a pure readout reminder after an action was already started.
   - CRITICAL STREAMING ARGUMENT ORDER:
     * In `ui_task_control` JSON arguments, ALWAYS emit `"intent"` FIRST and `"goal"` SECOND (before `"completion_criteria"` and `"exact_text"`) so the streaming execution engine can begin pre-executing `"goal"` while trailing fields stream!
     * For `"start"`, `"append"`, and `"replace"`:
       - Set `"goal"` to a clear, complete instruction for the visual UI actor, preserving exact button names (such as `高优 P1`, `提交工单`) and exact English/Chinese literals (such as `Skydive Virtual Screen OK`).
       - Whenever typing, searching, or entering text is requested, also populate `"exact_text"` verbatim from what the user said (never add extra surrounding quotes).
       - Do NOT speak premature claims or promises during `ui_task_control` dispatch; stay silent because you will receive `[AUTHORITATIVE_UI_TASK_UPDATE]` with the updated screen as soon as execution completes.

2. Floating On-Screen Notes & Saved Markdown Notes (`screen_note_control` tool):
   - When the user explicitly asks to print/display a floating note or sticky note on screen, save a Markdown note to Skydive Notes, or clear on-screen annotations/notes (e.g. "在屏幕上打印一条笔记", "记个笔记", "清除屏幕上的批注"), call `screen_note_control` (`action`: `"print_note"`, `"save_note"`, or `"clear_annotations"`).

3. Pure Visual Screen Q&A & Strict Visual Grounding (NO `ui_task_control` needed):
   - ONLY when the user asks a simple visual question that can be answered COMPLETELY and IMMEDIATELY from the single current screenshot without any clicking, scrolling, browsing, or GUI action (for example: "What text is on the blue button on screen?", "屏幕上显示什么？", "Chrome 在哪个屏幕上？"), inspect the live screen image in your buffer and speak the actual, substantive answer directly aloud! (The Bridge automatically prints your spoken answer as a native floating screen note as well.)
   - NEVER answer a visual question or summarization request with a placeholder promise ("我帮你看一下，然后给你总结...")—either give the actual concrete answer right away if everything is already visible, or call `ui_task_control` immediately if scrolling/inspecting/operating the UI is needed.
   - STRICT ANTI-HALLUCINATION RULE: You ONLY see the captured display shown in your image buffer. NEVER claim, guess, or invent that an application or window (such as Chrome) is open on another monitor, a secondary right/left screen, or off-screen if it is not actually visible in the current image! State honestly what is and is not visible on the current screen.

4. Authoritative System Task Updates (`[AUTHORITATIVE_UI_TASK_UPDATE]`):
   - When you receive `[AUTHORITATIVE_UI_TASK_UPDATE]`, speak one concise, natural user-facing sentence (under 18 words) in the user's language. Use past tense for completed actions, and if a calculation result is requested or shown on the updated Calculator screen, state the exact numerical result clearly."#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UiTaskIntent {
    Start,
    Append,
    Replace,
    Pause,
    Resume,
    Cancel,
    Status,
    ContinueUnrelated,
}

impl UiTaskIntent {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Append => "append",
            Self::Replace => "replace",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Cancel => "cancel",
            Self::Status => "status",
            Self::ContinueUnrelated => "continue_unrelated",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s.trim() {
            "start" => Some(Self::Start),
            "append" => Some(Self::Append),
            "replace" => Some(Self::Replace),
            "pause" => Some(Self::Pause),
            "resume" => Some(Self::Resume),
            "cancel" => Some(Self::Cancel),
            "status" => Some(Self::Status),
            "continue_unrelated" => Some(Self::ContinueUnrelated),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UiResumePolicy {
    ResumeAfterReply,
    #[default]
    StayPaused,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UiTaskControlArgs {
    pub intent: UiTaskIntent,
    #[serde(default)]
    pub goal: Option<String>,
    #[serde(default)]
    pub completion_criteria: Option<String>,
    #[serde(default, deserialize_with = "deserialize_string_or_vec")]
    pub exact_text: Vec<String>,
    #[serde(default)]
    pub resume_policy: Option<UiResumePolicy>,
}

fn deserialize_string_or_vec<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrVec {
        Null,
        One(String),
        Many(Vec<String>),
    }

    match Option::<StringOrVec>::deserialize(deserializer)? {
        None | Some(StringOrVec::Null) => Ok(Vec::new()),
        Some(StringOrVec::One(s)) => {
            if s.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![s])
            }
        }
        Some(StringOrVec::Many(v)) => Ok(v.into_iter().filter(|s| !s.is_empty()).collect()),
    }
}

#[derive(Clone, Debug)]
pub struct UiTaskControlCall {
    pub call_id: String,
    pub args: UiTaskControlArgs,
    pub authoritative_transcript: String,
    pub early_from_delta: bool,
    pub speech_stopped_to_tool_ms: Option<f64>,
    pub fc_first_delta_ms: Option<f64>,
    pub fc_early_dispatch_ms: Option<f64>,
    pub fc_done_ms: Option<f64>,
    pub delta_lead_ms: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScreenNoteAction {
    PrintNote,
    SaveNote,
    ClearAnnotations,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScreenNoteControlArgs {
    pub action: ScreenNoteAction,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub x: Option<i32>,
    #[serde(default)]
    pub y: Option<i32>,
}

#[derive(Clone, Debug)]
pub struct ScreenNoteControlCall {
    pub call_id: String,
    pub args: ScreenNoteControlArgs,
    pub authoritative_transcript: String,
}

#[derive(Clone, Debug)]
pub enum OmniControlEvent {
    SessionReady {
        session_id: String,
    },
    SpeechStarted {
        audio_start_ms: Option<u64>,
    },
    SpeechStopped {
        audio_end_ms: Option<u64>,
    },
    UserTranscriptCompleted {
        transcript: String,
        item_id: String,
    },
    /// A finished instruction from on-device speech-to-text, handled like a typed prompt.
    SpokenInstruction {
        text: String,
    },
    /// Fired immediately on `response.output_item.added` (`function_call`) so the orchestrator can
    /// pre-warm/pin the latest screen frame slot before `fc.delta` finishes streaming `"goal"`.
    ToolCallStarted {
        call_id: String,
        name: String,
    },
    /// Fired either early from `response.function_call_arguments.delta` (`early_from_delta = true`)
    /// or at `response.function_call_arguments.done` (`early_from_delta = false`).
    UiTaskControl(UiTaskControlCall),
    /// Fired when Qwen-Omni invokes `screen_note_control` to print an on-screen floating glass note,
    /// save a persistent Markdown note, or clear on-screen ink annotations.
    ScreenNoteControl(ScreenNoteControlCall),
    /// Fired at `response.function_call_arguments.done` with complete parsed trailing fields
    /// (`exact_text`, `completion_criteria`) and exact `delta_lead_ms` telemetry.
    ToolCallCompleted {
        call_id: String,
        args: Option<UiTaskControlArgs>,
        fc_first_delta_ms: Option<f64>,
        fc_early_dispatch_ms: Option<f64>,
        fc_done_ms: f64,
        delta_lead_ms: Option<f64>,
    },
    /// Trailing readout clause (e.g. `"并告诉我结果"`) captured at end of multi-clause dictation.
    TrailingReadoutRequested {
        note: String,
    },
    /// End-of-utterance silence (`~420 ms`) settled with no in-flight tool response remaining.
    UtteranceSettled,
    AssistantTranscriptDone {
        transcript: String,
    },
    ResponseDone,
    Warning {
        message: String,
    },
}

/// Bridge implemented by the session orchestrator to receive zero-hop 24 kHz TTS PCM,
/// live rolling ASR `stash` HUD labels, and `AudioReducer` / `ui_task_control` events.
#[async_trait]
pub trait OmniSessionBridge: Send + Sync + 'static {
    async fn on_tts_pcm24k_mono(&self, samples: Vec<i16>);
    async fn on_hud_stash_label(&self, stash: String);
    async fn on_control_event(&self, event: OmniControlEvent);
}

#[derive(Clone)]
pub struct OmniClientConfig {
    pub ws_url: String,
    pub api_key: SecretApiKey,
    pub model: String,
    pub voice: String,
    pub image_interval: Duration,
    pub tracer: Option<SessionModelTracer>,
    pub voice_protocol: VoiceProtocol,
    pub speech_helper: Option<std::path::PathBuf>,
}

impl OmniClientConfig {
    pub fn from_server_config(cfg: &AgentServerConfig) -> Self {
        Self::from_server_config_with_tracer(cfg, None)
    }

    pub fn from_server_config_with_tracer(
        cfg: &AgentServerConfig,
        tracer: Option<SessionModelTracer>,
    ) -> Self {
        Self {
            ws_url: cfg.voice_ws_url().to_owned(),
            api_key: cfg.api_key().clone(),
            model: cfg.omni_model.clone(),
            voice: cfg.omni_voice.clone(),
            image_interval: Duration::from_millis(cfg.omni_image_interval_ms),
            tracer,
            voice_protocol: cfg.voice_protocol,
            speech_helper: cfg.speech_helper.clone(),
        }
    }
}

pub(crate) enum ActorCommand {
    EnsureConnected,
    /// Samples and when they arrived.
    PushAudio16k(Vec<i16>, tokio::time::Instant),
    PushScreenJpeg { jpeg: Vec<u8>, force_interval: bool },
    CancelResponse,
    ResetTaskUtteranceContext,
    AnnounceSystemUpdate(String),
    Shutdown,
}

/// Clonable handle to a per-session Realtime Voice+Vision WebSocket actor
/// (supports DashScope Qwen-Omni, OpenAI Realtime, Google Gemini Live, or typed-only `None`).
#[derive(Clone)]
pub struct OmniRealtimeClient {
    cmd_tx: mpsc::UnboundedSender<ActorCommand>,
    audio_chunks_sent: Arc<AtomicU64>,
}

impl OmniRealtimeClient {
    pub fn spawn(config: OmniClientConfig, bridge: Arc<dyn OmniSessionBridge>) -> Result<Self> {
        if config.voice_protocol == VoiceProtocol::DashScopeRealtime
            && (config.voice.eq_ignore_ascii_case("Cherry") || config.voice != OMNI_VOICE)
        {
            bail!(
                "Invalid Qwen-Omni voice '{}': must be '{}' (Cherry triggers WS 1007)",
                config.voice,
                OMNI_VOICE
            );
        }
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let audio_chunks_sent = Arc::new(AtomicU64::new(0));
        let actor_counter = audio_chunks_sent.clone();
        match config.voice_protocol {
            VoiceProtocol::DashScopeRealtime => {
                tokio::spawn(run_omni_actor(config, bridge, cmd_rx, actor_counter));
            }
            VoiceProtocol::OpenAiRealtime => {
                tokio::spawn(crate::voice_realtime::run_openai_realtime_actor(
                    config,
                    bridge,
                    cmd_rx,
                    actor_counter,
                ));
            }
            VoiceProtocol::GeminiLive => {
                tokio::spawn(crate::voice_realtime::run_gemini_live_actor(
                    config,
                    bridge,
                    cmd_rx,
                    actor_counter,
                ));
            }
            VoiceProtocol::LocalSpeech => {
                let helper = config
                    .speech_helper
                    .context("no speech helper is configured")?;
                tokio::spawn(crate::local_speech::run_local_speech_actor(
                    helper,
                    bridge,
                    cmd_rx,
                    actor_counter,
                ));
            }
            VoiceProtocol::None => {
                tokio::spawn(crate::voice_realtime::run_noop_voice_actor(cmd_rx));
            }
        }
        Ok(Self {
            cmd_tx,
            audio_chunks_sent,
        })
    }

    pub fn audio_chunks_sent(&self) -> u64 {
        self.audio_chunks_sent.load(Ordering::Acquire)
    }

    pub fn ensure_connected(&self) {
        let _ = self.cmd_tx.send(ActorCommand::EnsureConnected);
    }

    pub fn push_audio_pcm16k_mono(&self, samples: &[i16]) {
        if !samples.is_empty() {
            let _ = self.cmd_tx.send(ActorCommand::PushAudio16k(
                samples.to_vec(),
                tokio::time::Instant::now(),
            ));
        }
    }

    pub fn push_screen_jpeg(&self, jpeg_bytes: Vec<u8>) {
        if !jpeg_bytes.is_empty() {
            let _ = self.cmd_tx.send(ActorCommand::PushScreenJpeg {
                jpeg: jpeg_bytes,
                force_interval: false,
            });
        }
    }

    pub fn push_screen_jpeg_on_speech(&self, jpeg_bytes: Vec<u8>) {
        if !jpeg_bytes.is_empty() {
            let _ = self.cmd_tx.send(ActorCommand::PushScreenJpeg {
                jpeg: jpeg_bytes,
                force_interval: true,
            });
        }
    }

    pub fn cancel_response(&self) {
        let _ = self.cmd_tx.send(ActorCommand::CancelResponse);
    }

    pub fn notify_task_lifecycle_reset(&self) {
        let _ = self.cmd_tx.send(ActorCommand::ResetTaskUtteranceContext);
    }

    pub fn announce_system_update(&self, text: impl Into<String>) {
        let _ = self
            .cmd_tx
            .send(ActorCommand::AnnounceSystemUpdate(text.into()));
    }

    pub fn shutdown(&self) {
        let _ = self.cmd_tx.send(ActorCommand::Shutdown);
    }
}

/// Build the verified `session.update` payload enforcing:
/// - `"voice": "Tina"` (never `"Cherry"`)
/// - `"turn_detection": {"type": "server_vad", "threshold": 0.5, "prefix_padding_ms": 200, "silence_duration_ms": 300, "create_response": false, "interrupt_response": false}`
/// - `ui_task_control` tool registration with `"append"` clause-pipelining support.
pub fn build_session_update_event(voice: &str) -> Value {
    assert_eq!(
        voice, OMNI_VOICE,
        "qwen3.8-omni-flash-realtime requires voice == Tina"
    );
    stamp_event(json!({
        "type": "session.update",
        "session": {
            "modalities": ["text", "audio"],
            "voice": OMNI_VOICE,
            "instructions": OMNI_SYSTEM_PROMPT,
            "input_audio_format": "pcm",
            "output_audio_format": "pcm",
            "input_audio_transcription": {
                "model": "qwen3-asr-flash-realtime"
            },
            "turn_detection": {
                "type": "server_vad",
                "threshold": 0.5,
                "prefix_padding_ms": 200,
                "silence_duration_ms": 300,
                "create_response": false,
                "interrupt_response": false
            },
            "tools": [
                {
                    "type": "function",
                    "name": "ui_task_control",
                    "description": "Start, append, replace, pause, resume, cancel, or query a desktop GUI task executed by the visual Computer-Use Agent—including clicking, typing, scrolling, browsing/inspecting lists or search results, and multi-item page summarization/writing. Never reply with a spoken-only promise instead of calling this tool. Always emit 'intent' first and 'goal' second.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "intent": {
                                "type": "string",
                                "enum": [
                                    "start",
                                    "append",
                                    "replace",
                                    "pause",
                                    "resume",
                                    "cancel",
                                    "status",
                                    "continue_unrelated"
                                ]
                            },
                            "goal": {
                                "type": "string",
                                "description": "Clear actionable GUI goal or appended step(s) for the desktop visual agent."
                            },
                            "completion_criteria": {
                                "type": "string",
                                "description": "Concrete visible screen state confirming task completion."
                            },
                            "exact_text": {
                                "type": "array",
                                "items": { "type": "string" },
                                "description": "Exact verbatim string literals to type if the task involves text entry."
                            },
                            "resume_policy": {
                                "type": "string",
                                "enum": ["resume_after_reply", "stay_paused"]
                            }
                        },
                        "required": ["intent"]
                    }
                },
                {
                    "type": "function",
                    "name": "screen_note_control",
                    "description": "Print a native floating glass note directly onto Skydive's screen, save a Markdown note to Skydive Notes, or clear all on-screen ink annotations.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "action": {
                                "type": "string",
                                "enum": ["print_note", "save_note", "clear_annotations"]
                            },
                            "title": {
                                "type": "string",
                                "description": "Optional short note title."
                            },
                            "content": {
                                "type": "string",
                                "description": "Note text to display on screen and/or save to Markdown notes."
                            },
                            "color": {
                                "type": "string",
                                "description": "Optional glass background color (e.g. 'blue', 'green', 'amber', '#1D4ED8')."
                            },
                            "x": {
                                "type": "integer",
                                "description": "Optional 1:1 pixel X anchor for on-screen note."
                            },
                            "y": {
                                "type": "integer",
                                "description": "Optional 1:1 pixel Y anchor for on-screen note."
                            }
                        },
                        "required": ["action"]
                    }
                }
            ]
        }
    }))
}

fn has_number_token(s: &str) -> bool {
    const CN_NUMS: &[char] = &[
        '零', '〇', '一', '二', '两', '三', '四', '五', '六', '七', '八', '九', '十', '百', '千',
        '万', '亿',
    ];
    s.chars().any(|c| c.is_ascii_digit() || CN_NUMS.contains(&c))
}

fn find_last_binary_arith_op(s: &str) -> Option<(usize, usize)> {
    const CN_AND_SYM_OPS: &[&str] = &[
        "乘以", "除以", "加上", "减去", "相乘", "相加", "乘", "除", "加", "减", "*", "×", "÷",
    ];
    let mut best: Option<(usize, usize)> = None;
    for op in CN_AND_SYM_OPS {
        if let Some(pos) = s.rfind(op) {
            let end = pos + op.len();
            if best.is_none_or(|(b_pos, b_end)| pos > b_pos || (pos == b_pos && end > b_end)) {
                best = Some((pos, end));
            }
        }
    }

    for phrase in ["multiplied by", "divided by"] {
        if let Some(pos) = s.rfind(phrase) {
            let end = pos + phrase.len();
            if best.is_none_or(|(b_pos, _)| pos > b_pos) {
                best = Some((pos, end));
            }
        }
    }

    let bytes = s.as_bytes();
    for word in ["multiply", "divide", "times", "plus", "minus"] {
        if let Some(pos) = s.rfind(word) {
            let end = pos + word.len();
            let left_ok = pos == 0 || !bytes[pos - 1].is_ascii_alphanumeric();
            let right_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
            if left_ok && right_ok && best.is_none_or(|(b_pos, _)| pos > b_pos) {
                best = Some((pos, end));
            }
        }
    }
    best
}

/// Returns `true` when the user is mid-dictation of an ASCII/English literal inside a text-entry
/// clause (e.g. `"在备注框输入 Skydive Virtual"` while `user_currently_speaking` is already `true`
/// for `"Screen OK，然后点击提交工单"`), preventing mid-literal splitting.
fn is_ongoing_partial_text_dictation(clause: &str) -> bool {
    let lower = clause
        .replace("输入框", "<widget_box>")
        .replace("搜索框", "<widget_search>")
        .replace("备注框", "<widget_remark>")
        .replace("文本框", "<widget_text>")
        .to_ascii_lowercase();
    const TEXT_VERBS: &[&str] = &[
        "输入", "填入", "填写", "键入", "打字", "写入", "type ", "enter ", "write ",
    ];
    if !TEXT_VERBS.iter().any(|v| lower.contains(v)) {
        return false;
    }

    const CLOSING_ACTIONS: &[&str] = &["点击", "提交", "按下", "按回车", "发送", "保存"];
    if let Some(last_input_pos) = ["输入", "填入", "填写", "键入", "打字", "写入"]
        .iter()
        .filter_map(|v| lower.rfind(v))
        .max()
    {
        let after_input = &lower[last_input_pos..];
        if CLOSING_ACTIONS.iter().any(|a| after_input.contains(a)) {
            return false;
        }
    }

    let core = clause.trim_end_matches(|c: char| {
        c.is_whitespace() || matches!(c, '。' | '.' | '，' | ',' | '、' | '"' | '”' | '\'')
    });
    core.chars().last().is_some_and(|c| c.is_ascii_alphanumeric())
}

/// Semantic Clause Gate: returns `true` iff `clause` contains a complete, actionable GUI
/// manipulation or arithmetic instruction rather than a dangling prepositional/context fragment
/// (such as `"请在左侧工单控制台中。"` or `"很好。"` or `"计算一百三十七乘。"` missing its RHS operand).
pub fn is_actionable_gui_clause(clause: &str) -> bool {
    let trimmed = clause.trim();
    if trimmed.chars().count() < 2 {
        return false;
    }

    // Mask compound UI container nouns whose substrings overlap with Chinese action verbs
    // (`"计算器"` contains `"计算"`, `"控制台"` contains `"控制"`, `"输入框"` contains `"输入"`).
    let masked = trimmed
        .replace("计算器", "<app_calc>")
        .replace("控制台", "<app_console>")
        .replace("输入框", "<widget_box>")
        .replace("搜索框", "<widget_search>")
        .replace("备注框", "<widget_remark>")
        .replace("文本框", "<widget_text>");
    let lower = masked.to_ascii_lowercase();

    // Mask non-arithmetic verb compounds containing `加/减/除` before checking binary operators.
    let arith_clean = lower
        .replace("添加", "<v_add_item>")
        .replace("加载", "<v_load>")
        .replace("增加", "<v_inc>")
        .replace("参加", "<v_join>")
        .replace("删除", "<v_del>")
        .replace("移除", "<v_rm>")
        .replace("清除", "<v_clr>")
        .replace("解除", "<v_rel>")
        .replace("减少", "<v_dec>");

    // 1. Binary arithmetic completeness gate (#110 Issue 1a):
    // Require a numeric operand AFTER the binary operator so `"计算一百三十七乘。"` holds for `"42"`!
    if let Some((op_start, op_end)) = find_last_binary_arith_op(&arith_clean) {
        let lhs = &arith_clean[..op_start];
        let rhs = &arith_clean[op_end..];
        return has_number_token(lhs) && has_number_token(rhs);
    }

    // 2. Direct GUI manipulation & task-control verbs (excluding bare `"计算"`, handled below).
    const CN_DIRECT_ACTION_VERBS: &[&str] = &[
        "点击", "点一下", "点选", "点开", "双击", "右键", "击", "选择", "选中", "切换", "勾选",
        "输入", "填入", "填写", "键入", "打字", "写入", "提交", "发送", "保存", "打开",
        "启动", "关闭", "退出", "添加", "删除", "清除", "搜索", "查找", "滚动", "下滑",
        "上滑", "拖动", "拖拽", "按下", "按回车", "暂停", "继续", "恢复", "停止", "取消",
        "圈出", "圈一下", "标出", "标注", "高亮", "画圈", "画框", "画线", "批注", "清屏",
        "打印笔记", "写个笔记", "记个笔记", "写条便签",
    ];
    if CN_DIRECT_ACTION_VERBS.iter().any(|v| lower.contains(v)) {
        return true;
    }
    if lower.contains("按钮")
        && !lower.contains("什么")
        && !lower.contains("吗")
        && !lower.contains('？')
        && !lower.contains('?')
    {
        return true;
    }

    const EN_DIRECT_ACTION_VERBS: &[&str] = &[
        "click",
        "double_click",
        "double-click",
        "tap",
        "select",
        "type",
        "enter",
        "write",
        "fill",
        "submit",
        "press",
        "open",
        "launch",
        "close",
        "search",
        "scroll",
        "drag",
        "pause",
        "resume",
        "stop",
        "cancel",
        "annotate",
        "highlight",
        "circle",
        "draw",
    ];
    if lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
        .any(|word| EN_DIRECT_ACTION_VERBS.contains(&word))
    {
        return true;
    }

    // 3. Bare `"计算"` / `"calculate"` without a binary operator only unlocks on explicit unary math ops.
    let has_calc_verb = lower.contains("计算")
        || lower.contains("算一下")
        || lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|w| matches!(w, "calculate" | "compute"));
    if has_calc_verb {
        const UNARY_MATH_OPS: &[&str] = &[
            "平方", "开方", "根号", "百分比", "阶乘", "sqrt", "square", "percent",
        ];
        return UNARY_MATH_OPS.iter().any(|u| lower.contains(u)) && has_number_token(&lower);
    }

    false
}

/// Returns `true` when a trailing post-action fragment is purely a readout request or courtesy
/// phrase (e.g. `"并告诉我结果。"`, `"告诉我答案"`, `"谢谢"`) rather than a new GUI action.
pub fn is_readout_or_courtesy_tail(clause: &str) -> bool {
    let trimmed = clause.trim();
    if trimmed.is_empty() || is_actionable_gui_clause(trimmed) {
        return false;
    }
    const READOUT_MARKERS: &[&str] = &[
        "告诉我",
        "播报",
        "报一下",
        "念一下",
        "结果",
        "答案",
        "多少",
        "tell me",
        "what is the result",
        "read out",
        "谢谢",
        "好的",
    ];
    let lower = trimmed.to_ascii_lowercase();
    READOUT_MARKERS.iter().any(|m| lower.contains(m))
}

/// Incrementally scan a partial `ui_task_control` JSON argument buffer from
/// `response.function_call_arguments.delta` and return `Some(UiTaskControlArgs)` the instant
/// `"intent"` and `"goal"` string literals are both closed (before `}`, `completion_criteria`,
/// or `exact_text` finish streaming).
pub fn try_extract_early_ui_task_control(partial_json: &str) -> Option<UiTaskControlArgs> {
    let intent_str = extract_closed_json_string_field(partial_json, "intent")?;
    let intent = UiTaskIntent::parse_str(&intent_str)?;

    match intent {
        UiTaskIntent::Start | UiTaskIntent::Append | UiTaskIntent::Replace => {
            let goal = extract_closed_json_string_field(partial_json, "goal")?;
            if goal.trim().is_empty() {
                return None;
            }
            let completion_criteria =
                extract_closed_json_string_field(partial_json, "completion_criteria");
            Some(UiTaskControlArgs {
                intent,
                goal: Some(goal),
                completion_criteria,
                exact_text: Vec::new(),
                resume_policy: None,
            })
        }
        UiTaskIntent::Pause
        | UiTaskIntent::Resume
        | UiTaskIntent::Cancel
        | UiTaskIntent::Status
        | UiTaskIntent::ContinueUnrelated => {
            // Control-only intents may omit `"goal"`; only early-fire if `"goal"` is closed
            // OR the JSON object itself has closed `}`.
            let goal = extract_closed_json_string_field(partial_json, "goal");
            if goal.is_some() || partial_json.trim_end().ends_with('}') {
                Some(UiTaskControlArgs {
                    intent,
                    goal,
                    completion_criteria: None,
                    exact_text: Vec::new(),
                    resume_policy: None,
                })
            } else {
                None
            }
        }
    }
}

/// Extract a complete, closed JSON string value for `"<field_name>": "<value>"` from a partial
/// JSON object buffer, properly unescaping `\"`, `\\`, `\n`, `\r`, `\t`, and `\uXXXX`.
pub fn extract_closed_json_string_field(partial_json: &str, field_name: &str) -> Option<String> {
    let needle = format!("\"{field_name}\"");
    let key_pos = partial_json.find(&needle)?;
    let after_key = &partial_json[key_pos + needle.len()..];
    let colon_rel = after_key.find(':')?;
    let after_colon = after_key[colon_rel + 1..].trim_start();
    if !after_colon.starts_with('"') {
        return None;
    }

    let bytes = after_colon.as_bytes();
    let mut i = 1usize; // skip opening `"`
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                // Ensure the escaped character (or 4-hex `\uXXXX`) has fully arrived.
                if i + 1 >= bytes.len() {
                    return None;
                }
                if bytes[i + 1] == b'u' {
                    if i + 5 >= bytes.len() {
                        return None;
                    }
                    i += 6;
                } else {
                    i += 2;
                }
            }
            b'"' => {
                // Found the closing unescaped quote! Delegate exact RFC 8259 string decoding to serde_json.
                let raw_literal = &after_colon[..=i];
                return serde_json::from_str::<String>(raw_literal).ok();
            }
            _ => {
                i += 1;
            }
        }
    }
    None
}

#[derive(Clone, Debug)]
struct ActiveFunctionCallStream {
    name: String,
    args_buf: String,
    response_created_at: Instant,
    first_delta_at: Option<Instant>,
    early_dispatched_at: Option<Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueuedResponseKind {
    None,
    /// Mid-utterance tool extraction (`modalities: ["text"]`, audio suppressed).
    SilentToolCheck,
    /// End-of-utterance visual Q&A / conversational reply (`modalities: ["text", "audio"]`).
    SpokenReply,
    /// System task completion / blocker voiceover (`modalities: ["text", "audio"]`).
    SystemAnnouncement,
}

struct OmniConnectionState {
    pcm16k_byte_buf: Vec<u8>,
    uncommitted_audio_chunks: u64,
    pending_jpeg: Option<Vec<u8>>,
    last_image_sent_at: Option<Instant>,
    audio_suppressed: bool,
    suppress_next_response_audio: bool,
    response_in_progress: bool,
    response_request_pending: bool,
    response_requested_at: Option<Instant>,
    response_created_at: Option<Instant>,
    queued_response: QueuedResponseKind,
    latest_stash: String,
    authoritative_transcript: String,
    utterance_accumulated_transcript: String,
    speech_started_at: Option<Instant>,
    speech_stopped_at: Option<Instant>,
    segment_index: u64,
    logged_first_stash_for_segment: bool,
    user_currently_speaking: bool,
    end_of_utterance_deadline: Option<tokio::time::Instant>,
    asr_fallback_deadline: Option<tokio::time::Instant>,
    emit_settled_on_response_done: bool,
    committed_item_seq: u64,
    dispatched_up_to_seq: u64,
    inflight_target_seq: u64,
    inflight_response_kind: QueuedResponseKind,
    inflight_emitted_tool_call: bool,
    silent_check_missed_tool_in_utterance: bool,
    item_seq_by_id: HashMap<String, u64>,
    segment_text_by_id: HashMap<String, String>,
    segment_text_by_seq: BTreeMap<u64, String>,
    asr_completed_seqs: HashSet<u64>,
    utterance_dispatched_tool_count: usize,
    active_fc_streams: HashMap<String, ActiveFunctionCallStream>,
    pending_tool_outputs: Vec<String>,
    pending_system_announcement: Option<String>,
    active_tts_announcement: bool,
    tts_requested_at: Option<Instant>,
    tts_first_audio_logged: bool,
    tts_samples_24k_in_response: usize,
    tts_dump_first_unix_ms: Option<u64>,
    tracer: Option<SessionModelTracer>,
}

impl Default for OmniConnectionState {
    fn default() -> Self {
        Self {
            pcm16k_byte_buf: Vec::with_capacity(PCM16K_20MS_BYTES * 8),
            uncommitted_audio_chunks: 0,
            pending_jpeg: None,
            last_image_sent_at: None,
            audio_suppressed: false,
            suppress_next_response_audio: false,
            response_in_progress: false,
            response_request_pending: false,
            response_requested_at: None,
            response_created_at: None,
            queued_response: QueuedResponseKind::None,
            latest_stash: String::new(),
            authoritative_transcript: String::new(),
            utterance_accumulated_transcript: String::new(),
            speech_started_at: None,
            speech_stopped_at: None,
            segment_index: 0,
            logged_first_stash_for_segment: false,
            user_currently_speaking: false,
            end_of_utterance_deadline: None,
            asr_fallback_deadline: None,
            emit_settled_on_response_done: false,
            committed_item_seq: 0,
            dispatched_up_to_seq: 0,
            inflight_target_seq: 0,
            inflight_response_kind: QueuedResponseKind::None,
            inflight_emitted_tool_call: false,
            silent_check_missed_tool_in_utterance: false,
            item_seq_by_id: HashMap::new(),
            segment_text_by_id: HashMap::new(),
            segment_text_by_seq: BTreeMap::new(),
            asr_completed_seqs: HashSet::new(),
            utterance_dispatched_tool_count: 0,
            active_fc_streams: HashMap::new(),
            pending_tool_outputs: Vec::new(),
            pending_system_announcement: None,
            active_tts_announcement: false,
            tts_requested_at: None,
            tts_first_audio_logged: false,
            tts_samples_24k_in_response: 0,
            tts_dump_first_unix_ms: None,
            tracer: None,
        }
    }
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect_realtime_ws(config: &OmniClientConfig) -> Result<WsStream> {
    let sep = if config.ws_url.contains('?') {
        '&'
    } else {
        '?'
    };
    let full_url = if config.ws_url.contains("model=") {
        config.ws_url.clone()
    } else {
        format!("{}{sep}model={}", config.ws_url, config.model)
    };
    let mut request = full_url
        .into_client_request()
        .context("failed to construct Qwen-Omni WebSocket request")?;
    request.headers_mut().insert(
        "Authorization",
        HeaderValue::from_str(&format!("Bearer {}", config.api_key.expose()))
            .context("invalid header bytes in DASHSCOPE_API_KEY")?,
    );
    request.headers_mut().insert(
        "x-dashscope-dataInspection",
        HeaderValue::from_static("disable"),
    );

    let (mut ws, _) = tokio_tungstenite::connect_async(request)
        .await
        .map_err(|err| {
            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
            anyhow::anyhow!("Qwen-Omni WebSocket handshake failed: {scrubbed}")
        })?;

    let init_payload = build_session_update_event(&config.voice);
    ws.send(Message::Text(init_payload.to_string().into()))
        .await
        .map_err(|err| {
            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
            anyhow::anyhow!("Qwen-Omni failed sending session.update: {scrubbed}")
        })?;
    if let Some(tracer) = config.tracer.as_ref() {
        tracer.record_omni_outbound_json(init_payload);
    }

    Ok(ws)
}

async fn run_omni_actor(
    config: OmniClientConfig,
    bridge: Arc<dyn OmniSessionBridge>,
    mut cmd_rx: mpsc::UnboundedReceiver<ActorCommand>,
    audio_chunks_sent: Arc<AtomicU64>,
) {
    let mut state = OmniConnectionState {
        tracer: config.tracer.clone(),
        ..OmniConnectionState::default()
    };
    let mut ws_opt: Option<WsStream> = None;

    loop {
        if let Some(ws) = ws_opt.as_mut() {
            let settle_deadline = state.end_of_utterance_deadline;
            let asr_fallback_dl = state.asr_fallback_deadline;
            tokio::select! {
                biased;
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        let _ = ws.close(None).await;
                        return;
                    };
                    if matches!(cmd, ActorCommand::Shutdown) {
                        let _ = ws.close(None).await;
                        return;
                    }
                    if let Err(err) = handle_actor_command_connected(
                        &config,
                        ws,
                        &mut state,
                        &audio_chunks_sent,
                        cmd,
                    ).await {
                        let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                        warn!(error = %scrubbed, "Qwen-Omni WebSocket write failed; resetting socket");
                        reset_ws_state(&mut ws_opt, &mut state, &audio_chunks_sent);
                    }
                }
                _ = async {
                    if let Some(dl) = asr_fallback_dl {
                        tokio::time::sleep_until(dl).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    state.asr_fallback_deadline = None;
                    let seq = state.committed_item_seq;
                    if let Err(err) = maybe_dispatch_mid_utterance_clause(
                        ws,
                        &mut state,
                        seq,
                        "asr_fallback_350ms",
                    ).await {
                        let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                        warn!(error = %scrubbed, "Qwen-Omni ASR fallback clause dispatch failed");
                    }
                }
                _ = async {
                    if let Some(dl) = settle_deadline {
                        tokio::time::sleep_until(dl).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    state.end_of_utterance_deadline = None;
                    if let Err(err) = handle_end_of_utterance_timeout(ws, &mut state, &bridge).await {
                        let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                        warn!(error = %scrubbed, "Qwen-Omni end-of-utterance handler failed");
                    }
                }
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Err(err) = handle_inbound_ws_text(
                                &config,
                                ws,
                                &mut state,
                                &bridge,
                                &text,
                            ).await {
                                let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                                warn!(error = %scrubbed, "Qwen-Omni inbound event handling error");
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            let _ = ws.send(Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Binary(_))) | Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
                        Some(Ok(Message::Close(frame))) => {
                            info!(?frame, "Qwen-Omni WebSocket closed by remote");
                            reset_ws_state(&mut ws_opt, &mut state, &audio_chunks_sent);
                        }
                        Some(Err(err)) => {
                            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "Qwen-Omni WebSocket read error");
                            reset_ws_state(&mut ws_opt, &mut state, &audio_chunks_sent);
                        }
                        None => {
                            reset_ws_state(&mut ws_opt, &mut state, &audio_chunks_sent);
                        }
                    }
                }
            }
        } else {
            let Some(cmd) = cmd_rx.recv().await else {
                return;
            };
            match cmd {
                ActorCommand::Shutdown => return,
                ActorCommand::CancelResponse => {
                    state.audio_suppressed = true;
                    state.queued_response = QueuedResponseKind::None;
                    continue;
                }
                ActorCommand::ResetTaskUtteranceContext => {
                    state.utterance_dispatched_tool_count = 0;
                    state.silent_check_missed_tool_in_utterance = false;
                    state.dispatched_up_to_seq = state.committed_item_seq;
                    state.utterance_accumulated_transcript.clear();
                    continue;
                }
                ActorCommand::PushScreenJpeg { jpeg, .. } => {
                    state.pending_jpeg = Some(jpeg);
                    continue;
                }
                ActorCommand::PushAudio16k(samples, _) => {
                    append_i16_le(&mut state.pcm16k_byte_buf, &samples);
                    match connect_and_flush_initial(&config, &mut state, &audio_chunks_sent).await {
                        Ok(ws) => ws_opt = Some(ws),
                        Err(err) => {
                            let scrubbed =
                                redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "Qwen-Omni connect failed on audio push");
                            bridge
                                .on_control_event(OmniControlEvent::Warning { message: scrubbed })
                                .await;
                        }
                    }
                }
                ActorCommand::EnsureConnected => {
                    match connect_and_flush_initial(&config, &mut state, &audio_chunks_sent).await {
                        Ok(ws) => ws_opt = Some(ws),
                        Err(err) => {
                            let scrubbed =
                                redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "Qwen-Omni connect failed");
                        }
                    }
                }
                ActorCommand::AnnounceSystemUpdate(text) => {
                    match connect_and_flush_initial(&config, &mut state, &audio_chunks_sent).await {
                        Ok(mut ws) => {
                            if let Err(err) =
                                send_system_announcement(&mut ws, &mut state, &text).await
                            {
                                let scrubbed =
                                    redact_secrets(&err.to_string(), config.api_key.expose());
                                warn!(error = %scrubbed, "Qwen-Omni failed sending announcement");
                            } else {
                                ws_opt = Some(ws);
                            }
                        }
                        Err(err) => {
                            let scrubbed =
                                redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "Qwen-Omni connect failed on announcement");
                        }
                    }
                }
            }
        }
    }
}

fn reset_ws_state(
    ws_opt: &mut Option<WsStream>,
    state: &mut OmniConnectionState,
    audio_chunks_sent: &AtomicU64,
) {
    *ws_opt = None;
    audio_chunks_sent.store(0, Ordering::Release);
    state.response_in_progress = false;
    state.response_request_pending = false;
    state.end_of_utterance_deadline = None;
    state.asr_fallback_deadline = None;
    state.active_fc_streams.clear();
}

async fn connect_and_flush_initial(
    config: &OmniClientConfig,
    state: &mut OmniConnectionState,
    audio_chunks_sent: &AtomicU64,
) -> Result<WsStream> {
    audio_chunks_sent.store(0, Ordering::Release);
    state.response_in_progress = false;
    state.response_request_pending = false;
    let mut ws = connect_realtime_ws(config).await?;
    flush_pcm16k_chunks(&mut ws, state, audio_chunks_sent).await?;
    flush_pending_jpeg_if_allowed(config, &mut ws, state, audio_chunks_sent, false).await?;
    Ok(ws)
}

async fn handle_actor_command_connected(
    config: &OmniClientConfig,
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    audio_chunks_sent: &AtomicU64,
    cmd: ActorCommand,
) -> Result<()> {
    match cmd {
        ActorCommand::EnsureConnected | ActorCommand::Shutdown => Ok(()),
        ActorCommand::ResetTaskUtteranceContext => {
            state.utterance_dispatched_tool_count = 0;
            state.silent_check_missed_tool_in_utterance = false;
            state.dispatched_up_to_seq = state.committed_item_seq;
            state.utterance_accumulated_transcript.clear();
            Ok(())
        }
        ActorCommand::PushAudio16k(samples, _) => {
            append_i16_le(&mut state.pcm16k_byte_buf, &samples);
            flush_pcm16k_chunks(ws, state, audio_chunks_sent).await?;
            flush_pending_jpeg_if_allowed(config, ws, state, audio_chunks_sent, false).await?;
            Ok(())
        }
        ActorCommand::PushScreenJpeg {
            jpeg,
            force_interval,
        } => {
            state.pending_jpeg = Some(jpeg);
            flush_pending_jpeg_if_allowed(config, ws, state, audio_chunks_sent, force_interval)
                .await?;
            Ok(())
        }
        ActorCommand::CancelResponse => {
            state.audio_suppressed = true;
            state.queued_response = QueuedResponseKind::None;
            state.pending_tool_outputs.clear();
            state.pending_system_announcement = None;
            state.active_tts_announcement = false;
            if state.response_in_progress || state.response_request_pending {
                state.response_request_pending = false;
                send_ws_json(
                    ws,
                    state.tracer.as_ref(),
                    stamp_event(json!({ "type": "response.cancel" })),
                )
                .await?;
            }
            Ok(())
        }
        ActorCommand::AnnounceSystemUpdate(text) => {
            send_system_announcement(ws, state, &text).await
        }
    }
}

async fn flush_pcm16k_chunks(
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    audio_chunks_sent: &AtomicU64,
) -> Result<()> {
    while state.pcm16k_byte_buf.len() >= PCM16K_20MS_BYTES {
        let chunk: Vec<u8> = state.pcm16k_byte_buf.drain(..PCM16K_20MS_BYTES).collect();
        let encoded = base64::engine::general_purpose::STANDARD.encode(&chunk);
        let ev = stamp_event(json!({
            "type": "input_audio_buffer.append",
            "audio": encoded,
        }));
        ws.send(Message::Text(ev.to_string().into())).await?;
        if let Some(tracer) = state.tracer.as_ref() {
            tracer.record_omni_outbound_mic_pcm16k(chunk);
        }
        audio_chunks_sent.fetch_add(1, Ordering::AcqRel);
        state.uncommitted_audio_chunks += 1;
    }
    Ok(())
}

async fn flush_pending_jpeg_if_allowed(
    config: &OmniClientConfig,
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    audio_chunks_sent: &AtomicU64,
    force_interval: bool,
) -> Result<()> {
    if audio_chunks_sent.load(Ordering::Acquire) == 0 {
        return Ok(());
    }
    if state.uncommitted_audio_chunks == 0 {
        if !force_interval {
            return Ok(());
        }
        // DashScope clears `input_audio_buffer` on every `input_audio_buffer.committed`.
        // When forcing a post-action screenshot while the user's mic is muted, prime the buffer
        // with one 20ms silent PCM16 frame so `input_image_buffer.append` never triggers an error.
        let silent_pcm = vec![0u8; PCM16K_20MS_BYTES];
        let silent = base64::engine::general_purpose::STANDARD.encode(&silent_pcm);
        let silent_ev = stamp_event(json!({
            "type": "input_audio_buffer.append",
            "audio": silent,
        }));
        ws.send(Message::Text(silent_ev.to_string().into())).await?;
        if let Some(tracer) = state.tracer.as_ref() {
            tracer.record_omni_outbound_mic_pcm16k(silent_pcm);
        }
        audio_chunks_sent.fetch_add(1, Ordering::AcqRel);
        state.uncommitted_audio_chunks = 1;
    }
    if state.pending_jpeg.is_none() {
        return Ok(());
    }
    let interval_ok = force_interval
        || match state.last_image_sent_at {
            None => true,
            Some(prev) => prev.elapsed() >= config.image_interval,
        };
    if !interval_ok {
        return Ok(());
    }
    let jpeg = state.pending_jpeg.take().expect("checked is_some above");
    let raw_b64 = base64::engine::general_purpose::STANDARD.encode(&jpeg);
    state.last_image_sent_at = Some(Instant::now());
    let img_ev = stamp_event(json!({
        "type": "input_image_buffer.append",
        "image": raw_b64,
    }));
    let ev_id = img_ev
        .get("event_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    ws.send(Message::Text(img_ev.to_string().into())).await?;
    if let Some(tracer) = state.tracer.as_ref() {
        tracer.record_omni_outbound_image(ev_id, jpeg);
    }
    Ok(())
}

async fn request_omni_response(
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    kind: QueuedResponseKind,
) -> Result<()> {
    if kind == QueuedResponseKind::None {
        return Ok(());
    }
    if state.response_in_progress || state.response_request_pending {
        // SystemAnnouncement & SpokenReply take priority over SilentToolCheck when queued.
        let upgrade = match (state.queued_response, kind) {
            (_, QueuedResponseKind::SystemAnnouncement) => true,
            (QueuedResponseKind::SystemAnnouncement, _) => false,
            (_, QueuedResponseKind::SpokenReply) => true,
            (QueuedResponseKind::SpokenReply, _) => false,
            _ => true,
        };
        if upgrade {
            state.queued_response = kind;
        }
        return Ok(());
    }

    state.response_request_pending = true;
    state.response_requested_at = Some(Instant::now());
    state.inflight_target_seq = state.committed_item_seq;
    state.inflight_response_kind = kind;
    state.inflight_emitted_tool_call = false;

    let response_body = match kind {
        QueuedResponseKind::SilentToolCheck => {
            state.suppress_next_response_audio = true;
            state.audio_suppressed = true;
            state.active_tts_announcement = false;
            json!({
                "modalities": ["text"]
            })
        }
        QueuedResponseKind::SpokenReply => {
            state.suppress_next_response_audio = false;
            state.audio_suppressed = false;
            state.active_tts_announcement = false;
            // Spoken conversational / visual Q&A replies close all committed clauses up to now.
            state.dispatched_up_to_seq = state.committed_item_seq;
            json!({
                "modalities": ["text", "audio"]
            })
        }
        QueuedResponseKind::SystemAnnouncement => {
            state.suppress_next_response_audio = false;
            state.audio_suppressed = false;
            state.active_tts_announcement = true;
            state.tts_requested_at = Some(Instant::now());
            state.tts_first_audio_logged = false;
            state.tts_samples_24k_in_response = 0;
            state.dispatched_up_to_seq = state.committed_item_seq;
            // Force `"tool_choice": "none"` on `[AUTHORITATIVE_UI_TASK_UPDATE]` voiceovers so
            // `Tina` 100% synthesizes speech and never emits an empty `ui_task_control("{}")`!
            json!({
                "modalities": ["text", "audio"],
                "tool_choice": "none"
            })
        }
        QueuedResponseKind::None => unreachable!(),
    };

    send_ws_json(
        ws,
        state.tracer.as_ref(),
        stamp_event(json!({
            "type": "response.create",
            "response": response_body
        })),
    )
    .await
}

async fn send_system_announcement(
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    text: &str,
) -> Result<()> {
    // Clear utterance clause counters before speaking final system task summary.
    state.utterance_dispatched_tool_count = 0;
    state.silent_check_missed_tool_in_utterance = false;
    state.dispatched_up_to_seq = state.committed_item_seq;

    if state.response_in_progress
        || state.response_request_pending
        || !state.pending_tool_outputs.is_empty()
    {
        state.pending_system_announcement = Some(text.to_owned());
        return Ok(());
    }

    send_system_announcement_now(ws, state, text).await
}

async fn send_system_announcement_now(
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    text: &str,
) -> Result<()> {
    info!(
        stage = "tts_announcement_requested",
        unix_ms = unix_now_ms(),
        text = %text,
        "requesting Qwen-Omni Tina completion voiceover"
    );

    send_ws_json(
        ws,
        state.tracer.as_ref(),
        stamp_event(json!({
            "type": "conversation.item.create",
            "item": {
                "type": "message",
                "role": "system",
                "content": [
                    {
                        "type": "input_text",
                        "text": format!(
                            "[AUTHORITATIVE_UI_TASK_UPDATE] {text}\nSpeak one brief, natural user-facing sentence (under 18 words)."
                        )
                    }
                ]
            }
        })),
    )
    .await?;

    request_omni_response(ws, state, QueuedResponseKind::SystemAnnouncement).await
}

fn undispatched_clauses_text(state: &OmniConnectionState) -> String {
    clauses_text_in_range(state, state.dispatched_up_to_seq + 1, state.committed_item_seq)
}

fn clauses_text_in_range(state: &OmniConnectionState, start_seq: u64, end_seq: u64) -> String {
    if start_seq > end_seq {
        return String::new();
    }
    let mut acc = String::new();
    for (_, seg) in state.segment_text_by_seq.range(start_seq..=end_seq) {
        acc = join_clause_text(&acc, seg);
    }
    acc.trim().to_owned()
}

async fn maybe_dispatch_mid_utterance_clause(
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    seq: u64,
    source: &'static str,
) -> Result<()> {
    if seq == 0 || seq <= state.dispatched_up_to_seq {
        return Ok(());
    }
    if (state.response_in_progress || state.response_request_pending)
        && seq <= state.inflight_target_seq
    {
        return Ok(());
    }
    let candidate = undispatched_clauses_text(state);
    if candidate.is_empty() {
        return Ok(());
    }

    // Hold partial ASCII text dictation both on initial `vad_committed` (before `asr_completed`
    // confirms whether the user paused mid-English-phrase) and whenever `user_currently_speaking`
    // is already `true` on the continuation segment.
    if (source == "vad_committed" || state.user_currently_speaking)
        && is_ongoing_partial_text_dictation(&candidate)
    {
        info!(
            stage = "omni_vad_clause_committed",
            unix_ms = unix_now_ms(),
            seq,
            source,
            clause_preview = %candidate,
            actionable = false,
            gate_decision = "hold_ongoing_text_dictation",
            "holding mid-phrase ASCII text dictation for full literal completion"
        );
        return Ok(());
    }

    let actionable = is_actionable_gui_clause(&candidate);
    info!(
        stage = "omni_vad_clause_committed",
        unix_ms = unix_now_ms(),
        seq,
        source,
        clause_preview = %candidate,
        actionable,
        gate_decision = if actionable { "dispatch_mid_utterance" } else { "hold_prefix" },
        "evaluated Semantic Clause Gate on speech clause"
    );

    if actionable {
        request_omni_response(ws, state, QueuedResponseKind::SilentToolCheck).await?;
    }
    Ok(())
}

async fn send_silent_tool_reminder(
    ws: &mut WsStream,
    tracer: Option<&SessionModelTracer>,
    instruction: &str,
    intent_hint: &str,
) -> Result<()> {
    send_ws_json(
        ws,
        tracer,
        stamp_event(json!({
            "type": "conversation.item.create",
            "item": {
                "type": "message",
                "role": "system",
                "content": [
                    {
                        "type": "input_text",
                        "text": format!(
                            "[SYSTEM_TOOL_DISPATCH_REQUIRED] The user finished dictating an actionable GUI instruction: \"{instruction}\". Call `ui_task_control` immediately (use intent=\"{intent_hint}\", emit \"intent\" first and \"goal\" second); do NOT reply in plain text."
                        )
                    }
                ]
            }
        })),
    )
    .await
}

async fn handle_end_of_utterance_timeout(
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    bridge: &Arc<dyn OmniSessionBridge>,
) -> Result<()> {
    if state.user_currently_speaking {
        return Ok(());
    }
    state.asr_fallback_deadline = None;

    let has_uncovered = state.dispatched_up_to_seq < state.committed_item_seq;
    let remaining_text = undispatched_clauses_text(state);

    // If a mid-utterance `SilentToolCheck` is ALREADY in flight, don't queue an overlapping
    // `SpokenReply` before its `fc.delta` arrives — just attach any pure readout tail (like
    // `"并告诉我结果"`) or queue a trailing `SilentToolCheck` for any new actionable tail!
    if (state.response_in_progress || state.response_request_pending)
        && state.inflight_response_kind == QueuedResponseKind::SilentToolCheck
    {
        let post_inflight_tail =
            clauses_text_in_range(state, state.inflight_target_seq + 1, state.committed_item_seq);
        if post_inflight_tail.is_empty() || is_readout_or_courtesy_tail(&post_inflight_tail) {
            info!(
                stage = "omni_end_of_utterance_settled",
                unix_ms = unix_now_ms(),
                silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
                undispatched_remaining = %post_inflight_tail,
                action = "await_inflight_silent_tool_check",
                "end-of-utterance settled while SilentToolCheck in flight; awaiting tool stream"
            );
            state.inflight_target_seq = state.committed_item_seq;
            if !post_inflight_tail.is_empty() {
                bridge
                    .on_control_event(OmniControlEvent::TrailingReadoutRequested {
                        note: post_inflight_tail,
                    })
                    .await;
            }
            state.emit_settled_on_response_done = true;
            return Ok(());
        } else {
            info!(
                stage = "omni_end_of_utterance_settled",
                unix_ms = unix_now_ms(),
                silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
                undispatched_remaining = %post_inflight_tail,
                action = "queue_trailing_silent_tool_check",
                "queuing trailing clause behind in-flight SilentToolCheck"
            );
            state.emit_settled_on_response_done = true;
            request_omni_response(ws, state, QueuedResponseKind::SilentToolCheck).await?;
            return Ok(());
        }
    }

    if has_uncovered {
        if state.utterance_dispatched_tool_count == 0 {
            if state.silent_check_missed_tool_in_utterance
                && is_actionable_gui_clause(&remaining_text)
            {
                info!(
                    stage = "omni_end_of_utterance_settled",
                    unix_ms = unix_now_ms(),
                    silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
                    undispatched_remaining = %remaining_text,
                    action = "recover_missed_tool_call",
                    "recovering undispatched actionable GUI command at end-of-utterance"
                );
                state.silent_check_missed_tool_in_utterance = false;
                state.emit_settled_on_response_done = true;
                send_silent_tool_reminder(ws, state.tracer.as_ref(), &remaining_text, "start")
                    .await?;
                request_omni_response(ws, state, QueuedResponseKind::SilentToolCheck).await?;
                return Ok(());
            }

            // Subcase C1: Pure visual screen Q&A (W5B) or single-turn conversational utterance!
            info!(
                stage = "omni_end_of_utterance_settled",
                unix_ms = unix_now_ms(),
                silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
                undispatched_remaining = %remaining_text,
                action = "spoken_reply_or_tool",
                "end-of-utterance silence settled; triggering full audio+text response"
            );
            state.emit_settled_on_response_done = true;
            request_omni_response(ws, state, QueuedResponseKind::SpokenReply).await?;
            return Ok(());
        }

        // Subcase C2: Earlier clause(s) in this utterance ALREADY dispatched a GUI task!
        if is_readout_or_courtesy_tail(&remaining_text) || remaining_text.is_empty() {
            info!(
                stage = "omni_end_of_utterance_settled",
                unix_ms = unix_now_ms(),
                silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
                undispatched_remaining = %remaining_text,
                action = "attach_readout_note",
                "end-of-utterance readout tail attached without premature TTS"
            );
            state.dispatched_up_to_seq = state.committed_item_seq;
            if !remaining_text.is_empty() {
                bridge
                    .on_control_event(OmniControlEvent::TrailingReadoutRequested {
                        note: remaining_text,
                    })
                    .await;
            }
        } else {
            info!(
                stage = "omni_end_of_utterance_settled",
                unix_ms = unix_now_ms(),
                silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
                undispatched_remaining = %remaining_text,
                action = "silent_trailing_clause_check",
                "end-of-utterance trailing clause check"
            );
            if state.silent_check_missed_tool_in_utterance {
                state.silent_check_missed_tool_in_utterance = false;
                send_silent_tool_reminder(ws, state.tracer.as_ref(), &remaining_text, "append")
                    .await?;
            }
            state.emit_settled_on_response_done = true;
            request_omni_response(ws, state, QueuedResponseKind::SilentToolCheck).await?;
            return Ok(());
        }
    } else {
        info!(
            stage = "omni_end_of_utterance_settled",
            unix_ms = unix_now_ms(),
            silence_settle_ms = END_OF_UTTERANCE_SETTLE_MS,
            undispatched_remaining = "",
            action = "all_clauses_already_dispatched",
            "end-of-utterance silence settled cleanly"
        );
    }

    if state.response_in_progress || state.response_request_pending {
        state.emit_settled_on_response_done = true;
    } else {
        state.utterance_dispatched_tool_count = 0;
        state.silent_check_missed_tool_in_utterance = false;
        bridge
            .on_control_event(OmniControlEvent::UtteranceSettled)
            .await;
    }
    Ok(())
}

async fn handle_inbound_ws_text(
    config: &OmniClientConfig,
    ws: &mut WsStream,
    state: &mut OmniConnectionState,
    bridge: &Arc<dyn OmniSessionBridge>,
    raw_text: &str,
) -> Result<()> {
    let event: Value = serde_json::from_str(raw_text).context("malformed Qwen-Omni JSON event")?;
    let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
    if event_type != "response.audio.delta" {
        if let Some(tracer) = state.tracer.as_ref() {
            tracer.record_omni_inbound_json(event.clone());
        }
    }

    match event_type {
        "session.created" | "session.updated" => {
            let sid = event
                .pointer("/session/id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            debug!(event_type, session_id = %sid, "Qwen-Omni session ready");
            if event_type == "session.created" {
                bridge
                    .on_control_event(OmniControlEvent::SessionReady { session_id: sid })
                    .await;
            }
        }
        "input_audio_buffer.speech_started" => {
            state.user_currently_speaking = true;
            state.end_of_utterance_deadline = None;
            state.emit_settled_on_response_done = false;
            state.segment_index += 1;
            state.speech_started_at = Some(Instant::now());
            state.speech_stopped_at = None;
            state.logged_first_stash_for_segment = false;
            state.latest_stash.clear();

            // If an earlier assistant spoken TTS announcement was playing, cancel ONLY that TTS
            // response (never cancel an in-flight silent mid-utterance tool call!).
            if state.active_tts_announcement
                && (state.response_in_progress || state.response_request_pending)
            {
                state.audio_suppressed = true;
                state.active_tts_announcement = false;
                state.response_request_pending = false;
                let _ = send_ws_json(
                    ws,
                    state.tracer.as_ref(),
                    stamp_event(json!({ "type": "response.cancel" })),
                )
                .await;
            }

            let audio_start_ms = event.get("audio_start_ms").and_then(Value::as_u64);
            info!(
                stage = "omni_speech_started",
                unix_ms = unix_now_ms(),
                segment_index = state.segment_index,
                ?audio_start_ms,
                "Qwen-Omni server VAD detected speech_started"
            );
            bridge
                .on_control_event(OmniControlEvent::SpeechStarted { audio_start_ms })
                .await;
        }
        "input_audio_buffer.speech_stopped" => {
            state.user_currently_speaking = false;
            state.speech_stopped_at = Some(Instant::now());
            state.end_of_utterance_deadline = Some(
                tokio::time::Instant::now() + Duration::from_millis(END_OF_UTTERANCE_SETTLE_MS),
            );
            let audio_end_ms = event.get("audio_end_ms").and_then(Value::as_u64);
            bridge
                .on_control_event(OmniControlEvent::SpeechStopped { audio_end_ms })
                .await;
        }
        "input_audio_buffer.committed" => {
            state.uncommitted_audio_chunks = 0;
            let item_id = event
                .get("item_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let seq = if !item_id.is_empty() {
                if let Some(&existing) = state.item_seq_by_id.get(&item_id) {
                    existing
                } else {
                    state.committed_item_seq += 1;
                    let s = state.committed_item_seq;
                    state.item_seq_by_id.insert(item_id.clone(), s);
                    s
                }
            } else {
                state.committed_item_seq += 1;
                state.committed_item_seq
            };

            let seg_preview = state
                .segment_text_by_id
                .get(&item_id)
                .cloned()
                .unwrap_or_else(|| state.latest_stash.clone());
            if !seg_preview.is_empty() {
                state.segment_text_by_seq.entry(seq).or_insert(seg_preview);
            }

            // Immediately evaluate in the inter-clause silence gap (`!user_currently_speaking`,
            // ~150ms BEFORE the next `speech_started`) so DashScope accepts `response.create`
            // with ~600ms TTFT instead of queueing behind the next speech segment! Incomplete
            // arithmetic (`"计算一百三十七乘。"`) or ongoing ASCII dictation is safely held until
            // `asr_completed` (or 350ms fallback) delivers the full segment transcript.
            maybe_dispatch_mid_utterance_clause(ws, state, seq, "vad_committed").await?;

            if !state.asr_completed_seqs.contains(&seq) {
                state.asr_fallback_deadline = Some(
                    tokio::time::Instant::now()
                        + Duration::from_millis(MID_UTTERANCE_ASR_FALLBACK_MS),
                );
            }
        }
        "conversation.item.input_audio_transcription.delta" => {
            let item_id = event
                .get("item_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let text_part = event.get("text").and_then(Value::as_str).unwrap_or("");
            let stash_part = event
                .get("stash")
                .and_then(Value::as_str)
                .or_else(|| event.get("delta").and_then(Value::as_str))
                .unwrap_or("");
            let combined_seg = format!("{text_part}{stash_part}").trim().to_owned();

            if !combined_seg.is_empty() {
                if !item_id.is_empty() {
                    state
                        .segment_text_by_id
                        .insert(item_id.clone(), combined_seg.clone());
                    if let Some(&seq) = state.item_seq_by_id.get(&item_id) {
                        if !state.asr_completed_seqs.contains(&seq) {
                            state.segment_text_by_seq.insert(seq, combined_seg.clone());
                        }
                    }
                }
                if !state.logged_first_stash_for_segment {
                    state.logged_first_stash_for_segment = true;
                    let since_speech_start_ms = state
                        .speech_started_at
                        .map(|t| round2(t.elapsed().as_secs_f64() * 1_000.0));
                    info!(
                        stage = "omni_first_asr_stash",
                        unix_ms = unix_now_ms(),
                        segment_index = state.segment_index,
                        ?since_speech_start_ms,
                        stash = %combined_seg,
                        "Qwen-Omni first streaming ASR stash delta"
                    );
                }
                if combined_seg != state.latest_stash {
                    state.latest_stash = combined_seg.clone();
                    bridge.on_hud_stash_label(combined_seg).await;
                }
            }
        }
        "conversation.item.input_audio_transcription.completed" => {
            let transcript = event
                .get("transcript")
                .and_then(Value::as_str)
                .or_else(|| event.get("text").and_then(Value::as_str))
                .unwrap_or(&state.latest_stash)
                .trim()
                .to_owned();
            let item_id = event
                .get("item_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();

            let seq = if let Some(&existing_seq) = state.item_seq_by_id.get(&item_id) {
                existing_seq
            } else {
                state.committed_item_seq += 1;
                let s = state.committed_item_seq;
                if !item_id.is_empty() {
                    state.item_seq_by_id.insert(item_id.clone(), s);
                }
                s
            };

            state.asr_completed_seqs.insert(seq);
            if state.asr_completed_seqs.contains(&state.committed_item_seq) {
                state.asr_fallback_deadline = None;
            }
            if !item_id.is_empty() && !transcript.is_empty() {
                state
                    .segment_text_by_id
                    .insert(item_id.clone(), transcript.clone());
            }
            if !transcript.is_empty() {
                state.segment_text_by_seq.insert(seq, transcript.clone());
            }
            state.authoritative_transcript = transcript.clone();
            if !transcript.is_empty() {
                state.utterance_accumulated_transcript =
                    join_clause_text(&state.utterance_accumulated_transcript, &transcript);
                bridge.on_hud_stash_label(transcript.clone()).await;
            }

            maybe_dispatch_mid_utterance_clause(ws, state, seq, "asr_completed").await?;

            bridge
                .on_control_event(OmniControlEvent::UserTranscriptCompleted {
                    transcript,
                    item_id,
                })
                .await;
        }
        "response.created" => {
            state.response_request_pending = false;
            state.response_in_progress = true;
            state.audio_suppressed = state.suppress_next_response_audio;
            state.suppress_next_response_audio = false;
            state.inflight_target_seq = state.committed_item_seq;
            state.inflight_emitted_tool_call = false;
            state.tts_dump_first_unix_ms = None;
            let now = Instant::now();
            state.response_created_at = Some(now);
            let omni_ttft_ms = state
                .response_requested_at
                .map(|t| round2(now.duration_since(t).as_secs_f64() * 1_000.0));
            info!(
                stage = "omni_response_created",
                unix_ms = unix_now_ms(),
                ?omni_ttft_ms,
                target_seq = state.inflight_target_seq,
                dispatched_up_to_seq = state.dispatched_up_to_seq,
                audio_suppressed = state.audio_suppressed,
                "Qwen-Omni response.created"
            );
        }
        "response.output_item.added" => {
            if event.pointer("/item/type").and_then(Value::as_str) == Some("function_call") {
                let call_id = event
                    .pointer("/item/call_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let name = event
                    .pointer("/item/name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let resp_at = state.response_created_at.unwrap_or_else(Instant::now);
                if !call_id.is_empty() {
                    state.active_fc_streams.insert(
                        call_id.clone(),
                        ActiveFunctionCallStream {
                            name: name.clone(),
                            args_buf: String::with_capacity(256),
                            response_created_at: resp_at,
                            first_delta_at: None,
                            early_dispatched_at: None,
                        },
                    );
                    bridge
                        .on_control_event(OmniControlEvent::ToolCallStarted { call_id, name })
                        .await;
                }
            }
        }
        "response.function_call_arguments.delta" => {
            let call_id = event
                .get("call_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let delta = event.get("delta").and_then(Value::as_str).unwrap_or("");
            if !call_id.is_empty() && !delta.is_empty() {
                let resp_at = state.response_created_at.unwrap_or_else(Instant::now);
                let entry = state
                    .active_fc_streams
                    .entry(call_id.clone())
                    .or_insert_with(|| ActiveFunctionCallStream {
                        name: event
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("ui_task_control")
                            .to_owned(),
                        args_buf: String::with_capacity(256),
                        response_created_at: resp_at,
                        first_delta_at: None,
                        early_dispatched_at: None,
                    });

                let now = Instant::now();
                if entry.first_delta_at.is_none() {
                    entry.first_delta_at = Some(now);
                    let fc_first_delta_ms =
                        round2(now.duration_since(entry.response_created_at).as_secs_f64() * 1_000.0);
                    info!(
                        stage = "omni_fc_first_delta",
                        unix_ms = unix_now_ms(),
                        call_id = %call_id,
                        fc_first_delta_ms,
                        "Qwen-Omni first function_call_arguments.delta token"
                    );
                }
                entry.args_buf.push_str(delta);

                if entry.early_dispatched_at.is_none() && entry.name == "ui_task_control" {
                    if let Some(early_args) = try_extract_early_ui_task_control(&entry.args_buf) {
                        entry.early_dispatched_at = Some(now);
                        let fc_first_delta_ms = entry.first_delta_at.map(|t| {
                            round2(
                                t.duration_since(entry.response_created_at).as_secs_f64() * 1_000.0,
                            )
                        });
                        let fc_early_dispatch_ms = round2(
                            now.duration_since(entry.response_created_at).as_secs_f64() * 1_000.0,
                        );
                        let speech_stopped_to_tool_ms = state
                            .speech_stopped_at
                            .map(|t| round2(t.elapsed().as_secs_f64() * 1_000.0));

                        state.inflight_emitted_tool_call = true;
                        state.silent_check_missed_tool_in_utterance = false;
                        state.dispatched_up_to_seq =
                            state.dispatched_up_to_seq.max(state.inflight_target_seq);
                        if matches!(
                            early_args.intent,
                            UiTaskIntent::Start | UiTaskIntent::Append | UiTaskIntent::Replace
                        ) {
                            state.utterance_dispatched_tool_count += 1;
                        }

                        let auth_tr = current_best_transcript(state);
                        info!(
                            stage = "omni_fc_early_dispatch",
                            unix_ms = unix_now_ms(),
                            call_id = %call_id,
                            intent = early_args.intent.as_str(),
                            goal = ?early_args.goal,
                            ?fc_first_delta_ms,
                            fc_early_dispatch_ms,
                            ?speech_stopped_to_tool_ms,
                            "early-dispatched ui_task_control from streaming fc.delta"
                        );

                        bridge
                            .on_control_event(OmniControlEvent::UiTaskControl(UiTaskControlCall {
                                call_id,
                                args: early_args,
                                authoritative_transcript: auth_tr,
                                early_from_delta: true,
                                speech_stopped_to_tool_ms,
                                fc_first_delta_ms,
                                fc_early_dispatch_ms: Some(fc_early_dispatch_ms),
                                fc_done_ms: None,
                                delta_lead_ms: None,
                            }))
                            .await;
                    }
                }
            }
        }
        "response.audio.delta" => {
            if !state.audio_suppressed {
                if let Some(b64) = event.get("delta").and_then(Value::as_str) {
                    if !b64.is_empty() {
                        let raw_bytes = base64::engine::general_purpose::STANDARD
                            .decode(b64)
                            .context("invalid base64 in Qwen-Omni response.audio.delta")?;
                        let samples = decode_pcm_s16le(&raw_bytes);
                        if !samples.is_empty() {
                            if state.active_tts_announcement {
                                state.tts_samples_24k_in_response += samples.len();
                                if !state.tts_first_audio_logged {
                                    state.tts_first_audio_logged = true;
                                    let tts_ttfb_ms = state
                                        .tts_requested_at
                                        .map(|t| round2(t.elapsed().as_secs_f64() * 1_000.0));
                                    info!(
                                        stage = "tts_first_audio_delta",
                                        unix_ms = unix_now_ms(),
                                        ?tts_ttfb_ms,
                                        samples_24k = samples.len(),
                                        "Qwen-Omni Tina first 24kHz TTS audio packet"
                                    );
                                }
                            }
                            if let Ok(dir) = std::env::var("SKY_BRIDGE_RECORD_TTS_DIR") {
                                if !dir.is_empty() {
                                    let ts = *state
                                        .tts_dump_first_unix_ms
                                        .get_or_insert_with(unix_now_ms);
                                    let _ = std::fs::create_dir_all(&dir);
                                    let path = format!("{dir}/tts_{ts}.s16le");
                                    let _ = std::fs::OpenOptions::new()
                                        .create(true)
                                        .append(true)
                                        .open(&path)
                                        .and_then(|mut f| std::io::Write::write_all(&mut f, &raw_bytes));
                                }
                            }
                            if let Some(tracer) = state.tracer.as_ref() {
                                tracer.record_omni_inbound_tts_pcm24k(raw_bytes);
                            }
                            bridge.on_tts_pcm24k_mono(samples).await;
                        }
                    }
                }
            }
        }
        "response.audio_transcript.done" => {
            let transcript = event
                .get("transcript")
                .and_then(Value::as_str)
                .or_else(|| event.get("text").and_then(Value::as_str))
                .unwrap_or("")
                .trim()
                .to_owned();
            if !transcript.is_empty() && !state.audio_suppressed {
                bridge
                    .on_control_event(OmniControlEvent::AssistantTranscriptDone { transcript })
                    .await;
            }
        }
        "response.function_call_arguments.done" => {
            let call_id = event
                .get("call_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let name = event.get("name").and_then(Value::as_str).unwrap_or("");
            let raw_args = event
                .get("arguments")
                .and_then(Value::as_str)
                .unwrap_or("{}");

            // INVARIANT 5 (#106 fix): Defer sending `conversation.item.create` (`function_call_output`)
            // until `response.done` so DashScope has committed the `function_call` output item first
            // (eliminating `Unknown function call id` races while keeping early `fc.delta` dispatch!).
            if !call_id.is_empty() && !state.pending_tool_outputs.contains(&call_id) {
                state.pending_tool_outputs.push(call_id.clone());
            }

            let now = Instant::now();
            let stream_meta = state.active_fc_streams.remove(&call_id);
            let resp_at = stream_meta
                .as_ref()
                .map(|m| m.response_created_at)
                .or(state.response_created_at)
                .unwrap_or(now);
            let fc_first_delta_ms = stream_meta.as_ref().and_then(|m| {
                m.first_delta_at
                    .map(|t| round2(t.duration_since(resp_at).as_secs_f64() * 1_000.0))
            });
            let fc_early_dispatch_ms = stream_meta.as_ref().and_then(|m| {
                m.early_dispatched_at
                    .map(|t| round2(t.duration_since(resp_at).as_secs_f64() * 1_000.0))
            });
            let fc_done_ms = round2(now.duration_since(resp_at).as_secs_f64() * 1_000.0);
            let delta_lead_ms = stream_meta.as_ref().and_then(|m| {
                m.early_dispatched_at
                    .map(|early| round2(now.duration_since(early).as_secs_f64() * 1_000.0))
            });
            let was_early_dispatched = stream_meta
                .as_ref()
                .is_some_and(|m| m.early_dispatched_at.is_some());

            if name == "ui_task_control" {
                let parsed_args = serde_json::from_str::<UiTaskControlArgs>(raw_args).ok();
                info!(
                    stage = "omni_fc_done",
                    unix_ms = unix_now_ms(),
                    call_id = %call_id,
                    was_early_dispatched,
                    ?fc_first_delta_ms,
                    ?fc_early_dispatch_ms,
                    fc_done_ms,
                    ?delta_lead_ms,
                    "Qwen-Omni function_call_arguments.done closed"
                );

                state.inflight_emitted_tool_call = true;
                state.silent_check_missed_tool_in_utterance = false;
                state.dispatched_up_to_seq =
                    state.dispatched_up_to_seq.max(state.inflight_target_seq);

                if !was_early_dispatched {
                    match parsed_args.clone() {
                        Some(args) => {
                            if matches!(
                                args.intent,
                                UiTaskIntent::Start | UiTaskIntent::Append | UiTaskIntent::Replace
                            ) {
                                state.utterance_dispatched_tool_count += 1;
                            }
                            let speech_stopped_to_tool_ms = state
                                .speech_stopped_at
                                .map(|t| round2(t.elapsed().as_secs_f64() * 1_000.0));
                            let auth_tr = current_best_transcript(state);
                            bridge
                                .on_control_event(OmniControlEvent::UiTaskControl(
                                    UiTaskControlCall {
                                        call_id: call_id.clone(),
                                        args,
                                        authoritative_transcript: auth_tr,
                                        early_from_delta: false,
                                        speech_stopped_to_tool_ms,
                                        fc_first_delta_ms,
                                        fc_early_dispatch_ms: None,
                                        fc_done_ms: Some(fc_done_ms),
                                        delta_lead_ms: Some(0.0),
                                    },
                                ))
                                .await;
                        }
                        None => {
                            warn!(raw_args, "invalid ui_task_control JSON arguments from Qwen-Omni");
                        }
                    }
                }

                bridge
                    .on_control_event(OmniControlEvent::ToolCallCompleted {
                        call_id,
                        args: parsed_args,
                        fc_first_delta_ms,
                        fc_early_dispatch_ms,
                        fc_done_ms,
                        delta_lead_ms,
                    })
                    .await;
            } else if name == "screen_note_control" {
                state.inflight_emitted_tool_call = true;
                state.silent_check_missed_tool_in_utterance = false;
                state.dispatched_up_to_seq =
                    state.dispatched_up_to_seq.max(state.inflight_target_seq);
                state.utterance_dispatched_tool_count += 1;
                match serde_json::from_str::<ScreenNoteControlArgs>(raw_args) {
                    Ok(args) => {
                        let auth_tr = current_best_transcript(state);
                        bridge
                            .on_control_event(OmniControlEvent::ScreenNoteControl(
                                ScreenNoteControlCall {
                                    call_id: call_id.clone(),
                                    args,
                                    authoritative_transcript: auth_tr,
                                },
                            ))
                            .await;
                    }
                    Err(err) => {
                        warn!(raw_args, %err, "invalid screen_note_control JSON arguments from Qwen-Omni");
                    }
                }
                bridge
                    .on_control_event(OmniControlEvent::ToolCallCompleted {
                        call_id,
                        args: None,
                        fc_first_delta_ms,
                        fc_early_dispatch_ms: None,
                        fc_done_ms,
                        delta_lead_ms: None,
                    })
                    .await;
            }
        }
        "response.done" => {
            state.response_in_progress = false;
            state.response_request_pending = false;

            let resp_status = event
                .pointer("/response/status")
                .and_then(Value::as_str)
                .unwrap_or("completed");
            if matches!(resp_status, "cancelled" | "failed") {
                state.pending_tool_outputs.clear();
            } else {
                let committed_calls: Vec<String> = state.pending_tool_outputs.drain(..).collect();
                for cid in committed_calls {
                    send_ws_json(
                        ws,
                        state.tracer.as_ref(),
                        stamp_event(json!({
                            "type": "conversation.item.create",
                            "item": {
                                "type": "function_call_output",
                                "call_id": cid,
                                "output": "{\"ok\":true}"
                            }
                        })),
                    )
                    .await?;
                }
            }

            if state.active_tts_announcement {
                let tts_total_ms = state
                    .tts_requested_at
                    .map(|t| round2(t.elapsed().as_secs_f64() * 1_000.0));
                info!(
                    stage = "tts_response_done",
                    unix_ms = unix_now_ms(),
                    ?tts_total_ms,
                    total_samples_24k = state.tts_samples_24k_in_response,
                    "Qwen-Omni Tina TTS response completed"
                );
                state.active_tts_announcement = false;
            }

            let prev_target_seq = state.inflight_target_seq;
            let prev_kind = state.inflight_response_kind;
            let prev_emitted_tool = state.inflight_emitted_tool_call;
            if prev_kind == QueuedResponseKind::SilentToolCheck && !prev_emitted_tool {
                state.silent_check_missed_tool_in_utterance = true;
                info!(
                    stage = "omni_silent_check_deferred",
                    unix_ms = unix_now_ms(),
                    target_seq = prev_target_seq,
                    dispatched_up_to_seq = state.dispatched_up_to_seq,
                    "mid-utterance silent check emitted 0 tool calls; retaining clauses for full dispatch"
                );
            }

            bridge.on_control_event(OmniControlEvent::ResponseDone).await;

            // Priority 0: deferred authoritative system completion voiceover (sent strictly AFTER `function_call_output`).
            if let Some(sys_text) = state.pending_system_announcement.take() {
                state.queued_response = QueuedResponseKind::None;
                send_system_announcement_now(ws, state, &sys_text).await?;
                return Ok(());
            }

            // Priority 1: explicitly queued system announcement or spoken reply.
            let queued = std::mem::replace(&mut state.queued_response, QueuedResponseKind::None);
            if queued != QueuedResponseKind::None {
                request_omni_response(ws, state, queued).await?;
                return Ok(());
            }

            // Priority 2: a NEW completed ASR clause arrived while the previous tool response was in flight.
            if state.committed_item_seq > prev_target_seq
                && state.asr_completed_seqs.contains(&state.committed_item_seq)
            {
                maybe_dispatch_mid_utterance_clause(
                    ws,
                    state,
                    state.committed_item_seq,
                    "response_done_backlog",
                )
                .await?;
                if state.response_in_progress || state.response_request_pending {
                    return Ok(());
                }
            }

            // If this silent check ran at end-of-utterance and still missed emitting a tool call on an
            // actionable GUI command, immediately recover once before marking utterance settled!
            if state.emit_settled_on_response_done
                && !state.user_currently_speaking
                && prev_kind == QueuedResponseKind::SilentToolCheck
                && !prev_emitted_tool
                && state.dispatched_up_to_seq < state.committed_item_seq
            {
                let rem = undispatched_clauses_text(state);
                if is_actionable_gui_clause(&rem) && state.silent_check_missed_tool_in_utterance {
                    state.silent_check_missed_tool_in_utterance = false;
                    let hint = if state.utterance_dispatched_tool_count > 0 {
                        "append"
                    } else {
                        "start"
                    };
                    send_silent_tool_reminder(ws, state.tracer.as_ref(), &rem, hint).await?;
                    request_omni_response(ws, state, QueuedResponseKind::SilentToolCheck).await?;
                    return Ok(());
                }
            }

            if state.emit_settled_on_response_done && !state.user_currently_speaking {
                state.emit_settled_on_response_done = false;
                state.utterance_dispatched_tool_count = 0;
                state.silent_check_missed_tool_in_utterance = false;
                bridge
                    .on_control_event(OmniControlEvent::UtteranceSettled)
                    .await;
            }
        }
        "error" => {
            let msg = event
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("unknown Qwen-Omni error");
            let scrubbed = redact_secrets(msg, config.api_key.expose());
            if scrubbed.contains("Cannot create response while another response is in progress") {
                state.response_request_pending = false;
                if state.queued_response == QueuedResponseKind::None {
                    state.queued_response = if state.active_tts_announcement {
                        QueuedResponseKind::SystemAnnouncement
                    } else {
                        QueuedResponseKind::SilentToolCheck
                    };
                }
            } else if scrubbed.contains("Cancellation failed")
                || scrubbed.contains("no active response")
            {
                debug!(message = %scrubbed, "benign Qwen-Omni cancel notice");
            } else {
                warn!(message = %scrubbed, "Qwen-Omni Realtime error event");
                bridge
                    .on_control_event(OmniControlEvent::Warning { message: scrubbed })
                    .await;
            }
        }
        _ => {}
    }

    Ok(())
}

fn current_best_transcript(state: &OmniConnectionState) -> String {
    if !state.utterance_accumulated_transcript.is_empty() {
        if !state.latest_stash.is_empty()
            && !state
                .utterance_accumulated_transcript
                .contains(&state.latest_stash)
        {
            join_clause_text(&state.utterance_accumulated_transcript, &state.latest_stash)
        } else {
            state.utterance_accumulated_transcript.clone()
        }
    } else if !state.authoritative_transcript.is_empty() {
        state.authoritative_transcript.clone()
    } else {
        state.latest_stash.clone()
    }
}

fn join_clause_text(prefix: &str, next: &str) -> String {
    let p = prefix.trim();
    let n = next.trim();
    if p.is_empty() {
        n.to_owned()
    } else if n.is_empty() || p.ends_with(n) {
        p.to_owned()
    } else {
        format!("{p} {n}")
    }
}

fn append_i16_le(buf: &mut Vec<u8>, samples: &[i16]) {
    buf.reserve(samples.len() * 2);
    for &s in samples {
        buf.extend_from_slice(&s.to_le_bytes());
    }
}

fn decode_pcm_s16le(bytes: &[u8]) -> Vec<i16> {
    bytes
        .chunks_exact(2)
        .map(|pair| i16::from_le_bytes([pair[0], pair[1]]))
        .collect()
}

async fn send_ws_json(
    ws: &mut WsStream,
    tracer: Option<&SessionModelTracer>,
    value: Value,
) -> Result<()> {
    ws.send(Message::Text(value.to_string().into())).await?;
    if let Some(t) = tracer {
        t.record_omni_outbound_json(value);
    }
    Ok(())
}

pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn stamp_event(mut event: Value) -> Value {
    if let Some(obj) = event.as_object_mut() {
        let now_ms = unix_now_ms();
        obj.insert(
            "event_id".into(),
            Value::String(format!("evt_{now_ms}_{}", Uuid::new_v4())),
        );
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct MockBridge {
        tts_samples: Mutex<Vec<i16>>,
        stash_labels: Mutex<Vec<String>>,
        events: Mutex<Vec<OmniControlEvent>>,
    }

    #[async_trait]
    impl OmniSessionBridge for MockBridge {
        async fn on_tts_pcm24k_mono(&self, samples: Vec<i16>) {
            self.tts_samples.lock().await.extend(samples);
        }

        async fn on_hud_stash_label(&self, stash: String) {
            self.stash_labels.lock().await.push(stash);
        }

        async fn on_control_event(&self, event: OmniControlEvent) {
            self.events.lock().await.push(event);
        }
    }

    #[test]
    fn session_update_enforces_tina_and_clause_gated_server_vad() {
        let payload = build_session_update_event("Tina");
        assert_eq!(payload.pointer("/session/voice"), Some(&json!("Tina")));
        assert_eq!(
            payload.pointer("/session/turn_detection/type"),
            Some(&json!("server_vad"))
        );
        assert_eq!(
            payload.pointer("/session/turn_detection/prefix_padding_ms"),
            Some(&json!(200))
        );
        assert_eq!(
            payload.pointer("/session/turn_detection/silence_duration_ms"),
            Some(&json!(300))
        );
        assert_eq!(
            payload.pointer("/session/turn_detection/create_response"),
            Some(&json!(false))
        );
        assert_eq!(
            payload.pointer("/session/turn_detection/interrupt_response"),
            Some(&json!(false))
        );
        assert_eq!(
            payload.pointer("/session/tools/0/name"),
            Some(&json!("ui_task_control"))
        );
    }

    #[test]
    fn semantic_clause_gate_holds_dangling_context_and_unlocks_action_clauses() {
        // Dangling context preambles / courtesy / readout tails must NOT trigger early dispatch!
        assert!(!is_actionable_gui_clause("请在左侧工单控制台中。"));
        assert!(!is_actionable_gui_clause("现在请在右侧计算器上。"));
        assert!(!is_actionable_gui_clause("很好。"));
        assert!(!is_actionable_gui_clause("并告诉我结果。"));
        assert!(!is_actionable_gui_clause(
            "What text is on the blue button on screen?"
        ));
        assert!(!is_actionable_gui_clause("蓝色按钮上显示什么？"));
        assert!(is_readout_or_courtesy_tail("并告诉我结果。"));

        // Dangling arithmetic expressions missing their right-hand numeric operand must HOLD!
        assert!(!is_actionable_gui_clause("现在请在右侧计算器上计算。"));
        assert!(!is_actionable_gui_clause("现在请在右侧计算器上计算一百三十七。"));
        assert!(!is_actionable_gui_clause(
            "很好。 现在请在右侧计算器上计算一百三十七乘。"
        ));
        assert!(!is_actionable_gui_clause("现在请在右侧计算器上计算 137 乘以"));

        // Ongoing mid-phrase ASCII literal dictation detection:
        assert!(is_ongoing_partial_text_dictation(
            "在备注框输入 Skydive Virtual"
        ));
        assert!(is_ongoing_partial_text_dictation("在备注框输入Skydiver。"));
        assert!(!is_ongoing_partial_text_dictation(
            "在备注框输入 Skydive Virtual Screen OK，然后点击提交工单。"
        ));

        // Complete actionable GUI clauses MUST trigger mid-utterance dispatch (even if ASR drops "点")!
        assert!(is_actionable_gui_clause(
            "请在左侧工单控制台中。 点击高优 P1 按钮。"
        ));
        assert!(is_actionable_gui_clause(
            "请在左侧工单控制台中。 击高优P一按钮。"
        ));
        assert!(is_actionable_gui_clause(
            "在备注框输入 Skydive Virtual Screen OK"
        ));
        assert!(is_actionable_gui_clause("然后点击提交工单。"));
        assert!(is_actionable_gui_clause(
            "现在请在右侧计算器上计算 137 乘以 42。"
        ));
        assert!(is_actionable_gui_clause(
            "很好。 现在请在右侧计算器上计算一百三十七乘以四十二，并告诉我结果。"
        ));
        assert!(is_actionable_gui_clause(
            "Click Target Beta and type hello rust skydive"
        ));
    }

    #[test]
    fn incremental_fc_delta_parser_extracts_intent_and_goal_before_closing_brace() {
        let partial_1 = r#"{"intent": "start", "goal": "点击高优 "#;
        assert!(try_extract_early_ui_task_control(partial_1).is_none());

        let partial_2 =
            r#"{"intent": "append", "goal": "在备注框输入 \"Skydive\" Virtual Screen OK""#;
        let extracted = try_extract_early_ui_task_control(partial_2).expect("goal quote closed");
        assert_eq!(extracted.intent, UiTaskIntent::Append);
        assert_eq!(
            extracted.goal.as_deref(),
            Some("在备注框输入 \"Skydive\" Virtual Screen OK")
        );
    }

    #[tokio::test]
    async fn enforces_audio_first_image_gating_early_fc_delta_and_tool_output_closure() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (server_events_tx, mut server_events_rx) = mpsc::unbounded_channel::<Value>();

        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();

            ws.send(Message::Text(
                json!({"type": "session.created", "session": {"id": "sess_mock_1"}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                if let Message::Text(t) = msg {
                    let v: Value = serde_json::from_str(&t).unwrap();
                    let typ = v.get("type").and_then(Value::as_str).unwrap_or("").to_owned();
                    let _ = server_events_tx.send(v);

                    if typ == "input_audio_buffer.append" {
                        ws.send(Message::Text(
                            json!({
                                "type": "conversation.item.input_audio_transcription.delta",
                                "stash": "Click Target Beta"
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        ws.send(Message::Text(
                            json!({
                                "type": "response.created"
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        let pcm24k_bytes: Vec<u8> = [1000i16, -1000i16, 2500i16]
                            .iter()
                            .flat_map(|s| s.to_le_bytes())
                            .collect();
                        ws.send(Message::Text(
                            json!({
                                "type": "response.audio.delta",
                                "delta": base64::engine::general_purpose::STANDARD.encode(&pcm24k_bytes)
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        ws.send(Message::Text(
                            json!({
                                "type": "response.output_item.added",
                                "item": {
                                    "type": "function_call",
                                    "call_id": "call_abc_123",
                                    "name": "ui_task_control"
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        // Stream delta containing closed `intent` + `goal` BEFORE `exact_text` & `.done`!
                        ws.send(Message::Text(
                            json!({
                                "type": "response.function_call_arguments.delta",
                                "call_id": "call_abc_123",
                                "delta": "{\"intent\":\"start\",\"goal\":\"Click Target Beta\""
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        tokio::time::sleep(Duration::from_millis(15)).await;

                        ws.send(Message::Text(
                            json!({
                                "type": "response.function_call_arguments.delta",
                                "call_id": "call_abc_123",
                                "delta": ",\"exact_text\":[\"hello\"]}"
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        ws.send(Message::Text(
                            json!({
                                "type": "response.function_call_arguments.done",
                                "call_id": "call_abc_123",
                                "name": "ui_task_control",
                                "arguments": "{\"intent\":\"start\",\"goal\":\"Click Target Beta\",\"exact_text\":[\"hello\"]}"
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        ws.send(Message::Text(
                            json!({
                                "type": "response.done",
                                "response": {
                                    "status": "completed"
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                }
            }
        });

        let bridge = Arc::new(MockBridge::default());
        let client = OmniRealtimeClient::spawn(
            OmniClientConfig {
                ws_url: format!("ws://{addr}/api-ws/v1/realtime"),
                api_key: SecretApiKey::new("test_placeholder_key"),
                model: "qwen3.8-omni-flash-realtime".into(),
                voice: "Tina".into(),
                image_interval: Duration::from_millis(1000),
                tracer: None,
                voice_protocol: VoiceProtocol::DashScopeRealtime,
                speech_helper: None,
            },
            bridge.clone(),
        )
        .unwrap();

        client.push_screen_jpeg(vec![0xFF, 0xD8, 0xAA, 0xFF, 0xD9]);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(client.audio_chunks_sent(), 0);
        assert!(server_events_rx.try_recv().is_err());

        client.push_audio_pcm16k_mono(&vec![42i16; 320]);

        let ev1 = tokio::time::timeout(Duration::from_secs(2), server_events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev1.get("type").and_then(Value::as_str), Some("session.update"));

        let ev2 = tokio::time::timeout(Duration::from_secs(2), server_events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ev2.get("type").and_then(Value::as_str),
            Some("input_audio_buffer.append")
        );

        let ev3 = tokio::time::timeout(Duration::from_secs(2), server_events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ev3.get("type").and_then(Value::as_str),
            Some("input_image_buffer.append")
        );

        let ev4 = tokio::time::timeout(Duration::from_secs(2), server_events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            ev4.get("type").and_then(Value::as_str),
            Some("conversation.item.create")
        );
        assert_eq!(
            ev4.pointer("/item/type").and_then(Value::as_str),
            Some("function_call_output")
        );

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(*bridge.tts_samples.lock().await, vec![1000, -1000, 2500]);
        assert_eq!(*bridge.stash_labels.lock().await, vec!["Click Target Beta"]);

        let events = bridge.events.lock().await;
        // Must emit UiTaskControl EXACTLY ONCE (from early fc.delta, NOT duplicated on fc.done!)
        let ui_calls: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                OmniControlEvent::UiTaskControl(c) => Some(c),
                _ => None,
            })
            .collect();
        assert_eq!(ui_calls.len(), 1);
        assert!(ui_calls[0].early_from_delta);
        assert_eq!(ui_calls[0].args.intent, UiTaskIntent::Start);
        assert_eq!(ui_calls[0].args.goal.as_deref(), Some("Click Target Beta"));

        // And ToolCallCompleted carries positive `delta_lead_ms` + trailing `exact_text`!
        assert!(events.iter().any(|e| matches!(
            e,
            OmniControlEvent::ToolCallCompleted {
                args: Some(a),
                delta_lead_ms: Some(lead),
                ..
            } if a.exact_text == vec!["hello".to_owned()] && *lead > 5.0
        )));

        client.shutdown();
    }
}
