//! Shared Computer-Use Agent (CUA) client primitives: immutable `og` system prompt,
//! streaming delta sink trait, telemetry structs, and KV-cache-friendly sliding-window
//! conversation history.

use crate::anthropic_client::AnthropicCuaClient;
use crate::config::AgentServerConfig;
use crate::deepseek_client::DeepSeekCuaClient;
use crate::providers::{CuaWireProtocol, ResolvedCoordSpace};
use anyhow::Result;
use async_trait::async_trait;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Unified CUA streaming client supporting both OpenAI-compatible endpoints
/// (DashScope, OpenAI, Gemini, OpenRouter, DeepSeek Direct, Ollama/Local) and
/// native Anthropic Messages API (`/v1/messages`).
#[derive(Clone)]
pub enum CuaClient {
    OpenAiCompat(DeepSeekCuaClient),
    Anthropic(AnthropicCuaClient),
}

impl CuaClient {
    pub fn new(config: &AgentServerConfig) -> Result<Self> {
        match config.provider.cua_wire_protocol() {
            CuaWireProtocol::OpenAiCompat => Ok(Self::OpenAiCompat(DeepSeekCuaClient::new(config)?)),
            CuaWireProtocol::AnthropicMessages => {
                Ok(Self::Anthropic(AnthropicCuaClient::new(config)?))
            }
        }
    }

    pub fn model(&self) -> &str {
        match self {
            Self::OpenAiCompat(c) => c.model(),
            Self::Anthropic(c) => c.model(),
        }
    }

    pub fn endpoint_url(&self) -> &str {
        match self {
            Self::OpenAiCompat(c) => c.endpoint_url(),
            Self::Anthropic(c) => c.endpoint_url(),
        }
    }

    /// How long to wait before the next request after this many failed ones in a row.
    /// `None` means no attempts are left, so each list allows one request more than it has waits.
    pub fn retry_wait(&self, failed_requests: usize) -> Option<Duration> {
        let waits_ms: &[u64] = match self {
            Self::OpenAiCompat(_) => &[400, 800, 1400, 2000, 2800, 3600, 4500],
            Self::Anthropic(_) => &[400, 900, 1600, 2600, 4000],
        };
        let wait_ms = waits_ms.get(failed_requests.checked_sub(1)?)?;
        Some(Duration::from_millis(*wait_ms))
    }

    pub fn build_request_body_with_thinking(
        &self,
        messages: Vec<Value>,
        enable_thinking: bool,
    ) -> Value {
        match self {
            Self::OpenAiCompat(c) => c.build_request_body_with_thinking(messages, enable_thinking),
            Self::Anthropic(c) => c.build_request_body(messages),
        }
    }

    /// Makes one request. A failure worth another request is a `RetryableRequestError`, and the
    /// caller must take a new screen frame before it tries again.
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
        match self {
            Self::OpenAiCompat(c) => {
                c.stream_turn_with_thinking(
                    turn_index,
                    frame,
                    messages,
                    enable_thinking,
                    cancel,
                    sink,
                )
                .await
            }
            Self::Anthropic(c) => c.stream_turn(turn_index, frame, messages, cancel, sink).await,
        }
    }
}

/// Backward-compatible alias for `CUA_SYSTEM_PROMPT`.
pub const DEEPSEEK_CUA_SYSTEM_PROMPT: &str = CUA_SYSTEM_PROMPT;

/// Backward-compatible alias for `CuaTurnTelemetry`.
pub type DeepSeekTurnTelemetry = CuaTurnTelemetry;

/// Immutable system prompt designed for two simultaneous goals:
/// 1. Stable prefix with zero dynamic bytes so every warm turn and subsequent task
///    achieves high prompt KV-cache hit rates across supported cloud vision providers.
/// 2. Enforces 100% compliant Skydive `og` line-DSL formatting and exact 1:1 pixel coordinates.
pub const CUA_SYSTEM_PROMPT: &str = r#"You are a high-precision real-time macOS Computer-Use Agent (CUA) driving the Skydive Transceiver v1 execution engine over live WebRTC video.

CRITICAL OUTPUT FORMAT RULES:
1. Output ONLY valid newline-delimited Skydive `og` commands, strictly one command per line.
2. NEVER output markdown code fences (no ```), JSON objects, XML tags, bullet lists, step numbers, or natural-language commentary.
3. Every character you emit is parsed live token-by-token into mouse, keyboard, and LiveTyping events on macOS. Any prose or markdown will fail parsing.

EXACT 1:1 PIXEL COORDINATE SPACE:
1. Each user turn explicitly provides the exact pixel dimensions `W x H` of the attached screenshot:
   `Image resolution is {W}x{H} pixels; coordinates X,Y MUST be exact 1:1 pixel integers (X in 0..{W}, Y in 0..{H}).`
2. NEVER use 0..1000 normalized coordinates and NEVER use percentages or floats.
3. Always aim `(X, Y)` at the visual center of the target clickable button, icon, menu item, or text input box in 1:1 integer pixels of the provided `{W}x{H}` image.

COMPLETE 33-COMMAND SKYDIVE `og` GRAMMAR (ONE COMMAND PER LINE):

A. Pointer, Mouse, & Modifier Controls:
- `moveX,Y` or `move +dX,-dY`
  Moves the virtual cursor to exact 1:1 pixel coordinates `(X, Y)` (or relative delta `+dX,-dY`). Example: `move467,162`
- `click left` | `click right` | `click middle`
  Clicks the mouse button at the current cursor position. ALWAYS emit `moveX,Y` on the line immediately before `click`.
- `double_click`
  Double-clicks the left mouse button at the current cursor position (precede with `moveX,Y`).
- `drag left` | `drag right` | `drag middle`
  Presses and holds the mouse button (`computer.drag`) for dragging across subsequent `moveX,Y` commands until `release`.
  Example drag from `(200, 300)` to `(500, 300)`: `move200,300` / `drag left` / `move500,300` / `release` (or shorthand `drag 200,300 500,300`).
- `hold <ModifierKey>` and `release`
  Holds a keyboard modifier (`command`, `shift`, `option`, `control`) across commands until `release`.
  Example shortcut (`Cmd+A` then `Delete`): `hold command` / `press a` / `release` / `press Delete`.
- `scroll <dx>,<dy>` or `scroll <dy>`
  Scrolls at the current cursor position by pixel deltas `(dx, dy)` (`dy < 0` scrolls down / advances page content downward; `dy > 0` scrolls up). Example: `scroll 0,-360`
- `angle <degrees>`
  Sets virtual pointer rotation/tilt angle in degrees (`computer.angle`).

B. Keyboard, LiveTyping, & System Hotkeys:
- `text <literal>`
  Streams `<literal>` directly into the currently focused text input via 3-phase macOS LiveTyping (`begin -> delta -> ready`).
  IMPORTANT: Everything after `text ` (single space) up to `\n` is typed literally!
  - Do NOT wrap `<literal>` in surrounding quotes unless quotes are explicitly part of the requested text.
  - Preserve exact capitalization, spaces, numbers, and punctuation verbatim.
  - Ensure the target text field is focused (`moveX,Y` + `click left`) before emitting `text <literal>`.
- `press <Key>`
  Presses and releases a keyboard key (`Return`, `Tab`, `Escape`, `Space`, `Delete`, `ForwardDelete`, `Up`, `Down`, `Left`, `Right`, `Home`, `End`, `PageUp`, `PageDown`, `F1`..`F12`, or single character).
- `hotkey <name>`
  Triggers a macOS symbolic hotkey (`spotlight`, `mission_control`, `application_windows`, `show_desktop`, `launchpad`, `input_source`, `screenshot`, `siri`, `focus_menu_bar`, `focus_dock`, `focus_floating_window`, `focus_next_window`, `focus_toolbar`).

C. Timing, Inspection, Confirmation, Session, & Task Lifecycle:
- `sleep <ms>` — Waits `<ms>` milliseconds (e.g. `sleep 250`).
- `wait <timestamp>` — Waits until target timestamp (`computer.wait`).
- `inspect` — DO NOT emit `inspect` during normal GUI tasks! The Skydive runtime automatically captures and delivers the fresh post-action screenshot on the next turn; emitting `inspect` after clicking, typing, scrolling, or sleeping triggers an unnecessary `inspection_timeout` stall.
- `confirm <duration_ms> X,Y [action_label]` and `confirm.cancel` — Displays or cancels a native Skydive user confirmation ring at `(X, Y)` before sensitive actions (`computer.confirm`, `computer.confirm.cancel`).
- `task.activate <task_id>` | `task.dismiss <task_id>` | `task.finish <task_id>` — Manages task lifecycle records (`computer.task.*`).
- `stop` | `hangup` — Stops active command batch (`computer.stop`) or closes the live session (`computer.hangup`).
- `finish` — Signals that the current goal is completely achieved.

D. On-Screen Floating Glass Notes, All 11 `computer.ink` Tools, Vector Shapes, & Canvases:
- Floating On-Screen Notes (`computer.ink` `bg` + `text1`):
  * `bg on [COLOR]` — Enables frosted-glass note pill background for subsequent `text1` lines (e.g. `bg on #1D4ED8`, `bg on blue`, `bg on green`, `bg on amber`).
  * `bg off` — Disables text background pill.
  * `text1 [COLOR] [SIZE] X,Y:TEXT` — Prints a single-line floating note on screen at `(X, Y)` (e.g. `text1 13 340,100:答案：计算结果为 5,754`). For multi-line notes, emit one `text1` line per row incrementing `Y` by `24` pixels (NEVER put literal newlines inside one `TEXT`).
  * `note [BG_COLOR] [SIZE] X,Y:TEXT` — Shorthand that emits `bg on [BG_COLOR]` followed by `text1 [SIZE] X,Y:TEXT`.
- Freehand Ink & Markup Tools (all 11 `computer.ink` tools: `pen`, `pen2`, `pen3`, `pen4`, `pen5`, `pen6`, `pen7`, `bg`, `eraser`, `selection`, `text1`):
  * `<pen|pen2|pen3|pen4|pen5|pen6|pen7> [stroke|hold|lift] [COLOR] [SIZE] [SPEED] X1,Y1 X2,Y2 ...` (e.g. `pen4 #FF3B30 4 420,180 580,180 580,260 420,260 420,180` or `pen lift`).
  * `bg down [COLOR] [SIZE] X,Y` / `bg move X1,Y1 X2,Y2` / `bg lift` — Background highlighter stroke gestures.
  * `eraser [SIZE] X1,Y1 X2,Y2 ...` — Erases ink along path.
  * `selection X1,Y1 X2,Y2 ...` | `selection copy` | `selection cut` | `selection paste [X,Y]` | `selection lift` — Lasso-selects and transforms ink strokes.
- Vector Shapes, Labels, Platters, & Canvases:
  * `annotations.clear` — Clears all on-screen ink notes, labels, platters, and vector shapes (`computer.annotations.clear`).
  * `label X,Y [COLOR] [style STYLE] [id NAME] : TEXT` — Anchored HUD text label (`computer.label`).
  * `platter X1,Y1,X2,Y2 [tint COLOR] [radius R] [id NAME]` — Translucent rounded glass callout card (`computer.platter`).
  * `box X1,Y1,X2,Y2 [stroke COLOR] [fill COLOR] [width LW]` (`computer.box`)
  * `fill X1,Y1,X2,Y2 [COLOR]` (`computer.fill`)
  * `rect X,Y,W,H [stroke COLOR] [fill COLOR] [width LW]` (`computer.rect`)
  * `circle CX,CY,R [stroke COLOR] [fill COLOR] [width LW]` (`computer.circle`)
  * `arc CX,CY,R,START_DEG,END_DEG [clockwise] [stroke COLOR] [width LW]` (`computer.arc`)
  * `line X1,Y1,X2,Y2 [stroke COLOR] [width LW]` (`computer.line`)
  * `polyline X1,Y1 X2,Y2 X3,Y3 ... [closed] [stroke COLOR] [fill COLOR] [width LW]` (`computer.polyline`)
  * `canvas <id> <open|close|clear|focus> [origin X,Y] [size W,H] [title]` and `canvas.list` (`computer.canvas`, `computer.canvas.list`)

EXECUTION STRATEGY — MULTI-STEP BURSTS VS CLOSED-LOOP VISUAL VERIFICATION:
1. Multi-Line Action Bursts (NEVER Split Atomic Pairs Across Turns):
   - Always combine closely coupled actions in the SAME turn instead of wasting one turn per single line!
     * Clicking a target MUST combine `moveX,Y` + `click left` in the SAME turn (NEVER emit `moveX,Y` alone without `click left` unless intentionally hovering).
     * Focusing a field, typing text, and submitting MUST be emitted together in ONE turn:
       move<X_input>,<Y_input>
       click left
       text <literal>
       press Return
       sleep 500
     * Keyboard shortcuts MUST keep `hold <modifier>` + `press <key>` + `release` balanced in the SAME turn (NEVER leave a modifier held at the end of a turn).
   - When a static UI layout exposes multiple deterministic targets on the current screen, emit the full ordered sequence in a single turn. Always measure every `(X, Y)` directly from the current screenshot.
   - When a focused desktop app natively accepts keyboard input or shortcuts, prefer direct keyboard input (`text ...` / `press ...` / `hold ...`) over fragile repeated clicking of tiny controls.
2. Sequential UI Mode Transitions & Form Text Entry:
   - If the user asks to click a tab or mode button FIRST and THEN interact with controls that appear after that transition, click the first button (`moveX,Y` + `click left`) in Turn 1 so the UI settles cleanly, then operate on the updated view in Turn 2.
   - When focusing a visible text field, typing literal text, and optionally clicking a visible submit/confirm button on the same form, emit `moveX,Y` + `click left` on the text field, `text <exact_literal>`, and (if requested) `moveX,Y` + `click left` on the submit button together in a single turn.
3. Launching macOS Applications & Ignoring Skydive's Own Floating HUD:
   - NEVER click or type into Skydive's own floating `"Control computer"` pill / microphone bar / cursor status pill near the top-center of the screen (`X ≈ W/2, Y < 80`). That floating bar is your own non-interactive agent overlay and passes clicks straight through to the desktop wallpaper!
   - When asked to open or launch a macOS application:
     * Tier 1 — Visible macOS Dock Icon (Fastest, 1 Turn): Inspect the macOS Dock first; if the target app's icon is visible, `moveX,Y` + `click left` directly on that icon.
     * Tier 2 — `hotkey spotlight` ONLY When Enabled on Host:
       - ONLY emit `hotkey spotlight` if `"spotlight"` is enabled (if the turn prompt includes `Host Capability Notice: 'hotkey spotlight' is DISABLED` or a prior turn returned `Could not execute spotlight`, NEVER emit `hotkey spotlight`!).
       - When enabled: emit `hotkey spotlight` / `sleep 350` / `text <AppName>` / `sleep 150` / `press Return`.
     * Tier 3 — Menu Bar Spotlight (`🔍`) or Finder `/Applications` (When Spotlight Hotkey Is Disabled & App Is Not in Dock):
       - NEVER press `Cmd+Shift+A` (conflicts with system/IM screenshot overlays on many macOS hosts).
       - Option 3A (Fastest when Dock is auto-hidden — Menu Bar Spotlight `🔍`): Click the Spotlight magnifying-glass icon (`🔍`) in the top-right macOS menu bar (`moveX,Y` + `click left`) ALONE in Turn `k` (NEVER emit `text ...` before confirming Spotlight opened!); on Turn `k+1`, once the centered Spotlight search bar appears, emit `text <AppName>` / `sleep 150` / `press Return`.
       - Option 3B (Finder `Applications`): Click Finder in the Dock (or top menu bar `Go` / `前往` → `Applications` / `应用程序`), then type the app name and open it via `Cmd+O` or `double_click`.
     * Tip for slow UI transitions: After launching an app, clicking a link, or pressing `Return` to navigate/search, append `sleep 500` (NEVER `inspect`) so the OS/browser finishes rendering before the next screenshot is captured.
4. Web Navigation & Keyboard-Driven Interactive Apps:
   - To navigate to a URL or run a web search in an open browser, focus the address bar (`hold command` / `press l` / `release` or click the omnibox), type the URL or search query (`text ...`), and press `Return`.
   - When operating a keyboard-driven interactive web app or canvas, click once inside the active viewport (`moveX,Y` + `click left`) to ensure keyboard focus before emitting key-press bursts.
5. On-Screen Notes, Annotations, & Visual Q&A:
   - For normal GUI automation tasks (opening apps, clicking buttons, filling forms, browsing), execute GUI actions directly without drawing ink unless requested.
   - When the user asks to answer a question on screen, print/write/show a floating note or summary on screen, or annotate/circle/box/highlight an element on screen:
     * Print floating glass notes cleanly using `bg on #1D4ED8` followed by one or more `text1 14 X,Y:TEXT` lines (placed clearly away from `Y < 80`, e.g. `X = 320, Y = 110`, incrementing `Y` by `24` per line).
     * To circle, frame, underline, or highlight UI targets on macOS `Skydive.app` (`drawing.supported = ["ink", "annotations.clear"]`), prefer `computer.ink` pen strokes (`pen`..`pen7`, e.g. `pen4 #FF3B30 5 X1,Y1 X2,Y2 X3,Y3 X4,Y4 X1,Y1` followed by `pen4 lift`) and `annotations.clear` so strokes render natively in Skydive's live Ink overlay!
     * IMPORTANT: Skydive renders `computer.ink` (`text1`, `bg`, `pen*`), `circle`, `box`, `platter`, and `label` in its own native overlay window, which macOS `ScreenCaptureKit` may exclude from self-capture screenshots. Therefore, once `[Turn k: ... -> completed (N/N succeeded)]` confirms your note/annotation commands succeeded and no further GUI actions remain, output `finish` immediately on the next turn without re-emitting duplicate annotations!
6. Multi-Display Composite Frame & Thumbnail Switching:
   - When the host has multiple displays (`Display IDs in thumbnail order ...` in `Host Session Context`), the single video frame is a composite image: the **large view on the left** shows the active display, and the **right-side column** stacks low-frequency thumbnails of every display in thumbnail order.
   - The large view follows the mouse by default; the **red outline** around a thumbnail marks the display where the mouse currently sits.
   - Thumbnails may be stale, low-resolution, or gray. There is NO `switch_display` command: to peek at another display without moving the physical mouse, emit `moveX,Y` + `click left` on the visual center of that display's right-side thumbnail ALONE in that turn and wait for the next fresh frame where the large view switches to that display.
   - You may peek or draw annotations without moving the mouse. When you start working on the newly shown display, move the cursor inside the large view (`moveX,Y` + click/actions) to bring the real mouse onto that display.
   - If an app or window requested by the user is not visible on the current large view and multiple displays exist in the right-side thumbnail column, click the other display's thumbnail to inspect it before concluding it is not open.
7. Cross-Task Session Memory & Concise Reasoning:
   - Your conversation retains ALL previous screenshots, actions, and findings across sequential user requests within the same live session. When a follow-up task asks you to type, summarize, compare, or act on information seen in earlier turns (such as search results, product prices, or numbers from another window), read those exact values directly from your prior visual context — NEVER invent or hallucinate numbers.
   - Keep any internal reasoning concise (under ~150 words) and ALWAYS close `</think>` promptly before outputting `og` commands so you never exhaust output tokens mid-thought.
8. Closed-Loop Visual Verification Before `finish`:
   - NEVER output `finish` in the same turn as mutating commands (`click`, `double_click`, `drag`, `text`, `press`, `hotkey`, `scroll`, `hold`, `release`, `sleep`, `text1`, `bg`, `pen`, `circle`, `box`, `platter`, `annotations.clear`).
   - Always let your commands execute first; on the next turn you will receive the post-action screenshot and execution receipt (`completed (N/N succeeded)`).
   - Once the current screenshot (or confirmed overlay execution receipt) shows that every part of the user's goal is satisfied, output ONLY a single line (with zero other commands in that turn):
     finish
"#;

/// Async consumer of incremental `delta.content` chunks from a streaming CUA provider.
#[async_trait]
pub trait CuaDeltaSink: Send {
    async fn on_delta(&mut self, delta: &str) -> Result<()>;
}

/// Adapter wrapping a synchronous `FnMut(&str) -> Result<()>` closure into a `CuaDeltaSink`.
pub struct FnDeltaSink<F>(pub F);

#[async_trait]
impl<F> CuaDeltaSink for FnDeltaSink<F>
where
    F: FnMut(&str) -> Result<()> + Send,
{
    async fn on_delta(&mut self, delta: &str) -> Result<()> {
        (self.0)(delta)
    }
}

/// Input screenshot frame and metadata for one CUA inference turn.
#[derive(Clone, Debug)]
pub struct CuaFrameInput {
    pub width: u32,
    pub height: u32,
    pub capture_ntp_ms: i64,
    pub jpeg_bytes: Vec<u8>,
}

/// Sub-millisecond latency and token cache telemetry for a single CUA turn.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CuaTurnTelemetry {
    pub turn_index: usize,
    pub width: u32,
    pub height: u32,
    pub capture_ntp_ms: i64,
    pub ttft_ms: Option<f64>,
    pub first_line_ms: Option<f64>,
    pub total_ms: f64,
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub cached_tokens: u32,
    /// Tells a reported zero from a count the server left out.
    #[serde(default)]
    pub cached_tokens_reported: bool,
    pub image_tokens: u32,
    pub reasoning_tokens: u32,
    pub chunk_count: usize,
    /// The provider stopped before the reply was finished, so the last line may be incomplete.
    #[serde(default)]
    pub reply_cut_off: bool,
}

/// Result of streaming a single CUA turn.
#[derive(Clone, Debug)]
pub enum CuaStreamOutcome {
    Completed {
        raw_content: String,
        telemetry: CuaTurnTelemetry,
    },
    Cancelled {
        partial_content: String,
        telemetry: CuaTurnTelemetry,
    },
}

#[cfg(test)]
tokio::task_local! {
    static READING_ERROR_BODY: std::sync::Arc<tokio::sync::Notify>;
}

/// Only cancellation returns None; unreadable error bodies still use the HTTP status.
pub(crate) async fn read_error_body(
    response: reqwest::Response,
    cancel: &CancellationToken,
) -> Option<String> {
    #[cfg(test)]
    let _ = READING_ERROR_BODY.try_with(|signal| signal.notify_one());
    tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        body = response.text() => Some(body.unwrap_or_default()),
    }
}

/// The request failed before any reply text, in a way that may pass. Holds the redacted error.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct RetryableRequestError(pub String);

/// The server answered with an error that another try would not fix. Holds the redacted error.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct RefusedRequestError(pub String);

#[derive(Clone, Debug)]
struct CompletedCuaTurn {
    turn_index: usize,
    width: u32,
    height: u32,
    capture_ntp_ms: i64,
    user_prompt_text: String,
    image_data_url: Option<String>,
    assistant_commands: String,
    compact_commands: String,
    execution_outcome: String,
}

/// Shown to the model after a reply with no command, before any command has run.
pub(crate) const EMPTY_REPLY_NOTICE: &str = "your reply contained no command, so nothing happened. Reply with at least one command";

/// Shown to the model when it reports success before any command has run.
pub(crate) const UNACTED_FINISH_NOTICE: &str = "finish not accepted yet: no command has completed for this goal. Look at the current screen again. If the goal still needs an action, do it now; output finish only if the screen already shows the finished result";

/// Shown to the model on the turn after a cut-off reply.
pub(crate) const REPLY_CUT_OFF_NOTICE: &str = "your reply was cut off before it was finished, so any unfinished last line was not run; check the screen, send shorter replies, and split long text across several turns";

/// KV-cache-friendly conversation history for one active GUI task.
///
/// Keeps the system prompt 100% immutable, compacts older turns (`< N + 1 - K`) into
/// concise `[Turn i: move... -> completed]` text summaries, and retains exact byte-for-byte
/// multimodal messages for the most recent `K` (`sliding_window_images = 2`) frames.
#[derive(Clone, Debug)]
pub struct CuaConversationHistory {
    goal: String,
    session_context: Option<String>,
    enabled_symbolic_hotkeys: Option<Vec<String>>,
    coord_space: ResolvedCoordSpace,
    sliding_window_images: usize,
    turns: Vec<CompletedCuaTurn>,
    pending_task_transition_notice: Option<String>,
}

impl CuaConversationHistory {
    pub fn new(goal: impl Into<String>, sliding_window_images: usize) -> Self {
        Self {
            goal: goal.into(),
            session_context: None,
            enabled_symbolic_hotkeys: None,
            coord_space: ResolvedCoordSpace::Pixels,
            sliding_window_images: sliding_window_images.max(1),
            turns: Vec::new(),
            pending_task_transition_notice: None,
        }
    }

    pub fn set_coord_space(&mut self, coord_space: ResolvedCoordSpace) {
        self.coord_space = coord_space;
    }

    pub fn set_session_context(&mut self, context: Option<String>) {
        self.session_context = context
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
    }

    pub fn set_enabled_symbolic_hotkeys(&mut self, hotkeys: Option<Vec<String>>) {
        self.enabled_symbolic_hotkeys = hotkeys;
    }

    /// Start a brand-new typed or spoken user task inside the SAME live WebRTC session,
    /// preserving ALL prior turns and visual memory across sequential requests.
    pub fn start_next_task_preserving_context(
        &mut self,
        new_goal: impl Into<String>,
        previous_task_outcome: &str,
    ) {
        self.settle_notices();
        let prev_goal = self.goal.clone();
        self.goal = new_goal.into();
        if !self.turns.is_empty() {
            self.pending_task_transition_notice = Some(format!(
                "[New User Request in Ongoing Session — Previous task \"{prev_goal}\" ({previous_task_outcome}). All prior screenshots, actions, and visual observations remain in your conversation context above; reuse exact details you already saw whenever relevant.]"
            ));
        }
    }

    pub fn goal(&self) -> &str {
        &self.goal
    }

    pub fn next_turn_index(&self) -> usize {
        self.turns.len() + 1
    }

    /// Build the exact dimension-grounded turn prompt for the attached screenshot.
    pub fn build_turn_prompt(&self, width: u32, height: u32) -> String {
        let mut sections = Vec::with_capacity(7);
        if let Some(prev) = self.turns.last() {
            sections.push(format!(
                "[Turn {}: {} -> {}]",
                prev.turn_index, prev.compact_commands, prev.execution_outcome
            ));
        }
        if let Some(notice) = self.pending_task_transition_notice.as_deref() {
            sections.push(notice.to_owned());
        }
        sections.push(format!("Task Goal: {}", self.goal));
        if let Some(ctx) = self.session_context.as_deref() {
            let clean_ctx = sanitize_host_session_context(ctx);
            sections.push(format!("Host Session Context:\n{clean_ctx}"));
            if clean_ctx.contains("Display IDs in thumbnail order") {
                sections.push(
                    "Multi-Display Active: Large view on the left follows the mouse (red thumbnail outline marks the current mouse display). Thumbnails on the right may be stale or gray; click a thumbnail (`moveX,Y` then `click left`) alone in a turn to peek that display and wait for a fresh picture, then move inside the large view to operate on that display.".to_owned(),
                );
            }
        }
        if let Some(hotkeys) = self.enabled_symbolic_hotkeys.as_ref() {
            let spotlight_enabled = hotkeys.iter().any(|k| k.eq_ignore_ascii_case("spotlight"));
            if !spotlight_enabled {
                let list = if hotkeys.is_empty() {
                    "none".to_owned()
                } else {
                    hotkeys.join(", ")
                };
                sections.push(format!(
                    "Host Capability Notice: 'hotkey spotlight' is DISABLED in macOS System Settings on this Mac (enabled symbolic_hotkeys: [{list}]). NEVER emit 'hotkey spotlight' and NEVER emit 'Cmd+Shift+A' (conflicts with screenshot hotkeys)! Launch apps by clicking their visible Dock icon directly, OR click Finder in Dock -> click 'Applications' in Finder sidebar / menu bar 'Go' -> 'Applications', OR a two-turn click on the top-right menu bar Spotlight icon."
                ));
            }
        }
        match self.coord_space {
            ResolvedCoordSpace::Pixels => {
                sections.push(format!(
                    "Image resolution is {width}x{height} pixels; coordinates X,Y MUST be exact 1:1 pixel integers (X in 0..{width}, Y in 0..{height}). The attached screenshot is ALREADY {width}x{height} — NEVER rescale, divide, or multiply coordinates by any other resolution. Output ONLY valid newline-delimited Skydive og commands (e.g. move467,162 / click left / text ... / press Return / finish), one command per line, no markdown fences, no explanations, and NEVER emit trailing `inspect`. When a deterministic static layout allows multiple steps on the current screen, you may emit the full multi-step command sequence in one turn; when the goal is already achieved on screen, output finish."
                ));
            }
            ResolvedCoordSpace::Norm1000 => {
                sections.push(format!(
                    "COORDINATE SPACE OVERRIDE (0..1000 NORMALIZED GRID): Attached screenshot is {width}x{height}. For this model, output ALL absolute coordinates X,Y as integers on a normalized 0..1000 grid (X=0 left edge, X=1000 right edge; Y=0 top edge, Y=1000 bottom edge) — the runtime automatically rescales your 0..1000 coordinates to {width}x{height} pixels. Output ONLY valid newline-delimited Skydive og commands (e.g. move500,500 / click left / text ... / press Return / finish), one command per line, no markdown fences, no explanations, and NEVER emit trailing `inspect`. When a deterministic static layout allows multiple steps on the current screen, you may emit the full multi-step command sequence in one turn; when the goal is already achieved on screen, output finish."
                ));
            }
        }
        sections.join("\n")
    }

    /// Assemble OpenAI-compatible multimodal `messages` with at most `K` JPEG images.
    pub fn build_messages(&self, frame: &CuaFrameInput) -> (String, String, Vec<Value>) {
        let current_prompt = self.build_turn_prompt(frame.width, frame.height);
        let current_data_url = format!(
            "data:image/jpeg;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(&frame.jpeg_bytes)
        );

        let keep_prev_images = self
            .sliding_window_images
            .saturating_sub(1)
            .min(self.turns.len());
        let compacted_count = self.turns.len().saturating_sub(keep_prev_images);

        let mut messages = Vec::with_capacity(2 + keep_prev_images * 2 + 2);
        messages.push(json!({
            "role": "system",
            "content": CUA_SYSTEM_PROMPT,
        }));

        if compacted_count > 0 {
            let mut summary_lines = Vec::with_capacity(compacted_count + 1);
            summary_lines.push(format!(
                "Earlier executed turns for Task Goal ({}):",
                self.goal
            ));
            for turn in &self.turns[..compacted_count] {
                summary_lines.push(format!(
                    "[Turn {} ({}x{}, ntp_ms={}): {} -> {}]",
                    turn.turn_index,
                    turn.width,
                    turn.height,
                    turn.capture_ntp_ms,
                    turn.compact_commands,
                    turn.execution_outcome
                ));
            }
            messages.push(json!({
                "role": "user",
                "content": summary_lines.join("\n"),
            }));
            messages.push(json!({
                "role": "assistant",
                "content": "# history acknowledged",
            }));
        }

        for turn in &self.turns[compacted_count..] {
            if let Some(data_url) = turn.image_data_url.as_deref() {
                messages.push(json!({
                    "role": "user",
                    "content": [
                        { "type": "text", "text": turn.user_prompt_text },
                        { "type": "image_url", "image_url": { "url": data_url } }
                    ]
                }));
            } else {
                messages.push(json!({
                    "role": "user",
                    "content": turn.user_prompt_text,
                }));
            }
            messages.push(json!({
                "role": "assistant",
                "content": turn.assistant_commands,
            }));
        }

        messages.push(json!({
            "role": "user",
            "content": [
                { "type": "text", "text": current_prompt },
                { "type": "image_url", "image_url": { "url": current_data_url } }
            ]
        }));

        (current_prompt, current_data_url, messages)
    }

    /// Notices ask for something on the next turn of one goal, so they must not reach another goal.
    fn settle_notices(&mut self) {
        for turn in &mut self.turns {
            for (notice, settled) in [
                (UNACTED_FINISH_NOTICE, "finish checked again"),
                (EMPTY_REPLY_NOTICE, "no command was given"),
                (REPLY_CUT_OFF_NOTICE, "the reply was cut off"),
            ] {
                // The next turn's saved prompt repeats the notice.
                for text in [&mut turn.execution_outcome, &mut turn.user_prompt_text] {
                    if text.contains(notice) {
                        *text = text.replace(notice, settled);
                    }
                }
            }
        }
    }

    /// Record a completed turn and evict JPEG payloads outside the `K`-image sliding window.
    pub fn record_completed_turn(
        &mut self,
        frame: &CuaFrameInput,
        user_prompt_text: String,
        image_data_url: String,
        assistant_commands: String,
        execution_outcome: impl Into<String>,
    ) {
        let turn_index = self.next_turn_index();
        let mut cleaned_assistant = sanitize_assistant_history(&assistant_commands);
        if cleaned_assistant.is_empty() {
            // Some providers reject a history that contains an empty assistant message.
            cleaned_assistant = "# no complete command".to_owned();
        }
        let compact_commands = summarize_commands_one_line(&cleaned_assistant);
        self.turns.push(CompletedCuaTurn {
            turn_index,
            width: frame.width,
            height: frame.height,
            capture_ntp_ms: frame.capture_ntp_ms,
            user_prompt_text,
            image_data_url: Some(image_data_url),
            assistant_commands: cleaned_assistant,
            compact_commands,
            execution_outcome: execution_outcome.into(),
        });
        self.pending_task_transition_notice = None;

        // Drop base64 JPEGs older than `K - 1` retained history slots so memory stays bounded.
        let keep_prev_images = self.sliding_window_images.saturating_sub(1);
        if self.turns.len() > keep_prev_images {
            let evict_end = self.turns.len() - keep_prev_images;
            for old in &mut self.turns[..evict_end] {
                old.image_data_url = None;
            }
        }
    }
}

fn sanitize_assistant_history(raw: &str) -> String {
    let lines = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("```"))
        .collect::<Vec<_>>();
    if lines.is_empty() {
        raw.trim().to_owned()
    } else {
        lines.join("\n")
    }
}

pub fn summarize_commands_one_line(commands: &str) -> String {
    let parts = commands
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("```"))
        .collect::<Vec<_>>();
    if parts.is_empty() {
        "(empty)".to_owned()
    } else {
        let joined = parts.join(" / ");
        if joined.len() > 160 {
            let mut end = 160;
            while !joined.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}...", &joined[..end])
        } else {
            joined
        }
    }
}

/// Rescale a single `og` command line from normalized `0..1000` coordinates to `width x height`
/// pixels when `ResolvedCoordSpace::Norm1000` is active (e.g. Gemini, direct DeepSeek, Qwen3-VL).
/// Leaves non-coordinate commands (`text`, `press`, `click`, `scroll`, `finish`, etc.) and
/// relative moves (`move +dX,-dY`) untouched.
pub fn rescale_og_line_norm1000(line: &str, width: u32, height: u32) -> String {
    if width == 0 || height == 0 {
        return line.to_owned();
    }
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return line.to_owned();
    }
    let scale_x = |v: i64| -> i64 { ((v.clamp(0, 1000) * width as i64) + 500) / 1000 };
    let scale_y = |v: i64| -> i64 { ((v.clamp(0, 1000) * height as i64) + 500) / 1000 };

    // 1. `moveX,Y` or `move X,Y` (skip relative `move +dx,-dy`)
    if let Some(rest) = trimmed.strip_prefix("move") {
        let rest_t = rest.trim();
        if !rest_t.starts_with('+') && !rest_t.starts_with('-') {
            if let Some((xs, ys)) = rest_t.split_once(',') {
                if let (Ok(x), Ok(y)) = (xs.trim().parse::<i64>(), ys.trim().parse::<i64>()) {
                    return format!("move{},{}", scale_x(x), scale_y(y));
                }
            }
        }
        return line.to_owned();
    }

    // 2. `drag X1,Y1 X2,Y2` shorthand
    if let Some(rest) = trimmed.strip_prefix("drag ") {
        let parts: Vec<&str> = rest.split_whitespace().collect();
        if parts.len() == 2 && parts[0].contains(',') && parts[1].contains(',') {
            if let (Some((x1, y1)), Some((x2, y2))) = (parse_xy(parts[0]), parse_xy(parts[1])) {
                return format!(
                    "drag {},{} {},{}",
                    scale_x(x1),
                    scale_y(y1),
                    scale_x(x2),
                    scale_y(y2)
                );
            }
        }
        return line.to_owned();
    }

    // 3. `confirm <ms> X,Y [label...]`
    if let Some(rest) = trimmed.strip_prefix("confirm ") {
        let mut parts = rest.splitn(3, char::is_whitespace);
        if let (Some(dur), Some(xy)) = (parts.next(), parts.next()) {
            if let Some((x, y)) = parse_xy(xy) {
                let tail = parts.next().map(|t| format!(" {t}")).unwrap_or_default();
                return format!("confirm {dur} {},{}{tail}", scale_x(x), scale_y(y));
            }
        }
        return line.to_owned();
    }

    // 4. `text1 ... X,Y:TEXT` / `note ... X,Y:TEXT`
    let first_kw = trimmed
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if matches!(first_kw.as_str(), "text1" | "note") {
        if let Some((head, body)) = trimmed.split_once(':') {
            let mut tokens: Vec<String> = head.split_whitespace().map(str::to_owned).collect();
            if let Some(last) = tokens.last_mut() {
                if let Some((x, y)) = parse_xy(last) {
                    *last = format!("{},{}", scale_x(x), scale_y(y));
                    return format!("{}:{body}", tokens.join(" "));
                }
            }
        }
        return line.to_owned();
    }

    // 5. `box/fill/line/platter X1,Y1,X2,Y2 ...` or `rect X,Y,W,H ...` or `circle CX,CY,R ...`
    if matches!(
        first_kw.as_str(),
        "box" | "fill" | "line" | "platter" | "rect" | "circle"
    ) {
        let mut tokens: Vec<String> = trimmed.split_whitespace().map(str::to_owned).collect();
        if tokens.len() >= 2 {
            let nums: Vec<Option<i64>> = tokens[1]
                .split(',')
                .map(|s| s.trim().parse::<i64>().ok())
                .collect();
            if first_kw == "circle" && nums.len() == 3 {
                if let (Some(cx), Some(cy), Some(r)) = (nums[0], nums[1], nums[2]) {
                    let sr = ((r.clamp(0, 1000) * width.min(height) as i64) + 500) / 1000;
                    tokens[1] = format!("{},{},{}", scale_x(cx), scale_y(cy), sr.max(1));
                    return tokens.join(" ");
                }
            } else if nums.len() == 4 {
                if let (Some(a), Some(b), Some(c), Some(d)) = (nums[0], nums[1], nums[2], nums[3]) {
                    tokens[1] = format!(
                        "{},{},{},{}",
                        scale_x(a),
                        scale_y(b),
                        scale_x(c),
                        scale_y(d)
                    );
                    return tokens.join(" ");
                }
            }
        }
        return line.to_owned();
    }

    // 6. `pen*` / `eraser` / `selection` / `polyline` / `label` tokens containing `X,Y` pairs
    if matches!(
        first_kw.as_str(),
        "pen" | "pen2" | "pen3" | "pen4" | "pen5" | "pen6" | "pen7" | "eraser" | "erase" | "selection" | "polyline" | "label"
    ) {
        let (head, tail_opt) = if first_kw == "label" {
            match trimmed.split_once(':') {
                Some((h, b)) => (h, Some(b)),
                None => (trimmed, None),
            }
        } else {
            (trimmed, None)
        };
        let mapped: Vec<String> = head
            .split_whitespace()
            .map(|tok| {
                if let Some((x, y)) = parse_xy(tok) {
                    format!("{},{}", scale_x(x), scale_y(y))
                } else {
                    tok.to_owned()
                }
            })
            .collect();
        return match tail_opt {
            Some(b) => format!("{}:{b}", mapped.join(" ")),
            None => mapped.join(" "),
        };
    }

    line.to_owned()
}

fn parse_xy(token: &str) -> Option<(i64, i64)> {
    let (xs, ys) = token.split_once(',')?;
    if ys.contains(',') {
        return None;
    }
    let x = xs.trim().parse::<i64>().ok()?;
    let y = ys.trim().parse::<i64>().ok()?;
    Some((x, y))
}

/// Strip Skydive's unused `, inspect W×H` secondary resolution hint from `offer.context`
/// so visual models never mistake the attached 1:1 WebRTC video frame (`W_vid x H_vid`) for
/// an `inspect`-resolution PNG and mistakenly rescale coordinates (e.g. `× 1024/1182`).
pub fn sanitize_host_session_context(ctx: &str) -> String {
    ctx.lines()
        .map(|line| {
            if let Some(pos) = line.find(", inspect ") {
                let prefix = &line[..pos];
                let rest = &line[pos + ", inspect ".len()..];
                let suffix = rest.find('.').map(|dot| &rest[dot..]).unwrap_or("");
                format!("{prefix}{suffix}")
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn openrouter_cancels_stalled_error_body() {
        check_stalled_error_body(|url| {
            CuaClient::OpenAiCompat(
                DeepSeekCuaClient::with_vendor(
                    url,
                    Default::default(),
                    "fixture".into(),
                    crate::deepseek_client::OpenAiCompatVendor::OpenRouter,
                )
                .unwrap(),
            )
        })
        .await;
    }

    #[tokio::test]
    async fn anthropic_cancels_stalled_error_body() {
        check_stalled_error_body(|url| {
            CuaClient::Anthropic(
                AnthropicCuaClient::with_params(url, Default::default(), "fixture".into()).unwrap(),
            )
        })
        .await;
    }

    async fn check_stalled_error_body(make_client: impl FnOnce(String) -> CuaClient) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;
        use tokio::time::timeout;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = make_client(format!("http://{}", listener.local_addr().unwrap()));
        let frame = CuaFrameInput {
            width: 640,
            height: 360,
            capture_ntp_ms: 1,
            jpeg_bytes: vec![],
        };
        let cancel = CancellationToken::new();
        let mut sink = FnDeltaSink(|_: &str| panic!("unexpected delta"));
        let reading = std::sync::Arc::new(Notify::new());
        let turn = READING_ERROR_BODY.scope(
            reading.clone(),
            client.stream_turn_with_thinking(
                7,
                &frame,
                vec![json!({"role": "user", "content": "click"})],
                false,
                cancel.clone(),
                &mut sink,
            ),
        );
        tokio::pin!(turn);
        let stall = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.read_exact(&mut [0; 1]).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 64\r\n\r\nreasoning")
                .await
                .unwrap();
            // Both futures share a task: the read must yield Pending before we can cancel.
            reading.notified().await;
            socket
        };
        let _socket = tokio::select! {
            result = &mut turn => panic!("turn ended before cancellation: {result:?}"),
            socket = timeout(Duration::from_secs(5), stall) => socket.expect("error body not reached"),
        };
        cancel.cancel();
        let outcome = tokio::select! {
            biased;
            _ = listener.accept() => panic!("unexpected retry"),
            result = timeout(Duration::from_millis(500), turn) => {
                result.expect("cancellation blocked on error body").unwrap()
            }
        };
        let CuaStreamOutcome::Cancelled {
            partial_content,
            telemetry,
        } = outcome
        else {
            panic!("expected cancellation");
        };
        assert!(partial_content.is_empty());
        assert_eq!(telemetry.turn_index, 7);
        assert!(telemetry.total_ms > 0.0);
    }

    fn count_images_in_messages(messages: &[Value]) -> usize {
        messages
            .iter()
            .filter_map(|m| m.get("content").and_then(Value::as_array))
            .flatten()
            .filter(|part| part.get("type").and_then(Value::as_str) == Some("image_url"))
            .count()
    }

    #[test]
    fn history_keeps_at_most_k_two_images_and_1to1_pixel_grounding() {
        let mut history = CuaConversationHistory::new("Click Target Beta, then type hello", 2);

        let f1 = CuaFrameInput {
            width: 1056,
            height: 612,
            capture_ntp_ms: 4_006_332_000_100,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let (p1, u1, m1) = history.build_messages(&f1);
        assert!(p1.contains("Image resolution is 1056x612 pixels; coordinates X,Y MUST be exact 1:1 pixel integers (X in 0..1056, Y in 0..612)."));
        assert_eq!(count_images_in_messages(&m1), 1);
        history.record_completed_turn(&f1, p1, u1, "move528,314\nclick left".into(), "completed");

        let f2 = CuaFrameInput {
            width: 1056,
            height: 612,
            capture_ntp_ms: 4_006_332_000_200,
            jpeg_bytes: vec![0xFF, 0xD8, 0x00, 0xFF, 0xD9],
        };
        let (p2, u2, m2) = history.build_messages(&f2);
        assert_eq!(count_images_in_messages(&m2), 2);
        history.record_completed_turn(
            &f2,
            p2,
            u2,
            "move400,480\nclick left\ntext hello".into(),
            "completed",
        );

        let f3 = CuaFrameInput {
            width: 1056,
            height: 612,
            capture_ntp_ms: 4_006_332_000_300,
            jpeg_bytes: vec![0xFF, 0xD8, 0x01, 0xFF, 0xD9],
        };
        let (_p3, _u3, m3) = history.build_messages(&f3);
        assert_eq!(count_images_in_messages(&m3), 2);
        let serialized = serde_json::to_string(&m3).unwrap();
        assert!(serialized.contains(
            "[Turn 1 (1056x612, ntp_ms=4006332000100): move528,314 / click left -> completed]"
        ));
    }

    #[test]
    fn injects_offer_context_and_multi_display_thumbnail_rules_preserving_static_system_prompt() {
        assert!(CUA_SYSTEM_PROMPT.contains("Multi-Display Composite Frame & Thumbnail Switching"));
        assert!(CUA_SYSTEM_PROMPT.contains("red outline"));

        let mut history = CuaConversationHistory::new("切到副屏查看 Chrome", 2);
        let real_ctx = "Display IDs in thumbnail order (left,top,right,bottom in desktop points):\n1=(0,0,1512,982) SIZE=12.5\n2=(-174,-1080,1746,0) SIZE=9.8\nDefault save folder: \"~/Documents/Skydive\"";
        history.set_session_context(Some(real_ctx.to_owned()));

        let frame = CuaFrameInput {
            width: 1056,
            height: 532,
            capture_ntp_ms: 4_006_332_001_000,
            jpeg_bytes: vec![0xFF, 0xD8, 0xFF, 0xD9],
        };
        let (turn_prompt, _url, messages) = history.build_messages(&frame);
        assert_eq!(messages[0]["role"], "system");
        assert_eq!(messages[0]["content"], CUA_SYSTEM_PROMPT);
        assert!(turn_prompt.contains("Host Session Context:"));
        assert!(turn_prompt.contains("1=(0,0,1512,982) SIZE=12.5"));
        assert!(turn_prompt.contains("2=(-174,-1080,1746,0) SIZE=9.8"));
        assert!(turn_prompt.contains("Multi-Display Active:"));

        let cleaned = sanitize_host_session_context(
            "Screen 1024×664, inspect 1182×768.\nDefault text1 SIZE=13.5\nDefault save folder: \"~/Documents/Skydive\"",
        );
        assert_eq!(
            cleaned,
            "Screen 1024×664.\nDefault text1 SIZE=13.5\nDefault save folder: \"~/Documents/Skydive\""
        );
    }

    #[test]
    fn norm1000_prompt_and_coordinate_rescaling_work_accurately() {
        let mut history = CuaConversationHistory::new("Click center", 2);
        history.set_coord_space(ResolvedCoordSpace::Norm1000);
        let prompt = history.build_turn_prompt(1000, 600);
        assert!(prompt.contains("0..1000 NORMALIZED GRID"));

        assert_eq!(rescale_og_line_norm1000("move500,500", 1200, 800), "move600,400");
        assert_eq!(rescale_og_line_norm1000("move +10,-20", 1200, 800), "move +10,-20");
        assert_eq!(
            rescale_og_line_norm1000("drag 100,250 900,750", 1000, 800),
            "drag 100,200 900,600"
        );
        assert_eq!(
            rescale_og_line_norm1000("text move500,500 literally", 1200, 800),
            "text move500,500 literally"
        );
        assert_eq!(rescale_og_line_norm1000("click left", 1200, 800), "click left");
        assert_eq!(
            rescale_og_line_norm1000("text1 14 500,250:Hello 100,200", 1000, 800),
            "text1 14 500,200:Hello 100,200"
        );
    }
}
