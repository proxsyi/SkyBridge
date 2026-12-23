# Changelog

## Unreleased

- **Reject a chord line that would silently release an unrelated held key or button.** `og` lines that bundle their own hold with a trailing release in one shot (`press ctrl+c`, `hotkey`-style modifier combos, `drag X Y`) now fail closed instead of dispatching when a *different*, earlier, still-open `hold` (e.g. a game movement key held by a separate `hold w` line) is active. The wire `computer.release` has no selectivity — it releases every currently held key/button, not just the ones a given line just pressed — so previously a later unrelated chord could silently stop an in-progress held key (for example, momentarily tapping a modifier shortcut mid-movement would drop the movement hold) with no error and no visible signal, since ordinary (non-modifier) held keys are not reported back in `held_modifiers` telemetry. The model can still `release` explicitly first if it actually intends to let go of everything. Scope: this closes one narrow press/release-pairing correctness gap at the Rust dispatch layer (`OgTurnStreamer::flush_complete_line`), distinct from and layered on top of #54's keyboard-vs-mouse hold precedence fix and the existing single-tab/action-cap and Guardian/draft checks, which are unchanged. It does **not** touch held-duration timing (duration is still controlled by inserting `sleep` between `hold` and `release`, and its precision is bounded by how fast the model can produce the next line — a multi-second model-inference-latency constraint, not a dispatch bug) and makes no claim about continuous vision or true real-time play, both of which remain structurally blocked outside SkyBridge's control. Investigated and ruled out as already covered or inherently out of scope: coordinate precision (wire coordinates are integer end-to-end with no SkyBridge-side accumulation/rounding), key-repeat behavior (client/OS-level, not dispatched by SkyBridge), and multi-key simultaneous holds for diagonal movement (already supported — the client accumulates holds in a set and a bare, single-line `release` already correctly clears all of them; only the implicit chord-bundled release was unguarded). One new offline regression test (`chord_release_does_not_drop_unrelated_held_key`) exercises an unrestricted session (no Guardian, no named-app target) holding a key, then issuing an unrelated chord, and asserts the chord is rejected, the prior hold stays open, and nothing extra reaches the wire; the full existing protocol/e2e suite (single-tab cap, action counts, Guardian, draft/receipt checks) passes unchanged.

- Stop processing the rest of a streamed command chunk after an interruption. Consecutive complete lines no longer require copying the remaining commands after each action.

- **Time-to-first-action telemetry and one measured overhead reduction.** Each `cua_turn_done` log event now reports a `request_build_ms` field (time spent assembling that turn's provider messages, measured narrowly around the history/method-hint build and excluding lock wait), alongside the existing `frame_wait_ms` (frame capture), `ttft_ms` (network + provider inference wait — requires the provider's response and cannot be shortened by SkyBridge), and `first_command_ms`/`first_result_ms` (first parsed/dispatched command and its result). Together these four fields break time-to-first-action into the discrete stages this item targets. Measured locally: TTFT is dominated by provider inference (observed up to ~39s against ~5ms local network RTT), so **no model-inference speedup is claimed and none is possible from this side of the wire**.

  The one concrete SkyBridge-side overhead found and fixed: the per-turn native liveness ping (`computer.inspect.started`, added in an earlier entry below) was awaited sequentially before the model request was even sent, serializing its own DataChannel round-trip in front of every turn's provider request for no reason — the two are independent. It now fires concurrently with the model request via a small `fire_concurrently` helper (`tokio::join!` of both futures). A new offline, paused-virtual-clock test (`fire_concurrently_runs_both_futures_in_parallel_not_sequence`) proves the mechanism takes `max(a, b)` wall time rather than `a + b` for two independent async waits, and the full existing e2e suite (cancellation, fencing, caching, Guardian, task-lifecycle invariants) passes unchanged with the new ordering. The saved amount is bounded by that one DataChannel round-trip (observed locally around 5ms) per turn, not a fraction of the dominant multi-second provider wait; this is reported as what it is, a small constant-overhead removal, not a latency fix for TTFA.

- Guard ordered Hermes dictation on the same Mac: a finalized request such as `In Hermes, move down two lines then type "Ready" but do not send` needs matching arrow and exact text receipts. Moving alone no longer satisfies this form. No app switching or submission is permitted.

- Let local speech finish over steady, lower-level background sound without waiting for silence. Keep brief pauses in the same utterance and suppress immediate reactivation by the same noise.

- Stop custom model tasks on first-output or mid-stream timeouts instead of retrying a stalled request or waiting through keepalives. Report the failure, discard unfinished commands and request input cleanup without replaying actions.

- Extend the single-tab limit to standalone counted tab closes, arrow presses, up/down line movements and left clicks at the current pointer. Command-W counts once and a double click counts twice. Attempts remain spent across retries and steering, even without a result. This does not verify effects or cover compound instructions, named click targets or native passthrough.

- After a direct app switch, the bundled Mac helper checks focus for 1.5 seconds. If it detects a switch away or cannot verify focus, it reports failure without taking focus back. Already-focused apps and Command-Tab requests skip this check.

- On authenticated same-Mac custom sessions, standalone focus requests for Hermes, ChatGPT, Messages/iMessage and TextEdit now use one verified bundle-ID switch instead of cycling apps. Unverified sessions and Guardian-enabled profiles stop rather than falling back to input.

- The bundled Mac helper now interprets draft intent once per task through replaceable Rust rules. The default stays local; changing the classifier does not grant send permission.

- The bundled Mac helper now checks the original task before dispatching Return. Sending new text requires a matching success result from the preceding turn and a fresh post-execution picture. An initial key release refreshes the screen; later physical input invalidates send permission. Drafting, quoted or negated submit keys (including ↵, ⏎ and ⌤) and method corrections do not authorize sending. Mail icon clicks and text selection remain available outside drafts. Draft tasks block shortcuts, control characters and unverified clicks or mouse holds, including across turns. Other recognized focus-only requests permit Command-Tab, not blind Spotlight typing and confirmation. [Scope and limits](README.md#named-app-input)

- Limit standalone requests to close one tab to one Command-W attempt per task, even across retries and method corrections. Block other input rather than risking additional closes.

- Open Settings with Command-comma or from the SkyBridge menu to manage launch at login and on-device voice input. Restart SkyBridge to apply voice changes.

- The Mac app now uses English throughout. Removed the language switch from onboarding and the menu bar.

- The model-facing command reference for `scroll` now tells the model to scale the `dy` magnitude to the user's wording, with example small-nudge and large-jump values, so phrases like "way more" or "significantly more" scrolling produce a visibly larger delta.

- Fixed `scroll` direction: Cash confirmed on the real native Skydive executor that saying "scroll down" revealed content further UP the page, the opposite of the intended effect, and the model sometimes reversed direction repeatedly instead of checking the result. The `down`/`up` keyword-to-sign mapping in the og command parser is now inverted so "down" emits the sign that actually reveals content below, and the model prompt's documented convention (`scroll dx,dy`) and magnitude-scaling guidance from the change above are updated to match. The prompt now also tells the model to confirm the real outcome from the next screenshot before reversing direction again. The raw numeric and `dy=`/`dx=` wire forms are unchanged; no other scroll or command behavior was touched.

- Each CUA turn now sends the existing `computer.inspect.started` wire event with the turn's actual `capture_ntp_ms` at the same point `cua_turn_start` is logged, giving native Skydive a liveness signal for the frame under analysis during a slow model response instead of apparent silence. No new wire message type, transport or keepalive change.

- Explicit spoken method corrections now keep the active goal and constraints, cancel the old run and wait for a fresh screen. Other instructions still replace the task. Rust callers matching the per-backend classifier's `SpokenIntent` exhaustively must handle the new `Steer` variant.

- Saved loopback profiles now refuse to start if `SKY_BRIDGE_GUARDIAN_PROFILE_URL` is set but does not exactly match the saved base URL, including empty or invalid values. An exact match enables Guardian with the profile's verified primary endpoint and model. Unset the variable to run without review. Speech, standalone agent settings and native passthrough are unchanged.

- The standalone `openai-compatible` agent can now ask an explicitly selected model on the same endpoint to review each compiled command line. Guardian is off by default. Only `allow` permits dispatch; confirmation stops the task without a consent prompt. Rust callers constructing `AgentServerConfig` or `CliArgs` literals must supply the new optional Guardian fields.

- The Rust protocol SDK now offers optional pre-dispatch review for streamed command turns. Guarded typing waits for a complete line. Only explicit approval permits dispatch; this does not enable a reviewer in the app.

- The agent now stops processing a model reply at the first command that fails to parse. For example, a malformed move no longer lets a later click run at the old pointer location. Earlier actions are not undone.

- Local speech now queues at most 100 audio chunks or two seconds of PCM. If recognition falls behind, the bridge drops buffered speech and waits for a pause rather than acting on a sentence fragment.

- Speech helpers must return exactly `id` and `text` for a final transcript. Extra fields, including partial-result markers, no longer allow a transcript to run as a command.

- **Changed default:** the Mac menu app enables on-device speech for saved loopback profiles on macOS 26+ with the bundled helper. Final transcripts go to the selected model. Set `DisableLocalSpeech` to true for typed-only sessions or keep an exact `SKY_BRIDGE_SPEECH_PROFILE_URL` restriction. Standalone agent defaults are unchanged.

- Shortened the computer-use prompt and clarified that Skydive annotations do not change documents inside apps.

- The reference agent no longer records sessions by default. Set `--trace-dir` or `SKY_BRIDGE_TRACE_DIR` to opt in. If storage falls behind, the recorder keeps up to four pending turns, skips new turns without delaying commands, and reports the drop count at shutdown. Stalled video encoders are terminated, and session close waits at most ten seconds for the recorder before warning that output may be incomplete.

- Cold screen requests no longer reference an unseen frame. Failed tasks send a short error before completion and retain it as the task reason.

- Saved loopback profiles at `http://127.0.0.1:PORT/p/NAME/v1` now handle native signaling in-process when the exact model list has one matching ID. No separate server or API key is required. Health reflects discovery, not inference. Other connections retain native forwarding.

- Added `--check-model` to check vision and action support with a generated image, without running commands.

- `CuaConversationHistory` now caches the serialized system/compacted-history/prior-turn message prefix it rebuilt for the current turn and reuses it verbatim on a same-turn retry (fresh screenshot, same goal/corrections/budgets), instead of re-formatting and re-serializing unchanged history on every retried request. The cache is invalidated the instant anything it depends on changes — a new recorded turn, a new task in the same session, or a setter call — so it can never serve a stale frame or stale turn as current, and it never alters which bytes are sent to the provider (a cache hit and a forced rebuild produce byte-identical prefixes). Limits: in-process memory only, scoped to one `CuaConversationHistory` value (one per live session/task chain) — never a global, shared, or cross-session/cross-task cache, and nothing is written to disk. This is a local client-side optimization only: it is unrelated to, and makes no claim about, the provider's own server-side KV/prompt-cache hits (already reported separately as `CuaTurnTelemetry::cached_tokens`) or any persistent provider-side session.

- OpenAI-compatible servers can now return a single JSON reply. For streaming replies, separate events with a blank line. SkyBridge waits for the complete event before forwarding commands so a late error field can stop them.
