# Changelog

## Unreleased

- The bundled Mac helper now recognizes an explicit app-focus/switch request ("open Hermes", "focus the Hermes app, please", "switch to TextEdit") and teaches the model the two blind mechanisms it has for reaching a named app (app-switcher chord, then Spotlight open/type-name/confirm), each as its own step so focus is rechecked before anything else. An ambiguous or partial app name (for example a second installed app whose name happens to start the same way) fails closed instead of silently matching the wrong running app. A trailing courtesy word ("...please.") no longer changes whether the request stays focus-only. Draft text is never treated as implicit authorization to press Return/Send; only an explicit send/submit instruction (or "press enter/return") allows it, even when the model batches several commands in one turn. [Scope and limits](README.md#named-app-input)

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
- OpenAI-compatible servers can now return a single JSON reply. For streaming replies, separate events with a blank line. SkyBridge waits for the complete event before forwarding commands so a late error field can stop them.
