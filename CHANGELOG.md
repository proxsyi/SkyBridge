# Changelog

## Unreleased

- Guide replies and questions to fit below the floating control bar without covering text or controls.

- Refresh a retired, undispatched screen-only proposal once and distinguish screen changes from model failures.

- Keep screen waits cancellable during inspection and retire a stalled ordered inspection write before the channel can be reused.

- Accept whole-number action values written with a decimal point without rounding fractional inputs.

- Include late client errors in native tool replies when execution feedback is enabled.

- Report a storage error if a saved profile key cannot be read back unchanged.

- Guide on-screen replies toward clear space near the top center without fixing their coordinates.

- Keep a sibling command's receipt from being abandoned when another command in the same batch reports a clean skip or failure.

- Deliver refreshed screens as current image input on native tool continuations.

- Report native tool rejections when a task ends without sending any commands.

- Reconnect before starting a turn if the cached native process has exited.

- Keep active tasks during partial speech and use matching confirmed previews without waiting on native startup.

- Refresh provider health in the background so slow checks do not stall bridge status.

- Prepare an empty native screen thread while listening and reuse pending speech previews for identical revisions.

- Validate symbolic hotkeys and screen coordinates before sending any part of a computer action batch.

- Ground keyboard input in the focused target and keep native instructions on the thread rather than repeating them with each screen.

- Publish direct task replacements in one update without an idle gap.
- Add coordinate clicks, compiled as a validated move followed by a click.
- Clarify the native screen tool contract and return invalid arguments to the model without executing the batch or ending the task.

- Keep same-Mac profile sessions on separate loopback UDP ports so WebRTC does not switch between local and VPN interfaces.

- Clear stale status on reconnect and report interrupted tasks without replaying them.

- Pair automatic screen updates with on-demand screen, visible text and execution result tools. Execution Feedback now controls only unsolicited reports.

- Move task interpretation and follow-ups to the selected model. Add interaction-mode, result-feedback and Stop steering preferences.

- Recover again if speech recognition keeps returning no words, without repeating prompts or dropping pending speech.

- Separate direct answers from requests for input. Show when a reply is needed and keep listening during the handoff.

- End speech over background noise with quiet dips and prepare the first action before screen capture. Explain when a changing screen prevents dispatch.

- Explain unrecognized speech, recover stalled recognition, show model limits and keep capability checks and traces aligned with the chosen model.

- Choose the native backend's model, effort and fast mode from the menu, using the models available to your sign-in. Each model remembers its own settings, and changes apply from the next turn for both speech and actions. The default selection uses GPT-6-Luna with low effort and Fast off. Explicit choices are preserved.

- Report model limits to Skydive and direct users to switch models in SkyBridge Settings.

- Hand browser navigation back to the user for Return instead of silently stopping at the address bar.

- Keep spoken requests from waiting on cancelled drafts or thread cleanup, and refresh stale screen input before sending.

- Add an optional native app-server backend using the local ChatGPT sign-in, reusable session threads and turn interruption.

- Show standalone replies once, color them only when specified, and wait for input instead of redrawing. Limit the initial wait for generic chat output to 15 seconds.

- Distinguish short voice requests from background fragments. Guide website actions toward the browser, omit rejected prose from retries, and collect split click confirmations without repeating input.

- Support optional Keychain credentials for local model profiles. Report missing or rejected keys instead of waiting for a connection.

- Start with an empty custom server field and no preset. Custom routing requires an explicit or saved server.

- Keep a short record of completed steps during context rollover without carrying their arguments, images or typed text into that record.

- Plan spoken clauses from previews by default and allow a single bounded scroll or pause before the final transcript. Tentative text may reach your provider and add cost. Set `SKY_BRIDGE_SPECULATIVE_ROUTING=0` to wait for final speech. Playback guard still requires finals.

- Optionally send newer screenshots to a compatible Realtime provider while it is still replying, on the same socket and tied to that exact response. Off by default. It needs `SKY_BRIDGE_REALTIME_DUPLEX_OBSERVATIONS=1` and a provider that accepts the SkyBridge extension in its handshake. Interruption or cancellation stops the updates. Other providers and requests are unchanged.

- Replace embedded Anthropic screenshots with local video references in opt-in Inspector request logs.

- Count readable Inspector sessions from their headers without scanning every recorded turn on each status poll.

- Confirm that the Route Watchdog has activated the route before switching from Official to Custom. If it refuses, or the settings file cannot be saved, the switch returns an error and the mode, settings and task vault stay as they were. Switches now run one at a time through the vault change, and a client that disconnects midway cannot leave one half applied.

- Hide credential cues in editable screen text and explicitly labelled inline values, while keeping bare control names.

- Start in Official mode without usable settings. Reject unknown mode overrides and require a ready Route Watchdog before switching from Official to Custom. Existing valid saved modes and explicit Custom starts are unchanged.

- Retire buffered screenshots on interrupted or stale command receipts. Recheck input and session state before sending desktop requests while allowing fresh frames after an interruption.

- Remember an explicit OpenRouter requirement for reasoning even if the screen changes before the retry. The next fresh turn avoids repeating the rejected request.

- Recheck screen text age before HTTP submission and Realtime writer handoff. The original capture deadline applies through request preparation and Realtime handshake waits, not subsequent HTTP connection setup or queued writes.

- Withhold screen text if input changes or the session closes between reading the window and submitting the request, even when the video timestamp remains valid.

- Allow one fresh screen replacement even after a transient provider failure. A frame rejected before sending no longer consumes a provider retry or prolongs a video outage with repeated backoff.

- Check the live screen cutoff after HTTP request preparation. Resample once if a desktop frame expired before the first request, and stop if it expired before a reasoning compatibility retry.

- Require a screenshot for the first text view after a reported input interruption, even in the same window. Late replies cannot restore the old comparison.

- Redact credentials in text vision even when another URL parameter follows or a bearer scheme uses mixed case.

- Keep local-only screenshots out of model trace videos on text-only turns. Preserve the capture time and dimensions.

- Skip Base64 encoding and copying the current screenshot when text vision has already selected a text-only request.

- Discard incomplete text vision scans instead of sharing values whose sensitivity labels might be missing. This does not redact screenshots.

- Apply a spoken correction that begins before its instruction has started a task. It was refused, and the task went on uncorrected. This only covers a task started while nothing was running, held or queued; corrections from older work are still refused. If such a correction is too long to apply, the task is held.

- With early speech routing on, a final transcript now waits for its matching early request instead of cancelling it and sending the same request again. Changed words or task state still cancel it. Nothing runs before the final transcript. The wait is capped at one second from the final transcript.

- Withhold input values in sensitive windows when the displayed label is empty or redacted.

- Redact text vision values even when invisible formatting splits a sensitive field name.

- Optionally add the visible text of apps you name to model requests for a managed HTTP or Realtime profile, and leave out the screenshot on steps where the text is enough. Off by default. It needs an exact profile URL, a list of signed apps and Accessibility access, and falls back to screenshots whenever fresh, visible and redacted text cannot be established. The reader is a separate `text-vision` crate without dependencies.

- Optionally ask the person at the Mac when Guardian returns `confirm` for a managed HTTP or Realtime session. A panel shows the exact actions, and only a Touch ID match within the existing 10-second limit allows them once. Off by default; every other outcome denies. There is no approve button, password fallback or approval endpoint.

- Compact long tasks in the background and optionally warm a replacement Realtime connection without requesting a model response. Switch between turns only when the connection is idle; discard stale preparation on new input.

- Stop queued actions from starting after a managed profile is stopped or replaced, even if review already approved them. Release and cancellation cleanup can still finish.

- Stop accepting commands for a Realtime response as soon as it emits a refusal event or refusal content part.

- Retire previous command-format instructions on task replacement and report rejected finishes without implying another check occurred.

- Process complete speech frames directly from incoming packets and retain at most one frame of scratch space between packets.

- Show provider-reported cached tokens instead of inferring a hit rate from inconsistent prompt totals. Missing or ambiguous legacy cache usage displays as unknown.

- Distinguish missing image usage from a reported zero in the trajectory inspector. Older zero counts display as unknown.

- Request release of held input before reporting a terminal screen sampling error between turns.

- Give the playback guard priority over early routing so a discarded utterance cannot send speculative text to the model. Guarded speech now waits for final recognition.

- Report the selected Realtime adapter in capability status even before the first model check.

- Stop Realtime commands and Guardian decisions from responses that start with contradictory status information. An explicit creation status must be `in_progress`.

- Reject Realtime completions with conflicting or unknown response IDs so a later answer cannot override an ambiguous failure.

- Reject Anthropic stream events marked with errors or refusals before forwarding commands or accepting completion.

- Avoid rescanning earlier HTTP response text when measuring time to the first complete line.

- Reject OpenAI-compatible HTTP chunks and whole replies marked with a refusal or nested error before forwarding their commands.

- Reject Realtime commands carried by error-marked text events and do not finish a turn on contradictory refusal or error metadata. Commands already sent cannot be undone.

- Stop Realtime requests and block pending Guardian reviews on provider errors that cite an unissued cancellation ID. A late error for a real cancellation still leaves other responses running.

- Give Realtime up to five seconds at default settings to replace a screen invalidated during connection setup. A brief video gap no longer ends the task immediately. No request is replayed.

- Keep the channel capture Start or Stop warning in Mac Settings until the bridge reports the requested state or a new request is made. A status check that still contradicts the request no longer clears it.

- Start and stop opt-in DataChannel metadata capture from Mac Settings. Stop ends capture for open sessions; Start covers only new ones, so no file spans a gap. A directory must still be set at launch, and only model profile sessions hosted by the bridge are covered.

- Move opt-in DataChannel metadata writes off the peer path. A full queue ends that session’s capture with a warning; queued rows can be lost at process exit. Existing files are never reopened for append.

- Show Guardian configuration for the selected managed model profile separately from the saved preference in Mac Settings.

- Never forward the Mac menu’s stop request to a redirect destination.

- Stop managed HTTP and Realtime model sessions from the Mac menu without speech. New managed sessions stay blocked until the bridge daemon restarts. This does not stop external servers, change routing or undo actions already sent.

- Avoid retaining a full oversized command line in the compact history summary.

- Show cumulative local gateway bytes sent and received in bridge resource diagnostics.

- Report Guardian review and confirmation times separately without logging proposed actions.

- Resample once when video still predates an action. If the screen remains stale, stop before another model request.

- Wait for fresh video across a brief capture gap after Continue or steering instead of failing the resumed task or planning from a stale picture.

- Allow Rust hosts to attach a trusted confirmation resolver to Guardian-enabled agent sessions. Standalone and menu defaults still deny unresolved proposals.

- Let a trusted local Guardian confirmation resolver inspect the exact proposed commands before answering. No new approval channel is enabled.

- Describe the model capability check as a generated image and a command parsing test, not input into a focused app.

- Add an opt-in macOS playback guard for local speech. Discard utterances overlapping detected output activity, including silent streams. Off by default; it can suppress spoken Stop.

- Let a selected compatible HTTP endpoint receive an explicit reasoning-off option for vision turns. Other endpoints keep their existing request format.

- Reject a Guardian-reviewed command if input changes while the batch waits in the send queue. The rejected batch consumes no sequence number.

- Reject Guardian approvals if input is interrupted or reported stale during review, confirmation or the final safety update.

- Stop scanning a command summary once its 160-character display budget is reached, instead of joining every line first. Behavior and truncation marker are unchanged; large replies no longer materialize a full joined string before truncating.

- Reject a model finish based on a pre-action screen, even without an attached verifier. A stalled video feed can now produce an unverified result instead of success.

- Discard only the matching speech preview when the recognizer returns an empty or stale final transcript.

- Keep early speech routing for a newer utterance when a delayed partial arrives for an older one.

- Avoid copying the live screenshot URL for single-image model requests when tracing is off.

- Stop without replay when an action result has an unrecognized status, including a nonterminal pending reply.

- Stop on conflicting results for the same pending command rather than trusting the last reply or suppressing key release.

- Reject conflicting batch numbers as action evidence and keep release cleanup armed after an unrelated skip. Legacy replies without a batch number still match ordinary actions by ID.

- Stop rather than retry when the client omits an action result or the receipt deadline expires. Allow 12 seconds for receipts so a lost connection can cancel the task first.
- Stop without retrying when an action receipt has a contradictory cancellation or a non-stale code without a status.
- Report an unverified result instead of success when the model repeats `finish` with no confirmed action and no independent evidence.

- Move the prepared trace request into the turn record instead of copying its screenshots again on early exits.

- Move prepared screenshot history into the first HTTP request without copying it. Cache the prefix on retry and refresh the live frame each time.

- Reject speech decisions five seconds after receiving the final transcript, including time spent waiting for locks, queueing and classification.

- Keep Stop Everything responsive when the first of two overlapping speech decisions finishes and the second stalls.

- Let a confirmed spoken Stop Everything interrupt active work while the preceding speech decision is still pending.

- Recheck the screen timestamp before queuing a Realtime desktop request. If input retired the frame, sample once more without sending the stale request.

- Cancel a Realtime response while its output handler is blocked, allowing the current native write and other responses to finish.

- Treat an unresolved command write as potentially delivered for replay protection, without counting it as a successful send.

- Warn the next model request about possible effects when a new instruction interrupts a dispatched turn before its outcome is recorded.

- Stop retrying ambiguous HTTP sends to OpenAI-compatible and Anthropic model endpoints when the provider may already have accepted the request.

- Warn when actions may already have taken effect before a model timeout, while preserving the timeout reason and native failure code.

- Allow an explicitly confirmed, keyless loopback vision model in the Rust reaction benchmark, limited to two local HTTP requests per trial.

- Restrict the offline reaction fixture to one authenticated simulator admission and two authenticated scripted model requests per run.

- Fail visual reaction scoring on rejected or unfinished simulator messages and report stale commands separately.

- Add a private visual reaction benchmark with a scripted loopback mode and an inert WebRTC simulator that checks rendered hits, misses and duplicate clicks.

- Move prepared history into each Realtime request instead of cloning prior screenshots for a retry cache that Realtime does not use.

- Encode the current JPEG directly into its data URL buffer without first building a separate Base64 string.

- Add `prep_bench` for offline measurement of HTTP message assembly, request wrapping and serialization with cold and warm local history caches.

- Avoid copying the current goal, session context, hotkeys and transition notice when preparing prior turns in the background.

- Reuse owned screenshot buffers when assembling OpenAI-compatible and Realtime requests.

- Keep Guardian safety events open for both review and confirmation when a resolver is attached, without extending either decision deadline.

- Reject late Guardian confirmations after the originating turn is aborted, the session closes or the confirmation wait expires.

- Compare typed-input and command response times across two metadata captures with `sky-inspect --compare-latency`.

- Let the primary speech router wait for one incomplete instruction and explicitly join the next final within five seconds. Rust callers matching `SpokenIntent` exhaustively must handle `Wait` and `Join`.

- Retain the most recent interrupted command outcome when repeated interruptions put work on hold.

- Keep pending spoken stops effective when interrupted commands pause work, without letting older speech resume it.

- Warn when a model stream fails after command delivery and carry uncertain effects into the next request without replaying the failed turn.

- Encode screenshots off the async runtime and reuse JPEG bytes only for identical frames in the same session.

- Optionally open the primary Realtime connection at session readiness. This sends no model request but may start billable connection time.

- Prepare recent conversation context while waiting for a fresh screen. Ignore stale or cancelled work and never wait for the background result.

- Keep a new task from appearing done during session startup and prevent a stale initial prompt from replacing newer input.

- Bound session history to recent turns and a short digest. Older details may be omitted; reported command outcomes are not proof of visible success.

- Add opt-in early speech routing. Tentative words may reach the selected provider when enabled; only an exact accepted final can reuse a ready label.

- Allow explicit Guardian review over a separate Realtime connection to the exact same endpoint and model. Missing model identity or incomplete review blocks dispatch.

- Select a local Realtime model profile in the menu using its exact WebSocket URL. Invalid socket profiles stop startup instead of routing to the default server.

- Realtime rejects text after the final text event and checks the completed assistant message against streamed text before accepting the last line.

- The standalone agent accepts explicit Realtime WebSocket endpoints for concurrent text and screenshot requests, with isolated sessions and targeted cancellation.

- A stream cannot append commands after its finish reason or undo a reported cutoff. Trailing usage reports remain supported.

- OpenAI-compatible replies marked `incomplete` no longer authorize speech controls or the last unterminated action, even when the stream ends with `[DONE]`.

- **Speech routing change:** the selected primary model now receives final transcripts including stop requests for a separate text-only routing call. This can add cost and delay. Use native controls for immediate cancellation. The public `StopPhraseClassifier` was removed; custom classifiers remain supported.

- A late recognition result can no longer replace a newer spoken instruction when the recognizer replies out of order.

- Shortened the shared action reference and removed fixed app-switching and tab-closing shortcuts from model instructions.

- High and extra-high session effort now request thinking on compatible routes that already support the switch. Default effort stays off. Higher effort can increase latency and token use.

- Local speech keeps the next utterance when it starts in the same audio packet that ends the previous one.

- On-device speech now makes a second pass over the whole utterance before returning a command. The helper keeps the audio in memory only.

- The on-device speech helper can send revisable transcripts while you speak. Only the final transcript can trigger a command. This changes the private helper protocol, not the Skydive connection.

- Settings now saves only the Guardian preference. This does not enable review. The local `/admin/v1/ai-checks` endpoint preserves legacy fields for readers but rejects writes to the retired Decision and Verifier preferences (HTTP 400).

- The selected model can now route requests to pause, continue, queue or clear spoken work. Pausing holds the goal and up to four queued items. Continuing resumes the goal from a fresh screen without resending earlier commands, and is refused if the session or the front app changed. A failed task holds the queue. [Details](docs/local-speech.md#pause-continue-and-queue)

  **Breaking for Rust implementers of `SpokenIntentClassifier`:** `classify` is now async and takes a `SpokenIntentInput` instead of `&str`. Exhaustive matches on `SpokenIntent` must handle `Pause`, `Continue`, `StopEverything`, `Queue` and `Ignore`. `Stop` now means the same as `Pause`. Routing times out after four seconds. Invalid replies, timeouts and panics do not start tasks. No wire change.

- A task no longer reports success when the model sends two empty replies in a row after an action ran. Without an outcome verifier, it now fails with `incomplete_response` and the message “The model stopped responding before confirming the task was complete.” With a verifier attached, it completes only on a fresh `Verified` result. Earlier actions are not replayed or undone. No protocol change.

- Stale command results no longer count as successful actions, even when the client omits status or reports success. Mixed-batch feedback asks for a fresh observation rather than a blanket retry.

- Model replies now have size limits: 4 MiB of action text per turn, 4 MiB for a reply sent as one JSON body, and 64 KiB for an HTTP error body. An oversized response fails the turn with a fixed message. The text that crosses the limit is not run, and nothing is truncated, replayed or retried. Compatibility: a 408, 429 or 5xx error with a body over 64 KiB is no longer retried, and an oversized OpenRouter 400 no longer triggers the reasoning fallback. No wire change.

- Both streaming model clients now wait for the complete event before forwarding actions. A trailing error field prevents delivery. Invalid UTF-8 and lines or joined event data over 4 MiB now fail the stream.

- Drawing commands written as `ink TOOL` now land in the right place with models that use normalized 0–1000 coordinates. Pen strokes, eraser, selection and `text1` map the same way as their direct forms, and label text is kept exactly. `ink bg` stays in screenshot pixels. The tool reference now states that pen strokes and shapes are visual overlays, while `note`, `text1` and `label` render literal words.

- `with_outcome_verifier` now affects planner completion. Explicitly attached verifiers must confirm the result, including after an action followed by empty replies. Uncertainty, a skipped check, stale evidence or timeout now reports failure without replay. The default remains off. No wire change.

- A task no longer reports success when the model repeats `finish` after the client skipped or failed its commands and no action ran. The model still gets one second look; then the task fails with a clear reason and nothing is replayed. Goals that were already done without any attempt, and tasks where a later action ran, still complete. Traces now record `finish` as the model's own report, not as verification. Rust callers constructing `OgTurnSummary` with exhaustive literals must include `skipped_or_failed_action`; the wire format is unchanged.

- `PendingConfirmations` now removes its entry when a waiting confirmation is dropped, such as on timeout or cancellation. A duplicate concurrent wait for the same check id is denied instead of replacing the original.

- An absent outcome verifier now reports `Skipped` instead of falsely reporting `Verified`, including for failed tasks. This adds a public `VerificationOutcome::Skipped` variant, so downstream exhaustive `match` expressions need a new arm. Task completion is unchanged; nothing calls the verifier yet.

- A delayed rejection tied only to a previous task’s command no longer revokes the replacement task’s submission permission or enters its feedback. Unknown or ambiguous rejections still revoke permission.

- Add optional scroll speed on the bundled Mac route. `scroll 0,600,8` sends 600 vertical pixels in paced ticks; compact `scroll600,0,8` uses the legacy reversed argument order. Explicit speeds require observed app focus and stop on focus loss, physical input or cancellation. Omitting speed keeps the original single command.

- Route “Kindly, focus Hermes” through direct bundle activation. The bundled guard rejects Command-Tab chords for recognized named destinations rather than switching to an unverified app. Compound requests may now require manually focusing the destination first.

- The bundled Mac input guard now blocks clicks and keyboard shortcuts for explicit prohibitions such as “do not click the paper airplane” and “don’t press Command-D”, even without a Send keyword. This conservative rule can also withhold other input in a mixed instruction.

- **`Decision::Confirm` now genuinely pauses for an explicit external allow/deny instead of silently behaving like `Decision::Block`.** `sky_bridge_protocol::guardian::check()` previously collapsed every non-`Allow` verdict into the same failure (`ensure!(outcome == "allow")`), so a reviewer answering `confirm` ("unclear, ask a human") was denied exactly like `block` ("clearly not authorized") with no way to actually ask anyone. `check()` now takes an optional `&dyn ConfirmResolver`; on `Decision::Confirm` it races `resolver.await_decision(check_id)` against the identical 10s timeout and the identical turn-cancellation fence already used for the Guardian review itself (`crates/sky-bridge-protocol/src/guardian.rs:294-389`). Only an explicit `true` from the resolver is treated as allow. No resolver attached, an explicit `false`, a timeout, or cancellation all fail closed, identical to today's `Block` path — nothing here can silently allow. A new `PendingConfirmations` type (same file) is the deterministic primitive: one `tokio::sync::oneshot` per outstanding `check_id`, registered when `check()` starts waiting and consumed by a `resolve(check_id, allow)` call from whatever eventually supplies the real decision. `OgTurnStreamer` grows a matching optional `confirm` field and `with_confirm_resolver(...)` builder (`crates/sky-bridge-protocol/src/og_compiler.rs`) so a future caller can attach one; today no production call site does, so every `Confirm` in the shipped build still times out and fails closed exactly as before this change for any caller that doesn't explicitly attach a resolver. **What this does not cover, by design, in this pass:** no SwiftUI dialog, no admin HTTP route, and no native safety-event handler calls `PendingConfirmations::resolve()` anywhere yet — there is no live trigger for a human to actually answer "allow" or "deny" through. Wiring an actual human-facing trigger (a SwiftUI confirm/deny dialog bound to `computer.safety.started`'s `check_id`, and/or an `/admin/v1/...` endpoint that calls `resolve()`) is separate, unscheduled follow-on work; until it lands, this change only replaces "Confirm silently equals Block" with "Confirm still fails closed like Block, but the primitive to pause it for a real decision now exists and is unit-tested." Three new focused tests in `crates/sky-bridge-protocol/src/webrtc_peer.rs` (`guardian_confirm_without_resolver_fails_closed_like_block`, `guardian_confirm_resolved_allow_dispatches_after_pause`, `guardian_confirm_pending_resolution_stops_on_abort`) cover: no resolver attached, a resolver that explicitly allows, and cancellation mid-pause. `agents/omni-deepseek-cascade/src/guardian.rs` is unchanged — it already returns `Decision::Confirm` correctly from a model's `"confirm"` verdict; the gap was entirely in how the protocol crate's `check()` consumed that verdict.

- **Clamp out-of-frame pixel coordinates when the real frame size is known.** `parse_coord_axes` (used by `move`, `click`, `double_click`, `right_click` and `drag` pixel-space `og` lines) now clamps an absolute pixel coordinate into `0..=width`/`0..=height` when the caller supplies the real captured frame size, mirroring the existing `rescale_og_line_norm1000` clamp for normalized `0..1000` input (Gemini/DeepSeek/Qwen3-VL). Previously only normalized coordinates were bounds-checked; a pixel-space provider emitting an out-of-frame coordinate (e.g. `move9999,9999` against a 1200x800 frame) was dispatched to the native app unclamped. `compile_og_line` and `parse_coord_axes` now take `width: Option<u32>, height: Option<u32>`; the production dispatch path (`ResilientOgDeltaFilter`, `orchestrator.rs`) always passes the real frame size, so this is a behavior change there. Callers that don't know the frame size (the standalone `--check-model` CLI path, which has no provider frame) pass `None`/`None` and get byte-identical unclamped behavior to before. Relative deltas (`move +dx,-dy`) are never clamped, same as the norm1000 path. This closes the one concrete gap found while auditing "Translate and validate AI-generated actions for native app execution" — the translate/validate/dispatch pipeline itself was already complete and well-tested for the existing fixed `og` DSL vocabulary; a separate, not-yet-built proposal for provider-declared action schemas (decisions page, "Proposed compatibility design, not yet verified") is distinct, larger, unscheduled work and is not addressed here.

- **Report the selected model adapter and its limits.** `--check-model` and the [admin capability report](docs/model-capabilities.md) distinguish observed vision, output streaming and actions from adapter limits on persistent sessions and live multimodal input. Local cancellation does not confirm a remote stop. Switching routes invalidates old results. No extra probes or routing changes.

- **Confirmed the primary model interface already requires no shared provider state, and added an off-by-default outcome-verification seam.** No behavior changed; this is an architecture review plus a new, unused-by-default extension point. (1) `CuaClient` already selects between the OpenAI-compatible (`DeepSeekCuaClient`) and native Anthropic Messages (`AnthropicCuaClient`) implementations as a two-variant enum built once per session from config; exactly one variant is ever constructed, each owns its own HTTP client/endpoint/key/model, and neither reads the other's state. This required no code change, only this documented confirmation. See [docs/openai-compatible.md#provider-independence-openai-compatible-and-anthropic](docs/openai-compatible.md#provider-independence-openai-compatible-and-anthropic). (2) `sky_bridge_protocol::outcome_verifier` adds an `OutcomeVerifier` trait mirroring the `DraftClassifier`/`SpokenIntentClassifier` seam pattern (#56, #10): typed async input/output, with `CascadeOrchestratorBackend` holding one (`outcome_verifier()` / `with_outcome_verifier(...)`) that defaults to `NoopOutcomeVerifier`, a no-op always reporting `Skipped`. No real verifier ships, no model or network call is made, and nothing calls `verify()` from any dispatch, completion or safety path in this change — Guardian, attempt-budget enforcement and draft/submission checks are unaffected whether or not a verifier is attached. See [docs/openai-compatible.md#outcome-verification-seam-architectural-seam-only-no-verifier-shipped](docs/openai-compatible.md#outcome-verification-seam-architectural-seam-only-no-verifier-shipped).

- **Surface the model-capability check through the bundled bridge's admin status, not just the standalone CLI.** `GET /admin/v1/capabilities` reports whether the configured custom model can be checked (`available`, `model`, a plain `reason` if not) and the last cached result (`last_check`, `null` until one has run); it never makes a network request, so polling it has no cost. `POST /admin/v1/capabilities/check` is the only way a check actually runs — always explicit, never automatic on startup, status polls or mode switches — and caches its result for the next `GET`. It reuses the existing `check_model` logic unchanged (no duplicated check), on the same `AgentServerConfig` a real session on that model profile would build. Fails closed with `409 Conflict` for official passthrough (nothing configured) and for a generic custom upstream that isn't one of SkyBridge's own model profiles (no model name to check). No new unauthenticated network surface (same admin router, same loopback bind, same access boundary) and no change to any existing `/admin/v1/status` field. See [docs/model-capabilities.md](docs/model-capabilities.md#through-the-bundled-bridges-admin-status).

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
