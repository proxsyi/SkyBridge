<a name="top"></a>

<div align="center">

<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/skybridge-logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/skybridge-logo-light.svg">
    <img src="assets/skybridge-logo-dark.svg" alt="SkyBridge" height="42" align="absmiddle">
  </picture>
  &nbsp;SkyBridge
</h1>

**Use the native Skydive app with a vision model you choose.**

[Build on macOS](#build-on-macos) · [Connect a model](#connect-a-model) · [Voice](docs/local-speech.md) · [Changelog](CHANGELOG.md)

</div>

SkyBridge is a Rust backend and a Mac menu bar app. Keep Skydive’s interface, screen capture and action execution. Switch between the official service and a custom server without replacing the client.

> **Source build** · Apple silicon · macOS 14+ · On-device voice requires macOS 26+ and a build with the macOS 26 SDK or newer.
>
> This independent project is not affiliated with OpenAI. It does not include or modify Skydive.

## Build on macOS

Install ChatGPT and Skydive separately. Finish Skydive onboarding first, including sign-in and the screen recording, accessibility and microphone permissions you intend to use. For the build, use Xcode, stable Rust and Homebrew.

```sh
git clone https://github.com/proxsyi/SkyBridge.git
cd SkyBridge
brew install opus
MACOSX_DEPLOYMENT_TARGET=14.0 CARGO_PROFILE_RELEASE_STRIP=none cargo build --locked --release -p sky-bridge -p omni-deepseek-cascade
./apps/SkyBridgeMenuBar/build_app.sh
open target/SkyBridge.app
```

This builds a local app, not a notarized installer. Review the setup checklist before enabling custom routing. Setup can request administrator approval for a local certificate authority and system network rules. To remove them, use **⋯ → Full Uninstall (Remove Local CA)…** before deleting the app.

## Connect a model

| What you have | Where to start |
| :--- | :--- |
| The official service | Leave custom routing off. |
| A Skydive-compatible agent server | Enter its server URL in the menu app, save a preset and enable custom routing. |
| A local single-model profile | Use a keyless loopback URL such as `http://127.0.0.1:8000/p/local/v1`. Its `/models` endpoint must return one model. |
| A standard image-capable Chat Completions API | Configure the [standalone agent](docs/openai-compatible.md). A generic API URL is not a native Skydive server. |

Check a compatible model before giving it a task. Replace the URL and model ID with yours. This sends a generated test image and may incur provider charges, but does not execute the proposed actions.

```sh
./target/release/omni-deepseek-cascade --provider openai-compatible \
  --cua-base-url http://127.0.0.1:8000/v1 \
  --cua-model your-vision-model --check-model
```

**Choose a trusted endpoint.** The model can receive screen images, instructions and final transcripts. A local URL can forward requests to a remote provider. Standard Chat Completions uses a separate request per step, not continuous vision. [Check model capabilities](docs/model-capabilities.md).

## Use SkyBridge

- **Settings** — Press **⌘,** while SkyBridge is active or choose **⋯ → Settings…**. Manage launch at login and voice input. Restart SkyBridge after changing voice input.
- **Voice** — English transcription runs on your Mac and defaults on for supported bundled profiles. Try “How many days are in a week?” Say “stop” to interrupt an active task. SkyBridge does not generate spoken replies. [Speech setup and limits](docs/local-speech.md)
- **Trajectory Inspector** — Review saved sessions by frame, action, prompt and timing. An empty list is normal without recorded traces. Opening the inspector does not start recording.
- **Guardian** — Optional command review is off by default. It can block a command. If it is unsure, the command is denied unless you turn on **Ask me when Guardian is unsure** and approve the exact actions with Touch ID. [How review works](docs/openai-compatible.md#optional-guardian)

### When a custom model stops responding

For OpenAI-compatible and Anthropic requests, SkyBridge waits up to 50 seconds for the first nonblank text, including HTTP headers and any OpenRouter reasoning fallback. This leaves room for a slow first response. After each nonblank text delta reaches the command handler, the next output or stream ending has 12 seconds. Keepalives, usage, reasoning-only events and partial network packets do not extend either wait. A nonstreaming JSON reply must arrive in full within the first window. Connection setup still has a 10-second limit and provider I/O has a 60-second ceiling per attempt.

A timeout ends the task without replaying it or completing an unfinished command. SkyBridge requests release of held input and cancellation of unfinished typing. Check what already happened before giving a new instruction: cleanup cannot undo actions or guarantee delivery to a disconnected client. These are provider waits, not a whole-task deadline. They do not interrupt a Guardian check or command send in progress. Other transient failures before output, such as an HTTP 429, retain their bounded fresh-screen retries. Slow but healthy models can still exceed these limits. Native passthrough is unchanged.

### Named-app input

On saved local single-model profiles the bundled Mac helper checks the frontmost name and bundle for recognized app destinations before sensitive input. Use an explicit marker, e.g. “In the TextEdit app, type hello.” For standalone requests like “Focus the Hermes app, please”, “Switch to ChatGPT” or “Open iMessage”, the helper checks the frontmost bundle and, if needed, asks macOS once to open the exact bundle. Supported names are Hermes (not its installer), ChatGPT, Messages/iMessage and TextEdit. The helper allows up to three seconds to verify the switch. If the app was already frontmost, it returns immediately. After its own verified switch, it samples the frontmost bundle for 1.5 seconds, allowing up to 250 ms for each read, including the last one. Lost or unreadable focus, a timeout or an interruption that advances the input fence fails verification. Even a return to the original app could be intentional, so the helper never switches back automatically. Sampling can miss brief changes and does not verify a particular window or Space. It never cycles apps, types, runs a model turn or saves a note for these requests. Cancellation stops waiting but cannot undo an open already accepted by macOS.

Direct activation requires a same-user, signed Skydive client on the bundled custom profile’s redirected loopback HTTPS route. SOCKS and unverifiable sessions cannot activate apps. Guardian cannot review a local open, so enabling it also blocks these requests. If verification fails, bring the app forward yourself. Other instructions, including multi-step requests, still use native commands. Destination parsing is limited to leading English forms; an unrecognized name may not bind at all. The observer cannot verify the Space, window, editable field, recipient or delivery.

Only the original task can authorize submission. Standalone “send it”, “submit the form” or “press enter” permit one bare Return attempt without typing. For “send the message hello”, the exact word must be the only command in a clean turn. A single Return in the next turn requires both an explicit success result for that batch and command ID and a screen capture newer than the post-execution timestamp. A queued write, missing or failed result, interrupted turn or method correction cannot authorize it. An initial key release before the first observation requires a fresh picture. Physical input after that observation disables sending for the rest of the task, including retries. Even a matching receipt does not prove the field contents or recipient.

For recognized English drafting requests, quoted or negated submit keys, and after any text command in the same task, the helper blocks other keyboard shortcuts, clicks and mouse holds because their targets are unknown. Focus the field first. Control characters in text are blocked, including multiline input. Clicking the Mail icon, selecting all text and game controls remain available outside a draft. This conservative filter can reject legitimate edits and miss unfamiliar wording or custom bindings; it does not identify Send buttons on screen or carry draft state into a new task. Standalone servers, simulators and native passthrough are outside this guard.

The bundled backend uses local `DraftRules` once per original task. Rust integrations can replace those rules with `CascadeOrchestratorBackend::with_local_classifier(observer, classifier)` to interpret ambiguous wording such as “Chat” as navigation. The classifier receives only the goal and its local safety flags. Uncertainty must return an error; errors, a two-second timeout or disagreement with explicit submission authority stop the task. Retries and method changes reuse the result. The classifier cannot remove explicit draft or no-send guards, supply a message body, approve Guardian checks or replace execution evidence. This is a Rust interface, not a Settings switch or an additional model call.

The custom agent limits attempts for these standalone English requests, even with Guardian off:

- “Close this tab” and other recognized single-tab requests still allow only one `press cmd+w`. “Close N tabs” (optionally “just”, “only” or “exactly” before N) allows at most N such chords, not N wire updates. The bridge cannot verify the tab count or prevent a last-tab close from closing a window.
- “Press the down arrow key twice” allows only `press down`. Use up, down, left or right; “the”, “arrow” and “key” are optional. “Move down N lines” and “move up N lines” allow only the corresponding arrow, never Return, typing or clicks.
- “Click three times”, “left click here twice” and “double click” allow only `click` or `double_click` at the current pointer, optionally with `left`. A double costs two and is rejected in full if only one remains. The bridge cannot tell what is under the pointer or whether it changes.

Use whole decimal digits or zero through ten in words for N; repetitions take “N times”, “once”, “twice” or “thrice”. Common courtesy words are accepted. Named click targets, compound tasks and unfamiliar phrasing have no count guarantee. For recognized requests other input forms are blocked. Retries, new turns and method corrections share the original allowance. A matching attempt counts before review and dispatch, even on refusal, cancellation or missing results. Existing focus, draft and review checks still apply. The cap neither requests extra actions nor proves completion. It does not cover native passthrough.

### Recording and diagnostics

The standalone agent records only when configured with `--trace-dir` or `SKY_BRIDGE_TRACE_DIR`. `--no-model-trace` overrides both. Saved traces may include unredacted screens and model traffic. New recordings exclude audio; older traces may contain microphone audio or spoken replies. Review files before sharing them.

[Session timing](docs/lifecycle-telemetry.md) · [Protocol Inspector](docs/inspector.md) · [Resource usage](docs/resource-usage.md) · [Reconnection](docs/reconnection.md)

## Development

Run `cargo test --locked --workspace -- --test-threads=1` from the repository root. The [Rust bridge](crates/sky-bridge/) handles routing, the [protocol crate](crates/sky-bridge-protocol/) handles WebRTC and events, and the [menu app](apps/SkyBridgeMenuBar/) provides native controls. To build a custom backend, start with the [server kit](crates/sky-bridge-server-kit/).

---

Original SkyBridge by [Quyu Kong (@qykong)](https://github.com/qykong) · Based on [OpenGCUA/SkyBridge](https://github.com/OpenGCUA/SkyBridge) · [MIT License](LICENSE) · [Back to top ↑](#top)
