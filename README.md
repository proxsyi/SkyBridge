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
- **Voice** — English transcription runs on your Mac and defaults on for supported bundled profiles. Use the frontend Stop control for immediate cancellation. See [on-device speech](docs/local-speech.md).
- **Trajectory Inspector** — Review saved sessions by frame, action, prompt and timing. An empty list is normal without recorded traces. Opening the inspector does not start recording.
- **Guardian** — Optional command review is off by default. It can block a command. If it is unsure, the command is denied unless you turn on **Ask me when Guardian is unsure** and approve the exact actions with Touch ID. [How review works](docs/openai-compatible.md#optional-guardian)

### When a custom model stops responding

For OpenAI-compatible and Anthropic requests, SkyBridge waits up to 50 seconds for the first nonblank text, including HTTP headers and any OpenRouter reasoning fallback. This leaves room for a slow first response. After each nonblank text delta reaches the command handler, the next output or stream ending has 12 seconds. Keepalives, usage, reasoning-only events and partial network packets do not extend either wait. A nonstreaming JSON reply must arrive in full within the first window. Connection setup still has a 10-second limit and provider I/O has a 60-second ceiling per attempt.

A timeout ends the task without replaying it or completing an unfinished command. SkyBridge requests release of held input and cancellation of unfinished typing. Check what already happened before giving a new instruction: cleanup cannot undo actions or guarantee delivery to a disconnected client. These are provider waits, not a whole-task deadline. They do not interrupt a Guardian check or command send in progress. Other transient failures before output, such as an HTTP 429, retain their bounded fresh-screen retries. Slow but healthy models can still exceed these limits. Native passthrough is unchanged.

### Interaction settings

The selected model interprets requests and chooses how to act. A request to draft does not authorize sending; an explicit request to send does. These are distinctions for the model, not a grammar enforced by the bridge. The model may use a background window when the available controls support it.

- **Native Interaction** defaults on. The intended controls are the shared screen, keyboard and Skydive pointer. Turning it off allows provider tools within the permissions you granted. SkyBridge cannot enforce restrictions on undisclosed tools inside a remote service.
- **Hybrid vision** supplies the shared screen automatically at the start and after action batches. `look` requests a fresh view. `text_vision` requests visible text when an authorized text source is available. Neither is required to act.
- **Execution Feedback** controls automatic action reports only. The model can still request a receipt with feedback off. A receipt reports what happened to a command, not whether the goal was achieved or the user granted permission.
- **Tell model to stop** applies only with Native Interaction off and defaults on. The frontend handles Esc Esc. A local provider with turn steering can receive “stop”. Standard HTTP streams are cancelled instead; this is not proof that work outside SkyBridge has stopped. With Native Interaction off, only final speech is sent. Restart SkyBridge to apply changes to saved profiles.

### Recording and diagnostics

The standalone agent records only when configured with `--trace-dir` or `SKY_BRIDGE_TRACE_DIR`. `--no-model-trace` overrides both. Saved traces may include unredacted screens and model traffic. New recordings exclude audio; older traces may contain microphone audio or spoken replies. Review files before sharing them.

[Session timing](docs/lifecycle-telemetry.md) · [Protocol Inspector](docs/inspector.md) · [Resource usage](docs/resource-usage.md) · [Reconnection](docs/reconnection.md)

## Development

Run `cargo test --locked --workspace -- --test-threads=1` from the repository root. The [Rust bridge](crates/sky-bridge/) handles routing, the [protocol crate](crates/sky-bridge-protocol/) handles WebRTC and events, and the [menu app](apps/SkyBridgeMenuBar/) provides native controls. To build a custom backend, start with the [server kit](crates/sky-bridge-server-kit/).

---

Original SkyBridge by [Quyu Kong (@qykong)](https://github.com/qykong) · Based on [OpenGCUA/SkyBridge](https://github.com/OpenGCUA/SkyBridge) · [MIT License](LICENSE) · [Back to top ↑](#top)
