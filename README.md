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
- **Guardian** — Optional command review is off by default. It can block a command, but a request for confirmation does not open an approval dialog. [How review works](docs/openai-compatible.md#optional-guardian)

### Named-app input

On saved local single-model profiles, the bundled Mac helper recognizes an explicit app destination ("open Hermes", "focus the Hermes app", "switch to TextEdit", "in the TextEdit app, type hello") and checks the frontmost app before letting keyboard input, clicks or drags through for it. An unmarked or partial name (anything that isn't exactly a known app, or doesn't end at a clear `app`/`application` marker) is never guessed at; it fails closed rather than matching a shorter, wrong app. A trailing courtesy word ("...please.") does not change whether a request is focus-only.

A focus-only request (no further action asked) may reach the app only through the macOS app-switcher chord or, if that can't reach it, Spotlight open + typing the exact app name + confirm — each its own turn so focus is rechecked first; nothing else is allowed. A request naming an app plus more to do (type, click) still requires the frontmost app to already match before that further input is allowed. Typing a draft is never itself authorization to send it: Return/Enter and other submit actions are blocked unless the request explicitly says to send, submit, or press enter/return, even when several commands are batched in one turn. This guard does not cover standalone servers, simulators or native passthrough, and cannot control which macOS Space ends up active after a switch.

### Recording and diagnostics

The standalone agent records only when configured with `--trace-dir` or `SKY_BRIDGE_TRACE_DIR`. `--no-model-trace` overrides both. Saved traces may include unredacted screens and model traffic. New recordings exclude audio; older traces may contain microphone audio or spoken replies. Review files before sharing them.

[Session timing](docs/lifecycle-telemetry.md) · [Protocol Inspector](docs/inspector.md) · [Resource usage](docs/resource-usage.md) · [Reconnection](docs/reconnection.md)

## Development

Run `cargo test --locked --workspace -- --test-threads=1` from the repository root. The [Rust bridge](crates/sky-bridge/) handles routing, the [protocol crate](crates/sky-bridge-protocol/) handles WebRTC and events, and the [menu app](apps/SkyBridgeMenuBar/) provides native controls. To build a custom backend, start with the [server kit](crates/sky-bridge-server-kit/).

---

Original SkyBridge by [Quyu Kong (@qykong)](https://github.com/qykong) · Based on [OpenGCUA/SkyBridge](https://github.com/OpenGCUA/SkyBridge) · [MIT License](LICENSE) · [Back to top ↑](#top)
