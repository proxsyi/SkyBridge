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

### Bridging Every Computer-Use Agent to Skydive.

[![Download SkyBridge for macOS](https://img.shields.io/badge/DOWNLOAD-SKYBRIDGE%20FOR%20MACOS-000000?style=for-the-badge&logo=apple&logoColor=white&labelColor=555555)](https://github.com/OpenGCUA/SkyBridge/releases/latest)

[**Install**](#install) · [Demo](#demo) · [Screenshots](#screenshots) · [Server Kit](#server-kit) · [Architecture](#architecture) · [License](#license)

<br>

<img src="assets/skybridge-hero.gif" alt="SkyBridge — Switch Skydive.app between OpenAI Official and Gemini, Qwen, DeepSeek, Kimi, or Your Custom Computer-Use Agent" width="820">

</div>

<br>

**Use `Skydive.app` with any Computer-Use Agent you want — and flip back to official OpenAI in one click.**

SkyBridge gives you two things out of the box:

- **🔀 One-Click Switch (`SkyBridge.app`)** — A clean macOS menu bar app (English / 中文) that connects `Skydive.app` to any custom agent running locally or on your server with a single toggle, and switches straight back to official OpenAI anytime.
- **🧩 Agent Server Kit (`server-kit`)** — A simple toolkit that lets you plug your own Computer-Use Agent into `Skydive.app` as an agent server.

> [!NOTE]
> Independent MIT open-source project, not affiliated with or endorsed by OpenAI. Does not distribute or modify `Skydive.app`.

<a name="install"></a>

## ⬇️ Install

**Requirements:** macOS 14+ (Apple Silicon) with **ChatGPT** and **Skydive (`Skydive.app`)** installed.

> [!IMPORTANT]
> **Before installing or enabling SkyBridge:** make sure you have already installed both **ChatGPT** and **Skydive (`Skydive.app`)**, and completed **Skydive's initial onboarding** (signing in and granting macOS Screen Recording, Accessibility, and Microphone permissions).

[![Download SkyBridge for macOS](https://img.shields.io/badge/DOWNLOAD-SKYBRIDGE%20FOR%20MACOS-000000?style=for-the-badge&logo=apple&logoColor=white&labelColor=555555)](https://github.com/OpenGCUA/SkyBridge/releases/latest)

1. Open the downloaded `.dmg`, drag **SkyBridge.app** into `/Applications`, and launch it.
2. Complete the guided **First-Run Onboarding** checklist in the menu bar (`Skydive Ready` → one-time `System Auth` setup, scoped strictly to `Skydive.app`).
3. Start your own Agent Server and enter its URL in the menu bar. SkyBridge does not include one.
4. Flip the main switch **ON** (Custom Agent) or **OFF** (Official OpenAI) anytime—no repeated password prompts.

<details>
<summary><b>Build from source or run the standalone reference agent</b></summary>

Requires [Rust](https://rustup.rs/) and Xcode Command Line Tools:

```bash
git clone https://github.com/OpenGCUA/SkyBridge.git && cd SkyBridge
./scripts/package_dmg.sh   # -> target/SkyBridge-0.1.0-arm64.dmg
```

The reference agent is a separate program. The app does not include or manage it. To run it on a local or remote machine:

```bash
cargo build --release -p omni-deepseek-cascade

# Supported providers: openai | gemini | anthropic | openrouter | deepseek | dashscope | local | openai-compatible
OPENAI_API_KEY="sk-..." ./target/release/omni-deepseek-cascade \
  --provider openai --host 127.0.0.1 --port 8765

# Or run keyless against a local Ollama / LM Studio / vLLM server:
./target/release/omni-deepseek-cascade \
  --provider local --host 127.0.0.1 --port 8765
```

Verify with `curl -s http://127.0.0.1:8765/healthz`, enter `http://127.0.0.1:8765` in **SkyBridge**, and toggle **ON**.

The agent uses one main vision model and takes typed instructions. To speak instead, turn on [on-device speech](docs/local-speech.md) with `--voice-model local`. **Breaking change:** cloud voice models and spoken replies were removed; [see what to change](docs/local-speech.md).

To see what your model supports, run the agent once with `--check-model`; see [model capabilities](docs/model-capabilities.md).

To log the server's own CPU, memory and WebRTC traffic, see [resource usage](docs/resource-usage.md).

For what happens when a connection is lost, see [lost connections](docs/reconnection.md).

Recording is off by default. Set `--trace-dir` or `SKY_BRIDGE_TRACE_DIR` to record screen frames and model traffic. `--no-model-trace` overrides either setting. To keep an agent's history in the Trajectory Inspector of an app installed in `/Applications` on the same Mac, use `--trace-dir "$HOME/Library/Application Support/SkyBridge/traces"`.

</details>

<a name="demo"></a>

## 🎬 Demo

Voice-to-GUI transit planning on Amap (`ditu.amap.com`) and structured summary synthesis in macOS **TextEdit**, driven end-to-end through `Skydive.app` + **SkyBridge** (recorded before cloud voice was removed):

[![Watch SkyBridge Demo — Voice-to-GUI Amap Transit & TextEdit (0:49)](assets/demo-amap-transit.jpg)](https://github.com/user-attachments/assets/f735d3bf-5297-46ba-b9f3-e99f34147c0a)

<a name="screenshots"></a>

## 🖼️ Menu Bar App & Trajectory Inspector

One-click Custom ↔ Official switching, saved server presets, and visual step-by-step trajectory replay (`⌘H`):

<table>
<tr>
<td align="center" width="50%">
<b>Custom Agent Server (ON)</b><br><br>
<img src="assets/screenshot-menubar-custom.png" alt="SkyBridge Menu Bar App — Custom Mode ON" width="340">
</td>
<td align="center" width="50%">
<b>Official Direct Passthrough (OFF)</b><br><br>
<img src="assets/screenshot-menubar-official.png" alt="SkyBridge Menu Bar App — Official Mode OFF" width="340">
</td>
</tr>
</table>

![SkyBridge Trajectory Inspector — frame-accurate action overlay, multimodal timeline, and per-step latency metrics.](assets/screenshot-trajectory-inspector.png)

<a name="server-kit"></a>
<a name="custom-server"></a>

## 🧩 Build Your Own Agent Server (`server-kit`)

Turn your own vision or multimodal model into a `Skydive.app`-compatible Computer-Use Agent server without rebuilding screen streaming, microphone input, or desktop input from scratch:

1. Implement `sky_bridge_protocol::SkyBridgeAgentBackend` (per-session `SkyBridgeSessionHandler`).
2. Wrap sessions with `sky_bridge_server_kit::AgentSessionContext` for settle-gated screen frames and turn preemption.
3. Mount `sky_bridge_protocol::axum_router` + `sky_bridge_server_kit::build_trace_api_router` so `⌘H` replays your trajectories automatically.

Reference implementation: [`agents/omni-deepseek-cascade/src/`](agents/omni-deepseek-cascade/src/).

<a name="architecture"></a>

## 🏗️ Architecture

![SkyBridge Architecture](assets/architecture.svg)

| Layer | Path | Role |
| --- | --- | --- |
| **Menu Bar App** | [`apps/SkyBridgeMenuBar/`](apps/SkyBridgeMenuBar/) | SwiftUI switcher (EN / 中文), First-Run Onboarding, and Trajectory Inspector (`⌘H`). |
| **Local Bridge** | [`crates/sky-bridge/`](crates/sky-bridge/) | Per-app Split-TLS (`:8443`) & `SOCKS5` (`:1086`), lease-based route watchdog, and SQLite vault isolation. |
| **Protocol Layer** | [`crates/sky-bridge-protocol/`](crates/sky-bridge-protocol/) | Native `HTTP + WebRTC` signaling, H.264/Opus media pipeline, and streaming `og` action compiler. |
| **Server Kit** | [`crates/sky-bridge-server-kit/`](crates/sky-bridge-server-kit/) | `AgentSessionContext`, adaptive frame settle gating, turn preemption, and v2 screen recording and archive API. |
| **Reference Agent** | [`agents/omni-deepseek-cascade/`](agents/omni-deepseek-cascade/) | Standalone multi-provider reference server (OpenAI, Gemini, Claude, OpenRouter, DeepSeek, DashScope, Local Ollama / LM Studio / vLLM, and any [OpenAI-compatible server](docs/openai-compatible.md)). |

## 🛡️ Safety & Cleanup

- **Zero stale routes**: Route Watchdog restores `/etc/hosts` and `pf` automatically on switch-off, quit, or crash.
- **Private keys stay local**: TLS private keys use `0600` permissions, and the reference agent removes its provider API key from text traces. Screen recordings are not redacted. New traces contain no audio. Older recordings may include unredacted microphone audio and spoken replies.
- **Clean uninstall**: Click `⋯ → Full Uninstall (Remove Local CA)…` in the menu bar, then trash `SkyBridge.app`.

<a name="license"></a>

## ⚖️ License

[MIT License](LICENSE) · PRs welcome (run `cargo test --workspace` before opening a PR).

<div align="center">
<br>
<sub>SkyBridge Contributors · <a href="#top">Back to top ↑</a></sub>
</div>
