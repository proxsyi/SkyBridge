# On-device speech

Speak instructions with any provider. Speech is turned into text on your Mac, then sent to your model the same way as a typed prompt. There is no spoken reply.

Needs macOS 26 or later on the Mac that runs the agent server, and Xcode 26 or later to build the helper.

```sh
cargo build --release -p omni-deepseek-cascade
./scripts/build_speech_helper.sh
./target/release/omni-deepseek-cascade --voice-model local --provider openai-compatible \
  --cua-base-url http://127.0.0.1:8000/v1 --cua-model your-vision-model
```

| Setting | Flag | Environment variable | Default |
| --- | --- | --- | --- |
| Turn on | `--voice-model local` | `SKY_BRIDGE_VOICE_MODEL=local` | `none` (off) |
| Helper program | `--speech-helper` | `SKY_BRIDGE_SPEECH_HELPER` | `sky-bridge-speech` next to the server program |
| Language | | `SKY_BRIDGE_SPEECH_LOCALE`, such as `en-US` | Your Mac's language |

Set the language as an environment variable; it is not read from a `.env` file. macOS may download the language the first time. Speech results that take longer than 5 seconds are ignored, so instructions spoken during that download can be lost.

## Helper replies

Each stdout line must contain one JSON object: `{"ready":true}`, `{"error":"message"}`, or `{"id":7,"text":"final transcript"}`. Only the last form can trigger a command, once, for a recent pending utterance. Custom helpers must reserve this exact shape for final text. Extra fields are rejected, even `"final":true`. Preview output is not supported yet.

Rust callers can use `CascadeOrchestratorBackend::with_spoken_intent_classifier` to supply a shared, reference-counted `Arc<dyn SpokenIntentClassifier>` for that backend's sessions. The trait is async (`async fn classify(&self, input: SpokenIntentInput<'_>) -> SpokenIntent`), mirroring the draft-interpretation classifier seam, so a remote or model-backed implementation can be swapped in without changing the orchestrator. Only accepted final transcripts reach the classifier. The default implementation, `LocalDecisionRules`, uses local deterministic rules only -- no model calls.

Emergency stop is **not** a `SpokenIntent` variant at all; the enum has no `Stop` member, so no classifier -- local or remote -- can ever produce, suppress or intercept it. Stop is detected by a deterministic `is_stop_instruction(text)` check in the orchestrator, called directly before `classify()` on every code path that reaches spoken-instruction handling, for whole stop requests such as “please stop”. It cancels the current task without sending the phrase to the model, then applies the next queued instruction if one is waiting (see below).

A classifier can return one of four outcomes:

- `SpokenIntent::Instruction` starts or replaces a task with the original text. Typed input bypasses classification.
- `SpokenIntent::Steer` changes only the method of the run that heard the utterance. The default recognizes whole English phrases “try a different way”, “try another way” and “search for TextEdit a different way” (replace TextEdit with one alphanumeric word in the current goal). A different target starts a new task. There is no general intent inference. For example, if you asked to open TextEdit, create a document and type without saving, changing how to find TextEdit does not remove the typing goal or authorize saving.
- `SpokenIntent::Queue` buffers the utterance only while a run is actively executing or paused, in a bounded FIFO of depth 4. It applies later through the same unmodified instruction path a fresh instruction would use -- the same turn, Guardian, receipt and action-count invariants -- once the run ends, whether by natural completion or by Stop (Stop cancels the run but does not clear the queue). A fifth queued utterance overflows the bound and is dropped with a warn-level log, never silently. A brand-new, non-queued instruction that supersedes the run its queue was waiting behind discards that stale queue, also with a warn-level log.
- `SpokenIntent::Ignore` discards the utterance: it starts nothing, steers nothing and queues nothing, and never falls through to `Instruction`.

The bridge ignores corrections without an executing task or from an older run, including delayed speech results after a replacement. It keeps the same task, turn budget and completed history, stops the old stream and pending actions, then requests a fresh screen before continuing. Only the latest single-line correction (at most 256 bytes, no control characters) is kept alongside the original goal. The optional Guardian receives those user instructions, not planner history or feedback. The bridge does not replay earlier commands. Already delivered actions cannot be undone, and a fresh frame does not guarantee the intended field has focus.

## Saved loopback profiles

**Voice is on by default** in the menu app on macOS 26 or newer with the bundled speech helper. This includes existing saved loopback profiles after an update. Use Skydive’s voice controls to speak or mute. SkyBridge processes incoming session audio on your Mac, not through a separate microphone. The selected model receives final transcripts and may forward them remotely. Only use profiles you trust. This does not enable recording.

To keep the app typed-only across restarts, quit it, run `defaults write com.skybridge.menubar DisableLocalSpeech -bool true` and reopen it. Set that preference to `false` and relaunch to restore the default. This opt-out takes priority over any speech URL.

For a single launch, set `SKY_BRIDGE_SPEECH_PROFILE_URL=off` to disable speech or set it to one exact saved base URL (no trailing slash) to restrict transcripts to that profile. An empty, invalid or mismatched value keeps speech off. A matching URL still explicitly requires the helper. Unset the variable to use the bundled default. Standalone bridge processes without the app capability remain typed-only by default. Official forwarding and standalone agent flags are unchanged.

[Guardian](openai-compatible.md#optional-guardian) is independent of speech. A speech URL mismatch leaves speech off, but a set `SKY_BRIDGE_GUARDIAN_PROFILE_URL` that does not exactly match the saved profile blocks session startup.

Use macOS 26 or newer and build with SDK 26 or newer. The bridge only looks beside its own executable for `sky-bridge-speech`. With speech selected, a missing or non-executable helper prevents that profile from connecting. Older SDKs build a typed-only app. Model discovery does not test speech recognition.

**Changed: cloud voice was removed**

The DashScope, OpenAI Realtime and Gemini Live voice models are gone, and so are spoken replies. This is a breaking change. Each session uses one main model. The standalone agent still requires `--voice-model local` to enable speech unless configured through its environment.

- If `--voice-model` or `SKY_BRIDGE_VOICE_MODEL` names a cloud model, the server stops with an error. Use `local` or `none`.
- Old variables such as `OMNI_MODEL`, `OMNI_VOICE` and `DASHSCOPE_REALTIME_WS_URL` also stop the server, with an error that names them. Delete them, or set `SKY_BRIDGE_VOICE_MODEL` to `local` or `none` and they are ignored.
- The flags `--omni-model`, `--omni-voice`, `--voice-ws-url`, `--dashscope-realtime-ws-url`, `--omni-image-interval-ms`, `--bridge-sidecar-url` and `--no-bridge-sidecar` no longer exist. The same goes for the bridge flags `--local-audio-playout` and `--audio-output-device`. Their variables, `SKY_BRIDGE_LOCAL_AUDIO_PLAYOUT` and `SKY_BRIDGE_AUDIO_OUTPUT_DEVICE`, are ignored.
- Old recordings still open and play in the Trajectory Inspector.

**How it behaves**

- An utterance ends after 0.8 seconds below the normal loudness threshold or a 0.8-second gap in incoming audio. The existing 60-second safety limit discards overlong speech rather than submitting a fragment.
- A quieter, steady background can also end an active utterance. For 40 consecutive 20 ms frames, PCM16 RMS must stay between 200 and 1,200, at most one third of the recent speech level, with the highest level no more than 1.35 times the lowest. The speech estimate starts at onset and gives each new noncandidate frame at or above 200 RMS 20% weight. At the endpoint the noise floor rises to at least half the lowest candidate level to prevent immediate retriggering. This rule does not unmute discarded speech or authorize a command.
- These are loudness estimates, not source identification. Quiet, even speech after louder words can split early. Loud or fluctuating background sound can still delay the endpoint or trigger another utterance.
- Except for the explicit method corrections and stop phrases above, a new instruction replaces the current task, like a new typed prompt. If you pause for longer than 0.8 seconds in the middle of a sentence, the second half replaces the first.
- Typing a prompt while you speak drops that sentence. The rest of it is ignored until you pause for 0.8 seconds. The same happens if the helper stops partway through a sentence, the app clears its audio, or repeated mouse or keyboard use stops the current task.
- The current task keeps running until your new instruction has been recognized. For an immediate stop, use the app's own controls.
- Saying only "stop", "cancel", "never mind" or a close variant ends the current task. These phrases are English only.
- Speech is found by loudness. Other voices or audio from your speakers can be taken as instructions.
- If the helper fails three times in a row, speech turns off for that session. Typed prompts keep working.

**Privacy:** audio goes only to the helper on the same Mac, which does not receive your provider API keys. Accepted instructions and corrections go to the configured model and, if enabled, Guardian. Routine lifecycle logs omit the text; model traces can contain it.
