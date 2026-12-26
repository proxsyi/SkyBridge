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

The bundled helper uses the first pass for previews only. At the end of speech it reprocesses the whole utterance once with the same on-device recognizer, without provisional results. Only this second pass supplies the final text. It keeps at most 60 seconds plus 300 ms of pre-roll per utterance in memory, never writes audio to disk, and skips the second pass for discarded speech. If input backs up beyond 512 queued frames the helper fails rather than skipping audio inside a command. Custom helpers need not make two passes.

## Helper replies

Each stdout line contains one JSON object. The helper reports readiness with `{"ready":true}` and errors with `{"error":"message"}`.

- `{"id":7,"preview":"current words"}` replaces the preceding preview for that utterance. This optional local update cannot start, steer, or queue a task. It is not sent to the planner.
- `{"id":7,"text":"final transcript"}` is the only executable form. The bridge accepts it once, after speech ends, for a recent pending utterance. Extra fields are rejected, even `"final":true`. Existing final-only helpers remain compatible.

Rust callers can use `CascadeOrchestratorBackend::with_spoken_intent_classifier` to supply an `Arc<dyn SpokenIntentClassifier>` for that backend's sessions. Only accepted final transcripts reach the classifier. The default `StopPhraseClassifier` recognizes whole stop requests such as “please stop” locally. `SpokenIntent::Stop` stops the current task without sending the phrase to the model. `SpokenIntent::Instruction` starts or replaces a task with the original text. Typed input bypasses classification.

`SpokenIntent::Steer` changes only the method. The default recognizes whole English phrases “try a different way”, “try another way” and “search for TextEdit a different way” (replace TextEdit with one alphanumeric word in the current goal). A different target starts a new task. There is no general intent inference. For example, if you asked to open TextEdit, create a document and type without saving, changing how to find TextEdit does not remove the typing goal or authorize saving.

The bridge ignores corrections without an executing task or from an older run, including delayed speech results after a replacement. It keeps the same task, turn budget and completed history, stops the old stream and pending actions, then requests a fresh screen before continuing. Only the latest single-line correction (at most 256 bytes, no control characters) is kept alongside the original goal. The optional Guardian receives those user instructions, not planner history or feedback. The bridge does not replay earlier commands. Already delivered actions cannot be undone, and a fresh frame does not guarantee the intended field has focus.

## Pause, continue and queue

**No model that makes these decisions ships yet.** The default classifier never returns the queue and continue intents, so these controls only work with a classifier you supply. SkyBridge does not look for words itself. Your classifier decides what an utterance means, and the session carries it out.

`SpokenIntentClassifier::classify` is async. It receives a `SpokenIntentInput` with the transcript, the running or held goal, whether work is held, and how many items are queued.

| Intent | Effect |
| --- | --- |
| `Pause`, `Stop` | Stops the current task, releases held keys and buttons, and holds the goal and the queue. Repeating it changes nothing. |
| `Continue` | Resumes the held goal from a fresh screen, with the same task, turn budget, input policy and history. The queue follows. |
| `StopEverything` | Stops the current task and clears the held goal and the queue. |
| `Queue` | Runs the utterance after the current work. With nothing running or held, it starts right away. |
| `Instruction` | Replaces the current or held goal. Queued items stay and run afterwards. |
| `Ignore` | Does nothing. |

- The queue holds four items. A fifth is refused with an error in the app.
- The next item starts only after a task completes. If a task fails, or physical input or an audio clear interrupts it, the queue is held.
- `Continue` needs a ready session that has not changed since the pause and, where SkyBridge can see the front app, the same app in front. Otherwise the app shows an error and everything stays held. Go back to the first app and continue again.
- If the app clears its audio while work is held, that work can no longer continue. Use `StopEverything` or give a new instruction.
- Commands already sent are never sent again, but the model sees the screen anew and chooses its next action itself. A held request that only switches apps fails on `Continue` instead of switching again.
- The app shows a paused task as ended until it resumes.
- A decision has 1.5 seconds. If it is late, panics, or you give newer input first, the utterance is dropped and never runs later. The one exception: if only a queued item started in the meantime, `Pause`, `Stop` and `StopEverything` still apply to it.
- Typed prompts and the app's own controls never wait for a decision. Utterances are decided one at a time, in order.
- Closing the session clears the held goal and the queue.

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
- Saying only "stop", "cancel", "never mind" or a close variant stops the current task. With the default classifier you cannot resume it by voice. These phrases are English only.
- Speech is found by loudness. Other voices or audio from your speakers can be taken as instructions.
- If the helper fails three times in a row, speech turns off for that session. Typed prompts keep working.

**Privacy:** audio goes only to the helper on the same Mac, which does not receive your provider API keys. Accepted instructions and corrections go to the configured model and, if enabled, Guardian. Routine lifecycle logs omit the text; model traces can contain it.
