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
| Playback guard | | `SKY_BRIDGE_PLAYBACK_GUARD=1` on the bridge process (bundled Mac helper) | Off |
| Language | | `SKY_BRIDGE_SPEECH_LOCALE`, such as `en-US` | Your Mac's language |
| [Automatic clauses](#automatic-spoken-clauses) | | `SKY_BRIDGE_SPECULATIVE_ROUTING=0` to disable | On |

The optional playback guard discards the whole utterance if Core Audio reports output activity or a query fails while the helper reads its frames. It does not record output. Silent streams (including a client holding output open) can suppress all voice commands, **including spoken Stop**. Keep manual stop available. This is not source separation: short playback between samples, audio delayed in transit and external speakers are not covered. With the guard on, Rust waits for final recognition before sending any transcript to the model, even if early routing is enabled. Use typed input when isolation is required.

Set the language as an environment variable; it is not read from a `.env` file. macOS may download the language the first time.

The bundled helper uses the first pass for previews only. Previews go to your selected model by default unless you disable automatic clauses or enable playback guard. At the end of speech it reprocesses the whole utterance once with the same on-device recognizer, without provisional results. For longer utterances the helper releases the second-pass buffer and uses the streaming analyzer’s finalized segments. It keeps at most 60 seconds plus 300 ms of pre-roll per utterance in memory, never writes audio to disk, and skips the second pass for discarded speech. If input backs up beyond 512 queued frames the helper fails rather than skipping audio inside a command. Custom helpers need not make two passes.

## Helper replies

Each stdout line contains one JSON object. The helper reports readiness with `{"ready":true}` and errors with `{"error":"message"}`.

- `{"id":7,"preview":"current words"}` updates a provisional transcript.
- `{"id":7,"text":"final transcript"}` finalizes that utterance. A revision is not a second instruction to repeat an action.

## One conversation

Speech and typed input belong to the same conversation. The selected model receives the available context directly and decides what a follow-up means. There is no separate classification prompt or task queue. Streaming a reply and updating a request do not by themselves constitute full duplex.

Use the frontend Stop control to cancel bridge actions immediately. Spoken requests depend on recognition and model processing. See [interaction settings](../README.md#interaction-settings) for optional feedback and provider steering.

## Saved loopback profiles

**Voice is on by default** in the menu app on macOS 26 or newer with the bundled speech helper. This includes existing saved loopback profiles after an update. Use Skydive’s voice controls to speak or mute. SkyBridge processes incoming session audio on your Mac, not through a separate microphone. The selected model receives final transcripts, plus tentative ones by default unless early routing is disabled or playback guard is on, and may forward them remotely. Only use profiles you trust. This does not enable recording.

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

- An utterance ends after 0.8 seconds below the normal loudness threshold or a 0.8-second gap in incoming audio.
- A quieter, steady background can also end an active utterance. For 40 consecutive 20 ms frames, PCM16 RMS must stay between 200 and 1,200, at most one third of the recent speech level, with the highest level no more than 1.35 times the lowest. The speech estimate starts at onset and gives each new noncandidate frame at or above 200 RMS 20% weight. At the endpoint the noise floor rises to at least half the lowest candidate level to prevent immediate retriggering. This rule does not unmute discarded speech or authorize a command.
- These are loudness estimates, not source identification. Quiet, even speech after louder words can split early. Loud or fluctuating background sound can still delay the endpoint or trigger another utterance.
- A pause can split one sentence into separate requests. A new instruction can replace the previous task.
- Typing a prompt while you speak drops that sentence. The rest of it is ignored until you pause for 0.8 seconds. The same happens if the helper stops partway through a sentence, the app clears its audio, or repeated mouse or keyboard use stops the current task.
- A provisional transcript can interrupt the active response. For an immediate stop, use the app's own controls.

- Speech is found by loudness. Other voices or audio from your speakers can be taken as instructions.
- With the playback guard enabled, `{"id":7,"blocked":true}` ends an utterance without recognition. It does not count as an empty transcript.
- After two empty transcripts, the bridge replaces the recognizer when no other speech is pending. If results stay empty, it can replace it again after 30 seconds and at least two more empty results, without repeating alerts or replaying audio. Recognized words reset this cooldown. It releases an idle, ready recognizer after a minute without audio. The next audio starts it again.
- The helper retries after failures without replaying previous audio. Typed prompts keep working.

**Privacy:** audio goes only to the helper on the same Mac, which does not receive your provider API keys. Accepted transcripts, including background speech, go to the selected model as conversation input. Accepted instructions and corrections also go to Guardian if enabled. With native previews enabled and playback guard off, the configured model also receives tentative text, which may be wrong or later revised. Routine lifecycle logs omit the text; model traces can contain it.
