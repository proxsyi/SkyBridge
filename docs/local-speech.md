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

Set the language as an environment variable; it is not read from a `.env` file. macOS may download the language the first time. Speech results that take longer than 5 seconds are ignored, so instructions spoken during that download can be lost.

The bundled helper uses the first pass for previews only. Previews go to your selected model by default unless you disable automatic clauses or enable playback guard. At the end of speech it reprocesses the whole utterance once with the same on-device recognizer, without provisional results. Only this second pass supplies the final text. It keeps at most 60 seconds plus 300 ms of pre-roll per utterance in memory, never writes audio to disk, and skips the second pass for discarded speech. If input backs up beyond 512 queued frames the helper fails rather than skipping audio inside a command. Custom helpers need not make two passes.

## Helper replies

Each stdout line contains one JSON object. The helper reports readiness with `{"ready":true}` and errors with `{"error":"message"}`.

- `{"id":7,"preview":"current words"}` replaces the preceding preview for that utterance. See [automatic clauses](#automatic-spoken-clauses) for planning, limits and privacy.
- `{"id":7,"text":"final transcript"}` is required for ordinary tasks. The bridge accepts it once, after speech ends, for a recent pending utterance. Extra fields are rejected, even `"final":true`. Existing final-only helpers remain compatible.

The selected primary model routes each accepted final transcript in a separate text-only request, unless early routing already sent a matching one. This includes stop requests and anything the microphone picked up as background speech. The request includes up to 1,000 characters of the active or held goal, the hold flag and queue size. It adds latency and may cost tokens. No second model or local phrase list is used. Typed prompts bypass routing.

The reply must be a single complete label. It cannot execute desktop commands. A new instruction starts or replaces a task with the original transcript. A correction changes only the method, not the goal or its permissions.

The bridge refuses corrections without an executing task or from an older run, including delayed speech results after a replacement. There is one exception: your very next utterance can correct an instruction before it has begun to run. It then applies to that task, but only if nothing was running, held or queued when you finished the instruction. If such a correction is too long or has control characters, the task is held instead of continuing without it.

For an accepted correction, the bridge keeps the same task, turn budget and completed history, stops the old stream and pending actions, then requests a fresh screen before continuing. Only the latest single-line correction (at most 256 bytes, no control characters) is kept alongside the original goal. The optional Guardian receives those user instructions, not planner history or feedback. The bridge does not replay earlier commands. Already delivered actions cannot be undone, and a fresh frame does not guarantee the intended field has focus.

## Automatic spoken clauses

With speech enabled, the selected primary model starts planning from each new transcript preview. Use an inference-only endpoint you trust. Tentative words, including revisions and background speech, can leave your Mac and incur extra charges. Set `SKY_BRIDGE_SPECULATIVE_ROUTING=0` to wait for finals. Playback guard always disables preview routing.

A brief pause does not split the recording. After 300 ms of quiet, Rust checks for a completed, unambiguous single-action label for words unchanged for at least 250 ms. The request must still match the current session, input and goal. Without a match the bridge waits for the final. No button or shortcut is needed.

At most one early action per utterance is allowed: suspend live work without clearing it, or scroll the current view vertically by 120 pixels while idle with fresh video and Guardian off. No arbitrary model command, click, keystroke, submission or app launch runs early. An early scroll can change what is visible; recognition can still be wrong. A matching final continues from the remaining words without repeating that step. If recognition revises the prefix, repeat the correction separately. A later correction cannot recall an action already delivered.

The bridge waits at most one second from the final transcript for an unfinished request, reserving the remaining four seconds for normal routing if it stalls. Time spent in the queue counts toward both deadlines. Use the app's own controls for an immediate stop.


## Pause, continue and queue

The primary model interprets controls in context. Use native controls for an immediate stop: a spoken request depends on recognition, routing and model availability. A routing failure leaves existing work unchanged and reports an error.

Rust integrations can replace routing via `with_spoken_intent_classifier`. The previous public `StopPhraseClassifier` has been removed.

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
- Up to four finals can wait. A request waiting more than five seconds is rejected. Routing times out after four seconds. A typed interruption or audio clear invalidates pending work. Stop controls remain valid across a queue start or physical interruption of live typing. Other requests that lose this race are refused.
- Typed prompts and the app's own controls never wait for a decision. Utterances are decided one at a time, in order.
- Closing the session clears the held goal and the queue.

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

- An utterance ends after 0.8 seconds below the normal loudness threshold or a 0.8-second gap in incoming audio. The existing 60-second safety limit discards overlong speech rather than submitting a fragment.
- A quieter, steady background can also end an active utterance. For 40 consecutive 20 ms frames, PCM16 RMS must stay between 200 and 1,200, at most one third of the recent speech level, with the highest level no more than 1.35 times the lowest. The speech estimate starts at onset and gives each new noncandidate frame at or above 200 RMS 20% weight. At the endpoint the noise floor rises to at least half the lowest candidate level to prevent immediate retriggering. This rule does not unmute discarded speech or authorize a command.
- These are loudness estimates, not source identification. Quiet, even speech after louder words can split early. Loud or fluctuating background sound can still delay the endpoint or trigger another utterance.
- A pause can split one sentence into separate requests. A new instruction can replace the previous task.
- Typing a prompt while you speak drops that sentence. The rest of it is ignored until you pause for 0.8 seconds. The same happens if the helper stops partway through a sentence, the app clears its audio, or repeated mouse or keyboard use stops the current task.
- The current task keeps running until your new instruction has been recognized. For an immediate stop, use the app's own controls.

- Speech is found by loudness. Other voices or audio from your speakers can be taken as instructions.
- With the playback guard enabled, `{"id":7,"blocked":true}` ends an utterance without recognition. It does not count as an empty transcript.
- After two empty transcripts, the bridge replaces the recognizer when no other speech is pending. If results stay empty, it can replace it again after 30 seconds and at least two more empty results, without repeating alerts or replaying audio. Recognized words reset this cooldown. It releases an idle, ready recognizer after a minute without audio. The next audio starts it again.
- Three helper failures without a successful transcript disable speech for that session. Typed prompts keep working.

**Privacy:** audio goes only to the helper on the same Mac, which does not receive your provider API keys. Every accepted final transcript goes to the configured model for routing, including background speech. Accepted instructions and corrections also go to Guardian if enabled. With default early routing and playback guard off, the configured model also receives tentative text, which may be wrong or later revised. Routine lifecycle logs omit the text; model traces can contain it.
