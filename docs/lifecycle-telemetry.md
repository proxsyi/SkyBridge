# Lifecycle telemetry

The agent server logs one event for each step of an instruction, from arrival to its end. The events hold ids, counts, lengths, durations and fixed words.

**See it live:** start the agent with JSON logs and keep the lines that have a `stage`.

```sh
./target/release/omni-deepseek-cascade --json-logs ... | grep '"stage"'
```

`SKY_BRIDGE_JSON_LOGS=true` does the same as `--json-logs`. In each line the values below are under `fields`. Follow a session with `session_id`, a task with `task_id`, and a turn with `turn`.

| Step | `stage` | Notes |
| --- | --- | --- |
| Connection | `session_initialized`, `connection_state`, `session_ready`, `session_closed` | `session_ready` means the event channel is open. |
| Audio | `microphone_started` | First audio packet, which can be silence. |
| Transcription | `local_speech_started`, `local_speech_ended`, `local_speech_final` | On-device speech only. `utterance` numbers each piece of speech. |
| Instruction delivery | `instruction_received`, `cua_task_started` | `source` is `typed`, `spoken` or `initial` (sent with the connection). Spoken instructions keep their `utterance`. |
| Method correction | `cua_task_steered` | Same `task_id`, new `utterance` and post-stop screen freshness threshold (`fence_ntp`). No new task starts. |
| Visual context | `first_screen_frame`, `cua_turn_start` | A turn starts its model request once it has a screen frame. |
| Model request | `cua_turn_start` | |
| First response | `model_first_response` | First text from the model. |
| Action generation | `cua_turn_done` | `first_line_ms` and `emitted_commands`. |
| Dispatch | `first_command_sent` | First command of the turn. Later ones are only counted. |
| Acknowledgment | `cua_turn_done` | `first_result_ms` and `command_results`. |
| End of a turn | `cua_turn_done` | `outcome` is `completed`, `interrupted` (mouse or keyboard use), `cancelled`, `failed` or `retried` (the agent will [try the turn again](reconnection.md) if still active). |
| End of a task | `cua_task_completed`, `cua_task_failed`, `cua_task_cancelled`, `cua_task_replaced` | Each task logs exactly one of these, with a `reason`. |

The [optional Guardian](openai-compatible.md#optional-guardian) uses `computer.safety.started` and `computer.safety.finished` wire events. `guardian_decision` links to those events by `check_id`. It reports the review verdict, local resolution and whole milliseconds from the completed start write to the verdict (`review_ms`). `confirmation_ms` is present only for a confirm verdict with a resolver. Neither duration includes the final wire write. A local allow does not prove delivery, dispatch or execution: the turn and input must still be current. Dropping a check before it reports a decision can leave no timing row.

Each `cua_turn_start` also sends a `computer.inspect.started` wire event carrying that turn's `input_video_capture_ntp_ms`, the same value logged in the `capture_ntp_ms` field. This is a liveness signal only: it tells the native app a frame is being analyzed so a slow model response (model latency, not connection loss) does not read as a stalled connection. It carries no new state and does not affect dispatch, retries or `cua_turn_done` outcomes.

## Durations

All durations are in milliseconds and come from a clock that never jumps. `unix_ms` is only for lining events up with other logs. A duration is left out when its step did not happen. `0.0` means it happened in less than 0.005 ms.

| Field | Event | Covers |
| --- | --- | --- |
| `frame_wait_ms` | `cua_turn_done` | Waiting for a new, steady screen frame and encoding it |
| `ttft_ms` | `cua_turn_done` | Model request to first response. Covers one attempt, without earlier failed ones. |
| `first_line_ms` | `cua_turn_done` | Model request to the first complete line of the reply, or the whole reply if it has only one |
| `stream_span_ms` | `cua_turn_done` | First response to the end of the reply |
| `total_ms` | `cua_turn_done` | Model request to the end of the reply |
| `first_command_ms` | `cua_turn_done` | First response to first command sent. For typing, this is when typing starts. |
| `first_result_ms` | `cua_turn_done` | First command sent to the first result from the app |
| `turn_ms` | `cua_turn_done` | Whole turn, from the start of the frame wait until the results are in. A failed turn includes its cleanup. |
| `start_ms` | `cua_task_started` | Instruction arrival to handover, including stopping the previous task |
| `speech_ms` | `local_speech_ended` | Speech start to the last audio, which normally includes the closing 0.8 s pause |
| `elapsed_ms` | `local_speech_final` | Speech end to text ready |

## Reasons

| End | `reason` |
| --- | --- |
| Completed | `model_finished`, `no_more_commands` |
| Failed | `no_screen_frame`, `model_turn_failed` (request, reply, or sending a command during the reply), `command_send_failed`, `invalid_replies`, `no_command_ran`, `incomplete_response`, `turn_limit`, `start_failed`, `task_update_failed` |
| Cancelled | `computer.input.nack` (mouse or keyboard use while typing), `command_interrupted` (repeated mouse or keyboard use), `audio_clear`, `spoken_stop`, `empty_instruction`, `session_closed` |
| Replaced | `new_instruction` |

`incomplete_response` means the model sent two empty replies in a row after an action ran, with no outcome verifier attached. `no_more_commands` is logged for the same silence only when an [attached verifier](openai-compatible.md#optional-outcome-verification) returns a fresh `Verified`.

## Not measured

- Time inside the app, such as running a command or drawing the result.
- Hidden model reasoning before the first text. It counts toward `ttft_ms`.
- Each command and result on its own.
- Results that arrive after a turn has ended.
- Connections that fail before a session id exists.
- Speech that is dropped has no `local_speech_final`. If it was dropped before it ended, it has no `local_speech_ended` either.
- A task has no end event if the server itself stops or crashes.

When a task is cancelled or replaced, the `cua_turn_done` of its last turn can come just after the task's end. `turn` counts through the whole session, but a number can repeat, such as after a turn that finished a task, was cancelled or returned nothing. Match turns on `task_id` and `turn` together.

`retried` does not prove a request reached the provider. Realtime can reject an outdated screen after `cua_turn_start` but before sending. An HTTP retry can also run out of time waiting for a frame before `cua_turn_start`. The next attempt keeps the same `task_id` and `turn`. HTTP backoff is outside the turn timings. If the task ends during backoff, there may be no next attempt.

## Privacy

Routine agent logs omit typed and spoken instructions, model replies and command text, including malformed lines. Debug events report response sizes; task failures use fixed reason codes rather than the detailed errors sent to the app.

Treat full logs as private. They can still identify sessions, models and local paths. This does not redact older logs, protocol messages, app-visible task details or explicitly enabled recordings.
