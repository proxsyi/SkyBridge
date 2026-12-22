# Lost connections

An interrupted action is never resumed. Work continues only from a new screen.

## The app's connection drops

The agent server notices after about 10 seconds, or at once if the app closes the connection itself. It then cancels the task, ends the session and removes it from memory.

## The app connects again

This is always a new session with no memory of the old one. If the app still lists the unfinished task as active, the server marks it as done and never resumes it. If the app connects with an instruction already attached, the old task is marked as queued instead, and it is still never resumed. A new instruction starts from a new screen.

## The model server is unreachable

A request is tried again if it fails before the reply starts, because of a connection error, a timeout, or HTTP status 408, 429 or 5xx. Before each new attempt the server waits, then takes a new screen frame and builds the request again. If the screen is still and the app sends nothing newer, the latest frame is used, as in any other turn. If that frame is from before the user moved the mouse or typed, it is not used, and the attempt counts as failed.

| Provider | Attempts | Waits in seconds |
| --- | --- | --- |
| Anthropic | 6 | 0.4, 0.9, 1.6, 2.6, 4 |
| All others | 8 | 0.4, 0.8, 1.4, 2, 2.8, 3.6, 4.5 |

On top of the waits, each attempt can take up to 10 seconds to connect, or 60 seconds in total if the server accepts the request but does not answer. After the last attempt the task fails with the last error and the reason `model_turn_failed`. A successful request resets the count. Failed attempts do not use up the turn limit and are not shown to the model.

Stopping or replacing the task ends the wait at once. Other errors, and any error after the reply has started, fail the task without another attempt.

## Not verified

When and how the native app reconnects by itself. SkyBridge cannot open a connection to the app, so it can only wait for one. The behavior above was tested with a simulated app.
