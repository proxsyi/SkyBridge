# Lost connections

An interrupted action is never resumed. Work continues only from a new screen.

## The app's connection drops

The agent server notices after about 10 seconds, or at once if the app closes the connection itself. It then cancels the task, ends the session and removes it from memory.

## The app connects again

This is always a new session with no memory of the old one. If the app still lists the unfinished task as active, the server marks it as done and never resumes it. If the app connects with an instruction already attached, the old task is marked as queued instead, and it is still never resumed. A new instruction starts from a new screen.

## The model connection fails

### Realtime (WebSocket)

A lost socket fails outstanding requests. The next request can open a new connection. SkyBridge does not replay the interrupted request.

If mouse or keyboard input invalidates the screenshot during connection setup, SkyBridge can replace it once **before sending**. It waits for a newer screen using the longer of five seconds and the configured fresh-frame timeout. It rejects a fallback at or before the old timestamp. This is not a retry of a sent request.

### HTTP action requests

Before dispatching an action, the agent can retry a connection failure that was not a timeout, or an HTTP 408, 429 or 5xx response. It does not repeat a request after a transport timeout, an ambiguous send (such as a connection closing after the POST but before response headers), or a broken response stream. An HTTP 408 is an explicit response, unlike a local timeout.

| HTTP adapter | Maximum attempts including the first | Waits in seconds |
| --- | --- | --- |
| Anthropic | 6 | 0.4, 0.9, 1.6, 2.6, 4 |
| OpenAI-compatible | 8 | 0.4, 0.8, 1.4, 2, 2.8, 3.6, 4.5 |

These are agent retry limits, not a count of provider calls or charges. Each retry waits, samples the screen again and rebuilds the request. A still screen can supply the latest frame only if it passes the input and post-action freshness checks. Missing video during a retry can consume an attempt without contacting the provider. Stopping or replacing the task cancels the wait.

### Reading failures

`no_screen_frame` means the agent could not obtain a usable observation. A model error before command dispatch can end the task with `model_turn_failed`. After a command write was attempted, `model_turn_uncertain` warns that the action may already have taken effect. Check the current screen before issuing a new instruction.

## Not verified

When and how the native app reconnects by itself. SkyBridge cannot open a connection to the app, so it can only wait for one. The behavior above was tested with a simulated app.
