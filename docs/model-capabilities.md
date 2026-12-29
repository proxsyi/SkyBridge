# What your model supports

`--check-model` gives the configured model one task, prints what it showed, and exits without starting the server. Add it to your usual command:

```sh
omni-deepseek-cascade --check-model \
  --provider openai-compatible \
  --cua-base-url http://127.0.0.1:8000/v1 \
  --cua-model your-vision-model
```

The check tells the model that the number is randomly generated and that commands will not run. It still requires the exact number and the three requested arrow keys in order.

It contacts the server you configured and may cost a small amount. It sends one request with a generated image. OpenRouter can receive one more request if it rejects the reasoning setting (two requests maximum). Each holds SkyBridge's normal instructions, so expect a few thousand prompt tokens per request. It never runs on its own, looks at your screen, uses the microphone or runs a command.

The notice identifies the provider. Neither the notice nor the report prints the endpoint, model name, response text or provider error body.

A made-up example:

```text
Adapter: OpenAI-compatible Chat Completions
Model answers: yes - replied in 640 ms
Vision: yes - read the number in the test image
Streaming: yes - 15 pieces over 410 ms
Actions: yes - 4 valid commands, none were run
Token usage: yes - 10420 prompt and 40 reply tokens in all
Cached tokens: not shown - the token counts do not mention them
Persistent session context: unsupported by adapter - history is resent each turn
Native multimodal streaming: unsupported by adapter - still images per request
Cancellation: local only - remote stop unknown

Passed: SkyBridge can use this model.
```

| Line | What `yes` means |
| --- | --- |
| Model answers | The request completed with nonempty reply text. Some local servers ignore the name and use whichever model is loaded. |
| Vision | The first commands typed exactly the random five-digit number shown only in the image. Digits in prose or coordinates do not count. |
| Streaming | The reply came in several pieces over at least 50 ms. |
| Actions | The model typed the correct digits and pressed Down, Right and Up in order, with no extra actions or parse errors. Commands are compiled, never run. |
| Token usage | The server sent token counts. |
| Cached tokens | The server said how many prompt tokens it reused, even if that was 0. |

`no` means the check saw it fail. `not shown` means the check could not tell, for example because the reply was too short. One run is a sample: a model that passes can still make mistakes.

The exit code is 0 only for a complete reply that passes Model answers, Vision and Actions. A cut-off reply cannot pass. Streaming and token counts are informational. The result changes nothing: SkyBridge does not turn anything off because of it.

## What SkyBridge uses

| | OpenAI-style Chat Completions (all providers except `anthropic`) | Anthropic Messages (`anthropic`) |
| --- | --- | --- |
| Vision | Each request holds the current screenshot and recent ones, two in all by default, as JPEG | Same |
| Streaming | Always requested. Commands run as their lines arrive. A server that sends one ordinary JSON reply also works, but nothing runs until it is complete. | Always requested, and required |
| Persistent context | Not supported yet. SkyBridge keeps the history and sends it again with each request, with older steps shortened to text. | Same |
| Prompt caching | Left to the server. SkyBridge only records the cached tokens it reports. This is not a persistent session. | Not requested, so expect 0 cached tokens |
| Native multimodal streaming | Not supported yet. No live video or audio goes to the model. | Same |
| Cancellation | SkyBridge closes the request and ignores the rest of the reply. The server may keep computing, and charging. | Same |
| Actions | Text commands, one per line, checked by SkyBridge. The provider's own tool calls are not used. | Same |

Token counts are requested from `dashscope`, `openai`, `gemini`, `deepseek` and `openrouter`. They are not requested from `local` or `openai-compatible` servers, because some reject settings they do not know, but they are used if sent. Anthropic always sends them.

## Through the bundled bridge's admin status

The bundled `sky-bridge` daemon exposes this same check over its local admin API (`127.0.0.1:8766` by default, already used by the SwiftUI menu bar app — no new unauthenticated network surface, no new listener, and existing admin access boundaries are unchanged). It uses the same Rust check and pass criteria as the CLI.

- `GET /admin/v1/capabilities` — **read-only, never makes a model request.** Reports whether a check could be run right now (`available`), the configured model name if so, a plain `reason` if not, and the `last_check` result for this routing generation (`null` until checked). Polling this endpoint, including repeatedly, never contacts the model.
- `POST /admin/v1/capabilities/check` — **the only way a check actually runs, and only when explicitly called.** It is never triggered by a status poll, a mode switch, startup, or any other automatic path. On success it caches the result (visible on the next `GET`) and returns it immediately; a mode or URL change invalidates the result, even if you switch back. A check that finishes after its route changed returns `409 Conflict` without replacing the current result. This does not recall an already sent request.

`GET` returns `capabilities` for the configured adapter even before a check (`null` without a known profile). After a check, it matches `last_check.capabilities` and the POST response's `result.capabilities`. `provider` is the configured preset, not an identification of the service behind a proxy. `adapter` uses the same wire selection as the session: `open_ai_compat` for HTTP profiles, `realtime` for WebSocket profiles, or `anthropic_messages` for standalone Anthropic checks. The configured transport alone does not prove that a connection works.

`vision`, `output_streaming` and `actions` start as `unknown`. The check maps yes to `observed`, no to `not_observed` and inconclusive results to `unknown`. These describe one sample, not a routing policy. `persistent_session_context` and `native_multimodal_streaming` are `unsupported_by_adapter` on both request-based paths, not claims about other provider APIs. A prompt-cache hit is not session continuity. `cancellation.local_abort` is a configured client ability, not a probe; `cancellation.remote_stop` remains `unknown`.

This only has something to check when SkyBridge itself is routing to a known custom model profile — a loopback endpoint at `http://127.0.0.1:<port>/p/<model>/v1` or `ws://127.0.0.1:<port>/p/<model>/v1/realtime`. It fails closed with a clear `reason` (and `POST` responds `409 Conflict`, never silently as if checked) for:

- **Official passthrough** — there is no custom model configured at all.
- **A generic custom upstream** — a `Custom` mode URL that isn't one of SkyBridge's own model profiles (for example, a separate custom Agent Server you are only forwarding to). SkyBridge does not know that server's model name and cannot build a check for it.
