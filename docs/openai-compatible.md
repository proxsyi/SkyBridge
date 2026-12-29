# OpenAI-compatible servers

### Optional profile key in the menu app

For a local `http://127.0.0.1:PORT/p/MODEL/v1` profile or its Realtime counterpart, enter the URL first. If the server requires authentication, fill in **API key** and click **Apply**. Use the key alone, not a `Bearer` prefix. The app checks the model list before saving the key in macOS Keychain. A successful check does not prove inference or voice support.

A blank field keeps an existing key; a new profile without one uses no key. Changing the URL clears the draft. Use **Forget Key** for the selected URL to remove its saved key before deleting a preset. End existing sessions separately. HTTP and Realtime profiles use separate entries. The key goes to model discovery and model requests for that profile, including an enabled Guardian. Only use a trusted local server.

## Realtime sockets (standalone agent)

For a compatible Realtime server, pass `--provider openai-compatible --cua-base-url wss://host/v1/realtime --cua-model MODEL`. Use the full socket path without credentials, query or fragment. The agent adds the model query parameter and uses the optional provider key as a bearer token. Plain `ws://` is restricted to loopback IPs. HTTP endpoints keep using Chat Completions.

By default, each Skydive session opens its own connection on demand. Speech routing can request text while action output is still streaming. Requests use `response.create` with `conversation: none`, text output, no tools, and a unique `metadata.turn` echoed on creation and completion. The provider must support concurrent out-of-band responses, identified text deltas and targeted `response.cancel`. Local cancellation does not wait for acknowledgement. A lost connection fails outstanding work without replay; a fresh request may reconnect.

History, feedback and still images travel with each request. The socket does not retain conversation state or stream raw microphone audio. This mode does not implement a thinking switch. Guardian is off by default and can be enabled with [a separate review socket](#guardian-over-realtime). `--check-model` checks one image and command reply, not interruption or concurrency.

To open the primary Realtime connection when a session becomes ready instead of on the first request, set `SKY_BRIDGE_REALTIME_PRECONNECT=1` in the agent's process environment. It is off by default. Later requests share that connection. The handshake sends the endpoint your model name and any configured credentials, and the provider may charge for the open session even if you never make a request. Preconnecting sends no inference request, screenshots, audio or other media. It does not open the Guardian socket, and it does not guarantee faster or more reliable responses.

Long tasks compact history locally by default, without opening another connection. Set `SKY_BRIDGE_REALTIME_PARALLEL_SESSIONS=1` only for an agent process whose provider permits overlapping sessions and whose potential extra charges you accept. This is separate from startup preconnection. When the task has enough turns left, the agent may open an additional authenticated socket ahead of compaction. Even an unused socket may be billed. Warming sends no inference request or media. The agent switches only between turns when the original socket is idle. A failed warmup leaves the original socket selected.

### Screen updates during a reply

This is a SkyBridge extension, not part of the standard Realtime API. Do not expect a stock provider to support it. It is off by default. To offer it, set `SKY_BRIDGE_REALTIME_DUPLEX_OBSERVATIONS=1` in the agent's process environment. Pictures are sent only if the provider also accepts. They can contain anything on your screen and may add charges.

**Negotiation.** The WebSocket handshake carries the request header `SkyBridge-Extensions: duplex-observations.v1`. A provider accepts by returning exactly one header with the same name and value. Otherwise the connection works as usual, without updates. The Guardian socket never offers the extension.

**Update.** After `response.created`, and until the text is final, SkyBridge may send:

```json
{"type":"skybridge.observation","event_id":"skybridge-observation-0","response_id":"resp_1","capture_ntp_ms":1790000000000,"width":1280,"height":720,"image_url":"data:image/jpeg;base64,..."}
```

The picture is newer than every earlier one for that response, and has the same size and view as the one in the request. It applies only to that `response_id`. It must not start a response or change another one.

**Acceptance.** The provider confirms each update once it has taken the picture:

```json
{"type":"skybridge.observation.accepted","event_id":"evt_9","response_id":"resp_1","observation_id":"skybridge-observation-0"}
```

- Only one update per response can be unconfirmed, and updates are at least 500 ms apart. Newer screens replace waiting ones locally. Without a confirmation, no further update is sent for that response.
- To refuse an update, send an `error` whose `error.event_id` is the update's `event_id`. The response continues without further updates.
- An update can cross with the end of its response. The provider must ignore it or refuse it as above.

Before each write, SkyBridge checks the response, the session, physical input and cancellation again. Cancellations go ahead of any waiting picture, but can wait for one that is already being written. A picture is dropped if its encoded image is over 2 MiB or it waited more than one second. Nothing is resent after a lost connection.

There are no updates for text-only turns, guarded local drafts or ordered dictation. An update does not confirm that an action worked, and may have been captured before its effect was visible. Commands are still checked against the picture in the original request. Updates are not added to the conversation history or the model trace.

### Realtime from the menu app

To opt in, save the exact profile URL `ws://127.0.0.1:PORT/p/MODEL/v1/realtime`. Existing `http://127.0.0.1:PORT/p/MODEL/v1` profiles keep using Chat Completions. The socket behavior above applies to both the menu app and the standalone agent.

The same port must also serve `http://127.0.0.1:PORT/p/MODEL/v1/models`, listing exactly one model whose ID matches `MODEL`. This checks discovery only: it does not open the socket or prove that inference works. If the socket fails, SkyBridge does not fall back to HTTP inference.

To enable [Guardian](#guardian-over-realtime), set `SKY_BRIDGE_GUARDIAN_PROFILE_URL` to the exact saved `ws://` URL, including `/realtime`, before launching the menu app. Leave it unset to run without review; any other value blocks session startup. If you set `SKY_BRIDGE_SPEECH_PROFILE_URL`, it must exactly match the full `ws://` URL, including `/realtime`, to enable local speech. The HTTP profile URL does not match.

Use any server that offers Chat Completions with image input. Streaming is faster but not required.

```sh
omni-deepseek-cascade \
  --provider openai-compatible \
  --cua-base-url http://127.0.0.1:8000/v1 \
  --cua-model your-vision-model
```

| Setting | Flag | Environment variable | Required |
| --- | --- | --- | --- |
| Endpoint | `--cua-base-url` | `SKY_BRIDGE_CUA_BASE_URL` | Yes |
| Model | `--cua-model` | `SKY_BRIDGE_CUA_MODEL` | Yes |
| API key | `--api-key` | `OPENAI_COMPATIBLE_API_KEY` | Only if the server needs one |
| Coordinates | `--coordinate-space` | `SKY_BRIDGE_COORDINATE_SPACE` | No (`auto`, `pixels` or `norm1000`) |

To see whether your model can read images and give valid commands, [run the model check](model-capabilities.md). It sends one generated image, not your screen.

SkyBridge requests streaming but also accepts a complete JSON response. It rejects a provider error before forwarding any commands in that JSON reply or failing stream event. A later stream error cannot undo commands already sent from earlier events.

In a streamed reply, a nonempty `finish_reason` closes the action text: any later event with nonempty content fails the stream, even before `[DONE]`, while a usage event is still allowed. Commands already sent are not undone.

The endpoint can be a base URL or a full `/chat/completions` URL. A bare host such as `http://127.0.0.1:8000` uses `/v1/chat/completions`. There is no default endpoint or model, and redirects are not followed. Use HTTPS for any server that is not on your own machine: plain HTTP exposes screenshots and the API key to the network.

**Where settings come from:** flags win over environment variables, which win over a `.env` file. Without `--env-file`, the server also reads `.env` from the current folder and the two folders above it, so an endpoint or model saved for another provider can apply here. Pass `--env-file` to use only the file you name. Exported environment variables still apply. The startup log shows the endpoint and model in use.

**Optional reasoning control:** For a generic Chat Completions server that supports `model_options.reasoning.enabled`, set `SKY_BRIDGE_REASONING_OFF_ENDPOINT` to its exact resolved chat URL, including `/chat/completions`, before startup. Do not include credentials. The vision client sends `false` for turns with thinking off. Explicit high-effort turns leave the provider default alone. Unset, unmatched, vendor-specific and Realtime requests are unchanged. This does not configure Guardian or guarantee provider behavior.

**API key:** `--api-key` and an exported `SKY_BRIDGE_API_KEY` (not one in a `.env` file) win over `OPENAI_COMPATIBLE_API_KEY`, which the `local` provider also uses. Unset `SKY_BRIDGE_API_KEY` if it belongs to another service. The old `CUA_MODEL` setting is ignored by this provider. The endpoint is logged without its query string, and query values of six or more bytes are removed from server error messages in their original and decoded forms. A separate API key is still safer than one in the URL.

`auto` recognizes only some model families. If clicks land in the wrong place, set `pixels` or `norm1000` to match the model.

**Changed:** `--provider openai-compatible` used to be another name for `local`, which defaults to Ollama. It is now a separate provider and needs an endpoint and a model. `local`, `ollama`, `lmstudio`, `vllm` and `custom` are unchanged. `--cua-model` now sets `SKY_BRIDGE_CUA_MODEL` for every provider and wins over it.

For spoken instructions, use [on-device speech](local-speech.md). There are no spoken replies. Each step is a separate request, so it does not watch the screen while the model is replying unless you turn on [screen updates](#screen-updates-during-a-reply) with a compatible Realtime provider.

## Provider independence (OpenAI-compatible and Anthropic)

The primary vision model client (`CuaClient`) is a two-variant enum selected once, at session construction, from `config.provider.cua_wire_protocol()`: `OpenAiCompat` wraps `DeepSeekCuaClient` (used for DashScope, OpenAI, Gemini, OpenRouter, DeepSeek Direct and Local/OpenAI-compatible servers) and `Anthropic` wraps `AnthropicCuaClient` (native `/v1/messages`). Exactly one variant is built per session — `CuaClient::new` never constructs both, and no code path holds or shares state between them. Each client type owns its own `reqwest::Client`, endpoint URL, API key and model name; neither reads the other's fields, and there is no shared provider singleton anywhere in the crate. Selecting Anthropic for the primary model does not require, assume, or touch any OpenAI-compatible configuration, and vice versa. This was already true of the existing architecture and required no code change — only this confirmation.

## Optional outcome verification

`CascadeOrchestratorBackend::with_outcome_verifier` requires confirmation before a new session accepts planner completion. Without an attachment, the session skips this step without calling a model. No verifier model is bundled. Direct focus-only tasks keep their separate foreground check.

`verify_with_evidence` receives the original goal, whether the planner reported success, the sampled JPEG and capture timestamp, and task-level action result flags. The default implementation delegates to `verify` and ignores the extra evidence. Override it to inspect the frame.

Two empty replies in a row after an action are not a success claim. Without a verifier, the task fails with code `incomplete_response` and the message “The model stopped responding before confirming the task was complete.” With one attached, the task completes only on a fresh `Verified`. Neither path replays the action.

Only `Verified` permits completion. Stale evidence, `Unverified`, `Skipped` from an explicitly attached verifier (including an explicitly attached no-op), or a ten-second timeout produces a task error without replay. Verification grants no permission to dispatch or submit.

## Consecutive actions

When a model delta contains several complete lines, the Rust command streamer reads them in order without shifting the remaining text after each line. Each action still goes through its own applicable checks and ordered dispatch. An interruption while waiting for dispatch invalidates the remaining lines and unfinished tail. This does not undo commands already sent, merge batches, change scroll pacing or treat dispatch as a receipt.

The `action_sequence_` protocol tests time a synthetic burst through in-memory wire capture and the return from an interrupted send. These exclude provider, network, desktop execution and result latency.

## Ordered dictation in an already focused Hermes editor

Use one finalized instruction, for example `In Hermes, move down two lines then type "Ready,  José!" but do not send.` The bundled same-Mac route checks the foreground name and bundle before each command. It does not launch Hermes, select a conversation, identify an editable field or prove where the cursor landed. Put the cursor in the intended field first. A route without the local observer cannot execute this form.

The scoped form is `In Hermes, move up/down N lines then type BODY but do not send` (1–10, digits or English words). Use straight or curly double quotes to preserve punctuation and spaces. For unquoted speech the final no-send clause delimits the body; a comma immediately before it is a separator. The finalized transcript is authoritative, not the audio. No preview or separate utterance is joined to the task. Other wording may use ordinary planning and does not have this ordered guarantee.

The planner proposes one arrow per turn, then one exact single-line text command on a fresh post-navigation frame. Each step needs its own successful client receipt. Return, clicks, app switching, extra steps and altered text are not allowed. A missing receipt, lost focus at dispatch, steering or cancellation can leave a partial result; check the editor before starting another task. No automatic replay or rollback. Receipts do not verify visible content. The configured turn limit still applies. Native passthrough is unchanged.

## Closing one tab

For standalone English requests such as “close this tab”, “close the current tab” or “please close just one tab”, the agent permits only one `press cmd+w` attempt. The limit follows the original task through retries, new turns and method corrections. Other input, including clicks, partial typing and shortcut aliases, is blocked. This local limit applies even with Guardian off; when enabled, Guardian must still approve the chord. A blocked or interrupted attempt is not retried.

The model must check focus and visible tabs first. The bridge limits input, not application behavior: it cannot verify focus, count tabs or guarantee what Command-W will close. Compound tasks, named targets and other phrasings may fall outside this narrow rule.

## Optional Guardian

Settings shows the bridge daemon’s Guardian configuration separately from the saved preference. For managed profiles, `GET /admin/v1/status` reports `guardian_profile`: `off` (unset), `configured` (exact match), or `invalid` (session startup blocked). Other routes return `null`. This is not a reviewer health check, proof of consent or an indication that sessions can start while manually stopped. The preference alone never enables model calls.

The setup and reply format below are for HTTP endpoints. For `ws://` or `wss://`, see [Guardian over Realtime](#guardian-over-realtime) for the differences.

Guardian is **off by default**. To enable it for every session of the standalone `openai-compatible` agent, add both CLI flags to the example above:

```sh
--guardian-endpoint http://127.0.0.1:8000/v1/chat/completions \
--guardian-model your-vision-model
```

Repeat the primary model ID or explicitly name another authorized model served at that same URL. The full endpoint must exactly match the resolved primary URL, including path and query. Avoid secrets in command-line arguments. Missing, conflicting or mismatched settings fail rather than silently disabling review. The standalone agent does not read Guardian settings from the environment or `.env`. Guardian does not apply to native passthrough or `--check-model`.

For a saved single-model profile, set `SKY_BRIDGE_GUARDIAN_PROFILE_URL` to the exact base URL (`http://127.0.0.1:PORT/p/NAME/v1`, no trailing slash) before launching the menu app. Guardian uses that profile's verified primary endpoint and model.

Only an **unset** variable leaves Guardian off. An empty, non-UTF-8, malformed or byte-for-byte different value (including a Unicode look-alike or another profile's URL) blocks session startup with HTTP 503. SkyBridge does not retry without review or forward the offer to a native server. When switching profiles, update the variable and relaunch, or unset it and relaunch to disable review. [Local speech](local-speech.md#saved-loopback-profiles), standalone agent flags and native passthrough are independent.

Each locally permitted command line adds a separate, potentially billable request using the same API key. It contains the current task request and the exact compiled actions, including literal text, which may be sensitive. Accepted typed or spoken replacements start a fresh task; method corrections retain the original goal and its limits. No screenshots, conversation history, retry feedback, previous actions or tools are supplied. Use a trusted, tool-free inference service: the bridge cannot verify its internal routing or prevent server-side behavior. Review requests do not follow redirects or use a proxy.

The service must support nonstreaming strict JSON schema output and return the exact requested model ID, a single stopped assistant choice at index zero and only a decision object in its content. The review has a 10-second deadline and a 16 KiB reply limit. By default only `{"decision":"allow"}` permits that line. `block`, `confirm`, invalid or unsupported replies, errors and timeouts stop the task without retry or an interactive consent prompt. Cancellation still interrupts review. Partial typing waits for approval. Earlier actions are not undone; safety cleanup can still release held input.

Rust hosts can opt into `CascadeOrchestratorBackend::with_guardian_confirm_resolver` for HTTP and Realtime. Only `confirm` asks the attached resolver for a decision, with up to 10 additional seconds. Require explicit user consent for the exact proposed commands and live check ID. The resolver is shared across sessions and can see sensitive text; never log it. The wire verdict remains `confirm`. The standalone agent does not install a resolver, and nothing exposes an approval endpoint. The Mac app has one optional resolver, described next.

### Asking you with Touch ID

For saved HTTP and Realtime profiles, the Mac app can ask you when Guardian returns `confirm`. This is **off by default**. Turn on **Settings → AI Checks → Ask me when Guardian is unsure**, or set `SKY_BRIDGE_GUARDIAN_TOUCH_ID=1` before launch, then restart SkyBridge. Guardian itself must also be configured. This does not turn it on.

A panel shows every proposed action as the exact JSON to be sent. Invisible, direction-changing and look-alike characters appear as `\u{...}` codes, as do most scripts other than Latin, Chinese, Japanese and Korean. `↪` marks a wrapped row. The panel does not show the delay between paced scroll steps. A proposal too long to show in full is denied without asking.

Only a Touch ID match approves, and only for that one check. There is no approve button, password or Apple Watch option, so a simulated click or key press cannot approve. All of these deny:

- **Deny**, a failed or cancelled Touch ID attempt, or no answer within 10 seconds. The sensor starts one second after the panel opens.
- Mouse or keyboard use that the client reports as an interruption, or a stopped task, session or profile.
- A different app in front after approval, a second check while a panel is open, or any error.
- A Mac without an available, enrolled Touch ID sensor.

The question appears only for the bundled app and a verified, same-user Skydive client on the redirected loopback HTTPS route. Other connections, including SOCKS, are denied as before. Any fingerprint enrolled for your macOS account can approve.

SkyBridge does not log or save the proposal, or send it anywhere for this step. The panel asks macOS to leave it out of screen captures, but some capture tools ignore that.

This is not visual verification or a review of the whole sequence. A reviewer cannot identify a target from coordinates alone, see focus or judge cumulative effects. It may reject legitimate steps or miss unsafe ones. Existing validation and client permissions still apply.

### Guardian over Realtime

For the standalone agent, repeat the primary socket URL and model exactly:

```sh
omni-deepseek-cascade \
  --provider openai-compatible \
  --cua-base-url wss://host/v1/realtime \
  --cua-model MODEL \
  --guardian-endpoint wss://host/v1/realtime \
  --guardian-model MODEL
```

Unlike HTTP, Realtime does not allow a different reviewer model. Supplying just one Guardian flag or a mismatched value stops startup. For a saved profile, set `SKY_BRIDGE_GUARDIAN_PROFILE_URL` to the exact `ws://127.0.0.1:PORT/p/MODEL/v1/realtime` URL; the HTTP profile URL does not match.

Reviews use their own socket, separate from the one that plans actions, so the server must accept both connections. Each review sends only the current task request and the compiled actions, as text. It includes no images, history or tools.

Without that option, a line is sent only if the review response has status `completed`, its `response.model` exactly matches the requested model, and its text is strict JSON containing only `{"decision":"allow"}`. A server that omits `response.model` cannot be used with Guardian. The 10-second deadline still applies.

A `confirm` decision can still be approved if you turned on [Touch ID confirmation](#asking-you-with-touch-id). Any other decision, an incomplete or invalid reply, a lost connection or an unsupported server stops the task. SkyBridge does not retry the review, fall back to HTTP or another model, or continue without review.
