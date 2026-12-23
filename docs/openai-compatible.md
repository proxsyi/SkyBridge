# OpenAI-compatible servers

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

The endpoint can be a base URL or a full `/chat/completions` URL. A bare host such as `http://127.0.0.1:8000` uses `/v1/chat/completions`. There is no default endpoint or model, and redirects are not followed. Use HTTPS for any server that is not on your own machine: plain HTTP exposes screenshots and the API key to the network.

**Where settings come from:** flags win over environment variables, which win over a `.env` file. Without `--env-file`, the server also reads `.env` from the current folder and the two folders above it, so an endpoint or model saved for another provider can apply here. Pass `--env-file` to use only the file you name. Exported environment variables still apply. The startup log shows the endpoint and model in use.

**API key:** `--api-key` and an exported `SKY_BRIDGE_API_KEY` (not one in a `.env` file) win over `OPENAI_COMPATIBLE_API_KEY`, which the `local` provider also uses. Unset `SKY_BRIDGE_API_KEY` if it belongs to another service. The old `CUA_MODEL` setting is ignored by this provider. The endpoint is logged without its query string, and query values of six or more bytes are removed from server error messages in their original and decoded forms. A separate API key is still safer than one in the URL.

`auto` recognizes only some model families. If clicks land in the wrong place, set `pixels` or `norm1000` to match the model.

**Changed:** `--provider openai-compatible` used to be another name for `local`, which defaults to Ollama. It is now a separate provider and needs an endpoint and a model. `local`, `ollama`, `lmstudio`, `vllm` and `custom` are unchanged. `--cua-model` now sets `SKY_BRIDGE_CUA_MODEL` for every provider and wins over it.

For spoken instructions, use [on-device speech](local-speech.md). There are no spoken replies. Each step is a separate request, so it does not watch the screen while the model is replying.

## Optional Guardian

Guardian is **off by default**. To enable it for every session of the standalone `openai-compatible` agent, add both CLI flags to the example above:

```sh
--guardian-endpoint http://127.0.0.1:8000/v1/chat/completions \
--guardian-model your-vision-model
```

Repeat the primary model ID or explicitly name another authorized model served at that same URL. The full endpoint must exactly match the resolved primary URL, including path and query. Avoid secrets in command-line arguments. Missing, conflicting or mismatched settings fail rather than silently disabling review. There is no Guardian setting in the environment, `.env`, native passthrough or `--check-model`.

A saved single-model profile at `http://127.0.0.1:PORT/p/NAME/v1` has its own separate opt-in: set `SKY_BRIDGE_GUARDIAN_PROFILE_URL` to that exact saved base URL (no trailing slash) before launching the menu app, mirroring [`SKY_BRIDGE_SPEECH_PROFILE_URL`](local-speech.md#saved-loopback-profiles). Guardian then reviews with that profile's own already-verified primary model, at that profile's own endpoint; there is no separate reviewer model or endpoint to configure for a saved profile. Guardian stays off for every saved profile by default. A value that does not match the running profile's base byte-for-byte — wrong port, wrong model name, a stray character, or a Unicode look-alike — fails closed: Guardian stays off for that profile rather than guessing a match. Opting in for one profile never carries over to another profile running at the same time. This setting has no effect on the standalone `openai-compatible` agent's own `--guardian-endpoint`/`--guardian-model` flags above, and none on native passthrough.

Each compiled command line adds a separate, potentially billable request using the same API key. It contains the current task request and the exact compiled actions, including literal text, which may be sensitive. Accepted typed or spoken replacements start a fresh task; there is no separate steering stream. No screenshots, conversation history, retry feedback, previous actions or tools are supplied. Use a trusted, tool-free inference service: the bridge cannot verify its internal routing or prevent server-side behavior. Review requests do not follow redirects or use a proxy.

The service must support nonstreaming strict JSON schema output and return the exact requested model ID, a single stopped assistant choice at index zero and only a decision object in its content. The review has a 10-second deadline and a 16 KiB reply limit. Only `{"decision":"allow"}` permits that line. `block`, `confirm`, invalid or unsupported replies, errors and timeouts stop the task without retry or an interactive consent prompt. Cancellation still interrupts review. Partial typing waits for approval. Earlier actions are not undone; safety cleanup can still release held input.

This is not visual verification or a review of the whole sequence. A reviewer cannot identify a target from coordinates alone, see focus or judge cumulative effects. It may reject legitimate steps or miss unsafe ones. Existing validation and client permissions still apply.
