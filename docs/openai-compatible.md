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
