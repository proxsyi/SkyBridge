# What your model supports

`--check-model` gives the configured model one task, prints what it showed, and exits without starting the server. Add it to your usual command:

```sh
omni-deepseek-cascade --check-model \
  --provider openai-compatible \
  --cua-base-url http://127.0.0.1:8000/v1 \
  --cua-model your-vision-model
```

It contacts the server you configured and may cost a small amount. It sends one request with a generated image. OpenRouter can receive one more request if it rejects the reasoning setting (two requests maximum). Each holds SkyBridge's normal instructions, so expect a few thousand prompt tokens per request. It never runs on its own, looks at your screen, uses the microphone or runs a command.

The notice identifies the provider. Neither the notice nor the report prints the endpoint, model name, response text or provider error body.

A made-up example:

```text
Model answers: yes - replied in 640 ms
Vision: yes - read the number in the test image
Streaming: yes - 15 pieces over 410 ms
Actions: yes - 4 valid commands, none were run
Token usage: yes - 10420 prompt and 40 reply tokens in all
Cached tokens: not shown - the token counts do not mention them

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
