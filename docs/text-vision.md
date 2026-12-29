# Text vision

Text vision adds the visible text of apps you name to each model request: the focused field, controls, and what changed since the last step. Where that text is enough, the step can go without a screenshot.

It is **off by default**. It works for saved HTTP and Realtime profiles in the bundled Mac app.

## Turn it on

1. Set both variables before launching the menu app:

   ```sh
   SKY_BRIDGE_TEXT_VISION_PROFILE_URL=http://127.0.0.1:PORT/p/NAME/v1
   SKY_BRIDGE_TEXT_VISION_APPS=com.apple.TextEdit
   ```

   The URL must exactly match the saved profile. For Realtime, use the full `ws://` URL, including `/realtime`. Separate several apps with commas. Write apps that Apple did not make as `TEAMID/bundle.id`. `codesign -dv /Applications/Name.app` shows both parts.

2. Allow SkyBridge under **System Settings → Privacy & Security → Accessibility**. SkyBridge never asks for this access itself.

If a setting is missing or does not match, or access is not allowed, sessions run with screenshots only, as before.

## What is sent, and where

The text goes to the profile's model endpoint inside the current request. A local endpoint can forward it to a remote provider, so name only apps whose content you would share with it.

SkyBridge reads an app only while a task is running, and only when it is the front app and its code signature matches. Reading also requires the verified Skydive client on this Mac. It stops when the task ends, the session disconnects or the profile is stopped.

The text is not written to logs, conversation history or model traces. A trace notes that text was attached. Text that a model repeats in its own reply is treated like any other reply.

Password fields, covered or scrolled-away content and likely secrets are left out. This filter has [limits](../crates/text-vision/README.md#limits). It covers only the added text: screenshots are unchanged and can still show anything on screen.

## When a screenshot is still sent

A step goes without a screenshot only if the text is complete enough and the step before it had a screenshot and succeeded. So these always include one:

- The first step of a task, and the first after you continue or correct it.
- Any step after one without a screenshot.
- A retry, or a step after a failed, skipped or interrupted action.
- A step after typing, so a message can be checked before it is sent, or after the model asked to look again.
- Every step of [ordered dictation](openai-compatible.md#ordered-dictation-in-an-already-focused-hermes-editor).
- A window with pictures, unnamed controls or more content than fits.
- Any time fresh text is not ready. SkyBridge does not wait for a new reading.

A screenshot from an earlier step can still be part of the history of a step that has none of its own.

Screen text is marked as untrusted data. It grants no permission: Guardian, input checks and task limits apply as before.

## For Rust hosts

`CascadeOrchestratorBackend::with_text_vision` accepts any `text_vision::Source`, over Chat Completions, Anthropic Messages or Realtime. Attach one only if the client shows the same desktop that the source reads. The [text-vision crate](../crates/text-vision/README.md) does not depend on SkyBridge.
