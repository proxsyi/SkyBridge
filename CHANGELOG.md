# Changelog

## Unreleased

- Shortened the computer-use prompt and clarified that Skydive annotations do not change documents inside apps.

- Added `--check-model` to check vision and action support with a generated image, without running commands.
- OpenAI-compatible servers can now return a single JSON reply. For streaming replies, separate events with a blank line. SkyBridge waits for the complete event before forwarding commands so a late error field can stop them.
