# Changelog

## Unreleased

- Cold screen requests no longer reference an unseen frame. Failed tasks send a short error before completion and retain it as the task reason.

- Added `--check-model` to check vision and action support with a generated image, without running commands.
- OpenAI-compatible servers can now return a single JSON reply. For streaming replies, separate events with a blank line. SkyBridge waits for the complete event before forwarding commands so a late error field can stop them.
