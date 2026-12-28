# DataChannel diagnostic format change

Raw DataChannel dumps and direct payload previews in the peer event handler have been retired. `SKY_BRIDGE_WIRE_CAPTURE_DIR` has no effect in this version. Leave it unset, because older builds can still record private data. Previous captures are not changed.

For authorized diagnostics set only `SKY_BRIDGE_CHANNEL_METADATA_DIR` to a trusted, private local directory before launch. Capture is off without it. With it, recording is on each time the process starts. Unset it and restart to turn capture off for good, or use the controls below. No screen or microphone data is recorded by this writer. The setting is sampled at session creation. Only redacted rows enter a shared 256-row queue. A single background thread writes them to disk. Queue saturation stops capture for the affected session, not command processing. A write error also stops that capture. Check warnings before interpreting results: a stalled disk can affect all sessions, the last row may be incomplete after an I/O error, and process exit can discard queued rows. Wait for writes to settle before inspecting a file. One `channel_metadata_<local-session>.jsonl` file per session replaces the aggregate and raw event files. New files use owner-only permissions on Unix. Protect the directory and do not share old captures.

## Start and stop

**Settings → Channel inspection** in the Mac app starts and stops capture in the running bridge daemon. It cannot choose the directory or turn capture on when none was set at launch.

- **Stop** ends capture for every open session. No row is accepted after it is confirmed, but rows already queued may still be written.
- **Start** covers only sessions created afterwards. Sessions that were open during a stop are never resumed, so no file spans a gap and `sky-inspect` cannot pair rows across one. Reconnect to record a new session.
- The choice is not saved. If the directory is still set, restarting the bridge starts recording again.

Only model profile sessions hosted by the bridge daemon are covered. A separate agent server connects to Skydive directly, so its sessions are not recorded or stopped here, even if it uses the same setting.

The local endpoint is `/admin/v1/channel-capture`. `GET` returns `available`, `recording`, `files` (session files created since the last start) and `incomplete` (a queue, write or writer failure since the last start). `POST {"recording": false}` stops and `true` starts. Starting without a directory returns HTTP 409. Requests must be local and must not carry an `Origin` header. `available` means a directory was set, not that it is writable, and `incomplete: false` does not prove that every queued row has reached disk.

## Rows

Rows contain Unix microseconds, direction, UTF-8 byte length and a canonical event type or `unknown`. `computer.commands` and `computer.command.results` rows also contain `batch_seq` when it is an unsigned integer. It is a counter used to match commands with results, and the number in a result is stored as the client sent it; see [inspector.md](inspector.md). Type recognition is not payload validation. Frames are sampled before inbound dispatch or outbound send, so an entry is not proof of delivery. Timestamps, sizes, names and local session filenames can reveal activity. This does not sanitize unrelated logs or provider traces.
