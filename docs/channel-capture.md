# DataChannel diagnostic format change

Raw DataChannel dumps and direct payload previews in the peer event handler have been retired. `SKY_BRIDGE_WIRE_CAPTURE_DIR` has no effect in this version. Leave it unset, because older builds can still record private data. Previous captures are not changed.

For authorized diagnostics set only `SKY_BRIDGE_CHANNEL_METADATA_DIR` to a trusted, private local directory before launch. Unset it and restart to stop. No screen or microphone data is recorded by this writer. When enabled it performs synchronous file I/O. One `channel_metadata_<local-session>.jsonl` file per session replaces the aggregate and raw event files. New files use owner-only permissions on Unix. Protect the directory and do not share old captures.

Rows contain Unix microseconds, direction, UTF-8 byte length and a canonical event type or `unknown`. `computer.commands` and `computer.command.results` rows also contain `batch_seq` when it is an unsigned integer. It is a plain counter used to match commands with results; see [inspector.md](inspector.md). Type recognition is not payload validation. Frames are recorded before inbound dispatch or outbound send, so an entry is not proof of delivery. Timestamps, sizes, names and local session filenames can reveal activity. This does not sanitize unrelated logs or provider traces.
