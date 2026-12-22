# DataChannel metadata replay

From the repository root, pipe an authorized, single-session `datachannel_<session>.jsonl` capture into `cargo run --locked --offline -q -p sky-bridge-protocol --bin sky-inspect`. Raw captures can contain private data; do not share them. The binary never starts capture, uses the network, executes commands or accesses the screen or microphone.

TSV columns: Unix microseconds, signed gap from the preceding row (first zero), direction, declared bytes and direction-specific event type. File order is preserved. Gaps are not execution latency; aggregate files can interleave sessions and clocks can regress. Only known type labels are printed. `unknown` means an unfamiliar type or unexpected direction for that type. This is envelope inspection, not payload validation. No payload, raw type, session ID or headers are printed.

Invalid JSON, missing required fields, invalid direction, I/O failures or records larger than 1 MiB including newline stop replay with a nonzero exit. Discard partial output after failure. No live or official passthrough capture is implied.
