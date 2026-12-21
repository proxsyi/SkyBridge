# HTTP diagnostics change

Raw HTTP dumps have been retired. `SKY_BRIDGE_WIRE_CAPTURE_DIR` no longer produces `http_requests.jsonl` or per-session offer and answer files. The switch has no effect in this version; DataChannel metadata has its own setting (see `channel-capture.md`). This change neither deletes old files nor sanitizes other logs.

For authorized local diagnostics only, set `SKY_BRIDGE_HTTP_METADATA_DIR` to a trusted private directory before starting the server. Unset it and restart to stop. This independent option writes `http_metadata.jsonl` for handled preflights and successful signaling only. It stores time in Unix milliseconds, method, allowlisted path, request body bytes, HTTP status and serialized response body bytes. No headers, query, session identifier, SDP or media are written. Treat timings and sizes as private. File I/O is synchronous when enabled. Native requests and responses are unchanged.
