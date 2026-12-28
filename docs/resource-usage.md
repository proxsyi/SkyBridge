# Resource usage

SkyBridge can report the CPU and memory used by its own two processes, local gateway traffic and the WebRTC traffic of the agent server. CPU and memory are reported on macOS only. On other systems those fields are missing.

A value that cannot be measured is left out. It is never shown as zero.

## Agent server

Off by default. Turn it on with a number of seconds, 1 or more:

```sh
./target/release/omni-deepseek-cascade --resource-log-seconds 30
```

Or set the environment variable `SKY_BRIDGE_RESOURCE_LOG_SECONDS=30`. It is not read from a `.env` file.

The server logs one event at startup and then one every N seconds, at the `info` level. Add `--json-logs` for JSON:

```json
{"timestamp":"2026-12-22T04:35:59.292804Z","level":"INFO","fields":{"message":"resource usage","stage":"resource_usage","unix_ms":1797914159292,"cpu_time_ms":1311,"cpu_percent":13.86,"physical_footprint_bytes":18530784,"resident_bytes":30752768,"webrtc_bytes_sent":13741,"webrtc_bytes_received":740631,"webrtc_sessions":"[{\"session_id\":\"sess_9603dbb21bbe49eb\",\"bytes_sent\":13741,\"bytes_received\":740631}]"},"target":"sky_bridge_agent_server::resource_log"}
```

## Bridge

Nothing to turn on. The bridge takes a sample only when asked:

```sh
curl -s http://127.0.0.1:8766/admin/v1/resources
```

```json
{"ok":true,"gateway_bytes_received":0,"gateway_bytes_sent":0,"unix_ms":1797914229076,"cpu_time_ms":845,"cpu_percent":1.5,"physical_footprint_bytes":3178928,"resident_bytes":6275072}
```

`cpu_percent` covers the time since the previous request from any client, so two clients asking in turn shorten each other's window. Like the other admin routes, this one has no login and relies on the admin address being local.

## Fields

| Field | Unit | Where | Meaning |
| --- | --- | --- | --- |
| `unix_ms` | milliseconds since 1970 | both | When the sample was reported |
| `cpu_time_ms` | milliseconds | both | User and system CPU time since the process started |
| `cpu_percent` | percent | both | CPU use since the previous sample. 100 is one full core, so it can go above 100. Missing on the first sample |
| `physical_footprint_bytes` | bytes | both | Memory charged to the process, as in the Memory column of Activity Monitor |
| `resident_bytes` | bytes | both | Memory currently in RAM, including shared pages |
| `gateway_bytes_received`, `gateway_bytes_sent` | bytes | bridge | Cumulative socket reads from and writes to clients routed to the local gateway since startup, including closed connections. Includes TLS overhead and failed handshakes. Excludes SOCKS negotiation, external tunnels, raw passthrough, admin requests and WebRTC media. |
| `webrtc_sessions` | JSON text | agent server | One entry per connected session: `session_id`, `bytes_sent` and `bytes_received` since that session started |
| `webrtc_bytes_sent`, `webrtc_bytes_received` | bytes | agent server | Sum of the entries in `webrtc_sessions` |

The two sums cover open sessions only, so they drop when a session closes and are 0 when none is open. Traffic between the last sample and the close is not reported. If one session's counts cannot be read, its byte fields and both sums are left out.

## What is not measured

The WebRTC counts come from the WebRTC library. They cover the encrypted video, audio, control and event data of a session. They do not include:

- requests to the model and its replies
- the HTTP request that starts a session, health checks and the trajectory API
- connection checks (STUN), and IP and UDP headers
- packets the library dropped before reading them

Also not measured:

- Traffic on the upstream side of the bridge. Gateway counts measure local I/O, not remote delivery.
- Other processes, such as the speech helper, a local model server or the menu bar app.
- GPU use and whole-machine totals.

The output has no session content, addresses, URLs, file paths or keys.
