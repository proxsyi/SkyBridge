# Patched dependencies

| Crate | Upstream version | crates.io SHA-256 |
| --- | --- | --- |
| `webrtc` | 0.14.0 | `08fd686c0920ac08f3a57eacc48e31f0e4ca1ffefba4478784606f78c14e83ad` |
| `webrtc-sctp` | 0.13.0 | `f985465467d8910c1f8ac4382cd64f83b1f6a1a75021a82b221546f6fb3b856f` |

Both are selected by `[patch.crates-io]` in the workspace `Cargo.toml`.

**Why:** upstream starts reading SCTP data before it opens negotiated data channels. A message that arrives first is rejected, and the channel then fails to open. SkyBridge relies on negotiated stream 0, so it reserves those IDs before the read loop starts.

**Changed files:** `webrtc/src/sctp_transport/mod.rs`, `webrtc-sctp/src/association/mod.rs`, `webrtc-sctp/src/association/association_internal.rs`. The upstream licence texts were added to `webrtc/`.

**Remove when** an upstream release passes `crates/sky-bridge-protocol/tests/negotiated_stream.rs` behaviour without the reservation. Compare against the original crates before updating either version.
