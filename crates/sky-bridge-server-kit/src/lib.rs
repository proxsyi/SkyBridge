//! # `sky-bridge-server-kit`
//!
//! Agent-agnostic Server Protocol Helper SDK built on `sky-bridge-protocol`.
//! Allows custom Agent Servers speaking the native Skydive Transceiver v1 HTTP+WebRTC protocol
//! to focus exclusively on their Agent Loop and Inference Engine optimization without implementing
//! WebRTC, `STIME` SEI, `+51 ms` picture fences, `PeerError` race correlation, or `TaskStateStore`
//! `base_revision` tracking.

pub mod capabilities;
pub mod frame_sampler;
pub mod resources;
pub mod session_ctx;
pub mod trace;

pub use capabilities::{expand_tilde_path, parse_offer_notes_config, HostCapabilities};
pub use frame_sampler::{AdaptiveFrameSampler, SampledTurnFrame};
pub use resources::{ResourceSample, ResourceSampler};
pub use session_ctx::{
    format_execution_outcome, format_turn_outcome, ActiveTurnExecution, AgentInputEvent, AgentKitBackend,
    AgentSessionContext, SkyBridgeAgent, TurnReceipt,
};
pub use trace::{
    build_trace_api_router, delete_trajectory_session, list_trajectories, load_trajectory_detail,
    parse_jpeg_dimensions, redact_all_secrets, resolve_ffmpeg_bin, resolve_trace_root,
    resolve_trajectory_media_path, serve_file_with_range, unix_now_ms, CuaTurnTraceRecord,
    DistilledOmniEvent, DistilledVoiceEvent, SessionTracer, SessionTracerConfig, TraceFrameInput,
    TraceTurnTelemetry, TrajectoryDetail, TrajectoryFileManifest, TrajectorySummary,
    TRACE_SCHEMA_VERSION,
};
