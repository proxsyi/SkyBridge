//! Model-agnostic Skydive session trajectory recorder, archive indexer, and standard read-only
//! HTTP query API (`/skybridge/v1/trajectories`) for `sky-bridge-server-kit`.
//!
//! ## Standard Schema v2 Layout (`<trace_dir>/<UTC_ts>_<session_id>/`)
//! - `session_meta.json`: Session header, capabilities, source (`agent_server`),
//!   model identifiers, and file manifest.
//! - `cua_turns.jsonl`: Visual CUA decision turns (base64 JPEGs deduplicated into `video://` refs).
//! - `cua_frames.mp4` (or `cua_frames.mjpeg` fallback when `ffmpeg` is absent): 2 fps H.264 intra-frame (`-bf 0 -g 1`) video.
//!
//! Older recordings can also hold voice files, which are still readable but no longer written:
//! `voice_events.jsonl`, `voice_frames.mp4` (or `.mjpeg`), `voice_mic.m4a` and `voice_tts.m4a`.
//!
//! Readers & HTTP endpoints remain 100% backward-compatible with v1 legacy archives
//! (`deepseek_cua_turns.jsonl`, `omni_realtime_events.jsonl`, `omni_frames.mp4`, `omni_mic.m4a`, `omni_tts.m4a`).

use anyhow::{bail, Context, Result};
use axum::extract::{Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sky_bridge_protocol::BootstrapSessionOffer;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tracing::{debug, info, warn};

pub const TRACE_SCHEMA_VERSION: u32 = 2;
pub const CUA_VIDEO_FPS: u32 = 2;

pub const CUA_TURNS_FILE_V2: &str = "cua_turns.jsonl";
pub const VOICE_EVENTS_FILE_V2: &str = "voice_events.jsonl";
pub const CUA_FRAMES_STEM: &str = "cua_frames";
pub const VOICE_MIC_FILE_V2: &str = "voice_mic.m4a";
pub const VOICE_TTS_FILE_V2: &str = "voice_tts.m4a";

// Legacy v1 filenames supported transparently by archive readers
const CUA_TURNS_FILE_V1: &str = "deepseek_cua_turns.jsonl";
const VOICE_EVENTS_FILE_V1: &str = "omni_realtime_events.jsonl";
const VOICE_FRAMES_MP4_V1: &str = "omni_frames.mp4";
const VOICE_FRAMES_MJPEG_V1: &str = "omni_frames.mjpeg";
const VOICE_MIC_FILE_V1: &str = "omni_mic.m4a";
const VOICE_TTS_FILE_V1: &str = "omni_tts.m4a";

/// Configuration for spawning a model-agnostic `SessionTracer`.
#[derive(Clone, Debug)]
pub struct SessionTracerConfig {
    pub trace_root: PathBuf,
    pub max_sessions: usize,
    pub secrets_to_redact: Vec<String>,
    pub session_id: String,
    pub source: String, // "agent_server"
    pub agent_name: String,
    pub voice_model: String,
    pub voice_name: String,
    pub cua_model: String,
}

/// Raw JPEG frame metadata for one CUA turn.
#[derive(Clone, Debug)]
pub struct TraceFrameInput {
    pub width: u32,
    pub height: u32,
    pub capture_ntp_ms: Option<i64>,
    pub jpeg_bytes: Vec<u8>,
}

/// Model-agnostic CUA turn telemetry persisted alongside a recorded turn.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TraceTurnTelemetry {
    #[serde(default)]
    pub turn_index: usize,
    #[serde(default)]
    pub width: u32,
    #[serde(default)]
    pub height: u32,
    #[serde(default)]
    pub capture_ntp_ms: i64,
    pub ttft_ms: Option<f64>,
    pub first_line_ms: Option<f64>,
    #[serde(default)]
    pub total_ms: f64,
    #[serde(default)]
    pub prompt_tokens: u64,
    #[serde(default)]
    pub completion_tokens: u64,
    #[serde(default)]
    pub cached_tokens: u64,
    /// Legacy traces cannot distinguish missing cache usage from a reported zero.
    #[serde(default)]
    pub cached_tokens_reported: bool,
    #[serde(default)]
    pub image_tokens: u64,
    /// A zero without this flag is not evidence of zero image usage.
    #[serde(default)]
    pub image_tokens_reported: bool,
    #[serde(default)]
    pub reasoning_tokens: u64,
    #[serde(default)]
    pub chunk_count: usize,
}

/// Model-agnostic record for one visual CUA turn persisted to `cua_turns.jsonl`.
#[derive(Clone, Debug)]
pub struct CuaTurnTraceRecord {
    pub unix_ms: u64,
    pub task_id: u64,
    pub turn_index: usize,
    pub subgoal: String,
    pub is_verification: bool,
    pub endpoint_url: String,
    pub frame: TraceFrameInput,
    /// Optional deduplication key (e.g., `data:image/jpeg;base64,...` URL). If empty, falls back to hashing `frame.jpeg_bytes`.
    pub current_data_url: String,
    pub request_body: Value,
    pub status: String,
    pub raw_response_content: String,
    pub telemetry: Option<TraceTurnTelemetry>,
    pub client_execution_outcome: String,
    pub peer_errors: Vec<String>,
}

// Each turn can own a JPEG and several inline images from the request history.
const TRACE_QUEUE_CAPACITY: usize = 4;
const ENCODER_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const ENCODER_EXIT_TIMEOUT: Duration = Duration::from_secs(5);
const ENCODER_REAP_TIMEOUT: Duration = Duration::from_secs(2);
const TRACE_CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// Non-blocking, model-agnostic per-session recorder for any Skydive Agent Server or Bridge WS session.
#[derive(Clone)]
pub struct SessionTracer {
    session_dir: Arc<PathBuf>,
    tx: mpsc::Sender<Box<CuaTurnTraceRecord>>,
    dropped: Arc<AtomicU64>,
    shutdown: watch::Sender<()>,
}

impl SessionTracer {
    pub fn spawn(
        config: SessionTracerConfig,
        offer: &BootstrapSessionOffer,
    ) -> std::io::Result<Self> {
        fs::create_dir_all(&config.trace_root)?;
        prune_old_trace_sessions(&config.trace_root, config.max_sessions.saturating_sub(1));

        let started_ms = unix_now_ms();
        let safe_sid: String = config
            .session_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let folder_name = format!("{}_{}", format_utc_compact(started_ms), safe_sid);
        let session_dir = config.trace_root.join(folder_name);
        fs::create_dir_all(&session_dir)?;

        let redacted_ctx = redact_all_secrets(&offer.context, &config.secrets_to_redact);
        let meta = json!({
            "schema_version": TRACE_SCHEMA_VERSION,
            "session_id": config.session_id,
            "started_unix_ms": started_ms,
            "source": config.source,
            "agent_name": config.agent_name,
            "voice_model": config.voice_model,
            "omni_model": config.voice_model,
            "voice_name": config.voice_name,
            "omni_voice": config.voice_name,
            "cua_model": config.cua_model,
            "reasoning_effort": offer.reasoning_effort,
            "enabled_symbolic_hotkeys": offer.enabled_symbolic_hotkeys(),
            "context": redacted_ctx,
            "frame_telemetry": offer.frame_telemetry,
            "inspect": offer.inspect,
            "confirm": offer.confirm,
            "canvas": offer.canvas,
            "ink": offer.ink,
            "instant_connect": offer.instant_connect,
            "files": {
                "cua_turns_jsonl": CUA_TURNS_FILE_V2,
                "cua_frames_video": format!("{CUA_FRAMES_STEM}.mp4")
            }
        });
        let meta_bytes = serde_json::to_vec_pretty(&meta).unwrap_or_default();
        fs::write(session_dir.join("session_meta.json"), meta_bytes)?;

        info!(
            stage = "model_trace_ready",
            schema_version = TRACE_SCHEMA_VERSION,
            source = %config.source,
            session_id = %config.session_id,
            trace_session_dir = %session_dir.display(),
            "persisting standard video-compressed Skydive trajectory session"
        );

        let (tracer, worker) = Self::new(config.session_id, session_dir, config.secrets_to_redact);
        // Synchronous file writes must not occupy a command runtime thread.
        let runtime = tokio::runtime::Handle::current();
        std::thread::Builder::new()
            .name("session-trace".into())
            .spawn(move || runtime.block_on(worker))?;
        Ok(tracer)
    }

    fn new(
        session_id: String,
        session_dir: PathBuf,
        secrets: Vec<String>,
    ) -> (Self, impl std::future::Future<Output = ()> + Send + 'static) {
        let (tx, rx) = mpsc::channel(TRACE_QUEUE_CAPACITY);
        let (shutdown, closing) = watch::channel(());
        let tracer = Self {
            session_dir: Arc::new(session_dir.clone()),
            tx,
            dropped: Arc::new(AtomicU64::new(0)),
            shutdown,
        };
        let worker = run_trace_worker(
            session_id,
            session_dir,
            secrets,
            rx,
            closing,
            tracer.dropped.clone(),
        );
        (tracer, worker)
    }

    pub fn session_dir(&self) -> &Path {
        &self.session_dir
    }

    /// Drop the newest turn rather than making command execution wait for disk.
    pub fn record_cua_turn(&self, record: CuaTurnTraceRecord) {
        match self.tx.try_reserve() {
            Ok(slot) => slot.send(Box::new(record)),
            Err(_) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Turns rejected by a full or closed queue, across all clones of this tracer.
    pub fn dropped_records(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Signal outside the data queue so even a full queue can drain and finalize.
    /// If storage stalls, return after ten seconds and let the worker finish independently.
    pub async fn flush_and_close(&self) {
        let _ = self.shutdown.send(());
        // Synchronous filesystem calls on the writer thread cannot be cancelled.
        if timeout(TRACE_CLOSE_TIMEOUT, self.shutdown.closed())
            .await
            .is_err()
        {
            warn!(
                dropped_records = self.dropped_records(),
                "session trace close timed out; output may be incomplete"
            );
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct StoredVideoFrameRef {
    video_ref: String,
    frame_index: u64,
    video_time_sec: f64,
    capture_ntp_ms: Option<i64>,
    width: u32,
    height: u32,
    jpeg_bytes: usize,
}

struct TraceWorkerState {
    session_id: String,
    session_dir: PathBuf,
    secrets: Vec<String>,
    ffmpeg_bin: Option<PathBuf>,
    cua_jsonl: Option<BufWriter<File>>,
    cua_video: Option<VideoStreamEncoder>,
    cua_frame_cache: HashMap<(u64, usize), StoredVideoFrameRef>,
}

impl TraceWorkerState {
    fn new(session_id: String, session_dir: PathBuf, secrets: Vec<String>) -> Self {
        Self {
            session_id,
            session_dir,
            secrets,
            ffmpeg_bin: resolve_ffmpeg_bin(),
            cua_jsonl: None,
            cua_video: None,
            cua_frame_cache: HashMap::new(),
        }
    }

    fn write_cua_jsonl(&mut self, value: &Value) {
        if self.cua_jsonl.is_none() {
            let path = self.session_dir.join(CUA_TURNS_FILE_V2);
            if let Ok(file) = OpenOptions::new().create(true).append(true).open(path) {
                self.cua_jsonl = Some(BufWriter::new(file));
            } else {
                warn!("trace records unavailable; output incomplete");
            }
        }
        if let Some(writer) = self.cua_jsonl.as_mut() {
            if let Ok(raw) = serde_json::to_string(value) {
                let scrubbed = redact_all_secrets(&raw, &self.secrets);
                if writeln!(writer, "{scrubbed}")
                    .and_then(|_| writer.flush())
                    .is_err()
                {
                    warn!("trace record write failed; output incomplete");
                }
            }
        }
    }

    async fn ensure_cua_frame_encoded(
        &mut self,
        data_url_key: (u64, usize),
        jpeg_bytes: &[u8],
        width: u32,
        height: u32,
        capture_ntp_ms: Option<i64>,
    ) -> Option<StoredVideoFrameRef> {
        if let Some(existing) = self.cua_frame_cache.get(&data_url_key) {
            return Some(existing.clone());
        }

        if self.cua_video.is_none() {
            self.cua_video = Some(VideoStreamEncoder::new(
                self.ffmpeg_bin.as_deref(),
                &self.session_dir,
                CUA_FRAMES_STEM,
                CUA_VIDEO_FPS,
                width,
                height,
            ));
        }
        let encoder = self.cua_video.as_mut().expect("initialized above");
        let (frame_index, video_time_sec, file_name) = encoder.push_jpeg(jpeg_bytes).await?;
        let ntp_query = capture_ntp_ms
            .map(|ntp| format!("&ntp_ms={ntp}"))
            .unwrap_or_default();
        let video_ref = format!(
            "video://{file_name}#frame={frame_index}&t_sec={video_time_sec:.3}{ntp_query}&size={width}x{height}"
        );
        let stored = StoredVideoFrameRef {
            video_ref,
            frame_index,
            video_time_sec,
            capture_ntp_ms,
            width,
            height,
            jpeg_bytes: jpeg_bytes.len(),
        };
        self.cua_frame_cache.insert(data_url_key, stored.clone());
        Some(stored)
    }

    async fn rewrite_image_urls_in_value(&mut self, val: &mut Value) {
        match val {
            Value::Array(items) => {
                for item in items {
                    Box::pin(self.rewrite_image_urls_in_value(item)).await;
                }
            }
            Value::Object(map) => {
                // Normalize embedded provider images before the recursive URL pass below.
                // Never leave raw image bytes in JSONL, even for an unsupported encoding.
                if map.get("type").and_then(Value::as_str) == Some("image") {
                    if let Some(source) = map.get_mut("source") {
                        if source["type"] == "base64" {
                            let url = match (source["media_type"].as_str(), source["data"].as_str()) {
                                (Some("image/jpeg"), Some(data)) => format!("data:image/jpeg;base64,{data}"),
                                _ => String::new(),
                            };
                            *source = json!({"type": "url", "url": url});
                        }
                    }
                }
                for field in ["url", "image_url"] {
                    let Some(Value::String(url_str)) = map.get_mut(field) else {
                        continue;
                    };
                    if let Some(b64) = url_str.strip_prefix("data:image/jpeg;base64,") {
                        let key = (fnv1a64(url_str.as_bytes()), url_str.len());
                        let replacement = if let Some(cached) = self.cua_frame_cache.get(&key) {
                            cached.video_ref.clone()
                        } else if let Ok(decoded_jpeg) =
                            base64::engine::general_purpose::STANDARD.decode(b64)
                        {
                            let (w, h) = parse_jpeg_dimensions(&decoded_jpeg).unwrap_or((0, 0));
                            self.ensure_cua_frame_encoded(key, &decoded_jpeg, w, h, None)
                                .await
                                .map(|frame| frame.video_ref)
                                .unwrap_or_default()
                        } else {
                            format!("video://cua_frames.mp4#unparsed_b64_len={}", b64.len())
                        };
                        *url_str = replacement;
                    }
                }
                for (_, child) in map.iter_mut() {
                    Box::pin(self.rewrite_image_urls_in_value(child)).await;
                }
            }
            _ => {}
        }
    }

    async fn handle_cua_turn(&mut self, mut rec: CuaTurnTraceRecord) {
        let current_key = if !rec.current_data_url.is_empty() {
            (
                fnv1a64(rec.current_data_url.as_bytes()),
                rec.current_data_url.len(),
            )
        } else {
            (fnv1a64(&rec.frame.jpeg_bytes), rec.frame.jpeg_bytes.len())
        };
        let frame_ref = if !rec.frame.jpeg_bytes.is_empty() {
            self.ensure_cua_frame_encoded(
                current_key,
                &rec.frame.jpeg_bytes,
                rec.frame.width,
                rec.frame.height,
                rec.frame.capture_ntp_ms,
            )
            .await
        } else {
            None
        };

        self.rewrite_image_urls_in_value(&mut rec.request_body)
            .await;

        let frame_val = match frame_ref {
            Some(f) => serde_json::to_value(f).unwrap_or_else(|_| json!({})),
            None => json!({
                "width": rec.frame.width,
                "height": rec.frame.height,
                "capture_ntp_ms": rec.frame.capture_ntp_ms,
                "video_ref": "",
            }),
        };

        let line = json!({
            "unix_ms": rec.unix_ms,
            "session_id": self.session_id,
            "task_id": rec.task_id,
            "turn_index": rec.turn_index,
            "subgoal": rec.subgoal,
            "is_verification": rec.is_verification,
            "endpoint_url": rec.endpoint_url,
            "frame": frame_val,
            "request_body": rec.request_body,
            "response": {
                "status": rec.status,
                "raw_content": rec.raw_response_content,
                "telemetry": rec.telemetry,
            },
            "client_execution": {
                "outcome": rec.client_execution_outcome,
                "peer_errors": rec.peer_errors,
            }
        });
        self.write_cua_jsonl(&line);
    }

    async fn finalize(&mut self) {
        if let Some(mut w) = self.cua_jsonl.take() {
            if w.flush().is_err() {
                warn!("trace record flush failed; output incomplete");
            }
        }
        if let Some(mut v) = self.cua_video.take() {
            v.close().await;
        }
        debug!(
            session_id = %self.session_id,
            trace_dir = %self.session_dir.display(),
            "finalized standard video-backed trajectory session"
        );
    }
}

async fn run_trace_worker(
    session_id: String,
    session_dir: PathBuf,
    secrets: Vec<String>,
    mut rx: mpsc::Receiver<Box<CuaTurnTraceRecord>>,
    mut closing: watch::Receiver<()>,
    dropped: Arc<AtomicU64>,
) {
    let mut state = TraceWorkerState::new(session_id, session_dir, secrets);
    loop {
        tokio::select! {
            biased;
            _ = closing.changed() => {
                rx.close();
                break;
            }
            record = rx.recv() => match record {
                Some(record) => state.handle_cua_turn(*record).await,
                None => break,
            },
        }
    }
    while let Some(record) = rx.recv().await {
        state.handle_cua_turn(*record).await;
    }
    state.finalize().await;
    let dropped_records = dropped.load(Ordering::Relaxed);
    if dropped_records != 0 {
        warn!(dropped_records, "session trace incomplete");
    }
    // Notify any remaining flush waiters after finalization.
    drop(closing);
}

// ============================================================================
// Standard Trajectory Archive Indexer, Detail Loader & Media Resolver
// ============================================================================

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TrajectoryFileManifest {
    pub cua_turns_jsonl: Option<String>,
    pub voice_events_jsonl: Option<String>,
    pub cua_video: Option<String>,
    pub voice_video: Option<String>,
    pub mic_audio: Option<String>,
    pub tts_audio: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrajectorySummary {
    pub folder_name: String,
    pub folder_path: String,
    pub session_id: String,
    pub started_unix_ms: u64,
    pub ended_unix_ms: u64,
    pub duration_ms: u64,
    pub headline: String,
    pub status: String,
    pub cua_turn_count: usize,
    pub utterance_count: usize,
    pub tool_call_count: usize,
    pub avg_ttft_ms: Option<f64>,
    pub total_bytes: u64,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub agent_name: String,
    #[serde(default)]
    pub voice_model: String,
    #[serde(default)]
    pub omni_model: String,
    #[serde(default)]
    pub cua_model: String,
    pub has_cua_video: bool,
    pub has_omni_video: bool,
    pub has_mic_audio: bool,
    pub has_tts_audio: bool,
    #[serde(default)]
    pub files: TrajectoryFileManifest,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DistilledVoiceEvent {
    pub index: usize,
    pub unix_ms: u64,
    pub direction: String,
    pub kind: String,
    pub title: String,
    pub detail: String,
    pub raw_event: Value,
}

/// Backward-compatible type alias.
pub type DistilledOmniEvent = DistilledVoiceEvent;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrajectoryDetail {
    pub summary: TrajectorySummary,
    pub meta: Value,
    pub cua_turns: Vec<Value>,
    pub omni_events: Vec<DistilledVoiceEvent>,
}

/// Resolve `trace_dir` to an absolute path.
pub fn resolve_trace_root(trace_dir: &Path) -> PathBuf {
    if trace_dir.is_absolute() {
        trace_dir.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(trace_dir)
    }
}

pub fn validate_single_segment(segment: &str, label: &str) -> Result<()> {
    let trimmed = segment.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        bail!("invalid {label}");
    }
    let mut comps = Path::new(trimmed).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => bail!("{label} must be a single path segment"),
    }
}

fn find_first_existing(session_dir: &Path, candidates: &[&str]) -> Option<String> {
    for &name in candidates {
        if session_dir.join(name).is_file() {
            return Some(name.to_owned());
        }
    }
    None
}

fn detect_file_manifest(session_dir: &Path) -> TrajectoryFileManifest {
    TrajectoryFileManifest {
        cua_turns_jsonl: find_first_existing(session_dir, &[CUA_TURNS_FILE_V2, CUA_TURNS_FILE_V1]),
        voice_events_jsonl: find_first_existing(
            session_dir,
            &[VOICE_EVENTS_FILE_V2, VOICE_EVENTS_FILE_V1],
        ),
        cua_video: find_first_existing(session_dir, &["cua_frames.mp4", "cua_frames.mjpeg"]),
        voice_video: find_first_existing(
            session_dir,
            &[
                "voice_frames.mp4",
                "voice_frames.mjpeg",
                VOICE_FRAMES_MP4_V1,
                VOICE_FRAMES_MJPEG_V1,
            ],
        ),
        mic_audio: find_first_existing(session_dir, &[VOICE_MIC_FILE_V2, VOICE_MIC_FILE_V1]),
        tts_audio: find_first_existing(session_dir, &[VOICE_TTS_FILE_V2, VOICE_TTS_FILE_V1]),
    }
}

/// Count readable sessions without opening the turn and voice logs on every status poll.
pub fn trajectory_count(trace_dir: &Path) -> usize {
    let Ok(entries) = fs::read_dir(resolve_trace_root(trace_dir)) else {
        return 0;
    };
    entries.flatten().filter(|entry| session_header(&entry.path()).is_some()).count()
}

/// List all trajectory sessions under `trace_dir`, sorted newest first.
pub fn list_trajectories(trace_dir: &Path) -> Vec<TrajectorySummary> {
    let root = resolve_trace_root(trace_dir);
    let Ok(entries) = fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut summaries = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if let Some(summary) = summarize_session_dir(&path) {
            summaries.push(summary);
        }
    }
    summaries.sort_by(|a, b| {
        b.started_unix_ms
            .cmp(&a.started_unix_ms)
            .then_with(|| b.folder_name.cmp(&a.folder_name))
    });
    summaries
}

/// Load full detail (`meta`, `cua_turns`, and distilled `omni_events`/voice events) for a session.
pub fn load_trajectory_detail(trace_dir: &Path, folder_name: &str) -> Result<TrajectoryDetail> {
    validate_single_segment(folder_name, "trajectory folder name")?;
    let root = resolve_trace_root(trace_dir);
    let session_dir = root.join(folder_name);
    if !session_dir.is_dir() {
        bail!("trajectory session not found: {folder_name}");
    }
    let summary = summarize_session_dir(&session_dir)
        .with_context(|| format!("failed reading session metadata in {folder_name}"))?;
    let meta_raw = fs::read_to_string(session_dir.join("session_meta.json")).unwrap_or_default();
    let meta: Value = serde_json::from_str(&meta_raw).unwrap_or_else(|_| json!({}));

    let mut cua_turns = Vec::new();
    if let Some(ref cua_file) = summary.files.cua_turns_jsonl {
        if let Ok(file) = File::open(session_dir.join(cua_file)) {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                if let Ok(val) = serde_json::from_str::<Value>(&line) {
                    cua_turns.push(val);
                }
            }
        }
    }

    let omni_events = summary
        .files
        .voice_events_jsonl
        .as_deref()
        .map(|f| parse_distilled_voice_events(&session_dir.join(f)))
        .unwrap_or_default();

    Ok(TrajectoryDetail {
        summary,
        meta,
        cua_turns,
        omni_events,
    })
}

/// Safely resolve a media/data file inside a session directory (rejects traversal).
pub fn resolve_trajectory_media_path(
    trace_dir: &Path,
    folder_name: &str,
    filename: &str,
) -> Result<PathBuf> {
    validate_single_segment(folder_name, "trajectory folder name")?;
    validate_single_segment(filename, "trajectory filename")?;
    let root = resolve_trace_root(trace_dir);
    let canon_root = root
        .canonicalize()
        .with_context(|| format!("trace root does not exist: {}", root.display()))?;
    let target = canon_root.join(folder_name).join(filename);
    if !target.is_file() {
        bail!("trajectory file not found: {folder_name}/{filename}");
    }
    let canon_target = target.canonicalize()?;
    if !canon_target.starts_with(&canon_root) {
        bail!("refusing to read file outside trace root");
    }
    Ok(canon_target)
}

/// Safely delete a trajectory directory inside `trace_dir`.
pub fn delete_trajectory_session(trace_dir: &Path, folder_name: &str) -> Result<()> {
    validate_single_segment(folder_name, "trajectory folder name")?;
    let root = resolve_trace_root(trace_dir);
    let canon_root = root
        .canonicalize()
        .with_context(|| format!("trace root does not exist: {}", root.display()))?;
    let target = canon_root.join(folder_name);
    if !target.exists() {
        bail!("trajectory session not found: {folder_name}");
    }
    let canon_target = target.canonicalize()?;
    if !canon_target.starts_with(&canon_root) || canon_target == canon_root {
        bail!("refusing to delete path outside trace root");
    }
    fs::remove_dir_all(&canon_target)?;
    Ok(())
}

fn session_header(session_dir: &Path) -> Option<(String, Value)> {
    let folder_name = session_dir.file_name()?.to_str()?.to_owned();
    let meta_path = session_dir.join("session_meta.json");
    if !meta_path.is_file() {
        return None;
    }
    let meta_raw = fs::read_to_string(&meta_path).ok()?;
    let meta: Value = serde_json::from_str(&meta_raw).ok()?;
    Some((folder_name, meta))
}

fn summarize_session_dir(session_dir: &Path) -> Option<TrajectorySummary> {
    let (folder_name, meta) = session_header(session_dir)?;
    let session_id = meta
        .get("session_id")
        .and_then(Value::as_str)
        .unwrap_or(&folder_name)
        .to_owned();
    let started_unix_ms = meta
        .get("started_unix_ms")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let source = meta
        .get("source")
        .and_then(Value::as_str)
        .unwrap_or("agent_server")
        .to_owned();
    let agent_name = meta
        .get("agent_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let voice_model = meta
        .get("voice_model")
        .or_else(|| meta.get("omni_model"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let cua_model = meta
        .get("cua_model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    let mut total_bytes = 0u64;
    if let Ok(rd) = fs::read_dir(session_dir) {
        for f in rd.flatten() {
            if let Ok(m) = f.metadata() {
                if m.is_file() {
                    total_bytes += m.len();
                }
            }
        }
    }

    let files = detect_file_manifest(session_dir);
    let has_cua_video = files.cua_video.is_some();
    let has_omni_video = files.voice_video.is_some();
    let has_mic_audio = files.mic_audio.is_some();
    let has_tts_audio = files.tts_audio.is_some();

    let mut ended_unix_ms = started_unix_ms;
    let mut cua_turn_count = 0usize;
    let mut ttft_sum = 0.0f64;
    let mut ttft_n = 0usize;
    let mut first_subgoal: Option<String> = None;
    let mut has_error = false;
    let mut has_interrupted = false;
    let mut retried_count = 0usize;

    if let Some(ref cua_file) = files.cua_turns_jsonl {
        if let Ok(file) = File::open(session_dir.join(cua_file)) {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                let Ok(v) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                cua_turn_count += 1;
                if let Some(ts) = v.get("unix_ms").and_then(Value::as_u64) {
                    ended_unix_ms = ended_unix_ms.max(ts);
                }
                if first_subgoal.is_none() {
                    if let Some(sg) = v
                        .get("subgoal")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        first_subgoal = Some(sg.to_owned());
                    }
                }
                if let Some(ttft) = v
                    .pointer("/response/telemetry/ttft_ms")
                    .and_then(Value::as_f64)
                {
                    ttft_sum += ttft;
                    ttft_n += 1;
                }
                let resp_status = v
                    .pointer("/response/status")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let outcome = v
                    .pointer("/client_execution/outcome")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if resp_status.starts_with("retried") {
                    retried_count += 1;
                }
                let has_peer_err = v
                    .pointer("/client_execution/peer_errors")
                    .and_then(Value::as_array)
                    .is_some_and(|a| !a.is_empty());
                if has_peer_err || resp_status.starts_with("error") {
                    has_error = true;
                } else if outcome.contains("interrupt") || outcome.contains("preempt") {
                    has_interrupted = true;
                }
            }
        }
    }

    let voice_events = files
        .voice_events_jsonl
        .as_deref()
        .map(|f| parse_distilled_voice_events(&session_dir.join(f)))
        .unwrap_or_default();
    let mut first_utterance: Option<String> = None;
    let mut utterance_count = 0usize;
    let mut tool_call_count = 0usize;
    for ev in &voice_events {
        ended_unix_ms = ended_unix_ms.max(ev.unix_ms);
        match ev.kind.as_str() {
            "user_speech" | "user_text" => {
                utterance_count += 1;
                if first_utterance.is_none() && !ev.detail.trim().is_empty() {
                    first_utterance = Some(ev.detail.trim().to_owned());
                }
            }
            "tool_call" => {
                tool_call_count += 1;
            }
            "error" => {
                has_error = true;
            }
            _ => {}
        }
    }

    let headline = first_utterance
        .or(first_subgoal)
        .unwrap_or_else(|| "Connection Probe Session".to_owned());

    let status = if cua_turn_count == 0 && utterance_count == 0 && tool_call_count == 0 {
        "connect_only".to_owned()
    } else if has_error {
        "error".to_owned()
    } else if (has_interrupted && cua_turn_count <= 1)
        // Stopped while waiting to try again, before any request succeeded.
        || (cua_turn_count > 0 && retried_count == cua_turn_count)
    {
        "interrupted".to_owned()
    } else {
        "completed".to_owned()
    };

    let duration_ms = ended_unix_ms.saturating_sub(started_unix_ms);
    let avg_ttft_ms = if ttft_n > 0 {
        Some((ttft_sum / ttft_n as f64 * 10.0).round() / 10.0)
    } else {
        None
    };

    Some(TrajectorySummary {
        folder_name,
        folder_path: session_dir.display().to_string(),
        session_id,
        started_unix_ms,
        ended_unix_ms,
        duration_ms,
        headline,
        status,
        cua_turn_count,
        utterance_count,
        tool_call_count,
        avg_ttft_ms,
        total_bytes,
        source,
        agent_name,
        omni_model: voice_model.clone(),
        voice_model,
        cua_model,
        has_cua_video,
        has_omni_video,
        has_mic_audio,
        has_tts_audio,
        files,
    })
}

fn parse_distilled_voice_events(jsonl_path: &Path) -> Vec<DistilledVoiceEvent> {
    let Ok(file) = File::open(jsonl_path) else {
        return Vec::new();
    };
    let mut events = Vec::new();
    for line in BufReader::new(file).lines().map_while(Result::ok) {
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let unix_ms = v.get("unix_ms").and_then(Value::as_u64).unwrap_or(0);
        let direction = v
            .get("direction")
            .and_then(Value::as_str)
            .unwrap_or("inbound")
            .to_owned();
        let Some(ev) = v.get("event") else {
            continue;
        };
        let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
        let distilled = match ev_type {
            "conversation.item.input_audio_transcription.completed" => {
                let transcript = ev
                    .get("transcript")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if transcript.is_empty() {
                    None
                } else {
                    let lang = ev.get("language").and_then(Value::as_str).unwrap_or("");
                    let title = if lang.is_empty() {
                        "User Voice".to_owned()
                    } else {
                        format!("User Voice ({lang})")
                    };
                    Some(("user_speech", title, transcript.to_owned()))
                }
            }
            "conversation.item.create" => {
                let item = ev.get("item").unwrap_or(&Value::Null);
                let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                if item_type == "message" {
                    let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                    let text = extract_message_text(item);
                    if text.contains("[AUTHORITATIVE_UI_TASK_UPDATE]") {
                        Some(("task_update", "CUA Result → Voice Model".to_owned(), text))
                    } else if role == "user" && !text.trim().is_empty() {
                        Some(("user_text", "User Text Input".to_owned(), text))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            "bridge.user_text" => {
                let text = ev.get("text").and_then(Value::as_str).unwrap_or("").trim();
                if text.is_empty() {
                    None
                } else {
                    Some(("user_text", "User Text Input".to_owned(), text.to_owned()))
                }
            }
            "bridge.task_start" => {
                let title = ev.get("title").and_then(Value::as_str).unwrap_or("Task Started");
                let goal = ev.get("goal_text").and_then(Value::as_str).unwrap_or(title);
                Some(("tool_call", format!("WS Task Started · {title}"), goal.to_owned()))
            }
            "bridge.screen_note" => {
                let text = ev.get("text").and_then(Value::as_str).unwrap_or("").trim();
                if text.is_empty() {
                    None
                } else {
                    Some(("assistant_text", "Screen Note".to_owned(), text.to_owned()))
                }
            }
            "bridge.user_interrupted" => {
                let reason = ev
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("interrupted");
                Some(("task_update", "User Interrupted".to_owned(), reason.to_owned()))
            }
            "response.function_call_arguments.done" => {
                let args_str = ev.get("arguments").and_then(Value::as_str).unwrap_or("{}");
                let parsed: Value = serde_json::from_str(args_str).unwrap_or_else(|_| json!({}));
                let intent = parsed
                    .get("intent")
                    .or_else(|| parsed.get("action"))
                    .and_then(Value::as_str)
                    .unwrap_or("dispatch");
                let goal = parsed
                    .get("goal")
                    .or_else(|| parsed.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or(args_str);
                Some(("tool_call", format!("Dispatch Tool · {intent}"), goal.to_owned()))
            }
            "response.audio_transcript.done" => {
                let transcript = ev
                    .get("transcript")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if transcript.is_empty() {
                    None
                } else {
                    Some((
                        "assistant_speech",
                        "Voice Reply".to_owned(),
                        transcript.to_owned(),
                    ))
                }
            }
            "response.text.done" => {
                let text = ev.get("text").and_then(Value::as_str).unwrap_or("").trim();
                if text.is_empty() {
                    None
                } else {
                    Some(("assistant_text", "Text Reply".to_owned(), text.to_owned()))
                }
            }
            "error" => {
                let msg = ev
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("Realtime error");
                Some(("error", "Voice Channel Error".to_owned(), msg.to_owned()))
            }
            _ => None,
        };

        if let Some((kind, title, detail)) = distilled {
            let index = events.len();
            events.push(DistilledVoiceEvent {
                index,
                unix_ms,
                direction,
                kind: kind.to_owned(),
                title,
                detail,
                raw_event: ev.clone(),
            });
        }
    }
    events
}

fn extract_message_text(item: &Value) -> String {
    if let Some(arr) = item.get("content").and_then(Value::as_array) {
        let mut parts = Vec::new();
        for part in arr {
            if let Some(t) = part
                .get("text")
                .or_else(|| part.get("transcript"))
                .and_then(Value::as_str)
            {
                if !t.trim().is_empty() {
                    parts.push(t.trim());
                }
            }
        }
        parts.join("\n")
    } else {
        item.get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned()
    }
}

// ============================================================================
// Standard Agent-Server HTTP Read-Only + Media Range Query Router
// ============================================================================

#[derive(Clone)]
struct TraceApiState {
    trace_dir: PathBuf,
}

/// Standard `/skybridge/v1/trajectories` Axum router that any Agent Server built on
/// `sky-bridge-server-kit` can `.merge(...)` onto its gateway router in one line so remote
/// `sky-bridge` instances and the Menu Bar Trajectory Inspector can inspect & play back
/// trajectories over HTTP.
pub fn build_trace_api_router(trace_dir: PathBuf) -> Router {
    let state = TraceApiState {
        trace_dir: resolve_trace_root(&trace_dir),
    };
    Router::new()
        .route("/skybridge/v1/trajectories", get(api_list_trajectories))
        .route(
            "/skybridge/v1/trajectories/{folder}",
            get(api_get_trajectory).delete(api_delete_trajectory),
        )
        .route(
            "/skybridge/v1/trajectories/{folder}/files/{filename}",
            get(api_get_trajectory_file),
        )
        .with_state(state)
}

async fn api_list_trajectories(State(state): State<TraceApiState>) -> impl IntoResponse {
    let sessions = list_trajectories(&state.trace_dir);
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "schema_version": TRACE_SCHEMA_VERSION,
            "trace_dir": state.trace_dir.display().to_string(),
            "sessions": sessions,
        })),
    )
}

async fn api_get_trajectory(
    State(state): State<TraceApiState>,
    AxumPath(folder): AxumPath<String>,
) -> Response {
    match load_trajectory_detail(&state.trace_dir, &folder) {
        Ok(detail) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "schema_version": TRACE_SCHEMA_VERSION,
                "detail": detail,
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_delete_trajectory(
    State(state): State<TraceApiState>,
    AxumPath(folder): AxumPath<String>,
) -> Response {
    match delete_trajectory_session(&state.trace_dir, &folder) {
        Ok(()) => (StatusCode::OK, Json(json!({ "ok": true }))).into_response(),
        Err(err) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn api_get_trajectory_file(
    State(state): State<TraceApiState>,
    AxumPath((folder, filename)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let path = match resolve_trajectory_media_path(&state.trace_dir, &folder, &filename) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    serve_file_with_range(&path, &headers)
}

/// Serve a local trajectory media/data file with full HTTP `Range` (`206 Partial Content`) support.
pub fn serve_file_with_range(path: &Path, headers: &HeaderMap) -> Response {
    let Ok(mut file) = File::open(path) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "file not found" })),
        )
            .into_response();
    };
    let Ok(meta) = file.metadata() else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let total_len = meta.len();
    let content_type = media_content_type(path);

    if let Some(range_val) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some((start, end)) = parse_single_byte_range(range_val, total_len) {
            let chunk_len = (end - start + 1) as usize;
            let mut buf = vec![0u8; chunk_len];
            if file.seek(SeekFrom::Start(start)).is_ok() && file.read_exact(&mut buf).is_ok() {
                let mut resp = (StatusCode::PARTIAL_CONTENT, buf).into_response();
                let h = resp.headers_mut();
                h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
                h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                if let Ok(cr) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_len}")) {
                    h.insert(header::CONTENT_RANGE, cr);
                }
                return resp;
            }
        }
    }

    let mut buf = Vec::with_capacity(total_len.min(32 * 1024 * 1024) as usize);
    if file.read_to_end(&mut buf).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let mut resp = (StatusCode::OK, buf).into_response();
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    resp
}

fn media_content_type(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("mp4") => "video/mp4",
        Some("m4a") => "audio/mp4",
        Some("mjpeg") | Some("mjpg") => "video/x-motion-jpeg",
        Some("json") => "application/json; charset=utf-8",
        Some("jsonl") => "application/x-ndjson; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn parse_single_byte_range(header_val: &str, total_len: u64) -> Option<(u64, u64)> {
    if total_len == 0 {
        return None;
    }
    let spec = header_val.trim().strip_prefix("bytes=")?;
    let first = spec.split(',').next()?.trim();
    let (start_s, end_s) = first.split_once('-')?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.trim().parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix);
        return Some((start, total_len - 1));
    }
    let start: u64 = start_s.trim().parse().ok()?;
    if start >= total_len {
        return None;
    }
    let end = if end_s.trim().is_empty() {
        total_len - 1
    } else {
        end_s.trim().parse::<u64>().ok()?.min(total_len - 1)
    };
    if end < start {
        return None;
    }
    Some((start, end))
}

// ============================================================================
// Screen video encoder and helpers
// ============================================================================

enum VideoBackend {
    Unavailable,
    Ffmpeg {
        child: Child,
        stdin: Option<ChildStdin>,
        file_name: String,
    },
    MjpegPack {
        writer: BufWriter<File>,
        file_name: String,
    },
}

struct VideoStreamEncoder {
    fps: u32,
    next_frame_idx: u64,
    backend: VideoBackend,
}

impl VideoStreamEncoder {
    fn new(
        ffmpeg_bin: Option<&Path>,
        session_dir: &Path,
        stem: &str,
        fps: u32,
        initial_width: u32,
        initial_height: u32,
    ) -> Self {
        let mp4_name = format!("{stem}.mp4");
        let mp4_path = session_dir.join(&mp4_name);
        if let Some(bin) = ffmpeg_bin {
            let w_even = (initial_width.max(320) + 1) & !1;
            let h_even = (initial_height.max(180) + 1) & !1;
            let vf = format!(
                "scale={w_even}:{h_even}:force_original_aspect_ratio=decrease,pad={w_even}:{h_even}:(ow-iw)/2:(oh-ih)/2"
            );
            let fps_str = fps.max(1).to_string();
            let spawned = Command::new(bin)
                .args([
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-y",
                    "-f",
                    "image2pipe",
                    "-vcodec",
                    "mjpeg",
                    "-framerate",
                    &fps_str,
                    "-i",
                    "-",
                    "-vf",
                    &vf,
                    "-c:v",
                    "libx264",
                    "-preset",
                    "veryfast",
                    "-bf",
                    "0",
                    "-g",
                    "1",
                    "-crf",
                    "28",
                    "-pix_fmt",
                    "yuv420p",
                    "-movflags",
                    "+frag_keyframe+empty_moov+default_base_moof",
                ])
                .arg(&mp4_path)
                .kill_on_drop(true)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();

            if let Ok(mut child) = spawned {
                let stdin = child.stdin.take();
                return Self {
                    fps: fps.max(1),
                    next_frame_idx: 0,
                    backend: VideoBackend::Ffmpeg {
                        child,
                        stdin,
                        file_name: mp4_name,
                    },
                };
            }
        }

        let fallback_name = format!("{stem}.mjpeg");
        let fallback_path = session_dir.join(&fallback_name);
        let backend = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(fallback_path)
        {
            Ok(file) => VideoBackend::MjpegPack {
                writer: BufWriter::new(file),
                file_name: fallback_name,
            },
            Err(_) => {
                warn!("trace video unavailable; output incomplete");
                VideoBackend::Unavailable
            }
        };
        Self {
            fps: fps.max(1),
            next_frame_idx: 0,
            backend,
        }
    }

    async fn push_jpeg(&mut self, jpeg_bytes: &[u8]) -> Option<(u64, f64, String)> {
        let file_name = match &mut self.backend {
            VideoBackend::Ffmpeg {
                child,
                stdin,
                file_name,
            } => {
                let pipe = stdin.as_mut()?;
                let write = async {
                    pipe.write_all(jpeg_bytes).await?;
                    pipe.flush().await
                };
                if !matches!(timeout(ENCODER_WRITE_TIMEOUT, write).await, Ok(Ok(()))) {
                    // A cancelled write may have sent part of a JPEG. Never reuse the pipe.
                    drop(stdin.take());
                    terminate_encoder(child).await;
                    warn!("trace encoder write failed or timed out; video incomplete");
                    return None;
                }
                file_name.clone()
            }
            VideoBackend::MjpegPack { writer, file_name } => {
                if writer
                    .write_all(jpeg_bytes)
                    .and_then(|_| writer.flush())
                    .is_err()
                {
                    self.backend = VideoBackend::Unavailable;
                    warn!("trace video write failed; video incomplete");
                    return None;
                }
                file_name.clone()
            }
            VideoBackend::Unavailable => return None,
        };
        let idx = self.next_frame_idx;
        self.next_frame_idx += 1;
        Some((idx, round3(idx as f64 / self.fps as f64), file_name))
    }

    async fn close(&mut self) {
        match &mut self.backend {
            VideoBackend::Ffmpeg { child, stdin, .. } => {
                if stdin.take().is_none() {
                    return; // Already terminated after a failed write.
                }
                match timeout(ENCODER_EXIT_TIMEOUT, child.wait()).await {
                    Ok(Ok(status)) if status.success() => {}
                    Ok(Ok(_)) => warn!("trace encoder exited unsuccessfully; video incomplete"),
                    Ok(Err(_)) | Err(_) => {
                        terminate_encoder(child).await;
                        warn!("trace encoder close failed or timed out; video incomplete");
                    }
                }
            }
            VideoBackend::MjpegPack { writer, .. } => {
                if writer.flush().is_err() {
                    warn!("trace video flush failed; video incomplete");
                }
            }
            VideoBackend::Unavailable => {}
        }
    }
}

async fn terminate_encoder(child: &mut Child) {
    // Still wait if the child raced the kill and exited on its own.
    let _ = child.start_kill();
    if !matches!(timeout(ENCODER_REAP_TIMEOUT, child.wait()).await, Ok(Ok(_))) {
        warn!("could not confirm trace encoder exit; video incomplete");
    }
}

pub fn resolve_ffmpeg_bin() -> Option<PathBuf> {
    for candidate in [
        "/opt/homebrew/bin/ffmpeg",
        "/usr/local/bin/ffmpeg",
        "/usr/bin/ffmpeg",
    ] {
        let p = Path::new(candidate);
        if p.is_file() {
            return Some(p.to_path_buf());
        }
    }
    // Resolve PATH without launching a second, potentially stalled process.
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(if cfg!(windows) { "ffmpeg.exe" } else { "ffmpeg" }))
        .find(|path| path.is_file())
}

fn prune_old_trace_sessions(trace_root: &Path, keep_max: usize) {
    let Ok(entries) = fs::read_dir(trace_root) else {
        return;
    };
    let mut dirs: Vec<PathBuf> = entries
        .flatten()
        .filter_map(|e| {
            let p = e.path();
            if p.is_dir() && p.join("session_meta.json").is_file() {
                Some(p)
            } else {
                None
            }
        })
        .collect();
    if dirs.len() <= keep_max {
        return;
    }
    dirs.sort();
    let remove_count = dirs.len().saturating_sub(keep_max);
    for old_dir in dirs.into_iter().take(remove_count) {
        let _ = fs::remove_dir_all(old_dir);
    }
}

pub fn redact_all_secrets(input: &str, secrets: &[String]) -> String {
    let mut out = input.to_owned();
    for secret in secrets {
        if !secret.is_empty() && out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), "[REDACTED]");
        }
    }
    out
}

/// Pure-Rust JPEG SOF0/SOF1/SOF2 header parser extracting `(width, height)`.
pub fn parse_jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut i = 2usize;
    while i + 3 < bytes.len() {
        if bytes[i] != 0xFF {
            i += 1;
            continue;
        }
        while i < bytes.len() && bytes[i] == 0xFF {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let marker = bytes[i];
        i += 1;
        if matches!(marker, 0xD8 | 0xD9 | 0x01 | 0xD0..=0xD7) {
            continue;
        }
        if i + 1 >= bytes.len() {
            break;
        }
        let seg_len = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as usize;
        if seg_len < 2 || i + seg_len > bytes.len() {
            break;
        }
        if matches!(
            marker,
            0xC0 | 0xC1 | 0xC2 | 0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
        ) && seg_len >= 7
        {
            let h = u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]) as u32;
            let w = u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]) as u32;
            if w > 0 && h > 0 {
                return Some((w, h));
            }
        }
        i += seg_len;
    }
    None
}

pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn format_utc_compact(unix_ms: u64) -> String {
    let total_secs = (unix_ms / 1000) as i64;
    let millis = unix_ms % 1000;
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    let sec = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    format!("{year:04}{m:02}{d:02}_{hour:02}{min:02}{sec:02}_{millis:03}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn realtime_provider_trace_replaces_inline_screenshot() {
        let mut worker = TraceWorkerState::new("fixture".into(), PathBuf::new(), vec![]);
        let url = "data:image/jpeg;base64,YWJj";
        let reference = "video://cua_frames.mp4#frame=1";
        worker.cua_frame_cache.insert((fnv1a64(url.as_bytes()), url.len()), StoredVideoFrameRef {
            video_ref: reference.into(), frame_index: 1, video_time_sec: 0.0,
            capture_ntp_ms: None, width: 1, height: 1, jpeg_bytes: 3,
        });
        let mut body = serde_json::json!({"response":{"input":[{"content":[{
            "type":"input_image", "image_url":url
        }]}]}});
        worker.rewrite_image_urls_in_value(&mut body).await;
        assert_eq!(body["response"]["input"][0]["content"][0]["image_url"], reference);

        let mut block = json!({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/jpeg", "data": "YWJj"}
        });
        worker.rewrite_image_urls_in_value(&mut block).await;
        assert_eq!(block["source"]["url"], reference);
        assert!(!block.to_string().contains("YWJj"));
    }

    #[cfg(unix)]
    fn stalled_encoder() -> VideoStreamEncoder {
        // No shell or descendants: sleep holds the read end open but never reads.
        let mut child = Command::new("/bin/sleep")
            .arg("60")
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        VideoStreamEncoder {
            fps: CUA_VIDEO_FPS,
            next_frame_idx: 0,
            backend: VideoBackend::Ffmpeg {
                stdin: child.stdin.take(),
                child,
                file_name: "test.mp4".into(),
            },
        }
    }

    #[cfg(unix)]
    fn assert_killed_and_reaped(encoder: &mut VideoStreamEncoder) {
        use std::os::unix::process::ExitStatusExt;
        let VideoBackend::Ffmpeg { child, stdin, .. } = &mut encoder.backend else {
            panic!("expected child backend");
        };
        assert!(stdin.is_none());
        assert_eq!(child.id(), None, "worker must reap before returning");
        assert_eq!(child.try_wait().unwrap().unwrap().signal(), Some(9));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stalled_encoder_write_kills_and_reaps_without_recording_a_frame() {
        let mut encoder = stalled_encoder();
        let oversized = vec![0; 8 * 1024 * 1024];
        let frame = timeout(TRACE_CLOSE_TIMEOUT, encoder.push_jpeg(&oversized))
            .await
            .expect("blocked on encoder stdin");
        assert!(frame.is_none());
        assert_eq!(encoder.next_frame_idx, 0);
        assert_killed_and_reaped(&mut encoder);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stalled_encoder_close_kills_and_reaps_after_eof() {
        let mut encoder = stalled_encoder();
        timeout(TRACE_CLOSE_TIMEOUT, encoder.close())
            .await
            .expect("blocked waiting for encoder exit");
        assert_killed_and_reaped(&mut encoder);
    }

    #[tokio::test]
    async fn full_trace_queue_counts_drops_and_flushes_accepted_turns_in_order() {
        let dir = std::env::temp_dir().join(format!("trace_{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let (tracer, worker) = SessionTracer::new("test".into(), dir.clone(), vec![]);
        let producer = tracer.clone();
        // Leave the worker unpolled to simulate a stalled writer without timing races.
        for turn_index in 0..TRACE_QUEUE_CAPACITY + 2 {
            producer.record_cua_turn(CuaTurnTraceRecord {
                unix_ms: 0,
                task_id: 0,
                turn_index,
                subgoal: String::new(),
                is_verification: false,
                endpoint_url: String::new(),
                frame: TraceFrameInput {
                    width: 0,
                    height: 0,
                    capture_ntp_ms: None,
                    jpeg_bytes: vec![],
                },
                current_data_url: String::new(),
                request_body: Value::Null,
                status: String::new(),
                raw_response_content: String::new(),
                telemetry: None,
                client_execution_outcome: String::new(),
                peer_errors: vec![],
            });
        }
        assert_eq!(tracer.dropped_records(), 2);
        let task = tokio::spawn(worker);
        tracer.flush_and_close().await;
        let lines = fs::read_to_string(dir.join(CUA_TURNS_FILE_V2)).unwrap();
        let turns: Vec<_> = lines
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["turn_index"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(turns, (0..TRACE_QUEUE_CAPACITY as u64).collect::<Vec<_>>());
        task.await.unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_session_with_only_retried_requests_is_not_completed() {
        let root = std::env::temp_dir().join(format!("retried_{}", uuid::Uuid::new_v4().simple()));
        for (name, statuses) in [
            ("20261222_120000_000_a", &["retried: HTTP 503", "retried: HTTP 503"][..]),
            ("20261222_110000_000_b", &["retried: HTTP 503", "completed"][..]),
        ] {
            let dir = root.join(name);
            fs::create_dir_all(&dir).unwrap();
            fs::write(
                dir.join("session_meta.json"),
                json!({"schema_version": 2, "session_id": name}).to_string(),
            )
            .unwrap();
            let turns: Vec<_> = statuses
                .iter()
                .map(|status| json!({"response": {"status": status}}).to_string())
                .collect();
            fs::write(dir.join("cua_turns.jsonl"), turns.join("\n")).unwrap();
        }
        let mut list = list_trajectories(&root);
        list.sort_by(|a, b| a.session_id.cmp(&b.session_id));
        let statuses: Vec<_> = list.iter().map(|s| s.status.as_str()).collect();
        assert_eq!(statuses, ["completed", "interrupted"]);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn reads_both_v2_standard_and_v1_legacy_archives_and_serves_ranges() {
        let root = std::env::temp_dir().join(format!(
            "skydive_kit_trace_test_{}",
            uuid::Uuid::new_v4().simple()
        ));
        // v1 legacy session
        let v1_dir = root.join("20261216_214000_000_sess_v1");
        fs::create_dir_all(&v1_dir).unwrap();
        fs::write(
            v1_dir.join("session_meta.json"),
            serde_json::to_vec(&json!({
                "session_id": "sess_v1",
                "started_unix_ms": 1797428400000u64,
                "omni_model": "qwen3.8-omni-flash-realtime",
                "cua_model": "deepseek-v4.1-flash-1214"
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(
            v1_dir.join("deepseek_cua_turns.jsonl"),
            r#"{"unix_ms":1797428402000,"turn_index":1,"task_id":1,"subgoal":"Legacy Click","frame":{"frame_index":0,"video_time_sec":0.0,"width":1056,"height":612},"response":{"status":"completed","raw_content":"move100,100\nclick left"},"client_execution":{"outcome":"completed","peer_errors":[]}}"#,
        )
        .unwrap();

        // v2 standard session
        let v2_dir = root.join("20261217_120000_000_sess_v2");
        fs::create_dir_all(&v2_dir).unwrap();
        fs::write(
            v2_dir.join("session_meta.json"),
            serde_json::to_vec(&json!({
                "schema_version": 2,
                "session_id": "sess_v2",
                "source": "agent_server",
                "agent_name": "http://127.0.0.1:8765",
                "started_unix_ms": 1797480000000u64,
                "voice_model": "custom-voice",
                "cua_model": "custom-cua"
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(
            v2_dir.join(VOICE_EVENTS_FILE_V2),
            r#"{"unix_ms":1797480001000,"direction":"outbound","event":{"type":"bridge.user_text","text":"Open Safari"}}"#,
        )
        .unwrap();
        fs::write(v2_dir.join("cua_frames.mp4"), b"0123456789abcdef").unwrap();
        fs::write(v1_dir.join("omni_tts.m4a"), b"voice").unwrap();
        fs::write(v2_dir.join("voice_tts.m4a"), b"voice").unwrap();

        let list = list_trajectories(&root);
        assert_eq!(list.len(), 2);
        assert_eq!(trajectory_count(&root), list.len());
        assert_eq!(list[0].session_id, "sess_v2");
        assert_eq!(list[0].source, "agent_server");
        assert_eq!(list[0].headline, "Open Safari");
        assert_eq!(list[0].files.cua_video.as_deref(), Some("cua_frames.mp4"));
        assert_eq!(list[1].session_id, "sess_v1");
        assert_eq!(
            list[1].files.cua_turns_jsonl.as_deref(),
            Some("deepseek_cua_turns.jsonl")
        );
        assert_eq!(list[0].files.tts_audio.as_deref(), Some("voice_tts.m4a"));
        assert_eq!(list[1].files.tts_audio.as_deref(), Some("omni_tts.m4a"));

        let mut hdrs = HeaderMap::new();
        hdrs.insert(header::RANGE, HeaderValue::from_static("bytes=4-9"));
        let p = resolve_trajectory_media_path(&root, "20261217_120000_000_sess_v2", "cua_frames.mp4")
            .unwrap();
        let resp = serve_file_with_range(&p, &hdrs);
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers().get(header::CONTENT_RANGE).unwrap(),
            "bytes 4-9/16"
        );
        assert!(resolve_trajectory_media_path(&root, "../etc", "passwd").is_err());

        let _ = fs::remove_dir_all(&root);
    }
}
