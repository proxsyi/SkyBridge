use crate::profile_vault::{
    current_active_vault_profile, open_skydive_app, profile_key_for_mode,
    switch_vault_and_restart_skydive,
};
use crate::route_watchdog::{
    hosts_has_route_entry, RouteLeaseClient, LAUNCH_DAEMON_PLIST_PATH,
};
use crate::trajectories::{
    delete_trajectory_session, list_trajectories, load_trajectory_detail,
    resolve_trajectory_media_path, serve_file_with_range, TrajectorySummary,
};
use crate::upstream_router::{BridgeRoutingMode, DynamicUpstreamTarget};
use axum::extract::{Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sky_bridge_agent_server::{model_check, CodexModel, CodexModelSettings, CodexSettings};
use sky_bridge_protocol::webrtc_peer::{channel_capture_status, set_channel_capture};
use sky_bridge_protocol::RunningSplitProxy;
use sky_bridge_server_kit::{unix_now_ms, ResourceSample, ResourceSampler};
use std::collections::HashSet;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

pub const DEFAULT_ADMIN_ADDR: &str = "127.0.0.1:8766";

/// What kind of server a saved connection's URL was probed to be.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ConnectionKind {
    Codex,
    /// Speaks SkyBridge's own native protocol (the one the real Skydive app expects):
    /// answers `GET /healthz` the way our bundled agent server does.
    Native,
    /// Answers an OpenAI-style `GET /v1/models` (or a bare `/v1` base normalized to it).
    #[serde(rename = "openai-compatible", alias = "open-ai-compatible")]
    OpenAiCompatible,
    /// Neither probe succeeded, or detection has not run yet (e.g. a preset saved
    /// before this field existed).
    #[default]
    Unknown,
}

impl ConnectionKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Codex => "Codex",
            Self::Native => "Native",
            Self::OpenAiCompatible => "OpenAI-Compatible",
            Self::Unknown => "Unknown",
        }
    }
}

/// Probe the selected path. An arbitrary error page is not a model API.
pub async fn detect_connection_kind(client: &reqwest::Client, base_url: &str) -> ConnectionKind {
    if base_url == sky_bridge_agent_server::CODEX_LOCAL { return ConnectionKind::Codex; }
    if let Some(profile) = crate::profile_adapter::Profile::parse(base_url) {
        return if profile.verify().await.is_ok() {
            ConnectionKind::OpenAiCompatible
        } else {
            ConnectionKind::Unknown
        };
    }
    // Strip a trailing `/v1` so a base that already includes it (e.g. a gateway
    // mounted at `/p/haiku/v1`) doesn't end up probed at `.../v1/v1/models`.
    let base = base_url.trim_end_matches('/');
    let base = base.strip_suffix("/v1").unwrap_or(base);
    let probe = |path: &str| {
        client
            .get(format!("{base}{path}"))
            .timeout(Duration::from_millis(1500))
            .send()
    };
    if let Ok(resp) = probe("/healthz").await {
        if resp.status().is_success() {
            return ConnectionKind::Native;
        }
    }
    if let Ok(resp) = probe("/v1/models").await {
        let status = resp.status();
        // Even an auth-required response proves an OpenAI-style route exists there.
        if status.is_success() || matches!(status.as_u16(), 401 | 403) {
            return ConnectionKind::OpenAiCompatible;
        }
    }
    ConnectionKind::Unknown
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgentServerPreset {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub kind: ConnectionKind,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PersistedBridgeConfig {
    pub mode: BridgeRoutingMode,
    pub upstream_url: String,
    pub presets: Vec<AgentServerPreset>,
    /// Model settings for the native backend. Absent means its own defaults.
    #[serde(
        default,
        deserialize_with = "codex_settings_or_default",
        skip_serializing_if = "is_default_codex_settings"
    )]
    pub codex: CodexSettings,
}

/// Unusable model settings must not discard the saved mode, server and presets.
fn codex_settings_or_default<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<CodexSettings, D::Error> {
    let value = Value::deserialize(deserializer)?;
    Ok(serde_json::from_value::<CodexSettings>(value)
        .ok()
        .filter(CodexSettings::is_well_formed)
        .unwrap_or_default())
}

fn is_default_codex_settings(settings: &CodexSettings) -> bool {
    *settings == CodexSettings::default()
}

impl Default for PersistedBridgeConfig {
    fn default() -> Self {
        Self {
            mode: BridgeRoutingMode::Official,
            upstream_url: String::new(),
            presets: Vec::new(),
            codex: CodexSettings::default(),
        }
    }
}

impl PersistedBridgeConfig {
    async fn refresh_preset(&mut self, client: &reqwest::Client, url: &str, name: Option<String>) {
        let kind = detect_connection_kind(client, url).await;
        self.set_preset(url, name, kind);
    }

    fn set_preset(&mut self, url: &str, name: Option<String>, kind: ConnectionKind) {
        let label = name.filter(|s| !s.trim().is_empty());
        if let Some(preset) = self.presets.iter_mut().find(|p| p.url == url) {
            preset.kind = kind;
            if let Some(name) = label {
                preset.name = name;
            }
        } else {
            self.presets.push(AgentServerPreset {
                name: label.unwrap_or_else(|| url.to_owned()),
                url: url.to_owned(), kind,
            });
        }
    }

    pub fn load_or_default(path: &Path) -> Self {
        if let Ok(raw) = fs::read_to_string(path) {
            if let Ok(mut parsed) = serde_json::from_str::<Self>(&raw) {
                parsed.presets.retain(|p| {
                    let u = p.url.trim();
                    u.starts_with("http://")
                        || u.starts_with("https://")
                        || u == sky_bridge_agent_server::CODEX_LOCAL
                        || is_realtime_profile_url(u)
                });
                // Preserve socket targets for strict startup validation.
                if !parsed.upstream_url.starts_with("http://")
                    && !parsed.upstream_url.starts_with("https://")
                    && parsed.upstream_url != sky_bridge_agent_server::CODEX_LOCAL
                    && websocket_scheme(&parsed.upstream_url).is_none()
                {
                    parsed.upstream_url.clear();
                }
                return parsed;
            }
        }
        Self::default()
    }

    /// Replace the file atomically; on failure the previous file is left as it was.
    /// A symlinked file and its existing permissions are kept.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let bytes = serde_json::to_vec_pretty(self)?;
        let path = match fs::symlink_metadata(path) {
            Ok(_) => fs::canonicalize(path)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => path.to_path_buf(),
            Err(err) => return Err(err),
        };
        let permissions = fs::metadata(&path).ok().map(|meta| meta.permissions());
        replace_file(&path, &bytes, permissions)
    }
}

/// Write a private temporary file beside `path`, then rename it into place.
fn replace_file(path: &Path, bytes: &[u8], permissions: Option<fs::Permissions>) -> std::io::Result<()> {
    use std::io::Write;

    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let temp = path.with_file_name(format!(".{name}.{}.tmp", uuid::Uuid::new_v4().simple()));
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.write(true).create_new(true).open(&temp)?;
    let result = file
        .write_all(bytes)
        .and_then(|()| permissions.map_or(Ok(()), |permissions| file.set_permissions(permissions)))
        .and_then(|()| file.sync_all())
        .and_then(|()| fs::rename(&temp, path));
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

pub struct BridgeControlState {
    pub config_path: PathBuf,
    /// Held for a whole mode switch, including the vault. Taken before `persisted`.
    pub switching: Arc<Mutex<()>>,
    pub persisted: Mutex<PersistedBridgeConfig>,
    pub target: Arc<RwLock<DynamicUpstreamTarget>>,
    pub split_proxy: Option<Arc<RunningSplitProxy>>,
    pub socks_stats: Option<Arc<sky_bridge_protocol::Socks5Stats>>,
    pub route_lease: Arc<RouteLeaseClient>,
    pub app_support_dir: Option<PathBuf>,
    pub skydive_app_override: Option<PathBuf>,
    pub probe_client: reqwest::Client,
    pub trace_dir: PathBuf,
    pub resources: std::sync::Mutex<ResourceSampler>,
    /// Last on-demand model-capability check result, if one has ever been run.
    /// Never populated automatically by a status poll; only `handle_capabilities_check` sets it.
    pub capability_check: Mutex<Option<CapabilityCheckRecord>>,
}

/// Cached result of the last on-demand capability check for the configured custom
/// model. Built from the same `AgentServerConfig` a real session on that profile
/// would use, and checked with the same model check as the CLI.
#[derive(Clone, Debug, Serialize)]
pub struct CapabilityCheckRecord {
    pub checked_at_unix_ms: u64,
    pub model: String,
    pub upstream_url: String,
    pub passed: bool,
    pub report: String,
    pub capabilities: model_check::ProviderCapabilities,
    #[serde(skip)]
    generation: std::sync::Weak<crate::profile_adapter::Generation>,
    /// The native settings the check ran with. `None` on other backends.
    #[serde(skip)]
    codex: Option<CodexSettings>,
}

impl CapabilityCheckRecord {
    /// URL equality alone misses A -> B -> A, and native settings change without a switch.
    fn is_current(&self, target: &DynamicUpstreamTarget) -> bool {
        self.upstream_url == target.upstream_url
            && self.generation.ptr_eq(&Arc::downgrade(&target.generation))
            && self.codex == selected_codex(target)
    }
}

/// The selected native model and its controls. `None` on other backends, which ignore them.
fn selected_codex(target: &DynamicUpstreamTarget) -> Option<CodexSettings> {
    (target.upstream_url == sky_bridge_agent_server::CODEX_LOCAL)
        .then(|| target.codex.read().unwrap().active())
}

/// The configured custom model profile to check, or a plain reason there is none:
/// official passthrough (no model at all) or a generic custom upstream that isn't
/// a SkyBridge loopback model profile (no model name SkyBridge itself can check).
fn configured_capability_subject(
    mode: BridgeRoutingMode,
    upstream_url: &str,
) -> Result<crate::profile_adapter::Profile<'_>, &'static str> {
    if mode != BridgeRoutingMode::Custom {
        return Err("Official passthrough is active; there is no custom model to check.");
    }
    crate::profile_adapter::Profile::parse(upstream_url).ok_or(
        "The configured custom upstream is not a SkyBridge model profile; nothing to check.",
    )
}

#[derive(Debug, Deserialize)]
pub struct SwitchModeRequest {
    pub mode: BridgeRoutingMode,
    pub upstream_url: Option<String>,
    pub preset_name: Option<String>,
    pub relaunch_skydive: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct PresetMutationRequest {
    pub action: String, // "add" | "remove"
    pub name: Option<String>,
    pub url: String,
}

pub fn build_admin_router(state: Arc<BridgeControlState>) -> Router {
    Router::new()
        .route("/admin/v1/status", get(handle_status))
        .route("/admin/v1/resources", get(handle_resources))
        .route("/admin/v1/switch", post(handle_switch))
        .route("/admin/v1/presets", post(handle_presets))
        .route("/admin/v1/open-client", post(handle_open_skydive))
        .route(
            "/admin/v1/ai-checks",
            get(handle_get_ai_checks).post(handle_set_ai_check),
        )
        .route(
            "/admin/v1/channel-capture",
            get(handle_get_channel_capture).post(handle_set_channel_capture),
        )
        .route(
            "/admin/v1/codex-models",
            get(handle_get_codex_models).post(handle_set_codex_model),
        )
        .route("/admin/v1/capabilities", get(handle_capabilities_status))
        .route("/admin/v1/capabilities/check", post(handle_capabilities_check))
        .route("/admin/v1/trajectories", get(handle_list_trajectories))
        .route(
            "/admin/v1/trajectories/{folder}",
            get(handle_get_trajectory).delete(handle_delete_trajectory),
        )
        .route(
            "/admin/v1/trajectories/{folder}/files/{filename}",
            get(handle_get_trajectory_file),
        )
        .with_state(state.clone())
        .merge(profile_stop_router(state.target.clone()))
}

fn profile_stop_router(target: Arc<RwLock<DynamicUpstreamTarget>>) -> Router {
    Router::new().route("/admin/v1/profile-stop", post(handle_profile_stop)).with_state(target)
}

async fn handle_profile_stop(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    State(target): State<Arc<RwLock<DynamicUpstreamTarget>>>,
    headers: HeaderMap,
) -> StatusCode {
    if !peer.ip().is_loopback() || headers.contains_key(header::ORIGIN)
        || !headers.get("x-skybridge-stop").is_some_and(|value| value == "1")
    {
        return StatusCode::FORBIDDEN;
    }
    // Serialize with profile switches, not with slow health or settings requests.
    let current = target.read().unwrap();
    if configured_capability_subject(current.mode, current.upstream_url.trim()).is_err() {
        return StatusCode::CONFLICT;
    }
    current.generation.retire();
    // Session close is asynchronous. An admitted action may already be in flight.
    StatusCode::ACCEPTED
}

async fn probe_upstream_health(client: &reqwest::Client, url: &str) -> (bool, Option<f64>, Option<String>) {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return (false, None, Some("empty upstream URL".to_owned()));
    }
    let t0 = Instant::now();
    if trimmed == sky_bridge_agent_server::CODEX_LOCAL {
        match sky_bridge_agent_server::codex_usage_limited().await {
            Ok(true) => return (false, None, Some(sky_bridge_protocol::LIMIT_MESSAGE.to_owned())),
            Ok(false) => return (true, None, None),
            Err(_) => {} // Usage discovery is optional. Check login independently below.
        }
        // Status is polled by the menu. Do not launch a process per refresh.
        static CHECK: tokio::sync::Mutex<Option<(Instant, bool)>> = tokio::sync::Mutex::const_new(None);
        let mut check = CHECK.lock().await;
        let ok = match *check {
            Some((when, ok)) if when.elapsed() < Duration::from_secs(30) => ok,
            _ => {
                let ok = sky_bridge_agent_server::probe_codex().await.is_ok();
                *check = Some((Instant::now(), ok));
                ok
            }
        };
        let detail = if ok { "Signed in; usage status unavailable" }
            else { "Check Codex installation and ChatGPT sign-in" };
        return (ok, None, Some(detail.into()));
    }
    if let Some(profile) = crate::profile_adapter::Profile::parse(trimmed) {
        return match profile.verify().await {
            Ok(()) => (true, Some(round2(t0.elapsed().as_secs_f64() * 1000.0)), None),
            Err(err) => (false, None, Some(err.message().to_owned())),
        };
    }
    let base = trimmed
        .trim_end_matches('/')
        .trim_end_matches("/realtime/sd")
        .trim_end_matches("/v1/connect");
    let health_url = format!("{base}/healthz");
    match client.get(&health_url).timeout(Duration::from_millis(1_200)).send().await {
        Ok(resp) if resp.status().is_success() => {
            (true, Some(round2(t0.elapsed().as_secs_f64() * 1000.0)), None)
        }
        Ok(resp) => (
            false,
            Some(round2(t0.elapsed().as_secs_f64() * 1000.0)),
            Some(format!("HTTP {}", resp.status().as_u16())),
        ),
        Err(e) => (false, None, Some(e.to_string())),
    }
}

fn is_local_cert_trusted() -> bool {
    let Some(home) = std::env::var_os("HOME") else {
        return false;
    };
    let leaf = PathBuf::from(home).join(".local/share/sky-bridge-certs/chatgpt.com.pem");
    if !leaf.is_file() {
        return false;
    }
    std::process::Command::new("/usr/bin/security")
        .args(["verify-cert", "-c"])
        .arg(&leaf)
        .args(["-p", "ssl"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn is_boot_route_daemon_installed() -> bool {
    Path::new(LAUNCH_DAEMON_PLIST_PATH).is_file()
}

fn is_system_hosts_route_installed() -> bool {
    fs::read_to_string("/etc/hosts")
        .map(|s| hosts_has_route_entry(&s))
        .unwrap_or(false)
}

type Health = (bool, Option<f64>, Option<String>);

/// One in-flight probe per route generation. Dropping an HTTP request must not
/// cancel the probe or let its answer reach a replacement route.
#[derive(Default)]
pub(crate) struct StatusHealth(Mutex<Option<tokio::sync::watch::Receiver<Option<(Instant, Health)>>>>);

impl StatusHealth {
    async fn read(&self, client: &reqwest::Client, url: &str) -> Health {
        let mut slot = self.0.lock().await;
        let refresh = slot.as_ref().is_none_or(|rx| rx.has_changed().is_err());
        let mut previous = None;
        if let Some(rx) = slot.as_ref() {
            if let Some((at, value)) = rx.borrow().as_ref() {
                if at.elapsed() < Duration::from_secs(1) { return value.clone(); }
                if at.elapsed() < Duration::from_secs(5) { previous = Some((*at, value.clone())); }
            }
        }
        if refresh {
            let (tx, rx) = tokio::sync::watch::channel(previous);
            *slot = Some(rx);
            let client = client.clone();
            let url = url.to_owned();
            tokio::spawn(async move {
                let value = probe_upstream_health(&client, &url).await;
                tx.send_replace(Some((Instant::now(), value)));
            });
        }
        let mut rx = slot.as_ref().unwrap().clone();
        drop(slot);
        let _ = tokio::time::timeout(Duration::from_millis(150), rx.wait_for(|sample| {
            sample.as_ref().is_some_and(|(at, _)| at.elapsed() < Duration::from_secs(1))
        })).await;
        let current = rx.borrow().clone();
        current.filter(|(at, _)| at.elapsed() < Duration::from_secs(5)).map(|(_, value)| value)
            .unwrap_or_else(|| (false, None, Some("Checking provider…".into())))
    }
}

async fn handle_status(State(state): State<Arc<BridgeControlState>>) -> impl IntoResponse {
    let (mode, upstream_url, retired, generation) = {
        let g = state.target.read().unwrap();
        (g.mode, g.upstream_url.clone(), g.generation.retired(), g.generation.clone())
    };
    let profile = configured_capability_subject(mode, upstream_url.trim()).ok();
    let profile_stopped = profile.as_ref().map(|_| retired);
    let guardian_profile = profile.map(|profile| match profile.guardian_target() {
        Ok(None) => "off",
        Ok(Some(_)) => "configured",
        Err(_) => "invalid",
    });
    let (healthy, rtt_ms, err_msg) = if mode == BridgeRoutingMode::Custom {
        generation.health.read(&state.probe_client, &upstream_url).await
    } else {
        (true, None, None)
    };

    let presets = {
        let mut cfg = state.persisted.lock().await;
        if healthy && mode == BridgeRoutingMode::Custom && cfg.upstream_url == upstream_url
            && crate::profile_adapter::Profile::parse(&upstream_url).is_some()
        {
            if let Some(p) = cfg.presets.iter_mut().find(|p| p.url == upstream_url) {
                let kind = if upstream_url == sky_bridge_agent_server::CODEX_LOCAL {
                    ConnectionKind::Codex
                } else { ConnectionKind::OpenAiCompatible };
                if p.kind != kind {
                    p.kind = kind;
                    if let Err(err) = cfg.save(&state.config_path) {
                        warn!(kind = ?err.kind(), "could not save refreshed connection kind");
                    }
                }
            }
        }
        cfg.presets.clone()
    };
    let vault_profile = state
        .app_support_dir
        .as_deref()
        .map(current_active_vault_profile)
        .unwrap_or_else(|| "disabled".to_owned());

    let (intercepted, passthrough) = state
        .split_proxy
        .as_ref()
        .map(|p| {
            (
                p.stats.intercepted_connections.load(Ordering::Relaxed),
                p.stats.passthrough_connections.load(Ordering::Relaxed),
            )
        })
        .unwrap_or((0, 0));

    let scheme = if upstream_url == sky_bridge_agent_server::CODEX_LOCAL {
        "codex"
    } else if upstream_url.starts_with("https://") {
        "https"
    } else {
        websocket_scheme(&upstream_url).unwrap_or("http")
    };

    let trace_dir = state.trace_dir.display().to_string();
    let root = state.trace_dir.clone();
    let trajectory_count = tokio::task::spawn_blocking(move || {
        sky_bridge_server_kit::trace::trajectory_count(&root)
    })
    .await
    .ok();
    let compatibility = state.route_lease.watchdog_compatibility().await;
    let route_watchdog_ready = compatibility == Some(true);
    // A hosts entry alone can survive a failed PF load or a watchdog restart.
    let system_route_installed =
        route_watchdog_ready && state.route_lease.is_lease_held() && is_system_hosts_route_installed();
    let route_error = if mode == BridgeRoutingMode::Custom && !system_route_installed {
        state.route_lease.last_error()
    } else {
        None
    };

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "mode": mode,
            "upstream_url": upstream_url,
            "upstream_scheme": scheme,
            "profile_stopped": profile_stopped,
            "guardian_profile": guardian_profile,
            "upstream_healthy": healthy,
            "upstream_rtt_ms": rtt_ms,
            "upstream_error": err_msg,
            "presets": presets,
            "active_vault_profile": vault_profile,
            "system_route_installed": system_route_installed,
            "route_error": route_error,
            "route_watchdog_ready": route_watchdog_ready,
            "watchdog_update_required": compatibility == Some(false),
            "cert_trusted": is_local_cert_trusted(),
            "boot_route_daemon_installed": is_boot_route_daemon_installed(),
            "intercepted_connections": intercepted,
            "passthrough_connections": passthrough,
            "trace_dir": trace_dir,
            "trajectory_count": trajectory_count,
        })),
    )
}

#[derive(Serialize)]
struct ResourcesResponse {
    gateway_bytes_received: u64,
    gateway_bytes_sent: u64,
    ok: bool,
    unix_ms: u64,
    #[serde(flatten)]
    sample: Option<ResourceSample>,
}

/// CPU and memory of this process. CPU percent covers the time since the previous request.
async fn handle_resources(State(state): State<Arc<BridgeControlState>>) -> impl IntoResponse {
    let sample = state.resources.lock().unwrap().sample();
    let mut gateway_bytes_received = 0;
    let mut gateway_bytes_sent = 0;
    for gateway in [
        state.split_proxy.as_ref().map(|proxy| &proxy.stats.gateway),
        state.socks_stats.as_ref().map(|stats| &stats.gateway),
    ].into_iter().flatten() {
        gateway_bytes_received += gateway.received.load(Ordering::Relaxed);
        gateway_bytes_sent += gateway.sent.load(Ordering::Relaxed);
    }
    Json(ResourcesResponse {
        gateway_bytes_received,
        gateway_bytes_sent,
        ok: true,
        unix_ms: unix_now_ms(),
        sample,
    })
}

async fn handle_switch(
    State(state): State<Arc<BridgeControlState>>,
    Json(req): Json<SwitchModeRequest>,
) -> Response {
    // Until the commit below, a dropped request changes nothing and frees any reserved route.
    let switching = Arc::clone(&state.switching).lock_owned().await;
    let mut cfg = state.persisted.lock().await;
    let entering_custom =
        cfg.mode == BridgeRoutingMode::Official && req.mode == BridgeRoutingMode::Custom;
    // Reject before probing a new endpoint, saving it, or changing the active vault.
    if entering_custom && !state.route_lease.probe_watchdog_ready().await {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "ok": false, "error": "Route Watchdog is not ready for Custom mode" })),
        )
            .into_response();
    }
    let mut next = cfg.clone();
    if let Some(raw_url) = req.upstream_url.as_deref() {
        let clean = normalize_upstream_url(raw_url);
        if clean.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": "upstream_url must start with http:// or https://, or be ws://127.0.0.1:PORT/p/MODEL/v1/realtime" })),
            )
                .into_response();
        }
        next.upstream_url = clean;
    }
    // Refuse a profile whose key is missing or unusable before saving or routing anything.
    // One that is merely offline can still be selected.
    let mut profile_kind = None;
    if next.upstream_url == sky_bridge_agent_server::CODEX_LOCAL {
        profile_kind = Some(ConnectionKind::Codex);
    } else if let Ok(profile) = configured_capability_subject(req.mode, next.upstream_url.trim()) {
        profile_kind = Some(match profile.verify().await {
            Ok(()) => ConnectionKind::OpenAiCompatible,
            Err(err) => match err.key_status() {
                Some(status) => return settings_error(status, err.message()),
                None => ConnectionKind::Unknown,
            },
        });
    }
    if req.upstream_url.is_some() {
        let url = next.upstream_url.clone();
        let name = req.preset_name.clone();
        match profile_kind {
            // Already probed above.
            Some(kind) => next.set_preset(&url, name, kind),
            None => next.refresh_preset(&state.probe_client, &url, name).await,
        }
    }
    if req.mode == BridgeRoutingMode::Custom && next.upstream_url.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Custom mode requires a server URL" })),
        )
            .into_response();
    }
    next.mode = req.mode;
    let effective_url = next.upstream_url.clone();
    if req.mode == BridgeRoutingMode::Custom && effective_url == sky_bridge_agent_server::CODEX_LOCAL {
        let ready = tokio::time::timeout(Duration::from_secs(4), sky_bridge_agent_server::probe_codex()).await;
        if !matches!(ready, Ok(Ok(()))) || std::env::var_os("SKY_BRIDGE_GUARDIAN_PROFILE_URL").is_some() {
            return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"ok": false,
                "error": "Check Codex installation, ChatGPT sign-in and Guardian settings"}))).into_response();
        }
    }

    // A ready Watchdog can still refuse, so confirm the route before changing anything.
    let reservation = if entering_custom {
        match state.route_lease.reserve().await {
            Ok(reservation) => Some(reservation),
            Err(_) => {
                warn!("Custom route was not activated; staying in Official mode");
                return (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "ok": false,
                        "error": "Route Watchdog could not activate Custom mode",
                    })),
                )
                    .into_response();
            }
        }
    } else {
        None
    };
    if let Err(err) = next.save(&state.config_path) {
        warn!(kind = ?err.kind(), "could not save bridge settings; mode unchanged");
        if let Some(reservation) = reservation {
            reservation.release().await;
        }
        return settings_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Bridge settings could not be saved. The mode was not changed.",
        );
    }

    // Commit: no await from the save above until the rest is running in its own task.
    *cfg = next;
    drop(cfg);

    // 1. Hot-flip dynamic upstream target and L4 split-proxy interception flag (`0 sudo`!)
    {
        let mut g = state.target.write().unwrap();
        g.switch(req.mode, effective_url.clone());
    }
    if let Some(proxy) = state.split_proxy.as_ref() {
        proxy.set_intercept_enabled(req.mode == BridgeRoutingMode::Custom);
    }

    let route_confirmed = reservation.is_some();
    if let Some(reservation) = reservation {
        state.route_lease.adopt(reservation);
    }

    // A client disconnect must not leave the route or vault behind the committed mode.
    let finish = tokio::spawn(async move {
        let _switching = switching;
        finish_switch(&state, &req, effective_url, route_confirmed).await
    });
    match finish.await {
        Ok(response) => response,
        Err(err) => {
            warn!(%err, "mode switch did not finish");
            settings_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The mode changed, but the switch did not finish.",
            )
        }
    }
}

/// Bring the route and vault in line with a mode that has already been committed.
async fn finish_switch(
    state: &BridgeControlState,
    req: &SwitchModeRequest,
    effective_url: String,
    route_confirmed: bool,
) -> Response {
    // 1b. Synchronize on-demand `/etc/hosts` + `pf` route with the root Route Watchdog daemon
    //     (active ONLY in Custom mode while sky-bridge holds an open Unix socket lease;
    //      immediately removed on Official mode, exit, or crash — zero `sudo` prompts!).
    //     Entering Custom from Official has already confirmed and handed over its lease.
    if !route_confirmed {
        let route_synced = state
            .route_lease
            .set_active(req.mode == BridgeRoutingMode::Custom)
            .await;
        if req.mode == BridgeRoutingMode::Custom && !route_synced {
            debug_or_warn_route_not_synced(&state.route_lease).await;
        }
    }

    // 2. Atomically switch `Tasks` SQLite profile vault (`Tasks.vault/official` <-> `Tasks.vault/custom_<hash>`)
    //    and gracefully restart `Skydive.app` if requested!
    let profile_key = profile_key_for_mode(req.mode == BridgeRoutingMode::Official, &effective_url);
    let mut vault_warning: Option<String> = None;
    if let Some(support_dir) = state.app_support_dir.as_deref() {
        let relaunch = req.relaunch_skydive.unwrap_or(true);
        if let Err(err) = switch_vault_and_restart_skydive(
            support_dir,
            &profile_key,
            state.skydive_app_override.as_deref(),
            relaunch,
        )
        .await
        {
            warn!(%err, "vault switch warning");
            vault_warning = Some(err.to_string());
        }
    }

    info!(
        mode = req.mode.as_str(),
        upstream_url = %effective_url,
        vault_profile = %profile_key,
        "switched Skydive Bridge routing mode"
    );

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "mode": req.mode,
            "upstream_url": effective_url,
            "active_vault_profile": profile_key,
            "warning": vault_warning,
        })),
    )
        .into_response()
}

async fn debug_or_warn_route_not_synced(route_lease: &RouteLeaseClient) {
    if route_lease.probe_watchdog_ready().await {
        warn!("Route Watchdog is reachable but failed to confirm Custom route activation within 1.5s");
    } else {
        info!("Route Watchdog daemon not installed yet; custom route will auto-activate after bootstrap");
    }
}

async fn handle_presets(
    State(state): State<Arc<BridgeControlState>>,
    Json(req): Json<PresetMutationRequest>,
) -> impl IntoResponse {
    let mut cfg = state.persisted.lock().await;
    let clean_url = normalize_upstream_url(&req.url);
    match req.action.as_str() {
        "remove" => {
            cfg.presets.retain(|p| p.url != req.url.trim() && p.url != clean_url);
        }
        _ => {
            if !clean_url.is_empty() {
                cfg.refresh_preset(&state.probe_client, &clean_url, req.name).await;
            }
        }
    }
    if let Err(err) = cfg.save(&state.config_path) {
        warn!(kind = ?err.kind(), "could not save connection presets");
    }
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "presets": cfg.presets,
        })),
    )
}

/// Saved AI check preferences. These record what the user asked for, nothing more:
/// they do not show that a model is installed or that a check is running, and no
/// routing, Guardian or permission code reads them.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AiCheckPreferences {
    decision: bool,
    guardian: bool,
    verifier: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AiCheckUpdate {
    role: String,
    enabled: bool,
}

/// Serde also accepts arrays for structs, so require an object explicitly.
fn parse_json_object<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return None;
    }
    serde_json::from_slice(bytes).ok()
}

/// Accept a settings change only from a local, non-browser JSON request.
fn parse_local_update<T: serde::de::DeserializeOwned>(
    peer: SocketAddr,
    headers: &HeaderMap,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
    invalid: &'static str,
) -> Result<T, (StatusCode, &'static str)> {
    if !peer.ip().is_loopback() || headers.contains_key(header::ORIGIN) {
        return Err((StatusCode::FORBIDDEN, "Local app requests only."));
    }
    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Content-Type must be application/json.",
        ));
    }
    body.ok()
        .and_then(|bytes| parse_json_object(&bytes))
        .ok_or((StatusCode::BAD_REQUEST, invalid))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChannelCaptureUpdate {
    recording: bool,
}

async fn handle_get_channel_capture(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if !peer.ip().is_loopback() || headers.contains_key(header::ORIGIN) {
        return settings_error(StatusCode::FORBIDDEN, "Local app requests only.");
    }
    Json(channel_capture_status()).into_response()
}

/// The directory can only be set at launch, so a request can never choose where files go.
async fn handle_set_channel_capture(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let update: ChannelCaptureUpdate =
        match parse_local_update(peer, &headers, body, "Invalid capture request.") {
            Ok(update) => update,
            Err((status, message)) => return settings_error(status, message),
        };
    if update.recording && !channel_capture_status().available {
        return settings_error(StatusCode::CONFLICT, "No capture directory was set at launch.");
    }
    set_channel_capture(update.recording);
    Json(channel_capture_status()).into_response()
}

impl AiCheckPreferences {
    fn path(config_path: &Path) -> PathBuf {
        config_path.with_file_name("ai-checks.json")
    }

    /// Only a missing file means "all off". Anything unreadable is an error, so a
    /// later update cannot overwrite it with defaults.
    fn load(path: &Path) -> std::io::Result<Self> {
        match fs::read(path) {
            Ok(bytes) => parse_json_object(&bytes)
                .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::InvalidData)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(err),
        }
    }

    /// Replace the file atomically; on failure the previous file is left as it was.
    fn save(&self, path: &Path) -> std::io::Result<()> {
        replace_file(path, &serde_json::to_vec_pretty(self)?, None)
    }
}

fn settings_error(status: StatusCode, message: &'static str) -> Response {
    (status, Json(json!({ "ok": false, "error": message }))).into_response()
}

async fn handle_get_ai_checks(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    State(state): State<Arc<BridgeControlState>>,
    headers: HeaderMap,
) -> Response {
    if !peer.ip().is_loopback() || headers.contains_key(header::ORIGIN) {
        return settings_error(StatusCode::FORBIDDEN, "Local app requests only.");
    }
    let _guard = state.persisted.lock().await;
    match AiCheckPreferences::load(&AiCheckPreferences::path(&state.config_path)) {
        Ok(preferences) => Json(preferences).into_response(),
        Err(err) => {
            warn!(kind = ?err.kind(), "could not read AI check preferences");
            settings_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "AI check preferences could not be read.",
            )
        }
    }
}

async fn handle_set_ai_check(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    State(state): State<Arc<BridgeControlState>>,
    headers: HeaderMap,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let update: AiCheckUpdate =
        match parse_local_update(peer, &headers, body, "Invalid AI check request.") {
            Ok(update) => update,
            Err((status, message)) => return settings_error(status, message),
        };

    // The config lock covers the whole read, change and write.
    let _guard = state.persisted.lock().await;
    let path = AiCheckPreferences::path(&state.config_path);
    let mut preferences = match AiCheckPreferences::load(&path) {
        Ok(preferences) => preferences,
        Err(err) => {
            warn!(kind = ?err.kind(), "could not read AI check preferences");
            return settings_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "AI check preferences could not be read.",
            );
        }
    };
    // Preserve the legacy fields on disk and in responses for older clients.
    if update.role != "guardian" {
        return settings_error(StatusCode::BAD_REQUEST, "Invalid AI check request.");
    }
    preferences.guardian = update.enabled;
    if let Err(err) = preferences.save(&path) {
        warn!(kind = ?err.kind(), "could not save AI check preferences");
        return settings_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "AI check preferences could not be saved.",
        );
    }
    Json(preferences).into_response()
}

/// The native model list. Each fetch starts a process, so concurrent requests share one.
async fn codex_catalog(max_age: Duration) -> Option<Vec<CodexModel>> {
    static CATALOG: Mutex<Option<(Instant, Vec<CodexModel>)>> = Mutex::const_new(None);
    let mut catalog = CATALOG.lock().await;
    if let Some((_, models)) = catalog.as_ref().filter(|(when, _)| when.elapsed() < max_age) {
        return Some(models.clone());
    }
    match sky_bridge_agent_server::codex_models().await {
        Ok(models) => {
            *catalog = Some((Instant::now(), models.clone()));
            Some(models)
        }
        Err(_) => {
            warn!("could not list native models");
            None
        }
    }
}

const CODEX_LIST_FAILED: &str = "Could not list models. Check the Codex installation and ChatGPT sign-in.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexModelUpdate {
    /// `null` restores the bridge default.
    model: Option<String>,
    /// Absent restores what was last chosen for this model.
    controls: Option<CodexModelSettings>,
}

/// A failed listing still returns the saved settings, so the default stays selectable.
async fn handle_get_codex_models(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    State(state): State<Arc<BridgeControlState>>,
    headers: HeaderMap,
) -> Response {
    if !peer.ip().is_loopback() || headers.contains_key(header::ORIGIN) {
        return settings_error(StatusCode::FORBIDDEN, "Local app requests only.");
    }
    let models = codex_catalog(Duration::from_secs(30)).await;
    let error = models.is_none().then_some(CODEX_LIST_FAILED);
    let settings = state.persisted.lock().await.codex.clone();
    Json(json!({
        "ok": error.is_none(),
        "models": models.unwrap_or_default(),
        "settings": settings,
        "error": error,
    }))
    .into_response()
}

async fn handle_set_codex_model(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    State(state): State<Arc<BridgeControlState>>,
    headers: HeaderMap,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let update: CodexModelUpdate =
        match parse_local_update(peer, &headers, body, "Invalid model request.") {
            Ok(update) => update,
            Err((status, message)) => return settings_error(status, message),
        };
    // List before locking the settings. Returning to the default needs no list.
    let models = if update.model.is_none() {
        Vec::new()
    } else {
        match codex_catalog(Duration::from_secs(300)).await {
            Some(models) => models,
            None => return settings_error(StatusCode::SERVICE_UNAVAILABLE, CODEX_LIST_FAILED),
        }
    };
    let mut cfg = state.persisted.lock().await;
    let mut next = cfg.clone();
    if let Err(message) = next.codex.choose(&models, update.model, update.controls) {
        return settings_error(StatusCode::BAD_REQUEST, message);
    }
    if let Err(err) = next.save(&state.config_path) {
        warn!(kind = ?err.kind(), "could not save native model settings");
        return settings_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Model settings could not be saved.",
        );
    }
    *cfg = next;
    // Running sessions read this at their next turn.
    let live = state.target.read().unwrap().codex.clone();
    *live.write().unwrap() = cfg.codex.clone();
    Json(json!({ "ok": true, "settings": cfg.codex })).into_response()
}

/// Status poll: whether a capability check could be run right now (and for which
/// model), plus the last cached result. Never runs a check itself — no network cost.
async fn handle_capabilities_status(
    State(state): State<Arc<BridgeControlState>>,
) -> impl IntoResponse {
    // Snapshot cache and route together.
    let cache = state.capability_check.lock().await;
    let target = state.target.read().unwrap();
    let codex = selected_codex(&target);
    let subject = configured_capability_subject(target.mode, &target.upstream_url);
    let (model, reason, configured) = match subject {
        Ok(profile) => match profile.agent_config(None, None) {
            Ok(cfg) => (
                Some(codex.as_ref().map_or(cfg.cua_model.as_str(), |c| c.model_id()).to_owned()),
                None,
                Some(model_check::ProviderCapabilities::for_config(&cfg)),
            ),
            Err(err) => (None, Some(err.to_string()), None),
        },
        Err(reason) => (None, Some(reason.to_owned()), None),
    };
    let last_check = cache.as_ref().filter(|record| {
        model.as_ref() == Some(&record.model) && record.is_current(&target)
    });
    let capabilities = last_check.map(|record| record.capabilities).or(configured);
    Json(json!({
        "ok": true,
        "available": model.is_some(),
        "capabilities": capabilities,
        "model": model,
        "reason": reason,
        "last_check": last_check,
    }))
}

/// Explicit on-demand trigger: builds the same `AgentServerConfig` a real session on
/// the configured model profile would use, then checks it with the existing
/// `model_check::check_model_with_capabilities`. Fails closed with a clear
/// reason for official passthrough or a custom upstream with no known model.
async fn handle_capabilities_check(State(state): State<Arc<BridgeControlState>>) -> Response {
    let (mode, upstream_url, generation, codex) = {
        let g = state.target.read().unwrap();
        (g.mode, g.upstream_url.clone(), g.generation.clone(), selected_codex(&g))
    };
    let profile = match configured_capability_subject(mode, &upstream_url) {
        Ok(profile) => profile,
        Err(reason) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "ok": false, "error": reason })),
            )
                .into_response();
        }
    };
    let config = match profile.agent_config(None, None).and_then(|cfg| {
        cfg.validate()?;
        Ok(cfg)
    }) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    let model = codex.as_ref().map_or(config.cua_model.as_str(), |c| c.model_id()).to_owned();
    let settings = codex.clone().unwrap_or_default();
    let check = match model_check::check_model_with_capabilities(&config, settings).await {
        Ok(result) => result,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": err.to_string() })),
            )
                .into_response();
        }
    };
    let record = CapabilityCheckRecord {
        checked_at_unix_ms: unix_now_ms(),
        model,
        upstream_url,
        passed: check.passed,
        report: check.report,
        capabilities: check.capabilities,
        generation: Arc::downgrade(&generation),
        codex,
    };
    let mut cache = state.capability_check.lock().await;
    let target = state.target.read().unwrap();
    if !record.is_current(&target) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "ok": false, "error": "Profile changed during the model check." })),
        )
            .into_response();
    }
    *cache = Some(record.clone());
    (StatusCode::OK, Json(json!({ "ok": true, "result": record }))).into_response()
}

fn remote_http_trace_base(state: &BridgeControlState) -> Option<String> {
    let (mode, url) = {
        let g = state.target.read().unwrap();
        (g.mode, g.upstream_url.clone())
    };
    if mode != BridgeRoutingMode::Custom {
        return None;
    }
    let trimmed = url.trim().trim_end_matches('/');
    if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
        return None;
    }
    let base = trimmed
        .strip_suffix("/realtime/sd")
        .or_else(|| trimmed.strip_suffix("/v1/connect"))
        .unwrap_or(trimmed)
        .trim_end_matches('/');
    Some(format!("{base}/skybridge/v1/trajectories"))
}

async fn handle_open_skydive(State(state): State<Arc<BridgeControlState>>) -> Response {
    match open_skydive_app(state.skydive_app_override.as_deref()) {
        Ok(bundle) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "app_path": bundle.display().to_string(),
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

async fn handle_list_trajectories(
    State(state): State<Arc<BridgeControlState>>,
) -> impl IntoResponse {
    let local_sessions = list_trajectories(&state.trace_dir);
    let mut seen: HashSet<String> = HashSet::new();
    let mut merged: Vec<TrajectorySummary> = Vec::new();
    let mut remote_trace_available = false;

    if let Some(remote_base) = remote_http_trace_base(&state) {
        if let Ok(resp) = state
            .probe_client
            .get(&remote_base)
            .timeout(Duration::from_millis(1_800))
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(body) = resp.json::<Value>().await {
                    if let Some(arr) = body.get("sessions").and_then(Value::as_array) {
                        remote_trace_available = true;
                        for item in arr {
                            if let Ok(mut summary) =
                                serde_json::from_value::<TrajectorySummary>(item.clone())
                            {
                                let exists_locally = state
                                    .trace_dir
                                    .join(&summary.folder_name)
                                    .join("session_meta.json")
                                    .is_file();
                                if !exists_locally {
                                    summary.source = "remote_agent".to_owned();
                                }
                                if seen.insert(summary.folder_name.clone()) {
                                    merged.push(summary);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    for mut local in local_sessions {
        if seen.insert(local.folder_name.clone()) {
            if local.source.is_empty() {
                local.source = "local_cache".to_owned();
            }
            merged.push(local);
        }
    }

    merged.sort_by(|a, b| {
        b.started_unix_ms
            .cmp(&a.started_unix_ms)
            .then_with(|| b.folder_name.cmp(&a.folder_name))
    });

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "trace_dir": state.trace_dir.display().to_string(),
            "remote_trace_available": remote_trace_available,
            "sessions": merged,
        })),
    )
}

async fn handle_get_trajectory(
    State(state): State<Arc<BridgeControlState>>,
    AxumPath(folder): AxumPath<String>,
) -> Response {
    if let Ok(detail) = load_trajectory_detail(&state.trace_dir, &folder) {
        return (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "detail": detail,
            })),
        )
            .into_response();
    }

    if let Some(remote_base) = remote_http_trace_base(&state) {
        let url = format!("{remote_base}/{folder}");
        if let Ok(resp) = state
            .probe_client
            .get(&url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(mut body) = resp.json::<Value>().await {
                    if let Some(summary) = body.pointer_mut("/detail/summary") {
                        if let Some(obj) = summary.as_object_mut() {
                            obj.insert("source".to_owned(), Value::String("remote_agent".to_owned()));
                        }
                    }
                    return (StatusCode::OK, Json(body)).into_response();
                }
            }
        }
    }

    (
        StatusCode::NOT_FOUND,
        Json(json!({ "ok": false, "error": format!("trajectory session not found: {folder}") })),
    )
        .into_response()
}

async fn handle_get_trajectory_file(
    State(state): State<Arc<BridgeControlState>>,
    AxumPath((folder, filename)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if let Ok(local_path) = resolve_trajectory_media_path(&state.trace_dir, &folder, &filename) {
        return serve_file_with_range(&local_path, &headers);
    }

    if let Some(remote_base) = remote_http_trace_base(&state) {
        let url = format!("{remote_base}/{folder}/files/{filename}");
        let mut req = state.probe_client.get(&url).timeout(Duration::from_secs(30));
        if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            req = req.header(header::RANGE, range);
        }
        if let Ok(resp) = req.send().await {
            let status = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::BAD_GATEWAY);
            let content_type = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_owned();
            let content_range = resp
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            let accept_ranges = resp
                .headers()
                .get(header::ACCEPT_RANGES)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            if let Ok(bytes) = resp.bytes().await {
                let mut out = (status, bytes).into_response();
                if let Ok(hv) = HeaderValue::from_str(&content_type) {
                    out.headers_mut().insert(header::CONTENT_TYPE, hv);
                }
                if let Some(cr) = content_range.and_then(|s| HeaderValue::from_str(&s).ok()) {
                    out.headers_mut().insert(header::CONTENT_RANGE, cr);
                }
                if let Some(ar) = accept_ranges.and_then(|s| HeaderValue::from_str(&s).ok()) {
                    out.headers_mut().insert(header::ACCEPT_RANGES, ar);
                }
                return out;
            }
        }
    }

    (
        StatusCode::NOT_FOUND,
        Json(json!({ "ok": false, "error": format!("trajectory file not found: {folder}/{filename}") })),
    )
        .into_response()
}

async fn handle_delete_trajectory(
    State(state): State<Arc<BridgeControlState>>,
    AxumPath(folder): AxumPath<String>,
) -> Response {
    let local_ok = delete_trajectory_session(&state.trace_dir, &folder).is_ok();
    let mut remote_ok = false;

    if let Some(remote_base) = remote_http_trace_base(&state) {
        let url = format!("{remote_base}/{folder}");
        if let Ok(resp) = state
            .probe_client
            .delete(&url)
            .timeout(Duration::from_secs(3))
            .send()
            .await
        {
            remote_ok = resp.status().is_success();
        }
    }

    if local_ok || remote_ok {
        (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
    } else {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": format!("failed deleting trajectory session: {folder}") })),
        )
            .into_response()
    }
}

pub(crate) fn websocket_scheme(url: &str) -> Option<&'static str> {
    let (scheme, _) = url.trim().split_once(':')?;
    ["ws", "wss"].into_iter().find(|s| scheme.eq_ignore_ascii_case(s))
}

/// The only accepted WebSocket upstream is an exact loopback Realtime profile.
fn is_realtime_profile_url(url: &str) -> bool {
    url.starts_with("ws://") && crate::profile_adapter::Profile::parse(url).is_some()
}

pub fn normalize_upstream_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed == sky_bridge_agent_server::CODEX_LOCAL
        || trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || is_realtime_profile_url(trimmed)
    {
        trimmed.trim_end_matches('/').to_owned()
    } else if trimmed.contains("://") || websocket_scheme(trimmed).is_some() {
        String::new()
    } else {
        // Default bare `host:port` to `http://host:port`
        format!("http://{}", trimmed.trim_end_matches('/'))
    }
}

pub fn default_bridge_config_path() -> PathBuf {
    if let Some(home) = std::env::var_os("HOME") {
        PathBuf::from(home).join(".config/sky-bridge/config.json")
    } else {
        PathBuf::from("sky-bridge-config.json")
    }
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

pub async fn spawn_admin_server(
    bind_addr: SocketAddr,
    state: Arc<BridgeControlState>,
) -> anyhow::Result<SocketAddr> {
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let router = build_admin_router(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await;
    });
    Ok(local_addr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use axum::Router;

    #[test]
    fn native_backend_uses_exact_local_identity_without_http_or_keys() {
        let local = "codex://local";
        assert_eq!(normalize_upstream_url(local), local);
        assert_eq!(normalize_upstream_url("codex://remote"), "");
        let profile = configured_capability_subject(BridgeRoutingMode::Custom, local).unwrap();
        assert!(profile.agent_config(None, Some(local)).is_err());
        let config = profile.agent_config(None, None).unwrap();
        config.validate().unwrap();
        let client = sky_bridge_agent_server::cua_client::CuaClient::new(&config).unwrap();
        assert_eq!(client.endpoint_url(), local);
        assert!(client.retry_wait(1).is_none());
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut saved = PersistedBridgeConfig::default();
        saved.upstream_url = local.into();
        saved.save(&path).unwrap();
        assert_eq!(PersistedBridgeConfig::load_or_default(&path).upstream_url, local);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn capability_verdicts_belong_to_the_selected_native_settings() {
        let settings = |value: Value| serde_json::from_value::<CodexSettings>(value).unwrap();
        let record = |target: &DynamicUpstreamTarget| CapabilityCheckRecord {
            checked_at_unix_ms: 0,
            model: String::new(),
            upstream_url: target.upstream_url.clone(),
            passed: true,
            report: String::new(),
            capabilities: model_check::ProviderCapabilities::configured(
                sky_bridge_agent_server::providers::ProviderId::OpenAiCompatible,
            ),
            generation: Arc::downgrade(&target.generation),
            codex: selected_codex(target),
        };
        let native = DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, "codex://local".into());
        let default = record(&native);
        assert!(default.is_current(&native));

        *native.codex.write().unwrap() = settings(json!({"model": "alpha"}));
        assert!(!default.is_current(&native));
        let alpha = record(&native);
        assert_eq!(alpha.codex.as_ref().unwrap().model_id(), "alpha");

        // Saved controls for another model do not matter. The selected model's do.
        *native.codex.write().unwrap() =
            settings(json!({"model": "alpha", "per_model": {"alpha": {}, "beta": {"fast": true}}}));
        assert!(alpha.is_current(&native));
        for changed in [
            json!({"model": "alpha", "per_model": {"alpha": {"effort": "low"}}}),
            json!({"model": "alpha", "per_model": {"alpha": {"fast": true}}}),
            json!({"model": "beta"}),
            json!({}),
        ] {
            *native.codex.write().unwrap() = settings(changed);
            assert!(!alpha.is_current(&native));
        }

        // Other backends ignore these settings.
        let http = DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, "http://127.0.0.1:9/p/demo/v1".into());
        let demo = record(&http);
        *http.codex.write().unwrap() = settings(json!({"model": "alpha"}));
        assert!(demo.codex.is_none() && demo.is_current(&http));
    }

    #[test]
    fn model_controls_persist_without_risking_the_saved_backend() {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut saved = json!({"mode": "custom", "upstream_url": "http://127.0.0.1:9", "presets": []});
        let load = |value: &Value| {
            fs::write(&path, value.to_string()).unwrap();
            PersistedBridgeConfig::load_or_default(&path)
        };
        // Older files have no controls, and saving them again adds none.
        let config = load(&saved);
        assert_eq!(config.codex, CodexSettings::default());
        assert_eq!(serde_json::to_value(&config).unwrap(), saved);

        saved["codex"] = json!({"model": "alpha", "per_model": {"alpha": {"effort": "low", "fast": true}}});
        let config = load(&saved);
        assert_eq!(serde_json::to_value(&config).unwrap(), saved);

        // Unusable controls fall back to the default model, not to a different backend.
        for bad in [json!("alpha"), json!({"model": "a b"}), json!({"per_model": {"alpha": {"effort": 3}}})] {
            saved["codex"] = bad;
            let config = load(&saved);
            assert_eq!(config.codex, CodexSettings::default());
            assert_eq!(config.mode, BridgeRoutingMode::Custom);
            assert_eq!(config.upstream_url, "http://127.0.0.1:9");
        }
        fs::remove_file(path).unwrap();
    }

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn protected_profile_reports_missing_key() {
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            StatusCode::UNAUTHORIZED
        }))).await;
        let (healthy, _, error) = probe_upstream_health(&reqwest::Client::new(), &format!("{relay}/p/demo/v1")).await;
        assert!(!healthy);
        assert_eq!(error.as_deref(), Some("API key required"));
    }

    async fn profile_signaling_response() -> reqwest::Response {
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"demo"}]}))
        }))).await;
        let target = Arc::new(RwLock::new(DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, format!("{relay}/p/demo/v1"))));
        let gateway = serve(crate::upstream_router::build_bridge_gateway_router(target)).await;
        reqwest::Client::builder().no_proxy().build().unwrap()
            .post(format!("{gateway}/realtime/sd?dcid=1"))
            .send().await.unwrap()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn non_utf8_guardian_url_blocks_profile_signaling() {
        use std::os::unix::ffi::OsStrExt;

        // Isolate the real environment lookup from parallel tests.
        let key = "SKY_BRIDGE_GUARDIAN_PROFILE_URL";
        let invalid = std::ffi::OsStr::from_bytes(b"\xff");
        if std::env::var_os(key).as_deref() != Some(invalid) {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .arg("non_utf8_guardian_url_blocks_profile_signaling")
                .env(key, invalid)
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let response = profile_signaling_response().await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.text().await.unwrap(), "Profile adapter unavailable");
    }

    #[tokio::test]
    async fn local_profile_handles_signaling_inside_the_bridge() {
        let response = profile_signaling_response().await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(response.text().await.unwrap().contains("invalid_dcid"));
    }

    #[tokio::test]
    async fn slow_status_probe_finishes_in_background() {
        let relay = serve(Router::new().route("/healthz", get(|| async {
            tokio::time::sleep(Duration::from_millis(550)).await;
            "ok"
        }))).await;
        let client = reqwest::Client::new();
        let generation = crate::profile_adapter::Generation::default();
        let first = tokio::time::timeout(Duration::from_millis(350),
            generation.health.read(&client, &relay)).await.expect("status waited for provider");
        assert!(!first.0);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(generation.health.read(&client, &relay).await.0);
    }

    #[tokio::test]
    async fn wrong_profile_is_not_healthy_even_with_a_generic_health_route() {
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"other"}]}))
        })).route("/p/demo/v1/healthz", get(|| async { "ok" }))).await;
        assert!(!probe_upstream_health(&reqwest::Client::new(), &format!("{relay}/p/demo/v1")).await.0);
    }

    #[tokio::test]
    async fn existing_profile_recovers_without_changing_its_name_or_url() {
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"demo"}]}))
        }))).await;
        let url = format!("{relay}/p/demo/v1");
        let mut config = PersistedBridgeConfig::default();
        config.presets = vec![AgentServerPreset { name: "Saved".into(), url: url.clone(), kind: ConnectionKind::Unknown }];
        config.refresh_preset(&reqwest::Client::new(), &url, None).await;
        assert_eq!(serde_json::to_value(config.presets).unwrap(),
            json!([{"name":"Saved","url":url,"kind":"openai-compatible"}]));
    }

    #[tokio::test]
    async fn realtime_profile_survives_save_and_load() {
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"demo"}]}))
        }))).await;
        let raw = format!("{}/p/demo/v1/realtime", relay.replacen("http://", "ws://", 1));
        let url = normalize_upstream_url(&raw);
        assert_eq!(url, raw);

        let client = reqwest::Client::new();
        let mut config = PersistedBridgeConfig {
            mode: BridgeRoutingMode::Custom,
            upstream_url: url.clone(),
            ..Default::default()
        };
        config.refresh_preset(&client, &url, Some("Realtime".into())).await;
        let path = std::env::temp_dir().join(format!("skybridge-realtime-{}.json", uuid::Uuid::new_v4()));
        config.save(&path).unwrap();
        let loaded = PersistedBridgeConfig::load_or_default(&path);
        let _ = fs::remove_file(&path);

        assert_eq!(loaded.upstream_url, url);
        assert_eq!(serde_json::to_value(&loaded.presets).unwrap(),
            json!([{"name":"Realtime","url":url,"kind":"openai-compatible"}]));
        let (healthy, _, error) = probe_upstream_health(&client, &loaded.upstream_url).await;
        assert!(healthy, "{error:?}");
    }

    #[tokio::test]
    async fn local_profile_ice_is_per_peer_and_survives_disconnect_window() {
        use sky_bridge_protocol::proxy::SplitPeer;
        use sky_bridge_protocol::sim_client::{RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient};
        use sky_bridge_protocol::ServerWireEvent;

        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"demo"}]}))
        }))).await;
        let target = Arc::new(RwLock::new(DynamicUpstreamTarget::new(
            BridgeRoutingMode::Custom, format!("{relay}/p/demo/v1"),
        )));
        // Inspect the HTTP answer before the same-host simulator filters candidates.
        let (tx, mut answers) = tokio::sync::mpsc::unbounded_channel();
        let gateway = serve(crate::upstream_router::build_bridge_gateway_router(target.clone())
            .layer(axum::Extension(SplitPeer { pid: std::process::id(), addr: ([127, 0, 0, 1], 9876).into() }))
            .layer(axum::middleware::map_response(move |response: Response| {
                let tx = tx.clone();
                async move {
                    let (parts, body) = response.into_parts();
                    let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
                    let answer: Value = serde_json::from_slice(&bytes).unwrap();
                    tx.send(answer["transport"]["sdp"].as_str().unwrap().to_owned()).unwrap();
                    Response::from_parts(parts, axum::body::Body::from(bytes))
                }
            }))).await;
        let connect = || SkyBridgeSimClient::connect(
            SimConnectOptions { base_url: gateway.clone(), ..Default::default() },
            Arc::new(RecordingActionExecutor::default()),
        );
        let port = |sdp: String| {
            let mut ports = HashSet::new();
            for line in sdp.lines().filter(|line| line.starts_with("a=candidate:")) {
                let fields: Vec<_> = line.split_ascii_whitespace().collect();
                assert!(fields[2].eq_ignore_ascii_case("udp") && fields[4] == "127.0.0.1"
                    && fields[7] == "host", "expected only IPv4 loopback UDP host candidates");
                ports.insert(fields[5].parse::<u16>().unwrap());
            }
            assert_eq!(ports.len(), 1);
            assert!(!ports.contains(&0));
            ports.into_iter().next().unwrap()
        };
        let sim = connect().await.unwrap();
        let first = port(answers.try_recv().unwrap());
        let peer = target.read().unwrap().generation.test_handle();
        assert!(peer.is_connected());
        let other = connect().await.unwrap();
        assert_ne!(first, port(answers.try_recv().unwrap()));
        other.close().await.unwrap();

        tokio::time::sleep(Duration::from_secs(11)).await;
        assert!(peer.is_connected());
        tokio::time::timeout(Duration::from_secs(3), async {
            let epoch = peer.input_epoch();
            sim.send_input_nack().await.unwrap();
            while peer.input_epoch() == epoch {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            peer.send_safety_started("ice-check").await.unwrap();
            let mut events = sim.server_events_rx.lock().await;
            loop {
                if matches!(events.recv().await.unwrap(), ServerWireEvent::ComputerSafetyStarted { check_id } if check_id == "ice-check") {
                    break;
                }
            }
        }).await.expect("bidirectional DataChannel after the ICE disconnect window");
        sim.close().await.unwrap();
    }

    #[tokio::test]
    async fn profile_stop_disconnects_and_blocks_reconnect_until_restart() {
        use sky_bridge_protocol::sim_client::{RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient};
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"demo"}]}))
        }))).await;
        let url = format!("{relay}/p/demo/v1");
        let target = Arc::new(RwLock::new(DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, url.clone())));
        let gateway = serve(crate::upstream_router::build_bridge_gateway_router(target.clone())).await;
        let sim = SkyBridgeSimClient::connect(SimConnectOptions { base_url: gateway.clone(), ..Default::default() },
            Arc::new(RecordingActionExecutor::default())).await.unwrap();
        let peer = target.read().unwrap().generation.test_handle();
        assert!(peer.is_connected());
        let admin = serve(profile_stop_router(target.clone())
            .layer(axum::Extension(axum::extract::ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 9876)))))).await;
        let client = reqwest::Client::new();
        let stop = || client.post(format!("{admin}/admin/v1/profile-stop")).header("x-skybridge-stop", "1");
        assert_eq!(stop().header(header::ORIGIN, "https://example.invalid").send().await.unwrap().status(), StatusCode::FORBIDDEN);
        assert!(!target.read().unwrap().generation.retired());
        assert_eq!(stop().send().await.unwrap().status(), StatusCode::ACCEPTED);
        {
            let mut current = target.write().unwrap();
            assert!(current.generation.retired());
            assert_eq!(current.mode, BridgeRoutingMode::Custom);
            assert_eq!(current.upstream_url, url);
            current.switch(BridgeRoutingMode::Official, String::new());
            current.switch(BridgeRoutingMode::Custom, url);
        }
        let offer = client.post(format!("{gateway}/realtime/sd?dcid=1")).send().await.unwrap();
        assert_eq!(offer.status(), StatusCode::LOCKED);
        tokio::time::timeout(Duration::from_secs(3), async {
            while peer.is_connected() || peer.downgrade().upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let _ = sim.close().await;
    }

    #[tokio::test]
    async fn switching_retires_active_profile() {
        use sky_bridge_protocol::sim_client::{RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient};
        let relay = serve(Router::new().route("/p/demo/v1/models", get(|| async {
            Json(json!({"data":[{"id":"demo"}]}))
        }))).await;
        let target = Arc::new(RwLock::new(DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, format!("{relay}/p/demo/v1"))));
        let gateway = serve(crate::upstream_router::build_bridge_gateway_router(target.clone())).await;
        let sim = SkyBridgeSimClient::connect(SimConnectOptions { base_url: gateway, ..Default::default() },
            Arc::new(RecordingActionExecutor::default())).await.unwrap();
        // The final DataChannel notice is best effort. Check the actual peer and
        // its ability to accept work, not delivery of a packet racing teardown.
        let peer = target.read().unwrap().generation.test_handle();
        let live = peer.downgrade();
        assert!(peer.is_connected() && live.upgrade().is_some());
        target.write().unwrap().switch(BridgeRoutingMode::Official, String::new());
        tokio::time::timeout(Duration::from_secs(3), async {
            while peer.is_connected() || live.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        let _ = sim.close().await;
    }

    #[tokio::test]
    async fn switching_rejects_pending_profile_even_after_switching_back() {
        let ready = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let (entered, release) = (ready.clone(), resume.clone());
        let relay = serve(Router::new().route("/p/demo/v1/models", get(move || {
            let (entered, release) = (entered.clone(), release.clone());
            async move {
                entered.notify_one();
                release.notified().await;
                Json(json!({"data":[{"id":"demo"}]}))
            }
        }))).await;
        let url = format!("{relay}/p/demo/v1");
        let target = Arc::new(RwLock::new(DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, url.clone())));
        let gateway = serve(crate::upstream_router::build_bridge_gateway_router(target.clone())).await;
        let offer = tokio::spawn(reqwest::Client::new().post(format!("{gateway}/realtime/sd?dcid=1")).send());
        tokio::time::timeout(Duration::from_secs(2), ready.notified()).await.unwrap();
        target.write().unwrap().switch(BridgeRoutingMode::Official, url.clone());
        target.write().unwrap().switch(BridgeRoutingMode::Custom, url);
        resume.notify_one();
        assert_eq!(offer.await.unwrap().unwrap().status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn native_signaling_retains_redirects() {
        let native = serve(Router::new().route("/realtime/sd", post(|| async {
            axum::response::Redirect::temporary("/canonical")
        })).route("/canonical", post(|| async { StatusCode::CREATED }))).await;
        let target = Arc::new(RwLock::new(DynamicUpstreamTarget::new(BridgeRoutingMode::Custom, native)));
        let gateway = serve(crate::upstream_router::build_bridge_gateway_router(target)).await;
        assert_eq!(reqwest::Client::new().post(format!("{gateway}/realtime/sd")).send().await.unwrap().status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn detects_native_openai_compatible_and_unreachable_servers() {
        let client = reqwest::Client::new();

        let native = serve(Router::new().route("/healthz", get(|| async { "ok" }))).await;
        assert_eq!(
            detect_connection_kind(&client, &native).await,
            ConnectionKind::Native
        );

        let openai = serve(Router::new().route("/v1/models", get(|| async { "{\"data\":[]}" }))).await;
        assert_eq!(
            detect_connection_kind(&client, &openai).await,
            ConnectionKind::OpenAiCompatible
        );

        // A server that requires auth on /v1/models still proves an OpenAI-style route exists.
        let needs_auth = serve(Router::new().route(
            "/v1/models",
            get(|| async { StatusCode::UNAUTHORIZED }),
        ))
        .await;
        assert_eq!(
            detect_connection_kind(&client, &needs_auth).await,
            ConnectionKind::OpenAiCompatible
        );

        // Nothing listening on this port: neither probe can succeed.
        assert_eq!(
            detect_connection_kind(&client, "http://127.0.0.1:1").await,
            ConnectionKind::Unknown
        );
    }

    #[tokio::test]
    async fn base_url_already_ending_in_v1_is_not_doubled() {
        let client = reqwest::Client::new();
        // A gateway mounted under a path that already ends in /v1 (e.g. a Hermes
        // profile route like `/p/haiku/v1`). Probing `{base}/v1/models` here would
        // hit `/p/haiku/v1/v1/models`, which never exists.
        let gateway = serve(
            Router::new().route(
                "/p/haiku/v1/models",
                get(|| async { Json(json!({"data":[{"id":"haiku"}]})) }),
            ),
        )
        .await;
        assert_eq!(
            detect_connection_kind(&client, &format!("{gateway}/p/haiku/v1")).await,
            ConnectionKind::OpenAiCompatible
        );
    }

    #[tokio::test]
    async fn unmatched_paths_remain_unknown() {
        let client = reqwest::Client::new();
        let gateway = serve(Router::new().route(
            "/v1/models",
            get(|| async {
                (
                    StatusCode::NOT_FOUND,
                    "{\"error\": {\"message\": \"nope\", \"type\": \"local_relay_error\"}}",
                )
            }),
        ))
        .await;
        assert_eq!(
            detect_connection_kind(&client, &gateway).await,
            ConnectionKind::Unknown
        );

        // But an ordinary unrelated 404 (no OpenAI-shaped body) stays Unknown.
        let plain_404 = serve(Router::new().route(
            "/v1/models",
            get(|| async { (StatusCode::NOT_FOUND, "not found") }),
        ))
        .await;
        assert_eq!(
            detect_connection_kind(&client, &plain_404).await,
            ConnectionKind::Unknown
        );
    }
}
