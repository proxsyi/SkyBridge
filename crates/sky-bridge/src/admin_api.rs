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
pub const DEFAULT_CUSTOM_UPSTREAM_URL: &str = "http://127.0.0.1:8765";

/// What kind of server a saved connection's URL was probed to be.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ConnectionKind {
    /// Speaks SkyBridge's own native protocol (the one the real Skydive app expects):
    /// answers `GET /healthz` the way our bundled agent server does.
    Native,
    /// Answers an OpenAI-style `GET /v1/models` (or a bare `/v1` base normalized to it).
    OpenAiCompatible,
    /// Neither probe succeeded, or detection has not run yet (e.g. a preset saved
    /// before this field existed).
    #[default]
    Unknown,
}

impl ConnectionKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Native => "Native",
            Self::OpenAiCompatible => "OpenAI-Compatible",
            Self::Unknown => "Unknown",
        }
    }
}

/// Probes `base_url` to classify it, with a short timeout per probe so a dead or
/// slow host cannot stall saving a preset. Native is checked first because our own
/// bundled agent server also exposes OpenAI-compatible-shaped routes for the model
/// it talks to, and the native `/healthz` route is the more specific signature.
pub async fn detect_connection_kind(client: &reqwest::Client, base_url: &str) -> ConnectionKind {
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
        // Some gateways mask an auth or routing failure as a plain 404/other error
        // but still answer with the standard OpenAI-style `{"error": {"message": ...}}`
        // envelope for any unmatched path under their mount point; that body shape is
        // itself evidence of an OpenAI-compatible route, independent of status code.
        if let Ok(body) = resp.text().await {
            if let Ok(value) = serde_json::from_str::<Value>(&body) {
                if value
                    .get("error")
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .is_some()
                {
                    return ConnectionKind::OpenAiCompatible;
                }
            }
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
}

impl Default for PersistedBridgeConfig {
    fn default() -> Self {
        Self {
            mode: BridgeRoutingMode::Custom,
            upstream_url: DEFAULT_CUSTOM_UPSTREAM_URL.to_owned(),
            presets: vec![AgentServerPreset {
                name: "Local Default Server (127.0.0.1:8765)".to_owned(),
                url: "http://127.0.0.1:8765".to_owned(),
                kind: ConnectionKind::Native,
            }],
        }
    }
}

impl PersistedBridgeConfig {
    pub fn load_or_default(path: &Path) -> Self {
        if let Ok(raw) = fs::read_to_string(path) {
            if let Ok(mut parsed) = serde_json::from_str::<Self>(&raw) {
                parsed.presets.retain(|p| {
                    let u = p.url.trim();
                    u.starts_with("http://") || u.starts_with("https://")
                });
                if parsed.presets.is_empty() {
                    parsed.presets = Self::default().presets;
                }
                if !parsed.upstream_url.starts_with("http://")
                    && !parsed.upstream_url.starts_with("https://")
                {
                    parsed.upstream_url = DEFAULT_CUSTOM_UPSTREAM_URL.to_owned();
                }
                return parsed;
            }
        }
        Self::default()
    }

    pub fn save(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(bytes) = serde_json::to_vec_pretty(self) {
            let _ = fs::write(path, bytes);
        }
    }
}

pub struct BridgeControlState {
    pub config_path: PathBuf,
    pub persisted: Mutex<PersistedBridgeConfig>,
    pub target: Arc<RwLock<DynamicUpstreamTarget>>,
    pub split_proxy: Option<Arc<RunningSplitProxy>>,
    pub route_lease: Arc<RouteLeaseClient>,
    pub app_support_dir: Option<PathBuf>,
    pub skydive_app_override: Option<PathBuf>,
    pub probe_client: reqwest::Client,
    pub trace_dir: PathBuf,
    pub resources: std::sync::Mutex<ResourceSampler>,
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
        .route("/admin/v1/trajectories", get(handle_list_trajectories))
        .route(
            "/admin/v1/trajectories/{folder}",
            get(handle_get_trajectory).delete(handle_delete_trajectory),
        )
        .route(
            "/admin/v1/trajectories/{folder}/files/{filename}",
            get(handle_get_trajectory_file),
        )
        .with_state(state)
}

async fn probe_upstream_health(client: &reqwest::Client, url: &str) -> (bool, Option<f64>, Option<String>) {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return (false, None, Some("empty upstream URL".to_owned()));
    }
    let t0 = Instant::now();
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

async fn handle_status(State(state): State<Arc<BridgeControlState>>) -> impl IntoResponse {
    let (mode, upstream_url) = {
        let g = state.target.read().unwrap();
        (g.mode, g.upstream_url.clone())
    };
    let presets = state.persisted.lock().await.presets.clone();
    let (healthy, rtt_ms, err_msg) = if mode == BridgeRoutingMode::Custom {
        probe_upstream_health(&state.probe_client, &upstream_url).await
    } else {
        (true, None, None)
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

    let scheme = if upstream_url.starts_with("https://") {
        "https"
    } else {
        "http"
    };

    let trace_dir = state.trace_dir.display().to_string();
    let trajectory_count = list_trajectories(&state.trace_dir).len();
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
    ok: bool,
    unix_ms: u64,
    #[serde(flatten)]
    sample: Option<ResourceSample>,
}

/// CPU and memory of this process. CPU percent covers the time since the previous request.
async fn handle_resources(State(state): State<Arc<BridgeControlState>>) -> impl IntoResponse {
    let sample = state.resources.lock().unwrap().sample();
    Json(ResourcesResponse {
        ok: true,
        unix_ms: unix_now_ms(),
        sample,
    })
}

async fn handle_switch(
    State(state): State<Arc<BridgeControlState>>,
    Json(req): Json<SwitchModeRequest>,
) -> Response {
    let mut cfg = state.persisted.lock().await;
    if let Some(raw_url) = req.upstream_url.as_deref() {
        let clean = normalize_upstream_url(raw_url);
        if clean.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": "upstream_url must start with http:// or https://" })),
            )
                .into_response();
        }
        cfg.upstream_url = clean.clone();
        if !cfg.presets.iter().any(|p| p.url == clean) {
            let label = req
                .preset_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| clean.clone());
            let kind = detect_connection_kind(&state.probe_client, &clean).await;
            cfg.presets.push(AgentServerPreset {
                name: label,
                url: clean,
                kind,
            });
        }
    }
    cfg.mode = req.mode;
    let effective_url = cfg.upstream_url.clone();
    cfg.save(&state.config_path);
    drop(cfg);

    // 1. Hot-flip dynamic upstream target and L4 split-proxy interception flag (`0 sudo`!)
    {
        let mut g = state.target.write().unwrap();
        g.mode = req.mode;
        g.upstream_url = effective_url.clone();
    }
    if let Some(proxy) = state.split_proxy.as_ref() {
        proxy.set_intercept_enabled(req.mode == BridgeRoutingMode::Custom);
    }

    // 1b. Synchronize on-demand `/etc/hosts` + `pf` route with the root Route Watchdog daemon
    //     (active ONLY in Custom mode while sky-bridge holds an open Unix socket lease;
    //      immediately removed on Official mode, exit, or crash — zero `sudo` prompts!).
    let route_synced = state
        .route_lease
        .set_active(req.mode == BridgeRoutingMode::Custom)
        .await;
    if req.mode == BridgeRoutingMode::Custom && !route_synced {
        debug_or_warn_route_not_synced(&state.route_lease).await;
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
            if !clean_url.is_empty() && !cfg.presets.iter().any(|p| p.url == clean_url) {
                let name = req
                    .name
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| clean_url.clone());
                let kind = detect_connection_kind(&state.probe_client, &clean_url).await;
                cfg.presets.push(AgentServerPreset {
                    name,
                    url: clean_url,
                    kind,
                });
            }
        }
    }
    cfg.save(&state.config_path);
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "presets": cfg.presets,
        })),
    )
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

pub fn normalize_upstream_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.trim_end_matches('/').to_owned()
    } else if trimmed.contains("://") {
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
        let _ = axum::serve(listener, router).await;
    });
    Ok(local_addr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use axum::Router;

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://{addr}")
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
                get(|| async { "{\"data\":[]}" }),
            ),
        )
        .await;
        assert_eq!(
            detect_connection_kind(&client, &format!("{gateway}/p/haiku/v1")).await,
            ConnectionKind::OpenAiCompatible
        );
    }

    #[tokio::test]
    async fn openai_shaped_error_body_counts_even_on_404() {
        // Some gateways mask an auth/route failure as a plain 404 but still return
        // the standard OpenAI-style `{"error": {"message": ...}}` envelope for any
        // unmatched path under their mount point. Body shape, not just status, must
        // count as the OpenAI-compatible signature here.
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
            ConnectionKind::OpenAiCompatible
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
