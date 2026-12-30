use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tracing::{info, warn};

const MAX_OFFER_BYTES: usize = 10 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BridgeRoutingMode {
    Custom,
    Official,
}

impl BridgeRoutingMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Custom => "custom",
            Self::Official => "official",
        }
    }
}

/// Shared dynamic upstream state inside `sky-bridge`.
pub struct DynamicUpstreamTarget {
    pub mode: BridgeRoutingMode,
    pub upstream_url: String,
    pub(crate) generation: Arc<crate::profile_adapter::Generation>,
    /// Model settings for the native backend. Changing them never switches or restarts a session.
    pub(crate) codex: sky_bridge_agent_server::SharedCodexSettings,
}

impl DynamicUpstreamTarget {
    pub fn new(mode: BridgeRoutingMode, upstream_url: String) -> Self {
        Self { mode, upstream_url, generation: Default::default(), codex: Default::default() }
    }

    pub fn switch(&mut self, mode: BridgeRoutingMode, upstream_url: String) {
        if self.mode != mode || self.upstream_url != upstream_url {
            // A retired *current* generation is a manual stop. Keep it latched
            // across switches, including one already waiting on discovery.
            let previous = std::mem::take(&mut self.generation);
            if previous.retired() {
                self.generation.retire();
            } else {
                previous.retire();
            }
        }
        self.mode = mode;
        self.upstream_url = upstream_url;
    }
}

#[derive(Clone)]
pub struct BridgeGatewayState {
    pub target: Arc<RwLock<DynamicUpstreamTarget>>,
    pub http_client: reqwest::Client,
}

/// Build the agent-independent Skydive gateway router mounted behind `PerAppSplitProxy` (`:8443`)
/// and `Socks5LoopbackProxy` (`:1086`).
///
/// - Handles `/healthz`, `/robots.txt`, `/backend-api/tbo/primary`, `/backend-api/wham/usage`,
///   and `/ces/v1/rgstr` directly inside `sky-bridge` so custom Agent Servers never need
///   companion telemetry boilerplate.
/// - Forwards native Skydive `POST /realtime/sd` & `POST /v1/connect` WebRTC signaling offers
///   directly to the active `http(s)://` Agent Server.
pub fn build_bridge_gateway_router(target: Arc<RwLock<DynamicUpstreamTarget>>) -> Router {
    let http_client = reqwest::Client::builder()
        .pool_idle_timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(20))
        .no_proxy()
        .build()
        .expect("failed building bridge upstream reqwest client");

    let state = BridgeGatewayState {
        target,
        http_client,
    };

    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/robots.txt", get(handle_robots).head(handle_robots))
        .route("/backend-api/tbo/primary", get(handle_primary_dot))
        .route("/backend-api/wham/usage", get(handle_wham_usage))
        .route("/ces/v1/rgstr", post(handle_ces_telemetry))
        .route("/realtime/sd", post(handle_dynamic_signaling))
        .route("/v1/connect", post(handle_dynamic_signaling))
        .layer(DefaultBodyLimit::max(MAX_OFFER_BYTES))
        .with_state(state)
}

async fn handle_healthz(State(state): State<BridgeGatewayState>) -> impl IntoResponse {
    let (mode, url) = {
        let g = state.target.read().unwrap();
        (g.mode, g.upstream_url.clone())
    };
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "service": "sky-bridge",
            "protocol": "skydive-v1",
            "mode": mode,
            "upstream_url": url,
        })),
    )
}

async fn handle_robots(method: Method) -> impl IntoResponse {
    info!(%method, path = "/robots.txt", status = 200, "Bridge acked Skydive connectivity preflight");
    (StatusCode::OK, "")
}

async fn handle_primary_dot() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "selection": {
                "available": true,
                "aeon_id": "dot_bridge_01"
            }
        })),
    )
}

async fn handle_wham_usage(State(state): State<BridgeGatewayState>) -> impl IntoResponse {
    let native = {
        let target = state.target.read().unwrap();
        (target.mode == BridgeRoutingMode::Custom && !target.generation.retired()
            && target.upstream_url.trim() == sky_bridge_agent_server::CODEX_LOCAL)
            .then(|| target.generation.clone())
    };
    let exhausted = native.is_some() && sky_bridge_agent_server::codex_usage_limited().await.unwrap_or(false);
    let target = state.target.read().unwrap();
    let limited = target.mode == BridgeRoutingMode::Custom && !target.generation.retired()
        && (target.generation.dispatch.limit_reached()
            || (exhausted && native.is_some_and(|g| Arc::ptr_eq(&g, &target.generation))));
    let mut usage = json!({
        "plan_type": "pro",
        "rate_limit": {"allowed": !limited, "limit_reached": limited}
    });
    if limited {
        usage["message"] = json!(sky_bridge_protocol::LIMIT_MESSAGE);
    }
    (StatusCode::OK, Json(usage))
}

async fn handle_ces_telemetry(body: Bytes) -> impl IntoResponse {
    tracing::debug!(body_bytes = body.len(), "Bridge acked /ces/v1/rgstr telemetry");
    (StatusCode::OK, Json(json!({})))
}

async fn handle_dynamic_signaling(
    State(state): State<BridgeGatewayState>,
    peer: Option<axum::Extension<sky_bridge_protocol::proxy::SplitPeer>>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (upstream_url, generation, codex) = {
        let target = state.target.read().unwrap();
        (target.upstream_url.trim().to_owned(), target.generation.clone(), target.codex.clone())
    };

    if let Some(profile) = crate::profile_adapter::Profile::parse(&upstream_url) {
        use tower::ServiceExt;
        if generation.retired() {
            return StatusCode::LOCKED.into_response();
        }
        if profile.verify().await.is_err() {
            return (StatusCode::SERVICE_UNAVAILABLE, "Profile model unavailable").into_response();
        }
        let Ok(router) = profile.router(generation.clone(), peer.map(|p| p.0), codex).await else {
            return (StatusCode::SERVICE_UNAVAILABLE, "Profile adapter unavailable").into_response();
        };
        {
            let current = state.target.read().unwrap();
            if current.mode != BridgeRoutingMode::Custom || generation.retired() || !Arc::ptr_eq(&current.generation, &generation) {
                return StatusCode::CONFLICT.into_response();
            }
        }
        let mut request = axum::http::Request::new(axum::body::Body::from(body));
        *request.method_mut() = Method::POST;
        *request.uri_mut() = uri;
        *request.headers_mut() = headers;
        let response = router.oneshot(request).await.unwrap();
        if generation.retired() {
            return StatusCode::CONFLICT.into_response();
        }
        return response;
    }

    // Model sockets must never receive native signaling offers.
    if !upstream_url.starts_with("http://") && !upstream_url.starts_with("https://") {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let base = upstream_url.trim_end_matches('/');
    let query_suffix = uri
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let target_endpoint = if base.ends_with("/realtime/sd") || base.ends_with("/v1/connect") {
        format!("{base}{query_suffix}")
    } else {
        let path = if uri.path() == "/v1/connect" {
            "/v1/connect"
        } else {
            "/realtime/sd"
        };
        format!("{base}{path}{query_suffix}")
    };

    info!(
        %target_endpoint,
        body_bytes = body.len(),
        "Bridge forwarding Skydive WebRTC signaling offer to Custom HTTP Agent Server"
    );

    let mut req = state
        .http_client
        .post(&target_endpoint)
        .header("content-type", "application/json")
        .body(body.to_vec());

    if let Some(ua) = headers.get("user-agent").and_then(|v| v.to_str().ok()) {
        req = req.header("user-agent", ua);
    }

    match req.send().await {
        Ok(resp) => {
            let status_u16 = resp.status().as_u16();
            let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
            let ct = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/json")
                .to_owned();
            let resp_bytes = resp.bytes().await.unwrap_or_default();
            info!(
                %target_endpoint,
                status = status_u16,
                resp_bytes = resp_bytes.len(),
                "Custom HTTP Agent Server answered WebRTC signaling"
            );
            let mut out = (status, resp_bytes).into_response();
            if let Ok(hv) = HeaderValue::from_str(&ct) {
                out.headers_mut().insert("content-type", hv);
            }
            out
        }
        Err(err) => {
            warn!(
                %target_endpoint,
                %err,
                "Custom HTTP Agent Server unreachable during WebRTC bootstrap"
            );
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": {
                        "code": "custom_agent_unreachable",
                        "type": "upstream_error",
                        "message": format!("Custom Agent Server unreachable at {target_endpoint}: {err}")
                    }
                })),
            )
                .into_response()
        }
    }
}
