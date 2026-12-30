use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use tracing::{info, warn};

use crate::events::{
    BootstrapAnswerEnvelope, BootstrapAnswerSessionWire, BootstrapAnswerTransportWire,
    BootstrapOfferEnvelope, BootstrapSessionOffer,
};
use crate::proxy::resolve_ipv4_bypassing_etc_hosts;
use crate::webrtc_peer::accept_webrtc_session_with_ice_scope;
use crate::{GatewayConfig, SkyBridgeAgentBackend};

const MAX_BOOTSTRAP_OFFER_BYTES: usize = 10 * 1024 * 1024; // 10 MiB

#[derive(Clone)]
struct GatewayState {
    backend: Arc<dyn SkyBridgeAgentBackend>,
    config: GatewayConfig,
    loopback_only: bool,
}

/// Build the complete Axum router serving all 5 `Skydive.app` HTTP endpoints + `/v1/connect` + `/healthz`,
/// plus a transparent HTTPS upstream fallback for any unknown `chatgpt.com` paths.
pub fn axum_router(backend: Arc<dyn SkyBridgeAgentBackend>, config: GatewayConfig) -> Router {
    axum_router_with_ice_scope(backend, config, false)
}

/// Restrict host gathering only for a known same-machine signaling peer.
pub fn axum_router_with_ice_scope(
    backend: Arc<dyn SkyBridgeAgentBackend>,
    config: GatewayConfig,
    loopback_only: bool,
) -> Router {
    let state = GatewayState { backend, config, loopback_only };

    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/robots.txt", get(handle_robots).head(handle_robots))
        .route("/backend-api/tbo/primary", get(handle_primary_dot))
        .route("/backend-api/wham/usage", get(handle_wham_usage))
        .route("/ces/v1/rgstr", post(handle_ces_telemetry))
        .route("/realtime/sd", post(handle_webrtc_signaling))
        .route("/v1/connect", post(handle_webrtc_signaling))
        .fallback(handle_transparent_chatgpt_fallback)
        .layer(DefaultBodyLimit::max(MAX_BOOTSTRAP_OFFER_BYTES))
        .with_state(state)
}

/// Bind and serve the Skydive v1 HTTP/HTTPS signaling gateway (using `rustls` when `tls_cert_path` & `tls_key_path` are configured).
pub async fn serve_gateway(
    config: GatewayConfig,
    backend: Arc<dyn SkyBridgeAgentBackend>,
) -> Result<()> {
    let router = axum_router(backend, config.clone());
    serve_router(config, router).await
}

/// Bind and serve a customized Skydive v1 Axum `Router` (e.g. `axum_router(...).merge(trace_api_router)`),
/// automatically supporting plain HTTP or `rustls` HTTPS based on `GatewayConfig`.
pub async fn serve_router(config: GatewayConfig, router: Router) -> Result<()> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let addr: SocketAddr = format!("{}:{}", config.host, config.port)
        .parse()
        .with_context(|| format!("invalid bind address {}:{}", config.host, config.port))?;

    if let (Some(cert_path), Some(key_path)) = (&config.tls_cert_path, &config.tls_key_path) {
        let tls_cfg =
            axum_server::tls_rustls::RustlsConfig::from_pem_file(cert_path, key_path)
                .await
                .context("failed loading TLS cert/key PEM for rustls")?;
        info!(%addr, "Skydive v1 HTTPS+WebRTC gateway listening (rustls)");
        axum_server::bind_rustls(addr, tls_cfg)
            .serve(router.into_make_service())
            .await?;
    } else {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        info!(%addr, "Skydive v1 HTTP+WebRTC gateway listening");
        axum::serve(listener, router).await?;
    }
    Ok(())
}

async fn handle_healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "ok": true, "protocol": "skydive-v1" })))
}

async fn handle_robots(method: Method, uri: Uri) -> impl IntoResponse {
    info!(%method, path = "/robots.txt", status = 200, "Skydive online connectivity preflight");
    let verb = if method == Method::HEAD { "HEAD" } else { "GET" };
    capture_http(verb, &uri, 0, 200, None::<&()>);
    (StatusCode::OK, "")
}

async fn handle_primary_dot(uri: Uri) -> impl IntoResponse {
    info!(method = "GET", path = "/backend-api/tbo/primary", status = 200, "Skydive primary dot selection");
    let resp = json!({
        "selection": {
            "available": true,
            "aeon_id": "dot_local_01"
        }
    });
    capture_http("GET", &uri, 0, 200, Some(&resp));
    (StatusCode::OK, Json(resp))
}

async fn handle_wham_usage(uri: Uri) -> impl IntoResponse {
    info!(method = "GET", path = "/backend-api/wham/usage", status = 200, "Skydive account usage check");
    let resp = json!({
        "plan_type": "pro",
        "rate_limit": {
            "allowed": true,
            "limit_reached": false
        }
    });
    capture_http("GET", &uri, 0, 200, Some(&resp));
    (StatusCode::OK, Json(resp))
}

async fn handle_ces_telemetry(uri: Uri, body: Bytes) -> impl IntoResponse {
    info!(method = "POST", path = "/ces/v1/rgstr", body_bytes = body.len(), status = 200, "Skydive telemetry batch acked");
    capture_http("POST", &uri, body.len(), 200, Some(&json!({})));
    (StatusCode::OK, Json(json!({})))
}

// Keep raw headers, session IDs and bodies out of the capture writer entirely.
fn capture_http(
    method: &'static str,
    uri: &Uri,
    request_bytes: usize,
    status: u16,
    response: Option<&impl serde::Serialize>,
) {
    let Ok(dir) = std::env::var("SKY_BRIDGE_HTTP_METADATA_DIR") else {
        return;
    };
    if dir.trim().is_empty() {
        return;
    }
    let response_bytes = match response.map(serde_json::to_vec).transpose() {
        Ok(Some(bytes)) => bytes.len(),
        Ok(None) => 0,
        Err(_) => return,
    };
    let dir = std::path::Path::new(&dir);
    if write_http_metadata(dir, method, uri, request_bytes, status, response_bytes).is_err() {
        warn!("Could not record HTTP metadata");
    }
}

fn write_http_metadata(
    dir: &std::path::Path,
    method: &'static str,
    uri: &Uri,
    request_bytes: usize,
    status: u16,
    response_bytes: usize,
) -> std::io::Result<()> {
    use std::io::Write;
    let path = match uri.path() {
        "/realtime/sd" | "/v1/connect" | "/robots.txt" | "/backend-api/tbo/primary"
        | "/backend-api/wham/usage" | "/ces/v1/rgstr" => uri.path(),
        _ => "unknown",
    };
    let ts_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let mut line = serde_json::to_vec(&json!({
        "ts_unix_ms": ts_ms,
        "method": method,
        "path": path,
        "request_bytes": request_bytes,
        "response_status": status,
        "response_bytes": response_bytes,
    }))?;
    line.push(b'\n');
    std::fs::create_dir_all(dir)?;
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .create(true)
        .append(true)
        .open(dir.join("http_metadata.jsonl"))?
        .write_all(&line)
}

/// Forward any unknown HTTP paths called by `Skydive.app` on `https://chatgpt.com` transparently
/// to real `chatgpt.com:443` (resolved via connect-verified system/VPN DNS bypassing `/etc/hosts`).
async fn handle_transparent_chatgpt_fallback(
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or_else(|| uri.path());

    let upstream_ip = match resolve_ipv4_bypassing_etc_hosts("chatgpt.com", &[]).await {
        Ok(ip) => ip,
        Err(e) => {
            warn!(
                %method,
                path = %uri.path(),
                error = %e,
                "Unknown Skydive HTTP path and upstream chatgpt.com DNS lookup failed"
            );
            return error_response(
                StatusCode::BAD_GATEWAY,
                "upstream_dns_failed",
                "Failed resolving upstream chatgpt.com for unknown endpoint.",
            );
        }
    };

    let reqwest_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(_) => {
            return error_response(
                StatusCode::METHOD_NOT_ALLOWED,
                "invalid_method",
                "Unsupported HTTP method.",
            );
        }
    };

    let client = match reqwest::Client::builder()
        .resolve("chatgpt.com", SocketAddr::new(IpAddr::V4(upstream_ip), 443))
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .no_proxy()
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "Failed building reqwest client for upstream fallback");
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "proxy_client_error",
                "Internal upstream client error.",
            );
        }
    };

    let target_url = format!("https://chatgpt.com{path_and_query}");
    let mut req = client.request(reqwest_method, &target_url);

    for hdr_name in [
        "authorization",
        "content-type",
        "accept",
        "user-agent",
        "chatgpt-account-id",
        "oai-device-id",
        "oai-language",
    ] {
        if let Some(val) = headers.get(hdr_name) {
            if let Ok(s) = val.to_str() {
                req = req.header(hdr_name, s);
            }
        }
    }
    if !body.is_empty() {
        req = req.body(body.to_vec());
    }

    match req.send().await {
        Ok(upstream_resp) => {
            let status_u16 = upstream_resp.status().as_u16();
            let axum_status =
                StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
            let content_type = upstream_resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let resp_bytes = upstream_resp.bytes().await.unwrap_or_default();
            info!(
                %method,
                path = %uri.path(),
                status = status_u16,
                resp_bytes = resp_bytes.len(),
                "Forwarded unknown Skydive HTTP path to real chatgpt.com"
            );
            let mut resp = (axum_status, resp_bytes).into_response();
            if let Some(ct) = content_type {
                if let Ok(hv) = HeaderValue::from_str(&ct) {
                    resp.headers_mut().insert("content-type", hv);
                }
            }
            resp
        }
        Err(e) => {
            warn!(
                %method,
                path = %uri.path(),
                error = %e,
                "Failed forwarding unknown Skydive HTTP path to real chatgpt.com"
            );
            error_response(
                StatusCode::BAD_GATEWAY,
                "upstream_forward_failed",
                "Failed forwarding request to upstream chatgpt.com.",
            )
        }
    }
}

fn error_response(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    let msg = message.into();
    (
        status,
        Json(json!({
            "error": {
                "code": code,
                "type": "invalid_request_error",
                "message": msg,
            }
        })),
    )
        .into_response()
}

fn summarize_json_keys(body: &[u8]) -> String {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(serde_json::Value::Object(root)) => {
            let root_keys: Vec<&str> = root.keys().map(String::as_str).collect();
            let session_keys: Vec<&str> = root
                .get("session")
                .and_then(|s| s.as_object())
                .map(|m| m.keys().map(String::as_str).collect())
                .unwrap_or_default();
            format!("root_keys={root_keys:?}, session_keys={session_keys:?}")
        }
        Ok(_) => "non-object JSON".to_string(),
        Err(e) => format!("malformed JSON ({e})"),
    }
}

/// Advisory only: never select a decoder or authorize a client from User-Agent.
fn event_version(headers: &HeaderMap) -> &'static str {
    let mut agents = headers.get_all(axum::http::header::USER_AGENT).iter();
    let Some(agent) = agents.next().and_then(|value| value.to_str().ok()) else {
        return "unknown";
    };
    if agents.next().is_some() {
        return "unknown";
    }
    let mut versions = agent
        .split_ascii_whitespace()
        .filter_map(|part| part.strip_prefix("SkydiveEvents/"));
    match (versions.next(), versions.next()) {
        (Some("1"), None) => "v1",
        (Some(v), None) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) => "other",
        _ => "unknown",
    }
}

async fn handle_webrtc_signaling(
    State(state): State<GatewayState>,
    uri: Uri,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    if body.len() > MAX_BOOTSTRAP_OFFER_BYTES {
        warn!(path = %uri.path(), body_bytes = body.len(), "Rejected oversized Skydive bootstrap offer");
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "offer_too_large",
            "Skydive bootstrap offer exceeds 10 MiB.",
        );
    }

    if let Some(dcid_str) = query.get("dcid") {
        if dcid_str != "0" {
            warn!(path = %uri.path(), dcid = %dcid_str, "Rejected signaling offer with non-zero query dcid");
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_dcid",
                format!("Expected query dcid=0, got dcid={dcid_str}"),
            );
        }
    }

    let raw_val: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            let key_summary = summarize_json_keys(&body);
            warn!(
                path = %uri.path(),
                body_bytes = body.len(),
                error = %e,
                %key_summary,
                "Failed parsing Skydive bootstrap offer JSON"
            );
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_json",
                format!("Invalid Skydive bootstrap offer JSON: {e}"),
            );
        }
    };
    let embedded_input_submission_id = raw_val
        .get("session")
        .and_then(|s| s.get("input"))
        .and_then(crate::events::extract_input_submission_id);

    let envelope: BootstrapOfferEnvelope = match serde_json::from_value(raw_val) {
        Ok(env) => env,
        Err(e) => {
            let key_summary = summarize_json_keys(&body);
            warn!(
                path = %uri.path(),
                body_bytes = body.len(),
                error = %e,
                %key_summary,
                "Failed deserializing Skydive bootstrap offer JSON"
            );
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_json",
                format!("Invalid Skydive bootstrap offer JSON: {e}"),
            );
        }
    };

    if !envelope.transport.transport_type.eq_ignore_ascii_case("webrtc") {
        warn!(transport = %envelope.transport.transport_type, "Rejected non-webrtc Skydive transport");
        return error_response(
            StatusCode::BAD_REQUEST,
            "unsupported_transport",
            "Unsupported Skydive transport; expected webrtc.",
        );
    }
    if envelope.transport.dcid != 0 {
        warn!(dcid = envelope.transport.dcid, "Rejected non-zero transport.dcid");
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_dcid",
            format!("Expected transport.dcid == 0, got {}", envelope.transport.dcid),
        );
    }
    if envelope.transport.sdp.trim().is_empty() {
        warn!("Rejected Skydive offer with empty SDP");
        return error_response(
            StatusCode::BAD_REQUEST,
            "empty_sdp",
            "WebRTC offer SDP must not be empty.",
        );
    }

    let offer_sdp = envelope.transport.sdp;
    let mut offer_meta = BootstrapSessionOffer::from_wire(
        envelope.session,
        envelope.transport.instant_connect,
    );
    if offer_meta.submission_id.is_none() {
        offer_meta.submission_id = embedded_input_submission_id;
    }
    let instant_connect = offer_meta.instant_connect;
    let has_history = offer_meta.history.is_some();
    let checkpoint_rev = offer_meta.state_checkpoint.as_ref().map(|c| c.revision);
    let snapshot_rev = offer_meta.state_snapshot.as_ref().map(|s| s.revision);
    let has_initial_input = offer_meta
        .input
        .as_ref()
        .is_some_and(|items| !items.is_empty());
    let has_submission_id = offer_meta.submission_id.is_some();

    info!(
        path = %uri.path(),
        body_bytes = body.len(),
        instant_connect,
        has_history,
        ?checkpoint_rev,
        ?snapshot_rev,
        has_initial_input,
        has_submission_id,
        advertised_events = event_version(&headers),
        reasoning_effort = %offer_meta.reasoning_effort,
        "Accepted Skydive bootstrap offer; negotiating WebRTC SDP"
    );

    match accept_webrtc_session_with_ice_scope(
        offer_sdp,
        offer_meta,
        &state.config,
        Arc::clone(&state.backend),
        state.loopback_only,
    )
    .await
    {
        Ok((session_id, answer_sdp)) => {
            info!(
                %session_id,
                instant_connect,
                answer_sdp_bytes = answer_sdp.len(),
                status = 201,
                "Returning HTTP 201 Created WebRTC SDP answer"
            );
            let answer = BootstrapAnswerEnvelope {
                session: BootstrapAnswerSessionWire {
                    id: session_id,
                    ..Default::default()
                },
                transport: BootstrapAnswerTransportWire {
                    transport_type: "webrtc".to_string(),
                    sdp: answer_sdp,
                },
            };
            capture_http("POST", &uri, body.len(), 201, Some(&answer));
            // CRITICAL: MUST return HTTP 201 Created (`StatusCode::CREATED`), never 200 OK!
            (StatusCode::CREATED, Json(answer)).into_response()
        }
        Err(e) => {
            warn!(error = %e, "Failed negotiating Skydive WebRTC offer");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "webrtc_negotiation_failed",
                format!("WebRTC negotiation failed: {e}"),
            )
        }
    }
}
#[cfg(test)]
mod capture_tests {
    use super::*;

    #[test]
    fn metadata_file_contains_only_allowlisted_fields() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let uri: Uri = "/realtime/sd?token=private".parse().unwrap();
        write_http_metadata(&dir, "POST", &uri, 123, 201, 456).unwrap();
        let bytes = std::fs::read(dir.join("http_metadata.jsonl")).unwrap();
        let files = std::fs::read_dir(&dir).unwrap().count();
        std::fs::remove_dir_all(dir).unwrap();
        assert_eq!(files, 1);
        let mut row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(row["ts_unix_ms"].is_u64());
        row.as_object_mut().unwrap().remove("ts_unix_ms");
        assert_eq!(
            row,
            json!({
                "method": "POST", "path": "/realtime/sd", "request_bytes": 123,
                "response_status": 201, "response_bytes": 456
            })
        );
    }
}

#[cfg(test)]
mod version_tests {
    use super::*;
    use axum::http::header::USER_AGENT;

    #[test]
    fn detects_simulator_event_version_not_app_version() {
        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static("Skydive/1.0 (macOS) SkydiveEvents/1"));
        assert_eq!(event_version(&headers), "v1");
    }

    #[test]
    fn newer_version_is_not_a_v1_prefix_match() {
        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static("Skydive/1 SkydiveEvents/10"));
        assert_eq!(event_version(&headers), "other");
    }

    #[test]
    fn ambiguous_version_is_unknown() {
        let mut headers = HeaderMap::new();
        headers.append(USER_AGENT, HeaderValue::from_static("SkydiveEvents/1"));
        headers.append(USER_AGENT, HeaderValue::from_static("SkydiveEvents/2"));
        assert_eq!(event_version(&headers), "unknown");
    }
}
