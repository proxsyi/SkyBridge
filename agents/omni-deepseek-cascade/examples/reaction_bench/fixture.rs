//! Offline scripted model plus an agent server, both on random loopback ports.
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::{http::header::CONTENT_TYPE, routing::post, Router};
use sky_bridge_agent_server::build_agent_router;
use sky_bridge_agent_server::config::{
    AgentServerConfig, SecretApiKey, DEFAULT_FRAME_SETTLE_THRESHOLD,
    DEFAULT_FRESH_FRAME_TIMEOUT_MS, DEFAULT_JPEG_QUALITY, DEFAULT_MAX_CUA_TURNS,
    DEFAULT_MAX_SETTLE_MS, DEFAULT_SLIDING_WINDOW_IMAGES, DEFAULT_TRACE_MAX_SESSIONS,
};
use sky_bridge_agent_server::providers::{CoordinateSpace, ProviderId, VoiceProtocol};
use tokio::{net::TcpListener, task::JoinHandle};

/// Stops the agent server and the scripted model when dropped.
pub struct Server {
    pub port: u16,
    pub ticket: String,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Reserve before dispatch. Neither cancellation nor a failed response refunds admission.
pub(super) fn limited(app: Router, path: &'static str, ticket: String, limit: usize) -> Router {
    use axum::extract::Request;
    use axum::http::{header::AUTHORIZATION, Method, StatusCode};
    use axum::middleware::{from_fn, Next};
    use std::sync::atomic::AtomicUsize;

    let expected = format!("Bearer {ticket}");
    let remaining = Arc::new(AtomicUsize::new(limit));
    app.layer(from_fn(move |mut request: Request, next: Next| {
        let permitted = request.method() == Method::POST
            && request.uri().path_and_query().map(|p| p.as_str()) == Some(path)
            && request.headers().get_all(AUTHORIZATION).iter().count() == 1
            && request.headers()[AUTHORIZATION].as_bytes() == expected.as_bytes()
            && remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok();
        async move {
            if !permitted {
                return Err(StatusCode::UNAUTHORIZED);
            }
            request.headers_mut().remove(AUTHORIZATION);
            Ok(next.run(request).await)
        }
    }))
}

/// The model clicks `target` once, then finishes. `dirty` adds a wrong click before the hit and a
/// duplicate after it.
pub async fn start(target: (i32, i32), dirty: bool) -> anyhow::Result<Server> {
    serve(script(target, dirty), "fixture").await
}

pub async fn local(port: std::num::NonZeroU16, model: &str) -> anyhow::Result<Server> {
    serve(crate::relay::router(port, model)?, model).await
}

pub(super) fn script(target: (i32, i32), dirty: bool) -> Router {
    let hit = format!("move{},{}\nclick left\n", target.0, target.1);
    let actions = if dirty {
        format!("move16,16\nclick left\n{hit}{hit}")
    } else {
        hit
    };
    let acted = Arc::new(AtomicBool::new(false));
    Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let content = if acted.swap(true, Ordering::Relaxed) {
                "finish\n".to_owned()
            } else {
                actions.clone()
            };
            async move {
                let event = serde_json::json!({"choices": [{
                    "index": 0, "delta": {"content": content}, "finish_reason": "stop"
                }]});
                (
                    [(CONTENT_TYPE, "text/event-stream")],
                    format!("data: {event}\n\ndata: [DONE]\n\n"),
                )
            }
        }),
    )
}

async fn serve(app: Router, name: &str) -> anyhow::Result<Server> {
    anyhow::ensure!(
        [
            "SKY_BRIDGE_NOTES_DIR",
            "SKY_BRIDGE_HTTP_METADATA_DIR",
            "SKY_BRIDGE_CHANNEL_METADATA_DIR",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy"
        ]
        .iter()
        .all(|key| std::env::var_os(key).is_none()),
        "unset SKY_BRIDGE_NOTES_DIR and metadata/proxy overrides before running the fixture"
    );
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let model_addr = listener.local_addr()?;
    let model_ticket = uuid::Uuid::new_v4().to_string();
    let app = limited(app, "/v1/chat/completions", model_ticket.clone(), 2);
    let model = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    // Owns the model task already, so a failed agent start still stops it.
    let mut server = Server {
        port: 0,
        ticket: uuid::Uuid::new_v4().to_string(),
        tasks: vec![model],
    };

    let config = AgentServerConfig {
        native_interaction: true,
        execution_feedback: true,
        tell_model_to_stop: true,
        host: Ipv4Addr::LOCALHOST.into(),
        port: 0,
        tls_cert: None,
        tls_key: None,
        provider: ProviderId::OpenAiCompatible,
        voice_protocol: VoiceProtocol::None,
        speech_helper: None,
        coordinate_space: CoordinateSpace::Pixels,
        dashscope_api_key: SecretApiKey::new(model_ticket),
        dashscope_http_url: format!("http://{model_addr}/v1/chat/completions"),
        cua_model: name.to_owned(),
        guardian: None,
        frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
        max_settle_ms: DEFAULT_MAX_SETTLE_MS,
        fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
        sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
        jpeg_quality: DEFAULT_JPEG_QUALITY,
        max_cua_turns: DEFAULT_MAX_CUA_TURNS,
        json_logs: false,
        trace_dir: None,
        trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
    };
    config.validate()?;
    let (router, _backend) = build_agent_router(config)?;
    let router = limited(router, "/realtime/sd?dcid=0", server.ticket.clone(), 1);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    server.port = listener.local_addr()?.port();
    server.tasks.push(tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    }));
    Ok(server)
}
