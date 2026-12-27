//! Offline scripted model plus an agent server, both on random loopback ports.
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::{http::header::CONTENT_TYPE, routing::post, Router};
use sky_bridge_agent_server::config::{
    AgentServerConfig, SecretApiKey, DEFAULT_FRAME_SETTLE_THRESHOLD,
    DEFAULT_FRESH_FRAME_TIMEOUT_MS, DEFAULT_JPEG_QUALITY, DEFAULT_MAX_CUA_TURNS,
    DEFAULT_MAX_SETTLE_MS, DEFAULT_SLIDING_WINDOW_IMAGES, DEFAULT_TRACE_MAX_SESSIONS,
};
use sky_bridge_agent_server::providers::{CoordinateSpace, ProviderId, VoiceProtocol};
use sky_bridge_agent_server::spawn_ephemeral_server;
use tokio::{net::TcpListener, task::JoinHandle};

/// Stops the agent server and the scripted model when dropped.
pub struct Server {
    pub port: u16,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// The model clicks `target` once, then finishes. `dirty` adds a wrong click before the hit and a
/// duplicate after it.
pub async fn start(target: (i32, i32), dirty: bool) -> anyhow::Result<Server> {
    anyhow::ensure!(
        ["SKY_BRIDGE_NOTES_DIR", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]
            .iter()
            .all(|key| std::env::var_os(key).is_none()),
        "unset SKY_BRIDGE_NOTES_DIR and HTTP/ALL proxy variables before running the offline fixture"
    );
    let hit = format!("move{},{}\nclick left\n", target.0, target.1);
    let actions = if dirty {
        format!("move16,16\nclick left\n{hit}{hit}")
    } else {
        hit
    };
    let acted = Arc::new(AtomicBool::new(false));
    let app = Router::new().route(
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
    );
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let model_addr = listener.local_addr()?;
    let model = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    // Owns the model task already, so a failed agent start still stops it.
    let mut server = Server {
        port: 0,
        tasks: vec![model],
    };

    let (addr, _backend, agent) = spawn_ephemeral_server(AgentServerConfig {
        host: Ipv4Addr::LOCALHOST.into(),
        port: 0,
        tls_cert: None,
        tls_key: None,
        provider: ProviderId::OpenAiCompatible,
        voice_protocol: VoiceProtocol::None,
        speech_helper: None,
        coordinate_space: CoordinateSpace::Pixels,
        dashscope_api_key: SecretApiKey::new(""),
        dashscope_http_url: format!("http://{model_addr}/v1/chat/completions"),
        cua_model: "fixture".to_owned(),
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
    })
    .await?;
    server.port = addr.port();
    server.tasks.push(agent);
    Ok(server)
}
