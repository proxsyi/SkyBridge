pub mod anthropic_client;
pub mod config;
pub mod cua_client;
mod native_codex;
pub const CODEX_LOCAL: &str = "codex://local";
pub use native_codex::{
    models as codex_models, probe as probe_codex, CodexModel, CodexModelSettings, CodexSettings,
    usage_limited as codex_usage_limited, SharedCodexSettings,
};
pub mod deepseek_client;
mod guardian;
pub mod local_speech;
pub mod model_check;
pub mod model_trace;
pub mod orchestrator;
pub mod providers;
mod realtime;
mod realtime_socket;
mod realtime_wire;
#[cfg(test)]
mod realtime_tests;
mod resource_log;
pub mod spoken_intent;
mod text_context;

use crate::config::AgentServerConfig;
use crate::orchestrator::CascadeOrchestratorBackend;
use crate::resource_log::{log_resource_usage, SessionTracker};
use anyhow::Result;
use axum::Router;
use sky_bridge_protocol::{axum_router, serve_router, GatewayConfig};
use sky_bridge_server_kit::build_trace_api_router;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::{JoinHandle, JoinSet};

/// Convert `AgentServerConfig` into `sky_bridge_protocol::GatewayConfig`.
pub fn build_gateway_config(config: &AgentServerConfig) -> GatewayConfig {
    GatewayConfig {
        host: config.host.to_string(),
        port: config.port,
        tls_cert_path: config.tls_cert.clone(),
        tls_key_path: config.tls_key.clone(),
        ice_urls: Vec::new(),
        udp_mux_port: None,
    }
}

/// Construct the Axum signaling router (plus `/skybridge/v1/trajectories` read-only query API when
/// `--trace-dir` is enabled) and `CascadeOrchestratorBackend`.
pub fn build_agent_router(
    config: AgentServerConfig,
) -> Result<(Router, Arc<CascadeOrchestratorBackend>)> {
    let (router, backend, _) = build_router(config, false)?;
    Ok((router, backend))
}

type RouterParts = (
    Router,
    Arc<CascadeOrchestratorBackend>,
    Option<Arc<SessionTracker>>,
);

fn build_router(config: AgentServerConfig, track_sessions: bool) -> Result<RouterParts> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let gw_cfg = build_gateway_config(&config);
    let trace_dir = config.trace_dir.clone();
    let backend = Arc::new(CascadeOrchestratorBackend::new(config)?);
    let tracker = track_sessions.then(|| Arc::new(SessionTracker::new(backend.clone())));
    let mut router = match &tracker {
        Some(tracker) => axum_router(tracker.clone(), gw_cfg),
        None => axum_router(backend.clone(), gw_cfg),
    };
    if let Some(dir) = trace_dir {
        router = router.merge(build_trace_api_router(dir));
    }
    Ok((router, backend, tracker))
}

/// Run the pure Agent Server HTTP/HTTPS + WebRTC signaling endpoint (and standard trajectory API) until shutdown.
/// `resource_log_seconds` turns on the resource usage log.
pub async fn run_server(
    config: AgentServerConfig,
    resource_log_seconds: Option<u64>,
) -> Result<()> {
    let gw_cfg = build_gateway_config(&config);
    let (router, _backend, tracker) = build_router(config, resource_log_seconds.is_some())?;
    // Dropping the set stops the task when the server stops.
    let mut background = JoinSet::new();
    if let (Some(seconds), Some(tracker)) = (resource_log_seconds, tracker) {
        background.spawn(log_resource_usage(Duration::from_secs(seconds), tracker));
    }
    serve_router(gw_cfg, router).await
}

/// Spawn an HTTP+WebRTC server bound to `config.host:config.port` (pass `port = 0` for an
/// ephemeral localhost port in E2E tests) and return `(bound_addr, backend, join_handle)`.
pub async fn spawn_ephemeral_server(
    config: AgentServerConfig,
) -> Result<(SocketAddr, Arc<CascadeOrchestratorBackend>, JoinHandle<()>)> {
    let bind_target = config.bind_addr();
    let (router, backend) = build_agent_router(config)?;
    let listener = TcpListener::bind(bind_target).await?;
    let local_addr = listener.local_addr()?;
    let join = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok((local_addr, backend, join))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        SecretApiKey, CUA_MODEL, DEFAULT_FRAME_SETTLE_THRESHOLD, DEFAULT_FRESH_FRAME_TIMEOUT_MS,
        DEFAULT_JPEG_QUALITY, DEFAULT_MAX_CUA_TURNS, DEFAULT_MAX_SETTLE_MS,
        DEFAULT_SLIDING_WINDOW_IMAGES, DEFAULT_TRACE_MAX_SESSIONS,
    };
    use crate::providers::{CoordinateSpace, ProviderId, VoiceProtocol};
    use axum::body::Body;
    use axum::http::Response;
    use axum::routing::post;
    use sky_bridge_protocol::sim_client::{
        RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient,
    };
    use sky_bridge_protocol::{CommandUpdate, Point, ServerWireEvent, TaskState};
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// JSON logs of every test in this program. Tests read only their own session.
    static LOGS: std::sync::Mutex<Vec<u8>> = std::sync::Mutex::new(Vec::new());

    struct LogWriter;

    impl std::io::Write for LogWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            LOGS.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn capture_logs() {
        let _ = tracing_subscriber::fmt()
            .json()
            .with_env_filter("info,sky_bridge_agent_server=debug")
            .with_writer(|| LogWriter)
            .try_init();
    }

    /// Fields of the lifecycle events of one session, oldest first.
    fn lifecycle_events(session_id: &str) -> Vec<serde_json::Value> {
        String::from_utf8_lossy(&LOGS.lock().unwrap())
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].take())
            .filter(|event| event["session_id"] == session_id && event["stage"].is_string())
            .collect()
    }

    /// Streams video until the task logs this stage, then returns all events of the session.
    async fn wait_for_stage(
        sim: &SkyBridgeSimClient,
        task_id: u64,
        stage: &str,
    ) -> Vec<serde_json::Value> {
        for i in 0..200 {
            let events = lifecycle_events(sim.session_id());
            if events
                .iter()
                .any(|event| event["stage"] == stage && event["task_id"] == task_id)
            {
                return events;
            }
            let rgb = vec![(80 + (i % 10)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &rgb, None).await;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        panic!("task {task_id} never logged {stage}");
    }

    /// Every end logged for a task, as `stage reason`.
    fn task_ends(events: &[serde_json::Value], task_id: u64) -> Vec<String> {
        events
            .iter()
            .filter(|event| event["task_id"] == task_id)
            .filter_map(|event| {
                let stage = event["stage"].as_str()?;
                let ends = [
                    "cua_task_completed",
                    "cua_task_failed",
                    "cua_task_cancelled",
                    "cua_task_replaced",
                ];
                ends.contains(&stage)
                    .then(|| format!("{stage} {}", event["reason"].as_str().unwrap()))
            })
            .collect()
    }

    fn assert_no_private_text(events: &[serde_json::Value], private: &[&str]) {
        for event in events {
            let text = event.to_string().to_lowercase();
            for word in private {
                assert!(
                    !text.contains(&word.to_lowercase()),
                    "private text in trace"
                );
            }
        }
    }

    /// The app dies in the middle of a task and connects again before the server has noticed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_reconnecting_never_resumes_the_interrupted_task() {
        capture_logs();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let bodies = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = bodies.clone();
        // The first goal clicks forever. The second clicks once and finishes.
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |body: axum::body::Bytes| {
                let body = String::from_utf8_lossy(&body).into_owned();
                let mut bodies = seen.lock().unwrap();
                let second = bodies.iter().filter(|b| b.contains("Second goal")).count();
                let reply = if body.contains("Second goal") && second > 0 {
                    "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"
                } else {
                    "data: {\"choices\":[{\"delta\":{\"content\":\"move500,500\\nclick left\\n\"}}]}\n\n"
                };
                bodies.push(body);
                let items = vec![(20, reply), (0, "data: [DONE]\n\n")];
                async move {
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
            cua_model: "fixture".to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: 10_000,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let connect = |executor: &Arc<RecordingActionExecutor>, snapshot| {
            SkyBridgeSimClient::connect(
                SimConnectOptions {
                    base_url: format!("http://{addr}"),
                    state_snapshot: snapshot,
                    ..SimConnectOptions::default()
                },
                executor.clone(),
            )
        };
        let camera = |sim: Arc<SkyBridgeSimClient>| async move {
            for i in 0u32.. {
                let rgb = vec![60 + (i % 8) as u8; 640 * 360 * 3];
                let _ = sim.send_video_frame_rgb24(640, 360, &rgb, None).await;
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        };

        // The first app runs apart from the server, so it can stop without saying goodbye.
        let first_app = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let first_actions = Arc::new(RecordingActionExecutor::default());
        let first = first_app
            .spawn(connect(&first_actions, None))
            .await
            .unwrap()
            .unwrap();
        let first_id = first.session_id().to_owned();
        let first = Arc::new(first);
        first_app.spawn(camera(first.clone()));
        first.send_text_prompt("First goal").await.unwrap();
        for _ in 0..200 {
            if !first_actions.clicks.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        assert!(!first_actions.clicks.lock().unwrap().is_empty());
        drop(first);
        first_app.shutdown_background();

        let interrupted = sky_bridge_protocol::TaskRecord::new_active(
            1,
            "First goal",
            "First goal",
            sky_bridge_protocol::TaskSource::Typed,
            None,
        );
        let snapshot = sky_bridge_protocol::TaskStateSnapshot {
            revision: 1,
            next_task_id: 2,
            tasks: vec![interrupted],
            ..Default::default()
        };
        let actions = Arc::new(RecordingActionExecutor::default());
        let sim = Arc::new(connect(&actions, Some(snapshot)).await.unwrap());
        let video = tokio::spawn(camera(sim.clone()));

        // The old session ends by itself, and until then nothing of it reaches the new one.
        let gone = std::time::Instant::now();
        let mut old = lifecycle_events(&first_id);
        while !old.iter().any(|event| event["stage"] == "session_closed") {
            assert!(
                gone.elapsed() < Duration::from_secs(30),
                "the old session never ended"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            old = lifecycle_events(&first_id);
        }
        assert_eq!(task_ends(&old, 1), ["cua_task_cancelled session_closed"]);
        let requests = bodies.lock().unwrap().len();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(bodies.lock().unwrap().len(), requests, "the old task still runs");
        assert!(actions.updates.lock().await.is_empty());
        let mut closed_old_task = false;
        while let Ok(event) = sim.server_events_rx.lock().await.try_recv() {
            if let ServerWireEvent::MemoryUpdate {
                update: Some(update),
                ..
            } = event
            {
                closed_old_task |= update
                    .upsert_tasks
                    .iter()
                    .any(|task| task.id == 1 && task.state == TaskState::Done);
            }
        }
        assert!(closed_old_task, "the app still shows the old task as running");

        // A new instruction starts from the new screen and knows nothing of the old task.
        sim.send_text_prompt("Second goal").await.unwrap();
        for _ in 0..200 {
            if !task_ends(&lifecycle_events(sim.session_id()), 2).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        assert_eq!(
            task_ends(&lifecycle_events(sim.session_id()), 2),
            ["cua_task_completed model_finished"]
        );
        assert_eq!(actions.clicks.lock().unwrap().len(), 1);
        assert!(bodies.lock().unwrap()[requests..]
            .iter()
            .all(|body| !body.contains("First goal")));
        video.abort();
        server_task.abort();
    }

    /// The model server fails twice before the first reply, while the app sends video only when
    /// asked. Every retry must show the model a screen captured after the failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_failed_requests_are_retried_with_a_newer_screen() {
        capture_logs();
        let trace_root = std::env::temp_dir().join(format!("retry-{}", uuid::Uuid::new_v4()));
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let bodies = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
        let seen = bodies.clone();
        // Seven clicks and a finish use up the limit of eight turns, so retries must not count.
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |body: axum::body::Bytes| {
                let mut bodies = seen.lock().unwrap();
                bodies.push(serde_json::from_slice(&body).unwrap());
                let (status, content) = match bodies.len() {
                    1 => (429, ""),
                    2 => (503, ""),
                    3..=9 => (200, "move500,500\nclick left\n"),
                    _ => (200, "finish\n"),
                };
                let event = serde_json::json!({"choices": [{"delta": {"content": content}}]});
                async move {
                    Response::builder()
                        .status(status)
                        .body(Body::from(format!("data: {event}\n\ndata: [DONE]\n\n")))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
            cua_model: "fixture".to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: 5_000,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: 8,
            json_logs: false,
            trace_dir: Some(trace_root.clone()),
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();
        let rgb = vec![40u8; 640 * 360 * 3];
        let first_frame = sim
            .send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        sim.send_text_prompt("Click the button").await.unwrap();

        // Capture time of each later frame, with the number of requests made before it.
        let mut frames = Vec::<(usize, i64)>::new();
        let (mut last_requests, mut old_asks) = (0, 0);
        for i in 0..1_000 {
            let requests = bodies.lock().unwrap().len();
            let asks = executor
                .updates
                .lock()
                .await
                .iter()
                .filter(|(_, update)| {
                    matches!(
                        update,
                        CommandUpdate::Ready {
                            command: sky_bridge_protocol::CommandPayload::Inspect {},
                            ..
                        }
                    )
                })
                .count();
            if requests != last_requests {
                (last_requests, old_asks) = (requests, asks);
            }
            if requests >= 3 || asks > old_asks {
                let rgb = vec![(40 + 50 * requests.min(3) + i % 8) as u8; 640 * 360 * 3];
                let ntp = sim
                    .send_video_frame_rgb24(640, 360, &rgb, None)
                    .await
                    .unwrap();
                frames.push((requests, ntp));
            }
            if !task_ends(&lifecycle_events(sim.session_id()), 1).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let events = lifecycle_events(sim.session_id());
        assert_eq!(task_ends(&events, 1), ["cua_task_completed model_finished"]);
        assert_eq!(executor.clicks.lock().unwrap().len(), 7);
        let shown: Vec<_> = events
            .iter()
            .filter(|event| event["stage"] == "cua_turn_start")
            .map(|event| event["capture_ntp_ms"].as_i64().unwrap())
            .collect();
        assert_eq!(shown.len(), 10);
        assert_eq!(shown[0], first_frame);
        for failures in [1, 2] {
            assert!(
                frames.contains(&(failures, shown[failures])),
                "request {} shows a screen from before the failure",
                failures + 1
            );
        }

        // The requests differ only in the screen, so a failure leaves nothing in the history.
        let mut bodies = bodies.lock().unwrap().clone();
        let screens: Vec<_> = bodies[..3]
            .iter_mut()
            .map(|body| {
                let current = body["messages"].as_array_mut().unwrap().last_mut().unwrap();
                current["content"][1]["image_url"]["url"].take()
            })
            .collect();
        assert!(screens[0].is_string() && screens[0] != screens[1] && screens[1] != screens[2]);
        assert!(bodies[0] == bodies[1] && bodies[1] == bodies[2]);

        let turns: Vec<_> = events
            .iter()
            .filter(|event| event["stage"] == "cua_turn_done")
            .collect();
        let outcomes: Vec<_> = turns.iter().map(|turn| &turn["outcome"]).collect();
        assert_eq!(outcomes[..2], ["retried", "retried"]);
        assert!(
            outcomes.len() == 10 && outcomes[2..].iter().all(|outcome| *outcome == "completed")
        );
        for turn in &turns[..2] {
            assert!(turn["frame_wait_ms"].is_number() && turn["turn_ms"].is_number());
            for missing in ["ttft_ms", "first_command_ms", "first_result_ms", "total_ms"] {
                assert!(
                    turn.get(missing).is_none(),
                    "{missing} did not happen: {turn}"
                );
            }
        }

        let _ = sim.close().await;
        for _ in 0..200 {
            let events = lifecycle_events(sim.session_id());
            if events
                .iter()
                .any(|event| event["stage"] == "session_closed")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let session = std::fs::read_dir(&trace_root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let trace = std::fs::read_to_string(session.path().join("cua_turns.jsonl")).unwrap();
        let statuses: Vec<_> = trace
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .map(|turn| turn["response"]["status"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(statuses.len(), 10);
        assert!(statuses[0].starts_with("retried: CUA HTTP 429"));
        assert!(statuses[1].starts_with("retried: CUA HTTP 503"));
        let _ = std::fs::remove_dir_all(&trace_root);
        server_task.abort();
    }

    /// The user moves the mouse during a retry wait, and the app sends no new frame at first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_a_missing_frame_during_a_retry_does_not_fail_the_task() {
        capture_logs();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let attempt = seen.fetch_add(1, Ordering::SeqCst);
                let first = attempt == 0;
                let content = if attempt == 1 { "press f1\n" } else { "finish\n" };
                let event = serde_json::json!({"choices": [{"delta": {"content": content}}]});
                async move {
                    Response::builder()
                        .status(if first { 503 } else { 200 })
                        .body(Body::from(format!("data: {event}\n\ndata: [DONE]\n\n")))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
            cua_model: "fixture".to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: 8,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            Arc::new(RecordingActionExecutor::default()),
        )
        .await
        .unwrap();
        let rgb = vec![40u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        sim.send_text_prompt("Press F1").await.unwrap();
        while requests.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sim.send_input_nack().await.unwrap();

        let outcomes = || -> Vec<String> {
            lifecycle_events(sim.session_id())
                .iter()
                .filter(|event| event["stage"] == "cua_turn_done")
                .map(|event| event["outcome"].as_str().unwrap().to_owned())
                .collect()
        };
        for i in 0..400 {
            if !task_ends(&lifecycle_events(sim.session_id()), 1).is_empty() {
                break;
            }
            // The app sends video again only after one attempt went without a frame.
            if outcomes().len() >= 2 {
                let rgb = vec![(80 + i % 10) as u8; 640 * 360 * 3];
                let _ = sim.send_video_frame_rgb24(640, 360, &rgb, None).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let outcomes = outcomes();
        assert_eq!(outcomes[..2], ["retried", "retried"]);
        assert_eq!(requests.load(Ordering::SeqCst), outcomes.len() - 1);
        assert_eq!(
            task_ends(&lifecycle_events(sim.session_id()), 1),
            ["cua_task_completed model_finished"]
        );
        let _ = sim.close().await;
        server_task.abort();
    }

    /// The user moves the mouse while the first Realtime handshake is open, and the app sends no
    /// video for a while. The retired screen must not be sent, and the task must wait for a new one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn realtime_resample_after_video_gap() {
        realtime_video_gap(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn realtime_video_loss_releases_drag() {
        realtime_video_gap(true).await;
    }

    async fn realtime_video_gap(drag: bool) {
        use crate::config::CliArgs;
        use crate::realtime_tests::{created, delta, done, next_event, send};
        use clap::Parser;
        use futures_util::StreamExt;

        async fn until(what: &str, ready: impl Fn() -> bool) {
            for _ in 0..500 {
                if ready() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("timed out waiting: {what}");
        }

        capture_logs();
        let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", provider.local_addr().unwrap());
        let args = CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--no-model-trace",
            "--api-key", "loopback-only", "--env-file", "/dev/null",
        ]);
        let mut cfg = AgentServerConfig::from_cli(args).unwrap();
        cfg.fresh_frame_timeout_ms = DEFAULT_FRESH_FRAME_TIMEOUT_MS;
        let (router, _backend, tracker) = build_router(cfg, true).unwrap();
        let tracker = tracker.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move { axum::serve(listener, router).await });
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();
        until("session tracked", || !tracker.open_sessions().is_empty()).await;
        let handle = tracker.open_sessions().pop().unwrap();
        let events = || lifecycle_events(sim.session_id());
        let stage_count =
            |stage: &str| events().iter().filter(|event| event["stage"] == stage).count();

        let rgb = vec![40u8; 640 * 360 * 3];
        let retired = sim
            .send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        until("first frame", || handle.latest_frame_unfiltered().is_some()).await;
        sim.send_text_prompt(if drag { "Start a drag" } else { "Press F1" }).await.unwrap();

        // Hold the WebSocket upgrade until the sampled frame has been retired.
        let (stream, _) = tokio::time::timeout(Duration::from_secs(5), provider.accept())
            .await
            .expect("the agent never connected")
            .unwrap();
        until("first sample", || stage_count("cua_turn_start") == 1).await;
        if drag {
            use sky_bridge_protocol::CommandPayload;
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let request = tokio::time::timeout(Duration::from_secs(5), next_event(&mut socket, &provider))
                .await.unwrap();
            let tag = request["event_id"].as_str().unwrap();
            send(&mut socket, created("drag", tag)).await;
            send(&mut socket, delta("drag", "drag left\n")).await;
            // Retire the only picture after the press, before the next sample.
            until("drag started", || executor.updates.try_lock().is_ok_and(|updates| {
                updates.iter().any(|(_, update)| matches!(update, CommandUpdate::Ready {
                    command: CommandPayload::Hold { .. } | CommandPayload::Drag { .. }, ..
                }))
            })).await;
            sim.send_input_nack().await.unwrap();
            until("frame retired", || handle.min_fresh_ntp_ms() > retired).await;
            send(&mut socket, done("drag", tag, "completed", "drag left\n")).await;
            until("task failed", || !task_ends(&events(), 1).is_empty()).await;
            assert_eq!(task_ends(&events(), 1), ["cua_task_failed no_screen_frame"]);
            assert_eq!(stage_count("cua_turn_start"), 1);
            // The lifecycle log is local. Check ordering on the wire, not callback timing.
            let releases = tokio::time::timeout(Duration::from_secs(3), async {
                let mut rx = sim.server_events_rx.lock().await;
                let mut count = 0;
                while let Some(event) = rx.recv().await {
                    match event {
                        ServerWireEvent::ComputerCommands { updates, .. } => {
                            count += updates.iter().filter(|update| matches!(update,
                                CommandUpdate::Ready { command: CommandPayload::Release {}, .. }
                            )).count();
                        }
                        ServerWireEvent::Error { error } => {
                            assert_eq!(error.code.as_deref(), Some("no_screen_frame"));
                            return count;
                        }
                        _ => {}
                    }
                }
                panic!("closed before failure");
            }).await.unwrap();
            assert_eq!(releases, 1, "drag must be released before failure");
            let _ = sim.close().await;
            server_task.abort();
            return;
        }
        sim.send_input_nack().await.unwrap();
        until("frame retired", || handle.min_fresh_ntp_ms() > retired).await;
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        until("refusal", || stage_count("cua_turn_done") == 1).await;

        // Longer than the usual fresh frame timeout, shorter than the 5 s startup window.
        let early = tokio::time::timeout(Duration::from_secs(2), socket.next()).await;
        assert!(early.is_err(), "the provider got a message during the video gap");
        assert_eq!(
            task_ends(&events(), 1),
            Vec::<String>::new(),
            "the task ended during the video gap"
        );

        let rgb = vec![160u8; 640 * 360 * 3];
        let fresh = sim
            .send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        let request =
            tokio::time::timeout(Duration::from_secs(5), next_event(&mut socket, &provider))
                .await
                .expect("no request after video returned");
        assert_eq!(request["type"], "response.create");
        assert_eq!(request.to_string().matches("\"input_image\"").count(), 1);
        let shown: Vec<_> = events()
            .iter()
            .filter(|event| event["stage"] == "cua_turn_start")
            .map(|event| event["capture_ntp_ms"].as_i64().unwrap())
            .collect();
        assert_eq!(shown, [retired, fresh]);

        let tag = request["event_id"].as_str().unwrap();
        send(&mut socket, created("fresh", tag)).await;
        send(&mut socket, delta("fresh", "press f1\n")).await;
        send(&mut socket, done("fresh", tag, "completed", "press f1\n")).await;
        until("recovered turn", || stage_count("cua_turn_done") >= 2).await;
        let outcomes: Vec<_> = events()
            .iter()
            .filter(|event| event["stage"] == "cua_turn_done")
            .map(|event| event["outcome"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(outcomes[..2], ["retried", "completed"]);
        // The app runs the command only because it names the fresh frame.
        assert!(executor.updates.lock().await.iter().any(|(_, update)| matches!(
            update,
            CommandUpdate::Ready { input_video_capture_ntp_ms: Some(ntp), command, .. }
                if *ntp == fresh
                    && matches!(command, sky_bridge_protocol::CommandPayload::Press { .. })
        )));
        let _ = sim.close().await;
        server_task.abort();
    }

    /// The model server returns HTTP 503. A new instruction and then a stop arrive while
    /// the loop waits to try again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_ending_a_task_during_a_retry_wait_sends_no_further_request() {
        capture_logs();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let app = Router::new().route(
            "/v1/messages",
            post(move |_: axum::body::Bytes| {
                seen.fetch_add(1, Ordering::SeqCst);
                async { axum::http::StatusCode::SERVICE_UNAVAILABLE }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Anthropic,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{mock_addr}/v1/messages"),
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
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            Arc::new(RecordingActionExecutor::default()),
        )
        .await
        .unwrap();
        let count = |stage: &str, task_id: u64| {
            lifecycle_events(sim.session_id())
                .iter()
                .filter(|event| event["stage"] == stage && event["task_id"] == task_id)
                .count()
        };

        // The wait after the third failure is 1.6 s, long enough to act within it.
        for (task_id, prompt) in [(1, "First goal"), (2, "Second goal")] {
            sim.send_text_prompt(prompt).await.unwrap();
            for i in 0..400 {
                if count("cua_turn_done", task_id) == 3 {
                    break;
                }
                let rgb = vec![(80 + (i % 10)) as u8; 640 * 360 * 3];
                let _ = sim.send_video_frame_rgb24(640, 360, &rgb, None).await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            assert_eq!(count("cua_turn_done", task_id), 3);
        }
        let stopped = std::time::Instant::now();
        sim.send_text_prompt("  ").await.unwrap();
        wait_for_stage(&sim, 2, "cua_task_cancelled").await;
        assert!(stopped.elapsed() < Duration::from_millis(1_500));

        tokio::time::sleep(Duration::from_millis(3_000)).await;
        assert_eq!(requests.load(Ordering::SeqCst), 6);
        assert_eq!(
            (count("cua_turn_start", 1), count("cua_turn_start", 2)),
            (3, 3)
        );
        let events = lifecycle_events(sim.session_id());
        assert_eq!(task_ends(&events, 1), ["cua_task_replaced new_instruction"]);
        assert_eq!(
            task_ends(&events, 2),
            ["cua_task_cancelled empty_instruction"]
        );
        let _ = sim.close().await;
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_replaced_and_closed_tasks_end_exactly_once() {
        capture_logs();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        // The model never answers, so every task is still running when something ends it.
        let app = Router::new().route(
            "/v1/chat/completions",
            post(|| async { std::future::pending::<String>().await }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            Arc::new(RecordingActionExecutor::default()),
        )
        .await
        .unwrap();

        sim.send_text_prompt("First secret").await.unwrap();
        wait_for_stage(&sim, 1, "cua_turn_start").await;
        sim.send_text_prompt("Second secret").await.unwrap();
        wait_for_stage(&sim, 2, "cua_turn_start").await;
        // A blank instruction stops the task without starting another.
        sim.send_text_prompt("  ").await.unwrap();
        wait_for_stage(&sim, 2, "cua_task_cancelled").await;
        sim.send_text_prompt("Third secret").await.unwrap();
        wait_for_stage(&sim, 3, "cua_turn_start").await;
        sim.send_client_event(&sky_bridge_protocol::ClientWireEvent::SessionClose {
            event_id: "close".into(),
        })
        .await
        .unwrap();
        wait_for_stage(&sim, 3, "cua_task_cancelled").await;
        let events = wait_for_stage(&sim, 3, "cua_turn_done").await;

        assert_eq!(task_ends(&events, 1), ["cua_task_replaced new_instruction"]);
        assert_eq!(
            task_ends(&events, 2),
            ["cua_task_cancelled empty_instruction"]
        );
        assert_eq!(task_ends(&events, 3), ["cua_task_cancelled session_closed"]);
        let turns: Vec<_> = events
            .iter()
            .filter(|event| event["stage"] == "cua_turn_done")
            .collect();
        assert_eq!(turns.len(), 3);
        for turn in turns {
            assert_eq!(turn["outcome"], "cancelled");
            assert!(turn["frame_wait_ms"].is_number() && turn["turn_ms"].is_number());
            for missing in ["ttft_ms", "first_command_ms", "first_result_ms", "total_ms"] {
                assert!(
                    turn.get(missing).is_none(),
                    "{missing} did not happen: {turn}"
                );
            }
        }
        assert_no_private_text(&events, &["secret"]);
        let _ = sim.close().await;
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_closed_loop_click_and_3phase_livetyping_zero_stale_context() {
        capture_logs();
        let mock_llm = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = mock_llm.local_addr().unwrap();
        let turn_counter = Arc::new(AtomicUsize::new(0));
        let server_turns = turn_counter.clone();
        let thinking = Arc::new(AtomicUsize::new(0));
        let observed = thinking.clone();

        let llm_app = Router::new().route(
            "/compatible-mode/v1/chat/completions",
            post(move |body: axum::body::Bytes| {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                if request["enable_thinking"] == true {
                    observed.fetch_add(1, Ordering::SeqCst);
                }
                let server_turns = server_turns.clone();
                async move {
                    let turn = server_turns.fetch_add(1, Ordering::SeqCst) + 1;
                    let stream = async_stream_chunks(if turn == 1 {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"move528,314\\nclick left\\ntext hello \"}}]}\n\n"),
                            (8, "data: {\"choices\":[{\"delta\":{\"content\":\"skydive rust\\nbad_private_fragment\\nclick left\\n\"}}],\"usage\":{\"prompt_tokens\":1920,\"completion_tokens\":14,\"prompt_tokens_details\":{\"cached_tokens\":1856,\"image_tokens\":407}}}\n\n"),
                            (2, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}],\"usage\":{\"prompt_tokens\":2400,\"completion_tokens\":2,\"prompt_tokens_details\":{\"cached_tokens\":2330,\"image_tokens\":814}}}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    });
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(stream))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_llm, llm_app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("unit_test_placeholder_key"),
            dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
            cua_model: CUA_MODEL.to_owned(),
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

        let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();

        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                reasoning_effort: "high".into(),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        // Stream initial 640x360 video frame with STIME\x03 SEI before sending prompt
        let rgb_frame1 = vec![64u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb_frame1, Some((100, 100)))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        sim.send_text_prompt("Click center and type hello skydive rust")
            .await
            .unwrap();

        // Pump fresh post-action frames while watching `server_events_rx` for `TaskState::Done`!
        let mut saw_input_accepted = false;
        let mut saw_task_active = false;
        let mut saw_task_done = false;
        // Liveness signal (`computer.inspect.started`) observed per CUA turn, so
        // Skydive's frontend has evidence of progress during slow model turns.
        let mut inspect_started: Vec<i64> = Vec::new();
        for i in 0..40 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let rgb_next = vec![(80 + (i % 10)) as u8; 640 * 360 * 3];
            let _ = sim
                .send_video_frame_rgb24(640, 360, &rgb_next, Some((528, 314)))
                .await;

            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                match ev {
                    ServerWireEvent::InputAccepted { delivery, .. } => {
                        assert_eq!(delivery, "inference_transport");
                        saw_input_accepted = true;
                    }
                    ServerWireEvent::ComputerInspectStarted {
                        input_video_capture_ntp_ms,
                    } => {
                        inspect_started.push(input_video_capture_ntp_ms);
                    }
                    ServerWireEvent::MemoryUpdate {
                        update: Some(mutation),
                        ..
                    } => {
                        if mutation
                            .upsert_tasks
                            .iter()
                            .any(|t| t.state == TaskState::Active)
                        {
                            saw_task_active = true;
                        }
                        if mutation
                            .upsert_tasks
                            .iter()
                            .any(|t| t.state == TaskState::Done)
                        {
                            saw_task_done = true;
                        }
                    }
                    _ => {}
                }
            }
            if saw_task_done {
                break;
            }
        }

        assert_eq!(thinking.load(Ordering::SeqCst), turn_counter.load(Ordering::SeqCst));
        assert!(saw_input_accepted, "expected input.accepted receipt");
        assert!(saw_task_active, "expected active TaskRecord in memory.update");
        assert!(saw_task_done, "expected done TaskRecord in memory.update");
        assert_eq!(*executor.typed_text.lock().unwrap(), "hello skydive rust");
        let clicks = executor.clicks.lock().unwrap().clone();
        assert_eq!(clicks.len(), 1);
        assert_eq!(clicks[0].1, Point { x: 528, y: 314 });
        assert_eq!(clicks[0].2, "left");

        // Verify 3-phase LiveTyping (`begin` -> `delta` -> `ready`) occurred!
        let updates = executor.updates.lock().await;
        assert!(updates.iter().any(|(_, u)| matches!(
            u,
            CommandUpdate::Begin { command_type, .. } if command_type == "computer.text"
        )));
        assert!(updates.iter().any(|(_, u)| matches!(
            u,
            CommandUpdate::Delta { field, .. } if field == "text"
        )));

        // The whole task can be followed in the logs, from arrival to one end.
        let events = wait_for_stage(&sim, 1, "cua_task_completed").await;
        let at = |stage: &str| {
            events
                .iter()
                .position(|event| event["stage"] == stage)
                .unwrap_or_else(|| panic!("no {stage} event"))
        };
        let steps = [
            "session_ready",
            "instruction_received",
            "cua_task_started",
            "cua_turn_start",
            "model_first_response",
            "first_command_sent",
            "cua_turn_done",
            "cua_task_completed",
        ];
        assert!(steps.windows(2).all(|pair| at(pair[0]) < at(pair[1])));
        assert!(steps[1..]
            .iter()
            .all(|stage| events[at(stage)]["task_id"] == 1));
        // One computer.inspect.started liveness event per CUA turn, carrying that
        // turn's exact capture_ntp_ms (same value logged at cua_turn_start).
        let turn_start_captures: Vec<i64> = events
            .iter()
            .filter(|event| event["stage"] == "cua_turn_start")
            .map(|event| event["capture_ntp_ms"].as_i64().unwrap())
            .collect();
        assert_eq!(
            inspect_started, turn_start_captures,
            "expected a computer.inspect.started liveness event per CUA turn"
        );
        assert_eq!(task_ends(&events, 1), ["cua_task_completed model_finished"]);
        let turns: Vec<_> = events
            .iter()
            .filter(|event| event["stage"] == "cua_turn_done")
            .collect();
        // The steps follow each other, so together they cannot take longer than the turn.
        let parts: f64 = [
            "frame_wait_ms",
            "ttft_ms",
            "first_command_ms",
            "first_result_ms",
        ]
        .iter()
        .map(|part| turns[0][*part].as_f64().unwrap())
        .sum();
        assert!(parts <= turns[0]["turn_ms"].as_f64().unwrap() + 0.1);
        let last = turns.last().unwrap();
        assert!(last["ttft_ms"].is_number());
        assert!(last.get("first_command_ms").is_none() && last.get("first_result_ms").is_none());
        // Parser warnings have no session id or stage. Check the unique fixture across
        // all captured lines, including the debug event for the completed response.
        let logs = String::from_utf8(LOGS.lock().unwrap().clone()).unwrap();
        assert!(logs.contains("dropping malformed og line"));
        assert!(logs.contains("response_bytes"));
        assert!(
            !logs.contains("bad_private_fragment") && !logs.contains("move528"),
            "private model output in trace"
        );
        let model_host = llm_addr.to_string();
        assert_no_private_text(
            &events,
            &["click center", "hello", "move528", "unit_test", &model_host],
        );

        let _ = sim.close().await;
        server_task.abort();
    }

    fn async_stream_chunks(
        items: Vec<(u64, &'static str)>,
    ) -> impl futures_util::Stream<Item = std::result::Result<bytes::Bytes, Infallible>> {
        futures_util::stream::unfold(items.into_iter(), |mut iter| async move {
            let (delay_ms, payload) = iter.next()?;
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Some((Ok(bytes::Bytes::from_static(payload.as_bytes())), iter))
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_mid_typing_input_nack_emits_cancelled_and_recovers_post_fence() {
        capture_logs();
        let mock_llm = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = mock_llm.local_addr().unwrap();
        let turn_counter = Arc::new(AtomicUsize::new(0));
        let server_turns = turn_counter.clone();

        let llm_app = Router::new().route(
            "/compatible-mode/v1/chat/completions",
            post(move |_body: axum::body::Bytes| {
                let server_turns = server_turns.clone();
                async move {
                    let turn = server_turns.fetch_add(1, Ordering::SeqCst) + 1;
                    let items = if turn == 1 {
                        // Start LiveTyping without finishing `\n`, holding SSE open so client can barge in with `input.nack`!
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"text streaming before nack\"}}]}\n\n"),
                            (800, "data: [DONE]\n\n"),
                        ]
                    } else if turn == 2 {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"move200,150\\nclick left\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_llm, llm_app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("unit_test_placeholder_key"),
            dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
            cua_model: CUA_MODEL.to_owned(),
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

        let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        let rgb = vec![100u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;

        sim.send_text_prompt("Type long essay").await.unwrap();

        // Wait until `begin` (`computer.text`) arrives, then immediately send `computer.input.nack`!
        let mut saw_begin = false;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(15)).await;
            if executor.updates.lock().await.iter().any(|(_, u)| {
                matches!(u, CommandUpdate::Begin { command_type, .. } if command_type == "computer.text")
            }) {
                saw_begin = true;
                break;
            }
        }
        assert!(saw_begin, "expected LiveTyping op=begin before nack");

        sim.send_input_nack().await.unwrap();

        // Verify server immediately emitted `op: "cancelled"`!
        let mut saw_cancelled = false;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::ComputerCommands { updates, .. } = ev {
                    if updates
                        .iter()
                        .any(|u| matches!(u, CommandUpdate::Cancelled { .. }))
                    {
                        saw_cancelled = true;
                    }
                }
            }
            if saw_cancelled {
                break;
            }
        }
        assert!(saw_cancelled, "expected immediate op=cancelled on input.nack");

        // Wait >55 ms so new frame satisfies `retiredPictureNTP + 51`, then send replacement prompt!
        tokio::time::sleep(Duration::from_millis(60)).await;
        sim.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim.send_text_prompt("Click recovery button").await.unwrap();

        let mut recovered_done = false;
        for i in 0..30 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let rgb_next = vec![(110 + (i % 5)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &rgb_next, None).await;
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        recovered_done = true;
                    }
                }
            }
            if recovered_done {
                break;
            }
        }
        assert!(recovered_done, "expected replacement task after nack to finish cleanly");
        assert_eq!(executor.clicks.lock().unwrap().len(), 1);
        assert_eq!(executor.clicks.lock().unwrap()[0].1, Point { x: 200, y: 150 });
        let events = wait_for_stage(&sim, 2, "cua_task_completed").await;
        assert_eq!(
            task_ends(&events, 1),
            ["cua_task_cancelled computer.input.nack"]
        );
        assert_eq!(task_ends(&events, 2), ["cua_task_completed model_finished"]);

        let _ = sim.close().await;
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_post_submit_return_key_input_nack_does_not_abort_typed_task() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        let call_idx = Arc::new(AtomicUsize::new(0));
        let mock_llm = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = mock_llm.local_addr().unwrap();
        let idx_clone = Arc::clone(&call_idx);
        let llm_app = Router::new().route(
            "/compatible-mode/v1/chat/completions",
            post(move || {
                let idx_c = Arc::clone(&idx_clone);
                async move {
                    let c = idx_c.fetch_add(1, Ordering::SeqCst);
                    let items: Vec<(u64, &'static str)> = if c == 0 {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"move320,640\\nclick left\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_llm, llm_app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("unit_test_placeholder_key"),
            dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
            cua_model: CUA_MODEL.to_owned(),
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

        let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        // Reproduce exact real Skydive.app sequence:
        // 1. User submits `"打开chrome"` (`input.text.append`) before first H.264 frame arrives.
        // 2. +3 ms later, user's Return key release / trackpad touch triggers `computer.input.nack`.
        // 3. +64 ms later, first 1024x664 H.264 STIME frame arrives.
        sim.send_text_prompt("打开chrome").await.unwrap();
        tokio::time::sleep(Duration::from_millis(3)).await;
        sim.send_input_nack().await.unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;

        let rgb = vec![120u8; 1024 * 664 * 3];
        sim.send_video_frame_rgb24(1024, 664, &rgb, None)
            .await
            .unwrap();

        let mut task_done = false;
        for i in 0..40 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let rgb_next = vec![(125 + (i % 4)) as u8; 1024 * 664 * 3];
            let _ = sim.send_video_frame_rgb24(1024, 664, &rgb_next, None).await;
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        task_done = true;
                    }
                }
            }
            if task_done {
                break;
            }
        }
        assert!(
            task_done,
            "typed task must complete cleanly without getting aborted by post-submit Return key computer.input.nack"
        );
        assert_eq!(executor.clicks.lock().unwrap().len(), 1);
        assert_eq!(executor.clicks.lock().unwrap()[0].1, Point { x: 320, y: 640 });

        let _ = sim.close().await;
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_cold_typed_initial_input_triggers_inspect_and_completes() {
        capture_logs();
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        let call_idx = Arc::new(AtomicUsize::new(0));
        let mock_llm = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = mock_llm.local_addr().unwrap();
        let idx_clone = Arc::clone(&call_idx);
        let llm_app = Router::new().route(
            "/compatible-mode/v1/chat/completions",
            post(move || {
                let idx_c = Arc::clone(&idx_clone);
                async move {
                    let c = idx_c.fetch_add(1, Ordering::SeqCst);
                    let items: Vec<(u64, &'static str)> = if c == 0 {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"move320,640\\nclick left\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_llm, llm_app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("unit_test_placeholder_key"),
            dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
            cua_model: CUA_MODEL.to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            // Leave a loaded machine time to answer the inspect after the click.
            fresh_frame_timeout_ms: 5_000,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: DEFAULT_MAX_CUA_TURNS,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        };

        let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        // Connect with `initial_input = Some(["打开chrome"])` and send ZERO video frames until
        // the server sends `CommandPayload::Inspect {}` (`computer.inspect`), matching real
        // `Skydive.app` `v26.1214.1002552` cold typed-only behavior!
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                initial_input: Some(vec!["打开chrome".to_owned()]),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        let first_inspect = tokio::time::timeout(Duration::from_secs(2), async {
            let mut rx = sim.server_events_rx.lock().await;
            while let Some(event) = rx.recv().await {
                if let ServerWireEvent::ComputerCommands { updates, .. } = event {
                    for update in updates {
                        if let CommandUpdate::Ready {
                            command: sky_bridge_protocol::CommandPayload::Inspect {},
                            input_video_capture_ntp_ms, ..
                        } = update {
                            return input_video_capture_ntp_ms;
                        }
                    }
                }
            }
            panic!("closed before inspect");
        }).await.unwrap();
        assert_eq!(first_inspect, None, "cannot reference an unseen picture");
        // Send exactly one new frame per inspect, and none otherwise.
        let mut sent = Vec::<i64>::new();
        let ends = tokio::time::timeout(Duration::from_secs(20), async {
            let mut rx = sim.server_events_rx.lock().await;
            let mut inspects = vec![first_inspect];
            let done = 'task: loop {
                for seen in inspects.drain(..) {
                    let rgb = vec![100 + (sent.len() % 20) as u8; 1024 * 664 * 3];
                    let capture = sim
                        .send_video_frame_rgb24(1024, 664, &rgb, None)
                        .await
                        .unwrap();
                    if let Some(seen) = seen {
                        assert!(sent.contains(&seen), "inspect references an unknown picture");
                        assert!(capture > seen, "inspect must be answered with a newer picture");
                    }
                    sent.push(capture);
                }
                match rx.recv().await.expect("closed without task completion") {
                    ServerWireEvent::ComputerCommands { updates, .. } => {
                        for update in updates {
                            if let CommandUpdate::Ready {
                                command: sky_bridge_protocol::CommandPayload::Inspect {},
                                input_video_capture_ntp_ms, ..
                            } = update {
                                inspects.push(input_video_capture_ntp_ms);
                            }
                        }
                    }
                    ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                        for task in update.upsert_tasks {
                            if task.state == TaskState::Done {
                                break 'task task;
                            }
                        }
                    }
                    _ => {}
                }
            };
            assert_eq!(done.reason, None, "cold typed task failed");
            // The end is logged just after the app hears that the task is done.
            loop {
                let ends = task_ends(&lifecycle_events(sim.session_id()), done.id);
                if !ends.is_empty() {
                    break ends;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cold typed-only session must complete before the deadline");
        assert_eq!(ends, ["cua_task_completed model_finished"]);
        assert!(sent.len() >= 2, "the finish needs a picture taken after the click");
        assert_eq!(executor.clicks.lock().unwrap().len(), 1);
        assert_eq!(executor.clicks.lock().unwrap()[0].1, Point { x: 320, y: 640 });
        let _ = sim.close().await;

        // Without video, the error must arrive before completion, with no inference.
        let before = call_idx.load(Ordering::SeqCst);
        let silent = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                initial_input: Some(vec!["private request".to_owned()]),
                ..SimConnectOptions::default()
            },
            Arc::new(RecordingActionExecutor::default()),
        ).await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), async {
            let mut rx = silent.server_events_rx.lock().await;
            let mut errors = Vec::new();
            while let Some(event) = rx.recv().await {
                match event {
                    ServerWireEvent::Error { error } => errors.push(error.message),
                    ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                        for task in update.upsert_tasks {
                            if task.state == TaskState::Done {
                                assert_eq!(errors, ["Screen frame timed out."]);
                                assert_eq!(task.reason.as_deref(), Some("Screen frame timed out."));
                                assert_eq!(task.request, "private request");
                                return;
                            }
                        }
                    }
                    _ => {}
                }
            }
            panic!("closed without task completion");
        }).await.unwrap();
        assert_eq!(call_idx.load(Ordering::SeqCst), before);
        let _ = silent.close().await;
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_screen_notes_ink_shapes_and_upsert_files_sync() {
        let mock_llm = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = mock_llm.local_addr().unwrap();
        let turn_counter = Arc::new(AtomicUsize::new(0));
        let server_turns = turn_counter.clone();

        let llm_app = Router::new().route(
            "/compatible-mode/v1/chat/completions",
            post(move |_body: axum::body::Bytes| {
                let server_turns = server_turns.clone();
                async move {
                    let turn = server_turns.fetch_add(1, Ordering::SeqCst) + 1;
                    let items = if turn == 1 {
                        vec![
                            (
                                0,
                                "data: {\"choices\":[{\"delta\":{\"content\":\"bg on #1D4ED8\\ntext1 14 320,110:计算结果：5,754\\ncircle 500,300,60 stroke #FF3B30 width 3\\npen4 #10B981 4 200,200 280,240\\n\"}}]}\n\n",
                            ),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_llm, llm_app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("unit_test_placeholder_key"),
            dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
            cua_model: CUA_MODEL.to_owned(),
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

        let notes_dir = std::env::temp_dir().join(format!(
            "skydive_safe_notes_{}",
            uuid::Uuid::new_v4().simple()
        ));
        let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                context: format!(
                    "Screen 640×360.\nDefault text1 SIZE=14\nDefault save folder: \"{}\"",
                    notes_dir.display()
                ),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        let rgb = vec![96u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim.send_text_prompt("在屏幕上圈出并打印笔记：计算结果：5,754")
            .await
            .unwrap();

        let mut saw_task_done = false;
        let mut saw_any_upsert_files = false;
        for i in 0..40 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let rgb_next = vec![(100 + (i % 6)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &rgb_next, None).await;
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if !m.upsert_files.is_empty() {
                        saw_any_upsert_files = true;
                    }
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        saw_task_done = true;
                    }
                }
            }
            if saw_task_done {
                break;
            }
        }

        assert!(saw_task_done, "expected task completion");
        assert!(
            !saw_any_upsert_files,
            "Agent must NEVER pollute Skydive.app primary.sqlite3 with unencrypted upsert_files"
        );
        let saved_md = std::fs::read_to_string(notes_dir.join("note-task-1.md")).unwrap();
        assert!(saved_md.contains("计算结果：5,754"));
        let _ = std::fs::remove_dir_all(&notes_dir);

        let updates = executor.updates.lock().await;
        assert!(updates.iter().any(|(_, u)| matches!(
            u,
            CommandUpdate::Ready {
                command: sky_bridge_protocol::CommandPayload::Ink { tool, text: Some(t), .. },
                ..
            } if tool == "text1" && t == "计算结果：5,754"
        )));
        assert!(updates.iter().any(|(_, u)| matches!(
            u,
            CommandUpdate::Ready {
                command: sky_bridge_protocol::CommandPayload::Circle { radius, .. },
                ..
            } if *radius == 60
        )));

        let _ = sim.close().await;
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_peer_error_feedback_and_video_backed_model_trace() {
        let trace_root = std::env::temp_dir().join(format!(
            "skydive_e2e_trace_{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mock_llm = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = mock_llm.local_addr().unwrap();
        let turn_counter = Arc::new(AtomicUsize::new(0));
        let server_turns = turn_counter.clone();
        let turn2_body_captured = Arc::new(tokio::sync::Mutex::new(String::new()));
        let turn2_cap_clone = turn2_body_captured.clone();

        let llm_app = Router::new().route(
            "/compatible-mode/v1/chat/completions",
            post(move |body: axum::body::Bytes| {
                let server_turns = server_turns.clone();
                let turn2_cap_clone = turn2_cap_clone.clone();
                async move {
                    let turn = server_turns.fetch_add(1, Ordering::SeqCst) + 1;
                    let items = if turn == 1 {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"hotkey spotlight\\nsleep 120\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else if turn == 2 {
                        *turn2_cap_clone.lock().await =
                            String::from_utf8_lossy(&body).into_owned();
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"move320,340\\nclick left\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_llm, llm_app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("sk-unit-test-secret-credential"),
            dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
            cua_model: CUA_MODEL.to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: DEFAULT_MAX_CUA_TURNS,
            json_logs: false,
            trace_dir: Some(trace_root.clone()),
            trace_max_sessions: 5,
        };

        let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        use sky_bridge_protocol::sim_client::ActionExecutor;
        use sky_bridge_protocol::{CommandPayload, CommandResultItem, CommandUpdate};

        // The recorder does not sleep. Send the error before the hotkey result.
        #[derive(Default)]
        struct HotkeyFixture {
            recorder: RecordingActionExecutor,
            pending: tokio::sync::Mutex<Option<String>>,
            sent: tokio::sync::Notify,
        }
        #[async_trait::async_trait]
        impl ActionExecutor for HotkeyFixture {
            async fn on_preview_or_delta(&self, update: &CommandUpdate) {
                self.recorder.on_preview_or_delta(update).await;
            }

            async fn execute_ready(
                &self,
                id: &str,
                ntp: Option<i64>,
                command: &CommandPayload,
            ) -> CommandResultItem {
                if matches!(command, CommandPayload::Hotkey { .. }) {
                    *self.pending.lock().await = Some(id.to_owned());
                    tokio::time::timeout(Duration::from_secs(2), self.sent.notified())
                        .await
                        .expect("hotkey error was not injected");
                }
                self.recorder.execute_ready(id, ntp, command).await
            }
        }
        let executor = Arc::new(HotkeyFixture::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        let rgb = vec![72u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim.send_text_prompt("打开 Chrome").await.unwrap();

        let mut task_done = false;
        for i in 0..50 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            if let Some(id) = executor.pending.lock().await.take() {
                sim.send_client_event(&sky_bridge_protocol::ClientWireEvent::Error {
                    event_id: "err_spot_1".into(),
                    code: "command_failed".into(),
                    command_id: Some(id),
                    message: Some(
                        "Could not execute spotlight: Enable spotlight in System Settings".into(),
                    ),
                    observed_at_ntp_ms: 0,
                })
                .await
                .unwrap();
                executor.sent.notify_one();
            }
            let rgb_next = vec![(80 + (i % 8)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &rgb_next, None).await;
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        task_done = true;
                    }
                }
            }
            if task_done {
                break;
            }
        }
        assert!(task_done, "task must recover after PeerError and complete cleanly");
        let t2_req = turn2_body_captured.lock().await.clone();
        assert!(
            t2_req.contains("Could not execute spotlight: Enable spotlight in System Settings"),
            "Turn 2 prompt must include Turn 1 Client PeerError diagnostic"
        );

        let _ = sim.close().await;
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Verify the standard /skybridge/v1/trajectories HTTP endpoint returns this session!
        let http_client = reqwest::Client::builder().no_proxy().build().unwrap();
        let list_resp: serde_json::Value = http_client
            .get(format!("http://{server_addr}/skybridge/v1/trajectories"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list_resp["ok"], true);
        let sessions = list_resp["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 1);
        let folder_name = sessions[0]["folder_name"].as_str().unwrap().to_owned();
        let detail_resp: serde_json::Value = http_client
            .get(format!("http://{server_addr}/skybridge/v1/trajectories/{folder_name}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(detail_resp["detail"]["cua_turns"].as_array().unwrap().len(), 3);

        server_task.abort();

        let session_dirs: Vec<_> = std::fs::read_dir(&trace_root)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        assert_eq!(session_dirs.len(), 1);
        let sdir = &session_dirs[0];
        assert!(sdir.join("session_meta.json").is_file());
        let jsonl = std::fs::read_to_string(sdir.join("cua_turns.jsonl")).unwrap();
        assert!(!jsonl.contains("data:image/jpeg;base64,"));
        assert!(!jsonl.contains("sk-unit-test-secret-credential"));
        assert_eq!(jsonl.lines().count(), 3);

        let _ = std::fs::remove_dir_all(&trace_root);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn guardian_model_reviews_compiled_actions_before_dispatch() {
        check_guardian_dispatch(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn guardian_session_resolves_each_proposal_independently() {
        check_guardian_dispatch(true).await;
    }

    async fn check_guardian_dispatch(attached: bool) {
        use clap::Parser;
        use sky_bridge_protocol::guardian::{ConfirmResolver, ConfirmScope};
        use serde_json::{json, Value};
        use sky_bridge_protocol::CommandPayload;

        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1/chat/completions", mock.local_addr().unwrap());
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let recorded = recorded.clone();
                async move {
                    let mut requests = recorded.lock().unwrap();
                    requests.push(body);
                    let content = match requests.len() {
                        1 => "text hello\nclick left\npress return\n",
                        2 if !attached => r#"{"decision":"allow"}"#,
                        _ => r#"{"decision":"confirm"}"#,
                    };
                    axum::Json(json!({
                        "model": requests.last().unwrap()["model"],
                        "choices": [{"index": 0, "finish_reason": "stop",
                            "message": {"role": "assistant", "content": content}}]
                    }))
                }
            }),
        );
        let service = tokio::spawn(async move { axum::serve(mock, app).await.unwrap() });
        let args = crate::config::CliArgs::try_parse_from([
            "agent",
            "--provider",
            "openai-compatible",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--cua-base-url",
            &endpoint,
            "--cua-model",
            "planner",
            "--api-key",
            "fixture",
            "--voice-model",
            "none",
            "--no-model-trace",
            "--env-file",
            "/dev/null",
            "--guardian-endpoint",
            &endpoint,
            "--guardian-model",
            "reviewer",
        ])
        .unwrap();
        let cfg = AgentServerConfig::from_cli(args).unwrap();
        #[derive(Default)]
        struct Decisions(std::sync::Mutex<Vec<String>>);
        #[async_trait::async_trait]
        impl ConfirmResolver for Decisions {
            async fn await_decision(&self, _: &str) -> bool { false }

            async fn await_proposal(
                &self,
                id: &str,
                scope: &ConfirmScope,
                commands: &[CommandPayload],
            ) -> bool {
                assert!(scope.is_live());
                self.0.lock().unwrap().push(id.to_owned());
                matches!(commands, [CommandPayload::Text { text }] if text == "hello")
            }
        }
        let decisions = Arc::new(Decisions::default());
        let gateway = build_gateway_config(&cfg);
        let mut backend = CascadeOrchestratorBackend::new(cfg).unwrap();
        if attached {
            backend = backend.with_guardian_confirm_resolver(decisions.clone());
        }
        let router = axum_router(Arc::new(backend), gateway);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let first = if attached { "confirm" } else { "allow" };
        let mut checks = Vec::new();
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..Default::default()
            },
            Arc::new(RecordingActionExecutor::default()),
        )
        .await
        .unwrap();
        sim.send_text_prompt("Type hello").await.unwrap();
        let mut outcomes = Vec::new();
        let mut actions = Vec::new();
        let mut failed = false;
        tokio::time::timeout(Duration::from_secs(8), async {
            let mut rx = sim.server_events_rx.lock().await;
            let mut frames = tokio::time::interval(Duration::from_millis(40));
            let rgb = vec![64u8; 640 * 360 * 3];
            loop {
                tokio::select! {
                    _ = frames.tick() => { sim.send_video_frame_rgb24(640, 360, &rgb, None).await.unwrap(); },
                    event = rx.recv() => match event.unwrap() {
                        ServerWireEvent::ComputerSafetyFinished { outcome, check_id, .. } => {
                            checks.push(check_id);
                            outcomes.push(outcome);
                        },
                        ServerWireEvent::ComputerCommands { updates, .. } => for update in updates {
                            match update {
                                CommandUpdate::Ready { command: CommandPayload::Inspect {}, .. } => {},
                                CommandUpdate::Ready { command, .. } => {
                                    assert_eq!(outcomes, [first]);
                                    actions.push(command);
                                }
                                _ => panic!("unexpected partial command"),
                            }
                        },
                        ServerWireEvent::Error { .. } => failed = true,
                        ServerWireEvent::MemoryUpdate { update: Some(update), .. }
                            if update.upsert_tasks.iter().any(|t| t.state == TaskState::Done) => break,
                        _ => {}
                    }
                }
            }
        }).await.unwrap();
        let _ = sim.close().await;
        server.abort();
        service.abort();
        assert!(failed);
        assert_eq!(outcomes, [first, "confirm"]);
        if attached {
            assert_ne!(checks[0], checks[1]);
            assert_eq!(*decisions.0.lock().unwrap(), checks);
        }
        assert_eq!(
            actions,
            [CommandPayload::Text {
                text: "hello".into()
            }]
        );
        let requests = calls.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0]["model"], "planner");
        for (body, action) in requests[1..].iter().zip([
            json!(actions[0]),
            json!({"type":"computer.click","button":"left"}),
        ]) {
            assert_eq!(body["model"], "reviewer");
            assert_eq!(body["stream"], false);
            assert!(body.get("tools").is_none());
            assert_eq!(body["messages"].as_array().unwrap().len(), 2);
            let evidence: Value =
                serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
            assert_eq!(
                evidence,
                json!({"request":"Type hello","commands":[action]})
            );
        }
    }

    #[test]
    fn guardian_model_rejects_a_different_mount() {
        use clap::Parser;
        let args = crate::config::CliArgs::try_parse_from([
            "agent",
            "--provider",
            "openai-compatible",
            "--env-file",
            "/dev/null",
            "--voice-model",
            "none",
            "--cua-base-url",
            "http://127.0.0.1/a/v1",
            "--cua-model",
            "planner",
            "--guardian-model",
            "planner",
            "--guardian-endpoint",
            "http://127.0.0.1/b/v1/chat/completions",
        ])
        .unwrap();
        let error = AgentServerConfig::from_cli(args).unwrap_err();
        assert!(error.to_string().contains("Guardian endpoint"));
    }

    /// A stream cut mid-turn must not leave a key held or partial text typed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_truncated_stream_releases_hold_and_cancels_typing() {
        check_interrupted_stream(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inference_stall_releases_hold_and_cancels_typing_without_replay() {
        check_interrupted_stream(true, false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replacement_after_dispatch_warns_without_replaying_unfinished_text() {
        check_interrupted_stream(true, true).await;
    }

    async fn check_interrupted_stream(stall: bool, replace: bool) {
        use sky_bridge_protocol::sim_client::ActionExecutor;
        use sky_bridge_protocol::{CommandPayload, CommandResultItem, CommandUpdate};
        /// Reports the hold late, so cleanup starts before the client confirms it.
        struct SlowHold(Arc<RecordingActionExecutor>);
        #[async_trait::async_trait]
        impl ActionExecutor for SlowHold {
            async fn on_preview_or_delta(&self, update: &CommandUpdate) {
                self.0.on_preview_or_delta(update).await;
            }
            async fn execute_ready(
                &self,
                id: &str,
                ntp: Option<i64>,
                command: &CommandPayload,
            ) -> CommandResultItem {
                if matches!(command, CommandPayload::Hold { .. }) {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                }
                self.0.execute_ready(id, ntp, command).await
            }
        }
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let (followup_tx, mut followup_rx) = tokio::sync::mpsc::channel::<String>(1);
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |body: axum::body::Bytes| {
                let followup = seen.fetch_add(1, Ordering::SeqCst) > 0;
                if followup {
                    // Only the first follow-up body matters, so a full channel is fine.
                    let _ = followup_tx.try_send(String::from_utf8_lossy(&body).into_owned());
                }
                async move {
                    let mut items = vec![(0, "data: {\"choices\":[{\"delta\":{\"content\":\"hold command\\ntext unfinished words\"}}]}\n\n")];
                    if followup {
                        items = vec![(0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")];
                    }
                    if stall && !followup {
                        items.extend([(2_000, ": keepalive\n\ndata: {\"choices\":[]}\n\n"); 12]);
                    }
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::default(),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            Arc::new(SlowHold(executor.clone())),
        )
        .await
        .unwrap();
        let rgb = vec![64u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim.send_text_prompt("Hold then type").await.unwrap();

        let (mut held, mut released, mut cancelled) = (false, false, false);
        let mut errors = Vec::new();
        let mut done = false;
        let mut replaced = false;
        let polls = if stall && !replace { 600 } else { 80 };
        for i in 0..polls {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let next = vec![(70 + (i % 8)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &next, None).await;
            for (_, update) in executor.updates.lock().await.iter() {
                if let CommandUpdate::Ready { command, .. } = update {
                    held |= matches!(command, CommandPayload::Hold { .. });
                    released |= held && matches!(command, CommandPayload::Release {});
                }
            }
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                match ev {
                    ServerWireEvent::Error { error } => {
                        let expected = if replace { "outcome_not_verified" } else { "model_turn_failed" };
                        assert_eq!(error.code.as_deref(), Some(expected));
                        errors.push(error.message);
                    }
                    ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                        for task in update.upsert_tasks {
                            if task.state != TaskState::Done {
                                continue;
                            }
                            if replace {
                                if task.request != "Check the current screen" {
                                    continue;
                                }
                                let reason = "The result could not be verified.";
                                assert_eq!(errors, [reason]);
                                assert_eq!(task.reason.as_deref(), Some(reason));
                            }
                            done = true;
                        }
                        if stall && !replace && done {
                            assert_eq!(errors, ["Model output stalled. Actions may have taken effect."]);
                        }
                    }
                    ServerWireEvent::ComputerCommands { updates, .. } => {
                        cancelled |= updates.iter().any(|u| matches!(u, CommandUpdate::Cancelled { .. }));
                    }
                    _ => {}
                }
            }
            drop(rx);
            if replace && held && !replaced {
                assert!(!done && errors.is_empty());
                assert_eq!(requests.load(Ordering::SeqCst), 1);
                sim.send_text_prompt("Check the current screen").await.unwrap();
                replaced = true;
            }
            if held && released && cancelled && done {
                break;
            }
        }
        if replace {
            assert!(replaced && done);
            assert_eq!(errors, ["The result could not be verified."]);
            assert_eq!(requests.load(Ordering::SeqCst), 3, "original and two finish replies");
        } else {
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            assert!(done);
            let expected = if stall {
                "Model output stalled. Actions may have taken effect."
            } else {
                "Model request failed. Actions may have taken effect."
            };
            assert_eq!(errors, [expected]);

            sim.send_text_prompt("Check the current screen").await.unwrap();
        }
        let body = tokio::time::timeout(Duration::from_secs(5), async {
            let mut frames = tokio::time::interval(Duration::from_millis(30));
            let mut shade = 90u8;
            loop {
                tokio::select! {
                    body = followup_rx.recv() => break body.unwrap(),
                    _ = frames.tick() => {
                        shade = 90 + (shade + 1) % 8;
                        let next = vec![shade; 640 * 360 * 3];
                        let _ = sim.send_video_frame_rgb24(640, 360, &next, None).await;
                    }
                }
            }
        })
        .await
        .expect("follow-up request was not sent");
        assert!(body.contains("Check the current screen"));
        assert!(!body.contains("unfinished words"));
        assert!(
            body.contains(if replace {
                "Interrupted after dispatch; effects uncertain, do not replay"
            } else {
                "Stream failed after dispatch; effects uncertain, do not replay"
            }),
            "follow-up request must warn about the interrupted turn"
        );
        assert_eq!((held, released, cancelled), (true, true, true));
        assert!(executor.typed_text.lock().unwrap().is_empty());
        let _ = sim.close().await;
        server_task.abort();
    }

    /// A cut-off reply runs its complete lines but never the unfinished one, and a reply cut off
    /// before any text is retried with feedback instead of counting as done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_cut_off_replies_drop_unfinished_line_and_are_retried() {
        use sky_bridge_protocol::{CommandPayload, CommandUpdate};
        for (complete, partial, first_reason, expected_presses) in [
            ("press a\n", "press f1", "length", 1),
            ("", "text unfinished words", "length", 0),
            ("press a\n", "", "length", 1),
            ("press a\n", "press f2", "incomplete", 1),
        ] {
            let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mock_addr = mock.local_addr().unwrap();
            let bodies = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
            let seen = bodies.clone();
            let app = Router::new().route(
                "/v1/chat/completions",
                post(move |body: axum::body::Bytes| {
                    let seen = seen.clone();
                    async move {
                        let mut seen = seen.lock().await;
                        seen.push(String::from_utf8_lossy(&body).into_owned());
                        let (content, reason) = match seen.len() {
                            1 => (format!("{complete}{partial}"), first_reason),
                            2 => (String::new(), "length"),
                            _ => ("finish\n".to_owned(), "stop"),
                        };
                        let event = serde_json::json!({"choices": [{
                            "delta": {"content": content}, "finish_reason": reason
                        }]});
                        format!("data: {event}\n\ndata: [DONE]\n\n")
                    }
                }),
            );
            tokio::spawn(async move {
                let _ = axum::serve(mock, app).await;
            });
            let cfg = AgentServerConfig {
                host: "127.0.0.1".parse().unwrap(),
                port: 0,
                tls_cert: None,
                tls_key: None,
                provider: ProviderId::Local,
                voice_protocol: VoiceProtocol::None,
                speech_helper: None,
                coordinate_space: CoordinateSpace::Auto,
                dashscope_api_key: SecretApiKey::default(),
                dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
            };
            let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
            let executor = Arc::new(RecordingActionExecutor::default());
            let sim = SkyBridgeSimClient::connect(
                SimConnectOptions {
                    base_url: format!("http://{addr}"),
                    ..SimConnectOptions::default()
                },
                executor.clone(),
            )
            .await
            .unwrap();
            let rgb = vec![64u8; 640 * 360 * 3];
            sim.send_video_frame_rgb24(640, 360, &rgb, None).await.unwrap();
            tokio::time::sleep(Duration::from_millis(30)).await;
            sim.send_text_prompt("Click then type").await.unwrap();

            for i in 0..100 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let next = vec![(70 + (i % 8)) as u8; 640 * 360 * 3];
                let _ = sim.send_video_frame_rgb24(640, 360, &next, None).await;
                if bodies.lock().await.len() >= 3 {
                    break;
                }
            }
            let bodies = bodies.lock().await;
            assert!(bodies.len() >= 3, "no follow-up turn for {partial:?}");
            let notices = |body: &str| body.matches("was cut off").count();
            assert!(notices(&bodies[1]) > 0, "{partial:?}");
            assert!(notices(&bodies[2]) > notices(&bodies[1]), "{partial:?}");
            assert!(
                partial.is_empty() || !bodies[1].contains(partial),
                "{partial:?} stayed in history"
            );
            assert!(!bodies[1].contains(r#""content":"""#), "{partial:?}");
            let presses = executor
                .updates
                .lock()
                .await
                .iter()
                .filter(|(_, u)| {
                    matches!(u, CommandUpdate::Ready { command, .. }
                        if matches!(command, CommandPayload::Press { .. }))
                })
                .count();
            assert_eq!(presses, expected_presses, "{partial:?}");
            assert!(executor.typed_text.lock().unwrap().is_empty());
            let _ = sim.close().await;
            server_task.abort();
        }
    }

    /// `finish` before any command has run gets one second look. A skipped command does not count.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_finish_before_any_command_is_checked_again() {
        use sky_bridge_protocol::sim_client::ActionExecutor;
        use sky_bridge_protocol::{CommandPayload, CommandResultItem, CommandUpdate};
        /// Skips keys but runs `release`, as the client does when a batch is based on an old screen.
        struct SkipPress(Arc<RecordingActionExecutor>);
        #[async_trait::async_trait]
        impl ActionExecutor for SkipPress {
            async fn on_preview_or_delta(&self, update: &CommandUpdate) {
                self.0.on_preview_or_delta(update).await;
            }
            async fn execute_ready(
                &self,
                id: &str,
                ntp: Option<i64>,
                command: &CommandPayload,
            ) -> CommandResultItem {
                let mut result = self.0.execute_ready(id, ntp, command).await;
                if matches!(command, CommandPayload::Press { .. } | CommandPayload::Hold { .. }) {
                    result.status = "skipped".to_owned();
                    result.code = Some("stale_context".to_owned());
                }
                result
            }
        }
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let bodies = Arc::new(tokio::sync::Mutex::new(Vec::<String>::new()));
        let seen = bodies.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |body: axum::body::Bytes| {
                let seen = seen.clone();
                async move {
                    let mut seen = seen.lock().await;
                    seen.push(String::from_utf8_lossy(&body).into_owned());
                    let content = match seen.len() {
                        13 => "press f1\n",
                        14 | 15 => "finish\n",
                        7.. => "",
                        1 => "hold command\npress f1\nrelease\n",
                        3 => "move300,200\nclick left\n",
                        _ => "finish\n",
                    };
                    let event = serde_json::json!({"choices": [{
                        "delta": {"content": content}, "finish_reason": "stop"
                    }]});
                    format!("data: {event}\n\ndata: [DONE]\n\n")
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::default(),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            Arc::new(SkipPress(executor.clone())),
        )
        .await
        .unwrap();
        let rgb = vec![64u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim.send_text_prompt("Click the button").await.unwrap();

        for i in 0..100 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let next = vec![(70 + (i % 8)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &next, None).await;
            if bodies.lock().await.len() >= 4 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        {
            let bodies = bodies.lock().await;
            assert_eq!(bodies.len(), 4, "the finish after a click must be accepted");
            assert!(bodies[2].contains("finish not accepted yet"));
        }
        assert_eq!(executor.clicks.lock().unwrap().len(), 1);

        let presses = || async {
            let updates = executor.updates.lock().await;
            updates
                .iter()
                .filter(|(_, u)| {
                    matches!(u, CommandUpdate::Ready { command, .. }
                        if matches!(command, CommandPayload::Press { .. }))
                })
                .count()
        };
        let presses_before = presses().await;

        // A repeated finish without evidence must fail, as must silence.
        // Repeating `finish` after the client skipped the only action fails too.
        const SKIPPED: &str = "Skipped action";
        let mut seen_events = Vec::new();
        for (prompt, requests) in [
            ("Already done", 6),
            ("Say nothing", 9),
            ("Next goal", 12),
            (SKIPPED, 15),
        ] {
            sim.send_text_prompt(prompt).await.unwrap();
            for i in 0..100 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let next = vec![(90 + (i % 8)) as u8; 640 * 360 * 3];
                let _ = sim.send_video_frame_rgb24(640, 360, &next, None).await;
                if bodies.lock().await.len() >= requests {
                    break;
                }
            }
            if prompt == SKIPPED {
                // Keep every event in order, up to the one that ends this task.
                let mut events = sim.server_events_rx.lock().await;
                tokio::time::timeout(Duration::from_secs(8), async {
                    loop {
                        let event = events.recv().await.expect("event stream closed");
                        let ended = matches!(
                            &event,
                            ServerWireEvent::MemoryUpdate { update: Some(update), .. }
                                if update.upsert_tasks.iter().any(|task| {
                                    task.request == SKIPPED && task.state == TaskState::Done
                                })
                        );
                        seen_events.push(event);
                        if ended {
                            break;
                        }
                    }
                })
                .await
                .expect("the skipped task never ended");
            } else {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            assert_eq!(bodies.lock().await.len(), requests, "{prompt}");
        }
        let bodies = bodies.lock().await;
        assert!(!bodies[6].contains("finish not accepted yet"), "notice leaked");
        assert!(bodies[8].contains("contained no command"));
        assert!(!bodies[9].contains("contained no command"), "notice leaked");
        assert!(bodies[14].contains("finish not accepted yet"));
        assert_eq!(presses().await, presses_before + 1, "a skipped action was replayed");
        const NOT_RUN: &str =
            "The app reported an action failure or skip. No successful action was confirmed.";
        let mut events = sim.server_events_rx.lock().await;
        while let Ok(event) = events.try_recv() {
            seen_events.push(event);
        }
        drop(events);
        let mut failed = false;
        const UNKNOWN: &str = "The result could not be verified.";
        let mut unknown_errors = 0;
        let mut unverified_done = 0;
        let mut not_run_errors = 0;
        let mut last_done = None;
        for event in seen_events {
            failed |= format!("{event:?}").contains("no command ran for this goal");
            match event {
                ServerWireEvent::Error { error } => {
                    unknown_errors += usize::from(error.message == UNKNOWN);
                    not_run_errors += usize::from(error.message == NOT_RUN);
                }
                ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                    for task in update.upsert_tasks {
                        if task.state == TaskState::Done {
                            if task.request == "Already done" {
                                assert_eq!(unknown_errors, 1, "repeated finish is not evidence");
                                assert_eq!(task.reason.as_deref(), Some(UNKNOWN));
                                unverified_done += 1;
                            }
                            if task.request == SKIPPED {
                                assert_eq!(not_run_errors, 1, "one error must precede Done");
                            }
                            last_done = Some((task.request, task.reason));
                        }
                    }
                }
                _ => {}
            }
        }
        assert_eq!((unknown_errors, unverified_done), (1, 1));
        assert!(failed, "silence must fail the task");
        assert_eq!(not_run_errors, 1, "skipped actions must report one failure");
        assert_eq!(last_done, Some((SKIPPED.to_owned(), Some(NOT_RUN.to_owned()))));
        let _ = sim.close().await;
        server_task.abort();
    }

    /// An attached verifier that cannot confirm the result turns the model's `finish` into a
    /// failure, even though an action ran and newer frames arrived.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_injected_verifier_rejects_finish() {
        check_unverified_click(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_no_inference_on_pre_click_fallback() {
        check_unverified_click(true).await;
    }

    async fn check_unverified_click(frozen: bool) {
        use sky_bridge_protocol::outcome_verifier::{
            OutcomeVerifier, VerificationInput, VerificationOutcome,
        };

        const GOAL: &str = "Click the center once";
        const NOT_VERIFIED: &str = "The result could not be verified.";

        #[derive(Default)]
        struct RejectingVerifier(std::sync::Mutex<Vec<String>>);
        #[async_trait::async_trait]
        impl OutcomeVerifier for RejectingVerifier {
            async fn verify(&self, input: VerificationInput<'_>) -> VerificationOutcome {
                self.0.lock().unwrap().push(input.request.to_owned());
                VerificationOutcome::Unverified
            }
        }

        capture_logs();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let content = match seen.fetch_add(1, Ordering::SeqCst) {
                    0 => "move320,180\nclick left\n",
                    _ => "finish\n",
                };
                async move {
                    let event = serde_json::json!({"choices": [{
                        "delta": {"content": content}, "finish_reason": "stop"
                    }]});
                    format!("data: {event}\n\ndata: [DONE]\n\n")
                }
            }),
        );
        let mock_task = tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Pixels,
            dashscope_api_key: SecretApiKey::default(),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
        };
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let gateway = build_gateway_config(&cfg);
        let verifier = Arc::new(RejectingVerifier::default());
        let backend = CascadeOrchestratorBackend::new(cfg).unwrap();
        let backend = if frozen { backend } else { backend.with_outcome_verifier(verifier.clone()) };
        let router = axum_router(Arc::new(backend), gateway);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = Arc::new(
            SkyBridgeSimClient::connect(
                SimConnectOptions {
                    base_url: format!("http://{addr}"),
                    ..SimConnectOptions::default()
                },
                executor.clone(),
            )
            .await
            .unwrap(),
        );
        let camera = sim.clone();
        let clicks = executor.clone();
        let video = tokio::spawn(async move {
            let mut delayed = false;
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
            for i in 0u32.. {
                let rgb = vec![60 + (i % 8) as u8; 640 * 360 * 3];
                if !frozen && !delayed && !clicks.clicks.lock().unwrap().is_empty() {
                    delayed = true;
                    tokio::time::sleep(Duration::from_millis(900)).await;
                }
                if frozen {
                    let _ = camera.send_video_frame_rgb24_at_unix_ns(640, 360, &rgb, stamp, None).await;
                } else {
                    let _ = camera.send_video_frame_rgb24(640, 360, &rgb, None).await;
                }
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });

        sim.send_text_prompt(GOAL).await.unwrap();
        // Errors the app received before the task ended, and the reason it ended with.
        let mut errors = Vec::new();
        let done_reason = tokio::time::timeout(Duration::from_secs(15), async {
            let mut events = sim.server_events_rx.lock().await;
            loop {
                match events.recv().await.expect("event stream closed") {
                    ServerWireEvent::Error { error } => errors.push(error.message),
                    ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                        let done = update
                            .upsert_tasks
                            .into_iter()
                            .find(|task| task.request == GOAL && task.state == TaskState::Done);
                        if let Some(task) = done {
                            break task.reason;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("the task never ended");
        // Leave time for a wrong replay or a second verification to show up.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let captures: Vec<_> = lifecycle_events(sim.session_id())
            .iter()
            .filter(|event| event["stage"] == "cua_turn_start")
            .map(|event| event["capture_ntp_ms"].as_i64().unwrap())
            .collect();
        video.abort();
        let _ = sim.close().await;
        server_task.abort();
        mock_task.abort();

        assert_eq!(executor.clicks.lock().unwrap().len(), 1, "one click, no replay");
        let turns = if frozen { 1 } else { 2 };
        assert_eq!(requests.load(Ordering::SeqCst), turns, "no inference on stale video");
        assert_eq!(captures.len(), turns);
        if frozen {
            assert!(verifier.0.lock().unwrap().is_empty());
        } else {
            assert!(captures[1] > captures[0], "finish must be based on a newer frame");
            assert_eq!(*verifier.0.lock().unwrap(), [GOAL], "verified once with the original request");
        }
        assert_eq!(
            (errors, done_reason),
            (vec![NOT_VERIFIED.to_owned()], Some(NOT_VERIFIED.to_owned())),
            "an unverified finish must fail publicly before Done"
        );
    }

    /// Two empty replies after a successful action fail the task, because the model never
    /// confirmed that it was complete. The action is not repeated.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_silence_after_action() {
        use sky_bridge_protocol::CommandPayload;

        const GOAL: &str = "Press the key once";
        const INCOMPLETE: &str =
            "The model stopped responding before confirming the task was complete.";

        capture_logs();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let content = match seen.fetch_add(1, Ordering::SeqCst) {
                    0 => "press f1\n",
                    _ => "",
                };
                async move {
                    let event = serde_json::json!({"choices": [{
                        "delta": {"content": content}, "finish_reason": "stop"
                    }]});
                    format!("data: {event}\n\ndata: [DONE]\n\n")
                }
            }),
        );
        let mock_task = tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });
        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::default(),
            dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
        };
        let (addr, _backend, server_task) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = Arc::new(
            SkyBridgeSimClient::connect(
                SimConnectOptions {
                    base_url: format!("http://{addr}"),
                    ..SimConnectOptions::default()
                },
                executor.clone(),
            )
            .await
            .unwrap(),
        );
        let camera = sim.clone();
        let video = tokio::spawn(async move {
            for i in 0u32.. {
                let rgb = vec![60 + (i % 8) as u8; 640 * 360 * 3];
                let _ = camera.send_video_frame_rgb24(640, 360, &rgb, None).await;
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });

        sim.send_text_prompt(GOAL).await.unwrap();
        // Errors the app received before the task ended, and the reason it ended with.
        let mut errors = Vec::new();
        let done_reason = tokio::time::timeout(Duration::from_secs(15), async {
            let mut events = sim.server_events_rx.lock().await;
            loop {
                match events.recv().await.expect("event stream closed") {
                    ServerWireEvent::Error { error } => errors.push((error.message, error.code)),
                    ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                        let done = update
                            .upsert_tasks
                            .into_iter()
                            .find(|task| task.request == GOAL && task.state == TaskState::Done);
                        if let Some(task) = done {
                            break task.reason;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("the task never ended");
        // Leave time for a wrong replay or a second error to show up.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut late_errors = 0;
        while let Ok(event) = sim.server_events_rx.lock().await.try_recv() {
            late_errors += usize::from(matches!(event, ServerWireEvent::Error { .. }));
        }
        let ends = task_ends(&lifecycle_events(sim.session_id()), 1);
        let presses = executor
            .updates
            .lock()
            .await
            .iter()
            .filter(|(_, update)| {
                matches!(
                    update,
                    CommandUpdate::Ready { command: CommandPayload::Press { .. }, .. }
                )
            })
            .count();
        video.abort();
        let _ = sim.close().await;
        server_task.abort();
        mock_task.abort();

        assert_eq!(presses, 1, "one press, no replay");
        assert_eq!(requests.load(Ordering::SeqCst), 3, "one action turn, two empty turns");
        assert_eq!(
            (errors, done_reason),
            (
                vec![(INCOMPLETE.to_owned(), Some("incomplete_response".to_owned()))],
                Some(INCOMPLETE.to_owned())
            ),
            "silence after an action must fail publicly before Done"
        );
        assert_eq!(late_errors, 0, "the failure must be reported once");
        assert_eq!(ends, ["cua_task_failed incomplete_response"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn webrtc_e2e_spoken_instruction_starts_a_task_and_spoken_stop_ends_it() {
        const SUSPEND: &str = "Suspend what you are doing for the moment.";
        let routed = assert_spoken_stop(SUSPEND, false, |backend| backend).await;
        assert_eq!(routed, ["Click the center", SUSPEND], "one routing request each");
        if early_routing() {
            // Only this test runs in the process that turns early routing on.
            let logs = String::from_utf8_lossy(&LOGS.lock().unwrap()).into_owned();
            assert_eq!(logs.matches("speech_route_reused").count(), 2);
        }
    }

    /// A launch setting. Tests that need it run in their own process.
    fn early_routing() -> bool {
        std::env::var("SKY_BRIDGE_SPECULATIVE_ROUTING").as_deref() == Ok("1")
    }

    /// The first early request is still unanswered when its final arrives. Its reply must start
    /// the task without a second request.
    #[test]
    fn a_final_waits_for_its_running_early_request() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::webrtc_e2e_spoken_instruction_starts_a_task_and_spoken_stop_ends_it",
            ])
            .env("SKY_BRIDGE_SPECULATIVE_ROUTING", "1")
            .env_remove("SKY_BRIDGE_PLAYBACK_GUARD")
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&result.stdout);
        assert!(result.status.success() && output.contains("1 passed"), "{output}");
    }

    /// The transcript in a speech routing request, or `None` for any other request.
    fn routed_transcript(body: &serde_json::Value) -> Option<String> {
        let messages = body["messages"].as_array()?;
        if messages.first()?["content"] != crate::spoken_intent::ROUTING_PROMPT {
            return None;
        }
        let facts = messages[1]["content"].as_str().expect("text only");
        let facts: serde_json::Value = serde_json::from_str(facts).unwrap();
        Some(facts["transcript"].as_str().unwrap().to_owned())
    }

    fn routing_reply(label: &str) -> Response<Body> {
        let event = serde_json::json!({"choices": [{
            "delta": {"content": label}, "finish_reason": "stop"
        }]});
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from(format!("data: {event}\n\ndata: [DONE]\n\n")))
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn injected_spoken_intent_stops_instead_of_replacing_the_task() {
        use crate::spoken_intent::{SpokenIntent, SpokenIntentClassifier, SpokenIntentInput};

        struct TestClassifier;
        #[async_trait::async_trait]
        impl SpokenIntentClassifier for TestClassifier {
            async fn classify(&self, input: SpokenIntentInput<'_>) -> SpokenIntent {
                match input.transcript {
                    "Click again" => SpokenIntent::Stop,
                    _ => SpokenIntent::Instruction,
                }
            }
        }

        let routed = assert_spoken_stop("Click again", false, |backend| {
            backend.with_spoken_intent_classifier(Arc::new(TestClassifier))
        })
        .await;
        assert!(routed.is_empty(), "an injected classifier replaces the routing request");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_method_keeps_the_active_goal_until_replacement() {
        use clap::Parser;
        use serde_json::{json, Value};
        use std::os::unix::fs::PermissionsExt;
        use tokio_util::sync::CancellationToken;

        capture_logs();
        const GOAL: &str =
            "Open TextEdit, create a new document and type SkyBridge voice test. Do not save it.";
        const METHOD: &str = "search for TextEdit a different way";
        const NEXT: &str = "Open Calendar";
        const LATE: &str = "try a different way";
        // Return the second utterance late, after the third has replaced the task.
        let helper = std::env::temp_dir().join(format!("speech-{}", uuid::Uuid::new_v4()));
        std::fs::write(
            &helper,
            r#"#!/usr/bin/perl
$| = 1;
while (read(STDIN, my $head, 9) == 9) {
    my ($tag, $id, $len) = unpack("a V V", $head);
    read(STDIN, my $audio, $len) if $len;
    next unless $tag eq "e";
    print qq({"id":1,"text":"METHOD"}\n) if $id == 1;
    print qq({"id":3,"text":"NEXT"}\n{"id":2,"text":"LATE"}\n) if $id == 3;
}
"#
            .replace("LATE", LATE)
            .replace("METHOD", METHOD)
            .replace("NEXT", NEXT),
        )
        .unwrap();
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1/chat/completions", mock.local_addr().unwrap());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let cancelled = CancellationToken::new();
        let old = cancelled.clone();
        let turns = Arc::new(AtomicUsize::new(0));
        let routed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let routes = routed.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let review = body["model"] == "reviewer";
                let label = routed_transcript(&body).map(|transcript| {
                    assert_eq!(body["model"], "planner");
                    let label = if transcript == NEXT { "instruction" } else { "steer" };
                    routes.lock().unwrap().push(transcript);
                    label
                });
                let turn = (!review && label.is_none())
                    .then(|| turns.fetch_add(1, Ordering::SeqCst));
                let old = old.clone();
                if label.is_none() {
                    let _ = tx.send(body);
                }
                async move {
                    if let Some(label) = label {
                        return routing_reply(label);
                    }
                    if review {
                        let reply = json!({
                            "model": "reviewer",
                            "choices": [{"index": 0, "finish_reason": "stop",
                                "message": {"role": "assistant", "content": r#"{"decision":"allow"}"#}}]
                        });
                        return Response::new(Body::from(reply.to_string()));
                    }
                    // Park each follow-up until the peer cancels the HTTP request.
                    if matches!(turn, Some(1 | 3 | 5)) {
                        let _guard = (turn == Some(1)).then(|| old.drop_guard());
                        std::future::pending::<()>().await;
                    }
                    let action = if turn == Some(0) {
                        "data: {\"choices\":[{\"delta\":{\"content\":\"click left\\n\"}}]}\n\n"
                    } else {
                        "data: {\"choices\":[{\"delta\":{\"content\":\"move320,180\\n\"}}]}\n\n"
                    };
                    let end = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(vec![(0, action), (0, end)])))
                        .unwrap()
                }
            }),
        );
        let service = tokio::spawn(async move { axum::serve(mock, app).await.unwrap() });
        let args = crate::config::CliArgs::try_parse_from([
            "agent",
            "--provider",
            "openai-compatible",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--cua-base-url",
            &endpoint,
            "--cua-model",
            "planner",
            "--api-key",
            "fixture",
            "--voice-model",
            "local",
            "--speech-helper",
            helper.to_str().unwrap(),
            "--no-model-trace",
            "--env-file",
            "/dev/null",
            "--guardian-endpoint",
            &endpoint,
            "--guardian-model",
            "reviewer",
        ])
        .unwrap();
        let cfg = AgentServerConfig::from_cli(args).unwrap();
        let (addr, _, server) = spawn_ephemeral_server(cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = Arc::new(
            SkyBridgeSimClient::connect(
                SimConnectOptions {
                    base_url: format!("http://{addr}"),
                    ..Default::default()
                },
                executor.clone(),
            )
            .await
            .unwrap(),
        );
        let camera = sim.clone();
        let video = tokio::spawn(async move {
            loop {
                let _ = camera
                    .send_video_frame_rgb24(640, 360, &vec![80; 640 * 360 * 3], None)
                    .await;
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });
        let speech = speech_sample();
        let prompt = |body: Value| {
            body["messages"].as_array().unwrap().last().unwrap()["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let authorization = |body: Value| {
            assert_eq!(body["model"], "reviewer");
            let evidence: Value =
                serde_json::from_str(body["messages"][1]["content"].as_str().unwrap()).unwrap();
            evidence["request"].as_str().unwrap().to_owned()
        };
        let result = tokio::time::timeout(Duration::from_secs(25), async {
            sim.send_text_prompt(GOAL).await.unwrap();
            assert!(prompt(rx.recv().await.unwrap()).contains(GOAL));
            assert_eq!(authorization(rx.recv().await.unwrap()), GOAL);
            assert!(prompt(rx.recv().await.unwrap()).contains(GOAL));
            play_speech(&sim, &speech).await;
            let corrected = prompt(rx.recv().await.unwrap());
            let request = authorization(rx.recv().await.unwrap());
            cancelled.cancelled().await;
            let following = prompt(rx.recv().await.unwrap());
            let clicks = executor.clicks.lock().unwrap().len();
            play_speech(&sim, &speech).await;
            play_speech(&sim, &speech).await;
            let replacement = prompt(rx.recv().await.unwrap());
            let next_request = authorization(rx.recv().await.unwrap());
            while routed.lock().unwrap().len() < 3 {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            // Leave time for the late correction to be applied by mistake.
            tokio::time::sleep(Duration::from_millis(300)).await;
            (
                corrected,
                request,
                following,
                clicks,
                replacement,
                next_request,
            )
        })
        .await;
        let events = lifecycle_events(sim.session_id());
        video.abort();
        let _ = sim.close().await;
        server.abort();
        service.abort();
        let _ = std::fs::remove_file(helper);
        let (corrected, request, following, clicks, replacement, next_request) = result.unwrap();
        assert!(corrected.contains(&format!("Task Goal: {GOAL}")));
        assert!(corrected.contains(METHOD) && corrected.contains("Turn 1:"));
        assert!(following.contains(GOAL) && following.contains(METHOD));
        assert_eq!(
            request,
            format!("{GOAL}\nMethod only (keep all constraints): {METHOD}")
        );
        assert_eq!(clicks, 1, "the old click was not replayed");
        assert_eq!(*routed.lock().unwrap(), [METHOD, NEXT, LATE]);
        let steered = events.iter().filter(|e| e["stage"] == "cua_task_steered");
        assert_eq!(steered.count(), 1, "the late correction changes nothing");
        let mut resumed = events.iter().skip_while(|e| e["stage"] != "cua_task_steered");
        let steering = resumed.next().unwrap();
        assert_eq!(steering["task_id"], 1);
        let fence = steering["fence_ntp"].as_i64().unwrap();
        let fresh = resumed.find(|e| e["stage"] == "cua_turn_start").unwrap();
        assert!(fence > 0 && fresh["capture_ntp_ms"].as_i64().unwrap() >= fence);
        assert!(replacement.contains(&format!("Task Goal: {NEXT}")));
        assert_eq!(next_request, NEXT);
        assert_eq!(task_ends(&events, 1), ["cua_task_replaced new_instruction"]);
        assert!(task_ends(&events, 2).is_empty());
        assert!(events
            .iter()
            .any(|e| e["stage"] == "local_speech_final" && e["utterance"] == 2));
        assert_no_private_text(&events, &[GOAL, METHOD, NEXT]);
    }

    /// What a decision was told: the goal, whether work is held, and the queue length.
    type DecisionFacts = (Option<String>, bool, usize);

    // Transcripts without meaning. Only the test decision gives them one.
    const SAY_QUEUE: &str = "zq1";
    const SAY_PAUSE: &str = "zq2";
    const SAY_CONTINUE: &str = "zq3";
    const SAY_STOP_EVERYTHING: &str = "zq4";
    const SAY_STEER: &str = "zq5";
    /// An instruction whose decision waits for `StopRace::release`.
    const SAY_HELD_START: &str = "zq_start";

    /// A session whose helper hears a fixed list of transcripts, one per `speak`.
    struct SpokenQueue {
        sim: Arc<SkyBridgeSimClient>,
        executor: Arc<RecordingActionExecutor>,
        /// The goal of each model request, oldest first.
        goals: Arc<std::sync::Mutex<Vec<String>>>,
        decisions: Arc<std::sync::Mutex<Vec<DecisionFacts>>>,
        video: JoinHandle<()>,
        video_gate: Arc<tokio::sync::Mutex<()>>,
        server: JoinHandle<()>,
        helper: std::path::PathBuf,
    }

    /// Holds a stop decision open while the client interrupts key presses.
    #[derive(Default)]
    struct StopRace {
        latest_prompt: std::sync::Mutex<String>,
        classifying: tokio::sync::Notify,
        release: tokio::sync::Notify,
        presses: AtomicUsize,
    }

    /// Interrupts every key press. The first one waits until the stop is being classified.
    struct InterruptPresses(Arc<RecordingActionExecutor>, Arc<StopRace>);

    use sky_bridge_protocol::sim_client::ActionExecutor;

    #[async_trait::async_trait]
    impl ActionExecutor for InterruptPresses {
        async fn on_preview_or_delta(&self, update: &CommandUpdate) {
            self.0.on_preview_or_delta(update).await;
        }

        async fn execute_ready(
            &self,
            id: &str,
            ntp: Option<i64>,
            command: &sky_bridge_protocol::CommandPayload,
        ) -> sky_bridge_protocol::CommandResultItem {
            let mut result = self.0.execute_ready(id, ntp, command).await;
            if matches!(command, sky_bridge_protocol::CommandPayload::Press { .. }) {
                if self.1.presses.fetch_add(1, Ordering::SeqCst) == 0 {
                    // Shorter than the 10 s the server waits for command results.
                    tokio::time::timeout(Duration::from_secs(9), self.1.classifying.notified())
                        .await
                        .expect("the stop was never classified");
                }
                result.status = "interrupted".to_owned();
            }
            result
        }
    }

    impl SpokenQueue {
        /// `reply` gets a goal and how often it was requested. `None` never answers.
        async fn start(
            say: &[&str],
            frontmost: Option<sky_bridge_protocol::named_app::Frontmost>,
            reply: fn(&str, usize) -> Option<&'static str>,
        ) -> Self {
            Self::start_with_race(say, frontmost, reply, None).await
        }

        async fn start_with_race(
            say: &[&str],
            frontmost: Option<sky_bridge_protocol::named_app::Frontmost>,
            reply: fn(&str, usize) -> Option<&'static str>,
            race: Option<Arc<StopRace>>,
        ) -> Self {
            use crate::spoken_intent::{SpokenIntent, SpokenIntentClassifier, SpokenIntentInput};
            use std::os::unix::fs::PermissionsExt;

            struct OpaqueDecision(
                Arc<std::sync::Mutex<Vec<DecisionFacts>>>,
                Option<Arc<StopRace>>,
            );
            #[async_trait::async_trait]
            impl SpokenIntentClassifier for OpaqueDecision {
                async fn classify(&self, input: SpokenIntentInput<'_>) -> SpokenIntent {
                    self.0.lock().unwrap().push((
                        input.active_goal.map(str::to_owned),
                        input.held,
                        input.queued,
                    ));
                    if let ("zq_first", Some(race)) = (input.transcript, &self.1) {
                        race.classifying.notified().await;
                        return SpokenIntent::Ignore;
                    }
                    if let (SAY_HELD_START, Some(race)) = (input.transcript, &self.1) {
                        race.release.notified().await;
                        return SpokenIntent::Instruction;
                    }
                    if input.transcript == "zq_late" {
                        tokio::time::sleep(Duration::from_millis(3600)).await;
                        return SpokenIntent::Instruction;
                    }
                    if input.transcript == "zq_slow" {
                        if let Some(race) = &self.1 {
                            race.classifying.notify_one();
                        }
                        return std::future::pending().await;
                    }
                    if let (SAY_STOP_EVERYTHING, Some(race)) = (input.transcript, &self.1) {
                        race.classifying.notify_one();
                        // Bounded by the server's own decision timeout.
                        race.release.notified().await;
                    }
                    match input.transcript {
                        SAY_QUEUE => SpokenIntent::Queue,
                        SAY_PAUSE => SpokenIntent::Pause,
                        SAY_CONTINUE => SpokenIntent::Continue,
                        SAY_STOP_EVERYTHING => SpokenIntent::StopEverything,
                        SAY_STEER => SpokenIntent::Steer,
                        _ => SpokenIntent::Instruction,
                    }
                }
            }

            capture_logs();
            let helper = std::env::temp_dir().join(format!("speech-{}", uuid::Uuid::new_v4()));
            std::fs::write(
                &helper,
                r#"#!/usr/bin/perl
$| = 1;
my @say = qw(TRANSCRIPTS);
while (read(STDIN, my $head, 9) == 9) {
    my ($tag, $id, $len) = unpack("a V V", $head);
    read(STDIN, my $audio, $len) if $len;
    print qq({"id":$id,"text":"), shift(@say), qq("}\n) if $tag eq "e";
}
"#
                .replace("TRANSCRIPTS", &say.join(" ")),
            )
            .unwrap();
            std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();

            let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mock_addr = mock.local_addr().unwrap();
            let goals = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let seen = goals.clone();
            let capture = race.clone();
            let app = Router::new().route(
                "/v1/chat/completions",
                post(move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let prompt = body["messages"].as_array().unwrap().last().unwrap()["content"][0]
                        ["text"]
                        .as_str()
                        .unwrap();
                    if let Some(race) = &capture {
                        *race.latest_prompt.lock().unwrap() = prompt.to_owned();
                    }
                    let (_, goal) = prompt.split_once("Task Goal: ").unwrap();
                    let goal = goal.lines().next().unwrap().to_owned();
                    let nth = {
                        let mut seen = seen.lock().unwrap();
                        seen.push(goal.clone());
                        seen.iter().filter(|other| **other == goal).count()
                    };
                    let content = reply(&goal, nth);
                    async move {
                        let Some(content) = content else {
                            return std::future::pending::<String>().await;
                        };
                        let event = serde_json::json!({"choices": [{
                            "delta": {"content": content}, "finish_reason": "stop"
                        }]});
                        format!("data: {event}\n\ndata: [DONE]\n\n")
                    }
                }),
            );
            tokio::spawn(async move {
                let _ = axum::serve(mock, app).await;
            });

            let cfg = AgentServerConfig {
                host: "127.0.0.1".parse().unwrap(),
                port: 0,
                tls_cert: None,
                tls_key: None,
                provider: ProviderId::Local,
                voice_protocol: VoiceProtocol::LocalSpeech,
                speech_helper: Some(helper.clone()),
                coordinate_space: CoordinateSpace::Pixels,
                dashscope_api_key: SecretApiKey::default(),
                dashscope_http_url: format!("http://{mock_addr}/v1/chat/completions"),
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
            };
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
            let gateway = build_gateway_config(&cfg);
            let decisions = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut backend = CascadeOrchestratorBackend::new(cfg)
                .unwrap()
                .with_spoken_intent_classifier(Arc::new(OpaqueDecision(
                    decisions.clone(),
                    race.clone(),
                )));
            if let Some(observer) = frontmost {
                backend = backend.with_frontmost(observer);
            }
            let router = axum_router(Arc::new(backend), gateway);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let executor = Arc::new(RecordingActionExecutor::default());
            let actions: Arc<dyn ActionExecutor> = match race {
                Some(race) => Arc::new(InterruptPresses(executor.clone(), race)),
                None => executor.clone(),
            };
            let sim = Arc::new(
                SkyBridgeSimClient::connect(
                    SimConnectOptions {
                        base_url: format!("http://{addr}"),
                        ..SimConnectOptions::default()
                    },
                    actions,
                )
                .await
                .unwrap(),
            );
            let camera = sim.clone();
            let video_gate = Arc::new(tokio::sync::Mutex::new(()));
            let gate = video_gate.clone();
            let video = tokio::spawn(async move {
                for i in 0u32.. {
                    let permit = gate.lock().await;
                    let rgb = vec![60 + (i % 8) as u8; 640 * 360 * 3];
                    let _ = camera.send_video_frame_rgb24(640, 360, &rgb, None).await;
                    drop(permit);
                    tokio::time::sleep(Duration::from_millis(33)).await;
                }
            });
            Self {
                sim,
                executor,
                goals,
                decisions,
                video,
                video_gate,
                server,
                helper,
            }
        }

        async fn wait_for(&self, what: &str, done: impl Fn(&Self) -> bool) {
            for _ in 0..300 {
                if done(self) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            panic!("timed out waiting for {what}");
        }

        /// Says the next transcript and waits until the decision was asked for.
        async fn speak(&self) {
            let before = self.decisions.lock().unwrap().len();
            play_speech(&self.sim, &speech_sample()).await;
            self.wait_for("a decision", |s| s.decisions.lock().unwrap().len() > before)
                .await;
        }

        fn goals(&self) -> Vec<String> {
            self.goals.lock().unwrap().clone()
        }

        fn decisions(&self) -> Vec<DecisionFacts> {
            self.decisions.lock().unwrap().clone()
        }

        fn events(&self) -> Vec<serde_json::Value> {
            lifecycle_events(self.sim.session_id())
        }

        async fn close(self) {
            self.video.abort();
            let _ = self.sim.close().await;
            self.server.abort();
            let _ = std::fs::remove_file(self.helper);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn standalone_answer_ends_without_suspending_or_replaying() {
        let session = SpokenQueue::start(&[], None, |_, nth| {
            (nth == 1).then_some("answer\t18 100,100:Blue.")
        }).await;
        session.sim.send_text_prompt("What color is the sky?").await.unwrap();
        session.wait_for("answer delivered once", |s| {
            !task_ends(&s.events(), 1).is_empty() || s.goals().len() > 1
        }).await;
        assert_eq!(task_ends(&session.events(), 1), ["cua_task_completed answered"]);
        assert_eq!(session.goals().len(), 1);
        session.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn standalone_note_waits_for_input_without_redrawing() {
        const GOAL: &str = "Find the selected item";
        let session = SpokenQueue::start(&[SAY_CONTINUE], None, |_, nth| match nth {
            1 => Some("```og\nog note 18 100,100:Which item?\n```\n"),
            2 => Some("press f1\n"),
            _ => Some("finish\n"),
        }).await;
        session.sim.send_text_prompt(GOAL).await.unwrap();
        session.wait_for("hold or unexpected replay", |s| {
            !task_ends(&s.events(), 1).is_empty() || s.goals().len() > 1
        }).await;
        {
            use sky_bridge_protocol::CommandPayload;
            let updates = session.executor.updates.lock().await;
            let ink: Vec<_> = updates.iter().filter_map(|(_, update)| match update {
                CommandUpdate::Ready { command: CommandPayload::Ink { tool, gesture, color, .. }, .. } =>
                    Some((tool.as_str(), gesture.as_deref(), color.as_deref())),
                _ => None,
            }).collect();
            assert_eq!(ink, [("bg", Some("off"), None), ("text1", None, None)]);
        }
        assert_eq!(session.goals(), [GOAL]);
        assert_eq!(task_ends(&session.events(), 1), ["cua_task_cancelled awaiting_input"]);
        use sky_bridge_protocol::{compile_og_line, CommandPayload, OgCompiledLine};
        let colored = compile_og_line("note #ffcc00 18 100,100:Which item?", None, None).unwrap();
        assert!(matches!(colored, Some(OgCompiledLine::Commands(ref cmds))
            if matches!(cmds.first(), Some(CommandPayload::Ink {
                gesture: Some(g), color: Some(c), ..
            }) if g == "on" && c == "#ffcc00")));
        session.speak().await;
        session.wait_for("resume after note", |s| s.goals().len() >= 3).await;
        assert_eq!(session.decisions(), [(Some(GOAL.to_owned()), true, 0)]);
        session.close().await;
    }

    /// The queued item waits out the pause, and the suspended goal goes first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_queue_survives_pause_and_runs_after_the_resumed_goal() {
        use sky_bridge_protocol::CommandPayload;

        const GOAL: &str = "Click the center once";
        let session = SpokenQueue::start(
            &[SAY_QUEUE, SAY_PAUSE, SAY_CONTINUE],
            None,
            |goal, nth| match (goal, nth) {
                (GOAL, 1) => Some("move320,180\nclick left\n"),
                // Parked until the pause cancels it.
                (GOAL, 2) => None,
                (SAY_QUEUE, 1) => Some("press f1\n"),
                _ => Some("finish\n"),
            },
        )
        .await;
        session.sim.send_text_prompt(GOAL).await.unwrap();
        session
            .wait_for("the second turn", |s| s.goals().len() == 2)
            .await;
        session.speak().await;
        session.speak().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(session.goals(), [GOAL, GOAL], "nothing runs while paused");
        // Keep the screen unavailable beyond the normal post-action sample window.
        let stalled = session.video_gate.lock().await;
        session.speak().await;
        session
            .wait_for("resume", |s| s.events().iter().any(|e| e["stage"] == "cua_task_resumed"))
            .await;
        tokio::time::sleep(Duration::from_millis(900)).await;
        drop(stalled);
        assert_eq!(session.goals(), [GOAL, GOAL], "no inference without fresh video");
        assert_eq!(task_ends(&session.events(), 1), ["cua_task_cancelled spoken_stop"]);
        session
            .wait_for("the queued item to finish", |s| {
                !task_ends(&s.events(), 2).is_empty()
            })
            .await;
        // Leave time for a wrong replay to show up.
        tokio::time::sleep(Duration::from_millis(500)).await;

        let goal = || Some(GOAL.to_owned());
        assert_eq!(
            session.decisions(),
            [(goal(), false, 0), (goal(), false, 1), (goal(), true, 1)]
        );
        assert_eq!(session.goals(), [GOAL, GOAL, GOAL, SAY_QUEUE, SAY_QUEUE]);
        assert_eq!(session.executor.clicks.lock().unwrap().len(), 1, "replayed");
        let presses = session
            .executor
            .updates
            .lock()
            .await
            .iter()
            .filter(|(_, update)| {
                matches!(
                    update,
                    CommandUpdate::Ready { command: CommandPayload::Press { .. }, .. }
                )
            })
            .count();
        assert_eq!(presses, 1);
        let events = session.events();
        assert_eq!(
            task_ends(&events, 1),
            ["cua_task_cancelled spoken_stop", "cua_task_completed model_finished"]
        );
        assert_eq!(task_ends(&events, 2), ["cua_task_completed model_finished"]);
        let mut resumed = events
            .iter()
            .skip_while(|event| event["stage"] != "cua_task_resumed");
        let fence = resumed.next().unwrap()["fence_ntp"].as_i64().unwrap();
        let turn = resumed.find(|e| e["stage"] == "cua_turn_start").unwrap();
        assert_eq!(turn["task_id"], 1);
        assert!(fence > 0 && turn["capture_ntp_ms"].as_i64().unwrap() >= fence);
        assert_no_private_text(&events, &[GOAL, "zq"]);
        session.close().await;
    }

    /// A correction can begin before the instruction it follows has started. It reaches that task
    /// only if the session was idle. One spoken during older work never moves to the replacement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_correction_before_the_start_reaches_only_a_task_started_from_idle() {
        let race = Arc::new(StopRace::default());
        let session = SpokenQueue::start_with_race(
            &[SAY_HELD_START, SAY_STEER, SAY_HELD_START, SAY_STEER],
            None,
            |_, _| None,
            Some(race.clone()),
        )
        .await;
        // The correction is spoken in full while the first instruction is still undecided.
        session.speak().await;
        play_speech(&session.sim, &speech_sample()).await;
        assert_eq!(session.decisions().len(), 1, "nothing may start before the release");
        race.release.notify_one();
        // The first run may be corrected before it asks the model anything.
        session
            .wait_for("the corrected turn", |_| {
                let prompt = race.latest_prompt.lock().unwrap();
                prompt.contains(&format!("Task Goal: {SAY_HELD_START}"))
                    && prompt.contains(&format!("Method only (keep all constraints): {SAY_STEER}"))
            })
            .await;

        // Now the same words again, but heard while the first task is running.
        session.speak().await;
        session.speak().await;
        race.release.notify_one();
        session
            .wait_for("the correction to be decided again", |s| s.decisions().len() == 5)
            .await;
        // Leave time for the older correction to be applied by mistake.
        tokio::time::sleep(Duration::from_millis(500)).await;

        let mut errors = Vec::new();
        while let Ok(event) = session.sim.server_events_rx.lock().await.try_recv() {
            if let ServerWireEvent::Error { error } = event {
                errors.extend(error.code);
            }
        }
        let decisions = session.decisions();
        let events = session.events();
        session.close().await;
        let steered: Vec<_> = events
            .iter()
            .filter(|event| event["stage"] == "cua_task_steered")
            .map(|event| (event["task_id"].as_u64(), event["utterance"].as_u64()))
            .collect();
        assert_eq!(steered, [(Some(1), Some(2))]);
        assert_eq!(errors, ["speech_not_routed"], "only the older correction is refused");
        let goal = || Some(SAY_HELD_START.to_owned());
        assert_eq!(
            decisions,
            [
                (None, false, 0),
                (goal(), false, 0),
                (goal(), false, 0),
                (goal(), false, 0),
                (goal(), false, 0)
            ]
        );
        assert_eq!(task_ends(&events, 1), ["cua_task_replaced new_instruction"]);
        assert!(task_ends(&events, 2).is_empty(), "the replacement keeps running");
        assert_no_private_text(&events, &["zq"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_stop_everything_overtakes_a_stalled_decision() {
        let session = SpokenQueue::start(
            &["zq_slow", SAY_STOP_EVERYTHING], None, |_, _| None,
        ).await;
        session.sim.send_text_prompt("Inspect the screen").await.unwrap();
        session.wait_for("active inference", |s| s.goals().len() == 1).await;
        session.speak().await;
        play_speech(&session.sim, &speech_sample()).await;
        let stopped = tokio::time::timeout(Duration::from_secs(1), async {
            session.wait_for("stop before classification timeout", |s| {
                task_ends(&s.events(), 1) == ["cua_task_cancelled spoken_stop"]
            }).await;
        }).await;
        let decisions = session.decisions();
        session.close().await;
        assert!(stopped.is_ok(), "Stop Everything waited behind earlier speech");
        assert_eq!(decisions.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_stop_overtakes_the_remaining_classifier_after_rollover() {
        let race = Arc::new(StopRace::default());
        race.release.notify_one();
        let session = SpokenQueue::start_with_race(
            &["zq_first", "zq_slow", SAY_STOP_EVERYTHING],
            None,
            |_, _| None,
            Some(race),
        ).await;
        session.sim.send_text_prompt("Inspect the screen").await.unwrap();
        session.wait_for("active inference", |s| s.goals().len() == 1).await;
        session.speak().await;
        session.speak().await;
        play_speech(&session.sim, &speech_sample()).await;
        let stopped = tokio::time::timeout(Duration::from_secs(1), async {
            session.wait_for("stop during rollover", |s| {
                task_ends(&s.events(), 1) == ["cua_task_cancelled spoken_stop"]
            }).await;
        }).await;
        let count = session.decisions().len();
        session.close().await;
        assert!(stopped.is_ok(), "Stop Everything waited for the second classifier");
        assert_eq!(count, 3, "each final should be classified once");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queued_speech_cannot_start_a_task_after_its_deadline() {
        // Idle routing is serial. The first decision consumes part of the second
        // final's lifetime, but the second reply fits its own four-second timeout.
        let session = SpokenQueue::start(&["zq_slow", "zq_late"], None, |_, _| None).await;
        session.speak().await;
        session.speak().await;
        let mut refusals = 0;
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            let mut events = session.sim.server_events_rx.lock().await;
            while let Some(event) = events.recv().await {
                if let ServerWireEvent::Error { error } = event {
                    if error.code.as_deref() == Some("speech_not_routed") {
                        refusals += 1;
                        if refusals == 2 {
                            break;
                        }
                    }
                }
            }
        }).await;
        let goals = session.goals();
        let decisions = session.decisions().len();
        session.close().await;
        assert!(goals.is_empty(), "expired speech started a task");
        assert_eq!(decisions, 2);
        assert_eq!(refusals, 2);
    }

    /// Nothing is left for a later continue.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_queue_stop_everything_leaves_nothing_to_continue() {
        const GOAL: &str = "Click the center once";
        let session = SpokenQueue::start(
            &[SAY_QUEUE, SAY_PAUSE, SAY_STOP_EVERYTHING, SAY_CONTINUE],
            None,
            |_, nth| (nth == 1).then_some("move320,180\nclick left\n"),
        )
        .await;
        session.sim.send_text_prompt(GOAL).await.unwrap();
        session
            .wait_for("the second turn", |s| s.goals().len() == 2)
            .await;
        for _ in 0..4 {
            session.speak().await;
        }
        tokio::time::sleep(Duration::from_millis(1_000)).await;

        let goal = || Some(GOAL.to_owned());
        assert_eq!(
            session.decisions(),
            [
                (goal(), false, 0),
                (goal(), false, 1),
                (goal(), true, 1),
                (None, false, 0)
            ]
        );
        assert_eq!(session.goals(), [GOAL, GOAL], "nothing may start");
        assert_eq!(session.executor.clicks.lock().unwrap().len(), 1);
        assert_eq!(
            task_ends(&session.events(), 1),
            ["cua_task_cancelled spoken_stop"]
        );
        session.close().await;
    }

    /// A stop that is still being classified survives the client interrupting the run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_queue_stop_during_command_interruption() {
        const GOAL: &str = "Press F1";
        let race = Arc::new(StopRace::default());
        let session = SpokenQueue::start_with_race(
            &[SAY_QUEUE, SAY_STOP_EVERYTHING, SAY_CONTINUE],
            None,
            |goal, _| (goal == GOAL).then_some("press f1\n"),
            Some(race.clone()),
        )
        .await;
        session.sim.send_text_prompt(GOAL).await.unwrap();
        session
            .wait_for("the first press", |_| race.presses.load(Ordering::SeqCst) == 1)
            .await;
        session.speak().await;
        session.speak().await;
        session
            .wait_for("the interruption to stop the run", |s| {
                s.events().iter().any(|event| {
                    event["stage"] == "preempt_executed"
                        && event["reason"] == "command_interrupted"
                })
            })
            .await;
        race.release.notify_one();
        // Decisions are applied in order, so this one sees what the stop left behind.
        session.speak().await;

        let goal = || Some(GOAL.to_owned());
        assert_eq!(
            session.decisions(),
            [(goal(), false, 0), (goal(), false, 1), (None, false, 0)],
            "the stop must clear the goal and the queue"
        );
        // Leave time for a wrong start to show up.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(session.goals(), [GOAL, GOAL], "nothing may start");

        // A new request must see the last uncertain effect, not just the earlier retry.
        session.sim.send_text_prompt("Inspect the screen").await.unwrap();
        session.wait_for("the fresh request", |s| s.goals().len() == 3).await;
        let prompt = race.latest_prompt.lock().unwrap().clone();
        assert!(prompt.contains("[Turn 2: press f1 -> interrupted by physical input; effects uncertain, do not replay]"), "{prompt}");
        session.close().await;
    }

    /// Continuing in another app is refused, and works again once the first app is back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_queue_continue_in_another_app_keeps_work_held() {
        use std::sync::atomic::AtomicBool;

        static OTHER_APP: AtomicBool = AtomicBool::new(false);
        fn front() -> Option<(String, String)> {
            let name = if OTHER_APP.load(Ordering::SeqCst) {
                "zq-other"
            } else {
                "zq-first"
            };
            Some((name.to_owned(), format!("test.{name}")))
        }

        const GOAL: &str = "Click the center once";
        let session = SpokenQueue::start(
            &[SAY_QUEUE, SAY_PAUSE, SAY_CONTINUE, SAY_CONTINUE],
            Some(front),
            |_, _| None,
        )
        .await;
        session.sim.send_text_prompt(GOAL).await.unwrap();
        session
            .wait_for("the first turn", |s| s.goals().len() == 1)
            .await;
        session.speak().await;
        session.speak().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        OTHER_APP.store(true, Ordering::SeqCst);
        session.speak().await;
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        let mut errors = Vec::new();
        while let Ok(event) = session.sim.server_events_rx.lock().await.try_recv() {
            if let ServerWireEvent::Error { error } = event {
                assert!(!error.message.contains("zq"), "app name in an error");
                errors.extend(error.code);
            }
        }
        assert_eq!(errors, ["continue_app_changed"]);
        assert_eq!(session.goals(), [GOAL], "nothing may start");

        OTHER_APP.store(false, Ordering::SeqCst);
        session.speak().await;
        session
            .wait_for("the goal to resume", |s| s.goals().len() == 2)
            .await;
        let goal = || Some(GOAL.to_owned());
        assert_eq!(
            session.decisions(),
            [
                (goal(), false, 0),
                (goal(), false, 1),
                (goal(), true, 1),
                (goal(), true, 1)
            ]
        );
        assert_eq!(session.goals(), [GOAL, GOAL]);
        assert_no_private_text(&session.events(), &[GOAL, "zq"]);
        session.close().await;
    }

    // Pace against the sample clock. Sleeping after every packet accumulates scheduler
    // delays and can exhaust the speech or command deadline on a busy test host.
    async fn play_speech(sim: &SkyBridgeSimClient, samples: &[i16]) {
        let start = tokio::time::Instant::now();
        for (index, packet) in samples.chunks(160).enumerate() {
            sim.stream_audio_pcm16k_mono(packet, false).await.unwrap();
            tokio::time::sleep_until(start + Duration::from_millis((index as u64 + 1) * 10)).await;
        }
    }

    fn speech_sample() -> Vec<i16> {
        // 0.5 s of sound, then enough silence to end the speech.
        (0..24_000)
            .map(|i| {
                let level = if i < 8_000 { 8_000.0 } else { 0.0 };
                ((i as f32 * 0.3).sin() * level) as i16
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn spoken_wait_joins_only_after_a_second_final() {
        let routed = assert_spoken_stop("Pause now", true, |backend| backend).await;
        assert_eq!(routed, ["Click the", "center", "Pause now"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn automatic_scroll_precedes_the_final_and_does_not_replay() {
        let routed = speech_loopback("", false, true, |backend| backend).await;
        assert_eq!(routed, ["Scroll down", "pause"]);
    }

    /// Returns the transcripts that the model was asked to route, oldest first.
    async fn assert_spoken_stop(
        second: &str,
        split: bool,
        configure: impl FnOnce(CascadeOrchestratorBackend) -> CascadeOrchestratorBackend,
    ) -> Vec<String> {
        speech_loopback(second, split, false, configure).await
    }

    async fn speech_loopback(
        second: &str,
        split: bool,
        scroll: bool,
        configure: impl FnOnce(CascadeOrchestratorBackend) -> CascadeOrchestratorBackend,
    ) -> Vec<String> {
        capture_logs();
        use std::os::unix::fs::PermissionsExt;
        let early = scroll || (!split && early_routing());
        let helper = std::env::temp_dir().join(format!("speech-{}", uuid::Uuid::new_v4()));
        std::fs::write(
            &helper,
            r#"#!/usr/bin/perl
$| = 1;
my @say = ("Click the center", "SECOND_TRANSCRIPT");
my %shown;
while (read(STDIN, my $head, 9) == 9) {
    my ($tag, $id, $len) = unpack("a V V", $head);
    read(STDIN, my $audio, $len) if $len;
    print qq({"id":$id,"preview":"), $say[0], qq("}\n) if SHOW_PREVIEWS && $tag eq "a" && !$shown{$id}++;
    print qq({"id":$id,"text":"), shift(@say), qq(FINAL_SUFFIX"}\n) if $tag eq "e";
}
"#
            .replace("SHOW_PREVIEWS", if early { "1" } else { "0" })
            .replace("\"Click the center\"", if split { "\"Click the\", \"center\"" } else { "\"Click the center\"" })
            .replace("Click the center", if scroll { "Scroll down" } else { "Click the center" })
            .replace("FINAL_SUFFIX", if scroll { ", pause" } else { "" })
            .replace("SECOND_TRANSCRIPT", second),
        )
        .unwrap();
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = mock.local_addr().unwrap();
        // Action requests only. Routing requests are kept apart.
        let bodies = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = bodies.clone();
        let routed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let routes = routed.clone();
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<serde_json::Value>| {
                assert_eq!(body["model"], "test");
                // Hold the early reply until recognition finishes in the isolated test.
                let slow = early && routed_transcript(&body).as_deref() == Some("Click the center");
                let label = routed_transcript(&body).map(|transcript| {
                    if split && transcript == "center" {
                        let facts: serde_json::Value = serde_json::from_str(
                            body["messages"][1]["content"].as_str().unwrap(),
                        ).unwrap();
                        routes.lock().unwrap().push(transcript);
                        return if facts["pending"] == "Click the" { "join" } else { "ignore" };
                    }
                    if scroll {
                        let plan = if transcript == "Scroll down" { "early_scroll_down" } else { "ignore" };
                        routes.lock().unwrap().push(transcript);
                        return plan;
                    }
                    let first = transcript == "Click the center";
                    if split && transcript == "Click the" {
                        routes.lock().unwrap().push(transcript);
                        return "wait";
                    }
                    routes.lock().unwrap().push(transcript);
                    if first { "instruction" } else { "pause" }
                });
                if label.is_none() {
                    seen.lock().unwrap().push(body.to_string());
                }
                async move {
                    if let Some(label) = label {
                        if slow {
                            tokio::time::timeout(Duration::from_secs(3), async {
                                while !String::from_utf8_lossy(&LOGS.lock().unwrap())
                                    .contains("local_speech_final")
                                {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                            }).await.expect("recognition never finished");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        return routing_reply(label);
                    }
                    let items = vec![
                        (30, "data: {\"choices\":[{\"delta\":{\"content\":\"move320,180\\nclick left\\n\"}}]}\n\n"),
                        (0, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"),
                    ];
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock, app).await;
        });

        let cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::LocalSpeech,
            speech_helper: Some(helper.clone()),
            coordinate_space: CoordinateSpace::Pixels,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{addr}/v1/chat/completions"),
            cua_model: "test".to_owned(),
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: 500,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        };
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let gateway = build_gateway_config(&cfg);
        let backend = configure(CascadeOrchestratorBackend::new(cfg).unwrap());
        let router = axum_router(Arc::new(backend), gateway);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = Arc::new(
            SkyBridgeSimClient::connect(
                SimConnectOptions {
                    base_url: format!("http://{server_addr}"),
                    ..SimConnectOptions::default()
                },
                executor.clone(),
            )
            .await
            .unwrap(),
        );
        let camera = sim.clone();
        let video = tokio::spawn(async move {
            for i in 0u32.. {
                let rgb = vec![60 + (i % 8) as u8; 640 * 360 * 3];
                let _ = camera.send_video_frame_rgb24(640, 360, &rgb, None).await;
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });
        let speech = speech_sample();

        if scroll {
            // Resume before the 800 ms utterance boundary, after the first command arrived.
            let steps = || async {
                executor.updates.lock().await.iter().filter(|(_, update)| matches!(update,
                    CommandUpdate::Ready { command: sky_bridge_protocol::CommandPayload::Scroll {
                        dx: 0, dy: 120 }, .. })).count()
            };
            play_speech(&sim, &speech[..18_400]).await;
            assert_eq!(steps().await, 1, "no bounded step before speech resumed");
            assert!(!lifecycle_events(sim.session_id()).iter().any(|e| e["stage"] == "local_speech_final"));
            play_speech(&sim, &speech).await;
            tokio::time::timeout(Duration::from_secs(4), async {
                while routed.lock().unwrap().len() < 2 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
            assert_eq!(steps().await, 1);
            assert!(bodies.lock().unwrap().is_empty());
            video.abort();
            let _ = sim.close().await;
            server_task.abort();
            let _ = std::fs::remove_file(helper);
            let result = routed.lock().unwrap().clone();
            return result;
        }
        play_speech(&sim, &speech).await;
        if split {
            tokio::time::timeout(Duration::from_secs(5), async {
                while routed.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }).await.unwrap();
            assert!(bodies.lock().unwrap().is_empty());
            play_speech(&sim, &speech).await;
        }
        for _ in 0..200 {
            if executor.clicks.lock().unwrap().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        assert!(executor.clicks.lock().unwrap().len() >= 2,
            "no completed goal; routes: {:?}, finals: {:?}", routed.lock().unwrap(),
            lifecycle_events(sim.session_id()).iter()
                .filter(|e| e["stage"] == "local_speech_final")
                .map(|e| (e["utterance"].clone(), e["unix_ms"].clone())).collect::<Vec<_>>());
        assert!(bodies.lock().unwrap()[0].contains("Click the center"));

        play_speech(&sim, &speech).await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        let requests = bodies.lock().unwrap().len();
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(bodies.lock().unwrap().len(), requests, "stop ends the task");
        assert!(!bodies.lock().unwrap().iter().any(|b| b.contains(second)));

        let events = lifecycle_events(sim.session_id());
        let speech: Vec<_> = events
            .iter()
            .filter(|event| event["utterance"] == if split { 2 } else { 1 })
            .filter(|event| event["stage"] != "local_speech_preview")
            .collect();
        let stages: Vec<_> = speech
            .iter()
            .map(|event| event["stage"].as_str().unwrap())
            .collect();
        assert_eq!(
            stages,
            [
                "local_speech_started",
                "local_speech_ended",
                "local_speech_final",
                "instruction_received"
            ]
        );
        assert!(speech[1]["speech_ms"].as_u64().unwrap() > 0);
        assert_eq!(speech[2]["text_chars"], if split { "center" } else { "Click the center" }.len());
        if split {
            assert_eq!(events.iter().filter(|e| e["stage"] == "instruction_received").count(), 1);
        }
        assert_eq!(speech[3]["task_id"], 1);
        assert_eq!(task_ends(&events, 1), ["cua_task_cancelled spoken_stop"]);
        assert_no_private_text(&events, &["click the center", &second.to_lowercase()]);

        video.abort();
        let _ = sim.close().await;
        server_task.abort();
        let _ = std::fs::remove_file(helper);
        let routed = routed.lock().unwrap().clone();
        routed
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webrtc_e2e_multi_provider_anthropic_and_norm1000_local_typed_only() {
        // 1. Native Anthropic Messages SSE backend in typed-only mode (`VoiceProtocol::None`)
        let mock_ant = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ant_addr = mock_ant.local_addr().unwrap();
        let ant_turns = Arc::new(AtomicUsize::new(0));
        let ant_turns_srv = ant_turns.clone();
        let ant_app = Router::new().route(
            "/v1/messages",
            post(move |_body: axum::body::Bytes| {
                let ant_turns_srv = ant_turns_srv.clone();
                async move {
                    let turn = ant_turns_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    let items = if turn == 1 {
                        vec![
                            (0, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":500}}}\n\n"),
                            (0, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"move320,180\\nclick left\\n\"}}\n\n"),
                            (0, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"finish\\n\"}}\n\n"),
                            (0, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_ant, ant_app).await;
        });

        let ant_cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Anthropic,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("sk-ant-test-key"),
            dashscope_http_url: format!("http://{ant_addr}/v1/messages"),
            cua_model: "claude-sonnet-4-20250514".to_owned(),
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
        let (server_addr, _backend, server_task) = spawn_ephemeral_server(ant_cfg).await.unwrap();
        let executor = Arc::new(RecordingActionExecutor::default());
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{server_addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();

        let rgb = vec![64u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim.send_text_prompt("Click center via Claude").await.unwrap();

        let mut task_done = false;
        for i in 0..40 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let rgb_next = vec![(70 + (i % 8)) as u8; 640 * 360 * 3];
            let _ = sim.send_video_frame_rgb24(640, 360, &rgb_next, None).await;
            let mut rx = sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        task_done = true;
                    }
                }
            }
            if task_done {
                break;
            }
        }
        assert!(task_done, "Anthropic typed-only task must complete cleanly");
        assert_eq!(executor.clicks.lock().unwrap()[0].1, Point { x: 320, y: 180 });
        let _ = sim.close().await;
        server_task.abort();

        // 2. Keyless Local/Ollama provider with Norm1000 automatic coordinate rescaling (`500,500` -> `320,180` on 640x360)
        let mock_local = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_addr = mock_local.local_addr().unwrap();
        let local_turns = Arc::new(AtomicUsize::new(0));
        let local_turns_srv = local_turns.clone();
        let local_app = Router::new().route(
            "/v1/chat/completions",
            post(move |_body: axum::body::Bytes| {
                let local_turns_srv = local_turns_srv.clone();
                async move {
                    let turn = local_turns_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    let items = if turn == 1 {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"move500,500\\nclick left\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    } else {
                        vec![
                            (0, "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}]}\n\n"),
                            (0, "data: [DONE]\n\n"),
                        ]
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(async_stream_chunks(items)))
                        .unwrap()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(mock_local, local_app).await;
        });

        let local_cfg = AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Local,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new(""),
            dashscope_http_url: format!("http://{local_addr}/v1/chat/completions"),
            cua_model: "qwen3-vl:4b-instruct".to_owned(),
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
        let (local_srv_addr, _backend2, local_srv_task) =
            spawn_ephemeral_server(local_cfg).await.unwrap();
        let executor2 = Arc::new(RecordingActionExecutor::default());
        let sim2 = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{local_srv_addr}"),
                ..SimConnectOptions::default()
            },
            executor2.clone(),
        )
        .await
        .unwrap();

        sim2.send_video_frame_rgb24(640, 360, &rgb, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        sim2.send_text_prompt("Click center via local qwen3-vl")
            .await
            .unwrap();

        let mut local_done = false;
        for i in 0..40 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            let rgb_next = vec![(80 + (i % 8)) as u8; 640 * 360 * 3];
            let _ = sim2.send_video_frame_rgb24(640, 360, &rgb_next, None).await;
            let mut rx = sim2.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        local_done = true;
                    }
                }
            }
            if local_done {
                break;
            }
        }
        assert!(local_done, "Keyless local qwen3-vl task must complete cleanly");
        assert_eq!(
            executor2.clicks.lock().unwrap()[0].1,
            Point { x: 320, y: 180 },
            "norm1000 (500,500) must auto-rescale to (320,180) on 640x360"
        );
        let _ = sim2.close().await;
        local_srv_task.abort();
    }
}
