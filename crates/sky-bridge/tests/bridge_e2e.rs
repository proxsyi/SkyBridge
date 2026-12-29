use anyhow::Result;
use async_trait::async_trait;
use serde_json::{json, Value};
use sky_bridge::{start_bridge_daemon, BridgeCli};
use sky_bridge_protocol::sim_client::{
    RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient,
};
use sky_bridge_protocol::{
    axum_router, GatewayConfig, Point, ServerWireEvent, TaskSource, TaskState,
};
use sky_bridge_server_kit::{
    AdaptiveFrameSampler, AgentInputEvent, AgentKitBackend, AgentSessionContext, SkyBridgeAgent,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn capability_test_cli(temp_dir: &std::path::Path, upstream_url: Option<String>, mode: &str) -> BridgeCli {
    BridgeCli {
        split_tls_addr: "127.0.0.1:0".parse().unwrap(),
        socks5_addr: None,
        admin_addr: "127.0.0.1:0".parse().unwrap(),
        upstream_url,
        mode: Some(mode.to_owned()),
        intercept_process: vec!["Skydive".into()],
        cert_dir: Some(temp_dir.join("certs")),
        init_certs: false,
        route_watchdog: false,
        watchdog_socket: temp_dir.join("unused_watchdog.sock"),
        no_route_watchdog: true,
        config_file: Some(temp_dir.join("bridge_config.json")),
        app_support_dir: None,
        no_vault_isolation: true,
        skydive_app_path: None,
        trace_dir: temp_dir.join("traces"),
        json_logs: false,
    }
}

#[tokio::test]
async fn rejected_route_lease_leaves_official_unchanged() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let dir = std::env::temp_dir().join(format!("sb{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut cli = capability_test_cli(&dir, Some("http://127.0.0.1:1".into()), "official");
    cli.watchdog_socket = dir.join("w");
    cli.no_route_watchdog = false;
    let socket = tokio::net::UnixListener::bind(&cli.watchdog_socket).unwrap();
    let enables = Arc::new(AtomicUsize::new(0));
    let count = enables.clone();
    let fixture = tokio::spawn(async move {
        loop {
            let (mut stream, _) = socket.accept().await.unwrap();
            let (read, mut write) = stream.split();
            let mut lines = BufReader::new(read).lines();
            while let Some(line) = lines.next_line().await.unwrap() {
                if line == "STATUS" {
                    write.write_all(b"OK INACTIVE PF3\n").await.unwrap();
                } else {
                    assert!(line.starts_with("ENABLE "));
                    count.fetch_add(1, Ordering::SeqCst);
                    write.write_all(b"ERR refused\n").await.unwrap();
                }
            }
        }
    });
    let daemon = start_bridge_daemon(cli).await.unwrap();
    let path = dir.join("bridge_config.json");
    let before = std::fs::read(&path).unwrap();
    let response = reqwest::Client::builder().no_proxy().build().unwrap()
        .post(format!("http://{}/admin/v1/switch", daemon.admin_addr))
        .json(&json!({"mode":"custom", "relaunch_skydive":false}))
        .send().await.unwrap();
    tokio::time::sleep(Duration::from_millis(750)).await;
    let intercept = daemon.split_proxy.is_intercept_enabled();
    let after = std::fs::read(path).unwrap();
    daemon.shutdown().await;
    fixture.abort();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    assert_eq!(enables.load(Ordering::SeqCst), 1);
    assert!(!intercept);
    assert_eq!(after, before);
}

#[tokio::test]
async fn routing_guard_first_run_stays_official() {
    let dir = std::env::temp_dir().join(format!("sky_first_{}", uuid::Uuid::new_v4()));
    let mut cli = capability_test_cli(&dir, None, "official");
    cli.mode = None;
    let daemon = start_bridge_daemon(cli).await.unwrap();
    let saved: Value =
        serde_json::from_slice(&std::fs::read(dir.join("bridge_config.json")).unwrap()).unwrap();
    let intercept = daemon.split_proxy.is_intercept_enabled();
    daemon.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(saved["mode"], "official");
    assert_eq!(saved["upstream_url"], "");
    assert_eq!(saved["presets"], json!([]));
    assert!(!intercept);
}

#[tokio::test]
async fn routing_guard_unknown_override_never_enables_custom() {
    let dir = std::env::temp_dir().join(format!("sky_mode_{}", uuid::Uuid::new_v4()));
    let result = start_bridge_daemon(capability_test_cli(&dir, None, "offical")).await;
    if let Ok(daemon) = &result {
        daemon.shutdown().await;
    }
    let written = dir.join("bridge_config.json").exists();
    if dir.exists() {
        std::fs::remove_dir_all(dir).unwrap();
    }
    assert_eq!(
        result.err().expect("accepted invalid mode").to_string(),
        "Invalid routing mode: expected official or custom"
    );
    assert!(!written);
}

#[tokio::test]
async fn routing_guard_disabled_watchdog_blocks_official_to_custom() {
    let dir = std::env::temp_dir().join(format!("sky_switch_{}", uuid::Uuid::new_v4()));
    let daemon = start_bridge_daemon(capability_test_cli(&dir, None, "official"))
        .await
        .unwrap();
    let path = dir.join("bridge_config.json");
    let saved = std::fs::read(&path).unwrap();
    let response = reqwest::Client::builder().no_proxy().build().unwrap()
        .post(format!("http://{}/admin/v1/switch", daemon.admin_addr))
        .json(&json!({"mode":"custom", "upstream_url":"http://127.0.0.1:1", "relaunch_skydive":false}))
        .send().await.unwrap();
    let intercept = daemon.split_proxy.is_intercept_enabled();
    let after = std::fs::read(path).unwrap();
    daemon.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    assert!(!intercept);
    assert_eq!(saved, after);
}

#[tokio::test]
async fn realtime_profile_invalid_saved_socket_never_starts_the_default_server_route() {
    let dir = std::env::temp_dir().join(format!("sky_bridge_bad_ws_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("bridge_config.json");
    let saved = json!({"mode":"custom", "presets":[],
        "upstream_url":"ws://192.0.2.1:8181/p/local/v1/realtime"}).to_string();
    std::fs::write(&path, &saved).unwrap();
    let error = start_bridge_daemon(capability_test_cli(&dir, None, "custom"))
        .await.err().expect("invalid socket must fail before starting the daemon");
    assert_eq!(error.to_string(), "Invalid saved Realtime profile");
    assert_eq!(std::fs::read_to_string(path).unwrap(), saved);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Minimal custom Rust Agent implemented purely with `sky-bridge-server-kit`.
struct MinimalCustomAgent {
    click_point: Point,
}

#[async_trait]
impl SkyBridgeAgent for MinimalCustomAgent {
    async fn run_session(
        &self,
        ctx: AgentSessionContext,
        mut events: mpsc::UnboundedReceiver<AgentInputEvent>,
    ) -> Result<()> {
        let cancel = CancellationToken::new();
        while let Some(ev) = events.recv().await {
            if let AgentInputEvent::TextPrompt {
                text,
                submission_id,
                event_id,
                ..
            } = ev
            {
                let tid = ctx
                    .start_task(
                        text.clone(),
                        &text,
                        TaskSource::Typed,
                        submission_id,
                        event_id.clone(),
                    )
                    .await?;
                let sampled = ctx
                    .sample_settled_frame(None, &cancel)
                    .await?
                    .expect("expected initial frame");
                let mut turn = ctx.begin_og_turn(sampled.frame.capture_ntp_ms);
                let og = format!("move{},{}\nclick left\n", self.click_point.x, self.click_point.y);
                turn.push_delta(&og).await?;
                let receipt = turn.finish_with_timeout(Duration::from_secs(5)).await?;
                assert!(receipt.formatted_outcome.contains("completed"));
                ctx.finish_task(tid, event_id).await?;
            }
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bridge_switches_between_custom_agent_servers_and_official_mode_with_vault_isolation() {
    let temp_dir = std::env::temp_dir().join(format!(
        "sky_bridge_e2e_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let cert_dir = temp_dir.join("certs");
    let support_dir = temp_dir.join("app_support");
    std::fs::create_dir_all(support_dir.join("Tasks/acct_01")).unwrap();
    let cfg_file = temp_dir.join("bridge_config.json");
    // Settings saved by an older version still load, including the removed audio switch.
    std::fs::write(
        &cfg_file,
        json!({
            "mode": "official",
            "upstream_url": "http://127.0.0.1:9",
            "local_audio_enabled": true,
            "presets": [{ "name": "Saved earlier", "url": "http://127.0.0.1:9" }]
        })
        .to_string(),
    )
    .unwrap();
    let trace_dir = temp_dir.join("traces");

    // 1. Spawn Custom Agent Server A (`http://` + WebRTC)
    let kit_backend_a = Arc::new(AgentKitBackend::new(
        Arc::new(MinimalCustomAgent {
            click_point: Point { x: 222, y: 333 },
        }),
        AdaptiveFrameSampler::default(),
    ));
    let router_a = axum_router(kit_backend_a, GatewayConfig::default());
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let agent_a_addr = listener_a.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener_a, router_a).await;
    });

    // 2. Spawn Custom Agent Server B (`http://` + WebRTC)
    let kit_backend_b = Arc::new(AgentKitBackend::new(
        Arc::new(MinimalCustomAgent {
            click_point: Point { x: 444, y: 111 },
        }),
        AdaptiveFrameSampler::default(),
    ));
    let router_b = axum_router(kit_backend_b, GatewayConfig::default());
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let agent_b_addr = listener_b.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener_b, router_b).await;
    });

    // 3. Start `sky-bridge` pointing initially to Custom Agent Server A
    let socks_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let socks_addr = socks_listener.local_addr().unwrap();
    drop(socks_listener);

    let daemon = start_bridge_daemon(BridgeCli {
        split_tls_addr: "127.0.0.1:0".parse().unwrap(),
        socks5_addr: Some(socks_addr),
        admin_addr: "127.0.0.1:0".parse().unwrap(),
        upstream_url: Some(format!("http://{agent_a_addr}")),
        mode: Some("custom".into()),
        intercept_process: vec!["Skydive".into()],
        cert_dir: Some(cert_dir.clone()),
        init_certs: false,
        route_watchdog: false,
        watchdog_socket: temp_dir.join("unused_watchdog.sock"),
        no_route_watchdog: true,
        config_file: Some(cfg_file),
        app_support_dir: Some(support_dir.clone()),
        no_vault_isolation: false,
        skydive_app_path: None,
        trace_dir: PathBuf::from(&trace_dir),
        json_logs: false,
    })
    .await
    .unwrap();

    let ca_pem = cert_dir.join("sky-bridge-ca.pem");
    let http_client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Verify `/admin/v1/status` reports healthy Custom Agent A & isolated vault profile
    let status1: Value = http_client
        .get(format!("http://{}/admin/v1/status", daemon.admin_addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status1["mode"], "custom");
    assert_eq!(status1["upstream_healthy"], true);
    assert_eq!(status1["presets"][0]["name"], "Saved earlier");
    let vault_a = status1["active_vault_profile"].as_str().unwrap().to_owned();
    assert!(vault_a.starts_with("custom_"));

    // `/admin/v1/resources` returns only these fields, and CPU percent from the second request.
    let mut resources = Vec::new();
    for _ in 0..2 {
        let body: Value = http_client
            .get(format!("http://{}/admin/v1/resources", daemon.admin_addr))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        resources.push(body);
    }
    let fields = |body: &Value| {
        let mut names: Vec<_> = body.as_object().unwrap().keys().cloned().collect();
        names.sort_unstable();
        names
    };
    let mut expected = vec!["ok", "unix_ms", "gateway_bytes_received", "gateway_bytes_sent"];
    assert_eq!(resources[0]["gateway_bytes_received"], 0);
    assert_eq!(resources[0]["gateway_bytes_sent"], 0);
    if cfg!(target_os = "macos") {
        expected.extend(["cpu_time_ms", "physical_footprint_bytes", "resident_bytes"]);
    }
    expected.sort_unstable();
    assert_eq!(fields(&resources[0]), expected);
    if cfg!(target_os = "macos") {
        expected.push("cpu_percent");
        expected.sort_unstable();
    }
    assert_eq!(fields(&resources[1]), expected);

    // Connect simulated `Skydive.app` over Bridge SOCKS5 -> TLS (`chatgpt.com`) -> Agent Server A
    let exec1 = Arc::new(RecordingActionExecutor::default());
    let sim1 = SkyBridgeSimClient::connect(
        SimConnectOptions {
            base_url: "https://chatgpt.com".into(),
            socks5_proxy: Some(socks_addr),
            ca_cert_pem_path: Some(ca_pem.clone()),
            ..SimConnectOptions::default()
        },
        exec1.clone(),
    )
    .await
    .unwrap();

    let rgb = vec![90u8; 640 * 360 * 3];
    sim1.send_video_frame_rgb24(640, 360, &rgb, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    sim1.send_text_prompt("Click Agent A target").await.unwrap();

    let mut done1 = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let mut rx = sim1.server_events_rx.lock().await;
        while let Ok(ev) = rx.try_recv() {
            if let ServerWireEvent::MemoryUpdate {
                update: Some(m), ..
            } = ev
            {
                if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                    done1 = true;
                }
            }
        }
        if done1 {
            break;
        }
    }
    assert!(done1, "expected Agent Server A task through Bridge to complete");
    assert_eq!(exec1.clicks.lock().unwrap()[0].1, Point { x: 222, y: 333 });
    let traffic: Value = http_client
        .get(format!("http://{}/admin/v1/resources", daemon.admin_addr))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(fields(&traffic), expected);
    assert!(traffic["gateway_bytes_received"].as_u64().unwrap() > 0);
    assert!(traffic["gateway_bytes_sent"].as_u64().unwrap() > 0);
    let _ = sim1.close().await;

    // 4. Hot-switch Bridge via `/admin/v1/switch` to Custom Agent Server B
    let switch_b: Value = http_client
        .post(format!("http://{}/admin/v1/switch", daemon.admin_addr))
        .json(&json!({
            "mode": "custom",
            "upstream_url": format!("http://{agent_b_addr}"),
            "relaunch_skydive": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(switch_b["ok"], true);
    assert!(daemon.split_proxy.is_intercept_enabled());
    assert_ne!(switch_b["active_vault_profile"].as_str().unwrap(), vault_a);

    let exec2 = Arc::new(RecordingActionExecutor::default());
    let sim2 = SkyBridgeSimClient::connect(
        SimConnectOptions {
            base_url: "https://chatgpt.com".into(),
            socks5_proxy: Some(socks_addr),
            ca_cert_pem_path: Some(ca_pem),
            ..SimConnectOptions::default()
        },
        exec2.clone(),
    )
    .await
    .unwrap();
    sim2.send_video_frame_rgb24(640, 360, &rgb, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    sim2.send_text_prompt("Click Agent B target").await.unwrap();

    let mut done2 = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let mut rx = sim2.server_events_rx.lock().await;
        while let Ok(ev) = rx.try_recv() {
            if let ServerWireEvent::MemoryUpdate {
                update: Some(m), ..
            } = ev
            {
                if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                    done2 = true;
                }
            }
        }
        if done2 {
            break;
        }
    }
    assert!(done2, "expected Agent Server B task through Bridge to complete");
    assert_eq!(exec2.clicks.lock().unwrap()[0].1, Point { x: 444, y: 111 });
    let _ = sim2.close().await;

    // 5. One-click switch back to Official OpenAI -> flips L4 intercept OFF and restores `Tasks -> official`!
    let switch_off: Value = http_client
        .post(format!("http://{}/admin/v1/switch", daemon.admin_addr))
        .json(&json!({
            "mode": "official",
            "relaunch_skydive": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(switch_off["ok"], true);
    assert_eq!(switch_off["active_vault_profile"], "official");
    assert!(!daemon.split_proxy.is_intercept_enabled());

    let _ = std::fs::remove_dir_all(&temp_dir);
}

/// Status polling never triggers a live check; an explicit POST does, reuses
/// `model_check::check_model` against the configured model profile, and the
/// result is cached for later status reads (not re-run).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_check_is_on_demand_and_cached_through_a_configured_model_profile() {
    let temp_dir = std::env::temp_dir().join(format!(
        "sky_bridge_capability_ok_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let mock_app = axum::Router::new().route(
        "/p/demo/v1/chat/completions",
        axum::routing::post(move || {
            let seen = seen.clone();
            async move {
                seen.fetch_add(1, Ordering::SeqCst);
                let choice = json!({
                    "message": {"content": "text 1\npress Down\n"},
                    "finish_reason": "stop",
                });
                axum::Json(json!({"choices": [choice]}))
            }
        }),
    );
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_app).await;
    });

    let upstream_url = format!("http://{mock_addr}/p/demo/v1");
    let daemon = start_bridge_daemon(capability_test_cli(&temp_dir, Some(upstream_url), "custom"))
        .await
        .unwrap();
    let http_client = reqwest::Client::builder().no_proxy().build().unwrap();

    let status: Value = http_client
        .get(format!("http://{}/admin/v1/status", daemon.admin_addr))
        .send().await.unwrap().json().await.unwrap();
    let expected = match std::env::var_os("SKY_BRIDGE_GUARDIAN_PROFILE_URL") {
        None => "off",
        Some(value) if value == format!("http://{mock_addr}/p/demo/v1").as_str() => "configured",
        Some(_) => "invalid",
    };
    assert_eq!(status["guardian_profile"], expected);

    let status0: Value = http_client
        .get(format!("http://{}/admin/v1/capabilities", daemon.admin_addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status0["ok"], true);
    assert_eq!(status0["available"], true);
    assert_eq!(status0["model"], "demo");
    assert!(status0["last_check"].is_null());
    assert_eq!(
        requests.load(Ordering::SeqCst),
        0,
        "polling status must never make a live model request"
    );

    let result: Value = http_client
        .post(format!(
            "http://{}/admin/v1/capabilities/check",
            daemon.admin_addr
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(result["ok"], true);
    assert_eq!(result["result"]["model"], "demo");
    assert_eq!(result["result"]["passed"], false);
    assert!(result["result"]["report"]
        .as_str()
        .unwrap()
        .contains("Vision: no"));
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "the explicit trigger must make exactly one check"
    );

    let status1: Value = http_client
        .get(format!("http://{}/admin/v1/capabilities", daemon.admin_addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status1["last_check"]["passed"], false);
    assert_eq!(status1["last_check"]["model"], "demo");
    // Reusing the identical URL after a switch must not revive the old observation.
    {
        use sky_bridge::upstream_router::BridgeRoutingMode;
        let mut target = daemon.control_state.target.write().unwrap();
        let url = target.upstream_url.clone();
        target.switch(BridgeRoutingMode::Official, url.clone());
        target.switch(BridgeRoutingMode::Custom, url);
    }
    let returned: Value = http_client
        .get(format!("http://{}/admin/v1/capabilities", daemon.admin_addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(returned["model"], "demo");
    assert!(returned["last_check"].is_null());

    // Changing transport for the same model must be visible before inference.
    daemon.control_state.target.write().unwrap().switch(
        sky_bridge::upstream_router::BridgeRoutingMode::Custom,
        format!("ws://{mock_addr}/p/demo/v1/realtime"),
    );
    let socket: Value = http_client
        .get(format!("http://{}/admin/v1/capabilities", daemon.admin_addr))
        .send().await.unwrap().json().await.unwrap();
    assert_eq!(socket["model"], "demo");
    assert!(socket["last_check"].is_null());
    assert_eq!(socket["capabilities"]["adapter"], "realtime");
    assert_eq!(socket["capabilities"]["vision"], "unknown");

    let capabilities = &result["result"]["capabilities"];
    assert_eq!(capabilities["adapter"], "open_ai_compat");
    assert_eq!(capabilities["vision"], "not_observed");
    assert_eq!(capabilities["actions"], "not_observed");
    assert_eq!(capabilities["output_streaming"], "unknown");
    assert_eq!(capabilities["persistent_session_context"], "unsupported_by_adapter");
    assert_eq!(capabilities["native_multimodal_streaming"], "unsupported_by_adapter");
    assert_eq!(capabilities["cancellation"]["local_abort"], true);
    assert_eq!(capabilities["cancellation"]["remote_stop"], "unknown");
    assert_eq!(&status1["last_check"]["capabilities"], capabilities);
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "re-reading status must reuse the cached result, not rerun the check"
    );

    let _ = std::fs::remove_dir_all(&temp_dir);
}

/// Official passthrough has no custom model configured: the capability check must
/// fail closed and clearly, never attempting a network call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_check_fails_closed_for_official_passthrough() {
    let temp_dir = std::env::temp_dir().join(format!(
        "sky_bridge_capability_official_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let daemon = start_bridge_daemon(capability_test_cli(&temp_dir, None, "official"))
        .await
        .unwrap();
    let http_client = reqwest::Client::builder().no_proxy().build().unwrap();

    let status: Value = http_client
        .get(format!("http://{}/admin/v1/capabilities", daemon.admin_addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["available"], false);
    assert!(status["model"].is_null());
    assert!(status["reason"]
        .as_str()
        .unwrap()
        .contains("passthrough"));
    assert!(status["last_check"].is_null());

    let resp = http_client
        .post(format!(
            "http://{}/admin/v1/capabilities/check",
            daemon.admin_addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], false);
    assert!(body["error"].as_str().unwrap().contains("passthrough"));

    let _ = std::fs::remove_dir_all(&temp_dir);
}

/// A generic custom upstream that isn't a SkyBridge model profile has no model
/// SkyBridge itself can check: fail closed with a clear reason, same as official.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_check_fails_closed_for_a_generic_custom_upstream_without_a_known_model() {
    let temp_dir = std::env::temp_dir().join(format!(
        "sky_bridge_capability_generic_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let daemon = start_bridge_daemon(capability_test_cli(
        &temp_dir,
        Some(format!("http://{addr}")),
        "custom",
    ))
    .await
    .unwrap();
    let http_client = reqwest::Client::builder().no_proxy().build().unwrap();

    let status: Value = http_client
        .get(format!("http://{}/admin/v1/capabilities", daemon.admin_addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["available"], false);
    assert!(status["model"].is_null());
    assert!(status["reason"].as_str().unwrap().contains("not a"));

    let resp = http_client
        .post(format!(
            "http://{}/admin/v1/capabilities/check",
            daemon.admin_addr
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);

    let _ = std::fs::remove_dir_all(&temp_dir);
}

/// Saved AI check preferences start off, change one role at a time, and survive a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ai_check_preferences_default_off_and_persist_one_role_across_restart() {
    let temp_dir = std::env::temp_dir().join(format!(
        "sky_bridge_ai_check_persist_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let http_client = reqwest::Client::builder().no_proxy().build().unwrap();
    let daemon = start_bridge_daemon(capability_test_cli(&temp_dir, None, "official"))
        .await
        .unwrap();
    let url = format!("http://{}/admin/v1/ai-checks", daemon.admin_addr);

    let resp = http_client.get(&url).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let initial: Value = resp.json().await.unwrap();
    assert_eq!(
        initial,
        json!({"decision": false, "guardian": false, "verifier": false})
    );

    let expected = json!({"decision": false, "guardian": true, "verifier": false});
    let resp = http_client
        .post(&url)
        .json(&json!({"role": "guardian", "enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let updated: Value = resp.json().await.unwrap();
    assert_eq!(updated, expected);

    daemon.shutdown().await;
    drop(daemon);
    let restarted = start_bridge_daemon(capability_test_cli(&temp_dir, None, "official"))
        .await
        .unwrap();
    let resp = http_client
        .get(format!("http://{}/admin/v1/ai-checks", restarted.admin_addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let reloaded: Value = resp.json().await.unwrap();
    assert_eq!(reloaded, expected);

    restarted.shutdown().await;
    let _ = std::fs::remove_dir_all(&temp_dir);
}

/// An unknown role is refused by the route itself and changes nothing, in memory or on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ai_check_preferences_reject_unknown_role_without_changing_state() {
    let temp_dir = std::env::temp_dir().join(format!(
        "sky_bridge_ai_check_unknown_{}",
        uuid::Uuid::new_v4().simple()
    ));
    let http_client = reqwest::Client::builder().no_proxy().build().unwrap();
    let daemon = start_bridge_daemon(capability_test_cli(&temp_dir, None, "official"))
        .await
        .unwrap();
    let url = format!("http://{}/admin/v1/ai-checks", daemon.admin_addr);

    // Start from a non-default state so an accidental reset is also caught.
    let resp = http_client
        .post(&url)
        .json(&json!({"role": "guardian", "enabled": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let config_file = temp_dir.join("bridge_config.json");
    let saved = std::fs::read(&config_file).unwrap();
    let checks = temp_dir.join("ai-checks.json");
    let original = std::fs::read(&checks).unwrap();

    for role in ["unknown", "Guardian", "decision", "verifier"] {
        let status = http_client
            .post(&url)
            .json(&json!({"role": role, "enabled": true}))
            .send()
            .await
            .unwrap()
            .status();
        assert!(
            matches!(status.as_u16(), 400 | 422),
            "role {role:?} must be rejected as invalid input, got {status}"
        );
    }

    let resp = http_client.get(&url).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let current: Value = resp.json().await.unwrap();
    assert_eq!(
        current,
        json!({"decision": false, "guardian": true, "verifier": false})
    );
    assert_eq!(std::fs::read(&config_file).unwrap(), saved);
    assert_eq!(std::fs::read(&checks).unwrap(), original);

    daemon.shutdown().await;
    let _ = std::fs::remove_dir_all(&temp_dir);
}
