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
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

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
    let mut expected = vec!["ok", "unix_ms"];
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
