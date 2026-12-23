use super::*;
use sky_bridge_agent_server::orchestrator::{AppActivation, AppTarget};
use sky_bridge_protocol::sim_client::{
    RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient,
};
use sky_bridge_protocol::{ServerWireEvent, TaskState};

#[derive(Default)]
struct Desktop {
    requests: Mutex<Vec<&'static str>>,
    stuck: bool,
    observations: Mutex<std::collections::VecDeque<Option<&'static str>>>,
}

#[async_trait::async_trait]
impl AppActivation for Desktop {
    async fn frontmost_bundle(&self) -> Option<String> {
        if let Some(bundle) = self.observations.lock().unwrap().pop_front() {
            return bundle.map(str::to_owned);
        }
        let requests = self.requests.lock().unwrap();
        Some(
            if self.stuck || requests.is_empty() {
                "com.openai.codex"
            } else {
                requests[0]
            }
            .into(),
        )
    }

    async fn activate(&self, target: AppTarget) -> bool {
        self.requests.lock().unwrap().push(target.bundle());
        true
    }
}

async fn run(desktop: Arc<Desktop>, guardian: bool) -> Option<String> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let url = "http://127.0.0.1:1/p/local/v1";
    let config = Profile::parse(url)
        .unwrap()
        .agent_config(None, guardian.then_some(url))
        .unwrap();
    let gateway = sky_bridge_agent_server::build_gateway_config(&config);
    let agent = CascadeOrchestratorBackend::new(config)
        .unwrap()
        .with_frontmost(|| panic!("unexpected native input"))
        .with_app_activation(desktop);
    let backend = Backend(Arc::new(Generation::default()), agent);
    let router = sky_bridge_protocol::axum_router(Arc::new(backend), gateway);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let executor = Arc::new(RecordingActionExecutor::default());
    let sim = SkyBridgeSimClient::connect(
        SimConnectOptions {
            base_url,
            ..Default::default()
        },
        executor.clone(),
    )
    .await
    .unwrap();
    sim.send_text_prompt("Focus the Hermes app, please.")
        .await
        .unwrap();
    let reason = tokio::time::timeout(Duration::from_secs(6), async {
        let mut events = sim.server_events_rx.lock().await;
        loop {
            if let ServerWireEvent::MemoryUpdate {
                update: Some(update),
                ..
            } = events.recv().await.unwrap()
            {
                if let Some(task) = update
                    .upsert_tasks
                    .into_iter()
                    .find(|t| t.state == TaskState::Done)
                {
                    break task.reason;
                }
            }
        }
    })
    .await
    .unwrap();
    let _ = sim.close().await;
    server.abort();
    assert!(executor.updates.lock().await.is_empty());
    reason
}

#[tokio::test]
async fn verifies_hermes_instead_of_chatgpt() {
    let desktop = Arc::new(Desktop::default());
    assert_eq!(run(desktop.clone(), false).await, None);
    assert_eq!(
        *desktop.requests.lock().unwrap(),
        ["com.nousresearch.hermes"]
    );
}

#[tokio::test]
async fn wrong_frontmost_stops_without_retry() {
    let desktop = Arc::new(Desktop {
        stuck: true,
        ..Default::default()
    });
    assert_eq!(
        run(desktop.clone(), false).await.as_deref(),
        Some("Could not verify app focus.")
    );
    assert_eq!(
        *desktop.requests.lock().unwrap(),
        ["com.nousresearch.hermes"]
    );
}

async fn check_focus_loss(after: Option<&'static str>) {
    let desktop = Arc::new(Desktop {
        observations: Mutex::new(
            [
                Some("com.openai.codex"),
                Some(AppTarget::Hermes.bundle()),
                after,
            ]
            .into(),
        ),
        ..Default::default()
    });
    let reason = run(desktop.clone(), false).await;
    assert_eq!(
        *desktop.requests.lock().unwrap(),
        [AppTarget::Hermes.bundle()]
    );
    assert_eq!(reason.as_deref(), Some("Could not verify app focus."));
}

#[tokio::test]
async fn unreadable_identity_stops_without_reactivation() {
    check_focus_loss(None).await;
}

#[tokio::test]
async fn manual_switch_to_another_app_is_not_overridden() {
    check_focus_loss(Some("com.apple.TextEdit")).await;
}

#[tokio::test]
async fn already_frontmost_skips_guard_and_activation() {
    let desktop = Arc::new(Desktop {
        observations: Mutex::new(
            [Some(AppTarget::Hermes.bundle()), Some("com.apple.finder")].into(),
        ),
        ..Default::default()
    });
    assert_eq!(run(desktop.clone(), false).await, None);
    assert!(desktop.requests.lock().unwrap().is_empty());
    assert_eq!(desktop.observations.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn configured_guardian_blocks_local_activation() {
    let desktop = Arc::new(Desktop::default());
    assert_eq!(
        run(desktop.clone(), true).await.as_deref(),
        Some("Guardian cannot authorize app activation.")
    );
    assert!(desktop.requests.lock().unwrap().is_empty());
}
