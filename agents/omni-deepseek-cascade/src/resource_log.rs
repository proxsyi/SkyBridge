//! Optional log of this server's own CPU, memory and WebRTC traffic. See `docs/resource-usage.md`.

use anyhow::Result;
use async_trait::async_trait;
use serde::Serialize;
use sky_bridge_protocol::session_traffic::WeakSessionHandle;
use sky_bridge_protocol::{
    BootstrapSessionOffer, SessionHandle, SkyBridgeAgentBackend, SkyBridgeSessionHandler,
};
use sky_bridge_server_kit::{unix_now_ms, ResourceSampler};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::info;

/// Passes sessions on to the real backend and remembers which ones are open.
pub(crate) struct SessionTracker {
    backend: Arc<dyn SkyBridgeAgentBackend>,
    sessions: Mutex<Vec<WeakSessionHandle>>,
}

#[derive(Debug, Serialize)]
struct SessionBytes {
    session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes_sent: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes_received: Option<u64>,
}

impl SessionTracker {
    pub(crate) fn new(backend: Arc<dyn SkyBridgeAgentBackend>) -> Self {
        Self {
            backend,
            sessions: Mutex::new(Vec::new()),
        }
    }

    /// Open sessions, after forgetting closed ones.
    pub(crate) fn open_sessions(&self) -> Vec<SessionHandle> {
        let mut open = Vec::new();
        self.sessions.lock().unwrap().retain(|session| {
            let handle = session.upgrade();
            let keep = handle.is_some();
            open.extend(handle);
            keep
        });
        open
    }

    async fn session_bytes(&self) -> Vec<SessionBytes> {
        let mut rows = Vec::new();
        for session in self.open_sessions() {
            if session.is_connected() {
                let traffic = session.traffic().await;
                rows.push(SessionBytes {
                    session_id: session.session_id().to_owned(),
                    bytes_sent: traffic.map(|t| t.bytes_sent),
                    bytes_received: traffic.map(|t| t.bytes_received),
                });
            }
        }
        rows
    }
}

#[async_trait]
impl SkyBridgeAgentBackend for SessionTracker {
    async fn on_session_started(
        &self,
        session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
        let session = handle.downgrade();
        let handler = self
            .backend
            .on_session_started(session_id, offer, handle)
            .await?;
        // Also drops closed sessions, so the list stays short between samples.
        self.open_sessions();
        self.sessions.lock().unwrap().push(session);
        Ok(handler)
    }
}

/// Logs one `resource_usage` event now and then one every `period`.
pub(crate) async fn log_resource_usage(period: Duration, tracker: Arc<SessionTracker>) {
    let mut sampler = ResourceSampler::default();
    loop {
        log_once(&mut sampler, &tracker.session_bytes().await);
        tokio::time::sleep(period).await;
    }
}

fn log_once(sampler: &mut ResourceSampler, sessions: &[SessionBytes]) {
    let sample = sampler.sample();
    // A total is left out if any session could not be read.
    let bytes_sent: Option<u64> = sessions.iter().map(|s| s.bytes_sent).sum();
    let bytes_received: Option<u64> = sessions.iter().map(|s| s.bytes_received).sum();
    info!(
        stage = "resource_usage",
        unix_ms = unix_now_ms(),
        cpu_time_ms = sample.map(|s| s.cpu_time_ms),
        cpu_percent = sample.and_then(|s| s.cpu_percent),
        physical_footprint_bytes = sample.map(|s| s.physical_footprint_bytes),
        resident_bytes = sample.map(|s| s.resident_bytes),
        webrtc_bytes_sent = bytes_sent,
        webrtc_bytes_received = bytes_received,
        webrtc_sessions = serde_json::to_string(sessions).ok(),
        "resource usage"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::build_router;
    use crate::config::{AgentServerConfig, CliArgs};
    use clap::Parser;
    use sky_bridge_protocol::sim_client::{
        RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient,
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resource_log_is_opt_in_and_counts_only_open_webrtc_sessions() {
        let env_file = std::env::temp_dir().join(format!("sb-res-{}.env", uuid::Uuid::new_v4()));
        std::fs::write(&env_file, "").unwrap();
        let args = [
            "omni-deepseek-cascade",
            "--provider",
            "local",
            "--voice-model",
            "none",
            "--no-model-trace",
            "--env-file",
            env_file.to_str().unwrap(),
        ];
        let cli = CliArgs::parse_from(args);
        assert_eq!(cli.resource_log_seconds, None);
        for (value, valid) in [("0", false), ("1", true)] {
            let args = args.into_iter().chain(["--resource-log-seconds", value]);
            assert_eq!(CliArgs::try_parse_from(args).is_ok(), valid);
        }

        let config = AgentServerConfig::from_cli(cli).unwrap();
        let _ = std::fs::remove_file(&env_file);
        let (router, _, tracker) = build_router(config, true).unwrap();
        let tracker = tracker.unwrap();
        assert!(tracker.session_bytes().await.is_empty());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            Arc::new(RecordingActionExecutor::default()),
        )
        .await
        .unwrap();

        let mut before = tracker.session_bytes().await;
        for _ in 0..100 {
            if !before.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            before = tracker.session_bytes().await;
        }
        assert_eq!(before.len(), 1);
        for shade in 0..5 {
            let rgb = vec![shade * 40; 640 * 360 * 3];
            sim.send_video_frame_rgb24(640, 360, &rgb, None)
                .await
                .unwrap();
        }
        // The server sends audio every 20 ms, so both directions must grow.
        let mut after = tracker.session_bytes().await;
        for _ in 0..100 {
            if after[0].bytes_sent > before[0].bytes_sent
                && after[0].bytes_received > before[0].bytes_received
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            after = tracker.session_bytes().await;
        }
        assert!(after[0].bytes_sent.unwrap() > before[0].bytes_sent.unwrap());
        assert!(after[0].bytes_received.unwrap() > before[0].bytes_received.unwrap());

        let _ = sim.close().await;
        for _ in 0..200 {
            if tracker.session_bytes().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(tracker.session_bytes().await.is_empty());
        server.abort();
    }
}
