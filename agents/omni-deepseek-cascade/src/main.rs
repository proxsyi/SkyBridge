use anyhow::Result;
use clap::Parser;
use sky_bridge_agent_server::config::{loggable_url, AgentServerConfig, CliArgs};
use sky_bridge_agent_server::run_server;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = CliArgs::parse();
    init_tracing(cli.json_logs);

    let config = AgentServerConfig::from_cli(cli)?;
    info!(
        bind_addr = %config.bind_addr(),
        tls_enabled = config.tls_cert.is_some(),
        provider = config.provider.as_str(),
        voice_protocol = config.voice_protocol.as_str(),
        coord_space = ?config.resolved_coord_space(),
        omni_model = %config.omni_model,
        omni_voice = %config.omni_voice,
        cua_model = %config.cua_model,
        cua_http_url = %loggable_url(config.cua_http_url()),
        sliding_window_images = config.sliding_window_images,
        max_settle_ms = config.max_settle_ms,
        frame_settle_threshold = config.frame_settle_threshold,
        bridge_sidecar_url = ?config.bridge_sidecar_url,
        trace_dir = ?config.trace_dir,
        trace_max_sessions = config.trace_max_sessions,
        "starting SkyBridge multi-provider Demo Agent Server"
    );

    run_server(config).await
}

fn init_tracing(json_logs: bool) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,webrtc=warn,SCTP=warn"));

    if json_logs {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .with_target(true)
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(true)
            .compact()
            .try_init();
    }
}
