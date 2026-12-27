use anyhow::Result;
use clap::Parser;
use sky_bridge_agent_server::config::{loggable_url, AgentServerConfig, CliArgs};
use sky_bridge_agent_server::{model_check, run_server};
use std::process::ExitCode;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let cli = CliArgs::parse();
    if cli.check_model {
        let config = AgentServerConfig::from_cli(cli)?;
        println!("{}", model_check::notice(&config));
        let (report, passed) = model_check::check_model(&config).await?;
        println!("{report}");
        return Ok(if passed {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        });
    }
    init_tracing(cli.json_logs);

    let resource_log_seconds = cli.resource_log_seconds;
    let config = AgentServerConfig::from_cli(cli)?;
    info!(
        bind_addr = %config.bind_addr(),
        tls_enabled = config.tls_cert.is_some(),
        provider = config.provider.as_str(),
        voice_protocol = config.voice_protocol.as_str(),
        coord_space = ?config.resolved_coord_space(),
        cua_model = %config.cua_model,
        cua_http_url = %loggable_url(config.cua_http_url()),
        sliding_window_images = config.sliding_window_images,
        max_settle_ms = config.max_settle_ms,
        frame_settle_threshold = config.frame_settle_threshold,
        trace_dir = ?config.trace_dir,
        trace_max_sessions = config.trace_max_sessions,
        "starting SkyBridge multi-provider agent server"
    );

    run_server(config, resource_log_seconds).await?;
    Ok(ExitCode::SUCCESS)
}

fn init_tracing(json_logs: bool) {
    use tracing_subscriber::{filter::Targets, prelude::*};
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,webrtc=warn,SCTP=warn"));
    // Keep raw handshakes and frames out even with module-specific trace directives.
    let transport = Targets::new()
        .with_default(tracing::level_filters::LevelFilter::TRACE)
        .with_target("tungstenite", tracing::level_filters::LevelFilter::OFF)
        .with_target("tokio_tungstenite", tracing::level_filters::LevelFilter::OFF);
    let subscriber = tracing_subscriber::registry().with(filter).with(transport);
    let format = tracing_subscriber::fmt::layer().with_target(true);
    if json_logs {
        let _ = subscriber.with(format.json()).try_init();
    } else {
        let _ = subscriber.with(format.compact()).try_init();
    }
}
