//! # `sky-bridge`
//!
//! macOS Skydive bridge with native forwarding and an embedded loopback profile adapter.
//! - Darwin `libproc` per-process Split-TLS (`:8443`) & `SOCKS5` (`:1086`) with `rcgen` local CA
//! - Passwordless runtime toggling between **Official OpenAI** (clean system routing) and
//!   **Custom Agent Server** (`http(s)://` WebRTC signaling forwarder) backed by a connection-bound
//!   Route Watchdog `LaunchDaemon`
//! - Dual-profile `Tasks.vault/official` <-> `Tasks.vault/custom_<hash>` SQLite isolation & `AQAA` sanitizer
//! - Local control API for the macOS Menu Bar App (`:8766`)

pub mod admin_api;
#[cfg(target_os = "macos")]
pub mod guardian_prompt;
mod profile_adapter;
pub mod profile_vault;
pub mod route_watchdog;
pub mod trajectories;
pub mod upstream_router;

use crate::admin_api::{
    default_bridge_config_path, normalize_upstream_url, spawn_admin_server, BridgeControlState,
    PersistedBridgeConfig, DEFAULT_ADMIN_ADDR,
};
use crate::profile_vault::{
    default_skydive_app_support_dir, profile_key_for_mode, switch_tasks_vault_in_dir,
};
use crate::route_watchdog::{RouteLeaseClient, DEFAULT_WATCHDOG_SOCKET_PATH};
use crate::upstream_router::{
    build_bridge_gateway_router, BridgeRoutingMode, DynamicUpstreamTarget,
};
use anyhow::{Context, Result};
use clap::Parser;
use sky_bridge_protocol::{
    default_cert_dir, ensure_local_tls_certs, resolve_or_init_tls_acceptor, PerAppSplitProxy,
    PerAppSplitProxyConfig, RunningSocks5Proxy, RunningSplitProxy, Socks5LoopbackProxy,
};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{info, warn};

#[derive(Parser, Clone, Debug)]
#[command(
    name = "sky-bridge",
    about = "Agent-server-independent macOS Skydive Bridge daemon & Official/Custom switcher"
)]
pub struct BridgeCli {
    /// Darwin `libproc` PID-aware L4 TCP/TLS split-router bind address.
    #[arg(long, env = "SKY_BRIDGE_SPLIT_TLS_ADDR", default_value = "127.0.0.1:8443")]
    pub split_tls_addr: SocketAddr,

    /// Built-in RFC 1928 SOCKS5 -> local TLS gateway bind address.
    #[arg(long, env = "SKY_BRIDGE_SOCKS5_ADDR", default_value = "127.0.0.1:1086")]
    pub socks5_addr: Option<SocketAddr>,

    /// Local control-plane HTTP bind address for the macOS Menu Bar App.
    #[arg(long, env = "SKY_BRIDGE_ADMIN_ADDR", default_value = DEFAULT_ADMIN_ADDR)]
    pub admin_addr: SocketAddr,

    /// Initial upstream Custom Agent Server URL (`http://...` or `https://...`).
    #[arg(long, env = "SKY_BRIDGE_UPSTREAM_URL")]
    pub upstream_url: Option<String>,

    /// Initial routing mode (`custom` or `official`).
    #[arg(long, env = "SKY_BRIDGE_MODE")]
    pub mode: Option<String>,

    /// Comma-separated process names or executable path substrings intercepted by `--split-tls-addr`.
    #[arg(
        long,
        env = "SKY_BRIDGE_INTERCEPT_PROCESS",
        value_delimiter = ',',
        default_value = "Skydive"
    )]
    pub intercept_process: Vec<String>,

    /// Directory for pure-Rust `rcgen` local Root CA (`sky-bridge-ca.pem`) and `chatgpt.com` leaf certs.
    #[arg(long, env = "SKY_BRIDGE_CERT_DIR")]
    pub cert_dir: Option<PathBuf>,

    /// Generate/verify local TLS certificates and exit 0.
    #[arg(long, default_value_t = false)]
    pub init_certs: bool,

    /// Run as the root Route Watchdog LaunchDaemon (manages `/etc/hosts` + `pf` via Unix socket lease).
    #[arg(long, default_value_t = false)]
    pub route_watchdog: bool,

    /// Unix domain socket path for the privileged Route Watchdog daemon.
    #[arg(
        long,
        env = "SKY_BRIDGE_WATCHDOG_SOCKET",
        default_value = DEFAULT_WATCHDOG_SOCKET_PATH
    )]
    pub watchdog_socket: PathBuf,

    /// Disable connecting to the host Route Watchdog socket (for isolated unit/E2E tests).
    #[arg(long, default_value_t = false)]
    pub no_route_watchdog: bool,

    /// Persisted Bridge settings JSON path (`~/.config/sky-bridge/config.json`).
    #[arg(long, env = "SKY_BRIDGE_CONFIG")]
    pub config_file: Option<PathBuf>,

    /// Optional override for `~/Library/Application Support/com.openai.sky.dive` (pass empty to disable vaulting in tests).
    #[arg(long, env = "SKY_BRIDGE_APP_SUPPORT_DIR")]
    pub app_support_dir: Option<PathBuf>,

    /// Disable automatic `Tasks` SQLite vault symlink management.
    #[arg(long, default_value_t = false)]
    pub no_vault_isolation: bool,

    /// Optional path to `Skydive.app` bundle for automatic relaunch on mode switch.
    #[arg(long, env = "SKY_BRIDGE_APP_PATH")]
    pub skydive_app_path: Option<PathBuf>,

    /// Trace directory read by the Trajectory Inspector.
    #[arg(
        long,
        env = "SKY_BRIDGE_TRACE_DIR",
        default_value = "logs/model_traces"
    )]
    pub trace_dir: PathBuf,

    /// Emit JSON structured logs.
    #[arg(long, env = "SKY_BRIDGE_JSON_LOGS", default_value_t = false)]
    pub json_logs: bool,
}

pub struct RunningBridgeDaemon {
    pub split_proxy: Arc<RunningSplitProxy>,
    pub socks5_proxy: Option<RunningSocks5Proxy>,
    pub admin_addr: SocketAddr,
    pub control_state: Arc<BridgeControlState>,
}

impl RunningBridgeDaemon {
    pub async fn shutdown(&self) {
        // Immediately release the Route Watchdog lease so `/etc/hosts` + `pf` are restored cleanly
        let _switch = self.control_state.switching.lock().await;
        self.control_state.route_lease.deactivate_and_stop().await;
    }
}

/// Private mode of the bundled helper: save or forget one profile's API key.
/// Returns its exit code, or `None` for a normal launch. Call before parsing arguments.
pub fn run_profile_key_update_if_requested() -> Option<i32> {
    profile_adapter::run_key_update_if_requested()
}

pub fn init_bridge_certs(cert_dir: Option<&Path>) -> Result<sky_bridge_protocol::LocalTlsCertBundle> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let dir = cert_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(default_cert_dir);
    ensure_local_tls_certs(&dir)
}

pub async fn start_bridge_daemon(cli: BridgeCli) -> Result<RunningBridgeDaemon> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let config_path = cli.config_file.unwrap_or_else(default_bridge_config_path);
    let mut persisted = PersistedBridgeConfig::load_or_default(&config_path);

    if let Some(url) = cli.upstream_url.as_deref() {
        let clean = normalize_upstream_url(url);
        if !clean.is_empty() {
            persisted.upstream_url = clean;
        } else if admin_api::websocket_scheme(url).is_some() {
            anyhow::bail!("Invalid Realtime profile");
        }
    }
    if admin_api::websocket_scheme(&persisted.upstream_url).is_some()
        && profile_adapter::Profile::parse(&persisted.upstream_url).is_none()
    {
        anyhow::bail!("Invalid saved Realtime profile");
    }

    if let Some(m) = cli.mode.as_deref() {
        persisted.mode = if m.eq_ignore_ascii_case("official") {
            BridgeRoutingMode::Official
        } else if m.eq_ignore_ascii_case("custom") {
            BridgeRoutingMode::Custom
        } else {
            anyhow::bail!("Invalid routing mode: expected official or custom");
        };
    }
    if persisted.mode == BridgeRoutingMode::Custom && persisted.upstream_url.trim().is_empty() {
        if cli.mode.is_some() {
            anyhow::bail!("Custom mode requires a server URL");
        }
        persisted.mode = BridgeRoutingMode::Official;
    }
    if let Err(err) = persisted.save(&config_path) {
        warn!(kind = ?err.kind(), "could not save bridge settings at startup");
    }

    let mut initial = DynamicUpstreamTarget::new(persisted.mode, persisted.upstream_url.clone());
    initial.codex = Arc::new(RwLock::new(persisted.codex.clone()));
    let target = Arc::new(RwLock::new(initial));

    let trace_dir_abs = crate::trajectories::resolve_trace_root(&cli.trace_dir);
    let gateway_router = build_bridge_gateway_router(Arc::clone(&target));
    let tls_acceptor = resolve_or_init_tls_acceptor(None, None, cli.cert_dir.as_deref())
        .context("failed initializing local TLS certificate acceptor for sky-bridge")?;

    let cleaned_procs: Vec<String> = cli
        .intercept_process
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    let split_cfg = PerAppSplitProxyConfig {
        bind_addr: cli.split_tls_addr,
        bind_ipv6_loopback: true,
        intercept_processes: if cleaned_procs.is_empty() {
            vec!["Skydive".to_owned()]
        } else {
            cleaned_procs
        },
        intercept_pids: HashSet::new(),
        ..PerAppSplitProxyConfig::default()
    };

    let split_proxy = Arc::new(
        PerAppSplitProxy::spawn(split_cfg, tls_acceptor.clone(), gateway_router.clone()).await?,
    );
    split_proxy.set_intercept_enabled(persisted.mode == BridgeRoutingMode::Custom);

    let socks5_proxy = if let Some(s_addr) = cli.socks5_addr {
        Some(Socks5LoopbackProxy::spawn(s_addr, tls_acceptor, gateway_router).await?)
    } else {
        None
    };

    let app_support_dir = if cli.no_vault_isolation {
        None
    } else {
        cli.app_support_dir.or_else(default_skydive_app_support_dir)
    };

    // Ensure initial `Tasks` SQLite vault matches startup mode without killing Skydive mid-boot if already aligned:
    if let Some(ref support_dir) = app_support_dir {
        let desired_profile = profile_key_for_mode(
            persisted.mode == BridgeRoutingMode::Official,
            &persisted.upstream_url,
        );
        if support_dir.exists() {
            let _ = switch_tasks_vault_in_dir(support_dir, &desired_profile);
        }
    }

    let probe_client = reqwest::Client::builder()
        .timeout(Duration::from_millis(1_500))
        .no_proxy()
        .build()?;

    // Bind admin listener first to know actual port if `:0` was requested in tests
    let admin_listener = tokio::net::TcpListener::bind(cli.admin_addr).await?;
    let bound_admin_addr = admin_listener.local_addr()?;

    let route_lease = if cli.no_route_watchdog {
        RouteLeaseClient::disabled()
    } else {
        RouteLeaseClient::spawn(
            cli.watchdog_socket.clone(),
            persisted.mode == BridgeRoutingMode::Custom,
        )
    };

    let control_state = Arc::new(BridgeControlState {
        config_path,
        switching: Default::default(),
        persisted: Mutex::new(persisted.clone()),
        target,
        split_proxy: Some(Arc::clone(&split_proxy)),
        socks_stats: socks5_proxy.as_ref().map(|proxy| proxy.stats.clone()),
        route_lease,
        app_support_dir,
        skydive_app_override: cli.skydive_app_path,
        probe_client,
        trace_dir: trace_dir_abs,
        resources: Default::default(),
        capability_check: Default::default(),
    });

    let admin_router = crate::admin_api::build_admin_router(Arc::clone(&control_state));
    tokio::spawn(async move {
        let _ = axum::serve(admin_listener, admin_router.into_make_service_with_connect_info::<SocketAddr>()).await;
    });

    // Keep unused helper reference live for public consumers
    let _ = spawn_admin_server;

    info!(
        split_tls_addr = %split_proxy.primary_addr,
        admin_addr = %bound_admin_addr,
        mode = persisted.mode.as_str(),
        upstream_url = %persisted.upstream_url,
        "sky-bridge daemon started (100% agent-server-independent)"
    );

    Ok(RunningBridgeDaemon {
        split_proxy,
        socks5_proxy,
        admin_addr: bound_admin_addr,
        control_state,
    })
}
