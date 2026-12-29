//! Privileged Route Watchdog daemon & lease-based client for macOS `/etc/hosts` + `pf` lifecycle.
//!
//! Design invariant:
//! - `/etc/hosts` (`chatgpt.com -> 127.0.0.1 / ::1`) and `pf` anchor (`com.skybridge.local`) are
//!   ONLY active while at least one live `sky-bridge` process holds an open Unix-domain socket
//!   lease in `custom` mode.
//! - The moment `sky-bridge` switches to `official` mode (`DISABLE`), exits cleanly, or
//!   crashes / gets `kill -9`'d (macOS kernel immediately closes the socket fd -> EOF), the
//!   Watchdog removes the `/etc/hosts` lines, flushes macOS DNS cache, and flushes the `pf` anchor
//!   within milliseconds — guaranteeing zero stale routes and zero `ChatGPT.app` outages.
//! - On macOS boot (`LaunchDaemon` `RunAtLoad`), the Watchdog immediately cleans any leftover
//!   `/etc/hosts` or `pf` entries before accepting connections.

mod pf;

use anyhow::{anyhow, Context, Result};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Mutex, Notify};
use tracing::{debug, info, warn};

pub const DEFAULT_WATCHDOG_SOCKET_PATH: &str = "/var/run/sky-bridge-route-watchdog.sock";
pub const HOSTS_FILE_PATH: &str = "/etc/hosts";
pub const HOSTS_TAG: &str = "# sky-bridge-local-route";
pub const LEGACY_HOSTS_TAG: &str = "# skydive-local-dev-route";
pub const PF_ANCHOR: &str = "com.skybridge.local";
pub const LEGACY_PF_ANCHOR: &str = "com.skydive.local";
pub const PF_ANCHOR_FILE: &str = "/etc/pf.anchors/com.skybridge.local";
pub const LAUNCH_DAEMON_PLIST_PATH: &str = "/Library/LaunchDaemons/com.skybridge.route.plist";

#[cfg(unix)]
unsafe extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

/// Returns `false` only when the OS definitively reports `ESRCH` (process does not exist).
#[cfg(unix)]
fn is_pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    let ret = unsafe { kill(pid, 0) };
    if ret == 0 {
        return true;
    }
    let err = std::io::Error::last_os_error();
    err.raw_os_error() != Some(3) // 3 == ESRCH on macOS/POSIX
}

#[cfg(not(unix))]
fn is_pid_alive(_pid: i32) -> bool {
    true
}

/// Abstraction over system `/etc/hosts` + `pf` route mutations so the Watchdog lease engine
/// can be deterministically tested in-memory without root privileges.
pub trait RouteApplier: Send + Sync {
    fn activate(&self, split_port: u16) -> Result<()>;
    fn deactivate(&self) -> Result<()>;
    fn is_active(&self) -> bool;
}

/// Production macOS applier managing `/etc/hosts` (`chatgpt.com`) + `pfctl` anchor `com.skybridge.local`.
#[derive(Debug, Clone)]
pub struct MacOsRouteApplier {
    hosts_path: PathBuf,
    pf_lease: Arc<std::sync::Mutex<Option<pf::Lease>>>,
}

impl Default for MacOsRouteApplier {
    fn default() -> Self {
        Self {
            hosts_path: PathBuf::from(HOSTS_FILE_PATH),
            pf_lease: Arc::default(),
        }
    }
}

impl MacOsRouteApplier {
    fn write_hosts_atomic(&self, content: &str) -> Result<()> {
        let parent = self
            .hosts_path
            .parent()
            .unwrap_or_else(|| Path::new("/etc"));
        let tmp = parent.join(format!(".hosts.skybridge.tmp.{}", std::process::id()));
        {
            let mut f = fs::File::create(&tmp)
                .with_context(|| format!("failed creating temp hosts file {}", tmp.display()))?;
            f.write_all(content.as_bytes())?;
            f.sync_all()?;
        }
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o644));
        fs::rename(&tmp, &self.hosts_path).with_context(|| {
            let _ = fs::remove_file(&tmp);
            format!(
                "failed atomically replacing {}",
                self.hosts_path.display()
            )
        })?;
        Ok(())
    }

    fn flush_macos_dns_cache() {
        let _ = Command::new("/usr/bin/dscacheutil")
            .arg("-flushcache")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = Command::new("/usr/bin/killall")
            .args(["-HUP", "mDNSResponder"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    fn activate_with(&self, pf: &impl pf::Pf, split_port: u16) -> Result<()> {
        let mut active = self.pf_lease.lock().unwrap();
        anyhow::ensure!(active.is_none(), "a PF lease is already active");
        let lease = pf::Lease::acquire(pf, split_port)?;
        let update = || -> Result<()> {
            let current = fs::read_to_string(&self.hosts_path).context("cannot read hosts")?;
            let updated = hosts_with_route_enabled(&current);
            if updated != current {
                self.write_hosts_atomic(&updated)?;
            }
            Ok(())
        };
        if let Err(err) = update() {
            if let Err(cleanup) = lease.release(pf) {
                return Err(anyhow!("{err}; PF cleanup failed: {cleanup}"));
            }
            return Err(err);
        }
        *active = Some(lease);
        Ok(())
    }
}

pub fn hosts_with_route_enabled(existing: &str) -> String {
    let mut cleaned = hosts_with_route_removed(existing);
    if !cleaned.is_empty() && !cleaned.ends_with('\n') {
        cleaned.push('\n');
    }
    cleaned.push_str(&format!("127.0.0.1 chatgpt.com {HOSTS_TAG}\n"));
    cleaned.push_str(&format!("::1 chatgpt.com {HOSTS_TAG}\n"));
    cleaned
}

fn is_loopback_chatgpt_hosts_line(line: &str) -> bool {
    if line.contains(HOSTS_TAG) || line.contains(LEGACY_HOSTS_TAG) {
        return true;
    }
    let no_comment = line.split('#').next().unwrap_or("").trim();
    let mut parts = no_comment.split_whitespace();
    let Some(ip) = parts.next() else {
        return false;
    };
    if ip != "127.0.0.1" && ip != "::1" {
        return false;
    }
    let hosts: Vec<&str> = parts.collect();
    hosts.len() == 1 && hosts[0].eq_ignore_ascii_case("chatgpt.com")
}

pub fn hosts_with_route_removed(existing: &str) -> String {
    let mut out = String::with_capacity(existing.len());
    for line in existing.lines() {
        if is_loopback_chatgpt_hosts_line(line) {
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

pub fn hosts_has_route_entry(content: &str) -> bool {
    content.lines().any(is_loopback_chatgpt_hosts_line)
}

impl RouteApplier for MacOsRouteApplier {
    fn activate(&self, split_port: u16) -> Result<()> {
        self.activate_with(&pf::Pfctl, split_port)?;
        Self::flush_macos_dns_cache();
        info!(split_port, "Route Watchdog ACTIVATED /etc/hosts + pf anchor");
        Ok(())
    }

    fn deactivate(&self) -> Result<()> {
        // 1. Remove `/etc/hosts` entries FIRST so new connections immediately resolve upstream DNS
        let current = fs::read_to_string(&self.hosts_path).context("cannot read hosts")?;
        let cleaned = hosts_with_route_removed(&current);
        let hosts_changed = cleaned != current;
        if hosts_changed {
            self.write_hosts_atomic(&cleaned)?;
            Self::flush_macos_dns_cache();
        }

        // 2. Flush our isolated pf anchor without disturbing other system/VPN anchors
        let mut active = self.pf_lease.lock().unwrap();
        if let Some(lease) = active.take() {
            lease.release(&pf::Pfctl)?;
        } else {
            pf::clean_stale(&pf::Pfctl)?;
        }
        if hosts_changed {
            info!("Route Watchdog DEACTIVATED /etc/hosts + pf anchor (clean system routing restored)");
        } else {
            debug!("Route Watchdog ensured /etc/hosts + pf anchor are clean");
        }
        Ok(())
    }

    fn is_active(&self) -> bool {
        self.pf_lease.lock().unwrap().is_some() && fs::read_to_string(&self.hosts_path)
            .map(|s| hosts_has_route_entry(&s))
            .unwrap_or(false)
    }
}

// ---------------------------------------------------------------------------
// Privileged Watchdog Server (runs inside root LaunchDaemon)
// ---------------------------------------------------------------------------

struct WatchdogState {
    active_leases: HashMap<u64, Option<i32>>,
    route_active: bool,
}

pub async fn run_route_watchdog(socket_path: &Path, split_port: u16) -> Result<()> {
    let applier = Arc::new(MacOsRouteApplier::default());
    serve_route_watchdog_with_applier(socket_path, split_port, applier, None).await
}

/// Runs the Unix-domain-socket lease Watchdog server until `shutdown_notify` triggers (or SIGINT/SIGTERM).
pub async fn serve_route_watchdog_with_applier(
    socket_path: &Path,
    split_port: u16,
    applier: Arc<dyn RouteApplier>,
    external_shutdown: Option<Arc<Notify>>,
) -> Result<()> {
    // Critical boot/startup invariant: always start with clean `/etc/hosts` + `pf`!
    if let Err(err) = applier.deactivate() {
        warn!(%err, "Route Watchdog initial startup cleanup warning");
    }

    if let Some(parent) = socket_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed creating socket parent dir {}", parent.display()))?;
    }
    if socket_path.exists() {
        let _ = fs::remove_file(socket_path);
    }

    let listener = UnixListener::bind(socket_path)
        .with_context(|| format!("failed binding Watchdog Unix socket {}", socket_path.display()))?;
    fs::set_permissions(socket_path, fs::Permissions::from_mode(0o666)).with_context(|| {
        format!(
            "failed setting 0666 permissions on Watchdog socket {}",
            socket_path.display()
        )
    })?;

    info!(
        socket = %socket_path.display(),
        split_port,
        "SkyBridge Route Watchdog listening (connection-bound lease mode; /etc/hosts clean)"
    );

    let state = Arc::new(Mutex::new(WatchdogState {
        active_leases: HashMap::new(),
        route_active: false,
    }));
    let next_lease_id = Arc::new(AtomicU64::new(1));

    // Secondary 1-second PID liveness guard (in addition to instant kernel socket EOF cleanup)
    let guard_state = Arc::clone(&state);
    let guard_applier = Arc::clone(&applier);
    let guard_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let mut g = guard_state.lock().await;
            if g.active_leases.is_empty() {
                if g.route_active {
                    let _ = guard_applier.deactivate();
                    g.route_active = false;
                }
                continue;
            }
            let before = g.active_leases.len();
            g.active_leases.retain(|&lease_id, &mut pid_opt| match pid_opt {
                Some(pid) if !is_pid_alive(pid) => {
                    warn!(lease_id, pid, "Route Watchdog detected dead bridge PID -> revoking lease");
                    false
                }
                _ => true,
            });
            if g.active_leases.len() < before && g.active_leases.is_empty() && g.route_active {
                let _ = guard_applier.deactivate();
                g.route_active = false;
            }
        }
    });

    let accept_loop = async {
        loop {
            match listener.accept().await {
                Ok((stream, _addr)) => {
                    let lease_id = next_lease_id.fetch_add(1, Ordering::Relaxed);
                    let state_c = Arc::clone(&state);
                    let applier_c = Arc::clone(&applier);
                    tokio::spawn(async move {
                        handle_watchdog_client(stream, lease_id, split_port, state_c, applier_c)
                            .await;
                    });
                }
                Err(err) => {
                    warn!(%err, "Route Watchdog accept error");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    };

    tokio::select! {
        _ = accept_loop => {}
        _ = wait_watchdog_shutdown(external_shutdown) => {}
    }

    guard_task.abort();
    // Always clean `/etc/hosts` + `pf` when Watchdog itself stops!
    let _ = applier.deactivate();
    let _ = fs::remove_file(socket_path);
    info!("SkyBridge Route Watchdog stopped cleanly (system routing restored)");
    Ok(())
}

async fn wait_watchdog_shutdown(external_shutdown: Option<Arc<Notify>>) {
    if let Some(notify) = external_shutdown {
        notify.notified().await;
        return;
    }
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn handle_watchdog_client(
    stream: UnixStream,
    lease_id: u64,
    split_port: u16,
    state: Arc<Mutex<WatchdogState>>,
    applier: Arc<dyn RouteApplier>,
) {
    let kernel_peer_pid = stream.peer_cred().ok().and_then(|c| c.pid());
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    let mut holds_lease = false;

    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => break, // Client closed socket or process died -> instant EOF!
            Ok(_) => {
                let cmd = line.trim();
                if cmd.is_empty() {
                    continue;
                }
                let mut parts = cmd.split_whitespace();
                let verb = parts.next().unwrap_or("");
                let reply = match verb {
                    "STATUS" => {
                        let g = state.lock().await;
                        if g.route_active {
                            format!("OK ACTIVE {} PF3\n", g.active_leases.len())
                        } else {
                            "OK INACTIVE 0 PF3\n".to_owned()
                        }
                    }
                    "ENABLE" => {
                        let reported_pid = parts.next().and_then(|s| s.parse::<i32>().ok());
                        let effective_pid = kernel_peer_pid.or(reported_pid);
                        let mut g = state.lock().await;
                        g.active_leases.insert(lease_id, effective_pid);
                        holds_lease = true;
                        if !g.route_active {
                            match applier.activate(split_port) {
                                Ok(()) => {
                                    g.route_active = true;
                                    info!(
                                        lease_id,
                                        pid = ?effective_pid,
                                        leases = g.active_leases.len(),
                                        "Route lease granted"
                                    );
                                    "OK ACTIVE\n".to_owned()
                                }
                                Err(err) => {
                                    g.active_leases.remove(&lease_id);
                                    holds_lease = false;
                                    warn!(%err, "Route Watchdog activate failed");
                                    format!("ERR {}\n", err.to_string().replace(['\r', '\n'], " "))
                                }
                            }
                        } else {
                            "OK ACTIVE\n".to_owned()
                        }
                    }
                    "DISABLE" => {
                        let mut g = state.lock().await;
                        g.active_leases.remove(&lease_id);
                        holds_lease = false;
                        if g.active_leases.is_empty() && g.route_active {
                            match applier.deactivate() {
                                Ok(()) => {
                                    g.route_active = false;
                                    "OK INACTIVE\n".to_owned()
                                }
                                Err(err) => {
                                    warn!(%err, "Route Watchdog deactivate failed");
                                    format!("ERR {err}\n")
                                }
                            }
                        } else if g.route_active {
                            format!("OK ACTIVE {}\n", g.active_leases.len())
                        } else {
                            "OK INACTIVE\n".to_owned()
                        }
                    }
                    _ => "ERR unknown_command\n".to_owned(),
                };

                if write_half.write_all(reply.as_bytes()).await.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    // Connection dropped (clean close, quit, or SIGKILL crash): immediately release lease!
    if holds_lease {
        let mut g = state.lock().await;
        g.active_leases.remove(&lease_id);
        info!(
            lease_id,
            pid = ?kernel_peer_pid,
            remaining_leases = g.active_leases.len(),
            "Route lease client disconnected -> revoking lease"
        );
        if g.active_leases.is_empty() && g.route_active {
            if let Err(err) = applier.deactivate() {
                warn!(%err, "Route Watchdog auto-cleanup on client disconnect failed");
            } else {
                g.route_active = false;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unprivileged Bridge Lease Client (runs inside `sky-bridge`)
// ---------------------------------------------------------------------------

/// A confirmed route lease that is not yet owned by the reconcile loop.
/// Dropping it closes the socket, so the Watchdog revokes the lease.
pub(crate) struct RouteReservation {
    reader: BufReader<UnixStream>,
}

impl RouteReservation {
    /// Release explicitly so the route is normally gone before the caller replies.
    pub(crate) async fn release(mut self) {
        if let Err(err) = send_and_read_reply(&mut self.reader, "DISABLE\n").await {
            warn!(%err, "Route Watchdog did not confirm release; closing the lease socket");
        }
    }
}

pub struct RouteLeaseClient {
    socket_path: Option<PathBuf>,
    /// Reservation handed over by `adopt`. Its lock also orders `desired_active` and `stopped`
    /// against the reconcile loop, so a handover is never missed or mistaken for a release.
    adopted: std::sync::Mutex<Option<RouteReservation>>,
    desired_active: Arc<AtomicBool>,
    lease_held: Arc<AtomicBool>,
    last_error: std::sync::Mutex<Option<String>>,
    stopped: Arc<AtomicBool>,
    wake: Arc<Notify>,
    synced: Arc<Notify>,
}

impl RouteLeaseClient {
    pub fn disabled() -> Arc<Self> {
        Arc::new(Self {
            socket_path: None,
            adopted: std::sync::Mutex::new(None),
            desired_active: Arc::new(AtomicBool::new(false)),
            lease_held: Arc::new(AtomicBool::new(false)),
            last_error: std::sync::Mutex::new(None),
            stopped: Arc::new(AtomicBool::new(true)),
            wake: Arc::new(Notify::new()),
            synced: Arc::new(Notify::new()),
        })
    }

    pub fn spawn(socket_path: PathBuf, initial_desired_active: bool) -> Arc<Self> {
        let client = Arc::new(Self {
            socket_path: Some(socket_path.clone()),
            adopted: std::sync::Mutex::new(None),
            desired_active: Arc::new(AtomicBool::new(initial_desired_active)),
            lease_held: Arc::new(AtomicBool::new(false)),
            last_error: std::sync::Mutex::new(None),
            stopped: Arc::new(AtomicBool::new(false)),
            wake: Arc::new(Notify::new()),
            synced: Arc::new(Notify::new()),
        });

        let c = Arc::clone(&client);
        tokio::spawn(async move {
            c.reconcile_loop(socket_path).await;
        });

        client
    }

    /// Try once to activate the route, without changing the desired state or starting retries.
    pub(crate) async fn reserve(&self) -> Result<RouteReservation> {
        let path = self
            .socket_path
            .as_deref()
            .ok_or_else(|| anyhow!("Route Watchdog is disabled"))?;
        anyhow::ensure!(!self.stopped.load(Ordering::Acquire), "sky-bridge is shutting down");
        let reader = acquire_lease(path).await?;
        Ok(RouteReservation { reader })
    }

    /// Hand a confirmed lease to the reconcile loop, which keeps it alive from here on.
    /// Synchronous so a caller can commit its own state without a cancellation point.
    pub(crate) fn adopt(&self, reservation: RouteReservation) {
        let mut adopted = self.adopted.lock().unwrap();
        if self.stopped.load(Ordering::Acquire) {
            return; // Shutting down: dropping the reservation releases the route.
        }
        *adopted = Some(reservation);
        *self.last_error.lock().unwrap() = None;
        self.lease_held.store(true, Ordering::Release);
        self.desired_active.store(true, Ordering::Release);
        drop(adopted);
        self.wake.notify_one();
    }

    /// Flip desired route state (`true` for Custom mode, `false` for Official mode) and wait
    /// briefly for the Watchdog to acknowledge so `Skydive.app` relaunches with consistent routing.
    pub async fn set_active(&self, active: bool) -> bool {
        if self.socket_path.is_none() {
            return false;
        }
        self.desired_active.store(active, Ordering::Release);
        self.wake.notify_one();
        // Startup or a previous transition may signal before this one finishes.
        let synced = async {
            loop {
                let waiter = self.synced.notified();
                if self.is_lease_held() == active {
                    return true;
                }
                if self.desired_active.load(Ordering::Acquire) != active
                    || (active && self.last_error().is_some()) {
                    return false;
                }
                waiter.await;
            }
        };
        tokio::time::timeout(Duration::from_millis(1_500), synced)
            .await
            .unwrap_or(false)
    }

    /// Cleanly release any active route lease before `sky-bridge` exits.
    pub async fn deactivate_and_stop(&self) {
        if self.socket_path.is_none() {
            return;
        }
        self.desired_active.store(false, Ordering::Release);
        self.stopped.store(true, Ordering::Release);
        let waiter = self.synced.notified();
        self.wake.notify_one();
        let _ = tokio::time::timeout(Duration::from_millis(1_000), waiter).await;
    }

    pub fn is_lease_held(&self) -> bool {
        self.lease_held.load(Ordering::Acquire)
    }

    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    /// Lightweight probe used by `/admin/v1/status` to verify the root Watchdog is alive.
    pub async fn probe_watchdog_ready(&self) -> bool {
        self.watchdog_compatibility().await == Some(true)
    }

    /// None = unavailable, Some(false) = older daemon still installed.
    pub async fn watchdog_compatibility(&self) -> Option<bool> {
        let Some(ref path) = self.socket_path else {
            return None;
        };
        watchdog_compatibility(path).await
    }

    async fn reconcile_loop(&self, socket_path: PathBuf) {
        let mut active_stream: Option<BufReader<UnixStream>> = None;

        loop {
            let (want, is_stopped, adopted) = {
                let mut adopted = self.adopted.lock().unwrap();
                (
                    self.desired_active.load(Ordering::Acquire),
                    self.stopped.load(Ordering::Acquire),
                    adopted.take(),
                )
            };

            if !want || is_stopped {
                if let Some(mut reader) = active_stream.take() {
                    let _ = send_and_read_reply(&mut reader, "DISABLE\n").await;
                    drop(reader);
                }
                if let Some(reservation) = adopted {
                    reservation.release().await;
                }
                self.lease_held.store(false, Ordering::Release);
                *self.last_error.lock().unwrap() = None;
                self.synced.notify_waiters();
                if is_stopped {
                    break;
                }
                self.wake.notified().await;
                continue;
            }

            // want == true
            if let Some(reservation) = adopted {
                // Replaces any older stream; closing that one revokes only its own lease.
                active_stream = Some(reservation.reader);
                *self.last_error.lock().unwrap() = None;
                self.lease_held.store(true, Ordering::Release);
                self.synced.notify_waiters();
            }
            if active_stream.is_none() {
                match acquire_lease(&socket_path).await {
                    Ok(reader) => {
                        info!(socket = %socket_path.display(), "Acquired live Route Watchdog lease");
                        active_stream = Some(reader);
                        *self.last_error.lock().unwrap() = None;
                        self.lease_held.store(true, Ordering::Release);
                        self.synced.notify_waiters();
                    }
                    Err(err) => {
                        *self.last_error.lock().unwrap() = Some(err.to_string());
                        debug!(%err, socket = %socket_path.display(), "Route Watchdog unavailable; will retry");
                        self.lease_held.store(false, Ordering::Release);
                        self.synced.notify_waiters();
                        tokio::select! {
                            _ = self.wake.notified() => {}
                            _ = tokio::time::sleep(Duration::from_millis(600)) => {}
                        }
                        continue;
                    }
                }
            }

            // Hold the Unix socket open while `want == true`; immediately wake on mode change,
            // shutdown, OR if Watchdog restarts / closes our socket.
            if let Some(ref mut reader) = active_stream {
                let mut probe_line = String::new();
                tokio::select! {
                    _ = self.wake.notified() => {}
                    res = reader.read_line(&mut probe_line) => {
                        match res {
                            Ok(0) | Err(_) => {
                                warn!("Route Watchdog socket closed unexpectedly; will re-acquire lease");
                                active_stream = None;
                                self.lease_held.store(false, Ordering::Release);
                                tokio::time::sleep(Duration::from_millis(300)).await;
                            }
                            Ok(_) => {}
                        }
                    }
                }
            }
        }
    }
}

async fn acquire_lease(socket_path: &Path) -> Result<BufReader<UnixStream>> {
    let stream = tokio::time::timeout(Duration::from_millis(600), UnixStream::connect(socket_path))
        .await
        .map_err(|_| anyhow!("connect timeout to {}", socket_path.display()))??;
    let mut reader = BufReader::new(stream);
    // Never let a previous LaunchDaemon perform a full ruleset reload.
    let status = send_and_read_reply(&mut reader, "STATUS\n").await?;
    anyhow::ensure!(status.trim_end().ends_with(" PF3"), "Route Watchdog update required");
    let cmd = format!("ENABLE {}\n", std::process::id());
    let reply = send_and_read_reply(&mut reader, &cmd).await?;
    if matches!(reply.as_str(), "OK ACTIVE\n" | "OK ACTIVE\r\n") {
        Ok(reader)
    } else {
        Err(anyhow!("Watchdog rejected ENABLE: {}", reply.trim()))
    }
}

async fn send_and_read_reply(reader: &mut BufReader<UnixStream>, cmd: &str) -> Result<String> {
    tokio::time::timeout(
        Duration::from_millis(1_000),
        reader.get_mut().write_all(cmd.as_bytes()),
    )
    .await
    .map_err(|_| anyhow!("write timeout to Watchdog"))??;
    let mut resp = String::new();
    let n = tokio::time::timeout(Duration::from_millis(1_000), reader.read_line(&mut resp))
        .await
        .map_err(|_| anyhow!("read timeout from Watchdog"))??;
    if n == 0 {
        return Err(anyhow!("Watchdog closed socket before reply"));
    }
    Ok(resp)
}

pub async fn probe_watchdog_socket(socket_path: &Path) -> bool {
    watchdog_compatibility(socket_path).await == Some(true)
}

async fn watchdog_compatibility(socket_path: &Path) -> Option<bool> {
    let Ok(Ok(stream)) =
        tokio::time::timeout(Duration::from_millis(300), UnixStream::connect(socket_path)).await
    else {
        return None;
    };
    let mut reader = BufReader::new(stream);
    match send_and_read_reply(&mut reader, "STATUS\n").await {
        Ok(resp) if resp.starts_with("OK ") => Some(resp.trim_end().ends_with(" PF3")),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockRouteApplier {
        active: AtomicBool,
        activate_calls: AtomicU64,
        deactivate_calls: AtomicU64,
    }

    impl MockRouteApplier {
        fn new(initially_dirty: bool) -> Self {
            Self {
                active: AtomicBool::new(initially_dirty),
                activate_calls: AtomicU64::new(0),
                deactivate_calls: AtomicU64::new(0),
            }
        }
    }

    impl RouteApplier for MockRouteApplier {
        fn activate(&self, _split_port: u16) -> Result<()> {
            self.activate_calls.fetch_add(1, Ordering::SeqCst);
            self.active.store(true, Ordering::SeqCst);
            Ok(())
        }

        fn deactivate(&self) -> Result<()> {
            self.deactivate_calls.fetch_add(1, Ordering::SeqCst);
            self.active.store(false, Ordering::SeqCst);
            Ok(())
        }

        fn is_active(&self) -> bool {
            self.active.load(Ordering::SeqCst)
        }
    }

    #[test]
    fn hosts_enable_and_remove_preserve_unrelated_lines_and_clean_legacy_tags() {
        let orig = "127.0.0.1\tlocalhost\n127.0.0.1 chatgpt.com\n::1 chatgpt.com\n127.0.0.1 chatgpt.com # skydive-local-dev-route\n::1 chatgpt.com # skydive-local-dev-route\n39.0.0.0 invalid.domain\n";
        let enabled = hosts_with_route_enabled(orig);
        assert!(enabled.contains("127.0.0.1\tlocalhost"));
        assert!(enabled.contains("39.0.0.0 invalid.domain"));
        assert!(enabled.contains("127.0.0.1 chatgpt.com # sky-bridge-local-route"));
        assert!(enabled.contains("::1 chatgpt.com # sky-bridge-local-route"));
        assert!(!enabled.contains("skydive-local-dev-route"));
        assert!(hosts_has_route_entry(&enabled));

        let removed = hosts_with_route_removed(&enabled);
        assert_eq!(removed, "127.0.0.1\tlocalhost\n39.0.0.0 invalid.domain\n");
        assert!(!hosts_has_route_entry(&removed));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refuses_to_activate_a_pre_upgrade_daemon() {
        for legacy_status in ["OK INACTIVE 0\n", "OK INACTIVE 0 PF2\n"] {
            let path = std::env::temp_dir().join(format!("sb-{}.sock", &uuid::Uuid::new_v4().simple().to_string()[..8]));
            let listener = UnixListener::bind(&path).unwrap();
            let reply = legacy_status.as_bytes().to_vec();
            let server = tokio::spawn(async move {
                let mut stream = BufReader::new(listener.accept().await.unwrap().0);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert_eq!(line, "STATUS\n");
                stream.get_mut().write_all(&reply).await.unwrap();
                assert_eq!(stream.read_line(&mut line).await.unwrap(), 0);
            });
            let result = acquire_lease(&path).await;
            assert!(result.unwrap_err().to_string().contains("update required"));
            server.await.unwrap();
            fs::remove_file(&path).unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watchdog_cleans_on_startup_toggles_cleanly_and_auto_deactivates_on_abrupt_drop() {
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let sock_path = PathBuf::from(format!("/tmp/lg_wd_{short_id}.sock"));
        let applier = Arc::new(MockRouteApplier::new(true)); // simulate dirty hosts after crash/reboot
        let shutdown = Arc::new(Notify::new());

        let srv_sock = sock_path.clone();
        let srv_applier: Arc<dyn RouteApplier> = applier.clone();
        let srv_shutdown = Arc::clone(&shutdown);
        let server = tokio::spawn(async move {
            serve_route_watchdog_with_applier(&srv_sock, 8443, srv_applier, Some(srv_shutdown))
                .await
                .unwrap();
        });

        // Wait until Watchdog socket is listening
        for _ in 0..30 {
            if probe_watchdog_socket(&sock_path).await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(probe_watchdog_socket(&sock_path).await);
        // 1. Startup invariant: dirty route was cleaned immediately before any lease!
        assert!(!applier.is_active());
        assert_eq!(applier.deactivate_calls.load(Ordering::SeqCst), 1);

        // 2. Lease client turns Custom ON -> activates route
        let client = RouteLeaseClient::spawn(sock_path.clone(), false);
        assert!(!applier.is_active());
        assert!(client.set_active(true).await);
        assert!(applier.is_active());
        assert_eq!(applier.activate_calls.load(Ordering::SeqCst), 1);

        // 3. Lease client turns Custom OFF -> deactivates route immediately
        assert!(client.set_active(false).await);
        assert!(!applier.is_active());
        assert_eq!(applier.deactivate_calls.load(Ordering::SeqCst), 2);
        client.deactivate_and_stop().await;

        // 4. Simulate abrupt process crash (raw socket dropped without sending DISABLE!)
        let raw_reader = acquire_lease(&sock_path).await.unwrap();
        assert!(applier.is_active());
        drop(raw_reader); // kernel closes fd -> instant EOF to Watchdog!

        for _ in 0..20 {
            if !applier.is_active() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            !applier.is_active(),
            "Watchdog must immediately deactivate route when lease socket drops abruptly!"
        );

        shutdown.notify_one();
        let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
        assert!(!sock_path.exists());
    }
}
