use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use anyhow::{Context, Result, anyhow, bail};
use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as HyperAutoBuilder;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, trace, warn};

use crate::bootstrap::{axum_router, serve_gateway};
use crate::cert::{default_cert_dir, ensure_local_tls_certs, load_rustls_tls_acceptor};
use crate::{GatewayConfig, SkyBridgeAgentBackend};

// ---------------------------------------------------------------------------
// Darwin `libSystem.B.dylib` (`<libproc.h>` / `<sys/proc_info.h>`) FFI
// ---------------------------------------------------------------------------

/// Server-side socket metadata only. Port-based matching alone does not
/// authenticate a client. No HTTP field or SOCKS route supplies this extension.
#[derive(Clone, Copy)]
pub struct SplitPeer {
    pub pid: u32,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub exe_path: String,
    pub process_name: String,
}

#[cfg(target_os = "macos")]
mod darwin_libproc {
    use super::ProcessIdentity;
    use std::ffi::c_void;
    use std::path::Path;
    use std::sync::Mutex;

    const PROC_ALL_PIDS: u32 = 1;
    const PROC_PIDLISTFDS: i32 = 1;
    const PROX_FDTYPE_SOCKET: u32 = 2;
    const PROC_PIDFDSOCKETINFO: i32 = 3;
    const PROC_PIDPATHINFO_MAXSIZE: u32 = 4096;

    // Byte offsets verified against macOS SDK `<sys/proc_info.h>` on Darwin arm64:
    const SOCKET_FDINFO_SIZE: usize = 792;
    const OFFSET_SOI_PROTOCOL: usize = 180;
    const OFFSET_SOI_KIND: usize = 256;
    const OFFSET_INSI_FPORT: usize = 264;
    const OFFSET_INSI_LPORT: usize = 268;
    const IPPROTO_TCP: i32 = 6;
    const SOCKINFO_TCP: i32 = 2;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct ProcFdInfo {
        proc_fd: i32,
        proc_fdtype: u32,
    }

    unsafe extern "C" {
        fn proc_listpids(kind: u32, typeinfo: u32, buffer: *mut c_void, buffersize: i32) -> i32;
        fn proc_pidinfo(
            pid: i32,
            flavor: i32,
            arg: u64,
            buffer: *mut c_void,
            buffersize: i32,
        ) -> i32;
        fn proc_pidfdinfo(
            pid: i32,
            fd: i32,
            flavor: i32,
            buffer: *mut c_void,
            buffersize: i32,
        ) -> i32;
        fn proc_pidpath(pid: i32, buffer: *mut c_void, buffersize: u32) -> i32;
    }

    static RECENT_MATCH_PID: Mutex<Option<u32>> = Mutex::new(None);

    fn pid_owns_tcp_client_port(pid: i32, client_port: u16, listener_port: u16) -> bool {
        if pid <= 0 {
            return false;
        }
        let mut fds = vec![ProcFdInfo::default(); 256];
        let mut bytes = unsafe {
            proc_pidinfo(
                pid,
                PROC_PIDLISTFDS,
                0,
                fds.as_mut_ptr().cast::<c_void>(),
                (fds.len() * std::mem::size_of::<ProcFdInfo>()) as i32,
            )
        };
        if bytes <= 0 {
            return false;
        }
        if bytes as usize == fds.len() * std::mem::size_of::<ProcFdInfo>() {
            fds.resize(2048, ProcFdInfo::default());
            bytes = unsafe {
                proc_pidinfo(
                    pid,
                    PROC_PIDLISTFDS,
                    0,
                    fds.as_mut_ptr().cast::<c_void>(),
                    (fds.len() * std::mem::size_of::<ProcFdInfo>()) as i32,
                )
            };
            if bytes <= 0 {
                return false;
            }
        }

        let count = (bytes as usize) / std::mem::size_of::<ProcFdInfo>();
        let mut sfi = [0u8; SOCKET_FDINFO_SIZE];

        for fd_entry in &fds[..count] {
            if fd_entry.proc_fdtype != PROX_FDTYPE_SOCKET {
                continue;
            }
            let r = unsafe {
                proc_pidfdinfo(
                    pid,
                    fd_entry.proc_fd,
                    PROC_PIDFDSOCKETINFO,
                    sfi.as_mut_ptr().cast::<c_void>(),
                    SOCKET_FDINFO_SIZE as i32,
                )
            };
            if (r as usize) < OFFSET_INSI_LPORT + 4 {
                continue;
            }
            let soi_proto = i32::from_ne_bytes(
                sfi[OFFSET_SOI_PROTOCOL..OFFSET_SOI_PROTOCOL + 4]
                    .try_into()
                    .unwrap(),
            );
            let soi_kind = i32::from_ne_bytes(
                sfi[OFFSET_SOI_KIND..OFFSET_SOI_KIND + 4]
                    .try_into()
                    .unwrap(),
            );
            if soi_kind != SOCKINFO_TCP && soi_proto != IPPROTO_TCP {
                continue;
            }
            let raw_fport = i32::from_ne_bytes(
                sfi[OFFSET_INSI_FPORT..OFFSET_INSI_FPORT + 4]
                    .try_into()
                    .unwrap(),
            );
            let raw_lport = i32::from_ne_bytes(
                sfi[OFFSET_INSI_LPORT..OFFSET_INSI_LPORT + 4]
                    .try_into()
                    .unwrap(),
            );
            let lport = u16::from_be((raw_lport & 0xFFFF) as u16);
            let fport = u16::from_be((raw_fport & 0xFFFF) as u16);

            // Note: under direct connection `fport == listener_port`; under `pfctl rdr` `:443 -> :8443`,
            // the client socket's `fport` is `443` (or `listener_port`). Exclude the server's own listener socket
            // (where `lport == listener_port` and `fport == client_port`) by requiring `lport == client_port && lport != listener_port`.
            if lport == client_port
                && lport != listener_port
                && (fport == listener_port || fport == 443)
            {
                return true;
            }
        }
        false
    }

    fn pid_identity(pid: u32) -> ProcessIdentity {
        let mut path_buf = vec![0u8; PROC_PIDPATHINFO_MAXSIZE as usize];
        let len = unsafe {
            proc_pidpath(
                pid as i32,
                path_buf.as_mut_ptr().cast::<c_void>(),
                PROC_PIDPATHINFO_MAXSIZE,
            )
        };
        let exe_path = if len > 0 {
            String::from_utf8_lossy(&path_buf[..len as usize]).into_owned()
        } else {
            String::new()
        };
        let process_name = Path::new(&exe_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        ProcessIdentity {
            pid,
            exe_path,
            process_name,
        }
    }

    pub fn lookup_local_tcp_owner(
        client_port: u16,
        listener_port: u16,
    ) -> Option<ProcessIdentity> {
        // Fast path 1: current process (e.g. in-process simulator/unit tests)
        let self_pid = std::process::id();
        if pid_owns_tcp_client_port(self_pid as i32, client_port, listener_port) {
            return Some(pid_identity(self_pid));
        }

        // Fast path 2: most recently matched PID (e.g. running Skydive.app)
        if let Some(cached_pid) = *RECENT_MATCH_PID.lock().unwrap() {
            if cached_pid != self_pid
                && pid_owns_tcp_client_port(cached_pid as i32, client_port, listener_port)
            {
                return Some(pid_identity(cached_pid));
            }
        }

        // Full user-PID scan via `proc_listpids` (~0.1-0.25 ms)
        let mut pids = vec![0i32; 4096];
        let bytes = unsafe {
            proc_listpids(
                PROC_ALL_PIDS,
                0,
                pids.as_mut_ptr().cast::<c_void>(),
                (pids.len() * std::mem::size_of::<i32>()) as i32,
            )
        };
        if bytes <= 0 {
            return None;
        }
        let count = ((bytes as usize) / std::mem::size_of::<i32>()).min(pids.len());
        for &pid in &pids[..count] {
            if pid <= 0 || pid as u32 == self_pid {
                continue;
            }
            if pid_owns_tcp_client_port(pid, client_port, listener_port) {
                let upid = pid as u32;
                *RECENT_MATCH_PID.lock().unwrap() = Some(upid);
                return Some(pid_identity(upid));
            }
        }
        None
    }
}

/// Look up which local macOS process owns the client side (`client_port`) of an accepted loopback TCP socket.
pub fn lookup_local_tcp_owner(client_port: u16, listener_port: u16) -> Option<ProcessIdentity> {
    #[cfg(target_os = "macos")]
    {
        darwin_libproc::lookup_local_tcp_owner(client_port, listener_port)
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (client_port, listener_port);
        None
    }
}

// ---------------------------------------------------------------------------
// Connect-Verified Upstream DNS Resolver (Bypasses `/etc/hosts` Completely!)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct DnsCache {
    entries: StdMutex<HashMap<(String, u16), (Ipv4Addr, Instant)>>,
    scutil_servers: StdMutex<Option<(Vec<SocketAddr>, Instant)>>,
}

impl DnsCache {
    fn get(&self, host: &str, port: u16) -> Option<Ipv4Addr> {
        let guard = self.entries.lock().unwrap();
        guard
            .get(&(host.to_string(), port))
            .and_then(|&(ip, exp)| (Instant::now() < exp).then_some(ip))
    }

    fn put(&self, host: &str, port: u16, ip: Ipv4Addr, ttl: Duration) {
        self.entries
            .lock()
            .unwrap()
            .insert((host.to_string(), port), (ip, Instant::now() + ttl));
    }

    fn remove(&self, host: &str, port: u16) {
        self.entries
            .lock()
            .unwrap()
            .remove(&(host.to_string(), port));
    }
}

fn global_dns_cache() -> &'static DnsCache {
    static CACHE: std::sync::OnceLock<DnsCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(DnsCache::default)
}

fn push_unique_non_loopback_dns(servers: &mut Vec<SocketAddr>, token: &str) {
    if let Ok(ip) = token.trim().parse::<IpAddr>() {
        if !ip.is_loopback() && !ip.is_unspecified() {
            let addr = SocketAddr::new(ip, 53);
            if !servers.contains(&addr) {
                servers.push(addr);
            }
        }
    }
}

#[cfg(target_os = "macos")]
fn discover_scutil_dns_servers() -> Vec<SocketAddr> {
    let cache = global_dns_cache();
    if let Some((cached, exp)) = cache.scutil_servers.lock().unwrap().clone() {
        if Instant::now() < exp {
            return cached;
        }
    }

    let mut found = Vec::new();
    if let Ok(out) = std::process::Command::new("/usr/sbin/scutil")
        .arg("--dns")
        .output()
    {
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                let trimmed = line.trim();
                // Matches `nameserver[0] : 29.29.29.29`
                if trimmed.starts_with("nameserver[") {
                    if let Some((_, rhs)) = trimmed.split_once(':') {
                        push_unique_non_loopback_dns(&mut found, rhs);
                    }
                }
            }
        }
    }
    *cache.scutil_servers.lock().unwrap() =
        Some((found.clone(), Instant::now() + Duration::from_secs(30)));
    found
}

#[cfg(not(target_os = "macos"))]
fn discover_scutil_dns_servers() -> Vec<SocketAddr> {
    Vec::new()
}

/// Discover active non-loopback upstream DNS resolvers from `/etc/resolv.conf` AND macOS
/// `/usr/sbin/scutil --dns` (completely independent of `/etc/hosts`), followed by domestic
/// non-poisoned public resolvers (`223.5.5.5:53`, `119.29.29.29:53`).
///
/// Note: plain-UDP `1.1.1.1:53` and `8.8.8.8:53` are intentionally excluded because plain UDP `:53`
/// to foreign resolvers is frequently DNS-spoofed with unreachable blackhole IPs on CN/enterprise networks.
pub fn default_public_dns_servers() -> Vec<SocketAddr> {
    let mut servers = Vec::new();

    if let Ok(resolv) = std::fs::read_to_string("/etc/resolv.conf") {
        for line in resolv.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("nameserver") {
                if let Some(tok) = rest.split_whitespace().next() {
                    push_unique_non_loopback_dns(&mut servers, tok);
                }
            }
        }
    }

    for addr in discover_scutil_dns_servers() {
        if !servers.contains(&addr) {
            servers.push(addr);
        }
    }

    for fallback in [
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(223, 5, 5, 5)), 53),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(119, 29, 29, 29)), 53),
    ] {
        if !servers.contains(&fallback) {
            servers.push(fallback);
        }
    }
    servers
}

/// Resolve an external hostname's real non-loopback IPv4 `A` record and verify TCP `:443` reachability,
/// completely bypassing `/etc/hosts` so `127.0.0.1 chatgpt.com` never causes a passthrough loop!
pub async fn resolve_ipv4_bypassing_etc_hosts(
    host: &str,
    dns_servers: &[SocketAddr],
) -> Result<Ipv4Addr> {
    let (_stream, addr) =
        connect_verified_upstream_bypassing_etc_hosts(host, 443, dns_servers).await?;
    match addr.ip() {
        IpAddr::V4(v4) => Ok(v4),
        IpAddr::V6(_) => bail!("expected IPv4 upstream address, got {addr}"),
    }
}

/// Resolve `host` bypassing `/etc/hosts`, validate TCP reachability to `port` (`1.5s` connect timeout
/// per candidate IP), cache only connect-verified IPs, evict stale cache entries on failure, and return
/// the already-connected `(TcpStream, SocketAddr)` ready for immediate L4 splicing or HTTPS forwarding!
pub async fn connect_verified_upstream_bypassing_etc_hosts(
    host: &str,
    port: u16,
    dns_servers: &[SocketAddr],
) -> Result<(TcpStream, SocketAddr)> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        if ip.is_loopback() || ip.is_unspecified() {
            bail!("refusing loopback/unspecified upstream IP {ip}");
        }
        let target = SocketAddr::new(ip, port);
        let stream = tokio::time::timeout(Duration::from_millis(2500), TcpStream::connect(target))
            .await
            .map_err(|_| anyhow!("connect timeout to literal upstream {target}"))??;
        let _ = stream.set_nodelay(true);
        return Ok((stream, target));
    }

    let cache = global_dns_cache();
    let key = host.trim_end_matches('.').to_ascii_lowercase();

    // 1. Try cached connect-verified IP first; evict immediately if no longer reachable!
    if let Some(cached_ip) = cache.get(&key, port) {
        let target = SocketAddr::new(IpAddr::V4(cached_ip), port);
        match tokio::time::timeout(Duration::from_millis(1500), TcpStream::connect(target)).await {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                return Ok((stream, target));
            }
            Ok(Err(e)) => {
                warn!(host = %key, %target, error = %e, "Cached upstream IP connect failed; evicting DNS cache");
                cache.remove(&key, port);
            }
            Err(_) => {
                warn!(host = %key, %target, "Cached upstream IP connect timed out; evicting DNS cache");
                cache.remove(&key, port);
            }
        }
    }

    let servers = if dns_servers.is_empty() {
        default_public_dns_servers()
    } else {
        // Always refresh system resolvers first so long-lived server configs pick up VPN/Wi-Fi changes
        let mut merged = default_public_dns_servers();
        for &s in dns_servers {
            if !merged.contains(&s) {
                merged.push(s);
            }
        }
        merged
    };

    let tx_id: u16 = 0x5A3C ^ ((std::process::id() as u16).wrapping_mul(31));
    let query = build_dns_a_query(&key, tx_id)?;
    let mut tried_ips = HashSet::new();
    let mut last_err = anyhow!("no reachable upstream IPv4 found for {key}:{port}");

    // 2. Query system / VPN UDP DNS servers and connect-verify each candidate IPv4 address!
    for &ns in &servers {
        match query_single_dns_server(ns, &query, tx_id).await {
            Ok(ips) => {
                for ip in ips {
                    if ip.is_loopback() || ip.is_unspecified() || !tried_ips.insert(ip) {
                        continue;
                    }
                    let target = SocketAddr::new(IpAddr::V4(ip), port);
                    match tokio::time::timeout(
                        Duration::from_millis(1500),
                        TcpStream::connect(target),
                    )
                    .await
                    {
                        Ok(Ok(stream)) => {
                            let _ = stream.set_nodelay(true);
                            cache.put(&key, port, ip, Duration::from_secs(120));
                            debug!(host = %key, %target, dns = %ns, "Connect-verified upstream IPv4 cached");
                            return Ok((stream, target));
                        }
                        Ok(Err(e)) => {
                            last_err = anyhow!("TCP connect to {target} (via DNS {ns}) failed: {e}");
                        }
                        Err(_) => {
                            last_err =
                                anyhow!("TCP connect to {target} (via DNS {ns}) timed out (1.5s)");
                        }
                    }
                }
            }
            Err(e) => {
                last_err = e;
            }
        }
    }

    // 3. Fallback to encrypted DNS-over-HTTPS (`https://223.5.5.5/resolve?name=<host>&type=1`)
    if let Ok(doh_ips) = query_doh_ipv4_records(&key).await {
        for ip in doh_ips {
            if ip.is_loopback() || ip.is_unspecified() || !tried_ips.insert(ip) {
                continue;
            }
            let target = SocketAddr::new(IpAddr::V4(ip), port);
            match tokio::time::timeout(Duration::from_millis(1500), TcpStream::connect(target))
                .await
            {
                Ok(Ok(stream)) => {
                    let _ = stream.set_nodelay(true);
                    cache.put(&key, port, ip, Duration::from_secs(120));
                    info!(host = %key, %target, "Connect-verified upstream IPv4 via DoH fallback");
                    return Ok((stream, target));
                }
                Ok(Err(e)) => {
                    last_err = anyhow!("TCP connect to DoH IP {target} failed: {e}");
                }
                Err(_) => {
                    last_err = anyhow!("TCP connect to DoH IP {target} timed out (1.5s)");
                }
            }
        }
    }

    Err(last_err)
}

async fn query_doh_ipv4_records(host: &str) -> Result<Vec<Ipv4Addr>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(2000))
        .no_proxy()
        .build()?;
    let resp: serde_json::Value = client
        .get("https://223.5.5.5/resolve")
        .query(&[("name", host), ("type", "1")])
        .send()
        .await?
        .json()
        .await?;

    let mut ips = Vec::new();
    if let Some(answers) = resp.get("Answer").and_then(|v| v.as_array()) {
        for ans in answers {
            if ans.get("type").and_then(|t| t.as_u64()) == Some(1) {
                if let Some(data) = ans.get("data").and_then(|d| d.as_str()) {
                    if let Ok(ip) = data.trim().parse::<Ipv4Addr>() {
                        if !ip.is_loopback() && !ip.is_unspecified() && !ips.contains(&ip) {
                            ips.push(ip);
                        }
                    }
                }
            }
        }
    }
    if ips.is_empty() {
        bail!("DoH returned zero IPv4 A records for {host}");
    }
    Ok(ips)
}

fn build_dns_a_query(host: &str, tx_id: u16) -> Result<Vec<u8>> {
    let mut pkt = Vec::with_capacity(64);
    pkt.extend_from_slice(&tx_id.to_be_bytes());
    pkt.extend_from_slice(&0x0100u16.to_be_bytes()); // standard query, RD=1
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT = 1
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ANCOUNT = 0
    pkt.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT = 0
    pkt.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT = 0

    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 {
            bail!("invalid DNS label `{label}` in `{host}`");
        }
        pkt.push(label.len() as u8);
        pkt.extend_from_slice(label.as_bytes());
    }
    pkt.push(0); // root label
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QTYPE = A (1)
    pkt.extend_from_slice(&1u16.to_be_bytes()); // QCLASS = IN (1)
    Ok(pkt)
}

async fn query_single_dns_server(
    ns: SocketAddr,
    query: &[u8],
    expected_tx_id: u16,
) -> Result<Vec<Ipv4Addr>> {
    let bind_addr = if ns.is_ipv6() {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };
    let sock = UdpSocket::bind(bind_addr).await?;
    sock.send_to(query, ns).await?;
    let mut resp = [0u8; 1024];
    let (n, _) = tokio::time::timeout(Duration::from_millis(900), sock.recv_from(&mut resp))
        .await
        .map_err(|_| anyhow!("UDP DNS query to {ns} timed out"))??;
    parse_dns_a_response(&resp[..n], expected_tx_id)
}

fn skip_dns_name(buf: &[u8], mut pos: usize) -> Result<usize> {
    let mut jumps = 0usize;
    while pos < buf.len() {
        let len = buf[pos];
        if len == 0 {
            return Ok(pos + 1);
        }
        if (len & 0xC0) == 0xC0 {
            if pos + 1 >= buf.len() {
                bail!("truncated DNS compression pointer");
            }
            return Ok(pos + 2);
        }
        pos += 1 + (len as usize);
        jumps += 1;
        if jumps > 128 {
            bail!("excessive DNS labels");
        }
    }
    bail!("unterminated DNS name")
}

fn parse_dns_a_response(buf: &[u8], expected_tx_id: u16) -> Result<Vec<Ipv4Addr>> {
    if buf.len() < 12 {
        bail!("DNS response too short ({} B)", buf.len());
    }
    let tx_id = u16::from_be_bytes([buf[0], buf[1]]);
    if tx_id != expected_tx_id {
        bail!("DNS tx_id mismatch");
    }
    let flags = u16::from_be_bytes([buf[2], buf[3]]);
    let rcode = flags & 0x000F;
    if rcode != 0 {
        bail!("DNS query failed with RCODE={rcode}");
    }
    let qdcount = u16::from_be_bytes([buf[4], buf[5]]) as usize;
    let ancount = u16::from_be_bytes([buf[6], buf[7]]) as usize;

    let mut pos = 12usize;
    for _ in 0..qdcount {
        pos = skip_dns_name(buf, pos)?;
        if pos + 4 > buf.len() {
            bail!("truncated DNS question");
        }
        pos += 4;
    }

    let mut addrs = Vec::new();
    for _ in 0..ancount {
        pos = skip_dns_name(buf, pos)?;
        if pos + 10 > buf.len() {
            bail!("truncated DNS resource record header");
        }
        let rtype = u16::from_be_bytes([buf[pos], buf[pos + 1]]);
        let rclass = u16::from_be_bytes([buf[pos + 2], buf[pos + 3]]);
        let rdlen = u16::from_be_bytes([buf[pos + 8], buf[pos + 9]]) as usize;
        pos += 10;
        if pos + rdlen > buf.len() {
            bail!("truncated DNS RDATA");
        }
        if rtype == 1 && rclass == 1 && rdlen == 4 {
            let ip = Ipv4Addr::new(buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]);
            if !addrs.contains(&ip) {
                addrs.push(ip);
            }
        }
        pos += rdlen;
    }

    if addrs.is_empty() {
        bail!("no IPv4 A record found in DNS response");
    }
    Ok(addrs)
}

// ---------------------------------------------------------------------------
// Per-Process L4 TCP / TLS Split-Router (`PerAppSplitProxy`)
// ---------------------------------------------------------------------------

/// Client-facing socket traffic routed to the local gateway, before TLS decoding.
#[derive(Debug, Default)]
pub struct GatewayBytes {
    pub received: AtomicU64,
    pub sent: AtomicU64,
}

struct MeteredSocket(TcpStream, Arc<GatewayBytes>);

impl AsyncRead for MeteredSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.0).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = result {
            let bytes = buf.filled().len() - before;
            self.1.received.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        result
    }
}

impl AsyncWrite for MeteredSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.0).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = result {
            self.1.sent.fetch_add(n as u64, Ordering::Relaxed);
        }
        result
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.0).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(n)) = result {
            self.1.sent.fetch_add(n as u64, Ordering::Relaxed);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[derive(Debug, Default)]
pub struct ProxyStats {
    pub gateway: Arc<GatewayBytes>,
    pub intercepted_connections: AtomicU64,
    pub passthrough_connections: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct PerAppSplitProxyConfig {
    pub bind_addr: SocketAddr,
    /// When `bind_addr` is `127.0.0.1:<port>` (`port != 0`), also opportunistically bind `[::1]:<port>`.
    pub bind_ipv6_loopback: bool,
    /// Process executable basenames (e.g. `"Skydive"`) or path substrings containing `'/'` (e.g. `"/MacOS/Skydive"`).
    pub intercept_processes: Vec<String>,
    /// Explicit PID allowlist to intercept locally (ideal for deterministic unit/E2E tests).
    pub intercept_pids: HashSet<u32>,
    /// Upstream host & port for non-intercepted processes (default `chatgpt.com:443`).
    pub passthrough_upstream_host: String,
    pub passthrough_upstream_port: u16,
    /// Optional explicit upstream `SocketAddr` override (if `None`, resolves `passthrough_upstream_host` via UDP DNS).
    pub passthrough_upstream_override: Option<SocketAddr>,
    pub dns_servers: Vec<SocketAddr>,
}

impl Default for PerAppSplitProxyConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8443),
            bind_ipv6_loopback: true,
            intercept_processes: vec!["Skydive".to_string()],
            intercept_pids: HashSet::new(),
            passthrough_upstream_host: "chatgpt.com".to_string(),
            passthrough_upstream_port: 443,
            passthrough_upstream_override: None,
            dns_servers: default_public_dns_servers(),
        }
    }
}

impl PerAppSplitProxyConfig {
    pub fn should_intercept(&self, owner: Option<&ProcessIdentity>) -> bool {
        let Some(proc_id) = owner else {
            return false;
        };
        if self.intercept_pids.contains(&proc_id.pid) {
            return true;
        }
        for pat in &self.intercept_processes {
            let pat = pat.trim();
            if pat.is_empty() {
                continue;
            }
            if pat.contains('/') {
                if proc_id
                    .exe_path
                    .to_ascii_lowercase()
                    .contains(&pat.to_ascii_lowercase())
                {
                    return true;
                }
            } else if proc_id.process_name.eq_ignore_ascii_case(pat) {
                return true;
            }
        }
        false
    }
}

pub struct RunningSplitProxy {
    pub primary_addr: SocketAddr,
    pub ipv6_addr: Option<SocketAddr>,
    pub stats: Arc<ProxyStats>,
    intercept_enabled: Arc<AtomicBool>,
    handles: Vec<JoinHandle<()>>,
}

impl RunningSplitProxy {
    /// Dynamically toggle whether matching apps (e.g. `Skydive.app`) are intercepted locally (`true`)
    /// or spliced via raw L4 TCP straight to real `chatgpt.com:443` (`false`, zero-`sudo` Official OpenAI mode).
    pub fn set_intercept_enabled(&self, enabled: bool) {
        self.intercept_enabled.store(enabled, Ordering::Release);
    }

    pub fn is_intercept_enabled(&self) -> bool {
        self.intercept_enabled.load(Ordering::Acquire)
    }

    pub fn abort(&self) {
        for h in &self.handles {
            h.abort();
        }
    }
}

pub struct PerAppSplitProxy;

impl PerAppSplitProxy {
    /// Start the macOS `libproc` per-process L4 TCP/TLS split-router!
    /// - Matching processes (`Skydive` or `intercept_pids`) are terminated locally via `tls_acceptor` -> `router`.
    /// - All other processes (`Chrome`, `ChatGPT.app`, `Safari`, `curl`, `codex`) are spliced via raw L4 TCP
    ///   straight to real `chatgpt.com:443` (resolved via connect-verified system/VPN DNS bypassing `/etc/hosts`)!
    pub async fn spawn(
        config: PerAppSplitProxyConfig,
        tls_acceptor: TlsAcceptor,
        router: Router,
    ) -> Result<RunningSplitProxy> {
        let primary_listener = TcpListener::bind(config.bind_addr)
            .await
            .with_context(|| format!("failed binding split-TLS proxy on {}", config.bind_addr))?;
        let primary_addr = primary_listener.local_addr()?;

        let stats = Arc::new(ProxyStats::default());
        let intercept_enabled = Arc::new(AtomicBool::new(true));
        let shared_cfg = Arc::new(config);
        let mut handles = Vec::new();

        let ipv6_addr = if shared_cfg.bind_ipv6_loopback
            && primary_addr.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST)
            && primary_addr.port() != 0
        {
            let v6_target = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), primary_addr.port());
            match TcpListener::bind(v6_target).await {
                Ok(v6_listener) => {
                    let addr = v6_listener.local_addr().ok();
                    handles.push(spawn_split_accept_loop(
                        v6_listener,
                        Arc::clone(&shared_cfg),
                        tls_acceptor.clone(),
                        router.clone(),
                        Arc::clone(&stats),
                        Arc::clone(&intercept_enabled),
                    ));
                    addr
                }
                Err(e) => {
                    debug!(%v6_target, error = %e, "IPv6 loopback split-TLS bind skipped");
                    None
                }
            }
        } else {
            None
        };

        info!(
            %primary_addr,
            ?ipv6_addr,
            intercept_processes = ?shared_cfg.intercept_processes,
            "Per-app libproc L4 TCP/TLS split-proxy listening"
        );

        handles.push(spawn_split_accept_loop(
            primary_listener,
            shared_cfg,
            tls_acceptor,
            router,
            Arc::clone(&stats),
            Arc::clone(&intercept_enabled),
        ));

        Ok(RunningSplitProxy {
            primary_addr,
            ipv6_addr,
            stats,
            intercept_enabled,
            handles,
        })
    }
}

fn spawn_split_accept_loop(
    listener: TcpListener,
    cfg: Arc<PerAppSplitProxyConfig>,
    tls_acceptor: TlsAcceptor,
    router: Router,
    stats: Arc<ProxyStats>,
    intercept_enabled: Arc<AtomicBool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let listener_port = listener.local_addr().map(|a| a.port()).unwrap_or(8443);
        loop {
            let Ok((stream, peer_addr)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);

            // Inspect socket owner BEFORE reading a single byte so raw TLS ClientHello stays intact for passthrough!
            let owner = lookup_local_tcp_owner(peer_addr.port(), listener_port);
            let intercept =
                intercept_enabled.load(Ordering::Acquire) && cfg.should_intercept(owner.as_ref());

            let cfg_c = Arc::clone(&cfg);
            let tls_c = tls_acceptor.clone();
            let router_c = router.clone();
            let stats_c = Arc::clone(&stats);

            tokio::spawn(async move {
                if intercept {
                    stats_c
                        .intercepted_connections
                        .fetch_add(1, Ordering::Relaxed);
                    info!(
                        ?owner,
                        %peer_addr,
                        "Local TLS route matched target app -> Skydive gateway"
                    );
                    let router_c = match owner.as_ref() {
                        Some(owner) if peer_addr.ip().is_loopback()
                            && stream.local_addr().is_ok_and(|a| a.ip() == peer_addr.ip()) =>
                        {
                            router_c.layer(axum::Extension(SplitPeer {
                                pid: owner.pid,
                                addr: peer_addr,
                            }))
                        }
                        _ => router_c,
                    };
                    let stream = MeteredSocket(stream, stats_c.gateway.clone());
                    if let Err(e) = serve_tls_axum_stream(stream, tls_c, router_c).await {
                        let msg = e.to_string();
                        if msg.contains("unexpected end of file")
                            || msg.contains("connection closed")
                            || msg.contains("Broken pipe")
                        {
                            debug!(%peer_addr, error = %msg, "Target app TLS connection closed");
                        } else {
                            warn!(?owner, %peer_addr, error = %msg, "Target app TLS/HTTP stream error");
                        }
                    }
                } else {
                    stats_c
                        .passthrough_connections
                        .fetch_add(1, Ordering::Relaxed);
                    debug!(
                        ?owner,
                        %peer_addr,
                        upstream = %cfg_c.passthrough_upstream_host,
                        "Non-target process -> splicing raw L4 TCP straight to real upstream"
                    );
                    if let Err(e) = splice_raw_tcp_upstream(stream, &cfg_c).await {
                        warn!(?owner, %peer_addr, error = %e, "Raw L4 TCP passthrough failed");
                    }
                }
            });
        }
    })
}

async fn splice_raw_tcp_upstream(
    mut client_stream: TcpStream,
    cfg: &PerAppSplitProxyConfig,
) -> Result<()> {
    let mut upstream = if let Some(addr) = cfg.passthrough_upstream_override {
        let s = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow!("connect timeout to upstream override {addr}"))??;
        let _ = s.set_nodelay(true);
        s
    } else {
        let (s, _addr) = connect_verified_upstream_bypassing_etc_hosts(
            &cfg.passthrough_upstream_host,
            cfg.passthrough_upstream_port,
            &cfg.dns_servers,
        )
        .await?;
        s
    };

    match copy_bidirectional(&mut client_stream, &mut upstream).await {
        Ok(_) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::NotConnected
            ) =>
        {
            debug!(error = %e, "Passthrough TCP half-close teardown");
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

pub async fn serve_tls_axum_stream<S>(
    stream: S,
    tls_acceptor: TlsAcceptor,
    router: Router,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let tls_stream = tls_acceptor.accept(stream).await?;
    serve_plain_axum_stream(tls_stream, router).await
}

pub async fn serve_plain_axum_stream<S>(stream: S, router: Router) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(stream);
    let service = TowerToHyperService::new(router);
    HyperAutoBuilder::new(TokioExecutor::new())
        .serve_connection_with_upgrades(io, service)
        .await
        .map_err(|e| anyhow!("hyper connection error: {e}"))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Built-In RFC 1928 No-Auth SOCKS5 Loopback Endpoint (`Socks5LoopbackProxy`)
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
pub struct Socks5Stats {
    pub gateway: Arc<GatewayBytes>,
    pub local_routed_connections: AtomicU64,
    pub external_routed_connections: AtomicU64,
}

pub struct RunningSocks5Proxy {
    pub listen_addr: SocketAddr,
    pub stats: Arc<Socks5Stats>,
    handle: JoinHandle<()>,
}

impl RunningSocks5Proxy {
    pub fn abort(&self) {
        self.handle.abort();
    }
}

pub struct Socks5LoopbackProxy;

impl Socks5LoopbackProxy {
    /// Start an RFC 1928 no-auth SOCKS5 proxy:
    /// - `CONNECT chatgpt.com:443` (or loopback `127.0.0.1` / `localhost` / `::1`) pipes directly in-memory
    ///   (`tokio::io::duplex`) into `tls_acceptor` -> `sky_bridge_protocol::axum_router` (or plaintext HTTP if non-TLS)!
    /// - All other `CONNECT host:port` targets dial upstream TCP directly.
    pub async fn spawn(
        bind_addr: SocketAddr,
        tls_acceptor: TlsAcceptor,
        router: Router,
    ) -> Result<RunningSocks5Proxy> {
        Self::spawn_with_filter(bind_addr, tls_acceptor, router, None).await
    }

    /// Start an RFC 1928 no-auth SOCKS5 proxy with optional Darwin `libproc` per-process filtering:
    /// when `filter_cfg` is `Some`, only matching processes (e.g. `Skydive`) have `chatgpt.com`
    /// routed to the local Skydive gateway while all other apps pass straight through to real upstream!
    pub async fn spawn_with_filter(
        bind_addr: SocketAddr,
        tls_acceptor: TlsAcceptor,
        router: Router,
        filter_cfg: Option<Arc<PerAppSplitProxyConfig>>,
    ) -> Result<RunningSocks5Proxy> {
        let listener = TcpListener::bind(bind_addr)
            .await
            .with_context(|| format!("failed binding SOCKS5 loopback proxy on {bind_addr}"))?;
        let listen_addr = listener.local_addr()?;
        let listen_port = listen_addr.port();
        let stats = Arc::new(Socks5Stats::default());
        let stats_loop = Arc::clone(&stats);

        info!(%listen_addr, "Built-in SOCKS5 -> Skydive loopback gateway listening");

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, peer_addr)) = listener.accept().await else {
                    break;
                };
                let _ = stream.set_nodelay(true);
                let owner_intercept = match filter_cfg.as_ref() {
                    Some(cfg) => {
                        let owner = lookup_local_tcp_owner(peer_addr.port(), listen_port);
                        let matched = cfg.should_intercept(owner.as_ref());
                        if matched {
                            debug!(?owner, %peer_addr, "SOCKS5 route matched target app");
                        }
                        matched
                    }
                    None => true,
                };
                let tls_c = tls_acceptor.clone();
                let router_c = router.clone();
                let stats_c = Arc::clone(&stats_loop);
                tokio::spawn(async move {
                    if let Err(e) =
                        handle_socks5_client(stream, tls_c, router_c, stats_c, owner_intercept).await
                    {
                        trace!(%peer_addr, error = %e, "SOCKS5 connection closed");
                    }
                });
            }
        });

        Ok(RunningSocks5Proxy {
            listen_addr,
            stats,
            handle,
        })
    }
}

async fn handle_socks5_client(
    mut stream: TcpStream,
    tls_acceptor: TlsAcceptor,
    router: Router,
    stats: Arc<Socks5Stats>,
    owner_intercept: bool,
) -> Result<()> {
    // 1. Greeting: [VER=0x05, NMETHODS, METHODS...]
    let mut hdr = [0u8; 2];
    stream.read_exact(&mut hdr).await?;
    if hdr[0] != 0x05 {
        bail!("unsupported SOCKS version {}", hdr[0]);
    }
    let nmethods = hdr[1] as usize;
    let mut methods = vec![0u8; nmethods];
    stream.read_exact(&mut methods).await?;
    // Reply: NO AUTHENTICATION REQUIRED (0x00)
    stream.write_all(&[0x05, 0x00]).await?;

    // 2. Request: [VER=0x05, CMD=0x01 (CONNECT), RSV=0x00, ATYP, DST.ADDR, DST.PORT]
    let mut req_hdr = [0u8; 4];
    stream.read_exact(&mut req_hdr).await?;
    if req_hdr[0] != 0x05 || req_hdr[1] != 0x01 {
        let _ = stream
            .write_all(&[0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
            .await;
        bail!("unsupported SOCKS5 command {}", req_hdr[1]);
    }

    let target_host = match req_hdr[3] {
        0x01 => {
            let mut v4 = [0u8; 4];
            stream.read_exact(&mut v4).await?;
            Ipv4Addr::from(v4).to_string()
        }
        0x03 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await?;
            let mut domain = vec![0u8; len[0] as usize];
            stream.read_exact(&mut domain).await?;
            String::from_utf8_lossy(&domain).into_owned()
        }
        0x04 => {
            let mut v6 = [0u8; 16];
            stream.read_exact(&mut v6).await?;
            Ipv6Addr::from(v6).to_string()
        }
        other => {
            let _ = stream
                .write_all(&[0x05, 0x08, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                .await;
            bail!("unsupported SOCKS5 ATYP {other}");
        }
    };

    let mut port_buf = [0u8; 2];
    stream.read_exact(&mut port_buf).await?;
    let target_port = u16::from_be_bytes(port_buf);

    let host_lower = target_host.trim_end_matches('.').to_ascii_lowercase();
    let is_loopback_target =
        host_lower == "127.0.0.1" || host_lower == "localhost" || host_lower == "::1";
    let is_chatgpt_target =
        host_lower == "chatgpt.com" || host_lower.ends_with(".chatgpt.com");
    let is_local_skydive_target =
        is_loopback_target || (is_chatgpt_target && owner_intercept);

    if is_local_skydive_target {
        stats
            .local_routed_connections
            .fetch_add(1, Ordering::Relaxed);
        // Reply SUCCEEDED (0x00)
        stream
            .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await?;

        // Peek first payload byte to distinguish TLS ClientHello (`0x16`) vs plaintext HTTP (`'G'`/`'P'`/`'H'`).
        let mut first = [0u8; 1];
        let n = stream.peek(&mut first).await?;
        if n == 0 {
            return Ok(());
        }

        // Pipe in-memory via `tokio::io::duplex` into TlsAcceptor / Axum Router!
        let (mut bridge_side, server_side) = tokio::io::duplex(65_536);
        let serve_fut = async move {
            if first[0] == 0x16 {
                serve_tls_axum_stream(server_side, tls_acceptor, router).await
            } else {
                serve_plain_axum_stream(server_side, router).await
            }
        };
        let mut stream = MeteredSocket(stream, stats.gateway.clone());
        let copy_fut = async move { copy_bidirectional(&mut stream, &mut bridge_side).await };
        let _ = tokio::join!(serve_fut, copy_fut);
        Ok(())
    } else {
        stats
            .external_routed_connections
            .fetch_add(1, Ordering::Relaxed);
        let connect_res = if let Ok(ip) = target_host.parse::<IpAddr>() {
            tokio::time::timeout(
                Duration::from_secs(5),
                TcpStream::connect(SocketAddr::new(ip, target_port)),
            )
            .await
            .map_err(|_| anyhow!("connect timeout to {ip}:{target_port}"))
            .and_then(|r| r.map_err(Into::into))
        } else {
            connect_verified_upstream_bypassing_etc_hosts(&host_lower, target_port, &[])
                .await
                .map(|(s, _)| s)
        };
        match connect_res {
            Ok(mut upstream) => {
                let _ = upstream.set_nodelay(true);
                stream
                    .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
                    .await?;
                let _ = copy_bidirectional(&mut stream, &mut upstream).await;
                Ok(())
            }
            Err(e) => {
                let _ = stream
                    .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                    .await;
                Err(e)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unified Gateway + Per-App Split-TLS + SOCKS5 Runner
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct ProxyGatewayOptions {
    /// Optional per-app Darwin `libproc` L4 TCP/TLS split-proxy address (e.g. `127.0.0.1:8443`).
    pub split_tls_addr: Option<SocketAddr>,
    /// Optional built-in SOCKS5 -> in-process TLS gateway address (e.g. `127.0.0.1:1086`).
    pub socks5_addr: Option<SocketAddr>,
    /// Target process names/paths intercepted by `split_tls_addr` (defaults to `["Skydive"]` if empty).
    pub intercept_processes: Vec<String>,
    /// Optional explicit PIDs intercepted by `split_tls_addr`.
    pub intercept_pids: HashSet<u32>,
    /// Directory for pure-Rust `rcgen` Root CA & `chatgpt.com` leaf certs (`~/.local/share/sky-bridge-certs`).
    pub cert_dir: Option<PathBuf>,
}

/// Resolve or auto-generate a `TlsAcceptor` from explicit `(tls_cert_path, tls_key_path)` or pure-Rust `rcgen` in `cert_dir`.
pub fn resolve_or_init_tls_acceptor(
    tls_cert_path: Option<&Path>,
    tls_key_path: Option<&Path>,
    cert_dir: Option<&Path>,
) -> Result<TlsAcceptor> {
    if let (Some(cert_p), Some(key_p)) = (tls_cert_path, tls_key_path) {
        return load_rustls_tls_acceptor(cert_p, key_p);
    }
    let dir = cert_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(default_cert_dir);
    let bundle = ensure_local_tls_certs(&dir)?;
    if bundle.newly_generated {
        info!(
            ca_cert = %bundle.ca_cert_path.display(),
            leaf_cert = %bundle.leaf_cert_path.display(),
            "Generated pure-Rust local Root CA and chatgpt.com TLS certificate"
        );
    }
    bundle.build_tls_acceptor()
}

/// Serve the main HTTP/HTTPS gateway together with optional `--split-tls-addr` and `--socks5-addr` listeners!
pub async fn serve_gateway_with_proxies(
    gateway_config: GatewayConfig,
    proxy_options: ProxyGatewayOptions,
    backend: Arc<dyn SkyBridgeAgentBackend>,
) -> Result<()> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let need_proxy_tls =
        proxy_options.split_tls_addr.is_some() || proxy_options.socks5_addr.is_some();

    let router = axum_router(Arc::clone(&backend), gateway_config.clone());

    let mut _split_handle = None;
    let mut _socks_handle = None;

    if need_proxy_tls {
        let tls_acceptor = resolve_or_init_tls_acceptor(
            gateway_config.tls_cert_path.as_deref(),
            gateway_config.tls_key_path.as_deref(),
            proxy_options.cert_dir.as_deref(),
        )?;

        if let Some(split_addr) = proxy_options.split_tls_addr {
            let intercept_processes = if proxy_options.intercept_processes.is_empty() {
                vec!["Skydive".to_string()]
            } else {
                proxy_options.intercept_processes.clone()
            };
            let split_cfg = PerAppSplitProxyConfig {
                bind_addr: split_addr,
                intercept_processes,
                intercept_pids: proxy_options.intercept_pids.clone(),
                ..Default::default()
            };
            _split_handle =
                Some(PerAppSplitProxy::spawn(split_cfg, tls_acceptor.clone(), router.clone()).await?);
        }

        if let Some(socks_addr) = proxy_options.socks5_addr {
            let socks_filter = if proxy_options.intercept_processes.is_empty()
                && proxy_options.intercept_pids.is_empty()
            {
                None
            } else {
                Some(Arc::new(PerAppSplitProxyConfig {
                    bind_addr: socks_addr,
                    intercept_processes: proxy_options.intercept_processes.clone(),
                    intercept_pids: proxy_options.intercept_pids.clone(),
                    ..Default::default()
                }))
            };
            _socks_handle = Some(
                Socks5LoopbackProxy::spawn_with_filter(socks_addr, tls_acceptor, router, socks_filter)
                    .await?,
            );
        }
    }

    serve_gateway(gateway_config, backend).await
}
