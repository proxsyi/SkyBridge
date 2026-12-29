use super::{frontmost, Generation};
use sky_bridge_agent_server::orchestrator::{AppActivation, AppTarget};
use sky_bridge_protocol::proxy::SplitPeer;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

pub(super) async fn authorized(peer: SplitPeer) -> bool {
    let localhost = match peer.addr.ip() {
        std::net::IpAddr::V4(ip) => ip == std::net::Ipv4Addr::LOCALHOST,
        std::net::IpAddr::V6(ip) => ip == std::net::Ipv6Addr::LOCALHOST,
    };
    if !localhost || peer.addr.port() == 0 {
        return false;
    }
    let check = tokio::task::spawn_blocking(move || {
        unsafe extern "C" {
            fn sky_local_client(pid: u32, port: u16, ipv6: bool) -> bool;
        }
        // SAFETY: scalar socket metadata only, no pointers or borrowed memory.
        unsafe { sky_local_client(peer.pid, peer.addr.port(), peer.addr.is_ipv6()) }
    });
    matches!(
        tokio::time::timeout(Duration::from_secs(1), check).await,
        Ok(Ok(true))
    )
}

pub(super) struct Desktop(pub(super) Arc<Generation>);

#[async_trait::async_trait]
impl AppActivation for Desktop {
    async fn frontmost_bundle(&self) -> Option<String> {
        let (_, bundle) = tokio::task::spawn_blocking(frontmost).await.ok()??;
        (!self.0.retired()).then_some(bundle)
    }

    async fn activate(&self, target: AppTarget) -> bool {
        // Serialize dispatch with retirement, never the wait for Launch Services.
        let mut child = {
            let Ok(sessions) = self.0.sessions.try_lock() else {
                return false;
            };
            if sessions.is_none() {
                return false;
            }
            let Ok(child) = tokio::process::Command::new("/usr/bin/open")
                .args(["-b", target.bundle()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
            else {
                return false;
            };
            child
        };
        child.wait().await.is_ok_and(|s| s.success())
    }
}
