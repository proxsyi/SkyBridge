//! WebRTC byte counts for a session, read from the WebRTC library's own statistics.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::stats::StatsReportType;

use crate::webrtc_peer::SessionInner;
use crate::SessionHandle;

/// Bytes carried by a session's WebRTC transport since it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionTraffic {
    pub bytes_sent: u64,
    pub bytes_received: u64,
}

/// Refers to a session without keeping it in memory.
#[derive(Clone)]
pub struct WeakSessionHandle(Weak<SessionInner>);

impl WeakSessionHandle {
    /// Returns the session unless it has closed.
    pub fn upgrade(&self) -> Option<SessionHandle> {
        let inner = self.0.upgrade()?;
        (!inner.closed.load(Ordering::Acquire)).then_some(SessionHandle { inner })
    }
}

impl SessionHandle {
    pub fn downgrade(&self) -> WeakSessionHandle {
        WeakSessionHandle(Arc::downgrade(&self.inner))
    }

    pub fn is_connected(&self) -> bool {
        self.inner.pc.connection_state() == RTCPeerConnectionState::Connected
    }

    /// Returns `None` if the library has no transport statistics or does not answer in a second.
    pub async fn traffic(&self) -> Option<SessionTraffic> {
        let stats = tokio::time::timeout(Duration::from_secs(1), self.inner.pc.get_stats())
            .await
            .ok()?;
        // `SCTPTransport` repeats these same totals, so only one of the two may be used.
        stats.reports.values().find_map(|report| match report {
            StatsReportType::Transport(transport) => Some(SessionTraffic {
                bytes_sent: transport.bytes_sent as u64,
                bytes_received: transport.bytes_received as u64,
            }),
            _ => None,
        })
    }
}
