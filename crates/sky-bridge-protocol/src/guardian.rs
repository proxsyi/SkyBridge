//! Optional pre-dispatch review of compiled actions. No model is selected here.
use crate::{CommandPayload, SessionHandle};
use anyhow::{ensure, Result};
use std::time::Duration;
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Block,
    /// Not authorization. The caller must obtain consent before a fresh proposal.
    Confirm,
}

/// Bind the authorized request and relevant evidence when creating a reviewer.
/// An unavailable reviewer must not return Allow.
#[async_trait::async_trait]
pub trait Guardian: Send + Sync {
    async fn review(&self, commands: &[CommandPayload]) -> Decision;
}

pub(crate) async fn check(
    handle: &SessionHandle,
    epoch: u64,
    reviewer: &dyn Guardian,
    commands: &[CommandPayload],
) -> Result<()> {
    // A single owner pairs the wire events even if the caller drops its future.
    // It has no commands and cannot authorize or dispatch anything itself.
    let (started, ready) = tokio::sync::oneshot::channel();
    let (decide, decision) = tokio::sync::oneshot::channel::<&'static str>();
    let peer = handle.clone();
    let events = tokio::spawn(async move {
        let id = uuid::Uuid::new_v4().to_string();
        let wire_limit = Duration::from_secs(2);
        timeout(wire_limit, peer.send_safety_started(&id)).await??;
        let _ = started.send(());
        let outcome = match timeout(Duration::from_secs(11), decision).await {
            Ok(Ok(value)) => value,
            Ok(Err(_)) => "cancelled",
            Err(_) => "timeout",
        };
        timeout(wire_limit, peer.send_safety_finished(&id, outcome, None)).await??;
        Ok::<_, anyhow::Error>(outcome)
    });
    ready.await?;
    let outcome = tokio::select! {
        biased;
        _ = handle.inner.wait_for_turn_end(epoch) => "cancelled",
        result = timeout(Duration::from_secs(10), reviewer.review(commands)) => match result {
            Ok(Decision::Allow) => "allow",
            Ok(Decision::Block) => "block",
            Ok(Decision::Confirm) => "confirm",
            Err(_) => "timeout",
        }
    };
    ensure!(
        decide.send(outcome).is_ok(),
        "Guardian event channel closed"
    );
    let outcome = events.await??;
    ensure!(
        outcome == "allow" && handle.inner.abort_epoch() == epoch,
        "Guardian: {outcome}"
    );
    Ok(())
}
