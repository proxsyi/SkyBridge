//! Optional pre-dispatch review of compiled actions. No model is selected here.
use crate::{CommandPayload, SessionHandle};
use anyhow::{ensure, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Block,
    /// Not authorization. The caller must obtain consent before a fresh proposal.
    Confirm,
}

/// A local constraint on model input, independent of optional model review.
/// Construct once from the original instruction; clones share the same attempt.
#[derive(Clone, Default)]
pub struct TaskInputPolicy {
    close_attempted: Option<Arc<AtomicBool>>,
    pub(crate) local_input: Arc<crate::named_app::LocalInput>,
}

impl TaskInputPolicy {
    pub fn for_goal(goal: &str) -> Self {
        // Match the whole request, never a substring of a negation or a larger task.
        let normalized = goal.to_ascii_lowercase();
        let words = normalized
            .split(|c: char| c.is_whitespace() || matches!(c, ',' | '.' | '!' | '?'))
            .filter(|word| !word.is_empty())
            .collect::<Vec<_>>();
        let mut request = words.as_slice();
        if let ["please", rest @ ..] = request {
            request = rest;
        }
        if let ["can" | "could" | "would" | "will", "you", rest @ ..] = request {
            request = rest;
        }
        if let ["please" | "kindly", rest @ ..] = request {
            request = rest;
        }
        if let [rest @ .., "please" | "thanks"] | [rest @ .., "thank", "you"] = request {
            request = rest;
        }
        if let [rest @ .., "for", "me"] = request {
            request = rest;
        }
        let single = matches!(
            request,
            [
                "close",
                "one" | "this" | "current" | "the" | "a" | "1",
                "tab"
            ] | ["close", "the", "current" | "active", "tab"]
                | ["close", "a", "single", "tab"]
                | [
                    "close",
                    "just" | "only" | "exactly",
                    "one" | "this" | "1",
                    "tab"
                ]
        );
        Self {
            close_attempted: single.then(|| Arc::new(AtomicBool::new(false))),
            ..Self::default()
        }
    }

    /// An initiating key release retires pictures, not a yet-unobserved task.
    pub fn physical_input(&self, handle: &SessionHandle) -> i64 {
        self.local_input.physical_input(handle)
    }

    /// Revalidate after sampling and encoding. Never reset revocation on retry.
    pub fn accept_observation(&self, handle: &SessionHandle, capture: i64) -> bool {
        self.local_input.accept_observation(handle, capture)
    }

    /// A method correction or interruption cannot carry forward a send grant.
    pub fn revoke_submission(&self) {
        self.local_input.revoke();
    }

    pub(crate) fn restricted(&self) -> bool {
        self.close_attempted.is_some()
    }

    pub(crate) fn check_line(&self, line: &str, commands: &[CommandPayload]) -> Result<()> {
        let Some(attempted) = &self.close_attempted else {
            return Ok(());
        };
        // The compiler normalizes aliases and empty '+' segments. Require both
        // canonical source and one self-contained chord, never a held prefix.
        use CommandPayload::{Hold, Press, Release};
        let chord = matches!(commands, [
            Hold { key: Some(key), character: None },
            Press { key: None, character: Some(ch) },
            Release {},
        ] if key == "command" && ch == "w");
        ensure!(
            line.trim() == "press cmd+w" && chord,
            "single-tab input blocked"
        );
        // Reserve before any await. Never refund an uncertain dispatch or a
        // cancelled review; a later turn cannot know what reached the client.
        ensure!(
            !attempted.swap(true, Ordering::Relaxed),
            "single-tab attempt already used"
        );
        Ok(())
    }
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
