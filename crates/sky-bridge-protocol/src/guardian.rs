//! Optional pre-dispatch review of compiled actions. No model is selected here.
use crate::{CommandPayload, SessionHandle};
use anyhow::{ensure, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::{timeout, timeout_at, Instant};

#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("Input or dispatch scope changed before admission")]
pub struct InputBlocked;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Block,
    /// Not authorization. The caller must obtain consent before a fresh proposal.
    Confirm,
}

/// Shared invalidation generation. A correction retires queued work, not future turns.
#[derive(Clone, Default)]
pub struct TaskInputPolicy(Arc<AtomicU64>);

impl TaskInputPolicy {
    /// Compatibility constructor. The protocol never interprets the goal.
    pub fn for_goal(_goal: &str) -> Self {
        Self::default()
    }

    pub fn physical_input(&self, handle: &SessionHandle) -> i64 {
        let fence = handle.mark_nack_fence();
        self.revoke_submission();
        fence
    }

    pub fn accept_observation(&self, handle: &SessionHandle, capture: i64) -> bool {
        capture >= handle.min_fresh_ntp_ms()
    }

    pub fn revoke_submission(&self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn generation(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
}

/// Bind the authorized request and relevant evidence when creating a reviewer.
/// An unavailable reviewer must not return Allow.
#[async_trait::async_trait]
pub trait Guardian: Send + Sync {
    async fn review(&self, commands: &[CommandPayload]) -> Decision;
}

/// Resolves a paused `Decision::Confirm` with an explicit external allow/deny
/// signal bound to one safety check id. Implementations must only return once
/// a genuine decision for that exact `check_id` is known; they must never
/// claim "allow" from a retry, a batch acknowledgment or simply running
/// without error. `check()` below still owns the real deadline and the
/// cancellation fence: an implementation that never resolves (no UI, no
/// admin action, process restart) is raced against that same timeout, so it
/// fails closed exactly like `Decision::Block` rather than hanging forever.
#[async_trait::async_trait]
pub trait ConfirmResolver: Send + Sync {
    /// Wait for the external decision for this specific `check_id`. May wait
    /// indefinitely; the caller enforces timeout and cancellation.
    async fn await_decision(&self, check_id: &str) -> bool;

    /// As `await_decision`, with the scope in which an answer still counts.
    /// Resolvers that acknowledge the answering side should override this and
    /// refuse an answer once `scope.is_live()` is false.
    async fn await_scoped_decision(&self, check_id: &str, _scope: &ConfirmScope) -> bool {
        self.await_decision(check_id).await
    }

    /// Present the exact reviewed batch to a trusted local decision surface.
    /// Commands may contain private text: do not log or forward them. Bind the
    /// answer to this check and scope. Existing ID-based resolvers retain their
    /// scoped cancellation behavior without copying the batch.
    async fn await_proposal(
        &self,
        check_id: &str,
        scope: &ConfirmScope,
        _commands: &[CommandPayload],
    ) -> bool {
        self.await_scoped_decision(check_id, scope).await
    }
}

/// Whether the check awaiting confirmation can still use an answer. Reading
/// it does not depend on the waiting future having been polled again.
#[derive(Clone)]
pub struct ConfirmScope {
    session: std::sync::Weak<crate::webrtc_peer::SessionInner>,
    epoch: u64,
    input_epoch: u64,
    deadline: Instant,
}

impl ConfirmScope {
    fn new(handle: &SessionHandle, epoch: u64, input_epoch: u64, deadline: Instant) -> Self {
        Self { session: Arc::downgrade(&handle.inner), epoch, input_epoch, deadline }
    }

    /// Invalidated by input interference, abort, session closure or expiry.
    pub fn is_live(&self) -> bool {
        self.session.upgrade().is_some_and(|session| {
            session.turn_is_live(self.epoch) && session.input_epoch() == self.input_epoch
        }) && Instant::now() < self.deadline
    }
}

struct PendingConfirmation {
    sender: oneshot::Sender<bool>,
    /// Absent when registered through the unscoped `await_decision`.
    scope: Option<ConfirmScope>,
}

/// Deterministic in-process pending-confirmation primitive: one oneshot
/// channel per outstanding `check_id`. `check()` registers one and awaits it
/// through the `ConfirmResolver` impl below; a trusted host calls `resolve()`
/// with the real human decision. Nothing in this crate calls it. Without an
/// answer, every Confirm times out and fails closed like Block.
#[derive(Clone, Default)]
pub struct PendingConfirmations {
    pending: Arc<Mutex<HashMap<String, PendingConfirmation>>>,
}

impl PendingConfirmations {
    #[cfg(test)]
    pub(crate) fn is_pending(&self, check_id: &str) -> bool {
        self.pending.lock().unwrap().contains_key(check_id)
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Resolve the pending confirmation for `check_id` with an explicit
    /// allow (`true`) or deny (`false`). Returns `false` when there is no
    /// matching pending confirmation (never registered, already resolved,
    /// or already expired/cancelled) so a caller can distinguish "no effect"
    /// from "resolved."
    pub fn resolve(&self, check_id: &str, allow: bool) -> bool {
        // Release the lock before sending: a woken waiter may drop its
        // registration, which takes the same lock.
        let entry = self.pending.lock().unwrap().remove(check_id);
        // The waiter may not have been polled since its check ended, so a live
        // receiver alone does not mean the answer can take effect.
        entry.is_some_and(|PendingConfirmation { sender, scope }| {
            scope.is_none_or(|scope| scope.is_live()) && sender.send(allow).is_ok()
        })
    }

    async fn wait(&self, check_id: &str, scope: Option<&ConfirmScope>) -> bool {
        if scope.is_some_and(|scope| !scope.is_live()) {
            return false;
        }
        let mut registration = {
            let mut pending = self.pending.lock().unwrap();
            // Deny a concurrent duplicate; the original waiter keeps its entry.
            if pending.contains_key(check_id) {
                return false;
            }
            let (sender, decision) = oneshot::channel();
            pending.insert(
                check_id.to_string(),
                PendingConfirmation {
                    sender,
                    scope: scope.cloned(),
                },
            );
            PendingRegistration {
                pending: &self.pending,
                check_id,
                decision,
            }
        };
        // A sender dropped without resolving (e.g. session torn down) must
        // not read as allow.
        (&mut registration.decision).await.unwrap_or(false)
    }
}

/// Removes its own map entry when the waiting future completes or is dropped.
struct PendingRegistration<'a> {
    pending: &'a Mutex<HashMap<String, PendingConfirmation>>,
    check_id: &'a str,
    decision: oneshot::Receiver<bool>,
}

impl Drop for PendingRegistration<'_> {
    fn drop(&mut self) {
        // Closing marks only our own sender closed. A newer registration under
        // the same id still has a live receiver, so its entry is kept.
        self.decision.close();
        if let Ok(mut pending) = self.pending.lock() {
            if pending
                .get(self.check_id)
                .is_some_and(|entry| entry.sender.is_closed())
            {
                pending.remove(self.check_id);
            }
        }
    }
}

#[async_trait::async_trait]
impl ConfirmResolver for PendingConfirmations {
    async fn await_decision(&self, check_id: &str) -> bool {
        self.wait(check_id, None).await
    }

    async fn await_scoped_decision(&self, check_id: &str, scope: &ConfirmScope) -> bool {
        self.wait(check_id, Some(scope)).await
    }
}

pub(crate) async fn check(
    handle: &SessionHandle,
    epoch: u64,
    reviewer: &dyn Guardian,
    confirm: Option<&dyn ConfirmResolver>,
    commands: &[CommandPayload],
) -> Result<()> {
    // Input interference can precede turn cancellation, including during review.
    let input_epoch = handle.inner.input_epoch();
    // A single owner pairs the wire events even if the caller drops its future.
    // It has no commands and cannot authorize or dispatch anything itself.
    let (started, ready) = tokio::sync::oneshot::channel();
    let (decide, decision) = tokio::sync::oneshot::channel::<&'static str>();
    let peer = handle.clone();
    let id = uuid::Uuid::new_v4().to_string();
    let wire_id = id.clone();
    let phase_limit = Duration::from_secs(10);
    // Only an attached resolver adds a second phase.
    let total_limit = phase_limit * if confirm.is_some() { 2 } else { 1 };
    let events = tokio::spawn(async move {
        let wire_limit = Duration::from_secs(2);
        timeout(wire_limit, peer.send_safety_started(&wire_id)).await??;
        // Both sides measure from the completed start write.
        let start = Instant::now();
        let _ = started.send(start);
        // The grace covers handing over the outcome, never more approval time.
        let owner_deadline = start + total_limit + Duration::from_secs(1);
        let outcome = match timeout_at(owner_deadline, decision).await {
            Ok(Ok(value)) => value,
            Ok(Err(_)) => "cancelled",
            Err(_) => "timeout",
        };
        timeout(wire_limit, peer.send_safety_finished(&wire_id, outcome, None)).await??;
        Ok::<_, anyhow::Error>(outcome)
    });
    let start = ready.await?;
    let outcome = tokio::select! {
        biased;
        _ = handle.inner.wait_for_turn_end(epoch) => "cancelled",
        result = timeout_at(start + phase_limit, reviewer.review(commands)) => match result {
            // A ready verdict can win the same poll as its expired timer.
            Ok(_) if Instant::now() >= start + phase_limit => "timeout",
            Ok(Decision::Allow) => "allow",
            Ok(Decision::Block) => "block",
            Ok(Decision::Confirm) => "confirm",
            Err(_) => "timeout",
        }
    };
    let reviewed = Instant::now();
    // A Confirm verdict pauses for an explicit external allow/deny instead of
    // silently behaving like Block. Its own 10s limit, same cancellation fence
    // as the review itself: no resolver attached, no reply, an explicit
    // deny, or expiry/cancellation all fail closed. Never treated as allow
    // just because this wait ran to completion without erroring. The wire
    // event still reports the model's own verdict category ("confirm")
    // unchanged -- only the internal dispatch gate below uses the resolved
    // value, so native-observable telemetry is unaffected by this addition.
    let resolved = if outcome == "confirm" {
        match confirm {
            Some(resolver) => {
                // One deadline for both this wait and the resolver's scope,
                // capped by the total so a late verdict cannot extend it.
                let deadline = (Instant::now() + phase_limit).min(start + total_limit);
                let scope = ConfirmScope::new(handle, epoch, input_epoch, deadline);
                tokio::select! {
                    biased;
                    _ = handle.inner.wait_for_turn_end(epoch) => "cancelled",
                    settled = timeout_at(deadline, resolver.await_proposal(&id, &scope, commands)) => match settled {
                        Ok(true) if scope.is_live() => "allow",
                        Ok(true) => "cancelled",
                        Ok(false) => "block",
                        Err(_) => "timeout",
                    },
                }
            }
            None => "block",
        }
    } else {
        outcome
    };
    let confirmation_ms = (outcome == "confirm" && confirm.is_some())
        .then(|| reviewed.elapsed().as_millis() as u64);
    ensure!(
        decide.send(outcome).is_ok(),
        "Guardian event channel closed"
    );
    let wire_outcome = events.await;
    tracing::info!(
        stage = "guardian_decision",
        check_id = %id,
        verdict = outcome,
        resolution = resolved,
        review_ms = (reviewed - start).as_millis() as u64,
        confirmation_ms,
        "Guardian decision"
    );
    let outcome = wire_outcome??;
    ensure!(
        resolved == "allow" && (outcome == "allow" || outcome == "confirm"),
        "Guardian: {outcome}"
    );
    // The safety-finished write may have yielded after the resolver returned.
    ensure!(handle.inner.turn_is_live(epoch), "Guardian: turn ended");
    ensure!(handle.inner.input_epoch() == input_epoch, "Guardian: input changed");
    Ok(())
}

#[cfg(test)]
mod pending_confirmations_tests {
    use super::*;
    use futures_util::FutureExt;

    #[test]
    fn dropped_waiter_leaves_no_sender() {
        let confirmations = PendingConfirmations::new();
        let mut waiter = confirmations.await_decision("check");
        assert_eq!(waiter.as_mut().now_or_never(), None);
        assert!(confirmations.pending.lock().unwrap().contains_key("check"));

        drop(waiter);

        assert!(confirmations.pending.lock().unwrap().is_empty());
        assert!(!confirmations.resolve("check", true));
    }

    #[test]
    fn duplicate_is_denied_and_original_still_resolves() {
        let confirmations = PendingConfirmations::new();
        let mut original = confirmations.await_decision("check");
        assert_eq!(original.as_mut().now_or_never(), None);

        let duplicate = confirmations.await_decision("check").now_or_never();

        assert_eq!(duplicate, Some(false));
        assert!(confirmations.resolve("check", true));
        assert_eq!(original.as_mut().now_or_never(), Some(true));
    }

    #[test]
    fn stale_cleanup_keeps_newer_registration() {
        let confirmations = PendingConfirmations::new();
        let mut older = confirmations.await_decision("check");
        assert_eq!(older.as_mut().now_or_never(), None);
        // Resolved but not polled again, so its cleanup has not run yet.
        assert!(confirmations.resolve("check", true));
        let mut newer = confirmations.await_decision("check");
        assert_eq!(newer.as_mut().now_or_never(), None);

        drop(older);

        assert!(confirmations.resolve("check", true));
        assert_eq!(newer.as_mut().now_or_never(), Some(true));
    }
}
