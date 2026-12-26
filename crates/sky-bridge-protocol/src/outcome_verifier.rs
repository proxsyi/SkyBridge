//! Optional, off-by-default outcome-verification seam.
//!
//! This defines the same shape of replaceable role already established for
//! `DraftClassifier` (`named_app.rs`, #56) and `SpokenIntentClassifier`
//! (the agent crate's `spoken_intent.rs`, #10): a small typed trait that
//! lets a future, independent outcome-verification role be swapped in
//! later without touching any caller, defaulting to a no-op that reports
//! verification as `Skipped` while unconfigured.
//!
//! **What this is:** the architectural seam only — a trait, typed
//! input/output, and a no-op default implementation.
//!
//! **What this is not:** no real verifier ships here, no model or network
//! call is made by the default, and nothing in this pass wires `verify()`
//! into any dispatch, completion or safety decision. Deterministic
//! enforcement (Guardian, `TaskInputPolicy`'s attempt budgets, draft
//! checks) is entirely unaffected whether or not a verifier is attached.

use async_trait::async_trait;

/// Only facts already produced by the execution path; never planner text,
/// reasoning or receipts. Mirrors `DraftInput`'s "facts, not permissions"
/// shape in `named_app.rs`.
#[derive(Clone, Copy)]
pub struct VerificationInput<'a> {
    /// The original user request/goal, unchanged by any turn.
    pub request: &'a str,
    /// Whether the execution path itself reported a successful completion.
    /// A future verifier may disagree; this is evidence, not a conclusion.
    pub reported_success: bool,
}

/// A verifier's judgment of whether the reported outcome actually
/// satisfied the request, or `Skipped` when nothing judged it.
/// `Unverified` is not itself a failure signal — a caller that attaches a
/// real verifier decides what to do with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerificationOutcome {
    /// A verifier checked the outcome and found the request satisfied.
    Verified,
    /// A verifier ran but could not confirm the request was satisfied.
    Unverified,
    /// No verification was performed; says nothing about success or failure.
    Skipped,
}

/// Implementations must not block the runtime and must fail safe: return
/// `Unverified` on uncertainty rather than panicking or stalling.
#[async_trait]
pub trait OutcomeVerifier: Send + Sync {
    async fn verify(&self, input: VerificationInput<'_>) -> VerificationOutcome;
}

/// The default when no outcome verifier is configured. Always reports
/// `Skipped` without inspecting `input` or making any call, so an absent
/// verifier is never mistaken for a successful verification.
pub struct NoopOutcomeVerifier;

#[async_trait]
impl OutcomeVerifier for NoopOutcomeVerifier {
    async fn verify(&self, _input: VerificationInput<'_>) -> VerificationOutcome {
        VerificationOutcome::Skipped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The off-by-default no-op must report `Skipped` regardless of what the
    /// input says: it never judges anything, so it must not claim a verdict.
    #[tokio::test]
    async fn noop_verifier_always_reports_skipped_regardless_of_input() {
        let verifier = NoopOutcomeVerifier;

        let reported_failure = VerificationInput {
            request: "do something risky",
            reported_success: false,
        };
        assert_eq!(
            verifier.verify(reported_failure).await,
            VerificationOutcome::Skipped
        );

        let reported_success = VerificationInput {
            request: "do something safe",
            reported_success: true,
        };
        assert_eq!(
            verifier.verify(reported_success).await,
            VerificationOutcome::Skipped
        );
    }
}
