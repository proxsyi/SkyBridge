use async_trait::async_trait;
use sky_bridge_protocol::SessionHandle;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The desktop adapter never receives free-form instructions or a model identifier.
#[derive(Clone, Copy)]
pub enum AppTarget {
    Hermes,
    ChatGpt,
    Messages,
    TextEdit,
}

impl AppTarget {
    pub fn bundle(self) -> &'static str {
        match self {
            Self::Hermes => "com.nousresearch.hermes",
            Self::ChatGpt => "com.openai.codex",
            Self::Messages => "com.apple.MobileSMS",
            Self::TextEdit => "com.apple.TextEdit",
        }
    }

    // Match the entire original instruction, never a clipped or quoted prefix.
    pub(super) fn parse(goal: &str) -> Option<Self> {
        let lower = goal.trim_end_matches(['.', '!', '?']).to_ascii_lowercase();
        let words: Vec<_> = lower.split_whitespace().collect();
        let words = match words.as_slice() {
            ["can" | "could" | "would" | "will", "you", rest @ ..] => rest,
            other => other,
        };
        let words = match words {
            ["please" | "kindly" | "please," | "kindly,", rest @ ..] => rest,
            other => other,
        };
        let rest = match words {
            ["switch", "to", rest @ ..]
            | ["focus", "on", rest @ ..]
            | ["focus" | "open" | "activate", rest @ ..] => rest,
            _ => return None,
        };
        let rest = rest.strip_prefix(&["the"]).unwrap_or(rest);
        let (rest, courtesy) = match rest {
            [rest @ .., "please" | "thanks"] | [rest @ .., "thank", "you"] => (rest, true),
            other => (other, false),
        };
        fn clean(s: &str, courtesy: bool) -> &str {
            if courtesy {
                s.trim_end_matches(',')
            } else {
                s
            }
        }
        let name = match rest {
            [name] => clean(name, courtesy),
            [name, marker] if matches!(clean(marker, courtesy), "app" | "application") => *name,
            _ => return None,
        };
        match name {
            "hermes" => Some(Self::Hermes),
            "chatgpt" => Some(Self::ChatGpt),
            "messages" | "imessage" => Some(Self::Messages),
            "textedit" => Some(Self::TextEdit),
            _ => None,
        }
    }
}

#[async_trait]
pub trait AppActivation: Send + Sync {
    async fn frontmost_bundle(&self) -> Option<String>;
    /// Request one activation. Acceptance is not evidence of focus.
    async fn activate(&self, target: AppTarget) -> bool;
}

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const INITIAL_VERIFY_TIMEOUT: Duration = Duration::from_secs(3);
const GUARD_WINDOW: Duration = Duration::from_millis(1500);
const READ_TIMEOUT: Duration = Duration::from_millis(250);

pub(super) async fn verify(
    desktop: &dyn AppActivation,
    target: AppTarget,
    handle: &SessionHandle,
    cancel: &CancellationToken,
) -> bool {
    let fence = handle.min_fresh_ntp_ms();
    let live = || {
        !cancel.is_cancelled()
            && handle.is_connected()
            && handle.downgrade().upgrade().is_some()
            && handle.min_fresh_ntp_ms() == fence
    };
    let deadline = tokio::time::Instant::now() + INITIAL_VERIFY_TIMEOUT;
    let ready = || live() && tokio::time::Instant::now() < deadline;
    enum Focus {
        AlreadyFrontmost,
        Activated,
    }
    let focus = async {
        if !ready() {
            return None;
        }
        let original = desktop.frontmost_bundle().await?;
        if !ready() || original.trim().is_empty() {
            return None;
        }
        if original == target.bundle() {
            return Some(Focus::AlreadyFrontmost);
        }
        if !desktop.activate(target).await {
            return None;
        }
        while ready() {
            let current = desktop.frontmost_bundle().await?;
            if !ready() {
                return None;
            }
            if current == target.bundle() {
                return Some(Focus::Activated);
            }
            if current != original {
                return None;
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        None
    };
    match tokio::time::timeout_at(deadline, focus).await {
        Ok(Some(Focus::AlreadyFrontmost)) => ready(),
        Ok(Some(Focus::Activated)) if ready() => {
            guard_against_switch_back(desktop, target, &live).await
        }
        _ => false,
    }
}

/// A bundle ID cannot distinguish an automatic reversion from a user switch,
/// even when it matches the original app. Observe only; never take focus back.
async fn guard_against_switch_back(
    desktop: &dyn AppActivation,
    target: AppTarget,
    live: &(dyn Fn() -> bool + Send + Sync),
) -> bool {
    use tokio::time::{sleep_until, timeout_at, Instant};

    let end = Instant::now() + GUARD_WINDOW;
    let deadline = end + READ_TIMEOUT;
    loop {
        let now = Instant::now();
        if !live() || now >= deadline {
            return false;
        }
        let limit = deadline.min(now + READ_TIMEOUT);
        let Ok(Some(current)) = timeout_at(limit, desktop.frontmost_bundle()).await else {
            return false;
        };
        if !live() || Instant::now() >= limit || current != target.bundle() {
            return false;
        }
        // Require a final sample started at or after the end of the window.
        if now >= end {
            return true;
        }
        sleep_until(end.min(Instant::now() + POLL_INTERVAL)).await;
    }
}

#[cfg(test)]
mod guard_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;

    #[test]
    fn focus_route_punctuated_courtesy_uses_direct_target() {
        assert!(matches!(
            AppTarget::parse("Kindly, focus Hermes."),
            Some(AppTarget::Hermes)
        ));
    }

    /// Synthetic desktop test double: no real UI, no real app switching.
    /// `frontmost_bundle` replays a scripted sequence of observations;
    /// `activate` always reports success and is counted.
    struct ScriptedDesktop {
        bundle: &'static str,
        observations: StdMutex<VecDeque<Option<&'static str>>>,
        activate_calls: AtomicUsize,
    }

    impl ScriptedDesktop {
        fn new(bundle: &'static str, observations: Vec<Option<&'static str>>) -> Self {
            Self {
                bundle,
                observations: StdMutex::new(observations.into()),
                activate_calls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl AppActivation for ScriptedDesktop {
        async fn frontmost_bundle(&self) -> Option<String> {
            let mut queue = self.observations.lock().unwrap();
            match queue.pop_front() {
                Some(value) => value.map(str::to_owned),
                // Once the script is exhausted, keep reporting the target as
                // frontmost so the loop settles instead of spinning forever.
                None => Some(self.bundle.to_owned()),
            }
        }

        async fn activate(&self, _target: AppTarget) -> bool {
            self.activate_calls.fetch_add(1, Ordering::SeqCst);
            true
        }
    }

    const ALWAYS_LIVE: fn() -> bool = || true;

    #[tokio::test]
    async fn clean_window_accepts_success_without_reactivating() {
        // Frontmost stays on the target for the whole guard window.
        let desktop = ScriptedDesktop::new(AppTarget::Hermes.bundle(), Vec::new());
        let accepted = guard_against_switch_back(&desktop, AppTarget::Hermes, &ALWAYS_LIVE).await;
        assert!(accepted, "no revert observed, original success must stand");
        assert_eq!(desktop.activate_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn transient_revert_is_not_proof_of_automatic_switching() {
        let desktop =
            ScriptedDesktop::new(AppTarget::Hermes.bundle(), vec![Some("com.apple.finder")]);
        assert!(!guard_against_switch_back(&desktop, AppTarget::Hermes, &ALWAYS_LIVE).await);
        assert_eq!(desktop.activate_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn persistent_revert_fails_without_reassertion() {
        let desktop = ScriptedDesktop::new("com.apple.finder", vec![Some("com.apple.finder")]);
        assert!(!guard_against_switch_back(&desktop, AppTarget::Hermes, &ALWAYS_LIVE).await);
        assert_eq!(desktop.activate_calls.load(Ordering::SeqCst), 0);
    }
}
