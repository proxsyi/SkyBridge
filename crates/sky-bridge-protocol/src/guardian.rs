//! Optional pre-dispatch review of compiled actions. No model is selected here.
use crate::{CommandPayload, SessionHandle};
use anyhow::{ensure, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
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

/// Interpretation is limited to whole, standalone requests. It cannot grant
/// permission to submit, bypass review or establish an execution result.
#[derive(Clone, Copy)]
enum Action {
    CloseTab,
    Arrow(&'static str),
    LeftClick,
}

struct RequestedActions {
    action: Action,
    count: usize,
}

pub(crate) fn number(word: &str) -> Option<usize> {
    Some(match word {
        "zero" => 0,
        "one" => 1,
        "two" => 2,
        "three" => 3,
        "four" => 4,
        "five" => 5,
        "six" => 6,
        "seven" => 7,
        "eight" => 8,
        "nine" => 9,
        "ten" => 10,
        // Overflow must not turn an explicit count into unlimited input.
        digits if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) => {
            digits.parse().unwrap_or(0)
        }
        _ => return None,
    })
}

fn repetitions(words: &[&str]) -> Option<usize> {
    match words {
        ["once"] => Some(1),
        ["twice"] => Some(2),
        ["thrice"] => Some(3),
        [count, "time" | "times"] => number(count),
        _ => None,
    }
}

impl RequestedActions {
    fn interpret(goal: &str) -> Option<Self> {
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
        if single {
            return Some(Self {
                action: Action::CloseTab,
                count: 1,
            });
        }
        // Do not turn fractional quantities into whole counts by splitting punctuation.
        if normalized
            .as_bytes()
            .windows(2)
            .any(|pair| matches!(pair[0], b'.' | b',') && pair[1].is_ascii_digit())
        {
            return None;
        }
        let (action, count) = match request {
            ["close", count, "tab" | "tabs"]
            | ["close", "just" | "only" | "exactly", count, "tab" | "tabs"] => {
                (Action::CloseTab, number(count)?)
            }
            ["move", "down", count, "line" | "lines"] => (Action::Arrow("down"), number(count)?),
            ["move", "up", count, "line" | "lines"] => (Action::Arrow("up"), number(count)?),
            ["press", tail @ ..] => {
                let tail = tail.strip_prefix(&["the"]).unwrap_or(tail);
                let [direction, rest @ ..] = tail else {
                    return None;
                };
                let key = match *direction {
                    "up" => "up",
                    "down" => "down",
                    "left" => "left",
                    "right" => "right",
                    _ => return None,
                };
                let rest = rest.strip_prefix(&["arrow"]).unwrap_or(rest);
                let rest = rest.strip_prefix(&["key"]).unwrap_or(rest);
                (Action::Arrow(key), repetitions(rest)?)
            }
            ["click", rest @ ..] | ["left", "click", rest @ ..] => {
                let rest = rest.strip_prefix(&["here"]).unwrap_or(rest);
                (Action::LeftClick, repetitions(rest)?)
            }
            ["double", "click"] => (Action::LeftClick, 2),
            _ => return None,
        };
        Some(Self { action, count })
    }
}

struct AttemptBudget {
    action: Action,
    remaining: AtomicUsize,
}

impl AttemptBudget {
    fn reserve(&self, line: &str, commands: &[CommandPayload]) -> Result<()> {
        use CommandPayload::{Click, Hold, Press, Release};
        // Verify both source and expansion. In particular, never trust the
        // compiler's default button for an unrecognized click argument.
        let cost = match (self.action, line.trim(), commands) {
            (
                Action::CloseTab,
                "press cmd+w",
                [Hold {
                    key: Some(key),
                    character: None,
                }, Press {
                    key: None,
                    character: Some(ch),
                }, Release {}],
            ) if key == "command" && ch == "w" => 1,
            (
                Action::Arrow(expected),
                source,
                [Press {
                    key: Some(key),
                    character: None,
                }],
            ) if source.strip_prefix("press ") == Some(expected) && key == expected => 1,
            (Action::LeftClick, "click" | "click left", [Click { button }]) if button == "left" => {
                1
            }
            (
                Action::LeftClick,
                "double_click" | "double_click left",
                [Click { button: a }, Click { button: b }],
            ) if a == "left" && b == "left" => 2,
            _ => anyhow::bail!("input outside requested action"),
        };
        // Reserve the entire line before any await. Never refund a cancelled
        // review or uncertain write, even if another stream has already begun.
        ensure!(
            self.remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(cost)
                })
                .is_ok(),
            "requested action count exceeded"
        );
        Ok(())
    }
}

/// Construct once from the original instruction; all turns share the budget.
#[derive(Clone, Default)]
pub struct TaskInputPolicy {
    budget: Option<Arc<AttemptBudget>>,
    pub(crate) local_input: Arc<crate::named_app::LocalInput>,
}

impl TaskInputPolicy {
    pub fn for_goal(goal: &str) -> Self {
        Self {
            budget: RequestedActions::interpret(goal).map(|request| {
                Arc::new(AttemptBudget {
                    action: request.action,
                    remaining: AtomicUsize::new(request.count),
                })
            }),
            local_input: Arc::new(crate::named_app::LocalInput::for_goal(goal)),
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

    /// A planner hint, never an authorization or an execution receipt.
    pub fn dictation_hint(&self) -> Option<&'static str> {
        self.local_input.dictation.as_ref().map(|plan| plan.hint())
    }

    pub fn dictation_pending(&self) -> bool {
        self.local_input
            .dictation
            .as_ref()
            .is_some_and(|plan| self.local_input.revoked() || !plan.complete())
    }

    pub(crate) fn restricted(&self) -> bool {
        self.budget.is_some() || self.local_input.dictation.is_some()
    }

    pub(crate) fn check_line(&self, line: &str, commands: &[CommandPayload]) -> Result<()> {
        if let Some(budget) = &self.budget {
            budget.reserve(line, commands)?;
        }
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
