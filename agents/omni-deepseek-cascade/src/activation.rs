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
            ["please" | "kindly" | "please,", rest @ ..] => rest,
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

pub(super) async fn verify(
    desktop: &dyn AppActivation,
    target: AppTarget,
    handle: &SessionHandle,
    cancel: &CancellationToken,
) -> bool {
    let live = || {
        !cancel.is_cancelled() && handle.is_connected() && handle.downgrade().upgrade().is_some()
    };
    let focus = async {
        let Some(current) = desktop.frontmost_bundle().await else {
            return false;
        };
        if !live() || current.is_empty() {
            return false;
        }
        if current == target.bundle() {
            return true;
        }
        if !desktop.activate(target).await {
            return false;
        }
        while live() {
            if desktop.frontmost_bundle().await.as_deref() == Some(target.bundle()) {
                return live();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    };
    tokio::time::timeout(Duration::from_secs(3), focus)
        .await
        .unwrap_or(false)
}
