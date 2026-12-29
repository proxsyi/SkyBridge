//! Adds one turn's text vision to the live model request, and nowhere else.
//!
//! The text never enters the conversation history, the logs or the model trace.

use serde_json::{json, Value};
use sky_bridge_protocol::SessionHandle;
use std::sync::Arc;
use std::time::Duration;
use text_vision::{Context, Observer, Request, Source, Viewport};
use tokio_util::sync::CancellationToken;

/// Stands in for the screen text in a recorded request.
pub(crate) const WITHHELD: &str = "[text vision was attached; its content is not recorded]";

/// Reading the latest view is local. A slow app must not hold up the turn.
const TAKE_TIMEOUT: Duration = Duration::from_millis(150);

/// Text vision for one run. The desktop is only read while this value lives.
pub(crate) struct TextTurns {
    observer: Arc<Observer>,
    /// Set until a screenshot turn has acted cleanly, and again after every text-only turn.
    screenshot_next: bool,
}

/// A close notice can still be in flight on a connected peer during teardown.
pub(crate) fn live_epoch(handle: &SessionHandle) -> Option<u64> {
    let epoch = handle.input_epoch();
    (handle.is_connected() && !handle.is_closed()).then_some(epoch)
}

impl TextTurns {
    pub(crate) fn start(source: Arc<dyn Source>, handle: &SessionHandle) -> Option<Self> {
        let handle = handle.clone();
        // Physical input moves this fence, which also retires the text seen before it.
        let live = move || live_epoch(&handle).map(|epoch| epoch as i64);
        Some(Self {
            observer: Arc::new(Observer::start(source, Arc::new(live))?),
            screenshot_next: true,
        })
    }

    /// Ask for a new view while the caller waits for a video frame.
    pub(crate) fn refresh(&self) {
        self.observer.refresh();
    }

    /// The current view, or `None` when it is not fresh, authorized and readable right now.
    pub(crate) async fn take(
        &self,
        goal: &str,
        viewport: Viewport,
        cancel: &CancellationToken,
    ) -> Option<Context> {
        let (observer, goal) = (self.observer.clone(), goal.to_owned());
        let taken = tokio::task::spawn_blocking(move || {
            observer.take(&Request {
                goal: &goal,
                viewport,
            })
        });
        let taken = tokio::select! {
            biased;
            _ = cancel.cancelled() => return None,
            taken = tokio::time::timeout(TAKE_TIMEOUT, taken) => taken,
        };
        match taken {
            Ok(Ok(Ok(context))) => Some(context),
            Ok(Ok(Err(reason))) => {
                tracing::debug!(
                    reason = reason.as_str(),
                    "text vision unavailable for this turn"
                );
                None
            }
            _ => None,
        }
    }

    pub(crate) fn may_skip_screenshot(&self, context: &Context) -> bool {
        !self.screenshot_next && !context.needs_screenshot()
    }

    /// The model answered a request that held this view, so later changes are relative to it.
    pub(crate) fn delivered(&self, context: &Context) {
        self.observer.delivered(context);
    }

    /// Retire everything seen before the actions of this turn finished and settled.
    /// `clean` means that they all succeeded and none of them calls for a picture next.
    pub(crate) fn acted(&mut self, settle: Duration, text_only: bool, clean: bool) {
        self.screenshot_next = text_only || !clean;
        self.observer.acted(settle);
    }
}

pub(crate) fn live_text(context: &Context, text_only: bool) -> String {
    if text_only {
        format!(
            "{}\nNo screenshot is attached to this turn. If this text is not enough to act safely, reply with only: inspect",
            context.text()
        )
    } else {
        context.text().to_owned()
    }
}

/// Append a text part to the live message, which is always the last one.
pub(crate) fn attach(messages: &mut [Value], text: &str) {
    if let Some(parts) = live_parts(messages) {
        parts.push(json!({ "type": "text", "text": text }));
    }
}

fn live_parts(messages: &mut [Value]) -> Option<&mut Vec<Value>> {
    messages.last_mut()?.get_mut("content")?.as_array_mut()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cua_client::{CuaConversationHistory, CuaFrameInput};

    /// The same live message feeds the HTTP and Realtime requests, so check both forms once.
    #[test]
    fn text_only_turn_sends_screen_text_once_and_never_records_it() {
        let mut history = CuaConversationHistory::new("Save the draft", 2);
        let frame = CuaFrameInput {
            width: 16,
            height: 16,
            capture_ntp_ms: 1,
            jpeg_bytes: vec![1],
        };
        let (prompt, saved, mut messages) = history.build_text_only(&frame, None);
        assert!(saved.is_empty(), "a text-only turn built a history image");
        attach(&mut messages, "visible marker");

        let http = Value::Array(messages.clone()).to_string();
        let realtime = crate::realtime_wire::request(messages, "turn")
            .unwrap()
            .to_string();
        for request in [http, realtime] {
            assert_eq!(request.matches("visible marker").count(), 1);
            assert!(
                !request.contains("data:image"),
                "a text-only turn sent a picture"
            );
        }

        history.record_completed_turn(&frame, prompt, saved, "press a".into(), "completed");
        let (_, _, next) = history.build_once(&frame, None, false);
        let next = Value::Array(next).to_string();
        assert!(!next.contains("visible marker"));
        assert_eq!(
            next.matches("image_url\":{").count(),
            1,
            "only the live picture"
        );
    }
}
