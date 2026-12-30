use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Result};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::events::{
    CommandBatchOutcome, CommandPayload, CommandResultItem, CommandUpdate, CoordinateAxis,
    DrawStyle, Point,
};
use crate::SessionHandle;

/// Result of compiling a single `"og"` DSL line.
#[derive(Debug, Clone, PartialEq)]
pub enum OgCompiledLine {
    /// One or more wire `CommandPayload`s (e.g. `double_click` expands to two `Click`s; `note` expands to `bg on + text1`).
    Commands(Vec<CommandPayload>),
    /// Model signaled that the user goal is complete (`finish` / `done`).
    FinishSignal,
    /// Explicit speed, including the one-tick maximum. Without speed,
    /// `scroll dx,dy` remains a single ordinary command.
    PacedScroll {
        ticks: Vec<CommandPayload>,
        interval: Duration,
    },
}

/// Summary returned by `OgTurnStreamer::finish()`.
#[derive(Debug, Clone, Default)]
pub struct OgTurnSummary {
    pub emitted_commands: usize,
    pub terminal_batches: usize,
    pub results: Vec<CommandResultItem>,
    pub held_modifiers: Vec<String>,
    pub model_signaled_finish: bool,
    pub had_stale_context: bool,
    pub was_interrupted: bool,
    /// The client ran at least one command that acts on the goal. Skipped, stale, interrupted and
    /// unreported commands do not count, and neither does one that only waits or cleans up.
    pub ran_action: bool,
    /// At least one action lacks a matching result or has an ambiguous receipt.
    pub uncertain_action: bool,
    /// The client reported `skipped`, `failed`, or code `stale_context` (with any or no status)
    /// for a command this turn sent that acts on the goal. Waits, cleanup, unknown IDs, missing
    /// results, and interrupted results without that code do not count. Independent of
    /// `ran_action`: a turn with mixed results sets both.
    pub skipped_or_failed_action: bool,
}

/// A write may reach the peer even when its future fails or is dropped.
/// This signal prevents replay; it is not delivery or execution evidence.
#[derive(Clone, Debug, Default)]
pub struct DispatchAttempt(Arc<OnceLock<()>>, Arc<OnceLock<()>>);

impl DispatchAttempt {
    pub fn started(&self) -> bool {
        self.0.get().is_some()
    }

    /// The turn attempted keyboard input or requested a fresh visual inspection.
    pub fn needs_visual_feedback(&self) -> bool {
        self.1.get().is_some()
    }

    pub(crate) fn mark_started(&self) {
        let _ = self.0.set(());
    }
}

/// When a turn sent its first command and when its first command result arrived.
#[derive(Debug, Default)]
pub struct TurnCommandTimes {
    pub sent: OnceLock<Instant>,
    pub result: OnceLock<Instant>,
}

/// Incremental `"og"` SSE chunk -> `computer.commands` (`begin` / `delta` / `ready` / `cancelled`) streamer.
///
/// Key streaming behaviors:
/// - **3-Phase `LiveTyping`**: As soon as an in-progress line starts with `text `,
///   emits `op: "begin", command_type: "computer.text"` on its own `batch_seq`, streams every incoming UTF-8 slice
///   via `op: "delta", field: "text", append: ...`, and emits `op: "ready"` upon `\n` (or stream EOF).
/// - **Line-by-Line Pipelined Execution**: Every completed `"og"` line (`move467,162\n`, `click left\n`, `text1 480,120:...\n`, etc.)
///   is dispatched over DataChannel `id=0` immediately on `\n` while the model continues generating subsequent lines!
pub struct OgTurnStreamer {
    handle: SessionHandle,
    capture_ntp_ms: i64,
    line_buf: String,
    active_typing_id: Option<String>,
    active_typing_sent_bytes: usize,
    emitted_commands: usize,
    model_signaled_finish: bool,
    pending_outcomes: Vec<(u64, Vec<String>, oneshot::Receiver<CommandBatchOutcome>)>,
    pending_receipt: Option<(u64, String)>,
    next_local_idx: u64,
    turn_prefix: String,
    task_id: Option<u64>,
    command_times: Arc<TurnCommandTimes>,
    attempt: DispatchAttempt,
    abort_epoch: u64,
    reviewed_input_epoch: Option<u64>,
    guardian: Option<Arc<dyn crate::guardian::Guardian>>,
    /// Resolves a paused `Decision::Confirm`. `None` means Confirm fails
    /// closed exactly like Block.
    confirm: Option<Arc<dyn crate::guardian::ConfirmResolver>>,
    policy: crate::guardian::TaskInputPolicy,
    target: Option<crate::named_app::Target>,
    scroll_fence: Option<crate::named_app::ScrollFence>,
    paced: bool,
    sealed: bool,
}

// A standalone Ready allocates new IDs; a typing Ready reuses its Begin ID.
enum Dispatch {
    Ready,
    BeginTyping,
    PartialTyping,
    FinishTyping,
}

impl OgTurnStreamer {
    pub fn new(handle: SessionHandle, capture_ntp_ms: i64) -> Self {
        let short = &Uuid::new_v4().simple().to_string()[..8];
        Self {
            abort_epoch: handle.inner.abort_epoch(),
            reviewed_input_epoch: None,
            guardian: None,
            confirm: None,
            policy: Default::default(),
            target: None,
            scroll_fence: None,
            paced: false,
            sealed: false,
            handle,
            capture_ntp_ms,
            line_buf: String::new(),
            active_typing_id: None,
            active_typing_sent_bytes: 0,
            emitted_commands: 0,
            model_signaled_finish: false,
            pending_outcomes: Vec::new(),
            pending_receipt: None,
            next_local_idx: 1,
            turn_prefix: format!("cmd_{short}"),
            task_id: None,
            command_times: Arc::default(),
            attempt: DispatchAttempt::default(),
        }
    }

    /// Review each compiled line before dispatch. Guarded text is never streamed
    /// as partial keystrokes. On error, abort the turn using `abort_on_failure`.
    pub fn guarded(
        handle: SessionHandle,
        capture_ntp_ms: i64,
        guardian: Arc<dyn crate::guardian::Guardian>,
    ) -> Self {
        Self::for_task(handle, capture_ntp_ms, Default::default(), Some(guardian))
    }

    /// Apply the task's local limits before optional per-turn Guardian review.
    pub fn for_task(
        handle: SessionHandle,
        capture_ntp_ms: i64,
        policy: crate::guardian::TaskInputPolicy,
        guardian: Option<Arc<dyn crate::guardian::Guardian>>,
    ) -> Self {
        Self {
            policy,
            guardian,
            ..Self::new(handle, capture_ntp_ms)
        }
    }

    /// Bind the session-allocated owner, not the active task at send time.
    #[must_use]
    pub fn with_task_id(mut self, task_id: u64) -> Self {
        self.task_id = Some(task_id);
        self
    }

    fn requires_complete_lines(&self) -> bool {
        self.policy.restricted() || self.guardian.is_some() || self.target.is_some()
    }

    /// Supply a trusted decision source, so a paused `Decision::Confirm` can be
    /// resolved by a person instead of always failing closed.
    #[must_use]
    pub fn with_confirm_resolver(mut self, resolver: Arc<dyn crate::guardian::ConfirmResolver>) -> Self {
        self.confirm = Some(resolver);
        self
    }

    /// Only the embedded same-Mac profile owns a local foreground observer.
    /// Bind the turn's original request before accepting the first delta.
    #[must_use]
    pub fn with_local_target(self, goal: &str, frontmost: crate::named_app::Frontmost) -> Self {
        self.with_local_observation(goal, frontmost, None)
    }

    /// A fallback picture can guide planning but cannot validate a prior edit.
    #[must_use]
    pub fn with_local_observation(
        self,
        goal: &str,
        frontmost: crate::named_app::Frontmost,
        post_execution: Option<i64>,
    ) -> Self {
        let request = crate::named_app::LocalRequest::from_rules(goal, frontmost);
        self.with_local_request(&request, post_execution)
    }

    #[must_use]
    pub fn with_local_request(
        mut self,
        request: &crate::named_app::LocalRequest,
        post_execution: Option<i64>,
    ) -> Self {
        self.target = Some(crate::named_app::Target::bind(
            request,
            &self.policy.local_input,
            self.abort_epoch,
            post_execution.is_some_and(|limit| self.capture_ntp_ms > limit),
        ));
        // Pin the bundled identity before inference, never after a slow review.
        self.scroll_fence = self.target.as_ref().and_then(|target| {
            target.scroll_fence(&self.policy.local_input, self.capture_ntp_ms)
        });
        self
    }

    /// Bind a single hands-free viewport step to the physical input seen at planning time.
    pub async fn speech_scroll(&mut self, down: bool, input_epoch: u64) -> Result<usize> {
        anyhow::ensure!(self.handle.inner.last_held_modifiers.lock().await.is_empty(), "input held");
        self.reviewed_input_epoch = Some(input_epoch);
        self.push_delta(if down { "scroll 0,120\n" } else { "scroll 0,-120\n" }).await
    }

    pub fn capture_ntp_ms(&self) -> i64 {
        self.capture_ntp_ms
    }

    /// Stays readable after the streamer is finished or dropped.
    pub fn command_times(&self) -> Arc<TurnCommandTimes> {
        Arc::clone(&self.command_times)
    }

    pub fn dispatch_attempt(&self) -> DispatchAttempt {
        self.attempt.clone()
    }

    /// A mouse press may still be active when a new model reply starts.
    pub fn has_open_press(&self) -> bool {
        !self.interrupted() && self.handle.inner.open_press.lock().unwrap().is_some()
    }

    fn interrupted(&self) -> bool {
        self.handle.inner.abort_epoch() != self.abort_epoch
    }

    /// Count only updates admitted by the transport. A successful no-wait write
    /// has no receiver, whereas a preempted write never reached the wire.
    async fn send_updates(
        &mut self,
        updates: Vec<CommandUpdate>,
        dispatch: Dispatch,
    ) -> Result<usize> {
        let n = updates.len();
        let wait = matches!(dispatch, Dispatch::Ready | Dispatch::FinishTyping);
        let times = (!matches!(dispatch, Dispatch::PartialTyping)).then(|| self.command_times());
        let continuation = matches!(dispatch, Dispatch::PartialTyping | Dispatch::FinishTyping);
        // Inspect the compiled payload, not its spelling (including JSON and typing aliases).
        if continuation || updates.iter().any(|update| matches!(update,
            CommandUpdate::Ready {
                command: CommandPayload::Text { .. } | CommandPayload::Inspect {}
                    | CommandPayload::Press { .. } | CommandPayload::Hold { .. }
                    | CommandPayload::Hotkey { .. }, ..
            }
        )) {
            let _ = self.attempt.1.set(());
        }
        let submission = self
            .target
            .as_ref()
            .filter(|target| target.submitting() || self.policy.local_input.dictation.is_some())
            .filter(|_| {
                matches!(
                    updates.as_slice(),
                    [CommandUpdate::Ready {
                        command: CommandPayload::Text { .. } | CommandPayload::Press { .. },
                        ..
                    }]
                )
            })
            .map(|target| (self.policy.local_input.as_ref(), target));
        // Bind evidence to the actual batch, not just a turn prefix or a peer-supplied ID.
        let action_ids = updates
            .iter()
            .filter_map(|update| match update {
                CommandUpdate::Ready { command_id, command, .. } if !is_passive(command) => {
                    Some(command_id.clone())
                }
                _ => None,
            })
            .collect();
        let receipt_id = match updates.as_slice() {
            [CommandUpdate::Ready {
                command_id,
                command: CommandPayload::Text { .. },
                ..
            }] if submission.is_some() => Some(command_id.clone()),
            [CommandUpdate::Ready { command_id, .. }]
                if self.policy.local_input.dictation.is_some() =>
            {
                Some(command_id.clone())
            }
            _ => None,
        };
        match self
            .handle
            .inner
            .send_for_turn(
                updates,
                wait,
                times,
                Some(crate::webrtc_peer::TurnScope {
                    attempt: &self.attempt,
                    epoch: self.abort_epoch,
                    reviewed_input_epoch: self.reviewed_input_epoch,
                    task_id: self.task_id,
                    continuation,
                }),
                submission,
                self.scroll_fence.as_ref().filter(|_| self.paced),
            )
            .await
        {
            Ok((seq, rx)) => {
                if let Some(rx) = rx {
                    if let Some(id) = receipt_id {
                        self.pending_receipt = Some((seq, id));
                    }
                    self.pending_outcomes.push((seq, action_ids, rx));
                    self.emitted_commands += n;
                }
                Ok(n)
            }
            Err(error) if error.is::<crate::webrtc_peer::TurnPreempted>() => Ok(0),
            Err(error) => Err(error),
        }
    }

    async fn send_partial(&mut self, update: CommandUpdate) -> Result<usize> {
        self.send_updates(vec![update], Dispatch::PartialTyping).await
    }

    fn alloc_command_id(&mut self) -> String {
        let id = format!("{}_{}", self.turn_prefix, self.next_local_idx);
        self.next_local_idx += 1;
        id
    }

    /// Feed an incremental SSE `delta.content` string chunk and immediately stream any `begin`/`delta`/`ready` updates.
    pub async fn push_delta(&mut self, chunk: &str) -> Result<usize> {
        anyhow::ensure!(!self.sealed, "guarded turn stopped");
        if chunk.is_empty() || self.interrupted() {
            return Ok(0);
        }
        let mut updates_sent = 0usize;
        if self.requires_complete_lines() {
            // A dropped review future or failed write must not reopen the suffix.
            self.sealed = true;
            anyhow::ensure!(
                self.line_buf.len().saturating_add(chunk.len()) <= 65536,
                "guarded input too large"
            );
        }
        // Borrow complete lines instead of shifting the remaining chunk after
        // every command. Only a line split across deltas needs a buffer.
        let mut rest = chunk;
        while let Some((line, suffix)) = rest.split_once('\n') {
            let joined;
            let line = if self.line_buf.is_empty() {
                line
            } else {
                self.line_buf.push_str(line);
                joined = std::mem::take(&mut self.line_buf);
                joined.as_str()
            };
            updates_sent += self
                .flush_complete_line(line.strip_suffix('\r').unwrap_or(line))
                .await?;
            // An abort while awaiting admission invalidates even the partial
            // tail. Don't parse it or reserve another task attempt.
            if self.interrupted() {
                self.sealed = false;
                return Ok(updates_sent);
            }
            rest = suffix;
        }
        self.line_buf.push_str(rest);

        if !self.requires_complete_lines() {
            updates_sent += self.pump_live_typing_partial().await?;
        }
        self.sealed = false;
        Ok(updates_sent)
    }

    async fn pump_live_typing_partial(&mut self) -> Result<usize> {
        let trimmed_start = self.line_buf.trim_start_matches([' ', '\t']);
        let Some(rest_ref) = strip_live_text_prefix(trimmed_start) else {
            return Ok(0);
        };
        if rest_ref.starts_with('"') || rest_ref.is_empty() {
            return Ok(0);
        }
        let rest = rest_ref.to_string();

        let mut count = 0usize;
        let cmd_id = if let Some(existing) = &self.active_typing_id {
            existing.clone()
        } else {
            let new_id = self.alloc_command_id();
            self.active_typing_id = Some(new_id.clone());
            self.active_typing_sent_bytes = 0;
            count += self
                .send_updates(
                    vec![CommandUpdate::Begin {
                        command_id: new_id.clone(),
                        command_type: "computer.text".to_string(),
                        input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
                        preview: None,
                    }],
                    Dispatch::BeginTyping,
                )
                .await?;
            new_id
        };

        if rest.len() > self.active_typing_sent_bytes {
            let delta_slice = rest[self.active_typing_sent_bytes..].to_string();
            self.active_typing_sent_bytes = rest.len();
            count += self
                .send_partial(CommandUpdate::Delta {
                    command_id: cmd_id,
                    field: "text".to_string(),
                    append: Some(delta_slice),
                    points: None,
                    input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
                })
                .await?;
        }

        Ok(count)
    }

    async fn flush_complete_line(&mut self, raw_line: &str) -> Result<usize> {
        if let Some(cmd_id) = self.active_typing_id.take() {
            let trimmed_start = raw_line.trim_start_matches([' ', '\t']);
            let full_text = strip_live_text_prefix(trimmed_start)
                .map(unescape_text_arg)
                .unwrap_or_default();

            let mut sent = 0usize;
            if full_text.len() > self.active_typing_sent_bytes
                && full_text.is_char_boundary(self.active_typing_sent_bytes)
            {
                let rem = full_text[self.active_typing_sent_bytes..].to_string();
                if !rem.is_empty() {
                    sent += self
                        .send_partial(CommandUpdate::Delta {
                            command_id: cmd_id.clone(),
                            field: "text".to_string(),
                            append: Some(rem),
                            points: None,
                            input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
                        })
                        .await?;
                }
            }
            self.active_typing_sent_bytes = 0;

            sent += self
                .send_updates(
                    vec![CommandUpdate::Ready {
                        command_id: cmd_id,
                        input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
                        command: CommandPayload::Text { text: full_text },
                    }],
                    Dispatch::FinishTyping,
                )
                .await?;
            return Ok(sent);
        }

        let Some(compiled) = compile_og_line(raw_line, None, None)? else {
            return Ok(0);
        };

        let (payloads, pace) = match compiled {
            OgCompiledLine::FinishSignal => {
                self.model_signaled_finish = true;
                return Ok(0);
            }
            OgCompiledLine::Commands(payloads) => (payloads, None),
            OgCompiledLine::PacedScroll { ticks, interval } => {
                // No local observer means no paced input, even with Guardian off.
                self.sealed = true;
                self.check_scroll_fence()?;
                self.paced = true;
                (ticks, Some(interval))
            }
        };
        // Review the complete line and reserve its permissions just once.
        if payloads.is_empty() {
            return Ok(0);
        }
        self.policy.check_line(raw_line, &payloads)?;
        anyhow::ensure!(
            self.policy.local_input.dictation.is_none() || self.target.is_some(),
            crate::named_app::InputBlocked
        );
        if let Some(guardian) = &self.guardian {
            // Bind every batch of this line to the input state before review.
            self.reviewed_input_epoch = Some(self.handle.inner.input_epoch());
            crate::guardian::check(
                &self.handle,
                self.abort_epoch,
                guardian.as_ref(),
                self.confirm.as_deref(),
                &payloads,
            )
            .await?;
        }
        if pace.is_some()
            || self.policy.restricted()
            || (self.target.is_some()
                && crate::named_app::Target::needs_free_input(&payloads))
        {
            // Check after review: an inherited modifier changes the
            // meaning of an otherwise bare Return or Command-W.
            let held = self.handle.inner.last_held_modifiers.lock().await;
            anyhow::ensure!(held.is_empty() && !self.has_open_press(), "input still held");
        }
        if let Some(target) = &mut self.target {
            if !target.admit(&payloads, &self.policy.local_input) {
                let blocked = anyhow::Error::new(crate::named_app::InputBlocked);
                if self.emitted_commands == 0 && target.manual_return(&payloads, &self.policy.local_input) {
                    return Err(blocked.context(crate::named_app::ManualReturn));
                }
                return Err(blocked);
            }
        }
        if let Some(interval) = pace {
            return self.dispatch_paced_scroll(payloads, interval).await;
        }
        // A line that bundles its own Hold/Drag with a trailing Release (a
        // "chord": `press ctrl+c`, `drag X Y`) assumes nothing else is held.
        // The wire `computer.release` has no selectivity -- it releases every
        // currently held key/button, not just the ones this line just pressed
        // (see CommandBatchOutcome::held_modifiers and sim_client's `held.clear()`
        // on any Release). If an unrelated `hold` from an earlier, separate line
        // is still open, dispatching this line's own release would silently drop
        // it without the model asking to -- stopping, e.g., an in-progress game
        // movement key the model never mentioned in this line. Reject the line
        // instead of executing a chord that would have that hidden side effect;
        // the model can `release` explicitly first if it really means to.
        if self.has_open_press()
            && payloads.len() > 1
            && matches!(payloads.last(), Some(CommandPayload::Release {}))
            && payloads.iter().any(|p| {
                matches!(p, CommandPayload::Hold { .. } | CommandPayload::Drag { .. })
            })
        {
            bail!(
                "`{raw_line}` would also release an unrelated already-held key or button; release it explicitly first"
            );
        }
        let mut updates = Vec::with_capacity(payloads.len());
        for payload in payloads {
            let command_id = self.alloc_command_id();
            updates.push(CommandUpdate::Ready {
                command_id,
                input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
                command: payload,
            });
        }
        self.send_updates(updates, Dispatch::Ready).await
    }

    fn check_scroll_fence(&self) -> Result<()> {
        anyhow::ensure!(
            self.scroll_fence
                .as_ref()
                .is_some_and(|fence| fence.current(&self.handle.inner)),
            crate::named_app::InputBlocked
        );
        Ok(())
    }

    async fn dispatch_paced_scroll(
        &mut self,
        ticks: Vec<CommandPayload>,
        interval: Duration,
    ) -> Result<usize> {
        let last = ticks.len() - 1;
        let mut sent = 0usize;
        for (idx, payload) in ticks.into_iter().enumerate() {
            if self.interrupted() {
                break;
            }
            self.check_scroll_fence()?;
            let command_id = self.alloc_command_id();
            sent += self
                .send_updates(
                    vec![CommandUpdate::Ready {
                        command_id,
                        input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
                        command: payload,
                    }],
                    Dispatch::Ready,
                )
                .await?;
            if idx != last && !interval.is_zero() {
                let epoch = self.abort_epoch;
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {}
                    _ = self.handle.inner.wait_for_turn_end(epoch) => break,
                }
            }
        }
        Ok(sent)
    }

    /// Drop an unfinished last line instead of running it. Typing that has already started
    /// on the client is cancelled.
    pub async fn discard_partial_line(&mut self) -> Result<()> {
        self.policy.revoke_submission();
        self.line_buf.clear();
        self.active_typing_sent_bytes = 0;
        if let Some(command_id) = self.active_typing_id.take() {
            self.send_partial(CommandUpdate::Cancelled {
                command_id,
                input_video_capture_ntp_ms: Some(self.capture_ntp_ms),
            })
            .await?;
        }
        Ok(())
    }

    /// Capture cleanup before finishing the stream. A delayed failure must not
    /// cancel a replacement turn that began after a session interruption.
    pub fn abort_on_failure(&self) -> impl std::future::Future<Output = Result<()>> + Send + 'static {
        let handle = self.handle.clone();
        let epoch = self.abort_epoch;
        async move { handle.inner.abort_turn(Some(epoch)).await }
    }

    pub async fn abort(self) -> Result<()> {
        self.abort_on_failure().await
    }

    pub async fn finish(self) -> Result<OgTurnSummary> {
        // Allow ICE one keepalive interval to detect a lost peer after the
        // disconnect threshold, rather than racing it with a receipt failure.
        use crate::webrtc_peer::{ICE_DISCONNECT, ICE_KEEPALIVE};
        self.finish_with_timeout(ICE_DISCONNECT + ICE_KEEPALIVE).await
    }

    pub async fn finish_with_timeout(mut self, timeout: Duration) -> Result<OgTurnSummary> {
        anyhow::ensure!(!self.sealed, "guarded turn stopped");
        if !self.interrupted()
            && (!self.line_buf.trim().is_empty() || self.active_typing_id.is_some())
        {
            let trailing = std::mem::take(&mut self.line_buf);
            if !self.requires_complete_lines()
                && self.active_typing_id.is_none()
                && (self.emitted_commands > 0 || self.model_signaled_finish)
            {
                if let Err(error) = self.flush_complete_line(&trailing).await {
                    if error.is::<crate::named_app::InputBlocked>() {
                        return Err(error);
                    }
                    tracing::warn!(
                        trailing_bytes = trailing.trim().len(),
                        "ignoring truncated trailing og fragment at stream EOF"
                    );
                }
            } else {
                let _ = self.flush_complete_line(&trailing).await?;
            }
        }

        let mut summary = OgTurnSummary {
            emitted_commands: self.emitted_commands,
            terminal_batches: self.pending_outcomes.len(),
            model_signaled_finish: self.model_signaled_finish,
            ..Default::default()
        };

        let deadline = tokio::time::Instant::now() + timeout;
        let mut receipt_succeeded = false;
        for (seq, mut action_ids, rx) in std::mem::take(&mut self.pending_outcomes) {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                summary.uncertain_action |= !action_ids.is_empty();
                continue;
            }
            if let Ok(Ok(outcome)) = tokio::time::timeout(rem, rx).await {
                if let (Some((seq, id)), [item]) =
                    (&self.pending_receipt, outcome.results.as_slice())
                {
                    receipt_succeeded = *seq == outcome.batch_seq
                        && *id == item.command_id
                        && matches!(item.status.as_str(), "succeeded" | "completed" | "ok")
                        && item.code.is_none()
                        && outcome.held_modifiers.is_empty();
                }
                summary.held_modifiers = outcome.held_modifiers;
                for item in outcome.results {
                    let stale = item.code.as_deref() == Some("stale_context");
                    summary.had_stale_context |= stale;
                    if item.status == "interrupted" {
                        summary.was_interrupted = true;
                    }
                    let own_action = outcome.batch_seq == seq && action_ids.iter()
                        .position(|id| id == &item.command_id)
                        .map(|index| action_ids.swap_remove(index))
                        .is_some();
                    let uncertain = item.has_uncertain_effects();
                    summary.uncertain_action |= own_action && uncertain;
                    // Keep legacy statusless success only for code-free receipts.
                    summary.ran_action |= own_action && !stale && !uncertain && if self.pending_receipt.is_some() {
                        receipt_succeeded
                    } else {
                        matches!(item.status.as_str(), "" | "succeeded" | "completed" | "ok")
                    };
                    summary.skipped_or_failed_action |= own_action
                        && (stale || matches!(item.status.as_str(), "skipped" | "failed"));
                    summary.results.push(item);
                }
            }
            // A batch can close on a partial response, a dropped waiter or timeout.
            // Only matching action results clear the outstanding IDs.
            summary.uncertain_action |= !action_ids.is_empty();
        }

        if self.handle.inner.abort_epoch() != self.abort_epoch {
            summary.was_interrupted = true;
            summary.model_signaled_finish = false;
        }
        // Interrupted summaries normally invite a fresh-frame retry. A partial
        // scroll has no safe replay distance, even if receipts are missing.
        if self.paced {
            anyhow::ensure!(!summary.was_interrupted, crate::named_app::InputBlocked);
            self.check_scroll_fence()?;
        }
        if let Some(plan) = &self.policy.local_input.dictation {
            if summary.emitted_commands == 1
                && receipt_succeeded
                && !summary.was_interrupted
                && !self.policy.local_input.revoked()
            {
                plan.confirm();
            }
            summary.model_signaled_finish &=
                !self.policy.dictation_pending() && summary.emitted_commands == 0;
            return Ok(summary);
        }
        // Only one clean, completed text command can arm the next turn.
        // A timeout, dropped waiter, extra command or preemption cannot.
        if receipt_succeeded
            && !self.policy.local_input.revoked()
            && summary.emitted_commands == 1
            && !summary.was_interrupted
            && !summary.model_signaled_finish
        {
            if let Some(target) = self.target {
                target.confirm_text(&self.policy.local_input, self.abort_epoch);
            }
        }
        Ok(summary)
    }
}

/// Commands that only wait or clean up, or that the client runs even when it skips the rest of a
/// batch for being based on an old screen.
fn is_passive(command: &CommandPayload) -> bool {
    matches!(
        command,
        CommandPayload::Release {}
            | CommandPayload::Inspect {}
            | CommandPayload::Sleep { .. }
            | CommandPayload::Wait { .. }
            | CommandPayload::Stop {}
            | CommandPayload::Hangup {}
            | CommandPayload::AnnotationsClear {}
            | CommandPayload::CanvasList {}
    )
}

/// Sanitize arbitrary UTF-8 note text into clean single-line `text1` entries
/// (`computer.ink` `text1` commands forbid raw `\r` / `\n` inside a single entry).
pub fn sanitize_ink_label_lines(text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for raw_line in text.lines() {
        let cleaned: String = raw_line
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect::<String>()
            .trim()
            .to_string();
        if !cleaned.is_empty() {
            lines.push(cleaned);
        }
    }
    lines
}

/// Build a plain note or an explicitly colored background, then the `text1` lines
/// matching the `Command.Ink` wire schema.
pub fn build_screen_note_ink_commands(
    at: Point,
    text: &str,
    bg_color: Option<&str>,
    text_color: Option<&str>,
    size: Option<f64>,
) -> Vec<CommandPayload> {
    let lines = sanitize_ink_label_lines(text);
    if lines.is_empty() {
        return Vec::new();
    }
    let step_y = (size.unwrap_or(13.0) * 1.85).round() as i32;
    let mut cmds = Vec::with_capacity(lines.len() + 1);
    let color = bg_color.map(str::trim).filter(|s| !s.is_empty());
    cmds.push(CommandPayload::Ink {
        tool: "bg".to_string(),
        gesture: Some(if color.is_some() { "on" } else { "off" }.to_string()),
        color: color.map(str::to_string),
        size: None,
        speed: None,
        points: Vec::new(),
        text: None,
    });
    for (idx, line) in lines.into_iter().enumerate() {
        let y = at.y.saturating_add((idx as i32) * step_y.max(20));
        cmds.push(CommandPayload::Ink {
            tool: "text1".to_string(),
            gesture: None,
            color: text_color
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            size,
            speed: None,
            points: vec![format!("{},{}", at.x, y)],
            text: Some(line),
        });
    }
    cmds
}

fn strip_live_text_prefix(s: &str) -> Option<&str> {
    if let Some(rest) = s.strip_prefix("text ") {
        Some(rest)
    } else if let Some(rest) = s.strip_prefix("computer.text ") {
        Some(rest)
    } else if let Some(rest) = s.strip_prefix("type ") {
        Some(rest)
    } else {
        None
    }
}

/// Compile a single `"og"` DSL line (or raw `CommandPayload` JSON line) into wire `CommandPayload`(s).
/// Supports all 33 `Command.Kind`s, all 11 `computer.ink` tools, all 10 `computer.ink` gestures,
/// compact forms (`move467,162`, `sleep250`, `scroll-360`), and ergonomic shorthands (`double_click`, `note X,Y:TEXT`).
pub fn compile_og_line(raw: &str, width: Option<u32>, height: Option<u32>) -> Result<Option<OgCompiledLine>> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('#')
        || trimmed.starts_with("//")
        || trimmed.starts_with("```")
    {
        return Ok(None);
    }

    // Raw JSON `CommandPayload` escape hatch (`{"type":"computer.move",...}`).
    if trimmed.starts_with('{') {
        let payload: CommandPayload = serde_json::from_str(trimmed)
            .map_err(|e| anyhow!("invalid JSON CommandPayload `{trimmed}`: {e}"))?;
        return Ok(Some(OgCompiledLine::Commands(vec![payload])));
    }

    // Compact no-space `move467,162` or `move+15,-20` or `move rel:15,-20`.
    for prefix in ["computer.move", "move"] {
        if let Some(after) = trimmed.strip_prefix(prefix) {
            let after_ws = after.trim_start();
            if !after_ws.is_empty()
                && (after_ws.as_bytes()[0].is_ascii_digit()
                    || after_ws.starts_with('-')
                    || after_ws.starts_with('+')
                    || after_ws.starts_with("rel:")
                    || after_ws.starts_with('('))
            {
                let (x, y) = parse_coord_axes(after_ws, width, height)?;
                return Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Move {
                    x,
                    y,
                }])));
            }
        }
    }

    // Compact no-space `sleep250` (`"Use sleep or sleepMILLISECONDS."`).
    for prefix in ["computer.sleep", "sleep"] {
        if let Some(after) = trimmed.strip_prefix(prefix) {
            if !after.is_empty() && after.as_bytes()[0].is_ascii_digit() {
                let cleaned = after.trim_end_matches("ms").trim();
                let ms: f64 = cleaned
                    .parse()
                    .map_err(|_| anyhow!("invalid sleep ms `{trimmed}`"))?;
                return Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Sleep {
                    ms: ms.max(0.0),
                }])));
            }
        }
    }

    // Compact no-space `scroll-360` or `scroll-360,0` or `scroll-360,0,5` (`"Use scrollDY or
    // scrollDY,DX or scrollDY,DX,SPEED with integer pixels; SPEED 1-10 paces delivery."`).
    for prefix in ["computer.scroll", "scroll"] {
        if let Some(after) = trimmed.strip_prefix(prefix) {
            if !after.is_empty()
                && (after.as_bytes()[0].is_ascii_digit()
                    || after.starts_with('-')
                    || after.starts_with('+'))
            {
                let (dy, dx, speed) = parse_compact_scroll_dy_dx(after)?;
                return Ok(Some(compile_scroll_ticks(dy, dx, speed)));
            }
        }
    }

    // Text / LiveTyping literal preserving interior spaces (`text ...`, NOT `text1 ...`!).
    if let Some(rest) = strip_live_text_prefix(trimmed) {
        return Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Text {
            text: unescape_text_arg(rest),
        }])));
    }

    let (head, rest) = match trimmed.find(char::is_whitespace) {
        Some(idx) => (&trimmed[..idx], trimmed[idx..].trim()),
        None => (trimmed, ""),
    };
    let op_lower = head.to_ascii_lowercase();
    let op = op_lower.strip_prefix("computer.").unwrap_or(&op_lower);

    match op {
        "finish" | "done" | "complete" => Ok(Some(OgCompiledLine::FinishSignal)),
        "stop" => Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Stop {}]))),
        "hangup" => Ok(Some(OgCompiledLine::Commands(vec![
            CommandPayload::Hangup {},
        ]))),
        "inspect" => Ok(Some(OgCompiledLine::Commands(vec![
            CommandPayload::Inspect {},
        ]))),
        "release" => Ok(Some(OgCompiledLine::Commands(vec![
            CommandPayload::Release {},
        ]))),
        "confirm.cancel" | "confirm_cancel" | "cancel_confirmation" => Ok(Some(
            OgCompiledLine::Commands(vec![CommandPayload::ConfirmCancel {}]),
        )),
        "annotations.clear" | "annotations_clear" | "clear_annotations" | "clear" => Ok(Some(
            OgCompiledLine::Commands(vec![CommandPayload::AnnotationsClear {}]),
        )),
        "canvas.list" | "canvas_list" => Ok(Some(OgCompiledLine::Commands(vec![
            CommandPayload::CanvasList {},
        ]))),
        "click" => {
            if !rest.is_empty() && rest.contains(',') {
                let mut parts = rest.split_whitespace();
                let coords = parts.next().unwrap_or("");
                let (x, y) = parse_coord_axes(coords, width, height)?;
                let button = normalize_button(parts.next().unwrap_or("left"));
                Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::Move { x, y },
                    CommandPayload::Click { button },
                ])))
            } else {
                let button = normalize_button(if rest.is_empty() { "left" } else { rest });
                Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Click {
                    button,
                }])))
            }
        }
        "double_click" | "dblclick" => {
            if !rest.is_empty() && rest.contains(',') {
                let mut parts = rest.split_whitespace();
                let (x, y) = parse_coord_axes(parts.next().unwrap_or(""), width, height)?;
                let button = normalize_button(parts.next().unwrap_or("left"));
                Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::Move { x, y },
                    CommandPayload::Click {
                        button: button.clone(),
                    },
                    CommandPayload::Click { button },
                ])))
            } else {
                let button = normalize_button(if rest.is_empty() { "left" } else { rest });
                Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::Click {
                        button: button.clone(),
                    },
                    CommandPayload::Click { button },
                ])))
            }
        }
        "right_click" => {
            if !rest.is_empty() && rest.contains(',') {
                let (x, y) = parse_coord_axes(rest, width, height)?;
                Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::Move { x, y },
                    CommandPayload::Click {
                        button: "right".to_string(),
                    },
                ])))
            } else {
                Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Click {
                    button: "right".to_string(),
                }])))
            }
        }
        "drag" => {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() >= 2 && tokens[0].contains(',') && tokens[1].contains(',') {
                let (x1, y1) = parse_coord_axes(tokens[0], width, height)?;
                let (x2, y2) = parse_coord_axes(tokens[1], width, height)?;
                let button = normalize_button(tokens.get(2).copied().unwrap_or("left"));
                Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::Move { x: x1, y: y1 },
                    CommandPayload::Drag { button },
                    CommandPayload::Move { x: x2, y: y2 },
                    CommandPayload::Release {},
                ])))
            } else if tokens.len() == 1 && tokens[0].contains(',') {
                let (x2, y2) = parse_coord_axes(tokens[0], width, height)?;
                Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::Move { x: x2, y: y2 },
                    CommandPayload::Drag {
                        button: "left".to_string(),
                    },
                ])))
            } else {
                let button = normalize_button(if rest.is_empty() { "left" } else { rest });
                Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Drag {
                    button,
                }])))
            }
        }
        "scroll" => {
            let (dy, dx, speed) = parse_scroll_args(rest)?;
            Ok(Some(compile_scroll_ticks(dy, dx, speed)))
        }
        "angle" => {
            let degrees: f64 = rest
                .parse()
                .map_err(|_| anyhow!("invalid angle degrees `{rest}`"))?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Angle {
                degrees,
            }])))
        }
        "press" | "key" => Ok(Some(OgCompiledLine::Commands(compile_press_sequence(
            rest,
        )?))),
        "hold" => Ok(Some(OgCompiledLine::Commands(vec![compile_hold(rest)?]))),
        "hotkey" => {
            if rest.is_empty() {
                bail!("hotkey requires a symbolic hotkey name");
            }
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::Hotkey {
                    name: rest.trim().to_ascii_lowercase(),
                },
            ])))
        }
        "sleep" => {
            if rest.is_empty() {
                return Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Sleep {
                    ms: 250.0,
                }])));
            }
            let cleaned = rest.trim_end_matches("ms").trim();
            let ms: f64 = cleaned
                .parse()
                .map_err(|_| anyhow!("invalid sleep ms `{rest}`"))?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Sleep {
                ms: ms.max(0.0),
            }])))
        }
        "wait" => {
            let timestamp: f64 = rest
                .parse()
                .map_err(|_| anyhow!("invalid wait timestamp `{rest}`"))?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Wait {
                timestamp,
            }])))
        }
        "confirm" => {
            // Supports `confirm cancel`, `confirm <ms> <X,Y> [action]`, AND `confirm <X,Y> [ms] [action]`!
            if rest.eq_ignore_ascii_case("cancel") {
                return Ok(Some(OgCompiledLine::Commands(vec![
                    CommandPayload::ConfirmCancel {},
                ])));
            }
            let mut parts = rest.splitn(3, char::is_whitespace);
            let first = parts.next().unwrap_or("");
            let second = parts.next();
            let third = parts.next();
            let (at, ms, action) = if first.contains(',') {
                let at = parse_point(first)?;
                let ms = second
                    .and_then(|s| s.trim_end_matches("ms").parse::<f64>().ok())
                    .unwrap_or(15_000.0);
                let action = third
                    .map(|s| unescape_text_arg(s.trim()))
                    .filter(|s| !s.is_empty());
                (at, ms, action)
            } else {
                let ms: f64 = first
                    .trim_end_matches("ms")
                    .parse()
                    .map_err(|_| anyhow!("confirm requires `confirm MS X,Y` or `confirm X,Y MS`"))?;
                let at = parse_point(second.unwrap_or(""))?;
                let action = third
                    .map(|s| unescape_text_arg(s.trim()))
                    .filter(|s| !s.is_empty());
                (at, ms, action)
            };
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::Confirm { at, ms, action },
            ])))
        }
        "box" => {
            let (from, to, style, drawing_id) = parse_two_point_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Box {
                from,
                to,
                style,
                drawing_id,
            }])))
        }
        "fill" => {
            let (from, to, style, drawing_id) = parse_two_point_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Fill {
                from,
                to,
                style,
                drawing_id,
            }])))
        }
        "line" => {
            let (from, to, style, drawing_id) = parse_two_point_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Line {
                from,
                to,
                style,
                drawing_id,
            }])))
        }
        "rect" => {
            let (from, to, radius, style, drawing_id) = parse_rounded_rect_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Rect {
                from,
                to,
                radius,
                style,
                drawing_id,
            }])))
        }
        "platter" => {
            let (from, to, radius, style, drawing_id) = parse_rounded_rect_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::Platter {
                    from,
                    to,
                    radius,
                    style,
                    drawing_id,
                },
            ])))
        }
        "circle" => {
            let (center, radius, style, drawing_id) = parse_circle_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::Circle {
                    center,
                    radius,
                    style,
                    drawing_id,
                },
            ])))
        }
        "arc" => {
            let (center, radius, start_degrees, end_degrees, style, drawing_id) =
                parse_arc_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Arc {
                center,
                radius,
                start_degrees,
                end_degrees,
                style,
                drawing_id,
            }])))
        }
        "polyline" => {
            let (points, style, drawing_id) = parse_polyline_shape(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::Polyline {
                    points,
                    style,
                    drawing_id,
                },
            ])))
        }
        "label" => {
            let (at, text, style, drawing_id) = parse_label_command(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![CommandPayload::Label {
                at,
                text,
                style,
                drawing_id,
            }])))
        }
        "canvas" => {
            let payload = parse_canvas_command(rest)?;
            Ok(Some(OgCompiledLine::Commands(vec![payload])))
        }
        // Only an explicit color enables a note background.
        "note" => {
            let cmds = parse_note_shorthand(rest)?;
            Ok(Some(OgCompiledLine::Commands(cmds)))
        }
        // Direct top-level `computer.ink` tools (`pen`..`pen7`, `bg`, `eraser`/`erase`, `selection`, `text1`)
        // AND prefixed `ink <tool> ...`!
        "pen" | "pen2" | "pen3" | "pen4" | "pen5" | "pen6" | "pen7" | "bg" | "eraser"
        | "erase" | "selection" | "text1" => {
            let canonical_tool = if op == "erase" { "eraser" } else { op };
            let cmds = parse_ink_tool_command(canonical_tool, rest)?;
            Ok(Some(OgCompiledLine::Commands(cmds)))
        }
        "ink" => {
            let (tool_tok, tool_rest) = match rest.find(char::is_whitespace) {
                Some(i) => (&rest[..i], rest[i..].trim()),
                None => (rest, ""),
            };
            let tool_low = tool_tok.to_ascii_lowercase();
            let canonical_tool = match tool_low.as_str() {
                "" => "pen",
                "erase" => "eraser",
                other => other,
            };
            let cmds = parse_ink_tool_command(canonical_tool, tool_rest)?;
            Ok(Some(OgCompiledLine::Commands(cmds)))
        }
        "task.activate" | "task_activate" | "activate" => {
            let task_id: u64 = rest.parse()?;
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::TaskActivate { task_id },
            ])))
        }
        "task.dismiss" | "task_dismiss" | "dismiss" => {
            let task_id: u64 = rest.parse()?;
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::TaskDismiss { task_id },
            ])))
        }
        "task.finish" | "task_finish" => {
            let task_id: u64 = rest.parse()?;
            Ok(Some(OgCompiledLine::Commands(vec![
                CommandPayload::TaskFinish { task_id },
            ])))
        }
        _ => bail!("unrecognized og command `{trimmed}`"),
    }
}

fn parse_ink_tool_command(tool: &str, rest: &str) -> Result<Vec<CommandPayload>> {
    match tool {
        "text1" => parse_ink_text1(rest),
        "bg" => Ok(vec![parse_ink_bg(rest)?]),
        "selection" => Ok(vec![parse_ink_selection(rest)?]),
        "pen" | "pen2" | "pen3" | "pen4" | "pen5" | "pen6" | "pen7" | "eraser" => {
            Ok(vec![parse_ink_stroke_tool(tool, rest)?])
        }
        other => {
            let points: Vec<String> = rest.split_whitespace().map(str::to_string).collect();
            Ok(vec![CommandPayload::Ink {
                tool: other.to_string(),
                gesture: None,
                color: None,
                size: None,
                speed: None,
                points,
                text: None,
            }])
        }
    }
}

/// `Use text1 [COLOR] [SIZE] X,Y:TEXT. Only text1 accepts text.` (or `text1 up` -> `lift`).
fn parse_ink_text1(rest: &str) -> Result<Vec<CommandPayload>> {
    let r = rest.trim();
    if r.eq_ignore_ascii_case("up") || r.eq_ignore_ascii_case("lift") {
        return Ok(vec![CommandPayload::Ink {
            tool: "text1".to_string(),
            gesture: Some("lift".to_string()),
            color: None,
            size: None,
            speed: None,
            points: Vec::new(),
            text: None,
        }]);
    }
    // Locate `X,Y:TEXT` (or fallback `X,Y TEXT`).
    let mut color: Option<String> = None;
    let mut size: Option<f64> = None;
    let (header, raw_text) = if let Some(colon_idx) = find_coord_colon_split(r) {
        (&r[..colon_idx], r[colon_idx + 1..].trim())
    } else {
        // Fallback: `text1 [COLOR] [SIZE] X,Y Some label text`
        let mut coord_end = None;
        let mut cursor = 0usize;
        for tok in r.split_whitespace() {
            let idx = r[cursor..].find(tok).unwrap_or(0) + cursor;
            cursor = idx + tok.len();
            if is_ink_point_token(tok) {
                coord_end = Some(cursor);
                break;
            }
        }
        let Some(end) = coord_end else {
            bail!("text1 requires `X,Y:TEXT`");
        };
        (&r[..end], r[end..].trim().trim_start_matches(':').trim())
    };

    let mut point_str: Option<String> = None;
    for tok in header.split_whitespace() {
        if is_ink_point_token(tok) && point_str.is_none() {
            let p = parse_point(tok)?;
            point_str = Some(format!("{},{}", p.x, p.y));
        } else if let Ok(sz) = tok.parse::<f64>() {
            if sz > 0.0 {
                size = Some(sz);
            }
        } else if is_color_token(tok) {
            color = Some(tok.to_string());
        }
    }
    let pt = point_str.ok_or_else(|| anyhow!("text1 missing `X,Y` starting coordinate"))?;
    let pt_parsed = parse_point(&pt)?;
    let unescaped = unescape_text_arg(raw_text);
    let lines = sanitize_ink_label_lines(&unescaped);
    if lines.is_empty() {
        bail!("text1 requires non-empty label text");
    }
    let step_y = (size.unwrap_or(13.0) * 1.85).round() as i32;
    let mut out = Vec::with_capacity(lines.len());
    for (idx, line) in lines.into_iter().enumerate() {
        let y = pt_parsed.y.saturating_add((idx as i32) * step_y.max(20));
        out.push(CommandPayload::Ink {
            tool: "text1".to_string(),
            gesture: None,
            color: color.clone(),
            size,
            speed: None,
            points: vec![format!("{},{}", pt_parsed.x, y)],
            text: Some(line),
        });
    }
    Ok(out)
}

/// `note [BG_COLOR] [SIZE] X,Y:TEXT` uses plain text unless given a background.
fn parse_note_shorthand(rest: &str) -> Result<Vec<CommandPayload>> {
    let r = rest.trim();
    let (header, raw_text) = if let Some(colon_idx) = find_coord_colon_split(r) {
        (&r[..colon_idx], r[colon_idx + 1..].trim())
    } else {
        let mut coord_end = None;
        let mut cursor = 0usize;
        for tok in r.split_whitespace() {
            let idx = r[cursor..].find(tok).unwrap_or(0) + cursor;
            cursor = idx + tok.len();
            if is_ink_point_token(tok) {
                coord_end = Some(cursor);
                break;
            }
        }
        let Some(end) = coord_end else {
            bail!("note requires `note [COLOR] X,Y:TEXT`");
        };
        (&r[..end], r[end..].trim())
    };

    let mut bg_color: Option<String> = None;
    let mut size: Option<f64> = None;
    let mut at: Option<Point> = None;
    for tok in header.split_whitespace() {
        if is_ink_point_token(tok) && at.is_none() {
            at = Some(parse_point(tok)?);
        } else if let Ok(sz) = tok.parse::<f64>() {
            if sz > 0.0 {
                size = Some(sz);
            }
        } else if is_color_token(tok) {
            bg_color = Some(tok.to_string());
        }
    }
    let at = at.ok_or_else(|| anyhow!("note missing `X,Y` coordinate"))?;
    let text = unescape_text_arg(raw_text);
    let cmds = build_screen_note_ink_commands(at, &text, bg_color.as_deref(), None, size);
    if cmds.is_empty() {
        bail!("note text must not be empty");
    }
    Ok(cmds)
}

/// `bg on [COLOR]`, `bg off`, `bg move [@SPEED] X,Y`, `bg down [COLOR] [SIZE] [X,Y ...]`, `bg up`.
fn parse_ink_bg(rest: &str) -> Result<CommandPayload> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let Some(&first) = tokens.first() else {
        return Ok(CommandPayload::Ink {
            tool: "bg".to_string(),
            gesture: Some("on".to_string()),
            color: None,
            size: None,
            speed: None,
            points: Vec::new(),
            text: None,
        });
    };
    match first.to_ascii_lowercase().as_str() {
        "on" => {
            let color = tokens.get(1).copied().filter(|s| is_color_token(s)).map(str::to_string);
            Ok(CommandPayload::Ink {
                tool: "bg".to_string(),
                gesture: Some("on".to_string()),
                color,
                size: None,
                speed: None,
                points: Vec::new(),
                text: None,
            })
        }
        "off" => Ok(CommandPayload::Ink {
            tool: "bg".to_string(),
            gesture: Some("off".to_string()),
            color: None,
            size: None,
            speed: None,
            points: Vec::new(),
            text: None,
        }),
        "up" | "lift" => Ok(CommandPayload::Ink {
            tool: "bg".to_string(),
            gesture: Some("lift".to_string()),
            color: None,
            size: None,
            speed: None,
            points: Vec::new(),
            text: None,
        }),
        "move" => {
            let mut speed = None;
            let mut points = Vec::new();
            for &tok in &tokens[1..] {
                if let Some(sp) = tok.strip_prefix('@') {
                    speed = Some(sp.parse::<f64>()?);
                } else if is_ink_point_token(tok) {
                    points.push(tok.to_string());
                }
            }
            Ok(CommandPayload::Ink {
                tool: "bg".to_string(),
                gesture: Some("move".to_string()),
                color: None,
                size: None,
                speed,
                points,
                text: None,
            })
        }
        "down" => {
            let mut color = None;
            let mut size = None;
            let mut speed = None;
            let mut points = Vec::new();
            for &tok in &tokens[1..] {
                if let Some(sp) = tok.strip_prefix('@') {
                    speed = Some(sp.parse::<f64>()?);
                } else if is_ink_point_token(tok) {
                    points.push(tok.to_string());
                } else if let Ok(sz) = tok.parse::<f64>() {
                    size = Some(sz);
                } else if is_color_token(tok) {
                    color = Some(tok.to_string());
                }
            }
            Ok(CommandPayload::Ink {
                tool: "bg".to_string(),
                gesture: Some("down".to_string()),
                color,
                size,
                speed,
                points,
                text: None,
            })
        }
        _ => {
            // Bare `bg blue` -> `bg on blue`
            let color = if is_color_token(first) {
                Some(first.to_string())
            } else {
                None
            };
            Ok(CommandPayload::Ink {
                tool: "bg".to_string(),
                gesture: Some("on".to_string()),
                color,
                size: None,
                speed: None,
                points: Vec::new(),
                text: None,
            })
        }
    }
}

/// `selection X1,Y1 X2,Y2 ...`, `selection up [X,Y]`, `selection copy`, `selection cut`, `selection paste [X,Y]`.
fn parse_ink_selection(rest: &str) -> Result<CommandPayload> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    if let Some(&first) = tokens.first() {
        match first.to_ascii_lowercase().as_str() {
            "copy" => {
                return Ok(CommandPayload::Ink {
                    tool: "selection".to_string(),
                    gesture: Some("copy".to_string()),
                    color: None,
                    size: None,
                    speed: None,
                    points: Vec::new(),
                    text: None,
                });
            }
            "cut" => {
                return Ok(CommandPayload::Ink {
                    tool: "selection".to_string(),
                    gesture: Some("cut".to_string()),
                    color: None,
                    size: None,
                    speed: None,
                    points: Vec::new(),
                    text: None,
                });
            }
            "paste" => {
                let points: Vec<String> = tokens[1..]
                    .iter()
                    .copied()
                    .filter(|t| is_ink_point_token(t))
                    .map(str::to_string)
                    .collect();
                return Ok(CommandPayload::Ink {
                    tool: "selection".to_string(),
                    gesture: Some("paste".to_string()),
                    color: None,
                    size: None,
                    speed: None,
                    points,
                    text: None,
                });
            }
            "up" | "lift" => {
                let points: Vec<String> = tokens[1..]
                    .iter()
                    .copied()
                    .filter(|t| is_ink_point_token(t))
                    .map(str::to_string)
                    .collect();
                return Ok(CommandPayload::Ink {
                    tool: "selection".to_string(),
                    gesture: Some("lift".to_string()),
                    color: None,
                    size: None,
                    speed: None,
                    points,
                    text: None,
                });
            }
            _ => {}
        }
    }
    let points: Vec<String> = tokens
        .into_iter()
        .filter(|t| is_ink_point_token(t))
        .map(str::to_string)
        .collect();
    Ok(CommandPayload::Ink {
        tool: "selection".to_string(),
        gesture: None,
        color: None,
        size: None,
        speed: None,
        points,
        text: None,
    })
}

/// `pen`..`pen7` & `eraser`: `<tool> [up | hold | stroke] [COLOR] [SIZE] [@SPEED] [X1,Y1 X2,Y2 ...]`.
fn parse_ink_stroke_tool(tool: &str, rest: &str) -> Result<CommandPayload> {
    let mut gesture: Option<String> = None;
    let mut color: Option<String> = None;
    let mut size: Option<f64> = None;
    let mut speed: Option<f64> = None;
    let mut points: Vec<String> = Vec::new();

    for tok in rest.split_whitespace() {
        let low = tok.to_ascii_lowercase();
        match low.as_str() {
            "up" | "lift" if points.is_empty() => {
                gesture = Some("lift".to_string());
            }
            "hold" if points.is_empty() => {
                gesture = Some("hold".to_string());
            }
            "stroke" if points.is_empty() => {
                gesture = Some("stroke".to_string());
            }
            _ => {
                if let Some(sp) = tok.strip_prefix('@') {
                    speed = Some(sp.parse::<f64>()?);
                } else if is_ink_point_token(tok) {
                    points.push(tok.to_string());
                } else if let Ok(sz) = tok.parse::<f64>() {
                    if sz > 0.0 {
                        size = Some(sz);
                    }
                } else if is_color_token(tok) && color.is_none() {
                    color = Some(tok.to_string());
                }
            }
        }
    }

    Ok(CommandPayload::Ink {
        tool: tool.to_string(),
        gesture,
        color,
        size,
        speed,
        points,
        text: None,
    })
}

fn find_coord_colon_split(s: &str) -> Option<usize> {
    // Look for `X,Y:` where `X,Y` immediately precedes `:`.
    for (idx, ch) in s.char_indices() {
        if ch == ':' {
            let before = s[..idx].trim_end();
            let last_tok = before.split_whitespace().last().unwrap_or("");
            if is_ink_point_token(last_tok) {
                return Some(idx);
            }
        }
    }
    None
}

fn is_ink_point_token(tok: &str) -> bool {
    let cleaned = tok.trim_matches(|c| c == '(' || c == ')');
    let Some((a, b)) = cleaned.split_once(',') else {
        return false;
    };
    !a.is_empty()
        && !b.is_empty()
        && !b.contains(',')
        && a.chars().all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.'))
        && b.chars().all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.'))
}

fn is_color_token(tok: &str) -> bool {
    if tok.starts_with('#') && (tok.len() == 4 || tok.len() == 7 || tok.len() == 9) {
        return tok[1..].chars().all(|c| c.is_ascii_hexdigit());
    }
    !tok.contains(':')
        && !tok.contains(',')
        && tok.chars().all(|c| c.is_ascii_alphabetic() || c == '_' || c == '-')
}

fn parse_point(token: &str) -> Result<Point> {
    let cleaned = token.trim().trim_matches(|c| c == '(' || c == ')');
    let (xs, ys) = cleaned
        .split_once(',')
        .ok_or_else(|| anyhow!("expected `X,Y` point, got `{token}`"))?;
    let x: i32 = xs.trim().parse()?;
    let y: i32 = ys.trim().parse()?;
    Ok(Point { x, y })
}

pub fn parse_coord_axes(
    token: &str,
    width: Option<u32>,
    height: Option<u32>,
) -> Result<(CoordinateAxis, CoordinateAxis)> {
    let cleaned = token.trim();
    if let Some(rel) = cleaned.strip_prefix("rel:") {
        let p = parse_point(rel)?;
        return Ok((CoordinateAxis::Relative(p.x), CoordinateAxis::Relative(p.y)));
    }
    let cleaned = cleaned.trim_matches(|c| c == '(' || c == ')');
    let (xs, ys) = cleaned
        .split_once(',')
        .ok_or_else(|| anyhow!("expected `X,Y` coordinates, got `{token}`"))?;
    let xs = xs.trim();
    let ys = ys.trim();
    let x = if let Some(r) = xs.strip_prefix("rel:") {
        CoordinateAxis::Relative(r.parse()?)
    } else if xs.starts_with('+') || xs.starts_with('-') {
        CoordinateAxis::Relative(xs.parse()?)
    } else {
        CoordinateAxis::Absolute(clamp_coord(xs.parse::<i32>()?, width))
    };
    let y = if let Some(r) = ys.strip_prefix("rel:") {
        CoordinateAxis::Relative(r.parse()?)
    } else if ys.starts_with('+') || ys.starts_with('-') {
        CoordinateAxis::Relative(ys.parse()?)
    } else {
        CoordinateAxis::Absolute(clamp_coord(ys.parse::<i32>()?, height))
    };
    Ok((x, y))
}

/// Clamp an absolute pixel coordinate to `0..=bound` when a frame bound is known.
/// Relative deltas pass through unchanged; `None` preserves prior behavior exactly.
fn clamp_coord(v: i32, bound: Option<u32>) -> i32 {
    match bound {
        Some(b) if b > 0 => v.clamp(0, b as i32),
        _ => v,
    }
}

fn normalize_button(s: &str) -> String {
    match s.trim().to_ascii_lowercase().as_str() {
        "right" | "secondary" => "right".to_string(),
        "middle" | "center" => "middle".to_string(),
        // "Back"/"forward" browser-navigation mouse buttons (XButton1/XButton2 on Windows,
        // button 8/9 on X11, "back"/"forward" aux buttons on macOS). Previously unrecognized
        // and silently coerced to "left" below.
        "button4" | "back" | "mouse4" | "x1" | "b4" => "button4".to_string(),
        "button5" | "forward" | "mouse5" | "x2" | "b5" => "button5".to_string(),
        _ => "left".to_string(),
    }
}

/// Minimum/maximum accepted scroll pace. Out-of-range input is clamped rather than rejected,
/// keeping the dimension bounded without turning a slightly-off model guess into a hard error.
const SCROLL_SPEED_MIN: u8 = 1;
const SCROLL_SPEED_MAX: u8 = 10;

fn parse_scroll_speed(token: &str) -> Result<u8> {
    let t = token.trim();
    let raw: u8 = t
        .parse()
        .map_err(|_| anyhow!("invalid scroll speed `{t}` (expected 1-10)"))?;
    Ok(raw.clamp(SCROLL_SPEED_MIN, SCROLL_SPEED_MAX))
}

/// Split `total` into `n` integer parts that sum back to exactly `total` (remainder on the
/// last part), so pacing a scroll across ticks never changes the net displacement.
fn split_magnitude(total: i32, n: i32) -> Vec<i32> {
    let n = n.max(1);
    let base = total / n;
    let rem = total - base * n;
    (0..n)
        .map(|i| if i == n - 1 { base + rem } else { base })
        .collect()
}

/// No speed: identical to pre-speed behavior, one instantaneous `Scroll`. With a speed (clamped
/// 1-10), split the same total `dy`/`dx` into `11 - speed` ticks (fast = few large ticks, slow =
/// many small ticks) paced `400 / speed` ms apart, so a higher speed delivers the same total
/// motion in less wall-clock time via fewer, larger steps.
fn compile_scroll_ticks(dy: i32, dx: i32, speed: Option<u8>) -> OgCompiledLine {
    let Some(speed) = speed else {
        return OgCompiledLine::Commands(vec![CommandPayload::Scroll { dy, dx }]);
    };
    let n = (SCROLL_SPEED_MAX + 1 - speed) as i32;
    // Speed 10 still needs the same observation and dispatch checks.
    let interval_ms = 400u64 / speed as u64;
    let dys = split_magnitude(dy, n);
    let dxs = split_magnitude(dx, n);
    let ticks = dys
        .into_iter()
        .zip(dxs)
        .map(|(dy, dx)| CommandPayload::Scroll { dy, dx })
        .collect();
    OgCompiledLine::PacedScroll {
        ticks,
        interval: Duration::from_millis(interval_ms),
    }
}

fn parse_compact_scroll_dy_dx(after: &str) -> Result<(i32, i32, Option<u8>)> {
    let r = after.trim();
    let parts: Vec<&str> = r.split(',').collect();
    match parts.as_slice() {
        [dy] => Ok((dy.trim().parse()?, 0, None)),
        [dy, dx] => Ok((dy.trim().parse()?, dx.trim().parse()?, None)),
        [dy, dx, speed] => Ok((
            dy.trim().parse()?,
            dx.trim().parse()?,
            Some(parse_scroll_speed(speed)?),
        )),
        _ => bail!("invalid compact scroll args `{after}`"),
    }
}

fn parse_scroll_args(rest: &str) -> Result<(i32, i32, Option<u8>)> {
    // Evidence-backed direction fix (Cash confirmed the real native Skydive
    // executor): saying "down" previously emitted negative dy, which
    // revealed content further UP the page -- the opposite of the intended
    // effect. The down/up keyword-to-sign mapping below is inverted so
    // "down" now emits the sign that actually reveals content below, and
    // "up" the sign that reveals content above. The raw numeric and
    // `dy=`/`dx=` wire forms below are untouched; this does not change
    // wire-schema meaning, only which sign the "down"/"up" words produce.
    let r = rest.trim();
    if r.is_empty() {
        return Ok((300, 0, None));
    }
    if r.contains("dy=") || r.contains("dx=") {
        let mut dy = 0i32;
        let mut dx = 0i32;
        let mut speed: Option<u8> = None;
        for part in r.split(|c: char| c.is_whitespace() || c == ',') {
            if let Some(v) = part.strip_prefix("dy=") {
                dy = v.parse()?;
            } else if let Some(v) = part.strip_prefix("dx=") {
                dx = v.parse()?;
            } else if let Some(v) = part.strip_prefix("speed=") {
                speed = Some(parse_scroll_speed(v)?);
            }
        }
        return Ok((dy, dx, speed));
    }
    if r.contains(',') {
        let parts: Vec<&str> = r.split(',').collect();
        anyhow::ensure!(
            parts.len() == 2 || parts.len() == 3,
            "invalid scroll args `{r}`"
        );
        let first: i32 = parts[0].trim().parse()?;
        let second: i32 = parts[1].trim().parse()?;
        let speed = parts
            .get(2)
            .map(|s| parse_scroll_speed(s))
            .transpose()?;
        return Ok((second, first, speed));
    }
    let parts: Vec<&str> = r.split_whitespace().collect();
    if parts.len() == 2 {
        match parts[0].to_ascii_lowercase().as_str() {
            "down" => return Ok((parts[1].parse::<i32>()?.abs(), 0, None)),
            "up" => return Ok((-parts[1].parse::<i32>()?.abs(), 0, None)),
            "left" => return Ok((0, -parts[1].parse::<i32>()?.abs(), None)),
            "right" => return Ok((0, parts[1].parse::<i32>()?.abs(), None)),
            _ => {
                let dy: i32 = parts[0].parse()?;
                let dx: i32 = parts[1].parse()?;
                return Ok((dy, dx, None));
            }
        }
    }
    match r.to_ascii_lowercase().as_str() {
        "down" => Ok((360, 0, None)),
        "up" => Ok((-360, 0, None)),
        "left" => Ok((0, -360, None)),
        "right" => Ok((0, 360, None)),
        _ => Ok((r.parse()?, 0, None)),
    }
}

fn normalize_key_or_char(raw: &str) -> (Option<String>, Option<String>) {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    let mapped = match lower.as_str() {
        "return" | "enter" => Some("return"),
        "tab" => Some("tab"),
        "esc" | "escape" => Some("escape"),
        "space" | "spacebar" => Some("space"),
        "backspace" | "delete" => Some("delete"),
        "forward_delete" | "forwarddelete" | "del" => Some("forward_delete"),
        "up" | "arrowup" | "up_arrow" => Some("up"),
        "down" | "arrowdown" | "down_arrow" => Some("down"),
        "left" | "arrowleft" | "left_arrow" => Some("left"),
        "right" | "arrowright" | "right_arrow" => Some("right"),
        "home" => Some("home"),
        "end" => Some("end"),
        "pageup" | "page_up" => Some("page_up"),
        "pagedown" | "page_down" => Some("page_down"),
        "help" => Some("help"),
        "cmd" | "command" | "meta" | "super" => Some("command"),
        "shift" => Some("shift"),
        "alt" | "opt" | "option" => Some("option"),
        "ctrl" | "control" => Some("control"),
        "f1" => Some("f1"),
        "f2" => Some("f2"),
        "f3" => Some("f3"),
        "f4" => Some("f4"),
        "f5" => Some("f5"),
        "f6" => Some("f6"),
        "f7" => Some("f7"),
        "f8" => Some("f8"),
        "f9" => Some("f9"),
        "f10" => Some("f10"),
        "f11" => Some("f11"),
        "f12" => Some("f12"),
        "f13" => Some("f13"),
        "f14" => Some("f14"),
        "f15" => Some("f15"),
        "f16" => Some("f16"),
        "f17" => Some("f17"),
        "f18" => Some("f18"),
        "f19" => Some("f19"),
        "f20" => Some("f20"),
        _ => None,
    };
    if let Some(k) = mapped {
        (Some(k.to_string()), None)
    } else if trimmed.chars().count() == 1 {
        (None, Some(trimmed.to_string()))
    } else {
        (Some(lower), None)
    }
}

fn compile_press_sequence(rest: &str) -> Result<Vec<CommandPayload>> {
    let r = rest.trim();
    if r.is_empty() {
        bail!("press requires a key or shortcut");
    }
    if r.contains('+') && r.len() > 1 {
        let parts: Vec<&str> = r
            .split('+')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if parts.len() >= 2 {
            let mut seq = Vec::with_capacity(parts.len() + 1);
            for &mod_part in &parts[..parts.len() - 1] {
                let (key, character) = normalize_key_or_char(mod_part);
                seq.push(CommandPayload::Hold { key, character });
            }
            let (key, character) = normalize_key_or_char(parts[parts.len() - 1]);
            seq.push(CommandPayload::Press { key, character });
            seq.push(CommandPayload::Release {});
            return Ok(seq);
        }
    }
    let (key, character) = normalize_key_or_char(r);
    Ok(vec![CommandPayload::Press { key, character }])
}

fn compile_hold(rest: &str) -> Result<CommandPayload> {
    let r = rest.trim();
    if r.is_empty() {
        bail!("hold requires key, character, or button");
    }
    let lower = r.to_ascii_lowercase();
    // SAFETY DEFAULT (flipped from the prior round): a bare direction/arrow word (`left`,
    // `right`, `middle`, `up`, `down`, ...) under `hold` resolves to the KEYBOARD key by
    // default. This is overwhelmingly the common case (games, navigation) and the dangerous
    // one to get wrong -- the reported bug was the model saying `hold Right` meaning the
    // Right ARROW key and getting a mouse right-button hold/drag instead (stray right-clicks
    // mid-game, e.g. during Snake). Mouse-button hold/drag is now the RARE case and requires
    // an explicit, unambiguous `button:<name>` (or `mouse:<name>`) prefix.
    if let Some(btn) = lower
        .strip_prefix("button:")
        .or_else(|| lower.strip_prefix("mouse:"))
    {
        if btn.is_empty() {
            bail!("hold button: requires a mouse button name");
        }
        return Ok(CommandPayload::Drag {
            button: normalize_button(btn),
        });
    }
    // `key:<name>` is still accepted as an explicit (now redundant, but harmless) alias for
    // the keyboard-hold default below, kept for anyone who already adopted it.
    if let Some(k) = lower.strip_prefix("key:") {
        if k.is_empty() {
            bail!("hold key: requires a key name or character");
        }
        let raw = r[r.len() - k.len()..].trim();
        let (key, character) = normalize_key_or_char(raw);
        return Ok(CommandPayload::Hold { key, character });
    }
    // Default: everything else -- including `left`/`right`/`middle`/`up`/`down` and modifier
    // names like `command`/`shift` -- is a KEYBOARD hold. On the wire, `computer.hold` only
    // decodes keyboard `key`/`character`; mouse button press-and-hold is `computer.drag`
    // (`{"type":"computer.drag","button":"left"}`) and must now be requested explicitly via
    // `hold button:left` / `hold mouse:left`.
    let (key, character) = normalize_key_or_char(r);
    Ok(CommandPayload::Hold { key, character })
}

/// Parse trailing `[COLOR] [fill COLOR] [stroke COLOR] [tint COLOR] [width N] [radius N] [style STYLE] [id NAME]` modifiers.
fn parse_shape_modifiers(
    tokens: &[&str],
) -> (Option<DrawStyle>, Option<f64>, Option<String>) {
    let mut style = DrawStyle::default();
    let mut has_style = false;
    let mut radius: Option<f64> = None;
    let mut drawing_id: Option<String> = None;

    let mut i = 0usize;
    while i < tokens.len() {
        let tok = tokens[i];
        let low = tok.to_ascii_lowercase();
        match low.as_str() {
            "fill" | "tint" if i + 1 < tokens.len() => {
                style.fill = Some(tokens[i + 1].to_string());
                has_style = true;
                i += 2;
                continue;
            }
            "stroke" if i + 1 < tokens.len() => {
                style.stroke = Some(tokens[i + 1].to_string());
                has_style = true;
                i += 2;
                continue;
            }
            "color" if i + 1 < tokens.len() => {
                style.text_color = Some(tokens[i + 1].to_string());
                has_style = true;
                i += 2;
                continue;
            }
            "width" if i + 1 < tokens.len() => {
                if let Ok(w) = tokens[i + 1].parse::<f64>() {
                    style.line_width = Some(w);
                    has_style = true;
                }
                i += 2;
                continue;
            }
            "radius" if i + 1 < tokens.len() => {
                if let Ok(r) = tokens[i + 1].parse::<f64>() {
                    radius = Some(r);
                }
                i += 2;
                continue;
            }
            "style" if i + 1 < tokens.len() => {
                style.text_style = Some(tokens[i + 1].to_string());
                has_style = true;
                i += 2;
                continue;
            }
            "size" if i + 1 < tokens.len() => {
                if let Ok(sz) = tokens[i + 1].parse::<f64>() {
                    style.font_size = Some(sz);
                    has_style = true;
                }
                i += 2;
                continue;
            }
            "id" if i + 1 < tokens.len() => {
                drawing_id = Some(tokens[i + 1].to_string());
                i += 2;
                continue;
            }
            _ => {
                if let Ok(num) = tok.parse::<f64>() {
                    if radius.is_none() {
                        radius = Some(num);
                    }
                } else if is_color_token(tok) && style.stroke.is_none() && style.text_color.is_none() {
                    style.stroke = Some(tok.to_string());
                    has_style = true;
                } else if drawing_id.is_none() {
                    drawing_id = Some(tok.to_string());
                }
                i += 1;
            }
        }
    }

    (if has_style { Some(style) } else { None }, radius, drawing_id)
}

/// Supports BOTH `X1,Y1,X2,Y2 ...` (OpenAI 4-tuple) AND `X1,Y1 X2,Y2 ...`.
fn split_two_points<'a>(tokens: &'a [&'a str]) -> Result<(Point, Point, &'a [&'a str])> {
    let Some(&first) = tokens.first() else {
        bail!("shape requires coordinates");
    };
    let parts: Vec<&str> = first.split(',').collect();
    if parts.len() == 4 {
        let from = Point {
            x: parts[0].trim().parse()?,
            y: parts[1].trim().parse()?,
        };
        let to = Point {
            x: parts[2].trim().parse()?,
            y: parts[3].trim().parse()?,
        };
        return Ok((from, to, &tokens[1..]));
    }
    if tokens.len() < 2 {
        bail!("shape requires `X1,Y1,X2,Y2` or `X1,Y1 X2,Y2`");
    }
    let from = parse_point(tokens[0])?;
    let to = parse_point(tokens[1])?;
    Ok((from, to, &tokens[2..]))
}

fn parse_two_point_shape(
    rest: &str,
) -> Result<(Point, Point, Option<DrawStyle>, Option<String>)> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let (from, to, rem) = split_two_points(&tokens)?;
    let (style, _radius, drawing_id) = parse_shape_modifiers(rem);
    Ok((from, to, style, drawing_id))
}

fn parse_rounded_rect_shape(
    rest: &str,
) -> Result<(Point, Point, Option<f64>, Option<DrawStyle>, Option<String>)> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let (from, to, rem) = split_two_points(&tokens)?;
    let (style, radius, drawing_id) = parse_shape_modifiers(rem);
    Ok((from, to, radius, style, drawing_id))
}

/// Supports BOTH `circle CX,CY,R ...` AND `circle CX,CY R ...`.
fn parse_circle_shape(
    rest: &str,
) -> Result<(Point, i32, Option<DrawStyle>, Option<String>)> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let Some(&first) = tokens.first() else {
        bail!("circle requires `CX,CY,R` or `CX,CY R`");
    };
    let parts: Vec<&str> = first.split(',').collect();
    let (center, radius, rem) = if parts.len() == 3 {
        let c = Point {
            x: parts[0].trim().parse()?,
            y: parts[1].trim().parse()?,
        };
        let r: i32 = parts[2].trim().parse()?;
        (c, r, &tokens[1..])
    } else {
        if tokens.len() < 2 {
            bail!("circle requires `CX,CY,R` or `CX,CY R`");
        }
        let c = parse_point(tokens[0])?;
        let r: i32 = tokens[1].parse()?;
        (c, r, &tokens[2..])
    };
    let (style, _rad, drawing_id) = parse_shape_modifiers(rem);
    Ok((center, radius, style, drawing_id))
}

/// Supports BOTH `arc CX,CY,R,START,END ...` AND `arc CX,CY R START END ...`.
fn parse_arc_shape(
    rest: &str,
) -> Result<(Point, i32, i32, i32, Option<DrawStyle>, Option<String>)> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let Some(&first) = tokens.first() else {
        bail!("arc requires `CX,CY,R,START,END` or `CX,CY R START END`");
    };
    let parts: Vec<&str> = first.split(',').collect();
    let (center, radius, start_degrees, end_degrees, rem) = if parts.len() == 5 {
        let c = Point {
            x: parts[0].trim().parse()?,
            y: parts[1].trim().parse()?,
        };
        let r: i32 = parts[2].trim().parse()?;
        let s: i32 = parts[3].trim().parse()?;
        let e: i32 = parts[4].trim().parse()?;
        (c, r, s, e, &tokens[1..])
    } else {
        if tokens.len() < 4 {
            bail!("arc requires `CX,CY,R,START,END` or `CX,CY R START END`");
        }
        let c = parse_point(tokens[0])?;
        let r: i32 = tokens[1].parse()?;
        let s: i32 = tokens[2].parse()?;
        let e: i32 = tokens[3].parse()?;
        (c, r, s, e, &tokens[4..])
    };
    let (style, _rad, drawing_id) = parse_shape_modifiers(rem);
    Ok((center, radius, start_degrees, end_degrees, style, drawing_id))
}

fn parse_polyline_shape(
    rest: &str,
) -> Result<(Vec<Point>, Option<DrawStyle>, Option<String>)> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let mut points = Vec::new();
    let mut idx = 0usize;
    while idx < tokens.len() && is_ink_point_token(tokens[idx]) {
        points.push(parse_point(tokens[idx])?);
        idx += 1;
    }
    if points.len() < 2 {
        bail!("polyline requires >= 2 points");
    }
    let (style, _rad, drawing_id) = parse_shape_modifiers(&tokens[idx..]);
    Ok((points, style, drawing_id))
}

/// Supports `label X,Y [COLOR] [style STYLE | size N] [id NAME] : TEXT` AND `label X,Y TEXT`.
fn parse_label_command(
    rest: &str,
) -> Result<(Point, String, Option<DrawStyle>, Option<String>)> {
    let r = rest.trim();
    if let Some((before_colon, after_colon)) = r.split_once(':') {
        let b_tokens: Vec<&str> = before_colon.split_whitespace().collect();
        if let Some(&first) = b_tokens.first() {
            if is_ink_point_token(first) {
                let at = parse_point(first)?;
                let (mut style, _rad, drawing_id) = parse_shape_modifiers(&b_tokens[1..]);
                if let Some(st) = &mut style {
                    if st.text_color.is_none() && st.stroke.is_some() {
                        st.text_color = st.stroke.take();
                    }
                }
                let text = unescape_text_arg(after_colon.trim());
                return Ok((at, text, style, drawing_id));
            }
        }
    }
    let mut parts = r.splitn(2, char::is_whitespace);
    let at = parse_point(parts.next().unwrap_or(""))?;
    let text = unescape_text_arg(parts.next().unwrap_or("").trim());
    Ok((at, text, None, None))
}

/// Supports `canvas <canvas_id> <open|close|clear|focus> [origin X,Y] [size W,H] [title]`.
fn parse_canvas_command(rest: &str) -> Result<CommandPayload> {
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let canvas_id = tokens.first().copied().unwrap_or("default").to_string();
    let action = tokens.get(1).copied().unwrap_or("open").to_string();
    let mut origin: Option<Point> = None;
    let mut size: Option<Point> = None;
    let mut title_parts: Vec<&str> = Vec::new();

    let mut i = 2usize;
    while i < tokens.len() {
        match tokens[i].to_ascii_lowercase().as_str() {
            "origin" if i + 1 < tokens.len() && is_ink_point_token(tokens[i + 1]) => {
                origin = Some(parse_point(tokens[i + 1])?);
                i += 2;
            }
            "size" if i + 1 < tokens.len() && is_ink_point_token(tokens[i + 1]) => {
                size = Some(parse_point(tokens[i + 1])?);
                i += 2;
            }
            _ => {
                title_parts.push(tokens[i]);
                i += 1;
            }
        }
    }
    let title = if title_parts.is_empty() {
        None
    } else {
        Some(unescape_text_arg(&title_parts.join(" ")))
    };

    Ok(CommandPayload::Canvas {
        canvas_id,
        action,
        title,
        origin,
        size,
    })
}

fn unescape_text_arg(s: &str) -> String {
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        if let Ok(decoded) = serde_json::from_str::<String>(s) {
            return decoded;
        }
    }
    s.to_string()
}
