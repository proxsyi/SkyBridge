//! Same-host input guard for the bundled local Mac helper. Only the task
//! supplies permission; an OS query supplies frontmost identity.
use crate::events::CommandPayload;
use futures_util::future::{BoxFuture, FutureExt, Shared};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A fresh (localized application name, bundle ID), or no reliable identity.
pub type Frontmost = fn() -> Option<(String, String)>;

#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("Named app input blocked.")]
pub struct InputBlocked;

#[derive(Debug, thiserror::Error)]
#[error("Return requires user input")]
pub struct ManualReturn;

#[derive(Default)]
pub(crate) struct LocalInput {
    pub(crate) dictation: Option<Dictation>,
    drafted: AtomicBool,
    address_hint: AtomicBool,
    submitted: AtomicBool,
    revoked: AtomicBool,
    // Serialize acceptance of the first sample with physical-input fences.
    observed: std::sync::Mutex<Option<Observation>>,
    // One receipt, consumed when the next turn binds, never on text reservation.
    confirmed: std::sync::Mutex<Option<(u64, String)>>,
}

// A reservation is never refunded, even if the stream disappears before a
// receipt. Only the owner of the exact wire command can advance the cursor.
struct Progress {
    remaining: usize,
    reserved: bool,
    edited: bool,
}

pub(crate) struct Dictation {
    key: &'static str,
    body: String,
    progress: std::sync::Mutex<Progress>,
}

impl Dictation {
    // Permission ceiling from a single original instruction. Never parse a
    // planner prompt, a correction, or more than one speech result here.
    fn parse(goal: &str) -> Option<Self> {
        let lower = goal.trim().to_ascii_lowercase();
        let (prefix, _) = lower.split_once(" type ")?;
        let words: Vec<_> = prefix
            .split_whitespace()
            .map(|s| s.trim_end_matches(','))
            .collect();
        let words = words.strip_prefix(&["please"]).unwrap_or(words.as_slice());
        let ["in", "hermes", "move" | "go", direction, count, "line" | "lines", join @ ..] = words
        else {
            return None;
        };
        let key = match *direction {
            "down" => "down",
            "up" => "up",
            _ => return None,
        };
        let remaining = crate::guardian::number(count).unwrap_or(0);
        let tail = &goal.trim()[prefix.len() + " type ".len()..];
        let folded = tail.to_ascii_lowercase();
        let sentence = folded.trim_end_matches(['.', '!']);
        let end = [
            " but do not send",
            " and do not send",
            " do not send",
            " but don't send",
            " and don't send",
            " don't send",
        ]
        .iter()
        .find_map(|&suffix| sentence.strip_suffix(suffix).map(str::len));
        let raw = end
            .map_or(tail, |end| {
                tail[..end].strip_suffix(',').unwrap_or(&tail[..end])
            })
            .trim();
        let body = raw
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .or_else(|| raw.strip_prefix('“').and_then(|s| s.strip_suffix('”')))
            .or_else(|| end.map(|_| raw));
        // Ambiguous variants stay restricted rather than falling through to
        // ordinary free-form typing. Quoting preserves literal punctuation.
        let body = body.filter(|s| {
            !s.trim().is_empty() && !s.contains(['"', '“', '”']) && !s.chars().any(is_control)
        });
        let valid = !goal.chars().any(is_control)
            && matches!(join, ["then"] | ["and"] | ["and", "then"])
            && (1..=10).contains(&remaining)
            && body.is_some();
        Some(Self {
            key,
            body: body.unwrap_or_default().to_owned(),
            progress: std::sync::Mutex::new(Progress {
                remaining,
                reserved: !valid,
                edited: false,
            }),
        })
    }

    pub(crate) fn hint(&self) -> &'static str {
        let state = self.progress.lock().unwrap();
        if state.reserved {
            "Stop: dictation is ambiguous or unconfirmed."
        } else if state.edited {
            "Verify the unsent draft. Only finish is allowed."
        } else if state.remaining == 0 {
            "Navigation confirmed. Only type the exact requested body once using text. Never submit."
        } else if self.key == "down" {
            "Only emit one press down this turn. Wait for confirmation before continuing."
        } else {
            "Only emit one press up this turn. Wait for confirmation before continuing."
        }
    }

    pub(crate) fn complete(&self) -> bool {
        self.progress.lock().unwrap().edited
    }

    fn reserve(&self, payloads: &[CommandPayload], fresh: bool) -> bool {
        let mut state = self.progress.lock().unwrap();
        if state.reserved || state.edited {
            return false;
        }
        state.reserved = match payloads {
            [CommandPayload::Press {
                key: Some(key),
                character: None,
            }] => state.remaining > 0 && key == self.key,
            [CommandPayload::Text { text }] => fresh && state.remaining == 0 && text == &self.body,
            _ => false,
        };
        state.reserved
    }

    pub(crate) fn confirm(&self) {
        let mut state = self.progress.lock().unwrap();
        if state.remaining == 0 {
            state.edited = true;
        } else {
            state.remaining -= 1;
        }
        state.reserved = false;
    }
}

impl LocalInput {
    pub(crate) fn for_goal(goal: &str) -> Self {
        Self {
            dictation: Dictation::parse(goal),
            ..Self::default()
        }
    }

    pub(crate) fn physical_input(&self, handle: &crate::SessionHandle) -> i64 {
        let observed = self.observed.lock().unwrap();
        let fence = handle.mark_nack_fence();
        if observed.is_some()
            || self.drafted.load(Ordering::Acquire)
            || self.submitted.load(Ordering::Acquire)
        {
            self.revoke();
        }
        fence
    }

    pub(crate) fn accept_observation(&self, handle: &crate::SessionHandle, capture: i64) -> bool {
        let mut observed = self.observed.lock().unwrap();
        if capture < handle.min_fresh_ntp_ms() {
            return false;
        }
        *observed = Some(Observation {
            capture,
            input_epoch: handle.inner.input_epoch(),
            abort_epoch: handle.inner.abort_epoch(),
        });
        true
    }

    pub(crate) fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
    }

    pub(crate) fn revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
enum Submission {
    Blocked,
    Existing,
    Message(String),
}

#[derive(Clone)]
struct AppDestination {
    name: String,
    focus_only: bool,
}

/// A proposal, not an input permission. Uncertain results must return an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DraftIntent {
    NonDraft,
    Draft,
    Submit,
}

/// Only facts from the original task; no planner text, receipts or mutable permissions.
#[derive(Clone, Copy)]
pub struct DraftInput<'a> {
    pub goal: &'a str,
    pub explicit_submission: bool,
    pub guarded: bool,
}

/// Implementations must not block the runtime. Return Err on uncertainty.
#[async_trait::async_trait]
pub trait DraftClassifier: Send + Sync {
    async fn classify(&self, input: DraftInput<'_>) -> Result<DraftIntent, InputBlocked>;
}

pub struct DraftRules;

impl DraftRules {
    // A coordinate or shortcut cannot establish which control it activates.
    // Prefer withholding ambiguous activations over guessing the intended one.
    fn prohibits_activation(goal: &str) -> bool {
        let lower = goal.to_ascii_lowercase().replace(['\'', '’'], "");
        let mut negative = false;
        for word in lower.split(|c: char| !c.is_alphanumeric()) {
            match word {
                "not" | "never" | "dont" | "no" | "without" | "avoid" => negative = true,
                "click" | "clicking" | "press" | "pressing" | "tap" | "tapping" | "hit"
                | "hitting" | "shortcut" | "shortcuts" => {
                    if negative {
                        return true;
                    }
                }
                "" | "the" | "any" | "ever" | "use" | "using" | "double" | "keyboard" => {}
                _ => negative = false,
            }
        }
        false
    }

    fn interpret(input: DraftInput<'_>) -> DraftIntent {
        if input.explicit_submission {
            DraftIntent::Submit
        } else if input.guarded || concerns_draft(input.goal) {
            DraftIntent::Draft
        } else {
            DraftIntent::NonDraft
        }
    }
}

#[async_trait::async_trait]
impl DraftClassifier for DraftRules {
    async fn classify(&self, input: DraftInput<'_>) -> Result<DraftIntent, InputBlocked> {
        Ok(Self::interpret(input))
    }
}

/// A method correction may replace the run while classification is pending.
/// Share the same future (including failure) rather than retrying on resume.
pub type LocalTask = Shared<BoxFuture<'static, Result<LocalRequest, InputBlocked>>>;

pub fn classify_task(
    goal: String,
    frontmost: Frontmost,
    classifier: Arc<dyn DraftClassifier>,
) -> LocalTask {
    async move {
        let mut request = LocalRequest::new(&goal, frontmost);
        let input = request.input(&goal);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let intent = tokio::time::timeout_at(deadline, classifier.classify(input))
            .await
            .map_err(|_| InputBlocked)??;
        // Neither an invented send nor a downgrade that frees exact-body typing is safe.
        if tokio::time::Instant::now() >= deadline
            || (intent == DraftIntent::Submit) != input.explicit_submission
        {
            return Err(InputBlocked);
        }
        request.classified_draft = intent == DraftIntent::Draft;
        request.draft_request |= intent != DraftIntent::NonDraft;
        Ok(request)
    }
    .boxed()
    .shared()
}

#[derive(Clone)]
pub struct LocalRequest {
    frontmost: Frontmost,
    app: Option<AppDestination>,
    submission: Submission,
    draft_request: bool,
    classified_draft: bool,
    activation_prohibited: bool,
}

impl LocalRequest {
    pub(crate) fn from_rules(goal: &str, frontmost: Frontmost) -> Self {
        let mut request = Self::new(goal, frontmost);
        let intent = DraftRules::interpret(request.input(goal));
        request.classified_draft = intent == DraftIntent::Draft;
        request.draft_request |= intent != DraftIntent::NonDraft;
        request
    }

    fn new(goal: &str, frontmost: Frontmost) -> Self {
        Self {
            frontmost,
            app: parse_app_destination(&normalize_words(goal)),
            submission: submission(goal),
            draft_request: requires_draft_guard(goal),
            classified_draft: false,
            activation_prohibited: DraftRules::prohibits_activation(goal),
        }
    }

    fn input<'a>(&self, goal: &'a str) -> DraftInput<'a> {
        DraftInput {
            goal,
            explicit_submission: !matches!(self.submission, Submission::Blocked),
            guarded: self.draft_request,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Observation {
    capture: i64,
    input_epoch: u64,
    abort_epoch: u64,
}

/// Read-only evidence for a paced line. Never reserve another task action on a tick.
pub(crate) struct ScrollFence {
    observation: Observation,
    input: Arc<LocalInput>,
    observer: Frontmost,
    identity: (String, String),
}

impl ScrollFence {
    pub(crate) fn current(&self, session: &crate::webrtc_peer::SessionInner) -> bool {
        (self.observer)().as_ref() == Some(&self.identity)
            && *self.input.observed.lock().unwrap() == Some(self.observation)
            && self.observation.capture >= session.frames.min_fresh_ntp_ms()
            && self.observation.input_epoch == session.input_epoch()
            && self.observation.abort_epoch == session.abort_epoch()
            && !self.input.revoked()
    }
}

/// Only the interpretation survives turns. Rebind evidence on every picture.
pub(crate) struct Target {
    request: LocalRequest,
    confirmed: bool,
    needs_observation: bool,
    fresh_after_execution: bool,
}

impl Target {
    pub(crate) fn bind(
        request: &LocalRequest,
        input: &LocalInput,
        epoch: u64,
        fresh_after_execution: bool,
    ) -> Self {
        let receipt = input.confirmed.lock().unwrap().take();
        let confirmed = fresh_after_execution
            && matches!((&request.submission, receipt),
                (Submission::Message(body), Some((prior, text))) if prior == epoch && body == &text
            );
        Self {
            request: request.clone(),
            confirmed,
            needs_observation: false,
            fresh_after_execution,
        }
    }

    pub(crate) fn scroll_fence(&self, input: &Arc<LocalInput>, capture: i64) -> Option<ScrollFence> {
        let observation = (*input.observed.lock().unwrap())?;
        if observation.capture != capture || capture <= 0 || input.revoked() {
            return None;
        }
        let identity = (self.request.frontmost)()?;
        let name = identity.0.to_lowercase();
        if name.trim().is_empty() || !bundle_is_plausible(&name, &identity.1)
            || self.request.app.as_ref().is_some_and(|app| app.focus_only || app.name != name)
        {
            return None;
        }
        Some(ScrollFence {
            observation,
            input: Arc::clone(input),
            observer: self.request.frontmost,
            identity,
        })
    }

    pub(crate) fn dictation_focus(&self) -> bool {
        matches!((self.request.frontmost)(), Some((name, bundle))
            if name.eq_ignore_ascii_case("hermes") && bundle_is_plausible("hermes", &bundle))
    }

    pub(crate) fn submitting(&self) -> bool {
        !matches!(self.request.submission, Submission::Blocked)
    }

    pub(crate) fn confirm_text(&self, input: &LocalInput, epoch: u64) {
        if let Submission::Message(body) = &self.request.submission {
            *input.confirmed.lock().unwrap() = Some((epoch, body.clone()));
        }
    }

    pub(crate) fn manual_return(&self, payloads: &[CommandPayload], input: &LocalInput) -> bool {
        is_bare_return(payloads) && self.fresh_after_execution
            && !self.request.draft_request && !self.request.activation_prohibited
            && !self.submitting() && input.dictation.is_none() && !input.revoked()
            && input.address_hint.load(Ordering::Acquire)
    }

    pub(crate) fn needs_free_input(payloads: &[CommandPayload]) -> bool {
        is_bare_return(payloads) || matches!(payloads, [CommandPayload::Text { .. }])
    }

    /// Run before wire registration, once per compiled line. Unlike the
    /// observation fence, draft state survives every turn of this task.
    pub(crate) fn admit(&mut self, payloads: &[CommandPayload], input: &LocalInput) -> bool {
        if self.request.activation_prohibited
            && is_sensitive(payloads)
            && !matches!(payloads, [CommandPayload::Text { .. }])
        {
            return false;
        }
        if let Some(plan) = &input.dictation {
            return self.request.classified_draft
                && !self.request.app.as_ref().is_some_and(|app| app.focus_only || app.name != "hermes")
                && !self.submitting()
                && !input.revoked()
                && !input.submitted.load(Ordering::Acquire)
                && self.dictation_focus()
                && plan.reserve(payloads, self.fresh_after_execution);
        }
        if !is_sensitive(payloads) {
            return true;
        }
        if input.submitted.load(Ordering::Relaxed) || (self.submitting() && input.revoked()) {
            return false;
        }
        if let Some(app) = &self.request.app {
            if std::mem::replace(&mut self.needs_observation, true) {
                return false;
            }
            // A switcher chord cannot establish which app will receive focus.
            if app.focus_only || is_cmd_tab_chord(payloads) {
                return false;
            }
            let Some((name, bundle)) = (self.request.frontmost)() else {
                return false;
            };
            if name.to_lowercase() != app.name || !bundle_is_plausible(&app.name, &bundle) {
                return false;
            }
        }
        if let [CommandPayload::Text { text }] = payloads {
            if text.chars().any(is_control) {
                return false;
            }
            // Reserve before the write: delivery may be uncertain on failure.
            match &self.request.submission {
                Submission::Existing => return false,
                Submission::Message(body) => {
                    if text != body || input.drafted.swap(true, Ordering::Relaxed) {
                        return false;
                    }
                }
                Submission::Blocked => {
                    input.drafted.store(true, Ordering::Relaxed);
                    // A display hint only, never evidence of focus or authorization.
                    let host = text.strip_prefix("https://").or_else(|| text.strip_prefix("http://"))
                        .unwrap_or(text).split('/').next().unwrap_or_default();
                    input.address_hint.store(
                        !text.chars().any(char::is_whitespace) && host.contains('.')
                            && host.bytes().all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b)),
                        Ordering::Release,
                    );
                }
            }
            return true;
        }
        if is_bare_return(payloads) {
            let authorized = match self.request.submission {
                Submission::Blocked => false,
                Submission::Existing => !input.drafted.load(Ordering::Relaxed),
                Submission::Message(_) => self.confirmed,
            };
            return authorized && !input.submitted.swap(true, Ordering::Relaxed);
        }
        // No target semantics on a coordinate click, mouse hold or shortcut.
        // Don't guess which control would activate, even before typing.
        if self.request.draft_request || input.drafted.load(Ordering::Relaxed) {
            return false;
        }
        !payloads.iter().any(possible_submit)
    }
}

fn is_control(c: char) -> bool {
    c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')
}

const RETURN_SYMBOLS: [char; 3] = ['↵', '⏎', '⌤'];

fn possible_submit(payload: &CommandPayload) -> bool {
    match payload {
        CommandPayload::Press { key, character } | CommandPayload::Hold { key, character } => {
            // Unknown multi-character names pass through the compiler unchanged.
            key.iter().chain(character).any(|value| {
                value.chars().any(is_control)
                    || value.contains(RETURN_SYMBOLS)
                    || ["return", "enter", "send", "submit"]
                        .iter()
                        .any(|alias| value.contains(alias))
            })
        }
        CommandPayload::Hotkey { name } => name != "spotlight",
        _ => false,
    }
}

fn bundle_is_plausible(name: &str, bundle: &str) -> bool {
    match name {
        "hermes" => bundle == "com.nousresearch.hermes",
        "chatgpt" => bundle == "com.openai.codex",
        // Any other name requires a nonempty bundle. This does not
        // distinguish duplicate localized names sharing one bundle family.
        _ => {
            !bundle.trim().is_empty()
                && !matches!(bundle, "com.openai.codex" | "com.nousresearch.hermes")
        }
    }
}

fn is_sensitive(payloads: &[CommandPayload]) -> bool {
    payloads.iter().any(|p| {
        matches!(
            p,
            CommandPayload::Text { .. }
                | CommandPayload::Press { .. }
                | CommandPayload::Hold { .. }
                | CommandPayload::Hotkey { .. }
                | CommandPayload::Confirm { .. }
                | CommandPayload::Click { .. }
                | CommandPayload::Drag { .. }
                | CommandPayload::TaskActivate { .. }
        )
    })
}

fn is_bare_return(payloads: &[CommandPayload]) -> bool {
    matches!(
        payloads,
        [CommandPayload::Press {
            key: Some(key),
            character: None,
        }] if key == "return"
    )
}

fn is_cmd_tab_chord(payloads: &[CommandPayload]) -> bool {
    matches!(
        payloads,
        [
            CommandPayload::Hold { key: Some(modifier), character: None },
            CommandPayload::Press { key: Some(key), character: None },
            CommandPayload::Release {},
        ] if modifier == "command" && key == "tab"
    )
}

const STOP_WORDS: [&str; 4] = ["to", "and", "then", "about"];

/// Lowercase words, trimming common sentence punctuation and the same
/// leading/trailing courtesy phrasing the single-tab `TaskInputPolicy` strips,
/// so a trailing "please" never changes the parsed request.
fn normalize_words(goal: &str) -> Vec<String> {
    let lower = goal.to_lowercase();
    let mut words: Vec<String> = lower
        .split_whitespace()
        .take(24)
        .map(|w| {
            w.trim_matches(['.', ',', ':', ';', '!', '?', '"', '\u{201C}', '\u{201D}'])
                .to_string()
        })
        .filter(|w| !w.is_empty())
        .collect();
    if let [first, second, ..] = words.as_slice() {
        if matches!(first.as_str(), "can" | "could" | "would" | "will") && second == "you" {
            words.drain(0..2);
        }
    }
    if matches!(words.first().map(String::as_str), Some("please" | "kindly")) {
        words.remove(0);
    }
    if matches!(words.last().map(String::as_str), Some("please" | "thanks")) {
        words.pop();
    } else if words.len() >= 2
        && words[words.len() - 2] == "thank"
        && words[words.len() - 1] == "you"
    {
        words.truncate(words.len() - 2);
    }
    words
}

/// Match the whole, unquoted instruction, not the lossy destination tokens.
/// Accept only a standalone command or a simple single-word message body.
fn submission(goal: &str) -> Submission {
    let original = goal.trim().trim_end_matches(['.', '!']);
    let lower = original.to_ascii_lowercase();
    let request = lower.strip_prefix("please ").unwrap_or(&lower);
    match request {
        "send" | "submit" | "send it" | "submit it" | "send the message" | "submit the form"
        | "press enter" | "press return" | "hit enter" | "hit return" => Submission::Existing,
        _ => {
            let Some(body) = request.strip_prefix("send the message ") else {
                return Submission::Blocked;
            };
            const QUALIFIERS: &[&str] = &[
                "not", "never", "no", "dont", "later", "tomorrow", "instead", "yet", "please",
                "now", "unless", "if", "without", "but", "after", "when", "stop", "cancel", "wait",
            ];
            if body.is_empty()
                || !body.chars().all(|c| c.is_ascii_alphabetic())
                || QUALIFIERS.contains(&body)
            {
                return Submission::Blocked;
            }
            // ASCII case folding preserves offsets; keep the original spelling.
            Submission::Message(original[original.len() - body.len()..].to_owned())
        }
    }
}

// Never let a classifier erase explicit editing, submission or no-send cues.
fn requires_draft_guard(goal: &str) -> bool {
    const GUARDED: &[&str] = &[
        "draft",
        "type",
        "typing",
        "write",
        "compose",
        "dictate",
        "paste",
        "insert",
        "reply",
        "send",
        "submit",
        "post",
        "publish",
        "respond",
        "enter",
        "return",
        "numpadenter",
        "keypadenter",
        "drafting",
        "dictation",
        "sending",
        "submitting",
        "unsent",
        "drafts",
        "composing",
    ];
    goal.contains(RETURN_SYMBOLS)
        || goal
            .to_ascii_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .any(|w| GUARDED.contains(&w))
}

// Ambiguous nouns are interpretation, not authorization.
fn concerns_draft(goal: &str) -> bool {
    const DRAFT_WORDS: &[&str] = &["message", "email", "chat"];
    // Mail and text can also be objects of navigation or selection. Only
    // exempt that usage; other draft or submit cues still take precedence.
    let lower = goal.to_ascii_lowercase();
    let mut navigation = false;
    for word in lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
    {
        if DRAFT_WORDS.contains(&word) || (!navigation && matches!(word, "mail" | "text")) {
            return true;
        }
        navigation = match word {
            "click" | "open" | "select" | "highlight" | "focus" => true,
            "the" | "all" | "on" | "of" => navigation,
            _ => false,
        };
    }
    false
}

/// Only an explicit leading destination binds; ambiguity fails closed rather
/// than silently falling back to a shorter, unintended known-app match.
fn parse_app_destination(words: &[String]) -> Option<AppDestination> {
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let (verb, rest) = words.split_first()?;
    let rest = match *verb {
        "switch" => rest.strip_prefix(["to"].as_slice())?,
        "focus" => rest.strip_prefix(["on"].as_slice()).unwrap_or(rest),
        "tell" | "ask" if rest.first() == Some(&"me") => return None,
        "open" | "activate" | "in" | "use" | "tell" | "ask" => rest,
        _ => return None,
    };
    let rest = rest.strip_prefix(["the"].as_slice()).unwrap_or(rest);

    // Prefer an explicit `app`/`application` marker over a bare known-app
    // shortcut: "In the Hermes Beta app" must bind the full two-word name,
    // never fall back to just "Hermes" because that word happens to match a
    // known app on its own.
    let marker_end = rest
        .iter()
        .take_while(|w| !STOP_WORDS.contains(w))
        .position(|w| matches!(*w, "app" | "application"));
    let (name_end, suffix_start) = match marker_end {
        // A plain switch/focus request still grants no typing permission
        // when its destination isn't one of the known bundle names.
        None if matches!(*verb, "switch" | "focus" | "activate")
            && !rest.iter().any(|word| STOP_WORDS.contains(word)) =>
        {
            (rest.len(), rest.len())
        }
        Some(end) => (end, end + 1),
        None => {
            // Without a marker, only a bare known app name immediately
            // followed by nothing or a stop word may bind. Any other
            // unmarked word (a person, file or other subject) is not a
            // recognized app destination at all.
            let bare = matches!(rest.first().copied(), Some("hermes" | "chatgpt"))
                && matches!(rest.get(1).copied(), None | Some("to" | "and" | "then" | "about"));
            if !bare {
                return None;
            }
            (1, 1)
        }
    };
    let name = rest[..name_end].join(" ");
    if name.is_empty() || name == "current" || name == "active" {
        return None;
    }
    let suffix = &rest[suffix_start..];
    let focus_only = matches!(*verb, "focus" | "switch" | "activate" | "open")
        && matches!(suffix, [] | ["app" | "application"]);
    Some(AppDestination { name, focus_only })
}
