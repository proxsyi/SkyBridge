//! Same-host guard for explicit English app destinations and bare Return/Enter
//! submission, scoped to the bundled local Mac helper only. No client-supplied
//! identity: the frontmost app/bundle comes from an OS-level same-process
//! query the caller provides, never anything reported over the wire.
use crate::events::CommandPayload;

/// A fresh (localized application name, bundle ID), or no reliable identity.
pub type Frontmost = fn() -> Option<(String, String)>;

#[derive(Debug, thiserror::Error)]
#[error("Named app input blocked.")]
pub struct InputBlocked;

struct AppDestination {
    name: String,
    focus_only: bool,
}

/// Built once per CUA turn from that turn's original request text. Never
/// shared across turns, so a stale match from an earlier screen cannot
/// authorize a sensitive action against the current one.
pub(crate) struct Target {
    frontmost: Frontmost,
    app: Option<AppDestination>,
    explicit_send: bool,
    needs_observation: bool,
}

impl Target {
    /// Parse only a leading destination and a standalone send/submit
    /// instruction from the original request, never message content, prior
    /// turns, or planner/method text appended after it.
    pub(crate) fn bind(goal: &str, frontmost: Frontmost) -> Self {
        let words = normalize_words(goal);
        Self {
            frontmost,
            explicit_send: has_explicit_send(&words),
            app: parse_app_destination(&words),
            needs_observation: false,
        }
    }

    /// Run before wire registration, once per compiled line.
    pub(crate) fn admit(&mut self, payloads: &[CommandPayload]) -> bool {
        if self.app.is_some() && is_sensitive(payloads) {
            // A queued switch or click may not have executed yet. Never
            // admit a second sensitive action against the old observation
            // in this turn; the model must end the turn and re-observe.
            if std::mem::replace(&mut self.needs_observation, true) {
                return false;
            }
            // The app-switcher chord, and (only for a focus-only request)
            // the blind Spotlight-open/type-name/confirm steps that reach an
            // app the switcher cannot, are each individually authorized by
            // the destination itself and skip both the match check below
            // and the general send guard: none of them submits user content.
            if is_blind_switch_step(payloads, self.app.as_ref().unwrap()) {
                return true;
            }
        }
        // Drafting text never implies pressing Return/Send on its own,
        // independent of whether a named app destination was recognized.
        if !self.explicit_send && is_bare_return(payloads) {
            return false;
        }
        let Some(app) = &self.app else {
            return true;
        };
        if !is_sensitive(payloads) {
            return true;
        }
        if app.focus_only {
            return false;
        }
        let Some((name, bundle)) = (self.frontmost)() else {
            return false;
        };
        name.to_lowercase() == app.name && bundle_is_plausible(&app.name, &bundle)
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

fn is_cmd_space_chord(payloads: &[CommandPayload]) -> bool {
    matches!(
        payloads,
        [
            CommandPayload::Hold { key: Some(modifier), character: None },
            CommandPayload::Press { key: Some(key), character: None },
            CommandPayload::Release {},
        ] if modifier == "command" && key == "space"
    )
}

/// A blind, individually-authorized step of the two switch mechanisms this
/// guard understands: the app-switcher chord (always), and -- only for a
/// focus-only request, since nothing else is authorized in that case -- the
/// Spotlight open/type-name/confirm sequence the system prompt also teaches.
fn is_blind_switch_step(payloads: &[CommandPayload], app: &AppDestination) -> bool {
    is_cmd_tab_chord(payloads)
        || (app.focus_only
            && (is_cmd_space_chord(payloads)
                || is_app_name_text(payloads, &app.name)
                || is_bare_return(payloads)))
}

fn is_app_name_text(payloads: &[CommandPayload], app_name: &str) -> bool {
    matches!(
        payloads,
        [CommandPayload::Text { text }] if text.trim().to_lowercase() == app_name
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

fn has_explicit_send(words: &[String]) -> bool {
    words.iter().any(|w| w == "send" || w == "submit")
        || words
            .windows(2)
            .any(|w| matches!(w[0].as_str(), "press" | "hit") && matches!(w[1].as_str(), "enter" | "return"))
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
