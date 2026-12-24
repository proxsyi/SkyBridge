/// Routing decision for one accepted final transcript, produced by a
/// (possibly model-backed) `SpokenIntentClassifier`. Emergency Stop, Stop
/// Everything and Continue are deliberately NOT variants here: they are
/// detected deterministically in Rust by [`classify_deterministic_control`]
/// before a classifier is ever consulted, so no classifier implementation --
/// local or remote -- can produce, suppress, or intercept them. The
/// classifier's role covers everything else: corrections (Steer), "after
/// that" follow-ups (Queue), and instructions that should be dropped
/// (Ignore).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpokenIntent {
    Instruction,
    /// Change only the method of the run that heard this utterance.
    Steer,
    /// Buffer this utterance; it applies only once the active run ends or
    /// a fresh Continue resumes it.
    Queue,
    /// Discard this utterance. Starts, steers and queues nothing.
    Ignore,
}

/// A deterministic lexical command recognized directly by Rust, outside the
/// `SpokenIntentClassifier` trait entirely, before any classifier call --
/// the same tier as the previous `is_stop_instruction` check. The Decision
/// AI classifier never decides these; it only ever sees the leftover
/// corrections/new-instructions covered by [`SpokenIntent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeterministicControl {
    /// Suspend active work and hold the queue untouched. Pause has the same
    /// effect as Stop under the hood.
    Stop,
    /// Cancel active work AND clear the held queue.
    StopEverything,
    /// Recheck fresh context before resuming held/queued work.
    Continue,
}

/// Shared across a backend's sessions. Classify locally without blocking;
/// the session owns cancellation and dispatch.
pub trait SpokenIntentClassifier: Send + Sync {
    fn classify(&self, text: &str) -> SpokenIntent;
}

/// Default classifier: local deterministic rules only, no model calls. Stop,
/// Stop Everything and Continue never reach here -- the orchestrator checks
/// [`classify_deterministic_control`] first on every spoken-instruction code
/// path.
pub struct StopPhraseClassifier;

impl SpokenIntentClassifier for StopPhraseClassifier {
    fn classify(&self, text: &str) -> SpokenIntent {
        let normalized = text.to_ascii_lowercase();
        if is_method_correction(&method_words(&normalized)) || search_target(&normalized).is_some()
        {
            SpokenIntent::Steer
        } else {
            SpokenIntent::Instruction
        }
    }
}

/// A small, known-incomplete set of structural cues for "same goal,
/// different method/detail" phrasing (e.g. "try it a different way",
/// "actually make it blue instead"). This is pattern matching on word
/// position, not semantic understanding of intent: a correction phrased
/// without one of these cues is not recognized here and falls through to
/// `Instruction` (full replacement); conversely an utterance that merely
/// starts with "actually" and ends with "instead" without being a true
/// correction (e.g. a new goal awkwardly phrased that way) is not
/// distinguished from a real one. `same_target` is the only additional
/// safety net, and it only catches the explicit "search for <target> a
/// different way" phrasing -- it cannot detect an unrelated new goal when
/// the correction has no explicit named target.
fn is_method_correction(words: &[&str]) -> bool {
    let try_a_different_way = matches!(words.first(), Some(&"try") | Some(&"do"))
        && matches!(words.last(), Some(&"way"))
        && words.len() <= 7;
    let actually_instead = matches!(words.first().copied(), Some("actually"))
        && matches!(words.last().copied(), Some("instead"));
    try_a_different_way || actually_instead
}

fn method_words(text: &str) -> Vec<&str> {
    text.trim_end_matches(['.', '!', '?'])
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|word| !word.is_empty())
        .collect()
}

fn search_target(text: &str) -> Option<&str> {
    match method_words(text).as_slice() {
        ["search", "for", target, "a", "different", "way"]
            if target.chars().all(char::is_alphanumeric) =>
        {
            Some(*target)
        }
        _ => None,
    }
}

/// A different named target is a new instruction, not a change of method.
pub(crate) fn same_target(text: &str, goal: &str) -> bool {
    search_target(&text.to_ascii_lowercase()).is_none_or(|target| {
        goal.split(|c: char| !c.is_alphanumeric())
            .any(|word| word.eq_ignore_ascii_case(target))
    })
}

/// Collapse an utterance to lowercase alphanumeric words joined by single
/// spaces, the same normalization the previous `is_stop_instruction` used,
/// so a deterministic phrase match is robust to punctuation/case/spacing.
fn normalize_words(text: &str) -> String {
    let words: String = text
        .chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    words.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Deterministic lexical command detection, checked BEFORE any classifier
/// call on every spoken-instruction code path. Returns `None` for anything
/// else, which falls through to the (replaceable) Decision AI classifier.
///
/// `stop`/`cancel`/`never mind`/`pause` variants map to `Stop` (suspend,
/// hold the queue). `stop everything`/`cancel everything`/`clear the queue`
/// map to `StopEverything` (cancel AND clear). `continue`/`keep going`/
/// `resume` map to `Continue`. There is no separate "cancel this task"
/// command -- Stop already means exactly that.
pub(crate) fn classify_deterministic_control(text: &str) -> Option<DeterministicControl> {
    let words = normalize_words(text);
    match words.as_str() {
        "stop everything" | "please stop everything" | "stop everything please"
        | "cancel everything" | "please cancel everything" | "cancel everything please"
        | "clear the queue" | "please clear the queue" => Some(DeterministicControl::StopEverything),
        "stop"
        | "stop it"
        | "stop that"
        | "please stop"
        | "stop please"
        | "cancel"
        | "cancel it"
        | "cancel that"
        | "never mind"
        | "nevermind"
        | "pause"
        | "pause it"
        | "pause that"
        | "please pause"
        | "pause please" => Some(DeterministicControl::Stop),
        "continue"
        | "continue please"
        | "please continue"
        | "keep going"
        | "please keep going"
        | "resume"
        | "please resume"
        | "resume please" => Some(DeterministicControl::Continue),
        _ => None,
    }
}

/// True when the whole instruction only asks to stop (not stop-everything).
/// Kept as a thin named wrapper around [`classify_deterministic_control`]
/// for callers that only care about the ordinary-Stop case.
pub(crate) fn is_stop_instruction(text: &str) -> bool {
    matches!(
        classify_deterministic_control(text),
        Some(DeterministicControl::Stop)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// "try a different way"/"try another way" are the only phrasings the
    /// classifier recognizes today. A natural variant with an inserted word
    /// ("try IT a different way") is a correction on the same goal, not a
    /// new instruction, and must route the same way.
    #[test]
    fn try_it_a_different_way_is_a_correction_not_a_new_instruction() {
        let classifier = StopPhraseClassifier;
        assert_eq!(
            classifier.classify("Try it a different way."),
            SpokenIntent::Steer
        );
    }

    /// A natural correction can use "actually ... instead" rather than any
    /// "try/search ... way" phrasing. This is still a detail change on the
    /// same goal and must not be treated as a brand-new instruction. This is
    /// the Decision AI classifier's role, and it must be unaffected by the
    /// new deterministic Stop/StopEverything/Continue handling added below.
    #[test]
    fn actually_instead_correction_is_steer() {
        let classifier = StopPhraseClassifier;
        assert_eq!(
            classifier.classify("Actually, make it blue instead."),
            SpokenIntent::Steer
        );
    }

    /// A correction recognized by `classify` as Steer, but with no explicit
    /// named target (unlike the "search for X a different way" phrasing),
    /// must still be treated by `same_target` as preserving the existing
    /// goal -- this is the existing invariant the broadened classifier above
    /// relies on to avoid replacing the task's goal on a plain correction.
    #[test]
    fn correction_without_explicit_target_preserves_existing_goal() {
        assert!(same_target(
            "Actually, make it blue instead.",
            "turn the header red and bold"
        ));
    }

    /// Plain new instructions (no correction cue, no deterministic control
    /// phrase) still route as full replacement through the classifier,
    /// unchanged by the new Stop/StopEverything/Continue handling.
    #[test]
    fn unrelated_new_instruction_is_full_replacement() {
        let classifier = StopPhraseClassifier;
        assert_eq!(
            classifier.classify("Open the calculator app."),
            SpokenIntent::Instruction
        );
    }

    /// Stop ("stop"/"cancel"/"never mind"/"pause" variants) must be
    /// distinguished from the separate StopEverything phrasing, and both
    /// are detected deterministically outside the classifier entirely -- the
    /// classifier is never even consulted for these, and cannot intercept
    /// them, because `SpokenIntent` has no Stop-like variant at all.
    #[test]
    fn stop_stop_everything_and_continue_are_distinguished_deterministically() {
        for phrase in [
            "Stop.",
            "stop it",
            "stop that",
            "Cancel",
            "cancel that",
            "never mind",
            "Pause.",
            "pause it",
        ] {
            assert_eq!(
                classify_deterministic_control(phrase),
                Some(DeterministicControl::Stop),
                "{phrase} must be Stop, not StopEverything"
            );
            assert!(is_stop_instruction(phrase), "{phrase}");
        }
        for phrase in ["stop everything", "Cancel everything", "clear the queue"] {
            assert_eq!(
                classify_deterministic_control(phrase),
                Some(DeterministicControl::StopEverything),
                "{phrase} must be StopEverything, not plain Stop"
            );
            assert!(
                !is_stop_instruction(phrase),
                "{phrase} must not also match plain Stop"
            );
        }
        for phrase in ["Continue.", "keep going", "resume"] {
            assert_eq!(
                classify_deterministic_control(phrase),
                Some(DeterministicControl::Continue),
                "{phrase}"
            );
        }
        // The classifier never sees any of these outcomes; it can only ever
        // return Instruction/Steer/Queue/Ignore.
        let classifier = StopPhraseClassifier;
        assert_eq!(classifier.classify("Stop."), SpokenIntent::Instruction);
    }
}
