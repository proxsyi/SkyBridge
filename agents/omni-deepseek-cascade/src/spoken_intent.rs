/// Routing decision for one accepted final transcript classified by a
/// (possibly model-backed) `SpokenIntentClassifier`. Emergency stop is
/// deliberately NOT a variant here: it is detected deterministically in
/// Rust by [`is_stop_instruction`] before a classifier is ever consulted,
/// so no classifier implementation -- local or remote -- can produce,
/// suppress, or intercept it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpokenIntent {
    /// Replace the current run with a brand-new task.
    Instruction,
    /// Change only the method of the run that heard this utterance.
    Steer,
    /// Buffer this utterance; it applies only once the active run ends.
    Queue,
    /// Discard this utterance. Starts, steers and queues nothing.
    Ignore,
}

/// Typed input for one classification call. Mirrors the
/// `DraftClassifier`/`DraftInput` seam in `sky_bridge_protocol::named_app`:
/// only facts about the utterance itself, no mutable permissions.
#[derive(Clone, Copy, Debug)]
pub struct SpokenIntentInput<'a> {
    pub text: &'a str,
}

/// Shared across a backend's sessions. Classify locally or remotely without
/// blocking the runtime; the session owns cancellation and dispatch. Async
/// so a remote/model-backed implementation can be swapped in without
/// changing the orchestrator. Stop is never a possible return value: it is
/// checked by the orchestrator before `classify` is ever called.
#[async_trait::async_trait]
pub trait SpokenIntentClassifier: Send + Sync {
    async fn classify(&self, input: SpokenIntentInput<'_>) -> SpokenIntent;
}

/// Default classifier: local deterministic rules only, no model calls.
pub struct LocalDecisionRules;

#[async_trait::async_trait]
impl SpokenIntentClassifier for LocalDecisionRules {
    async fn classify(&self, input: SpokenIntentInput<'_>) -> SpokenIntent {
        let normalized = input.text.to_ascii_lowercase();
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

/// True when the whole instruction only asks to stop. Deterministic Rust,
/// deliberately outside the `SpokenIntentClassifier` trait entirely so it
/// can never be bypassed by any classifier implementation. The orchestrator
/// calls this directly before `classify()` on every spoken-instruction code
/// path.
pub(crate) fn is_stop_instruction(text: &str) -> bool {
    let words: String = text
        .chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    let words = words.split_whitespace().collect::<Vec<_>>().join(" ");
    matches!(
        words.as_str(),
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
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// "try a different way"/"try another way" are the only phrasings the
    /// classifier recognizes today. A natural variant with an inserted word
    /// ("try IT a different way") is a correction on the same goal, not a
    /// new instruction, and must route the same way.
    #[tokio::test]
    async fn try_it_a_different_way_is_a_correction_not_a_new_instruction() {
        let classifier = LocalDecisionRules;
        assert_eq!(
            classifier
                .classify(SpokenIntentInput {
                    text: "Try it a different way."
                })
                .await,
            SpokenIntent::Steer
        );
    }

    /// A natural correction can use "actually ... instead" rather than any
    /// "try/search ... way" phrasing. This is still a detail change on the
    /// same goal and must not be treated as a brand-new instruction.
    #[tokio::test]
    async fn actually_instead_correction_is_steer() {
        let classifier = LocalDecisionRules;
        assert_eq!(
            classifier
                .classify(SpokenIntentInput {
                    text: "Actually, make it blue instead."
                })
                .await,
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

    /// Stop is checked deterministically and is never produced by the
    /// classifier -- the enum has no Stop variant at all.
    #[tokio::test]
    async fn stop_phrases_are_detected_outside_the_classifier() {
        for phrase in ["Stop.", "stop it", "Cancel", "never mind"] {
            assert!(is_stop_instruction(phrase), "{phrase}");
        }
        // The classifier never sees a Stop outcome; it can only ever return
        // one of Instruction/Steer/Queue/Ignore.
        let classifier = LocalDecisionRules;
        assert_eq!(
            classifier.classify(SpokenIntentInput { text: "Stop." }).await,
            SpokenIntent::Instruction
        );
    }
}
