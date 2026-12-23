/// Routing decision for one accepted final transcript.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpokenIntent {
    Instruction,
    /// Change only the method of the run that heard this utterance.
    Steer,
    Stop,
}

/// Shared across a backend's sessions. Classify locally without blocking;
/// the session owns cancellation and dispatch.
pub trait SpokenIntentClassifier: Send + Sync {
    fn classify(&self, text: &str) -> SpokenIntent;
}

pub struct StopPhraseClassifier;

impl SpokenIntentClassifier for StopPhraseClassifier {
    fn classify(&self, text: &str) -> SpokenIntent {
        let normalized = text.to_ascii_lowercase();
        if is_stop_instruction(text) {
            SpokenIntent::Stop
        } else if is_method_correction(&method_words(&normalized))
            || search_target(&normalized).is_some()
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
    /// same goal and must not be treated as a brand-new instruction.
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
}

/// True when the whole instruction only asks to stop.
fn is_stop_instruction(text: &str) -> bool {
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
