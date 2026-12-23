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
        } else if matches!(
            method_words(&normalized).as_slice(),
            ["try", "a", "different", "way"] | ["try", "another", "way"]
        ) || search_target(&normalized).is_some()
        {
            SpokenIntent::Steer
        } else {
            SpokenIntent::Instruction
        }
    }
}

fn method_words(text: &str) -> Vec<&str> {
    text.trim_end_matches(['.', '!', '?'])
        .split_whitespace()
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
