/// Routing decision for one accepted final transcript.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpokenIntent {
    Instruction,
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
        if is_stop_instruction(text) {
            SpokenIntent::Stop
        } else {
            SpokenIntent::Instruction
        }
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
