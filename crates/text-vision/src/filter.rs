//! Decides what may leave the machine-readable tree: visible, unprotected and redacted text only.

use crate::model::{Capture, Content, Element, Rect, Role, Unavailable};

const REDACTED: &str = "[redacted]";
const MAX_LABEL_CHARS: usize = 160;
const MAX_INPUT_CHARS: usize = 600;
/// Smaller pictures are usually decoration.
const MIN_PICTURE_AREA: f64 = 64.0 * 64.0;

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Value {
    Text(String),
    Redacted,
}

/// What an element shows. Two views are compared by this, not by position.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Shown {
    pub role: Role,
    pub label: String,
    pub value: Option<Value>,
    pub enabled: bool,
}

pub(crate) struct Item {
    pub shown: Shown,
    pub center: (f64, f64),
    pub focused: bool,
}

pub(crate) struct Visible {
    pub items: Vec<Item>,
    /// Something visible has no usable text, so a picture may show more.
    pub ambiguous: bool,
}

pub(crate) fn visible(capture: &Capture) -> Result<Visible, Unavailable> {
    if capture.elements.iter().any(|element| element.role == Role::Secure) {
        return Err(Unavailable::SecureInput);
    }
    // A missing sibling can be the only indication that a value is sensitive.
    if !capture.complete || capture.elements.iter().any(|element| {
        element.role != Role::Input && matches!(element.content, Some(Content::Withheld))
    }) {
        return Err(Unavailable::Unreadable);
    }
    let sensitive_window = capture.elements.iter().any(|element| {
        sensitive(&element.label)
            || matches!(&element.content, Some(Content::Visible(text) | Content::Whole(text))
                if element.role != Role::Input && sensitive(text))
    });

    let mut items = Vec::new();
    let mut ambiguous = false;
    for element in &capture.elements {
        let Some(region) = Element::region(element.frame, element.clip, capture.window) else {
            continue; // scrolled away or outside the window
        };
        let Some(display) = capture.displays.iter().find(|d| d.intersect(region).is_some()) else {
            continue; // off every display
        };
        if !element.exposed || !display.holds(region) {
            ambiguous = true;
            continue;
        }
        let fully_in_view = region.holds(element.frame);
        let picture = matches!(element.role, Role::Image | Role::Opaque);
        ambiguous |= picture && region.area() >= MIN_PICTURE_AREA;
        if element.role == Role::Opaque {
            continue;
        }
        // A control's name belongs to all of it, so part of a control must not reveal it. An
        // input's name is separate from its scrolled content.
        if !fully_in_view && element.role != Role::Input
            && !matches!(element.content, Some(Content::Visible(_)))
        {
            ambiguous = true;
            continue;
        }

        let (label, label_cut) = clean(&element.label, MAX_LABEL_CHARS, sensitive_window);
        let limit = if element.role == Role::Input { MAX_INPUT_CHARS } else { MAX_LABEL_CHARS };
        let content = match &element.content {
            None => None,
            Some(Content::Visible(text)) => Some(text),
            Some(Content::Whole(text)) if element.role != Role::Input && fully_in_view => Some(text),
            Some(Content::Whole(_) | Content::Withheld) => {
                ambiguous = true;
                None
            }
        };
        let hide = sensitive(&element.label)
            || (sensitive_window && element.role == Role::Input
                && !matches!(&label, Value::Text(name) if !name.is_empty()));
        let (value, value_cut) = match content {
            None => (None, false),
            Some(text) if text.trim().is_empty() => (None, false),
            Some(text) if hide || (element.role == Role::Input && sensitive(text)) => {
                (Some(Value::Redacted), false)
            }
            Some(text) => {
                let (text, cut) = clean(text, limit, sensitive_window);
                (Some(text), cut)
            }
        };
        ambiguous |= label_cut || value_cut;

        let label = match label {
            Value::Text(text) => text,
            Value::Redacted => REDACTED.to_owned(),
        };
        ambiguous |= label.is_empty() && element.role == Role::Toggle;
        if label.is_empty() && value.is_none() {
            // The focused input is identified by its focus. Any other nameless control is not.
            if element.role.interactive() && !element.focused {
                ambiguous = true;
            }
            if !(element.role == Role::Input && element.focused) {
                continue;
            }
        }
        items.push(Item {
            shown: Shown {
                role: element.role,
                label,
                value,
                enabled: element.enabled,
            },
            center: region.center(),
            focused: element.focused,
        });
    }
    Ok(Visible { items, ambiguous })
}

impl Item {
    /// Whether any of `words` appears in what this element shows.
    pub(crate) fn mentions(&self, words: &[String]) -> bool {
        let value = match &self.shown.value {
            Some(Value::Text(text)) => text.as_str(),
            _ => "",
        };
        [self.shown.label.as_str(), value]
            .iter()
            .flat_map(|text| words_of(text))
            .any(|word| words.contains(&word))
    }
}

pub(crate) fn words_of(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| word.chars().count() >= 3 || !word.is_ascii() && !word.is_empty())
        .map(str::to_lowercase)
        .collect()
}

/// Use the same representation for sensitivity checks and model-visible text.
fn normalized(text: &str) -> String {
    text
        .chars()
        .filter_map(|ch| match ch {
            '\n' | '\u{2028}' | '\u{2029}' => Some('\n'),
            '\t' | '\u{a0}' => Some(' '),
            '\u{ad}' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}' | '\u{feff}' | '\u{e0000}'..='\u{e007f}' => None,
            // The object replacement character stands for an embedded picture.
            '\u{fffc}' => None,
            ch if ch.is_control() => None,
            ch => Some(ch),
        })
        .collect()
}

fn clean(text: &str, limit: usize, sensitive_window: bool) -> (Value, bool) {
    // A neutral document can contain both the credential label and its value.
    let cue = sensitive(text);
    let text = normalized(text);
    let text = text.trim();
    if cue && (has_code(text) || text.split([':', '：', '=', '＝', '\n']).skip(1).any(|s| !s.trim().is_empty())) {
        return (Value::Redacted, false);
    }
    // Look at the whole text first, so shortening cannot hide a secret from the check.
    if secret(text) || (sensitive_window && has_code(text)) {
        return (Value::Redacted, false);
    }
    match text.char_indices().nth(limit) {
        Some((end, _)) => (Value::Text(format!("{}…", &text[..end])), true),
        None => (Value::Text(text.to_owned()), false),
    }
}

/// Whether text names something secret, such as a password or a sign-in code.
fn sensitive(text: &str) -> bool {
    // Keep original token boundaries as well: removing a separator can join a
    // standalone sensitive word to an adjacent word and conceal it.
    sensitive_words(text) || (!text.is_ascii() || text.chars().any(char::is_control))
        && sensitive_words(&normalized(text))
}

fn sensitive_words(text: &str) -> bool {
    const PHRASES: [&str; 20] = [
        "password", "passcode", "passphrase", "passwort", "contraseña", "mot de passe", "密码",
        "パスワード", "verification code", "security code", "one-time", "one time code",
        "card number", "social security", "secret", "api key", "private key", "access key",
        "recovery", "credential",
    ];
    const WORDS: [&str; 8] = ["pin", "otp", "cvv", "cvc", "ssn", "iban", "token", "2fa"];
    let text = text.to_lowercase();
    PHRASES.iter().any(|phrase| text.contains(phrase))
        || text
            .split(|c: char| !c.is_alphanumeric())
            .any(|word| WORDS.contains(&word))
}

/// Whether text looks like a credential or a payment card number, whatever it is called.
fn secret(text: &str) -> bool {
    const PREFIXES: [&str; 12] = [
        "sk-", "pk-", "ghp_", "gho_", "ghs_", "github_pat_", "glpat-", "xoxb-", "xoxp-", "AKIA",
        "AIza", "eyJ",
    ];
    // A scheme can follow a colon without a space. Check the six bytes before
    // each whitespace boundary without allocating a lowercase copy of the value.
    let bearer = text.match_indices(char::is_whitespace).any(|(end, _)| {
        text.as_bytes()[..end].last_chunk::<6>()
            .is_some_and(|tail| tail.eq_ignore_ascii_case(b"bearer"))
    });
    if text.contains("-----BEGIN ") || bearer {
        return true;
    }
    let token_like = text
        .split(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '`' | ',' | ';' | '(' | ')'))
        .any(|word| {
            // Check every assignment, not just the last parameter in a URL. Match
            // prefixes on the unsplit suffix as well, so punctuation cannot shorten it.
            let prefixed = |s: &str| s.len() >= 12 && PREFIXES.iter().any(|p| s.starts_with(p));
            if prefixed(word) || word.match_indices(['=', ':', '&', '?', '#'])
                .any(|(i, _)| prefixed(&word[i + 1..]))
            {
                return true;
            }
            word.split(['=', ':', '&', '?', '#']).any(|word| {
                word.len() >= 20
                    && word.bytes().any(|b| b.is_ascii_digit())
                    && word.bytes().any(|b| b.is_ascii_alphabetic())
                    && word.bytes().all(|b| {
                        b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'+' | b'/')
                    })
            })
        });
    token_like || digit_runs(text).iter().any(|run| card_number(run))
}

#[cfg(test)]
mod credential_tests {
    use super::*;

    #[test]
    fn inline_verification_code_is_hidden_without_a_sensitive_window() {
        let window = Rect::new(0.0, 0.0, 800.0, 600.0);
        let view = visible(&Capture {
            scope: crate::Scope {
                app: crate::AppGrant::parse("com.apple.TextEdit").unwrap(),
                process: 7,
                window: 1,
            },
            window,
            displays: vec![window],
            elements: vec![Element {
                role: Role::Input,
                label: "Body".into(),
                content: Some(Content::Visible("Verification code: 482913".into())),
                frame: window,
                clip: window,
                exposed: true,
                focused: true,
                enabled: true,
            }],
            complete: true,
        })
        .unwrap();
        assert_eq!(view.items[0].shown.label, "Body");
        assert!(matches!(view.items[0].shown.value, Some(Value::Redacted)));
    }

    #[test]
    fn full_width_inline_separator_hides_static_value() {
        assert!(matches!(clean("密码：sample", 100, false).0, Value::Redacted));
    }

    #[test]
    fn invisible_boundary_before_pin_does_not_hide_the_cue() {
        assert!(matches!(clean("My\u{200b}PIN: sample", 100, false).0, Value::Redacted));
    }

    #[test]
    fn query_fields_after_a_credential_do_not_hide_it() {
        let url = "https://example.invalid/?key=sk-exampleonly&view=small";
        assert!(matches!(clean(url, 100, false).0, Value::Redacted));
    }

    #[test]
    fn bearer_scheme_is_case_insensitive_across_whitespace() {
        let header = "Authorization: bEaReR\tplaceholder";
        assert!(matches!(clean(header, 100, false).0, Value::Redacted));
    }
}

/// Near a request for a secret, a short number is probably the secret.
fn has_code(text: &str) -> bool {
    digit_runs(text).iter().any(|run| (4..=8).contains(&run.len()))
}

/// Groups of digits, joined across single spaces and hyphens.
fn digit_runs(text: &str) -> Vec<Vec<u32>> {
    let mut runs = vec![Vec::new()];
    let mut separators = 0;
    for ch in text.chars() {
        if let Some(digit) = ch.to_digit(10) {
            if separators > 1 {
                runs.push(Vec::new());
            }
            separators = 0;
            runs.last_mut().expect("starts with one run").push(digit);
        } else if matches!(ch, ' ' | '-') {
            separators += 1;
        } else {
            separators = 2;
        }
    }
    runs
}

fn card_number(digits: &[u32]) -> bool {
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(index, digit)| match (index % 2, digit * 2) {
            (0, _) => *digit,
            (_, doubled) if doubled > 9 => doubled - 9,
            (_, doubled) => doubled,
        })
        .sum();
    (13..=19).contains(&digits.len()) && sum % 10 == 0
}

/// Points that must all hit the element itself for it to count as uncovered.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn probe_points(region: Rect) -> [(f64, f64); 5] {
    let inset = |length: f64| (length / 4.0).min(3.0);
    let (dx, dy) = (inset(region.width), inset(region.height));
    let (left, right) = (region.x + dx, region.x + region.width - dx);
    let (top, bottom) = (region.y + dy, region.y + region.height - dy);
    [region.center(), (left, top), (right, top), (left, bottom), (right, bottom)]
}
