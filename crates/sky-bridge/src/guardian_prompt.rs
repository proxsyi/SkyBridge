//! Asks the person at this Mac to decide one Guardian `confirm`.
//!
//! Each check gets its own short-lived process that shows the exact proposal and
//! accepts only a Touch ID match. Clicks, keys and network requests can deny but
//! never approve. The proposal and the answer travel over private pipes, so
//! nothing is logged, written to disk or placed in process arguments. Dropping
//! the wait kills the process and its panel.
use crate::profile_adapter::Generation;
use sky_bridge_protocol::guardian::{ConfirmResolver, ConfirmScope};
use sky_bridge_protocol::CommandPayload;
use std::ffi::CString;
use std::future::Future;
use std::io::{BufRead, Read, Write};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

const FLAG: &str = "--guardian-prompt";
const COLUMNS: usize = 88;
const ROWS: usize = 20;
/// Starts a wrapped row. `visible` escapes it, so a proposal cannot contain it.
const CONTINUED: char = '↪';

/// One panel at a time across all sessions, so a touch cannot answer another check.
static PANEL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Off unless explicitly requested. Without it a `confirm` verdict is denied.
pub(crate) fn requested() -> bool {
    std::env::var_os("SKY_BRIDGE_GUARDIAN_TOUCH_ID").is_some_and(|value| value == "1")
}

pub(crate) struct HumanConfirmation(pub(crate) Arc<Generation>);

#[async_trait::async_trait]
impl ConfirmResolver for HumanConfirmation {
    /// Without the proposal there is nothing a person could approve.
    async fn await_decision(&self, _check_id: &str) -> bool {
        false
    }

    async fn await_proposal(
        &self,
        check_id: &str,
        scope: &ConfirmScope,
        commands: &[CommandPayload],
    ) -> bool {
        let Ok(_panel) = PANEL.try_lock() else {
            return false;
        };
        let (Some(text), Ok(program)) = (render(commands), std::env::current_exe()) else {
            return false;
        };
        let mut command = Command::new(program);
        command.arg(FLAG);
        while_live(
            || scope.is_live() && !self.0.retired(),
            ask(command, check_id, &text),
        )
        .await
    }
}

/// An answer counts only if the check is still live when it arrives.
async fn while_live(
    live: impl Fn() -> bool,
    answer: impl Future<Output = std::io::Result<bool>>,
) -> bool {
    let ended = async {
        while live() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::select! {
        biased;
        _ = ended => false,
        answer = answer => answer.unwrap_or(false) && live(),
    }
}

/// Approval requires a clean exit and the exact check ID. Everything else denies.
async fn ask(mut command: Command, check_id: &str, text: &str) -> std::io::Result<bool> {
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let (Some(mut input), Some(output)) = (child.stdin.take(), child.stdout.take()) else {
        return Ok(false);
    };
    input
        .write_all(format!("{check_id}\n{text}\0").as_bytes())
        .await?;
    let mut reply = Vec::new();
    output
        .take(check_id.len() as u64 + 1)
        .read_to_end(&mut reply)
        .await?;
    let exited_cleanly = child.wait().await?.success();
    // Held open until now: the panel closes itself if this process goes away.
    drop(input);
    Ok(exited_cleanly && !check_id.is_empty() && reply == check_id.as_bytes())
}

/// Lays out the complete batch, or `None` if it cannot all be shown at once.
fn render(commands: &[CommandPayload]) -> Option<String> {
    let mut rows = Vec::new();
    for (index, command) in commands.iter().enumerate() {
        let mut row = format!("{}. ", index + 1);
        let mut width = row.len();
        for ch in serde_json::to_string(command).ok()?.chars() {
            let (mut token, mut cells) = visible(ch, row.ends_with(' '));
            if width + cells > COLUMNS {
                // A space at the end of a row would be invisible.
                if row.ends_with(' ') {
                    row.pop();
                    token.insert_str(0, "\\u{20}");
                    cells += 6;
                }
                rows.push(std::mem::replace(&mut row, CONTINUED.to_string()));
                width = 1;
                if rows.len() >= ROWS {
                    return None;
                }
            }
            row.push_str(&token);
            width += cells;
        }
        rows.push(row);
        if rows.len() > ROWS {
            return None;
        }
    }
    (!rows.is_empty()).then(|| rows.join("\n"))
}

/// Shows a character as itself only if it cannot hide, reorder or pass for
/// another. JSON already escapes backslashes, so `\u{...}` is unambiguous.
fn visible(ch: char, after_space: bool) -> (String, usize) {
    let cells = match ch {
        ' ' if after_space => 0,
        ' '..='~' | '\u{c0}'..='\u{17f}' => 1,
        // Kana, CJK ideographs, Hangul syllables and common CJK punctuation.
        '\u{3001}'
        | '\u{3002}'
        | '\u{3041}'..='\u{3096}'
        | '\u{30a1}'..='\u{30fc}'
        | '\u{4e00}'..='\u{9fff}'
        | '\u{ac00}'..='\u{d7a3}'
        | '！'
        | '，'
        | '：'
        | '；'
        | '？'
        | '（'
        | '）' => 2,
        _ => 0,
    };
    if cells > 0 {
        return (ch.to_string(), cells);
    }
    let escaped = ch.escape_unicode().to_string();
    let cells = escaped.len();
    (escaped, cells)
}

/// Runs the panel if this process was started for one, and returns its exit code.
/// Must be called on the main thread, before any async runtime starts.
pub fn run_if_requested() -> Option<i32> {
    (std::env::args_os().nth(1)? == FLAG).then(|| match show() {
        Some(()) => 0,
        None => 1,
    })
}

fn show() -> Option<()> {
    unsafe extern "C" {
        fn sky_guardian_prompt(proposal: *const std::ffi::c_char) -> bool;
    }
    let mut frame = Vec::new();
    std::io::stdin()
        .lock()
        .take(64 * 1024)
        .read_until(0, &mut frame)
        .ok()?;
    // A missing terminator means the proposal is incomplete.
    let frame = CString::from_vec_with_nul(frame).ok()?;
    let (check_id, text) = frame.to_str().ok()?.split_once('\n')?;
    let text = CString::new(text).ok()?;
    std::thread::spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        std::process::exit(1);
    });
    // SAFETY: a NUL-terminated string that outlives this synchronous call, which
    // runs on the main thread as AppKit requires.
    if !unsafe { sky_guardian_prompt(text.as_ptr()) } {
        return None;
    }
    let mut output = std::io::stdout().lock();
    output.write_all(check_id.as_bytes()).ok()?;
    output.flush().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proposal_text_is_shown_exactly() {
        let commands = [
            CommandPayload::Text {
                text: "a\u{202e}b  c\n打\\u{20}".into(),
            },
            CommandPayload::Click {
                button: "left".into(),
            },
        ];
        assert_eq!(
            render(&commands).unwrap(),
            concat!(
                r#"1. {"type":"computer.text","text":"a\u{202e}b \u{20}c\n打\\u{20}"}"#,
                "\n",
                r#"2. {"type":"computer.click","button":"left"}"#
            )
        );
    }

    /// Stands in for the panel process and returns the check's own ID.
    fn matching_answer(script: &str) -> impl Future<Output = std::io::Result<bool>> {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", script]);
        ask(command, "check-1", "proposal")
    }

    #[tokio::test]
    async fn matching_answer_approves_a_live_check() {
        assert!(while_live(|| true, matching_answer(r#"read -r id; printf %s "$id""#)).await);
    }

    #[tokio::test]
    async fn check_ending_while_the_panel_is_open_denies() {
        let started = std::time::Instant::now();
        let live = || started.elapsed() < Duration::from_millis(100);
        let answer = matching_answer(r#"read -r id; sleep 1; printf %s "$id""#);
        assert!(!while_live(live, answer).await);
    }
}
