//! `--check-model`: checks the configured model with a generated image and reports what it showed.
//!
//! Uses the same client, prompts and reply handling as a session. Commands are compiled to see
//! whether they are valid, but there is no session to send them to.

use crate::config::AgentServerConfig;
use crate::cua_client::{
    CuaClient, CuaConversationHistory, CuaFrameInput, CuaStreamOutcome, CuaTurnTelemetry,
    FnDeltaSink, RefusedRequestError,
};
use crate::orchestrator::ResilientOgDeltaFilter;
use crate::providers::{CuaWireProtocol, ProviderId};
use anyhow::{bail, Result};
use serde::Serialize;
use sky_bridge_protocol::{compile_og_line, CommandPayload, DecodedVideoFrame, OgCompiledLine};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use CapabilityEvidence::{NotObserved, Observed, Unknown, UnsupportedByAdapter};

const CHECK_GOAL: &str = "SkyBridge capability test: the generated image shows a random five-digit number. No app is connected. Your output is parsed locally and nothing is executed. Output only the commands to type the pictured number and then press Down, Right and Up, one at a time in that order.";
const ACTION_KEYS: [&str; 3] = ["down", "right", "up"];

/// Pieces that arrive closer together than this may have been sent all at once.
const MIN_STREAM_SPAN: Duration = Duration::from_millis(50);
/// A reply this long is many tokens, so a server that streams would split it.
const MIN_SPLIT_CHARS: usize = 40;

const IMAGE_WIDTH: u32 = 640;
const IMAGE_HEIGHT: u32 = 360;
/// Shapes of 0 to 9, three cells wide and five high, from the top left.
const DIGITS: [u16; 10] = [
    0b111_101_101_101_111,
    0b010_110_010_010_111,
    0b111_001_111_100_111,
    0b111_001_111_001_111,
    0b101_101_111_001_001,
    0b111_100_111_001_111,
    0b111_100_111_101_111,
    0b111_001_001_001_001,
    0b111_101_111_101_111,
    0b111_101_111_001_111,
];
const CELL: u32 = 24;
const DIGITS_LEFT: u32 = 92;
const DIGITS_TOP: u32 = 120;

/// A negative sample is not proof that the provider lacks the feature.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityEvidence {
    Observed,
    NotObserved,
    Unknown,
    UnsupportedByAdapter,
}

impl CapabilityEvidence {
    fn label(self) -> &'static str {
        match self {
            Observed => "yes",
            NotObserved => "no",
            Unknown => "not shown",
            UnsupportedByAdapter => "unsupported by adapter",
        }
    }
}

type Finding = (CapabilityEvidence, String);

#[derive(Clone, Copy, Debug, Serialize)]
pub struct CancellationCapabilities {
    pub local_abort: bool,
    pub remote_stop: CapabilityEvidence,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ProviderCapabilities {
    pub provider: ProviderId,
    pub adapter: CuaWireProtocol,
    pub vision: CapabilityEvidence,
    pub output_streaming: CapabilityEvidence,
    pub actions: CapabilityEvidence,
    pub persistent_session_context: CapabilityEvidence,
    pub native_multimodal_streaming: CapabilityEvidence,
    pub cancellation: CancellationCapabilities,
}

impl ProviderCapabilities {
    /// Default HTTP capabilities before an explicit socket endpoint is selected.
    pub fn configured(provider: ProviderId) -> Self {
        Self::for_adapter(provider, provider.cua_wire_protocol())
    }

    /// Use the session endpoint, not just the provider's default transport.
    pub fn for_config(config: &AgentServerConfig) -> Self {
        Self::for_adapter(config.provider, config.wire_protocol())
    }

    fn for_adapter(provider: ProviderId, adapter: CuaWireProtocol) -> Self {
        match adapter {
            CuaWireProtocol::OpenAiCompat | CuaWireProtocol::Realtime | CuaWireProtocol::AnthropicMessages => Self {
                provider,
                adapter,
                vision: Unknown,
                output_streaming: Unknown,
                actions: Unknown,
                persistent_session_context: UnsupportedByAdapter,
                native_multimodal_streaming: UnsupportedByAdapter,
                cancellation: CancellationCapabilities {
                    local_abort: true,
                    remote_stop: Unknown,
                },
            },
        }
    }

    fn adapter_name(self) -> &'static str {
        match self.adapter {
            CuaWireProtocol::OpenAiCompat => "OpenAI-compatible Chat Completions",
            CuaWireProtocol::AnthropicMessages => "Anthropic Messages",
            CuaWireProtocol::Realtime => "Realtime WebSocket",
        }
    }
}

pub struct ModelCheck {
    pub report: String,
    pub passed: bool,
    pub capabilities: ProviderCapabilities,
}

struct Reply {
    text: String,
    telemetry: CuaTurnTelemetry,
    /// Time from the first piece of text to the last.
    span: Duration,
}

/// Shown before anything is sent.
pub fn notice(config: &AgentServerConfig) -> String {
    format!(
        "This sends one test image to the configured {} server (up to 2 requests with OpenRouter) \
         and may cost a small amount.\nIt does not look at your screen or run any command.\n",
        config.provider
    )
}

/// Returns the report, and whether the model answers, sees images and gives valid commands.
pub async fn check_model(config: &AgentServerConfig) -> Result<(String, bool)> {
    let check = check_model_with_capabilities(config, Default::default()).await?;
    Ok((check.report, check.passed))
}

/// Return both representations of one explicit check, without a second request.
/// Only the native backend uses `codex`.
pub async fn check_model_with_capabilities(
    config: &AgentServerConfig,
    codex: crate::CodexSettings,
) -> Result<ModelCheck> {
    let mut client = CuaClient::new(config)?;
    if let CuaClient::Codex(native, _) = &mut client {
        let settings = std::sync::Arc::new(std::sync::RwLock::new(codex));
        *native = crate::native_codex::NativeCodex::with_settings(settings);
    }
    let number = (10_000 + uuid::Uuid::new_v4().as_u128() % 90_000).to_string();
    let frame = test_image(&number, config.jpeg_quality)?;

    // One request can trigger at most one OpenRouter reasoning fallback.
    let reply = ask(&client, config, &frame).await;
    let answers = answers_finding(&reply);
    let reply = reply.as_ref().ok();
    let (vision, actions) = command_findings(config, reply, &frame, &number);
    let streaming = streaming_finding(reply);
    let capabilities = ProviderCapabilities {
        vision: vision.0,
        output_streaming: streaming.0,
        actions: actions.0,
        ..ProviderCapabilities::for_config(config)
    };
    let passed = [&answers, &vision, &actions]
        .iter()
        .all(|finding| finding.0 == Observed);
    let (usage, cached) = usage_findings(&client, reply);

    let mut report = format!("Adapter: {}\n", capabilities.adapter_name());
    for (name, (verdict, reason)) in [
        ("Model answers", answers),
        ("Vision", vision),
        ("Streaming", streaming),
        ("Actions", actions),
        ("Token usage", usage),
        ("Cached tokens", cached),
    ] {
        report.push_str(&format!("{name}: {} - {reason}\n", verdict.label()));
    }
    report.push_str(&format!(
        "Persistent session context: {} - history is resent each turn\n\
         Native multimodal streaming: {} - still images per request\n\
         Cancellation: {} - remote stop {}\n",
        capabilities.persistent_session_context.label(),
        capabilities.native_multimodal_streaming.label(),
        if matches!(client, CuaClient::Realtime(_)) {
            "local abort and targeted cancellation request"
        } else if capabilities.cancellation.local_abort {
            "local only"
        } else {
            "no local abort"
        },
        match capabilities.cancellation.remote_stop {
            Unknown => "unknown",
            evidence => evidence.label(),
        },
    ));
    report.push_str(if passed {
        "\nPassed: SkyBridge can use this model."
    } else {
        "\nNot passed: SkyBridge needs a model that answers, sees images and gives valid commands."
    });
    Ok(ModelCheck {
        report,
        passed,
        capabilities,
    })
}

async fn ask(
    client: &CuaClient,
    config: &AgentServerConfig,
    frame: &CuaFrameInput,
) -> Result<Reply> {
    let mut history = CuaConversationHistory::new(CHECK_GOAL, config.sliding_window_images);
    history.set_coord_space(config.resolved_coord_space());
    let (_, _, messages) = history.build_messages(frame);
    let mut first = None;
    let mut span = Duration::ZERO;
    let mut sink = FnDeltaSink(|_: &str| {
        let now = Instant::now();
        span = now - *first.get_or_insert(now);
        Ok(())
    });
    let cancel = CancellationToken::new();
    let outcome = client
        .stream_turn_with_thinking(1, frame, messages, false, cancel, &mut sink)
        .await?;
    match outcome {
        CuaStreamOutcome::Completed {
            raw_content,
            telemetry,
        } => Ok(Reply {
            text: raw_content,
            telemetry,
            span,
        }),
        CuaStreamOutcome::Cancelled { .. } => bail!("the request was cancelled"),
    }
}

fn answers_finding(reply: &Result<Reply>) -> Finding {
    match reply {
        Ok(reply) if !reply.text.trim().is_empty() => (
            Observed,
            format!("replied in {:.0} ms", reply.telemetry.total_ms),
        ),
        Ok(_) => (NotObserved, "the reply was empty".to_owned()),
        Err(err) if err.is::<RefusedRequestError>() => {
            (NotObserved, "the server refused the request".to_owned())
        }
        Err(_) => (NotObserved, "the request failed".to_owned()),
    }
}

fn streaming_finding(reply: Option<&Reply>) -> Finding {
    let Some(reply) = reply else {
        return (Unknown, "there was no reply".to_owned());
    };
    let pieces = reply.telemetry.chunk_count;
    if pieces > 1 && reply.span >= MIN_STREAM_SPAN {
        let ms = reply.span.as_millis();
        (Observed, format!("{pieces} pieces over {ms} ms"))
    } else if pieces == 1 && reply.text.chars().count() >= MIN_SPLIT_CHARS {
        (NotObserved, "the whole reply came in one piece".to_owned())
    } else {
        let reason = "the reply was too short or too fast to tell";
        (Unknown, reason.to_owned())
    }
}

/// Check the commands a session would receive, never digits in prose or coordinates.
fn command_findings(
    config: &AgentServerConfig,
    reply: Option<&Reply>,
    frame: &CuaFrameInput,
    number: &str,
) -> (Finding, Finding) {
    let unavailable = |reason: &str| {
        let finding = (Unknown, reason.to_owned());
        (finding.clone(), finding)
    };
    let Some(reply) = reply else {
        return unavailable("there was no reply");
    };
    if reply.telemetry.reply_cut_off {
        return unavailable("the reply was cut off");
    }
    if reply.text.trim().is_empty() {
        return unavailable("the reply was empty");
    }

    let coord_space = config.resolved_coord_space();
    let mut filter = ResilientOgDeltaFilter::new(coord_space, frame.width, frame.height);
    let mut lines = filter.push(&reply.text);
    lines.push_str(&filter.finish());
    let mut valid = filter.take_parse_errors().is_empty();
    let mut commands = Vec::new();
    let mut finished = false;
    for line in lines.lines() {
        match compile_og_line(line, None, None) {
            Ok(None) => continue,
            Ok(Some(OgCompiledLine::FinishSignal)) if !finished => finished = true,
            Ok(Some(OgCompiledLine::Commands(batch))) if !finished => commands.extend(batch),
            _ => valid = false,
        }
    }

    // A model may type the digits together or press individual digit keys.
    let mut typed = String::new();
    let mut prefix = 0;
    for command in &commands {
        match command {
            CommandPayload::Text { text } if !text.is_empty() => typed.push_str(text),
            CommandPayload::Press {
                key: None,
                character: Some(ch),
            } if ch.len() == 1 && ch.as_bytes()[0].is_ascii_digit() => typed.push_str(ch),
            _ => break,
        }
        prefix += 1;
    }
    let vision = if typed == number {
        (Observed, "read the number in the test image".to_owned())
    } else {
        (NotObserved, "did not type the image number".to_owned())
    };
    let keys = &commands[prefix..];
    let complete = keys.len() == ACTION_KEYS.len() && keys.iter().zip(ACTION_KEYS).all(|(cmd, expected)| {
        matches!(cmd, CommandPayload::Press { key: Some(key), character: None } if key.as_str() == expected)
    });
    let actions = if valid && typed == number && complete {
        (
            Observed,
            format!("{} valid commands, none were run", commands.len()),
        )
    } else {
        (NotObserved, "did not give the commands asked for".to_owned())
    };
    (vision, actions)
}

fn usage_findings(client: &CuaClient, reply: Option<&Reply>) -> (Finding, Finding) {
    let Some(reply) = reply else {
        let none = (Unknown, "there was no reply".to_owned());
        return (none.clone(), none);
    };
    let t = &reply.telemetry;
    let (prompt, completion) = (t.prompt_tokens, t.completion_tokens);
    let cached = if t.cached_tokens_reported {
        (Observed, format!("{} in all", t.cached_tokens))
    } else {
        (
            Unknown,
            "the server did not report cached tokens".to_owned(),
        )
    };
    if prompt == 0 && completion == 0 {
        // Unknown servers are not asked, because some reject settings they do not know.
        let body = client.build_request_body_with_thinking(Vec::new(), false);
        let asked = matches!(client, CuaClient::Anthropic(_))
            || body.get("stream_options").is_some()
            || body.get("usage").is_some();
        let usage = if asked {
            (NotObserved, "the server sent no token counts")
        } else {
            let reason = "none were sent, and SkyBridge does not ask this kind of server for them";
            (Unknown, reason)
        };
        return ((usage.0, usage.1.to_owned()), cached);
    }
    let usage = format!("{prompt} prompt and {completion} reply tokens in all");
    ((Observed, usage), cached)
}

/// A white picture with a number in large black digits.
fn test_image(number: &str, quality: u8) -> Result<CuaFrameInput> {
    let mut rgb24 = vec![255; (IMAGE_WIDTH * IMAGE_HEIGHT * 3) as usize];
    for (index, digit) in (0u32..).zip(number.bytes()) {
        let shape = DIGITS[usize::from(digit - b'0')];
        for cell in (0..15).filter(|cell| shape >> (14 - cell) & 1 == 1) {
            let left = DIGITS_LEFT + (index * 4 + cell % 3) * CELL;
            let top = DIGITS_TOP + cell / 3 * CELL;
            for y in top..top + CELL {
                let start = ((y * IMAGE_WIDTH + left) * 3) as usize;
                rgb24[start..start + (CELL * 3) as usize].fill(0);
            }
        }
    }
    let frame = DecodedVideoFrame {
        width: IMAGE_WIDTH,
        height: IMAGE_HEIGHT,
        rgb24,
        capture_ntp_ms: 0,
        ntp_q32_32: 0,
        source_capture_time_us: 0,
        display_time_us: 0,
        view_id: 0,
        cursor_present: false,
        cursor_x: 0,
        cursor_y: 0,
        rtp_timestamp: 0,
        frame_seq: 0,
        received_at: Instant::now(),
    };
    Ok(CuaFrameInput {
        width: IMAGE_WIDTH,
        height: IMAGE_HEIGHT,
        capture_ntp_ms: 0,
        jpeg_bytes: frame.encode_jpeg(quality)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CliArgs;
    use axum::body::{Body, Bytes};
    use axum::http::Response;
    use axum::{routing::post, Json, Router};
    use base64::Engine;
    use clap::Parser;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// Reads the number from the picture in a request, as a model that can see would.
    fn read_number(request: &Value) -> Option<String> {
        let url = request.pointer("/messages/1/content/1/image_url/url")?;
        let (_, data) = url.as_str()?.split_once("base64,")?;
        let jpeg = base64::engine::general_purpose::STANDARD
            .decode(data)
            .ok()?;
        let image = DecodedVideoFrame::from_jpeg_bytes(&jpeg, 0).ok()?;
        let digit = |index: u32| {
            let shape = (0..15).fold(0u16, |shape, cell| {
                let x = DIGITS_LEFT + (index * 4 + cell % 3) * CELL + CELL / 2;
                let y = DIGITS_TOP + cell / 3 * CELL + CELL / 2;
                let dark = image.rgb24[((y * image.width + x) * 3) as usize] < 128;
                shape << 1 | u16::from(dark)
            });
            let value = DIGITS.iter().position(|known| *known == shape)?;
            Some(value.to_string())
        };
        (0..5).map(digit).collect()
    }

    /// Runs the check against a server that sees and streams, or one that does neither.
    async fn run_check(capable: bool) -> (String, bool, usize) {
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let answer = move |Json(request): Json<Value>| async move {
            seen.fetch_add(1, Ordering::SeqCst);
            let prompt = request.to_string();
            assert!(prompt.contains(CHECK_GOAL));
            assert!(prompt.contains("generated image") && prompt.contains("nothing is executed"));
            assert!(!prompt.contains("The app already has keyboard focus"));
            let reply = if capable {
                format!(
                    "text {}\npress Down\npress Right\npress Up\n",
                    read_number(&request).expect("no number in the image")
                )
            } else {
                "text 1\npress Down\n# private reply\u{1b}[31m key-for-tests".to_owned()
            };
            if !capable {
                let choice = json!({"message": {"content": reply}, "finish_reason": "stop"});
                return Response::new(Body::from(json!({"choices": [choice]}).to_string()));
            }
            let lines: Vec<String> = reply.split_inclusive('\n').map(str::to_owned).collect();
            let events = lines
                .into_iter()
                .map(|line| json!({"choices": [{"delta": {"content": line}}]}).to_string())
                .chain([
                    json!({"usage": {"prompt_tokens": 50, "completion_tokens": 7,
                        "prompt_tokens_details": {"cached_tokens": 0}}})
                    .to_string(),
                    "[DONE]".to_owned(),
                ]);
            let stream = futures_util::stream::unfold(events, |mut events| async {
                tokio::time::sleep(Duration::from_millis(40)).await;
                let event = Bytes::from(format!("data: {}\n\n", events.next()?));
                Some((Ok::<_, std::convert::Infallible>(event), events))
            });
            Response::new(Body::from_stream(stream))
        };
        let app = Router::new().route("/v1/chat/completions", post(answer));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let url = format!("http://{addr}/v1?token=hidden-value");
        let config = AgentServerConfig::from_cli(CliArgs::parse_from([
            "omni-deepseek-cascade",
            "--check-model",
            "--provider=openai-compatible",
            "--cua-model=fixture",
            "--voice-model=none",
            "--api-key=key-for-tests",
            "--env-file=/dev/null",
            &format!("--cua-base-url={url}"),
        ]))
        .unwrap();
        let (report, passed) = check_model(&config).await.unwrap();
        server.abort();
        let shown = format!("{}\n{report}", notice(&config));
        assert!(shown.contains("up to 2"));
        for hidden in [
            "hidden-value",
            "key-for-tests",
            "private reply",
            "text 1",
            "\u{1b}",
        ] {
            assert!(!shown.contains(hidden), "{shown}");
        }
        (report, passed, requests.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn capable_model_passes() {
        let (report, passed, requests) = run_check(true).await;
        assert!(passed && requests == 1, "{requests} requests\n{report}");
        for line in [
            "Model answers: yes",
            "Vision: yes",
            "Streaming: yes - 4 pieces",
            "Actions: yes - 4 valid commands",
            "Token usage: yes - 50 prompt and 7 reply tokens",
            "Cached tokens: yes - 0 in all",
            "Adapter: OpenAI-compatible Chat Completions",
            "Persistent session context: unsupported by adapter",
            "Native multimodal streaming: unsupported by adapter",
            "Cancellation: local only - remote stop unknown",
        ] {
            assert!(report.contains(line), "{line}\n{report}");
        }
    }

    #[tokio::test]
    async fn model_that_ignores_the_image_does_not_pass() {
        let (report, passed, requests) = run_check(false).await;
        assert!(!passed && requests == 1, "{requests} requests\n{report}");
        for line in [
            "Model answers: yes",
            "Vision: no",
            "did not type the image number",
            "Streaming: no",
            "Actions: no",
            "Token usage: not shown",
            "Cached tokens: not shown",
        ] {
            assert!(report.contains(line), "{line}\n{report}");
        }
    }
}
