use crate::config::{AgentServerConfig, CliArgs};
use crate::cua_client::{CuaClient, CuaDeltaSink, CuaFrameInput, CuaStreamOutcome};
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_hdr_async, WebSocketStream};
use tokio_util::sync::CancellationToken;

type Socket = WebSocketStream<TcpStream>;
type Turn = JoinHandle<anyhow::Result<CuaStreamOutcome>>;

/// Two turns overlap on one connection. Cancelling the first must stop only that response, and
/// its late output must not reach the second.
#[tokio::test]
async fn realtime_provider_concurrent_turns() {
    tokio::time::timeout(Duration::from_secs(10), concurrent_turns())
        .await
        .expect("realtime scenario exceeded its deadline");
}

#[allow(clippy::result_large_err)]
async fn concurrent_turns() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/realtime", listener.local_addr().unwrap());
    let args = CliArgs::parse_from([
        "omni-deepseek-cascade",
        "--provider",
        "openai-compatible",
        "--cua-base-url",
        &url,
        "--cua-model",
        "fixture",
        "--voice-model",
        "none",
        "--env-file",
        "/dev/null",
    ]);
    let client = CuaClient::new(&AgentServerConfig::from_cli(args).unwrap()).unwrap();

    let CuaClient::Realtime(realtime) = client.clone() else { unreachable!() };
    let initial = realtime.clone();
    let warm = tokio::spawn(async move { initial.preconnect().await });
    let (stream, _) = listener.accept().await.unwrap();
    let mut uri = String::new();
    let mut socket = accept_hdr_async(stream, |request: &Request, response: Response| {
        uri = request.uri().to_string();
        Ok(response)
    })
    .await
    .unwrap();
    assert_eq!(uri, "/realtime?model=fixture");
    warm.await.unwrap().unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(50), socket.next()).await.is_err());
    let first_cancel = CancellationToken::new();
    let (resume, blocked) = tokio::sync::oneshot::channel();
    let (first, mut first_deltas) =
        start_turn_with_sink(&client, 1, "goal-one", first_cancel.clone(), Some(blocked));

    let first_tag = expect_create(&mut socket, &listener, "goal-one").await;
    send(&mut socket, created("resp_first", &first_tag)).await;
    send(&mut socket, delta("resp_first", "first-partial")).await;
    // The first turn is now streaming, so the client knows its response ID.
    assert_eq!(first_deltas.recv().await.as_deref(), Some("first-partial"));

    let (second, mut second_deltas) =
        start_turn(&client, 2, "goal-two", CancellationToken::new());
    let second_tag = expect_create(&mut socket, &listener, "goal-two").await;
    assert_ne!(first_tag, second_tag);
    assert!(!first.is_finished(), "the turns must overlap");
    send(&mut socket, created("resp_second", &second_tag)).await;

    // Turn eight has six summaries. The first possible switch is turn ten.
    let mut history = crate::cua_client::CuaConversationHistory::new("goal", 2);
    let frame = CuaFrameInput { width: 16, height: 16, capture_ntp_ms: 1, jpeg_bytes: vec![1] };
    for _ in 0..7 {
        history.record_completed_turn(&frame, "goal".into(), String::new(), "move1,1".into(), "dispatched");
    }
    let cancel = CancellationToken::new();
    for (enabled, first_attempt) in [(false, true), (true, false)] {
        let mut scheduler = crate::orchestrator::SessionHandoff::new(enabled);
        let _prefix = scheduler.prepare(&client, &history, &cancel, first_attempt);
        assert!(tokio::time::timeout(Duration::from_millis(100), listener.accept()).await.is_err(),
            "unexpected parallel socket: enabled={enabled}, first_attempt={first_attempt}");
        assert!(scheduler.take_replacement().is_none());
    }
    // Positive control: the same scheduler opens one socket with permission and time.
    let mut scheduler = crate::orchestrator::SessionHandoff::new(true);
    let _prefix = scheduler.prepare(&client, &history, &cancel, true);
    let mut replacement = scheduler.take_replacement().unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut next = tokio_tungstenite::accept_async(stream).await.unwrap();
    while !replacement.finished() {
        tokio::task::yield_now().await;
    }
    assert!(!replacement.try_install());
    first_cancel.cancel();
    let cancel = tokio::time::timeout(Duration::from_secs(2), next_event(&mut socket, &listener))
        .await
        .expect("blocked delta sink prevented targeted cancellation");
    assert_eq!(cancel["type"], "response.cancel");
    assert_eq!(cancel["response_id"], "resp_first");
    // Cancelling the provider must not drop an in-progress native write.
    assert!(!first.is_finished());
    resume.send(()).expect("pending delivery was dropped");
    assert_eq!(first_deltas.recv().await.as_deref(), Some("delivery completed"));
    // The server has not confirmed the cancellation, and the turn must not wait for it.
    let CuaStreamOutcome::Cancelled {
        partial_content,
        telemetry,
    } = first.await.unwrap().unwrap()
    else {
        panic!("the first turn must be cancelled");
    };
    assert_eq!(partial_content, "first-partial");
    assert_eq!(telemetry.turn_index, 1);

    send(&mut socket, delta("resp_first", "first-stale")).await;
    send(&mut socket, done("resp_first", &first_tag, "cancelled", "first-partial")).await;
    // A duplicate completion of the retired response must not break the live one.
    send(&mut socket, done("resp_first", &first_tag, "cancelled", "first-partial")).await;
    // A late error for the actual cancel must not invalidate the other turn.
    send(&mut socket, json!({"type":"error", "error":{"event_id":cancel["event_id"]}})).await;
    send(&mut socket, delta("resp_second", "second-only")).await;
    // Repeats the text already streamed, so it must not be delivered again.
    send(&mut socket, json!({"type":"response.output_text.done", "response_id":"resp_second",
        "event_id":"resp_second_text_done", "item_id":"resp_second_item", "output_index":0,
        "content_index":0, "text":"second-only"})).await;
    send(&mut socket, done("resp_second", &second_tag, "completed", "second-only")).await;

    let CuaStreamOutcome::Completed {
        raw_content,
        telemetry,
    } = second.await.unwrap().unwrap()
    else {
        panic!("the second turn must complete");
    };
    assert_eq!(raw_content, "second-only");
    assert_eq!(telemetry.turn_index, 2);
    // Both sinks are gone, so these channels end after the last delta.
    assert_eq!(second_deltas.recv().await.as_deref(), Some("second-only"));
    assert_eq!(second_deltas.recv().await, None);
    assert_eq!(first_deltas.recv().await, None);
    assert!(replacement.try_install());
    let (third, _sink) = start_turn(&client, 3, "goal-three", CancellationToken::new());
    // The first application message on the warmed transport must be the real next turn.
    let tag = expect_create(&mut next, &listener, "goal-three").await;
    send(&mut next, created("third", &tag)).await;
    send(&mut next, delta("third", "ok")).await;
    send(&mut next, done("third", &tag, "completed", "ok")).await;
    assert!(matches!(third.await.unwrap().unwrap(), CuaStreamOutcome::Completed { .. }));
}

fn start_turn(
    client: &CuaClient,
    index: usize,
    goal: &'static str,
    cancel: CancellationToken,
) -> (Turn, mpsc::UnboundedReceiver<String>) {
    start_turn_with_sink(client, index, goal, cancel, None)
}

struct TestSink {
    sender: mpsc::UnboundedSender<String>,
    blocked: Option<tokio::sync::oneshot::Receiver<()>>,
}

#[async_trait::async_trait]
impl CuaDeltaSink for TestSink {
    async fn on_delta(&mut self, text: &str) -> anyhow::Result<()> {
        self.sender.send(text.to_owned())?;
        if let Some(resume) = self.blocked.take() {
            resume.await?;
            self.sender.send("delivery completed".to_owned())?;
        }
        Ok(())
    }
}

fn start_turn_with_sink(
    client: &CuaClient,
    index: usize,
    goal: &'static str,
    cancel: CancellationToken,
    blocked: Option<tokio::sync::oneshot::Receiver<()>>,
) -> (Turn, mpsc::UnboundedReceiver<String>) {
    let client = client.clone();
    let (sender, receiver) = mpsc::unbounded_channel();
    let turn = tokio::spawn(async move {
        let frame = CuaFrameInput {
            width: 640,
            height: 360,
            capture_ntp_ms: 1,
            jpeg_bytes: vec![],
        };
        let mut sink = TestSink { sender, blocked };
        let messages = vec![json!({"role": "user", "content": goal})];
        client
            .stream_turn_with_thinking(index, &frame, messages, false, cancel, &mut sink)
            .await
    });
    (turn, receiver)
}

/// Checks a `response.create` and returns its turn tag.
async fn expect_create(socket: &mut Socket, listener: &TcpListener, goal: &str) -> String {
    let event = next_event(socket, listener).await;
    assert_eq!(event["type"], "response.create");
    assert_eq!(event["response"]["conversation"], "none");
    assert_eq!(event["response"]["tools"], json!([]));
    assert!(event["response"]["input"].to_string().contains(goal));
    let tag = event["event_id"].as_str().expect("turn tag").to_owned();
    assert!(!tag.is_empty());
    assert_eq!(event["response"]["metadata"]["turn"], tag.as_str());
    tag
}

/// Next client event on the shared connection. A second connection is a failure.
pub(crate) async fn next_event(socket: &mut Socket, listener: &TcpListener) -> Value {
    loop {
        let message = tokio::select! {
            _ = listener.accept() => panic!("turns must share one connection"),
            message = socket.next() => message.expect("client closed the socket").unwrap(),
        };
        match message {
            Message::Text(text) => return serde_json::from_str(text.as_str()).unwrap(),
            Message::Ping(_) | Message::Pong(_) => {}
            _ => panic!("unexpected client frame"),
        }
    }
}

pub(crate) async fn send(socket: &mut Socket, event: Value) {
    socket.send(Message::text(event.to_string())).await.unwrap();
}

#[tokio::test]
async fn realtime_rejects_a_frame_retired_during_handshake() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::Arc;

    tokio::time::timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", listener.local_addr().unwrap());
        let args = CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--env-file", "/dev/null",
        ]);
        let client = CuaClient::new(&AgentServerConfig::from_cli(args).unwrap()).unwrap();
        let CuaClient::Realtime(mut client) = client else { unreachable!() };
        let floor = Arc::new(AtomicI64::new(1));
        let current = floor.clone();
        client.frame_floor = Some(Arc::new(move || Some(current.load(Ordering::Acquire))));
        let request = |capture, image: &'static str| {
            let client = client.clone();
            tokio::spawn(async move {
                let frame = CuaFrameInput {
                    width: 640, height: 360, capture_ntp_ms: capture, jpeg_bytes: vec![],
                };
                let messages = vec![json!({"role":"user","content":[
                    {"type":"image_url","image_url":{"url":image}}
                ]})];
                let mut sink = crate::cua_client::FnDeltaSink(|_: &str| Ok(()));
                client.stream_turn_with_thinking(
                    1, &frame, messages, false, CancellationToken::new(), &mut sink,
                ).await
            })
        };
        let stale = request(1, "data:image/jpeg;base64,AAAA");
        let (stream, _) = listener.accept().await.unwrap();
        floor.store(2, Ordering::Release);
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        tokio::select! {
            _ = socket.next() => panic!("retired frame reached the provider"),
            result = stale => assert!(result.unwrap().is_err_and(|e| e.is::<crate::realtime_socket::RetiredFrame>())),
        }
        let fresh = request(2, "data:image/jpeg;base64,AQID");
        let tag = expect_create(&mut socket, &listener, "data:image/jpeg;base64,AQID").await;
        send(&mut socket, created("fresh", &tag)).await;
        send(&mut socket, delta("fresh", "ok")).await;
        send(&mut socket, done("fresh", &tag, "completed", "ok")).await;
        assert!(matches!(fresh.await.unwrap().unwrap(), CuaStreamOutcome::Completed { .. }));
    }).await.unwrap();
}

#[tokio::test]
async fn realtime_rejects_contradictory_output() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", listener.local_addr().unwrap());
        let args = CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--env-file", "/dev/null",
        ]);
        let config = AgentServerConfig::from_cli(args).unwrap();
        let mut outcomes = Vec::new();
        for id in ["start", "chunk", "tail", "failed", "cancelled", "details", "refusing", "refused", "part"] {
            let client = CuaClient::new(&config).unwrap();
            let (turn, mut deltas) = start_turn(&client, 1, "one", CancellationToken::new());
            let (stream, _) = listener.accept().await.unwrap();
            let ws = &mut tokio_tungstenite::accept_async(stream).await.unwrap();
            let tag = expect_create(ws, &listener, "one").await;
            let text = if id == "tail" { "press a" } else { "press a\n" };
            let mut start = created(id, &tag);
            let mut chunk = delta(id, text);
            let mut end = done(id, &tag, "completed", text);
            match id {
                "failed" | "cancelled" => start["response"]["status"] = json!(id),
                "details" => start["response"]["status_details"] = json!({"type":"failed"}),
                "start" => start["response"]["error"] = json!({"message":"private"}),
                "chunk" => chunk["error"] = json!({"message":"private"}),
                "tail" => end["response"]["output"][0]["content"][0]["refusal"] = json!("private"),
                _ => {}
            }
            send(ws, start).await;
            let refusal = match id {
                "refusing" => json!({"type":"response.refusal.delta", "response_id":id, "delta":"no"}),
                "refused" => json!({"type":"response.refusal.done", "response_id":id, "refusal":"no"}),
                "part" => json!({"type":"response.content_part.added", "response_id":id,
                                 "part":{"type":"refusal", "refusal":""}}),
                _ => Value::Null,
            };
            if !refusal.is_null() {
                send(ws, refusal).await;
            }
            send(ws, chunk).await;
            send(ws, end).await;
            let result = turn.await.unwrap();
            let mut delivered_line = false;
            while let Some(delta) = deltas.recv().await {
                delivered_line |= delta.contains('\n');
            }
            outcomes.push((result.is_err(), delivered_line));
        }
        assert_eq!(outcomes, [(true, false); 9]);
    }).await.unwrap();
}

#[tokio::test]
async fn realtime_text_finality_rejects_a_late_command() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", listener.local_addr().unwrap());
        let args = CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--env-file", "/dev/null",
        ]);
        let client = CuaClient::new(&AgentServerConfig::from_cli(args).unwrap()).unwrap();
        let (turn, mut deltas) = start_turn(&client, 1, "one", CancellationToken::new());
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let tag = expect_create(&mut socket, &listener, "one").await;
        send(&mut socket, created("x", &tag)).await;
        send(&mut socket, delta("x", "press a\n")).await;
        assert_eq!(deltas.recv().await.as_deref(), Some("press a\n"));
        send(&mut socket, json!({"type":"response.output_text.done", "response_id":"x",
            "event_id":"end", "item_id":"x_item", "output_index":0, "content_index":0,
            "text":"press a\n"})).await;
        send(&mut socket, delta("x", "press b\n")).await;
        send(&mut socket, done("x", &tag, "completed", "press a\n")).await;
        let result = turn.await.unwrap();
        assert_eq!(deltas.recv().await, None);
        assert!(result.is_err());
    }).await.unwrap();
}

/// Without `response.output_text.done`, the completed response is the only check on an
/// unterminated last line. A mismatch must fail the turn.
#[tokio::test]
async fn realtime_text_finality_rejects_a_mismatched_tail() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", listener.local_addr().unwrap());
        let args = CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--env-file", "/dev/null",
        ]);
        let client = CuaClient::new(&AgentServerConfig::from_cli(args).unwrap()).unwrap();
        let (turn, mut deltas) = start_turn(&client, 1, "one", CancellationToken::new());
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let tag = expect_create(&mut socket, &listener, "one").await;
        send(&mut socket, created("x", &tag)).await;
        // No newline: the command is still pending when the response ends.
        send(&mut socket, delta("x", "press a")).await;
        send(&mut socket, done("x", &tag, "completed", "press b")).await;
        let result = turn.await.unwrap();
        while let Some(text) = deltas.recv().await {
            assert_eq!(text, "press a", "the final text must not reach the sink");
        }
        assert!(result.is_err());
    }).await.unwrap();
}

#[tokio::test]
async fn realtime_guardian_requires_complete_review() {
    use sky_bridge_protocol::{guardian::Decision, CommandPayload};
    tokio::time::timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", listener.local_addr().unwrap());
        let args = CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--env-file", "/dev/null",
            "--guardian-endpoint", &url, "--guardian-model", "fixture",
        ]);
        let config = AgentServerConfig::from_cli(args).unwrap();
        let reviewer = crate::guardian::Reviewer::for_session(&config).unwrap().unwrap();
        let check = || {
            let guard = reviewer.bind("Type abc", CancellationToken::new());
            tokio::spawn(async move {
                guard.review(&[CommandPayload::Text { text: "abc".into() }]).await
            })
        };
        let first = check();
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let text = r#"{"decision":"allow"}"#;
        let mut first = Some(first);
        for (id, status, expected) in [
            ("first", "completed", Decision::Allow),
            ("second", "incomplete", Decision::Block),
            ("unknown_cancel", "completed", Decision::Block),
        ] {
            let turn = first.take().unwrap_or_else(check);
            let event = next_event(&mut socket, &listener).await;
            assert_eq!(event["response"]["tools"], json!([]));
            assert_eq!(event["response"]["conversation"], "none");
            let input = &event["response"]["input"];
            assert!(input.to_string().contains("Type abc"));
            assert!(!input.to_string().contains("input_image"));
            let tag = event["event_id"].as_str().unwrap();
            send(&mut socket, created(id, tag)).await;
            send(&mut socket, delta(id, text)).await;
            let mut end = done(id, tag, status, text);
            end["response"]["model"] = json!("fixture");
            if id == "unknown_cancel" {
                // This connection has never sent a cancellation. Even a matching
                // final answer cannot make an unattributed provider error safe.
                send(&mut socket, json!({"type":"error", "error":{"event_id":"skybridge-cancel-0"}})).await;
                // The client may already have closed the failed socket.
                let _ = socket.send(Message::text(end.to_string())).await;
            } else {
                send(&mut socket, end).await;
            }
            assert_eq!(turn.await.unwrap(), expected, "{id}");
        }

        // A new socket after the provider error. A failure claiming this review
        // with a different response ID must not be erased by a later allow.
        let turn = check();
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let event = next_event(&mut socket, &listener).await;
        let tag = event["event_id"].as_str().unwrap();
        send(&mut socket, created("review", tag)).await;
        send(&mut socket, delta("review", text)).await;
        send(&mut socket, done("never-issued", tag, "failed", "")).await;
        let mut end = done("review", tag, "completed", text);
        end["response"]["model"] = json!("fixture");
        let _ = socket.send(Message::text(end.to_string())).await;
        assert_eq!(turn.await.unwrap(), Decision::Block);
    }).await.unwrap();
}

const DUPLEX_SETTING: &str = "SKY_BRIDGE_REALTIME_DUPLEX_OBSERVATIONS";
const DUPLEX_HEADER: &str = "skybridge-extensions";
const DUPLEX_VERSION: &str = "duplex-observations.v1";

/// The opt-in is a launch setting, so each value gets its own process. Returns true inside it.
fn duplex_process(test: &str, settings: &[&str]) -> bool {
    if std::env::var_os("SKY_TEST_DUPLEX").is_some() {
        return true;
    }
    for setting in settings {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("realtime_tests::{test}")])
            .env("SKY_TEST_DUPLEX", "1")
            .env(DUPLEX_SETTING, setting)
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&result.stdout);
        assert!(result.status.success() && output.contains("1 passed"), "{setting}: {output}");
    }
    false
}

/// One session with an unfinished reply on a loopback provider.
struct DuplexSession {
    provider: TcpListener,
    socket: Socket,
    offered: Option<String>,
    tag: String,
    sim: sky_bridge_protocol::sim_client::SkyBridgeSimClient,
    handle: sky_bridge_protocol::SessionHandle,
    server: JoinHandle<()>,
}

impl DuplexSession {
    #[allow(clippy::result_large_err)]
    async fn start(supported: bool) -> Self {
        use sky_bridge_protocol::sim_client::{
            RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient,
        };
        let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/realtime", provider.local_addr().unwrap());
        let config = AgentServerConfig::from_cli(CliArgs::parse_from([
            "agent", "--provider", "openai-compatible", "--cua-base-url", &url,
            "--cua-model", "fixture", "--voice-model", "none", "--no-model-trace",
            "--api-key", "loopback-only", "--env-file", "/dev/null",
        ]))
        .unwrap();
        let (router, _backend, tracker) = crate::build_router(config, true).unwrap();
        let tracker = tracker.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let sim = SkyBridgeSimClient::connect(
            SimConnectOptions { base_url, ..SimConnectOptions::default() },
            std::sync::Arc::new(RecordingActionExecutor::default()),
        )
        .await
        .unwrap();
        let handle = loop {
            if let Some(handle) = tracker.open_sessions().pop() {
                break handle;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let shade = vec![40u8; 640 * 360 * 3];
        sim.send_video_frame_rgb24(640, 360, &shade, None).await.unwrap();
        while handle.latest_frame().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sim.send_text_prompt("Press F1").await.unwrap();

        let (stream, _) = provider.accept().await.unwrap();
        let mut offered = None;
        let mut socket = accept_hdr_async(stream, |request: &Request, mut response: Response| {
            offered = request
                .headers()
                .get(DUPLEX_HEADER)
                .map(|value| value.to_str().unwrap().to_owned());
            if supported {
                response.headers_mut().insert(DUPLEX_HEADER, DUPLEX_VERSION.parse().unwrap());
            }
            Ok(response)
        })
        .await
        .unwrap();
        let tag = expect_create(&mut socket, &provider, "Press F1").await;
        send(&mut socket, created("live", &tag)).await;
        // An unfinished line keeps the reply active without dispatching anything.
        send(&mut socket, delta("live", "press ")).await;
        Self { provider, socket, offered, tag, sim, handle, server }
    }

    /// Shows a new screen and returns its capture time once the session has it.
    async fn show(&self, shade: u8) -> i64 {
        // Clear any interruption fence, which ends 51 ms after the last frame.
        tokio::time::sleep(Duration::from_millis(80)).await;
        let rgb = vec![shade; 640 * 360 * 3];
        let shown = self.sim.send_video_frame_rgb24(640, 360, &rgb, None).await.unwrap();
        while self.handle.latest_frame().is_none_or(|frame| frame.capture_ntp_ms < shown) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        shown
    }

    async fn next(&mut self, what: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(3), next_event(&mut self.socket, &self.provider))
            .await
            .unwrap_or_else(|_| panic!("the provider never got {what}"))
    }

    async fn silent(&mut self, why: &str) {
        let early = tokio::time::timeout(
            Duration::from_millis(1_200),
            next_event(&mut self.socket, &self.provider),
        )
        .await;
        assert!(early.is_err(), "{why}: {}", early.unwrap()["type"]);
    }

    /// Checks one observation against the exact response and screen, and returns its ID.
    async fn observation(&mut self, capture: i64) -> String {
        let event = self.next("a screen update during active output").await;
        assert_eq!(event["type"], "skybridge.observation");
        assert_eq!(event["response_id"], "live");
        assert_eq!(event["capture_ntp_ms"], capture);
        assert_eq!((&event["width"], &event["height"]), (&json!(640), &json!(360)));
        // Base64 of the JPEG start marker.
        assert!(event["image_url"].as_str().unwrap().starts_with("data:image/jpeg;base64,/9j/"));
        event["event_id"].as_str().unwrap().to_owned()
    }

    async fn accept(&mut self, observation: &str) {
        send(&mut self.socket, json!({
            "type": "skybridge.observation.accepted", "event_id": format!("ack_{observation}"),
            "response_id": "live", "observation_id": observation,
        }))
        .await;
    }

    async fn close(self) {
        let _ = self.sim.close().await;
        self.server.abort();
    }
}

/// The screen changes while a reply is still streaming. The provider gets the newest picture for
/// that reply, one at a time, and none once the text is final.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplex_observation_updates_the_active_response() {
    if !duplex_process("duplex_observation_updates_the_active_response", &["1"]) {
        return;
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut session = DuplexSession::start(true).await;
        let shown = session.show(90).await;
        let first = session.observation(shown).await;
        assert_eq!(session.offered.as_deref(), Some(DUPLEX_VERSION));

        // Without an acknowledgement, screens replace each other locally.
        session.show(120).await;
        session.show(150).await;
        let newest = session.show(180).await;
        session.silent("a second update was sent before the first was accepted").await;
        session.accept(&first).await;
        let second = session.observation(newest).await;
        assert_ne!(first, second);
        session.accept(&second).await;

        send(&mut session.socket, delta("live", "f1\n")).await;
        send(&mut session.socket, json!({"type":"response.output_text.done", "response_id":"live",
            "event_id":"live_text_done", "item_id":"live_item", "output_index":0,
            "content_index":0, "text":"press f1\n"})).await;
        // Ping and pong prove that the client has read the final text.
        session.socket.send(Message::Ping(Default::default())).await.unwrap();
        while !matches!(session.socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        session.show(210).await;
        session.silent("an update followed the final text").await;
        let end = done("live", &session.tag, "completed", "press f1\n");
        send(&mut session.socket, end).await;
        // Keep the video running past the fence that follows the action.
        for step in 0..8 {
            session.show(60 + step * 20).await;
        }
        // The next turn is an ordinary request on the same connection.
        assert_eq!(session.next("the next turn").await["type"], "response.create");
        session.close().await;
    })
    .await
    .unwrap();
}

/// Neither the setting nor the provider's support is enough alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplex_observation_needs_opt_in_and_support() {
    if !duplex_process("duplex_observation_needs_opt_in_and_support", &["0", "1"]) {
        return;
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        let opted_in = std::env::var(DUPLEX_SETTING).unwrap() == "1";
        let mut session = DuplexSession::start(!opted_in).await;
        assert_eq!(session.offered.as_deref(), opted_in.then_some(DUPLEX_VERSION));
        session.show(90).await;
        session.silent("an update was sent without negotiation").await;
        session.close().await;
    })
    .await
    .unwrap();
}

/// An accepted update frees the slot, but physical input or a cancelled turn has already
/// withdrawn permission to send this response another picture.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplex_observation_stops_after_interruption_or_cancellation() {
    if !duplex_process("duplex_observation_stops_after_interruption_or_cancellation", &["1"]) {
        return;
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        for cancelled in [false, true] {
            let mut session = DuplexSession::start(true).await;
            let shown = session.show(90).await;
            let first = session.observation(shown).await;
            if cancelled {
                session.sim.send_text_prompt("  ").await.unwrap();
                let cancel = session.next("the cancellation").await;
                assert_eq!(cancel["type"], "response.cancel");
                assert_eq!(cancel["response_id"], "live");
            } else {
                let epoch = session.handle.input_epoch();
                session.sim.send_input_nack().await.unwrap();
                while session.handle.input_epoch() == epoch {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            session.accept(&first).await;
            session.show(150).await;
            session.silent("a retired response got another picture").await;
            session.close().await;
        }
    })
    .await
    .unwrap();
}

pub(crate) fn created(id: &str, tag: &str) -> Value {
    json!({
        "type": "response.created",
        "event_id": format!("{id}_created"),
        "response": {
            "id": id, "object": "realtime.response", "status": "in_progress",
            "metadata": {"turn": tag}, "output": []
        }
    })
}

pub(crate) fn delta(id: &str, text: &str) -> Value {
    json!({
        "type": "response.output_text.delta",
        "event_id": format!("{id}_{text}"),
        "response_id": id,
        "item_id": format!("{id}_item"),
        "output_index": 0,
        "content_index": 0,
        "delta": text
    })
}

pub(crate) fn done(id: &str, tag: &str, status: &str, text: &str) -> Value {
    let item_status = if status == "completed" { "completed" } else { "incomplete" };
    json!({
        "type": "response.done",
        "event_id": format!("{id}_done"),
        "response": {
            "id": id, "object": "realtime.response", "status": status,
            "metadata": {"turn": tag},
            "output": [{
                "id": format!("{id}_item"), "type": "message", "role": "assistant",
                "status": item_status,
                "content": [{"type": "output_text", "text": text}]
            }]
        }
    })
}
