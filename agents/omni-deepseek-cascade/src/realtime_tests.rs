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
    for (enabled, remaining) in [(false, 2), (true, 0)] {
        let mut scheduler = crate::orchestrator::SessionHandoff::new(enabled);
        let _prefix = scheduler.prepare(&client, &history, &cancel, true, remaining);
        assert!(tokio::time::timeout(Duration::from_millis(100), listener.accept()).await.is_err(),
            "unexpected parallel socket: enabled={enabled}, remaining={remaining}");
        assert!(scheduler.take_replacement().is_none());
    }
    // Positive control: the same scheduler opens one socket with permission and time.
    let mut scheduler = crate::orchestrator::SessionHandoff::new(true);
    let _prefix = scheduler.prepare(&client, &history, &cancel, true, 2);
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
