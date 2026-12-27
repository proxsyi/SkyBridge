//! `cargo run --release -p omni-deepseek-cascade --example reaction_bench -- --offline`
//! runs one scripted loopback trial with one bootstrap and at most two scripted
//! model requests. `--model-port PORT --model NAME` instead sends up to two
//! keyless requests to a dedicated local vision model. Requires SSE and pixel
//! coordinates. This caps local HTTP sends, not downstream usage or billing.
//! `--server-port PORT` instead connects to an
//! independently configured local test server. That server controls the model,
//! request count, optional notes storage and any upstream costs. Only use an
//! isolated test server with note saving disabled. No desktop input is sent.
//! Unsupported commands (including sleep/wait) fail scoring. Protocol errors
//! exit nonzero; count those trials as failures even without a JSON report.
//! Time is from synthetic cue reveal (before prompt) to first green RGB render,
//! including frame pacing, not monitor presentation or proof of model identity.
mod fixture;
mod relay;
mod run;
mod surface;

use anyhow::{ensure, Result};
use std::io::{self, IsTerminal};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let seed = uuid::Uuid::new_v4().as_u128();
    let target = (64 + (seed % 512) as i32, 64 + ((seed >> 16) % 232) as i32);
    let delay = 100 + ((seed >> 32) % 401) as u64;
    let server;
    let mut selected = None;
    let (mode, port, ticket) = match args.as_slice() {
        [flag] if flag == "--offline" => {
            server = fixture::start(target, false).await?;
            (
                "scripted-loopback",
                server.port,
                Some(server.ticket.clone()),
            )
        }
        [flag, value, option, model] if flag == "--model-port" && option == "--model" => {
            let port: std::num::NonZeroU16 = value.parse()?;
            relay::validate(model)?;
            ensure!(io::stdin().is_terminal(), "interactive approval required");
            eprintln!("Send synthetic images and prompts to http://127.0.0.1:{port}/v1/chat/completions for {model}? Use only a stateless, tool-free server. At most two local requests; downstream costs are not capped. Type RUN {port} {model} to proceed.");
            let mut answer = String::new();
            io::stdin().read_line(&mut answer)?;
            ensure!(
                answer.trim_end_matches(['\r', '\n']) == format!("RUN {port} {model}"),
                "cancelled"
            );
            server = fixture::local(port, model).await?;
            selected = Some(model);
            ("local-model", server.port, Some(server.ticket.clone()))
        }
        [flag, value] if flag == "--server-port" => {
            let port: u16 = value.parse()?;
            ensure!(
                port != 0 && io::stdin().is_terminal(),
                "interactive approval required"
            );
            eprintln!("Send synthetic frames and a click instruction to 127.0.0.1:{port}? Use only an isolated server with notes disabled. It may make multiple paid model requests. Type RUN {port} to proceed.");
            let mut answer = String::new();
            io::stdin().read_line(&mut answer)?;
            ensure!(
                answer.trim_end_matches(['\r', '\n']) == format!("RUN {port}"),
                "cancelled"
            );
            ("external-loopback", port, None)
        }
        _ => {
            anyhow::bail!("choose --offline, --model-port PORT --model NAME or --server-port PORT")
        }
    };
    let result = run::trial(port, ticket, target, delay)
        .await
        .map_err(|_| anyhow::anyhow!("simulator trial failed"))?;
    println!(
        "{}",
        serde_json::json!({"mode": mode, "requested_model": selected, "target": target, "delay_ms": delay, "result": result, "success": result.success()})
    );
    ensure!(result.success(), "reaction criteria not met");
    Ok(())
}

#[tokio::test]
async fn fixture_allowance_is_shared_and_never_refunded() -> anyhow::Result<()> {
    use axum::{http::StatusCode, routing::post, Router};
    let app = Router::new().route("/test", post(|| async { StatusCode::SERVICE_UNAVAILABLE }));
    let app = fixture::limited(app, "/test", "internal".to_owned(), 2);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/test", listener.local_addr()?);
    let task = tokio::spawn(async move { axum::serve(listener, app).await });
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    assert_eq!(
        http.post(&url).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let send = || http.post(&url).bearer_auth("internal").send();
    let (a, b, c) = tokio::join!(send(), send(), send());
    let mut statuses = [a?.status(), b?.status(), c?.status()];
    statuses.sort();
    assert_eq!(
        statuses,
        [
            StatusCode::UNAUTHORIZED,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::SERVICE_UNAVAILABLE
        ]
    );
    assert_eq!(send().await?.status(), StatusCode::UNAUTHORIZED);
    task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loopback_model_gets_only_pinned_synthetic_requests() -> Result<()> {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let script = fixture::script((320, 180), false);
    let upstream = script.layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let tx = tx.clone();
            async move {
                let (parts, body) = req.into_parts();
                let data = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
                let json: serde_json::Value = serde_json::from_slice(&data).unwrap();
                tx.send((parts.headers.contains_key("authorization"), json))
                    .unwrap();
                next.run(axum::extract::Request::from_parts(parts, data.into()))
                    .await
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port().try_into()?;
    let task = tokio::spawn(async move { axum::serve(listener, upstream).await });
    let server = fixture::local(port, "synthetic-vision").await?;
    let report = run::trial(server.port, Some(server.ticket.clone()), (320, 180), 80).await?;
    assert!(report.success());
    for _ in 0..2 {
        let (auth, request) = rx.try_recv()?;
        assert!(!auth && request["model"] == "synthetic-vision" && request["stream"] == true);
        assert!(!request.to_string().contains(&server.ticket));
        assert!(request.to_string().contains("data:image/jpeg;base64,"));
    }
    assert!(rx.try_recv().is_err());
    task.abort();
    Ok(())
}

#[test]
fn rendered_hit_does_not_override_protocol_failure() {
    let mut hit = run::Report {
        done: true,
        timeout: false,
        effect_ms: Some(20),
        wrong: 0,
        duplicates: 0,
        rejected: 0,
        protocol_faults: 1,
        stale: 0,
    };
    assert!(!hit.success());
    hit.protocol_faults = 0;
    hit.stale = 1;
    assert!(!hit.success());
    hit.stale = 0;
    assert!(hit.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reaction_counts_wrong_and_duplicate_even_after_a_hit() -> anyhow::Result<()> {
    let target = (448, 240);
    let server = fixture::start(target, true).await?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let url = format!("http://127.0.0.1:{}/realtime/sd?dcid=0", server.port);
    let unauthorized = http.post(&url).bearer_auth("other").send().await?;
    assert_eq!(unauthorized.status(), reqwest::StatusCode::UNAUTHORIZED);
    let result = run::trial(server.port, Some(server.ticket.clone()), target, 80).await?;
    let replay = http.post(&url).bearer_auth(&server.ticket).send().await?;
    assert_eq!(replay.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert!(result.done && !result.timeout);
    assert!(result.effect_ms.is_some());
    assert_eq!((result.protocol_faults, result.stale), (0, 0));
    assert_eq!(
        (result.wrong, result.duplicates, result.rejected),
        (1, 1, 0)
    );
    assert!(!result.success());
    Ok(())
}
