//! `cargo run --release -p omni-deepseek-cascade --example reaction_bench -- --offline`
//! runs one scripted loopback trial. `--server-port PORT` instead connects to an
//! independently configured local test server. That server controls the model,
//! request count, optional notes storage and any upstream costs. Only use an
//! isolated test server with note saving disabled. No desktop input is sent.
//! Unsupported commands (including sleep/wait) fail scoring. Protocol errors
//! exit nonzero; count those trials as failures even without a JSON report.
//! Time is from synthetic cue reveal (before prompt) to first green RGB render,
//! including frame pacing, not monitor presentation or proof of model identity.
mod fixture;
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
    let (mode, port) = match args.as_slice() {
        [flag] if flag == "--offline" => {
            server = fixture::start(target, false).await?;
            ("scripted-loopback", server.port)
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
            ("external-loopback", port)
        }
        _ => anyhow::bail!("choose --offline or --server-port PORT"),
    };
    let result = run::trial(port, target, delay)
        .await
        .map_err(|_| anyhow::anyhow!("simulator trial failed"))?;
    println!(
        "{}",
        serde_json::json!({"mode": mode, "target": target, "delay_ms": delay, "result": result, "success": result.success()})
    );
    ensure!(result.success(), "reaction criteria not met");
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
    let result = run::trial(server.port, target, 80).await?;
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
