//! Offline HTTP request preparation only. No capture, network requests or model inference.
//!
//! The image is synthetic bytes, not a JPEG. "cold" and "warm" refer to the local message
//! prefix cache, not to any provider cache. Prints TSV; times are in microseconds.
//!
//! Rerun: `cargo run --release --offline --locked -p omni-deepseek-cascade --example prep_bench`

use anyhow::{ensure, Result};
use sky_bridge_agent_server::cua_client::{CuaConversationHistory, CuaFrameInput};
use sky_bridge_agent_server::deepseek_client::{DeepSeekCuaClient, OpenAiCompatVendor};
use sky_bridge_agent_server::providers::ResolvedCoordSpace;
use std::hint::black_box;
use std::time::Instant;

const PAYLOAD_BYTES: usize = 500_000;
const WINDOW_IMAGES: usize = 2;
const HISTORY_TURNS: [usize; 4] = [0, 1, 13, 40];
const WARMUP: usize = 50;
const SAMPLES: usize = 1000;
const CACHES: [&str; 2] = ["cold", "warm"];
const STAGES: [&str; 4] = ["messages", "envelope", "serialize", "total"];

/// Nearest-rank p50 and p95. Sorts the samples, which must not be empty.
fn percentiles(samples: &mut [u64]) -> (u64, u64) {
    samples.sort_unstable();
    let rank = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    (rank(50), rank(95))
}

/// Times each stage in nanoseconds. Everything built is dropped after the last clock read.
fn prepare(
    client: &DeepSeekCuaClient,
    history: &CuaConversationHistory,
    frame: &CuaFrameInput,
) -> Result<([u64; 4], Vec<u8>)> {
    let start = Instant::now();
    let (_prompt, _data_url, messages) = black_box(history.build_messages(black_box(frame)));
    let built = Instant::now();
    let body = black_box(client.build_request_body_with_thinking(messages, false));
    let wrapped = Instant::now();
    // The same encoding reqwest's `.json(&body)` performs.
    let bytes = black_box(serde_json::to_vec(&body)?);
    let done = Instant::now();
    let times = [built - start, wrapped - built, done - wrapped, done - start];
    Ok((times.map(|time| time.as_nanos() as u64), bytes))
}

fn main() -> Result<()> {
    ensure!(!cfg!(debug_assertions), "run with --release");
    // Nothing is ever sent to this address.
    let client = DeepSeekCuaClient::with_vendor(
        "http://127.0.0.1:9/v1/chat/completions".into(),
        Default::default(),
        "fixture".into(),
        OpenAiCompatVendor::Generic,
    )?;
    let frame = CuaFrameInput {
        width: 1280,
        height: 720,
        capture_ntp_ms: 1,
        jpeg_bytes: (0..PAYLOAD_BYTES).map(|i| (i % 251) as u8).collect(),
    };

    println!("history_turns\tcache\tstage\tsamples\trequest_bytes\tp50_us\tp95_us");
    for turns in HISTORY_TURNS {
        let mut history = CuaConversationHistory::new("Synthetic benchmark task", WINDOW_IMAGES);
        for _ in 0..turns {
            let (prompt, data_url, _) = history.build_messages(&frame);
            history.record_completed_turn(
                &frame,
                prompt,
                data_url,
                "move100,200\nclick left".into(),
                "completed (2/2 succeeded)",
            );
        }
        let (_, expected) = prepare(&client, &history, &frame)?;
        let mut samples: [[Vec<u64>; 4]; 2] = Default::default();

        for iteration in 0..WARMUP + SAMPLES {
            // Alternate which measurement runs first to balance order effects.
            for index in [iteration % 2, 1 - iteration % 2] {
                let cache = CACHES[index];
                let stages = &mut samples[index];
                if cache == "cold" {
                    history.set_coord_space(ResolvedCoordSpace::Pixels);
                } else {
                    drop(history.build_messages(&frame));
                }
                let (times, bytes) = prepare(&client, &history, &frame)?;
                ensure!(bytes == expected, "{cache} request bytes differ at {turns} turns");
                if iteration >= WARMUP {
                    for (stage, time) in stages.iter_mut().zip(times) {
                        stage.push(time);
                    }
                }
            }
        }

        for (cache, stages) in CACHES.into_iter().zip(&mut samples) {
            for (stage, times) in STAGES.into_iter().zip(stages) {
                let (p50, p95) = percentiles(times);
                println!(
                    "{turns}\t{cache}\t{stage}\t{}\t{}\t{:.3}\t{:.3}",
                    times.len(),
                    expected.len(),
                    p50 as f64 / 1000.0,
                    p95 as f64 / 1000.0
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_uses_sorted_samples() {
        let mut samples: Vec<_> = (1..=20).rev().collect();
        assert_eq!(percentiles(&mut samples), (10, 19));
    }
}
