//! One reaction trial against a server on this machine.
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use sky_bridge_protocol::events::{CommandUpdate, ServerWireEvent, TaskState};
use sky_bridge_protocol::sim_client::{SimConnectOptions, SkyBridgeSimClient};
use tokio::time::{interval, sleep, timeout, Instant, MissedTickBehavior};

use crate::surface::Surface;

const FRAME: Duration = Duration::from_millis(20);
const TASK_LIMIT: Duration = Duration::from_secs(30);
const DRAIN: Duration = Duration::from_millis(500);
const CLOSE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug, serde::Serialize)]
pub struct Report {
    /// The submitted task ended without a failure reason.
    pub done: bool,
    pub timeout: bool,
    /// From revealing the square to first rendering it green.
    pub effect_ms: Option<u64>,
    pub wrong: usize,
    pub duplicates: usize,
    /// Refused by the executor, or ready but never run by it (not necessarily stale).
    pub rejected: usize,
}

impl Report {
    pub fn success(&self) -> bool {
        self.done
            && !self.timeout
            && self.effect_ms.is_some()
            && (self.wrong, self.duplicates, self.rejected) == (0, 0, 0)
    }
}

pub async fn trial(port: u16, target: (i32, i32), delay_ms: u64) -> Result<Report> {
    let surface = Arc::new(Surface::new(target));
    let sim = timeout(
        TASK_LIMIT,
        SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://127.0.0.1:{port}"),
                reasoning_effort: "none".to_string(),
                ..Default::default()
            },
            surface.clone(),
        ),
    )
    .await??;

    let mut ready = 0;
    let outcome = timeout(
        TASK_LIMIT + CLOSE_LIMIT,
        drive(&sim, &surface, Duration::from_millis(delay_ms), &mut ready),
    )
    .await
    .unwrap_or(Ok(None));
    // Close on every path, but keep the measurement if closing fails.
    match timeout(CLOSE_LIMIT, sim.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => eprintln!("close failed"),
        Err(_) => eprintln!("close timed out"),
    }
    let done = outcome?;

    let mut events = sim.server_events_rx.lock().await;
    while let Ok(event) = events.try_recv() {
        anyhow::ensure!(
            !matches!(event, ServerWireEvent::Error { .. }),
            "server error"
        );
        ready += count_ready(&event);
    }
    let (effect_ms, wrong, duplicates, refused, calls) = surface.stats();
    Ok(Report {
        done: done == Some(true),
        timeout: done.is_none(),
        effect_ms,
        wrong,
        duplicates,
        rejected: refused + ready.abs_diff(calls),
    })
}

/// Returns whether the task succeeded, or `None` if it did not end in time.
async fn drive(
    sim: &SkyBridgeSimClient,
    surface: &Surface,
    delay: Duration,
    ready: &mut usize,
) -> Result<Option<bool>> {
    let start = Instant::now();
    loop {
        send_frame(sim, surface).await?;
        let left = delay.saturating_sub(start.elapsed());
        if left.is_zero() {
            break;
        }
        sleep(left.min(FRAME)).await;
    }

    surface.reveal();
    let task = async {
        send_frame(sim, surface).await?;
        let (_, submission) = sim.send_text_prompt("Click the blue square once.").await?;
        pump(sim, surface, Some(&submission), ready).await
    };
    let Ok(done) = timeout(TASK_LIMIT, task).await else {
        return Ok(None);
    };
    let done = done?;
    // Late commands still count, and the last click still needs a render.
    if let Ok(ended) = timeout(DRAIN, pump(sim, surface, None, ready)).await {
        ended?;
    }
    Ok(Some(done))
}

/// Streams frames and counts ready commands until `submission` is done. With `None`, runs until
/// cancelled or the session fails.
async fn pump(
    sim: &SkyBridgeSimClient,
    surface: &Surface,
    submission: Option<&str>,
    ready: &mut usize,
) -> Result<bool> {
    let mut events = sim.server_events_rx.lock().await;
    let mut frames = interval(FRAME);
    frames.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = frames.tick() => send_frame(sim, surface).await?,
            event = events.recv() => {
                let event = event.context("event channel closed")?;
                *ready += count_ready(&event);
                match event {
                    ServerWireEvent::MemoryUpdate { update: Some(update), .. } => {
                        let ended = update.upsert_tasks.iter().find(|task| {
                            submission.is_some()
                                && task.submission_id.as_deref() == submission
                                && task.state == TaskState::Done
                        });
                        if let Some(task) = ended {
                            // Failed tasks are also `Done`, but carry a reason.
                            return Ok(task.reason.is_none());
                        }
                    }
                    ServerWireEvent::Error { .. } => bail!("server error"),
                    ServerWireEvent::SessionClosed { .. } => {
                        bail!("session closed");
                    }
                    _ => {}
                }
            }
        }
    }
}

async fn send_frame(sim: &SkyBridgeSimClient, surface: &Surface) -> Result<()> {
    let (rgb, cursor) = surface.render();
    sim.send_video_frame_rgb24(640, 360, &rgb, Some(cursor))
        .await?;
    Ok(())
}

fn count_ready(event: &ServerWireEvent) -> usize {
    match event {
        ServerWireEvent::ComputerCommands { updates, .. } => updates
            .iter()
            .filter(|update| matches!(update, CommandUpdate::Ready { .. }))
            .count(),
        _ => 0,
    }
}
