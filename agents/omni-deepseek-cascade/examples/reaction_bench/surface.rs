//! Simulated screen: blank, then a blue target that turns green when clicked.
use std::collections::HashSet;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use async_trait::async_trait;
use sky_bridge_protocol::sim_client::{monotonic_uptime_sec, ActionExecutor};
use sky_bridge_protocol::{CommandPayload, CommandResultItem, CoordinateAxis};

const W: i32 = 640;
const H: i32 = 360;
const HALF: i32 = 32;
const BLUE: [u8; 3] = [0, 0, 255];
const GREEN: [u8; 3] = [0, 255, 0];

#[derive(Default)]
struct State {
    cursor: (i32, i32),
    revealed: Option<Instant>,
    /// The blue target has been rendered, so a click on it is a reaction, not a guess.
    shown: bool,
    hit: bool,
    effect_ms: Option<u64>,
    wrong: usize,
    duplicates: usize,
    rejected: usize,
    calls: usize,
    seen: HashSet<String>,
}

pub struct Surface {
    target: (i32, i32),
    state: Mutex<State>,
}

impl Surface {
    pub fn new(target: (i32, i32)) -> Self {
        Self {
            target,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts the clock; later calls keep the first reveal time.
    pub fn reveal(&self) {
        self.state().revealed.get_or_insert_with(Instant::now);
    }

    /// Returns the RGB24 frame and cursor position.
    pub fn render(&self) -> (Vec<u8>, (i32, i32)) {
        let mut frame = vec![255; (W * H * 3) as usize];
        let mut st = self.state();
        if let Some(revealed) = st.revealed {
            let color = if st.hit { GREEN } else { BLUE };
            let (tx, ty) = self.target;
            for y in (ty - HALF).max(0)..(ty + HALF).min(H) {
                for x in (tx - HALF).max(0)..(tx + HALF).min(W) {
                    let i = ((y * W + x) * 3) as usize;
                    frame[i..i + 3].copy_from_slice(&color);
                }
            }
            st.shown = true;
            if st.hit && st.effect_ms.is_none() {
                st.effect_ms = Some(revealed.elapsed().as_millis() as u64);
            }
        }
        (frame, st.cursor)
    }

    /// `(first green render ms, wrong, duplicates, rejected, execute_ready calls)`.
    pub fn stats(&self) -> (Option<u64>, usize, usize, usize, usize) {
        let st = self.state();
        (st.effect_ms, st.wrong, st.duplicates, st.rejected, st.calls)
    }
}

fn moved(current: i32, axis: CoordinateAxis, size: i32) -> i32 {
    match axis {
        CoordinateAxis::Absolute(v) => v,
        CoordinateAxis::Relative(d) => current.saturating_add(d),
    }
    .clamp(0, size - 1)
}

#[async_trait]
impl ActionExecutor for Surface {
    async fn execute_ready(
        &self,
        command_id: &str,
        _capture_ntp_ms: Option<i64>,
        command: &CommandPayload,
    ) -> CommandResultItem {
        let mut st = self.state();
        st.calls += 1;
        let code = if !st.seen.insert(command_id.to_owned()) {
            Some("duplicate_command")
        } else {
            match command {
                CommandPayload::Move { x, y } => {
                    st.cursor = (moved(st.cursor.0, *x, W), moved(st.cursor.1, *y, H));
                    None
                }
                CommandPayload::Click { button } if button == "left" => {
                    let (dx, dy) = (st.cursor.0 - self.target.0, st.cursor.1 - self.target.1);
                    let inside = (-HALF..HALF).contains(&dx) && (-HALF..HALF).contains(&dy);
                    if !st.shown || !inside {
                        st.wrong += 1;
                    } else if st.hit {
                        st.duplicates += 1;
                    } else {
                        st.hit = true;
                    }
                    None
                }
                // Cleanup and observation have no effect on this surface.
                CommandPayload::Release {}
                | CommandPayload::Stop {}
                | CommandPayload::Hangup {}
                | CommandPayload::Inspect {} => None,
                _ => Some("unsupported_command"),
            }
        };
        st.rejected += usize::from(code.is_some());
        CommandResultItem {
            command_id: command_id.to_owned(),
            status: if code.is_some() {
                "skipped"
            } else {
                "succeeded"
            }
            .to_owned(),
            timestamp: monotonic_uptime_sec(),
            code: code.map(str::to_owned),
            output: None,
        }
    }
}
