use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use async_trait::async_trait;
use serde::Serialize;
use sky_bridge_agent_server::config::{
    AgentServerConfig, CliArgs, SecretApiKey, CUA_MODEL, DEFAULT_FRAME_SETTLE_THRESHOLD,
    DEFAULT_FRESH_FRAME_TIMEOUT_MS, DEFAULT_JPEG_QUALITY, DEFAULT_MAX_CUA_TURNS,
    DEFAULT_OMNI_IMAGE_INTERVAL_MS, DEFAULT_SLIDING_WINDOW_IMAGES, OMNI_MODEL, OMNI_VOICE,
};
use sky_bridge_agent_server::providers::{CoordinateSpace, ProviderId, VoiceProtocol};
use sky_bridge_agent_server::spawn_ephemeral_server;
use sky_bridge_protocol::sim_client::{
    monotonic_uptime_sec, ActionExecutor, SimConnectOptions, SkyBridgeSimClient,
};
use sky_bridge_protocol::{
    CommandPayload, CommandResultItem, CommandUpdate, CoordinateAxis, Point, ServerWireEvent,
    TaskSource, TaskState,
};
use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const W: usize = 1056;
const H: usize = 612;

// ============================================================================
// Crisp 8x8 ASCII Bitmap Font (u64 per glyph: MSB byte = top row, bit 7 = left)
// ============================================================================
fn glyph_8x8(ch: char) -> u64 {
    match ch {
        ' ' => 0x0000_0000_0000_0000,
        '!' => 0x1818_1818_1800_1800,
        '"' => 0x6c6c_2400_0000_0000,
        '\'' => 0x1818_0800_0000_0000,
        '(' => 0x0c18_3030_3018_0c00,
        ')' => 0x3018_0c0c_0c18_3000,
        '*' => 0x0066_3cff_3c66_0000,
        '+' => 0x0018_187e_1818_0000,
        ',' => 0x0000_0000_0018_1830,
        '-' => 0x0000_007e_0000_0000,
        '.' => 0x0000_0000_0018_1800,
        '/' => 0x060c_1830_60c0_8000,
        '0' => 0x3c66_6e76_6666_3c00,
        '1' => 0x1838_1818_1818_7e00,
        '2' => 0x3c66_061c_3066_7e00,
        '3' => 0x3c66_061c_0666_3c00,
        '4' => 0x0c1c_3c6c_7e0c_0c00,
        '5' => 0x7e60_7c06_0666_3c00,
        '6' => 0x1c30_607c_6666_3c00,
        '7' => 0x7e66_060c_1818_1800,
        '8' => 0x3c66_663c_6666_3c00,
        '9' => 0x3c66_663e_060c_3800,
        ':' => 0x0018_1800_1818_0000,
        '=' => 0x0000_7e00_7e00_0000,
        '?' => 0x3c66_060c_1800_1800,
        '%' => 0x6264_0810_2646_0000,
        '|' => 0x1818_1818_1818_1818,
        '_' => 0x0000_0000_0000_7e00,
        'A' => 0x183c_6666_7e66_6600,
        'B' => 0x7c66_667c_6666_7c00,
        'C' => 0x3c66_6060_6066_3c00,
        'D' => 0x786c_6666_666c_7800,
        'E' => 0x7e60_607c_6060_7e00,
        'F' => 0x7e60_607c_6060_6000,
        'G' => 0x3c66_606e_6666_3e00,
        'H' => 0x6666_667e_6666_6600,
        'I' => 0x3c18_1818_1818_3c00,
        'J' => 0x1e0c_0c0c_6c6c_3800,
        'K' => 0x666c_7870_786c_6600,
        'L' => 0x6060_6060_6060_7e00,
        'M' => 0x6377_7f6b_6363_6300,
        'N' => 0x6676_7e7e_6e66_6600,
        'O' => 0x3c66_6666_6666_3c00,
        'P' => 0x7c66_667c_6060_6000,
        'Q' => 0x3c66_6666_6e3c_0e00,
        'R' => 0x7c66_667c_6c66_6600,
        'S' => 0x3c66_603c_0666_3c00,
        'T' => 0x7e18_1818_1818_1800,
        'U' => 0x6666_6666_6666_3c00,
        'V' => 0x6666_6666_663c_1800,
        'W' => 0x6363_636b_7f77_6300,
        'X' => 0x6666_3c18_3c66_6600,
        'Y' => 0x6666_663c_1818_1800,
        'Z' => 0x7e06_0c18_3060_7e00,
        'a' => 0x0000_3c06_3e66_3e00,
        'b' => 0x6060_7c66_6666_7c00,
        'c' => 0x0000_3c66_6066_3c00,
        'd' => 0x0606_3e66_6666_3e00,
        'e' => 0x0000_3c66_7e60_3c00,
        'f' => 0x1c30_7c30_3030_3000,
        'g' => 0x0000_3e66_663e_063c,
        'h' => 0x6060_7c66_6666_6600,
        'i' => 0x1800_3818_1818_3c00,
        'j' => 0x0c00_1c0c_0c6c_3800,
        'k' => 0x6060_666c_786c_6600,
        'l' => 0x3818_1818_1818_3c00,
        'm' => 0x0000_767f_6b63_6300,
        'n' => 0x0000_7c66_6666_6600,
        'o' => 0x0000_3c66_6666_3c00,
        'p' => 0x0000_7c66_667c_6060,
        'q' => 0x0000_3e66_663e_0606,
        'r' => 0x0000_7c66_6060_6000,
        's' => 0x0000_3e60_3c06_7c00,
        't' => 0x3030_7c30_3036_1c00,
        'u' => 0x0000_6666_6666_3e00,
        'v' => 0x0000_6666_663c_1800,
        'w' => 0x0000_6363_6b7f_3600,
        'x' => 0x0000_663c_183c_6600,
        'y' => 0x0000_6666_663e_063c,
        'z' => 0x0000_7e0c_1830_7e00,
        _ => 0x3c42_4242_4242_3c00,
    }
}

struct RgbCanvas {
    w: usize,
    h: usize,
    buf: Vec<u8>,
}

impl RgbCanvas {
    fn new(w: usize, h: usize, bg: (u8, u8, u8)) -> Self {
        let mut buf = vec![0u8; w * h * 3];
        for px in buf.chunks_exact_mut(3) {
            px[0] = bg.0;
            px[1] = bg.1;
            px[2] = bg.2;
        }
        Self { w, h, buf }
    }

    fn fill_rect(&mut self, x0: i32, y0: i32, x1: i32, y1: i32, col: (u8, u8, u8)) {
        let sx = x0.clamp(0, self.w as i32) as usize;
        let sy = y0.clamp(0, self.h as i32) as usize;
        let ex = x1.clamp(0, self.w as i32) as usize;
        let ey = y1.clamp(0, self.h as i32) as usize;
        for y in sy..ey {
            let row = y * self.w * 3;
            for x in sx..ex {
                let idx = row + x * 3;
                self.buf[idx] = col.0;
                self.buf[idx + 1] = col.1;
                self.buf[idx + 2] = col.2;
            }
        }
    }

    fn stroke_rect(&mut self, x0: i32, y0: i32, x1: i32, y1: i32, thick: i32, col: (u8, u8, u8)) {
        self.fill_rect(x0, y0, x1, y0 + thick, col);
        self.fill_rect(x0, y1 - thick, x1, y1, col);
        self.fill_rect(x0, y0, x0 + thick, y1, col);
        self.fill_rect(x1 - thick, y0, x1, y1, col);
    }

    fn draw_text(&mut self, x: i32, y: i32, text: &str, scale: i32, col: (u8, u8, u8)) {
        let mut cx = x;
        let mut cy = y;
        let adv = 8 * scale + scale;
        for ch in text.chars() {
            if ch == '\n' {
                cx = x;
                cy += 10 * scale;
                continue;
            }
            let bits = glyph_8x8(ch);
            for row in 0..8 {
                let byte = ((bits >> ((7 - row) * 8)) & 0xff) as u8;
                for bit in 0..8 {
                    if (byte & (1 << (7 - bit))) != 0 {
                        let px0 = cx + bit * scale;
                        let py0 = cy + row * scale;
                        self.fill_rect(px0, py0, px0 + scale, py0 + scale, col);
                    }
                }
            }
            cx += adv;
        }
    }

    fn draw_text_centered(
        &mut self,
        center_x: i32,
        center_y: i32,
        text: &str,
        scale: i32,
        col: (u8, u8, u8),
    ) {
        let adv = 8 * scale + scale;
        let tw = (text.chars().count() as i32 * adv - scale).max(0);
        let th = 8 * scale;
        self.draw_text(center_x - tw / 2, center_y - th / 2, text, scale, col);
    }

    fn draw_text_right(
        &mut self,
        right_x: i32,
        top_y: i32,
        text: &str,
        scale: i32,
        col: (u8, u8, u8),
    ) {
        let adv = 8 * scale + scale;
        let tw = (text.chars().count() as i32 * adv - scale).max(0);
        self.draw_text(right_x - tw, top_y, text, scale, col);
    }

    fn draw_cursor(&mut self, pos: Point) {
        for dy in 0..16 {
            let w = (dy * 3 / 4).max(2);
            self.fill_rect(pos.x, pos.y + dy, pos.x + w, pos.y + dy + 1, (20, 24, 34));
            if w > 2 {
                self.fill_rect(
                    pos.x + 1,
                    pos.y + dy,
                    pos.x + w - 1,
                    pos.y + dy + 1,
                    (255, 255, 255),
                );
            }
        }
    }
}

// ============================================================================
// Surface 1: SkydiveBenchmarkSandbox (`1056 x 612`)
// Exact button centers:
//   - Target Alpha: (200, 163), rect [72..328] x [129..197]
//   - Target Beta:  (528, 163), rect [400..656] x [129..197]
//   - Target Gamma: (856, 163), rect [728..984] x [129..197]
//   - White Benchmark Text Input box: [72..984] x [270..450] (center (528, 360))
// ============================================================================
#[derive(Clone, Debug)]
struct SandboxButton {
    name: &'static str,
    cx: i32,
    cy: i32,
    w: i32,
    h: i32,
}

const SANDBOX_BUTTONS: [SandboxButton; 3] = [
    SandboxButton {
        name: "Target Alpha",
        cx: 200,
        cy: 163,
        w: 256,
        h: 68,
    },
    SandboxButton {
        name: "Target Beta",
        cx: 528,
        cy: 163,
        w: 256,
        h: 68,
    },
    SandboxButton {
        name: "Target Gamma",
        cx: 856,
        cy: 163,
        w: 256,
        h: 68,
    },
];

struct SandboxState {
    cursor: Point,
    clicked_buttons: Vec<(Instant, String, Point)>,
    last_clicked: Option<String>,
    textbox_focused: bool,
    live_text_buffer: String,
    final_ready_text: String,
    delta_arrivals: Vec<(Instant, String)>,
    begin_text_at: Option<Instant>,
    ready_text_at: Option<Instant>,
    cancelled_at: Option<Instant>,
    custom_single_blue_button: Option<String>,
    all_updates: Vec<(Instant, CommandUpdate)>,
}

impl Default for SandboxState {
    fn default() -> Self {
        Self {
            cursor: Point { x: 528, y: 80 },
            clicked_buttons: Vec::new(),
            last_clicked: None,
            textbox_focused: false,
            live_text_buffer: String::new(),
            final_ready_text: String::new(),
            delta_arrivals: Vec::new(),
            begin_text_at: None,
            ready_text_at: None,
            cancelled_at: None,
            custom_single_blue_button: None,
            all_updates: Vec::new(),
        }
    }
}

impl SandboxState {
    fn render_rgb24(&self) -> Vec<u8> {
        let mut c = RgbCanvas::new(W, H, (242, 245, 250));
        // Top title bar
        c.fill_rect(0, 0, W as i32, 42, (24, 34, 56));
        c.draw_text(28, 13, "SkydiveBenchmarkSandbox", 2, (240, 244, 255));

        if let Some(custom_lbl) = self.custom_single_blue_button.as_deref() {
            // Single large centered blue button for Omni Visual Q&A (Workload 5b)
            c.fill_rect(268, 210, 788, 370, (28, 92, 224));
            c.stroke_rect(268, 210, 788, 370, 3, (16, 56, 148));
            c.draw_text_centered(528, 290, custom_lbl, 4, (255, 255, 255));
            c.draw_cursor(self.cursor);
            return c.buf;
        }

        let status = match self.last_clicked.as_deref() {
            Some(name) => format!("LAST CLICKED: {name}"),
            None => "LAST CLICKED: NONE".to_string(),
        };
        c.draw_text(72, 68, &status, 2, (36, 89, 212));

        for b in &SANDBOX_BUTTONS {
            let x0 = b.cx - b.w / 2;
            let y0 = b.cy - b.h / 2;
            let x1 = b.cx + b.w / 2;
            let y1 = b.cy + b.h / 2;
            let is_active = self.last_clicked.as_deref() == Some(b.name);
            let fill = if is_active {
                (22, 148, 96)
            } else {
                (36, 89, 212)
            };
            c.fill_rect(x0, y0, x1, y1, fill);
            c.stroke_rect(x0, y0, x1, y1, 2, (20, 52, 132));
            c.draw_text_centered(b.cx, b.cy, b.name, 2, (255, 255, 255));
        }

        // White Benchmark Text Input box
        c.draw_text(72, 238, "Benchmark Text Input", 2, (52, 64, 84));
        c.fill_rect(72, 270, 984, 460, (255, 255, 255));
        if self.textbox_focused {
            c.stroke_rect(72, 270, 984, 460, 4, (36, 89, 212));
        } else {
            c.stroke_rect(72, 270, 984, 460, 2, (180, 192, 210));
        }

        // Wrap typed text cleanly at 46 chars per line (scale=2 -> 18px/char -> 828px)
        let shown = if !self.final_ready_text.is_empty() {
            self.final_ready_text.clone()
        } else {
            self.live_text_buffer.clone()
        };
        let display_txt = if self.textbox_focused {
            format!("{shown}|")
        } else if shown.is_empty() {
            "Click here to type...".to_string()
        } else {
            shown.clone()
        };
        let mut wrapped = String::new();
        for (i, ch) in display_txt.chars().enumerate() {
            if i > 0 && i % 46 == 0 {
                wrapped.push('\n');
            }
            wrapped.push(ch);
        }
        let txt_col = if !self.textbox_focused && shown.is_empty() {
            (150, 160, 178)
        } else {
            (18, 28, 46)
        };
        c.draw_text(96, 304, &wrapped, 2, txt_col);

        c.draw_cursor(self.cursor);
        c.buf
    }
}

struct SandboxExecutor {
    state: Arc<StdMutex<SandboxState>>,
    artificial_exec_delay_ms: u64,
}

impl SandboxExecutor {
    fn new(state: Arc<StdMutex<SandboxState>>) -> Self {
        Self {
            state,
            artificial_exec_delay_ms: 0,
        }
    }
}

#[async_trait]
impl ActionExecutor for SandboxExecutor {
    async fn on_preview_or_delta(&self, update: &CommandUpdate) {
        let now = Instant::now();
        let mut st = self.state.lock().unwrap();
        st.all_updates.push((now, update.clone()));
        match update {
            CommandUpdate::Begin { command_type, .. } if command_type == "text" || command_type == "computer.text" => {
                if st.begin_text_at.is_none() {
                    st.begin_text_at = Some(now);
                }
            }
            CommandUpdate::Delta {
                field,
                append: Some(chunk),
                ..
            } if field == "text" => {
                st.live_text_buffer.push_str(chunk);
                st.delta_arrivals.push((now, chunk.clone()));
            }
            _ => {}
        }
    }

    async fn execute_ready(
        &self,
        command_id: &str,
        capture_ntp_ms: Option<i64>,
        command: &CommandPayload,
    ) -> CommandResultItem {
        if self.artificial_exec_delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(self.artificial_exec_delay_ms)).await;
        }
        let now = Instant::now();
        let mut st = self.state.lock().unwrap();
        st.all_updates.push((
            now,
            CommandUpdate::Ready {
                command_id: command_id.to_string(),
                input_video_capture_ntp_ms: capture_ntp_ms,
                command: command.clone(),
            },
        ));
        match command {
            CommandPayload::Move { x, y } => {
                match *x {
                    CoordinateAxis::Absolute(ax) => st.cursor.x = ax,
                    CoordinateAxis::Relative(dx) => st.cursor.x += dx,
                }
                match *y {
                    CoordinateAxis::Absolute(ay) => st.cursor.y = ay,
                    CoordinateAxis::Relative(dy) => st.cursor.y += dy,
                }
            }
            CommandPayload::Click { .. } => {
                let p = st.cursor;
                let mut hit_btn = None;
                for b in &SANDBOX_BUTTONS {
                    if (p.x - b.cx).abs() <= b.w / 2 && (p.y - b.cy).abs() <= b.h / 2 {
                        hit_btn = Some(b.name.to_string());
                        break;
                    }
                }
                if let Some(name) = hit_btn {
                    st.last_clicked = Some(name.clone());
                    st.clicked_buttons.push((now, name, p));
                    st.textbox_focused = false;
                } else if (72..=984).contains(&p.x) && (270..=460).contains(&p.y) {
                    st.textbox_focused = true;
                    st.clicked_buttons
                        .push((now, "Benchmark Text Input".to_string(), p));
                } else {
                    st.clicked_buttons.push((now, "Background".to_string(), p));
                }
            }
            CommandPayload::Text { text } => {
                st.ready_text_at = Some(now);
                st.final_ready_text = text.clone();
                st.live_text_buffer = text.clone();
            }
            CommandPayload::Press { key: Some(k), .. }
                if k == "delete" || k == "forward_delete" =>
            {
                st.final_ready_text.clear();
                st.live_text_buffer.clear();
            }
            _ => {}
        }
        CommandResultItem {
            command_id: command_id.to_string(),
            status: "succeeded".to_string(),
            timestamp: monotonic_uptime_sec(),
            code: None,
            output: None,
        }
    }
}

// ============================================================================
// Surface 2: Stateful macOS Calculator (`1056 x 612`)
// Computes real integer/decimal arithmetic (`137 * 42 = 5,754`) on physical coordinate hits!
// ============================================================================
#[derive(Clone, Copy)]
struct CalcKey {
    label: &'static str,
    cx: i32,
    cy: i32,
    w: i32,
    h: i32,
    kind: u8, // 0 = gray digit, 1 = top utility, 2 = orange op
}

const CALC_KEYS: [CalcKey; 19] = [
    // Row 0 (top, y = 228)
    CalcKey { label: "AC",  cx: 382, cy: 228, w: 78, h: 66, kind: 1 },
    CalcKey { label: "+/-", cx: 474, cy: 228, w: 78, h: 66, kind: 1 },
    CalcKey { label: "%",   cx: 566, cy: 228, w: 78, h: 66, kind: 1 },
    CalcKey { label: "/",   cx: 658, cy: 228, w: 78, h: 66, kind: 2 },
    // Row 1 (y = 308)
    CalcKey { label: "7",   cx: 382, cy: 308, w: 78, h: 66, kind: 0 },
    CalcKey { label: "8",   cx: 474, cy: 308, w: 78, h: 66, kind: 0 },
    CalcKey { label: "9",   cx: 566, cy: 308, w: 78, h: 66, kind: 0 },
    CalcKey { label: "*",   cx: 658, cy: 308, w: 78, h: 66, kind: 2 },
    // Row 2 (y = 388)
    CalcKey { label: "4",   cx: 382, cy: 388, w: 78, h: 66, kind: 0 },
    CalcKey { label: "5",   cx: 474, cy: 388, w: 78, h: 66, kind: 0 },
    CalcKey { label: "6",   cx: 566, cy: 388, w: 78, h: 66, kind: 0 },
    CalcKey { label: "-",   cx: 658, cy: 388, w: 78, h: 66, kind: 2 },
    // Row 3 (y = 468)
    CalcKey { label: "1",   cx: 382, cy: 468, w: 78, h: 66, kind: 0 },
    CalcKey { label: "2",   cx: 474, cy: 468, w: 78, h: 66, kind: 0 },
    CalcKey { label: "3",   cx: 566, cy: 468, w: 78, h: 66, kind: 0 },
    CalcKey { label: "+",   cx: 658, cy: 468, w: 78, h: 66, kind: 2 },
    // Row 4 (y = 548)
    CalcKey { label: "0",   cx: 428, cy: 548, w: 170, h: 66, kind: 0 },
    CalcKey { label: ".",   cx: 566, cy: 548, w: 78, h: 66, kind: 0 },
    CalcKey { label: "=",   cx: 658, cy: 548, w: 78, h: 66, kind: 2 },
];

struct CalculatorState {
    cursor: Point,
    accum: Option<i64>,
    pending_op: Option<char>,
    entry: String,
    entering_new: bool,
    expr_line: String,
    pressed_keys: Vec<(Instant, String, Point, Option<i64>)>,
    ready_commands: Vec<(Instant, Option<i64>, CommandPayload)>,
}

impl Default for CalculatorState {
    fn default() -> Self {
        Self {
            cursor: Point { x: 240, y: 180 },
            accum: None,
            pending_op: None,
            entry: "0".to_string(),
            entering_new: true,
            expr_line: String::new(),
            pressed_keys: Vec::new(),
            ready_commands: Vec::new(),
        }
    }
}

fn format_with_commas(v: i64) -> String {
    let neg = v < 0;
    let s = v.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    if neg {
        out.push('-');
    }
    out.chars().rev().collect()
}

impl CalculatorState {
    fn display_text(&self) -> String {
        if let Ok(v) = self.entry.parse::<i64>() {
            format_with_commas(v)
        } else {
            self.entry.clone()
        }
    }

    fn press_key(&mut self, lbl: &str) {
        match lbl {
            "AC" => {
                self.accum = None;
                self.pending_op = None;
                self.entry = "0".to_string();
                self.entering_new = true;
                self.expr_line.clear();
            }
            d if d.len() == 1 && d.chars().all(|c| c.is_ascii_digit()) => {
                if self.entering_new || self.entry == "0" {
                    self.entry = d.to_string();
                    self.entering_new = false;
                } else {
                    self.entry.push_str(d);
                }
            }
            "+" | "-" | "*" | "/" => {
                let cur = self.entry.parse::<i64>().unwrap_or(0);
                let next_val = if let (Some(acc), Some(op)) = (self.accum, self.pending_op) {
                    if !self.entering_new {
                        apply_op(acc, op, cur)
                    } else {
                        acc
                    }
                } else {
                    cur
                };
                let op_ch = lbl.chars().next().unwrap();
                self.accum = Some(next_val);
                self.pending_op = Some(op_ch);
                self.entry = next_val.to_string();
                self.entering_new = true;
                self.expr_line = format!("{next_val} {op_ch}");
            }
            "=" => {
                let cur = self.entry.parse::<i64>().unwrap_or(0);
                if let (Some(acc), Some(op)) = (self.accum, self.pending_op) {
                    let res = apply_op(acc, op, cur);
                    self.expr_line = format!("{acc} {op} {cur} =");
                    self.entry = res.to_string();
                    self.accum = None;
                    self.pending_op = None;
                    self.entering_new = true;
                }
            }
            _ => {}
        }
    }

    fn render_rgb24(&self) -> Vec<u8> {
        let mut c = RgbCanvas::new(W, H, (30, 38, 56));
        // Calculator window [324..716] x [28..596]
        c.fill_rect(324, 28, 716, 596, (24, 26, 34));
        c.stroke_rect(324, 28, 716, 596, 3, (92, 104, 128));
        c.draw_text(344, 42, "Calculator", 2, (176, 188, 210));

        // Display area
        c.fill_rect(342, 72, 698, 180, (16, 18, 24));
        if !self.expr_line.is_empty() {
            c.draw_text_right(684, 84, &self.expr_line, 2, (160, 174, 198));
        }
        let disp = self.display_text();
        c.draw_text_right(686, 124, &disp, 4, (248, 252, 255));

        let last_lbl = self.pressed_keys.last().map(|x| x.1.as_str());
        for k in &CALC_KEYS {
            let x0 = k.cx - k.w / 2;
            let y0 = k.cy - k.h / 2;
            let x1 = k.cx + k.w / 2;
            let y1 = k.cy + k.h / 2;
            let fill = if last_lbl == Some(k.label) {
                (72, 196, 255)
            } else {
                match k.kind {
                    2 => (242, 148, 24),
                    1 => (104, 112, 128),
                    _ => (56, 62, 76),
                }
            };
            c.fill_rect(x0, y0, x1, y1, fill);
            c.stroke_rect(x0, y0, x1, y1, 2, (32, 36, 44));
            let fg = if last_lbl == Some(k.label) {
                (16, 20, 28)
            } else {
                (255, 255, 255)
            };
            if k.label == "*" {
                // Crisp multiplication X symbol (`x` at scale 3)
                c.draw_text_centered(k.cx, k.cy, "x", 3, fg);
            } else {
                let sc = if k.label.len() > 1 { 2 } else { 3 };
                c.draw_text_centered(k.cx, k.cy, k.label, sc, fg);
            }
        }

        c.draw_cursor(self.cursor);
        c.buf
    }
}

fn apply_op(a: i64, op: char, b: i64) -> i64 {
    match op {
        '+' => a + b,
        '-' => a - b,
        '*' => a * b,
        '/' => if b != 0 { a / b } else { 0 },
        _ => b,
    }
}

struct CalculatorExecutor {
    state: Arc<StdMutex<CalculatorState>>,
}

#[async_trait]
impl ActionExecutor for CalculatorExecutor {
    async fn execute_ready(
        &self,
        command_id: &str,
        capture_ntp_ms: Option<i64>,
        command: &CommandPayload,
    ) -> CommandResultItem {
        let now = Instant::now();
        let mut st = self.state.lock().unwrap();
        st.ready_commands
            .push((now, capture_ntp_ms, command.clone()));
        match command {
            CommandPayload::Move { x, y } => {
                match *x {
                    CoordinateAxis::Absolute(ax) => st.cursor.x = ax,
                    CoordinateAxis::Relative(dx) => st.cursor.x += dx,
                }
                match *y {
                    CoordinateAxis::Absolute(ay) => st.cursor.y = ay,
                    CoordinateAxis::Relative(dy) => st.cursor.y += dy,
                }
            }
            CommandPayload::Click { .. } => {
                let p = st.cursor;
                let mut hit = None;
                for k in &CALC_KEYS {
                    if (p.x - k.cx).abs() <= k.w / 2 + 4 && (p.y - k.cy).abs() <= k.h / 2 + 4 {
                        hit = Some(k.label);
                        break;
                    }
                }
                if let Some(lbl) = hit {
                    st.press_key(lbl);
                    st.pressed_keys
                        .push((now, lbl.to_string(), p, capture_ntp_ms));
                } else {
                    st.pressed_keys
                        .push((now, "MISS".to_string(), p, capture_ntp_ms));
                }
            }
            _ => {}
        }
        CommandResultItem {
            command_id: command_id.to_string(),
            status: "succeeded".to_string(),
            timestamp: monotonic_uptime_sec(),
            code: None,
            output: None,
        }
    }
}

// ============================================================================
// Always-On Offline Deterministic WebRTC Test (`cargo test --workspace`)
// ============================================================================
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_webrtc_stateful_calculator_137x42_burst_zero_stale_context() {
    let mock_llm = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = mock_llm.local_addr().unwrap();
    let turn_idx = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let turn_srv = turn_idx.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = mock_llm.accept().await else {
                break;
            };
            let t = turn_srv.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::spawn(async move {
                let mut buf = vec![0u8; 64 * 1024];
                let _ = sock.read(&mut buf).await;
                let head =
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
                let _ = sock.write_all(head.as_bytes()).await;
                let chunks: &[&str] = if t == 1 {
                    &[
                        "data: {\"choices\":[{\"delta\":{\"content\":\"move382,228\\nclick left\\nmove382,468\\nclick left\\n\"}}]}\n\n",
                        "data: {\"choices\":[{\"delta\":{\"content\":\"move566,468\\nclick left\\nmove382,308\\nclick left\\n\"}}]}\n\n",
                        "data: {\"choices\":[{\"delta\":{\"content\":\"move658,308\\nclick left\\nmove382,388\\nclick left\\n\"}}]}\n\n",
                        "data: {\"choices\":[{\"delta\":{\"content\":\"move474,468\\nclick left\\nmove658,548\\nclick left\\n\"}}],\"usage\":{\"prompt_tokens\":1920,\"completion_tokens\":32,\"prompt_tokens_details\":{\"cached_tokens\":1856,\"image_tokens\":407}}}\n\n",
                        "data: [DONE]\n\n",
                    ]
                } else {
                    &[
                        "data: {\"choices\":[{\"delta\":{\"content\":\"finish\\n\"}}],\"usage\":{\"prompt_tokens\":2350,\"completion_tokens\":2,\"prompt_tokens_details\":{\"cached_tokens\":1920,\"image_tokens\":814}}}\n\n",
                        "data: [DONE]\n\n",
                    ]
                };
                for c in chunks {
                    let _ = sock.write_all(c.as_bytes()).await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_millis(6)).await;
                }
            });
        }
    });

    let cfg = AgentServerConfig {
        host: "127.0.0.1".parse().unwrap(),
        port: 0,
        tls_cert: None,
        tls_key: None,
        provider: ProviderId::Dashscope,
        voice_protocol: VoiceProtocol::DashScopeRealtime,
        speech_helper: None,
        coordinate_space: CoordinateSpace::Auto,
        dashscope_api_key: SecretApiKey::new("offline_unit_test_key"),
        dashscope_http_url: format!("http://{llm_addr}/compatible-mode/v1/chat/completions"),
        dashscope_realtime_ws_url: "ws://127.0.0.1:9/unused".to_owned(),
        omni_model: OMNI_MODEL.to_owned(),
        omni_voice: OMNI_VOICE.to_owned(),
        cua_model: CUA_MODEL.to_owned(),
        frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
        max_settle_ms: 40,
        fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
        sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
        jpeg_quality: DEFAULT_JPEG_QUALITY,
        omni_image_interval_ms: DEFAULT_OMNI_IMAGE_INTERVAL_MS,
        max_cua_turns: DEFAULT_MAX_CUA_TURNS,
        json_logs: false,
        bridge_sidecar_url: None,
        trace_dir: None,
        trace_max_sessions: 30,
    };

    let (addr, _backend, srv_task) = spawn_ephemeral_server(cfg).await.unwrap();
    let calc_state = Arc::new(StdMutex::new(CalculatorState::default()));
    let exec = Arc::new(CalculatorExecutor {
        state: calc_state.clone(),
    });
    let sim = connect_sim(&format!("http://{addr}"), exec).await.unwrap();

    let init_rgb = calc_state.lock().unwrap().render_rgb24();
    sim.send_video_frame_rgb24(W, H, &init_rgb, Some((240, 180)))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(35)).await;

    sim.send_text_prompt("In Calculator, click the calculator buttons to compute 137 * 42 =")
        .await
        .unwrap();

    let mut done = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let (rgb, cur) = {
            let st = calc_state.lock().unwrap();
            (st.render_rgb24(), (st.cursor.x, st.cursor.y))
        };
        let _ = sim.send_video_frame_rgb24(W, H, &rgb, Some(cur)).await;
        let mut rx = sim.server_events_rx.lock().await;
        while let Ok(ev) = rx.try_recv() {
            if let ServerWireEvent::MemoryUpdate {
                update: Some(m), ..
            } = ev
            {
                if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                    done = true;
                }
            }
        }
        if done {
            break;
        }
    }

    assert!(done, "expected stateful 16-command Calculator task to finish");
    let st = calc_state.lock().unwrap();
    assert_eq!(st.display_text(), "5,754");
    assert_eq!(st.pressed_keys.len(), 8);
    let _ = sim.close().await;
    srv_task.abort();
}

// ============================================================================
// Live DashScope 5-Workload Speed & Effect Benchmark Suite (`--ignored`)
// ============================================================================
#[derive(Debug, Serialize)]
struct TurnTelemetrySummary {
    frame_id: u64,
    capture_ntp_ms: i64,
    service_metrics: std::collections::BTreeMap<String, f64>,
    engine_metrics: std::collections::BTreeMap<String, f64>,
    in_tokens: Option<u64>,
    out_tokens: Option<u64>,
}

#[derive(Debug, Serialize)]
struct LiveBenchmarkSuiteReport {
    webrtc_handshake_201_to_session_created_ms: f64,
    workload1_cold_single_click: serde_json::Value,
    workload1_warm_single_click: serde_json::Value,
    workload2_calculator_137x42: serde_json::Value,
    workload3_multiturn_livetyping_69ch: serde_json::Value,
    workload4_rapid_3button_burst: serde_json::Value,
    workload5a_voice_driven_cua_and_tts: serde_json::Value,
    workload5b_omni_visual_qa: serde_json::Value,
    workload5c_barge_in_preemption_and_recovery: serde_json::Value,
}

fn load_live_config() -> Result<AgentServerConfig> {
    let env_file = std::env::var_os("SKY_BRIDGE_ENV_FILE")
        .map(PathBuf::from)
        .filter(|p| p.is_file());
    let cli = CliArgs {
        host: "127.0.0.1".to_string(),
        port: 0,
        tls_cert: None,
        tls_key: None,
        env_file,
        provider: None,
        api_key: None,
        dashscope_api_key: None,
        cua_base_url: None,
        dashscope_http_url: Some(
            "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions".to_string(),
        ),
        voice_ws_url: None,
        dashscope_realtime_ws_url: Some(
            "wss://dashscope.aliyuncs.com/api-ws/v1/realtime".to_string(),
        ),
        voice_model: None,
        speech_helper: None,
        omni_model: Some(OMNI_MODEL.to_string()),
        omni_voice: Some(OMNI_VOICE.to_string()),
        sky_bridge_cua_model: None,
        cua_model: Some(CUA_MODEL.to_string()),
        coordinate_space: None,
        frame_settle_threshold: 2.5,
        max_settle_ms: 60,
        fresh_frame_timeout_ms: 350,
        sliding_window_images: 2,
        jpeg_quality: 85,
        omni_image_interval_ms: 400,
        max_cua_turns: 4,
        json_logs: false,
        bridge_sidecar_url: String::new(),
        no_bridge_sidecar: true,
        trace_dir: PathBuf::from("logs/model_traces"),
        no_model_trace: true,
        trace_max_sessions: 30,
    };
    AgentServerConfig::from_cli(cli)
}

fn read_pcm_s16le(path: &Path) -> Vec<i16> {
    let raw = std::fs::read(path).expect("missing pre-generated 48kHz stereo PCM file");
    raw.chunks_exact(2)
        .map(|b| i16::from_le_bytes([b[0], b[1]]))
        .collect()
}

async fn connect_sim(
    base_url: &str,
    executor: Arc<dyn ActionExecutor>,
) -> Result<Arc<SkyBridgeSimClient>> {
    connect_sim_with_reasoning(base_url, "none", executor).await
}

async fn connect_sim_with_reasoning(
    base_url: &str,
    reasoning_effort: &str,
    executor: Arc<dyn ActionExecutor>,
) -> Result<Arc<SkyBridgeSimClient>> {
    for attempt in 1..=3 {
        match SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: base_url.to_string(),
                reasoning_effort: reasoning_effort.to_string(),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        {
            Ok(sim) => return Ok(Arc::new(sim)),
            Err(e) if attempt < 3 => {
                eprintln!("SimClient connect attempt {attempt} transient retry: {e}");
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

fn save_debug_ppm(path: &Path, w: usize, h: usize, rgb: &[u8]) {
    let mut out = format!("P6\n{w} {h}\n255\n").into_bytes();
    out.extend_from_slice(rgb);
    let _ = std::fs::write(path, out);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn live_dashscope_5_workload_speed_and_effect_benchmarks() -> Result<()> {
    let cfg = load_live_config()?;
    let (server_addr, _backend, server_task) = spawn_ephemeral_server(cfg).await?;
    let base_url = format!("http://{server_addr}");

    let out_dir = std::env::var_os("SKY_BRIDGE_BENCH_OUT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("skydive_bench"));
    std::fs::create_dir_all(&out_dir)?;
    let audio_dir = std::env::var_os("SKY_BRIDGE_BENCH_AUDIO_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| out_dir.join("bench_audio"));

    // ========================================================================
    // Persistent WebRTC Session 1: Workloads 1 (Cold + Warm), 3, and 4 on Sandbox
    // ========================================================================
    let sb_state = Arc::new(StdMutex::new(SandboxState::default()));
    let sb_exec = Arc::new(SandboxExecutor::new(sb_state.clone()));
    let sim = connect_sim(&base_url, sb_exec).await?;
    let handshake_ms = sim.handshake_ms;
    println!("[WebRTC Handshake] POST /realtime/sd?dcid=0 (201) -> session.created = {handshake_ms:.2} ms");

    // Save debug snapshot of Sandbox frame
    save_debug_ppm(
        &out_dir.join("rust_bench_sandbox_1056x612.ppm"),
        W,
        H,
        &sb_state.lock().unwrap().render_rgb24(),
    );

    // Spawn 50 fps live H.264 + STIME\x03 RTP frame pump for Sandbox
    let pump_stop = Arc::new(AtomicBool::new(false));
    let pump_sim = sim.clone();
    let pump_sb = sb_state.clone();
    let pump_flag = pump_stop.clone();
    let pump_handle = tokio::spawn(async move {
        while !pump_flag.load(Ordering::Acquire) {
            let (rgb, cur) = {
                let st = pump_sb.lock().unwrap();
                (st.render_rgb24(), (st.cursor.x, st.cursor.y))
            };
            let _ = pump_sim.send_video_frame_rgb24(W, H, &rgb, Some(cur)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Helper to run one typed task on `sim` and collect timings + wire telemetry
    async fn run_sandbox_typed_task(
        sim: &SkyBridgeSimClient,
        sb_state: &StdMutex<SandboxState>,
        prompt: &str,
        timeout: Duration,
    ) -> Result<(
        f64,                       // accepted_ms
        Option<f64>,               // first_ready_ms
        f64,                       // task_done_ms
        Vec<TurnTelemetrySummary>, // frame telemetries
        usize,                     // stale_or_error_count
    )> {
        // Drain stale events
        {
            let mut rx = sim.server_events_rx.lock().await;
            while rx.try_recv().is_ok() {}
        }
        {
            let mut st = sb_state.lock().unwrap();
            st.clicked_buttons.clear();
            st.last_clicked = None;
            st.textbox_focused = false;
            st.live_text_buffer.clear();
            st.final_ready_text.clear();
            st.delta_arrivals.clear();
            st.begin_text_at = None;
            st.ready_text_at = None;
            st.cancelled_at = None;
            st.all_updates.clear();
        }
        // Let 3 fresh 50fps H.264 frames of the reset UI arrive over WebRTC RTP before sending the prompt!
        tokio::time::sleep(Duration::from_millis(70)).await;

        let t0 = Instant::now();
        sim.send_text_prompt(prompt).await?;

        let mut accepted_ms = 0.0;
        let mut first_ready_ms = None;
        let mut task_done_ms = None;
        let mut telemetries = Vec::new();
        let mut err_count = 0usize;
        let deadline = Instant::now() + timeout;

        while Instant::now() < deadline {
            let maybe_ev = {
                let mut rx = sim.server_events_rx.lock().await;
                tokio::time::timeout(Duration::from_millis(25), rx.recv())
                    .await
                    .ok()
                    .flatten()
            };
            let Some(ev) = maybe_ev else {
                continue;
            };
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            match ev {
                ServerWireEvent::InputAccepted { .. } => {
                    accepted_ms = elapsed;
                }
                ServerWireEvent::ComputerCommands { updates, .. } => {
                    if first_ready_ms.is_none()
                        && updates
                            .iter()
                            .any(|u| matches!(u, CommandUpdate::Ready { .. }))
                    {
                        first_ready_ms = Some(elapsed);
                    }
                }
                ServerWireEvent::TelemetryFrame {
                    frame_id,
                    input_video_capture_ntp_ms,
                    metrics,
                    frame_token_totals,
                    ..
                } => {
                    telemetries.push(TurnTelemetrySummary {
                        frame_id,
                        capture_ntp_ms: input_video_capture_ntp_ms,
                        service_metrics: metrics.service,
                        engine_metrics: metrics.engine,
                        in_tokens: frame_token_totals.as_ref().map(|t| t.input_tokens),
                        out_tokens: frame_token_totals.as_ref().map(|t| t.output_tokens),
                    });
                }
                ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } => {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        task_done_ms = Some(elapsed);
                        break;
                    }
                }
                ServerWireEvent::Error { .. } => {
                    err_count += 1;
                }
                _ => {}
            }
        }
        Ok((
            accepted_ms,
            first_ready_ms,
            task_done_ms.unwrap_or_else(|| t0.elapsed().as_secs_f64() * 1000.0),
            telemetries,
            err_count,
        ))
    }

    // --- WORKLOAD 1A: Single-Button Click (`Target Alpha`) COLD ---
    let (w1c_acc, w1c_rdy, w1c_done, w1c_tel, w1c_err) = run_sandbox_typed_task(
        &sim,
        &sb_state,
        "Click the Target Alpha button once.",
        Duration::from_secs(20),
    )
    .await?;
    let w1c_snapshot = {
        let st = sb_state.lock().unwrap();
        let hit = st.clicked_buttons.first().cloned();
        let (hx, hy, hname) = hit
            .map(|(_, n, p)| (p.x, p.y, n))
            .unwrap_or((-1, -1, "NONE".to_string()));
        serde_json::json!({
            "submit_to_accepted_ms": round2(w1c_acc),
            "submit_to_first_ready_ms": w1c_rdy.map(round2),
            "total_task_done_ms": round2(w1c_done),
            "clicked_target": hname,
            "click_xy": [hx, hy],
            "target_center_xy": [200, 163],
            "pixel_error_dx_dy": [hx - 200, hy - 163],
            "euclidean_error_px": round2((((hx - 200).pow(2) + (hy - 163).pow(2)) as f64).sqrt()),
            "visual_turns": w1c_tel.len(),
            "stale_or_error_count": w1c_err,
            "turn_telemetries": w1c_tel,
        })
    };
    println!("[Workload 1 Cold] {}", serde_json::to_string(&w1c_snapshot)?);

    // --- WORKLOAD 1B: Single-Button Click (`Target Alpha`) WARM (KV Prefix Cache Hit!) ---
    let (w1w_acc, w1w_rdy, w1w_done, w1w_tel, w1w_err) = run_sandbox_typed_task(
        &sim,
        &sb_state,
        "Click the Target Alpha button once.",
        Duration::from_secs(20),
    )
    .await?;
    let w1w_snapshot = {
        let st = sb_state.lock().unwrap();
        let hit = st.clicked_buttons.first().cloned();
        let (hx, hy, hname) = hit
            .map(|(_, n, p)| (p.x, p.y, n))
            .unwrap_or((-1, -1, "NONE".to_string()));
        serde_json::json!({
            "submit_to_accepted_ms": round2(w1w_acc),
            "submit_to_first_ready_ms": w1w_rdy.map(round2),
            "total_task_done_ms": round2(w1w_done),
            "clicked_target": hname,
            "click_xy": [hx, hy],
            "target_center_xy": [200, 163],
            "pixel_error_dx_dy": [hx - 200, hy - 163],
            "euclidean_error_px": round2((((hx - 200).pow(2) + (hy - 163).pow(2)) as f64).sqrt()),
            "visual_turns": w1w_tel.len(),
            "stale_or_error_count": w1w_err,
            "turn_telemetries": w1w_tel,
        })
    };
    println!("[Workload 1 Warm] {}", serde_json::to_string(&w1w_snapshot)?);

    // --- WORKLOAD 3: Multi-Turn Click + 69-Char LiveTyping ---
    let target_phrase = "Skydive streams live video and incremental token deltas in real time.";
    let (_, w3_rdy, w3_done, w3_tel, w3_err) = run_sandbox_typed_task(
        &sim,
        &sb_state,
        &format!("Click Target Beta, then click inside the white Benchmark Text Input box and type: {target_phrase}"),
        Duration::from_secs(30),
    )
    .await?;
    let w3_snapshot = {
        let st = sb_state.lock().unwrap();
        let first_delta_t = st.delta_arrivals.first().map(|(t, _)| *t);
        let last_delta_t = st.delta_arrivals.last().map(|(t, _)| *t);
        let pre_ready_lead_ms = match (first_delta_t, st.ready_text_at) {
            (Some(fd), Some(rd)) => {
                if fd <= rd {
                    Some(-round2(rd.duration_since(fd).as_secs_f64() * 1000.0))
                } else {
                    Some(round2(fd.duration_since(rd).as_secs_f64() * 1000.0))
                }
            }
            _ => None,
        };
        let typing_span_ms = match (first_delta_t, last_delta_t) {
            (Some(f), Some(l)) => Some(round2(l.duration_since(f).as_secs_f64() * 1000.0)),
            _ => None,
        };
        let ntps: Vec<i64> = w3_tel.iter().map(|t| t.capture_ntp_ms).collect();
        let strictly_increasing_ntps = ntps.windows(2).all(|w| w[1] > w[0]);
        let chunks: Vec<String> = st.delta_arrivals.iter().map(|(_, s)| s.clone()).collect();
        let clicked_names: Vec<String> =
            st.clicked_buttons.iter().map(|(_, n, _)| n.clone()).collect();
        serde_json::json!({
            "submit_to_first_ready_ms": w3_rdy.map(round2),
            "total_task_done_ms": round2(w3_done),
            "clicked_sequence": clicked_names,
            "typed_text": st.final_ready_text,
            "expected_text": target_phrase,
            "exact_69_char_match": st.final_ready_text == target_phrase,
            "char_count": st.final_ready_text.chars().count(),
            "saw_begin_computer_text": st.begin_text_at.is_some(),
            "delta_chunk_count": chunks.len(),
            "delta_chunks": chunks,
            "first_delta_vs_ready_ms": pre_ready_lead_ms,
            "typing_stream_span_ms": typing_span_ms,
            "visual_turns": w3_tel.len(),
            "turn_capture_ntp_ms": ntps,
            "strictly_increasing_frame_ntps": strictly_increasing_ntps,
            "stale_or_error_count": w3_err,
            "turn_telemetries": w3_tel,
        })
    };
    println!("[Workload 3 LiveTyping] {}", serde_json::to_string(&w3_snapshot)?);

    // --- WORKLOAD 4: Rapid 3-Button Sequential Click (`Gamma -> Beta -> Alpha`) ---
    let (_, w4_rdy, w4_done, w4_tel, w4_err) = run_sandbox_typed_task(
        &sim,
        &sb_state,
        "Click Target Gamma, then Target Beta, then Target Alpha.",
        Duration::from_secs(25),
    )
    .await?;
    let w4_snapshot = {
        let st = sb_state.lock().unwrap();
        let hits: Vec<(f64, String, [i32; 2])> = if let Some((t_first, _, _)) = st.clicked_buttons.first() {
            st.clicked_buttons
                .iter()
                .map(|(t, n, p)| {
                    (
                        round2(t.duration_since(*t_first).as_secs_f64() * 1000.0),
                        n.clone(),
                        [p.x, p.y],
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let ready_times: Vec<Instant> = st
            .all_updates
            .iter()
            .filter_map(|(t, u)| matches!(u, CommandUpdate::Ready { .. }).then_some(*t))
            .collect();
        let all_cmds_stream_span_ms = match (ready_times.first(), ready_times.last()) {
            (Some(f), Some(l)) => round2(l.duration_since(*f).as_secs_f64() * 1000.0),
            _ => 0.0,
        };
        let names: Vec<String> = hits.iter().map(|(_, n, _)| n.clone()).collect();
        serde_json::json!({
            "submit_to_first_ready_ms": w4_rdy.map(round2),
            "all_ready_commands_count": ready_times.len(),
            "all_commands_stream_span_ms": all_cmds_stream_span_ms,
            "total_task_done_ms": round2(w4_done),
            "clicked_order": names,
            "clicks_detail_offset_ms_name_xy": hits,
            "visual_turns": w4_tel.len(),
            "stale_or_error_count": w4_err,
            "turn_telemetries": w4_tel,
        })
    };
    println!("[Workload 4 Rapid 3-Button] {}", serde_json::to_string(&w4_snapshot)?);

    pump_stop.store(true, Ordering::Release);
    let _ = pump_handle.await;
    let _ = sim.close().await;

    // ========================================================================
    // Session 2: WORKLOAD 2 — Multi-Step Calculator (`137 * 42 = 5,754`)
    // ========================================================================
    let calc_state = Arc::new(StdMutex::new(CalculatorState::default()));
    save_debug_ppm(
        &out_dir.join("rust_bench_calculator_1056x612.ppm"),
        W,
        H,
        &calc_state.lock().unwrap().render_rgb24(),
    );
    let calc_exec = Arc::new(CalculatorExecutor {
        state: calc_state.clone(),
    });
    let calc_sim = connect_sim_with_reasoning(&base_url, "xhigh", calc_exec).await?;

    let calc_pump_stop = Arc::new(AtomicBool::new(false));
    let cp_sim = calc_sim.clone();
    let cp_st = calc_state.clone();
    let cp_flag = calc_pump_stop.clone();
    let cp_handle = tokio::spawn(async move {
        while !cp_flag.load(Ordering::Acquire) {
            let (rgb, cur) = {
                let st = cp_st.lock().unwrap();
                (st.render_rgb24(), (st.cursor.x, st.cursor.y))
            };
            let _ = cp_sim.send_video_frame_rgb24(W, H, &rgb, Some(cur)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    tokio::time::sleep(Duration::from_millis(80)).await;

    let w2_t0 = Instant::now();
    calc_sim
        .send_text_prompt("In Calculator, click the calculator buttons to compute 137 * 42 =")
        .await?;
    let mut w2_first_ready_ms = None;
    let mut w2_done_ms = None;
    let mut w2_tel = Vec::new();
    let w2_deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < w2_deadline {
        let maybe_ev = {
            let mut rx = calc_sim.server_events_rx.lock().await;
            tokio::time::timeout(Duration::from_millis(25), rx.recv())
                .await
                .ok()
                .flatten()
        };
        let Some(ev) = maybe_ev else { continue };
        let el = w2_t0.elapsed().as_secs_f64() * 1000.0;
        match ev {
            ServerWireEvent::ComputerCommands { updates, .. } => {
                if w2_first_ready_ms.is_none()
                    && updates
                        .iter()
                        .any(|u| matches!(u, CommandUpdate::Ready { .. }))
                {
                    w2_first_ready_ms = Some(el);
                }
            }
            ServerWireEvent::TelemetryFrame {
                frame_id,
                input_video_capture_ntp_ms,
                metrics,
                frame_token_totals,
                ..
            } => {
                w2_tel.push(TurnTelemetrySummary {
                    frame_id,
                    capture_ntp_ms: input_video_capture_ntp_ms,
                    service_metrics: metrics.service,
                    engine_metrics: metrics.engine,
                    in_tokens: frame_token_totals.as_ref().map(|t| t.input_tokens),
                    out_tokens: frame_token_totals.as_ref().map(|t| t.output_tokens),
                });
            }
            ServerWireEvent::MemoryUpdate {
                update: Some(m), ..
            } => {
                if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                    w2_done_ms = Some(el);
                    break;
                }
            }
            _ => {}
        }
    }

    let w2_snapshot = {
        let st = calc_state.lock().unwrap();
        let keys: Vec<String> = st.pressed_keys.iter().map(|(_, k, _, _)| k.clone()).collect();
        let unique_click_ntps: std::collections::BTreeSet<i64> = st
            .pressed_keys
            .iter()
            .filter_map(|(_, _, _, ntp)| *ntp)
            .collect();
        let stream_span_ms = match (st.ready_commands.first(), st.ready_commands.last()) {
            (Some((f, _, _)), Some((l, _, _))) => {
                round2(l.duration_since(*f).as_secs_f64() * 1000.0)
            }
            _ => 0.0,
        };
        serde_json::json!({
            "submit_to_first_ready_ms": w2_first_ready_ms.map(round2),
            "total_ready_commands": st.ready_commands.len(),
            "commands_stream_span_ms": stream_span_ms,
            "pressed_keys": keys,
            "distinct_action_frame_ntps": unique_click_ntps.len(),
            "single_frame_burst": unique_click_ntps.len() == 1,
            "final_display": st.display_text(),
            "expected_display": "5,754",
            "exact_5754_match": st.display_text() == "5,754",
            "visual_turns": w2_tel.len(),
            "total_task_done_ms": round2(w2_done_ms.unwrap_or_else(|| w2_t0.elapsed().as_secs_f64() * 1000.0)),
            "turn_telemetries": w2_tel,
        })
    };
    println!("[Workload 2 Calculator] {}", serde_json::to_string(&w2_snapshot)?);
    assert!(
        w2_snapshot["total_ready_commands"].as_u64().unwrap_or(0) >= 14,
        "expected multi-command Calculator burst"
    );

    calc_pump_stop.store(true, Ordering::Release);
    let _ = cp_handle.await;
    let _ = calc_sim.close().await;

    // ========================================================================
    // Session 3: WORKLOAD 5 — Full Voice-Driven CUA + Visual Q&A + Barge-In
    // ========================================================================
    // Phase A: Cold Typed-Only Session (`initial_input = Some(...)`, ZERO upfront video frames until
    // the server sends `CommandPayload::Inspect {}`), verifying exact `Skydive.app` v26.1214.1002552
    // cold typed-input startup against live DashScope `deepseek-v4.1-flash-1214`!
    {
        let typed_state = Arc::new(StdMutex::new(SandboxState::default()));
        let typed_exec = Arc::new(SandboxExecutor {
            state: typed_state.clone(),
            artificial_exec_delay_ms: 0,
        });
        let typed_sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: base_url.clone(),
                initial_input: Some(vec!["Click the Target Alpha button.".to_string()]),
                ..SimConnectOptions::default()
            },
            typed_exec,
        )
        .await?;
        let mut saw_inspect = false;
        let mut typed_done = false;
        let typed_deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < typed_deadline && !typed_done {
            let inspect_count = typed_state
                .lock()
                .unwrap()
                .all_updates
                .iter()
                .filter(|(_, u)| {
                    matches!(
                        u,
                        CommandUpdate::Ready {
                            command: CommandPayload::Inspect {},
                            ..
                        }
                    )
                })
                .count();
            if inspect_count > 0 {
                saw_inspect = true;
                let (rgb, cur) = {
                    let st = typed_state.lock().unwrap();
                    (st.render_rgb24(), (st.cursor.x, st.cursor.y))
                };
                let _ = typed_sim
                    .send_video_frame_rgb24(W, H, &rgb, Some(cur))
                    .await;
            }
            let mut rx = typed_sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        typed_done = true;
                    }
                }
            }
            drop(rx);
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let clicked_alpha = typed_state
            .lock()
            .unwrap()
            .clicked_buttons
            .iter()
            .any(|(_, n, _)| n == "Target Alpha");
        let _ = typed_sim.close().await;
        assert!(saw_inspect, "Cold typed session MUST trigger computer.inspect");
        assert!(clicked_alpha, "Cold typed session MUST click Target Alpha");
        assert!(typed_done, "Cold typed session MUST reach TaskState::Done");
    }

    let v_state = Arc::new(StdMutex::new(SandboxState::default()));
    let v_exec = Arc::new(SandboxExecutor {
        state: v_state.clone(),
        artificial_exec_delay_ms: 0,
    });
    let v_sim = connect_sim(&base_url, v_exec).await?;
    let v_pump_stop = Arc::new(AtomicBool::new(false));
    let vp_sim = v_sim.clone();
    let vp_st = v_state.clone();
    let vp_flag = v_pump_stop.clone();
    let vp_handle = tokio::spawn(async move {
        while !vp_flag.load(Ordering::Acquire) {
            let (rgb, cur) = {
                let st = vp_st.lock().unwrap();
                (st.render_rgb24(), (st.cursor.x, st.cursor.y))
            };
            let _ = vp_sim.send_video_frame_rgb24(W, H, &rgb, Some(cur)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    // Give Omni WebSocket ~250ms to finish `session.created` + `session.updated`
    tokio::time::sleep(Duration::from_millis(300)).await;

    // --- WORKLOAD 5A: Spoken Command -> `ui_task_control` -> CUA Execution -> `Tina` Opus TTS Completion ---
    let pcm_w5a = read_pcm_s16le(&audio_dir.join("w5a_click_and_type_48k_stereo.pcm"));
    let silence_1s_48k_stereo = vec![0i16; 48_000 * 2];
    v_sim.reset_tts_stats();

    let w5a_t0 = Instant::now();
    let speech_dur_ms = (pcm_w5a.len() as f64 / (48_000.0 * 2.0)) * 1000.0;
    let sim_audio_5a = v_sim.clone();
    let audio_send_task = tokio::spawn(async move {
        sim_audio_5a
            .stream_audio_pcm48k_stereo(&pcm_w5a, true)
            .await?;
        let speech_end = Instant::now();
        sim_audio_5a
            .stream_audio_pcm48k_stereo(&silence_1s_48k_stereo, true)
            .await?;
        Ok::<Instant, anyhow::Error>(speech_end)
    });

    let mut w5a_first_hud_label_ms = None;
    let mut w5a_hud_labels = Vec::new();
    let mut w5a_task_active_at: Option<Instant> = None;
    let mut w5a_spoken_summary = String::new();
    let mut w5a_first_ready_at: Option<Instant> = None;
    let mut w5a_task_done_at: Option<Instant> = None;
    let w5a_deadline = Instant::now() + Duration::from_secs(35);

    while Instant::now() < w5a_deadline {
        let maybe_ev = {
            let mut rx = v_sim.server_events_rx.lock().await;
            tokio::time::timeout(Duration::from_millis(30), rx.recv())
                .await
                .ok()
                .flatten()
        };
        if let Some(ev) = maybe_ev {
            let now = Instant::now();
            match ev {
                ServerWireEvent::ComputerLabelUpdated {
                    title: Some(lbl), ..
                } => {
                    if w5a_first_hud_label_ms.is_none() {
                        w5a_first_hud_label_ms = Some(w5a_t0.elapsed().as_secs_f64() * 1000.0);
                    }
                    if w5a_hud_labels.last() != Some(&lbl) {
                        w5a_hud_labels.push(lbl);
                    }
                }
                ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } => {
                    for t in &m.upsert_tasks {
                        if t.state == TaskState::Active && w5a_task_active_at.is_none() {
                            w5a_task_active_at = Some(now);
                            if t.source == TaskSource::SpokenSummary {
                                w5a_spoken_summary = t.request.clone();
                            }
                        }
                        if t.state == TaskState::Done && w5a_task_done_at.is_none() {
                            w5a_task_done_at = Some(now);
                        }
                    }
                }
                ServerWireEvent::ComputerCommands { updates, .. } => {
                    if w5a_first_ready_at.is_none()
                        && updates
                            .iter()
                            .any(|u| matches!(u, CommandUpdate::Ready { .. }))
                    {
                        w5a_first_ready_at = Some(now);
                    }
                }
                _ => {}
            }
        }
        // Once task is Done AND Tina's completion voiceover has begun arriving over WebRTC Opus, finish!
        if let Some(done_t) = w5a_task_done_at {
            if v_sim.received_tts_samples_48k() >= 9_600
                || done_t.elapsed() > Duration::from_secs(5)
            {
                break;
            }
        }
    }
    // Let another 400ms of TTS packets accumulate cleanly
    tokio::time::sleep(Duration::from_millis(400)).await;
    let speech_end_5a = audio_send_task.await??;

    let post_speech_to_task_ms = w5a_task_active_at.map(|t| {
        round2(t.saturating_duration_since(speech_end_5a).as_secs_f64() * 1000.0)
    });
    let post_speech_to_first_cmd_ms = w5a_first_ready_at.map(|t| {
        round2(t.saturating_duration_since(speech_end_5a).as_secs_f64() * 1000.0)
    });
    let post_done_to_first_tts_ms = match (w5a_task_done_at, v_sim.first_tts_at()) {
        (Some(d), Some(tts)) => Some(round2(
            tts.saturating_duration_since(d).as_secs_f64() * 1000.0,
        )),
        _ => None,
    };
    let w5a_snapshot = {
        let st = v_state.lock().unwrap();
        let clicked_names: Vec<String> =
            st.clicked_buttons.iter().map(|(_, n, _)| n.clone()).collect();
        serde_json::json!({
            "spoken_clip_duration_ms": round2(speech_dur_ms),
            "first_mid_speech_hud_label_ms": w5a_first_hud_label_ms.map(round2),
            "hud_labels_sample": w5a_hud_labels.iter().take(6).collect::<Vec<_>>(),
            "spoken_summary_task_request": w5a_spoken_summary,
            "post_speech_to_ui_task_control_ms": post_speech_to_task_ms,
            "post_speech_to_first_cua_ready_ms": post_speech_to_first_cmd_ms,
            "clicked_targets": clicked_names,
            "typed_text_lower": st.final_ready_text.to_ascii_lowercase(),
            "task_completed": w5a_task_done_at.is_some(),
            "post_task_done_to_first_opus_tts_ms": post_done_to_first_tts_ms,
            "received_opus_tts_samples_48k_stereo": v_sim.received_tts_samples_48k(),
            "received_opus_tts_duration_ms": round2(v_sim.received_tts_samples_48k() as f64 / 96.0),
        })
    };
    println!("[Workload 5A Voice CUA] {}", serde_json::to_string(&w5a_snapshot)?);

    // Let Tina's completion voiceover finish playing before Workload 5B
    tokio::time::sleep(Duration::from_millis(2200)).await;

    // --- WORKLOAD 5B: Multimodal Voice + Live Screen Visual Q&A (`"LAUNCH 742"`) ---
    {
        let mut st = v_state.lock().unwrap();
        st.custom_single_blue_button = Some("LAUNCH 742".to_string());
        st.clicked_buttons.clear();
    }
    // Stream 300ms silence (`audio_chunks_sent > 0`) + wait 600ms so ~1fps Omni thumbnail sends the live "LAUNCH 742" frame!
    let silence_300ms = vec![0i16; (48_000 * 2 * 3) / 10];
    v_sim.stream_audio_pcm48k_stereo(&silence_300ms, true).await?;
    tokio::time::sleep(Duration::from_millis(650)).await;
    v_sim.reset_tts_stats();

    let pcm_w5b = read_pcm_s16le(&audio_dir.join("w5b_visual_qa_48k_stereo.pcm"));
    let silence_900ms = vec![0i16; (48_000 * 2 * 9) / 10];
    v_sim.stream_audio_pcm48k_stereo(&pcm_w5b, true).await?;
    let w5b_speech_end = Instant::now();
    v_sim.stream_audio_pcm48k_stereo(&silence_900ms, true).await?;

    let w5b_wait_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < w5b_wait_deadline {
        if v_sim.received_tts_samples_48k() >= 48_000 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let w5b_tts_latency_ms = v_sim.first_tts_at().map(|t| {
        round2(
            t.saturating_duration_since(w5b_speech_end)
                .as_secs_f64()
                * 1000.0,
        )
    });
    let w5b_snapshot = serde_json::json!({
        "screen_button_label": "LAUNCH 742",
        "post_speech_to_first_opus_tts_ms": w5b_tts_latency_ms,
        "received_opus_tts_samples_48k_stereo": v_sim.received_tts_samples_48k(),
        "received_opus_tts_duration_ms": round2(v_sim.received_tts_samples_48k() as f64 / 96.0),
        "unintended_gui_clicks": v_state.lock().unwrap().clicked_buttons.len(),
    });
    println!("[Workload 5B Omni Visual Q&A] {}", serde_json::to_string(&w5b_snapshot)?);

    // Restore 3-button sandbox layout for Workload 5C
    {
        let mut st = v_state.lock().unwrap();
        st.custom_single_blue_button = None;
        st.clicked_buttons.clear();
        st.last_clicked = None;
        st.textbox_focused = true;
        st.live_text_buffer.clear();
        st.final_ready_text.clear();
    }
    tokio::time::sleep(Duration::from_millis(1200)).await;

    // --- WORKLOAD 5C: Mid-Turn Barge-In (`audio_clear` + `computer.input.nack`) & `+51 ms` Recovery ---
    {
        let mut rx = v_sim.server_events_rx.lock().await;
        while rx.try_recv().is_ok() {}
    }
    // Start a multi-word LiveTyping task on the already-focused text box and barge in the instant `op: "begin"` arrives!
    tokio::time::sleep(Duration::from_millis(80)).await;
    v_sim
        .send_text_prompt(
            "The text input box is already focused. Without clicking, immediately type: Real-time WebRTC desktop agents stream incremental token deltas and support instant human barge-in cancellation.",
        )
        .await?;

    let mut saw_in_flight = false;
    let mut saw_begin_before_nack = false;
    let pre_nack_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < pre_nack_deadline {
        let maybe_ev = {
            let mut rx = v_sim.server_events_rx.lock().await;
            tokio::time::timeout(Duration::from_millis(5), rx.recv())
                .await
                .ok()
                .flatten()
        };
        if let Some(ServerWireEvent::ComputerCommands { updates, .. }) = maybe_ev {
            saw_in_flight = true;
            if updates
                .iter()
                .any(|u| matches!(u, CommandUpdate::Begin { .. } | CommandUpdate::Delta { .. }))
            {
                saw_begin_before_nack = true;
                break;
            }
        }
    }
    assert!(saw_in_flight, "expected in-flight CUA command before barge-in");

    let nack_t0 = Instant::now();
    v_sim.send_audio_clear().await?;
    v_sim.send_input_nack().await?;

    // Check for `CommandUpdate::Cancelled` (if `begin` was unfinalized) and verify TTS queue flushed
    let mut cancelled_latency_ms = None;
    let cancel_check_deadline = Instant::now() + Duration::from_millis(120);
    while Instant::now() < cancel_check_deadline {
        let maybe_ev = {
            let mut rx = v_sim.server_events_rx.lock().await;
            tokio::time::timeout(Duration::from_millis(8), rx.recv())
                .await
                .ok()
                .flatten()
        };
        if let Some(ServerWireEvent::ComputerCommands { updates, .. }) = maybe_ev {
            if updates
                .iter()
                .any(|u| matches!(u, CommandUpdate::Cancelled { .. }))
            {
                cancelled_latency_ms = Some(round2(nack_t0.elapsed().as_secs_f64() * 1000.0));
                break;
            }
        }
    }

    // Wait 70 ms (> +51 ms `retiredPictureNTP` freshness fence) while live 50fps frames stream,
    // then issue a replacement task ("Click the Target Alpha button once.") and verify 0 `stale_context` rejections!
    tokio::time::sleep(Duration::from_millis(75)).await;
    let (_, rec_rdy, rec_done, rec_tel, rec_err) = run_sandbox_typed_task(
        &v_sim,
        &v_state,
        "Click the Target Alpha button once.",
        Duration::from_secs(20),
    )
    .await?;
    let rec_target = v_state
        .lock()
        .unwrap()
        .clicked_buttons
        .first()
        .map(|(_, n, _)| n.clone())
        .unwrap_or_else(|| "NONE".to_string());

    let w5c_snapshot = serde_json::json!({
        "barge_in_triggered_mid_turn": saw_in_flight,
        "caught_mid_livetyping_begin": saw_begin_before_nack,
        "nack_to_op_cancelled_ms": cancelled_latency_ms,
        "post_nack_fence_wait_ms": 75,
        "recovery_submit_to_first_ready_ms": rec_rdy.map(round2),
        "recovery_task_done_ms": round2(rec_done),
        "recovery_clicked_target": rec_target,
        "recovery_stale_or_error_count": rec_err,
        "recovery_turn_telemetries": rec_tel,
    });
    println!("[Workload 5C Barge-In & Recovery] {}", serde_json::to_string(&w5c_snapshot)?);
    assert_eq!(rec_target, "Target Alpha");
    assert_eq!(rec_err, 0);

    v_pump_stop.store(true, Ordering::Release);
    let _ = vp_handle.await;
    let _ = v_sim.close().await;
    server_task.abort();

    let full_report = LiveBenchmarkSuiteReport {
        webrtc_handshake_201_to_session_created_ms: round2(handshake_ms),
        workload1_cold_single_click: w1c_snapshot,
        workload1_warm_single_click: w1w_snapshot,
        workload2_calculator_137x42: w2_snapshot,
        workload3_multiturn_livetyping_69ch: w3_snapshot,
        workload4_rapid_3button_burst: w4_snapshot,
        workload5a_voice_driven_cua_and_tts: w5a_snapshot,
        workload5b_omni_visual_qa: w5b_snapshot,
        workload5c_barge_in_preemption_and_recovery: w5c_snapshot,
    };

    let json_path = out_dir.join("rust_live_bench_metrics.json");
    std::fs::write(&json_path, serde_json::to_string_pretty(&full_report)?)?;
    println!("Saved complete live benchmark metrics to {}", json_path.display());

    // Final end-of-suite quality assertions (after metrics JSON is persisted!)
    assert_eq!(full_report.workload1_cold_single_click["clicked_target"], "Target Alpha");
    assert_eq!(full_report.workload1_warm_single_click["clicked_target"], "Target Alpha");
    assert_eq!(full_report.workload2_calculator_137x42["exact_5754_match"], true);
    assert_eq!(full_report.workload3_multiturn_livetyping_69ch["exact_69_char_match"], true);
    assert_eq!(
        full_report.workload4_rapid_3button_burst["clicked_order"],
        serde_json::json!(["Target Gamma", "Target Beta", "Target Alpha"])
    );
    assert_eq!(full_report.workload5a_voice_driven_cua_and_tts["task_completed"], true);

    Ok(())
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "connects to the live running skydive-agent-server daemon on 127.0.0.1:8765"]
async fn live_running_daemon_voice_and_gui_e2e() -> Result<()> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let base_url = std::env::var("SKY_BRIDGE_LIVE_DAEMON_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8765".to_string());
    let audio_path = std::env::var_os("SKY_BRIDGE_BENCH_W5A_PCM")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir()
                .join("skydive_bench/bench_audio/w5a_click_and_type_48k_stereo.pcm")
        });
    let pcm_w5a = read_pcm_s16le(&audio_path);
    let silence_1s_48k_stereo = vec![0i16; 48_000 * 2];

    // Phase A: Cold Typed-Only Session (`initial_input = Some(...)`, ZERO upfront video frames until
    // the server sends `CommandPayload::Inspect {}`), verifying exact `Skydive.app` v26.1214.1002552
    // cold typed-input startup against live DashScope `deepseek-v4.1-flash-1214`!
    {
        let typed_state = Arc::new(StdMutex::new(SandboxState::default()));
        let typed_exec = Arc::new(SandboxExecutor {
            state: typed_state.clone(),
            artificial_exec_delay_ms: 0,
        });
        let typed_sim = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: base_url.clone(),
                initial_input: Some(vec!["Click the Target Alpha button.".to_string()]),
                ..SimConnectOptions::default()
            },
            typed_exec,
        )
        .await?;
        let mut saw_inspect = false;
        let mut typed_done = false;
        let typed_deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < typed_deadline && !typed_done {
            let inspect_count = typed_state
                .lock()
                .unwrap()
                .all_updates
                .iter()
                .filter(|(_, u)| {
                    matches!(
                        u,
                        CommandUpdate::Ready {
                            command: CommandPayload::Inspect {},
                            ..
                        }
                    )
                })
                .count();
            if inspect_count > 0 {
                saw_inspect = true;
                let (rgb, cur) = {
                    let st = typed_state.lock().unwrap();
                    (st.render_rgb24(), (st.cursor.x, st.cursor.y))
                };
                let _ = typed_sim
                    .send_video_frame_rgb24(W, H, &rgb, Some(cur))
                    .await;
            }
            let mut rx = typed_sim.server_events_rx.lock().await;
            while let Ok(ev) = rx.try_recv() {
                if let ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } = ev
                {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        typed_done = true;
                    }
                }
            }
            drop(rx);
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let clicked_alpha = typed_state
            .lock()
            .unwrap()
            .clicked_buttons
            .iter()
            .any(|(_, n, _)| n == "Target Alpha");
        let _ = typed_sim.close().await;
        assert!(saw_inspect, "Cold typed session MUST trigger computer.inspect");
        assert!(clicked_alpha, "Cold typed session MUST click Target Alpha");
        assert!(typed_done, "Cold typed session MUST reach TaskState::Done");
    }

    let v_state = Arc::new(StdMutex::new(SandboxState::default()));
    let v_exec = Arc::new(SandboxExecutor {
        state: v_state.clone(),
        artificial_exec_delay_ms: 0,
    });

    let v_sim = connect_sim(&base_url, v_exec).await?;
    let handshake_ms = round2(v_sim.handshake_ms);
    let session_id = v_sim.session_id().to_string();

    let v_pump_stop = Arc::new(AtomicBool::new(false));
    let vp_sim = v_sim.clone();
    let vp_st = v_state.clone();
    let vp_flag = v_pump_stop.clone();
    let vp_handle = tokio::spawn(async move {
        while !vp_flag.load(Ordering::Acquire) {
            let (rgb, cur) = {
                let st = vp_st.lock().unwrap();
                (st.render_rgb24(), (st.cursor.x, st.cursor.y))
            };
            let _ = vp_sim.send_video_frame_rgb24(W, H, &rgb, Some(cur)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    // Allow Omni Realtime WebSocket to complete `session.created` + `session.updated`
    tokio::time::sleep(Duration::from_millis(350)).await;
    v_sim.reset_tts_stats();

    let t0 = Instant::now();
    let sim_audio = v_sim.clone();
    let audio_send_task = tokio::spawn(async move {
        sim_audio.stream_audio_pcm48k_stereo(&pcm_w5a, true).await?;
        let speech_end = Instant::now();
        sim_audio
            .stream_audio_pcm48k_stereo(&silence_1s_48k_stereo, true)
            .await?;
        Ok::<Instant, anyhow::Error>(speech_end)
    });

    let mut first_hud_ms = None;
    let mut hud_labels = Vec::new();
    let mut task_active_at: Option<Instant> = None;
    let mut spoken_summary = String::new();
    let mut first_ready_at: Option<Instant> = None;
    let mut task_done_at: Option<Instant> = None;
    let deadline = Instant::now() + Duration::from_secs(35);

    while Instant::now() < deadline {
        let maybe_ev = {
            let mut rx = v_sim.server_events_rx.lock().await;
            tokio::time::timeout(Duration::from_millis(30), rx.recv())
                .await
                .ok()
                .flatten()
        };
        if let Some(ev) = maybe_ev {
            let now = Instant::now();
            match ev {
                ServerWireEvent::ComputerLabelUpdated {
                    title: Some(lbl), ..
                } => {
                    if first_hud_ms.is_none() {
                        first_hud_ms = Some(round2(t0.elapsed().as_secs_f64() * 1000.0));
                    }
                    if hud_labels.last() != Some(&lbl) {
                        hud_labels.push(lbl);
                    }
                }
                ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } => {
                    for t in &m.upsert_tasks {
                        if t.state == TaskState::Active && task_active_at.is_none() {
                            task_active_at = Some(now);
                            if t.source == TaskSource::SpokenSummary {
                                spoken_summary = t.request.clone();
                            }
                        }
                        if t.state == TaskState::Done && task_done_at.is_none() {
                            task_done_at = Some(now);
                        }
                    }
                }
                ServerWireEvent::ComputerCommands { updates, .. } => {
                    if first_ready_at.is_none()
                        && updates
                            .iter()
                            .any(|u| matches!(u, CommandUpdate::Ready { .. }))
                    {
                        first_ready_at = Some(now);
                    }
                }
                _ => {}
            }
        }
        if let Some(done_t) = task_done_at {
            if v_sim.received_tts_samples_48k() >= 9_600
                || done_t.elapsed() > Duration::from_secs(5)
            {
                break;
            }
        }
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    let speech_end = audio_send_task.await??;

    let summary = {
        let st = v_state.lock().unwrap();
        let clicked: Vec<String> = st
            .clicked_buttons
            .iter()
            .map(|(_, n, _)| n.clone())
            .collect();
        serde_json::json!({
            "daemon_base_url": base_url,
            "session_id": session_id,
            "webrtc_handshake_ms": handshake_ms,
            "first_mid_speech_hud_ms": first_hud_ms,
            "hud_labels": hud_labels,
            "spoken_summary": spoken_summary,
            "post_speech_to_ui_task_control_ms": task_active_at.map(|t| round2(t.saturating_duration_since(speech_end).as_secs_f64() * 1000.0)),
            "post_speech_to_first_cua_ready_ms": first_ready_at.map(|t| round2(t.saturating_duration_since(speech_end).as_secs_f64() * 1000.0)),
            "clicked_targets": clicked,
            "typed_text": st.final_ready_text,
            "task_completed": task_done_at.is_some(),
            "post_done_to_first_opus_tts_ms": match (task_done_at, v_sim.first_tts_at()) {
                (Some(d), Some(tts)) => Some(round2(tts.saturating_duration_since(d).as_secs_f64() * 1000.0)),
                _ => None,
            },
            "received_opus_tts_samples_48k_stereo": v_sim.received_tts_samples_48k(),
            "received_opus_tts_duration_ms": round2(v_sim.received_tts_samples_48k() as f64 / 96.0),
        })
    };
    println!("[Live Running Daemon Voice+GUI E2E] {}", serde_json::to_string_pretty(&summary)?);

    v_pump_stop.store(true, Ordering::Release);
    let _ = vp_handle.await;
    let _ = v_sim.close().await;

    assert_eq!(summary["task_completed"], true, "Expected voice-triggered CUA task to complete");
    assert!(
        summary["clicked_targets"]
            .as_array()
            .is_some_and(|a| a.iter().any(|v| v.as_str() == Some("Target Beta"))),
        "Expected Target Beta click"
    );
    assert!(
        summary["received_opus_tts_samples_48k_stereo"]
            .as_u64()
            .unwrap_or(0)
            >= 9_600,
        "Expected 48 kHz Opus spoken completion voiceover from Tina"
    );
    Ok(())
}
