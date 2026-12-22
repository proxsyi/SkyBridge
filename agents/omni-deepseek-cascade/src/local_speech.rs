//! Turns microphone audio into typed-style instructions with an on-device recognizer.
//!
//! This module finds where speech starts and ends, runs the recognizer helper, and rejects late or
//! discarded results. The helper only converts one piece of speech to text at a time.
//!
//! Helper input frames are `tag, utterance id (u32 LE), length (u32 LE), payload`. The tags are
//! `a` (16 kHz mono PCM16 audio), `e` (end of speech) and `x` (discard). It answers with one JSON
//! line for each `e`: `{"id": 1, "text": "..."}`.

use crate::omni_client::{ActorCommand, OmniControlEvent, OmniSessionBridge};
use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{info, warn};

/// 20 ms at 16 kHz.
const FRAME: usize = 320;
const START_FRAMES: usize = 3;
const END_FRAMES: usize = 40;
const PREROLL_SAMPLES: usize = 15 * FRAME;
const MAX_SPEECH_FRAMES: usize = 1_500;
const MIN_SPEECH_RMS: f32 = 200.0;
const NOISE_RATIO: f32 = 3.0;
/// Ends speech when the client stops sending audio instead of sending silence.
const AUDIO_GAP: Duration = Duration::from_millis(800);
/// An instruction that arrives later than this may no longer match the screen.
const MAX_RESULT_AGE: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_FAILURES: u32 = 3;

#[derive(Debug, PartialEq)]
enum Segment {
    Audio(Vec<i16>),
    End,
}

/// Finds speech by comparing loudness with the recent background level.
struct Segmenter {
    pending: Vec<i16>,
    preroll: VecDeque<i16>,
    floor: f32,
    loud_frames: usize,
    quiet_frames: usize,
    speech_frames: usize,
    speaking: bool,
}

impl Segmenter {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
            preroll: VecDeque::new(),
            floor: MIN_SPEECH_RMS / NOISE_RATIO,
            loud_frames: 0,
            quiet_frames: 0,
            speech_frames: 0,
            speaking: false,
        }
    }

    fn reset(&mut self) {
        let floor = self.floor;
        *self = Self::new();
        self.floor = floor;
    }

    fn push(&mut self, samples: &[i16]) -> Vec<Segment> {
        self.pending.extend_from_slice(samples);
        let whole = self.pending.len() / FRAME * FRAME;
        let ready: Vec<i16> = self.pending.drain(..whole).collect();
        let mut out = Vec::new();
        for frame in ready.chunks_exact(FRAME) {
            self.push_frame(frame, &mut out);
        }
        out
    }

    fn push_frame(&mut self, frame: &[i16], out: &mut Vec<Segment>) {
        let power = frame.iter().map(|&s| f32::from(s).powi(2)).sum::<f32>() / FRAME as f32;
        let rms = power.sqrt();
        let loud = rms > (self.floor * NOISE_RATIO).max(MIN_SPEECH_RMS);
        // Follow quieter sound quickly and louder sound slowly, so steady noise becomes background.
        self.floor = if rms < self.floor {
            self.floor * 0.8 + rms * 0.2
        } else {
            (self.floor.max(1.0) * 1.002).min(rms)
        };

        if !self.speaking {
            self.preroll.extend(frame);
            let extra = self.preroll.len().saturating_sub(PREROLL_SAMPLES);
            self.preroll.drain(..extra);
            self.loud_frames = if loud { self.loud_frames + 1 } else { 0 };
            if self.loud_frames >= START_FRAMES {
                self.speaking = true;
                self.quiet_frames = 0;
                self.speech_frames = 0;
                out.push(Segment::Audio(self.preroll.drain(..).collect()));
            }
            return;
        }

        out.push(Segment::Audio(frame.to_vec()));
        self.speech_frames += 1;
        self.quiet_frames = if loud { 0 } else { self.quiet_frames + 1 };
        if self.quiet_frames >= END_FRAMES || self.speech_frames >= MAX_SPEECH_FRAMES {
            self.reset();
            out.push(Segment::End);
        }
    }
}

#[derive(Deserialize)]
struct HelperReply {
    id: Option<u32>,
    text: Option<String>,
    error: Option<String>,
}

struct Helper {
    _child: Child,
    stdin: ChildStdin,
    replies: mpsc::Receiver<HelperReply>,
}

impl Helper {
    fn start(path: &Path) -> Result<Self> {
        let mut command = Command::new(path);
        // The helper has no use for provider keys, so it only gets what it needs to run.
        command.env_clear();
        for key in ["HOME", "PATH", "TMPDIR", "LANG", "SKY_BRIDGE_SPEECH_LOCALE"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("could not start speech helper {}", path.display()))?;
        let stdin = child.stdin.take().context("speech helper has no input")?;
        let stdout = child.stdout.take().context("speech helper has no output")?;
        let (tx, replies) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(reply) = serde_json::from_str(&line) {
                    if tx.send(reply).await.is_err() {
                        break;
                    }
                }
            }
        });
        Ok(Self {
            _child: child,
            stdin,
            replies,
        })
    }

    async fn send(&mut self, tag: u8, id: u32, samples: &[i16]) -> Result<()> {
        let mut frame = Vec::with_capacity(9 + samples.len() * 2);
        frame.push(tag);
        frame.extend_from_slice(&id.to_le_bytes());
        frame.extend_from_slice(&((samples.len() * 2) as u32).to_le_bytes());
        for sample in samples {
            frame.extend_from_slice(&sample.to_le_bytes());
        }
        tokio::time::timeout(WRITE_TIMEOUT, self.stdin.write_all(&frame))
            .await
            .context("speech helper stopped reading")??;
        Ok(())
    }
}

struct LocalSpeech {
    path: PathBuf,
    helper: Option<Helper>,
    failures: u32,
    segmenter: Segmenter,
    id: u32,
    /// Finished speech still waiting for text, oldest first.
    waiting: VecDeque<(u32, Instant)>,
}

impl LocalSpeech {
    fn ensure_helper(&mut self) {
        if self.helper.is_some() || self.failures >= MAX_FAILURES {
            return;
        }
        match Helper::start(&self.path) {
            Ok(helper) => self.helper = Some(helper),
            Err(err) => self.helper_failed(&format!("{err:#}")),
        }
    }

    fn helper_failed(&mut self, reason: &str) {
        self.helper = None;
        self.waiting.clear();
        self.segmenter.reset();
        self.id += 1;
        self.failures += 1;
        if self.failures >= MAX_FAILURES {
            warn!(%reason, "local speech is off for this session; typed instructions still work");
        } else {
            warn!(%reason, "speech helper stopped; it will restart when audio arrives");
        }
    }

    async fn send(&mut self, tag: u8, samples: &[i16]) {
        if let Some(helper) = self.helper.as_mut() {
            if let Err(err) = helper.send(tag, self.id, samples).await {
                self.helper_failed(&format!("{err:#}"));
            }
        }
    }

    async fn audio(&mut self, samples: &[i16]) {
        self.ensure_helper();
        for segment in self.segmenter.push(samples) {
            match segment {
                Segment::Audio(samples) => self.send(b'a', &samples).await,
                Segment::End => self.end_speech().await,
            }
            if self.helper.is_none() {
                break;
            }
        }
    }

    async fn end_speech(&mut self) {
        self.segmenter.reset();
        self.waiting.push_back((self.id, Instant::now()));
        self.send(b'e', &[]).await;
        self.id += 1;
    }

    async fn discard(&mut self) {
        self.waiting.clear();
        if self.segmenter.speaking {
            self.send(b'x', &[]).await;
            self.id += 1;
        }
        self.segmenter.reset();
    }

    /// Returns the text when it is still wanted and recent enough to act on.
    fn accept(&mut self, reply: HelperReply) -> Option<String> {
        if let Some(error) = reply.error {
            warn!(%error, "speech helper reported a problem");
        }
        let id = reply.id?;
        let index = self
            .waiting
            .iter()
            .position(|(waiting, _)| *waiting == id)?;
        let (_, ended) = self.waiting.remove(index)?;
        let text = reply.text?.trim().to_owned();
        self.failures = 0;
        let elapsed = ended.elapsed();
        if elapsed > MAX_RESULT_AGE {
            warn!(
                elapsed_ms = elapsed.as_millis() as u64,
                "ignored a late speech result"
            );
            return None;
        }
        if text.is_empty() {
            return None;
        }
        info!(
            stage = "local_speech_final",
            elapsed_ms = elapsed.as_millis() as u64,
            "speech recognized"
        );
        Some(text)
    }
}

pub(crate) async fn run_local_speech_actor(
    path: PathBuf,
    bridge: Arc<dyn OmniSessionBridge>,
    mut commands: mpsc::UnboundedReceiver<ActorCommand>,
    audio_chunks: Arc<AtomicU64>,
) {
    let mut speech = LocalSpeech {
        path,
        helper: None,
        failures: 0,
        segmenter: Segmenter::new(),
        id: 1,
        waiting: VecDeque::new(),
    };
    // Start early so the first instruction does not wait for the recognizer to load.
    speech.ensure_helper();
    let mut last_audio = Instant::now();
    loop {
        let speaking = speech.segmenter.speaking;
        tokio::select! {
            command = commands.recv() => match command {
                Some(ActorCommand::PushAudio16k(samples)) => {
                    audio_chunks.fetch_add(1, Ordering::AcqRel);
                    last_audio = Instant::now();
                    speech.audio(&samples).await;
                }
                Some(ActorCommand::CancelResponse) => speech.discard().await,
                Some(ActorCommand::Shutdown) | None => break,
                Some(_) => {}
            },
            reply = next_reply(&mut speech.helper) => match reply {
                Some(reply) => {
                    if let Some(text) = speech.accept(reply) {
                        bridge
                            .on_control_event(OmniControlEvent::SpokenInstruction { text })
                            .await;
                    }
                }
                None => speech.helper_failed("the helper exited"),
            },
            _ = tokio::time::sleep_until(last_audio + AUDIO_GAP), if speaking => {
                speech.end_speech().await;
            }
        }
    }
}

async fn next_reply(helper: &mut Option<Helper>) -> Option<HelperReply> {
    match helper {
        Some(helper) => helper.replies.recv().await,
        None => std::future::pending().await,
    }
}

/// True when the whole instruction only asks to stop.
pub(crate) fn is_stop_instruction(text: &str) -> bool {
    let words: String = text
        .chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace())
        .collect::<String>()
        .to_lowercase();
    let words = words.split_whitespace().collect::<Vec<_>>().join(" ");
    matches!(
        words.as_str(),
        "stop"
            | "stop it"
            | "stop that"
            | "please stop"
            | "stop please"
            | "cancel"
            | "cancel it"
            | "cancel that"
            | "never mind"
            | "nevermind"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segments_speech_and_learns_steady_noise() {
        let tone = |level: f32, frames: usize| -> Vec<i16> {
            (0..frames * FRAME)
                .map(|i| ((i as f32 * 0.3).sin() * level) as i16)
                .collect()
        };
        let mut segmenter = Segmenter::new();
        assert!(segmenter.push(&tone(60.0, 100)).is_empty(), "quiet room");
        // A 60 ms sound is long enough to start; the audio before it is kept.
        let started = segmenter.push(&tone(6_000.0, 30));
        assert!(matches!(&started[0], Segment::Audio(a) if a.len() == PREROLL_SAMPLES));
        let ended = segmenter.push(&tone(60.0, END_FRAMES));
        assert_eq!(ended.last(), Some(&Segment::End));
        assert_eq!(ended.iter().filter(|s| **s == Segment::End).count(), 1);
        // Steady noise may start once, but must stop counting as speech.
        segmenter.push(&tone(900.0, 2 * MAX_SPEECH_FRAMES));
        assert!(!segmenter.speaking);
        assert!(segmenter.push(&tone(900.0, 200)).is_empty());
        segmenter.push(&tone(9_000.0, 10));
        assert!(segmenter.speaking, "speech is still heard over the noise");
    }
}
