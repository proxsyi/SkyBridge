//! Turns microphone audio into typed-style instructions with an on-device recognizer.
//!
//! This module finds where speech starts and ends, runs the recognizer helper, and rejects late or
//! discarded results. The helper only converts one piece of speech to text at a time.
//!
//! Helper input frames are `tag, utterance id (u32 LE), length (u32 LE), payload`. The tags are
//! `a` (16 kHz mono PCM16 audio), `e` (end of speech) and `x` (discard). It answers with one JSON
//! line for each `e`: `{"id": 1, "text": "..."}`. It sends `{"ready": true}` once it has loaded.
//! Before that answer it may send any number of `{"id": 1, "preview": "..."}` lines. Each holds the
//! full transcript so far, replaces the one before it, and is never an instruction.
//! `{"id": 1, "blocked": true}` answers `e` when the playback guard discarded the speech.

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde::Deserialize;
use sky_bridge_server_kit::unix_now_ms;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{info, warn};

/// 20 ms at 16 kHz.
const FRAME: usize = 320;
const START_FRAMES: usize = 3;
const END_FRAMES: usize = 40;
/// 300 ms of quiet inside speech is a natural pause, well before the speech ends.
const PAUSE_FRAMES: usize = 15;
/// A pause found in audio older than this is no longer happening now.
const MAX_PAUSE_LAG: Duration = Duration::from_millis(100);
const PREROLL_SAMPLES: usize = 15 * FRAME;
/// Longer speech is ignored, because acting on part of an instruction could be wrong.
const MAX_SPEECH_FRAMES: usize = 3_000;
const MIN_SPEECH_RMS: f32 = 200.0;
const NOISE_RATIO: f32 = 3.0;
/// Ends speech when the client stops sending audio instead of sending silence.
const AUDIO_GAP: Duration = Duration::from_millis(800);
/// An instruction that arrives later than this may no longer match the screen.
const MAX_RESULT_AGE: Duration = Duration::from_secs(5);
/// A loaded helper that takes longer than this is stuck.
const REPLY_TIMEOUT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_FAILURES: u32 = 3;
const RESTART_DELAY: Duration = Duration::from_secs(1);
/// Consecutive empty results per helper before recovery.
const MAX_EMPTY_FINALS: u32 = 2;
const EMPTY_RECOVERY_INTERVAL: Duration = Duration::from_secs(30);
/// A loaded helper is released after this long without any audio. New audio starts another.
const HELPER_IDLE: Duration = Duration::from_secs(60);

const NOT_HEARD: &str = "No final transcript. Check the microphone or type your request.";
const RESTARTING: &str =
    "No final transcript. Restarting speech recognition.";
const STILL_NOT_HEARD: &str =
    "Still no words recognized. Check the microphone and speech language, or type your request.";
const TOO_LATE: &str = "Speech recognition took too long. Check for any earlier actions.";
const HELPER_STOPPED: &str = "Speech recognition stopped responding. Check for any earlier actions.";
const SPEECH_OFF: &str =
    "Speech recognition is off for this session. Typed requests still work.";
const BLOCKED: &str = "Speech was ignored because this Mac may be playing audio.";

enum Command {
    /// Samples, arrival time and the run active at capture, not at decode.
    Audio(Vec<i16>, Instant, u64),
    /// Drop speech that has not become an instruction yet.
    Discard,
    Gap(Instant, Option<u64>),
    Shutdown,
}

// Bound both tiny packets and large bursts to at most two seconds of PCM.
const MAX_CHUNKS: usize = 100;
const MAX_SAMPLES: usize = 32_000;

#[derive(Default)]
struct Backlog {
    audio: VecDeque<(Box<[i16]>, Instant, u64)>,
    samples: usize,
    control: Option<Command>,
}

/// Single consumer. Never hold the queue lock while talking to the helper.
#[derive(Default)]
struct SpeechInbox {
    queue: std::sync::Mutex<Backlog>,
    wake: tokio::sync::Notify,
}

impl SpeechInbox {
    fn send(&self, command: Command) {
        let mut q = self.queue.lock().unwrap();
        if matches!(q.control, Some(Command::Shutdown)) {
            return;
        }
        let control = match command {
            Command::Audio(samples, at, epoch)
                if q.audio.len() < MAX_CHUNKS && samples.len() <= MAX_SAMPLES - q.samples =>
            {
                q.samples += samples.len();
                q.audio.push_back((samples.into_boxed_slice(), at, epoch));
                None
            }
            Command::Shutdown => Some(Command::Shutdown),
            Command::Audio(_, at, epoch) => Some(Command::Gap(at, Some(epoch))),
            // A cancellation that removes queued speech must also suppress its tail.
            Command::Discard
                if !q.audio.is_empty() || matches!(q.control, Some(Command::Gap(..))) =>
            {
                Some(Command::Gap(Instant::now(), None))
            }
            other => Some(other),
        };
        if control.is_some() {
            q.audio.clear();
            q.samples = 0;
            q.control = control;
        }
        drop(q);
        self.wake.notify_one();
    }

    async fn recv(&self) -> Command {
        loop {
            {
                let mut q = self.queue.lock().unwrap();
                if let Some(control) = q.control.take() {
                    if matches!(control, Command::Shutdown) {
                        q.control = Some(Command::Shutdown);
                    }
                    return control;
                }
                if let Some((samples, at, epoch)) = q.audio.pop_front() {
                    q.samples -= samples.len();
                    return Command::Audio(samples.into_vec(), at, epoch);
                }
            }
            self.wake.notified().await;
        }
    }
}

/// Receives finished instructions. The next one waits until this returns.
#[async_trait]
pub(crate) trait SpokenInstructionHandler: Send + Sync + 'static {
    /// `utterance` is the number of this piece of speech in the session. Any later one began
    /// after `ended`.
    async fn on_spoken_instruction(&self, utterance: u32, epoch: u64, ended: Instant, text: String);

    /// Optional incremental preview of a not-yet-final recognizer revision for
    /// `utterance`, with the `epoch` its final would carry. A preview alone never
    /// authorizes action. A recognizer that never emits previews needs no override.
    async fn on_partial_preview(&self, _utterance: u32, _epoch: u64, _text: &str) {}

    /// An ignored final invalidates only its own preview. A gap, discard or
    /// helper failure invalidates all previews (`None`).
    async fn on_preview_discard(&self, _utterance: Option<u32>) {}

    /// The speaker paused briefly inside `utterance`, which is still in progress.
    /// Return false to check again while quiet audio continues. The final covers all speech.
    async fn on_natural_pause(&self, _utterance: u32, _epoch: u64) -> bool { true }

    /// Finished speech produced no instruction. `message` is for the user and never holds a
    /// transcript. `epoch` is that of the lost speech, or `None` if the whole session is affected.
    async fn on_unheard(&self, _epoch: Option<u64>, _message: &'static str) {}
}

/// One decoded event from a speech recognizer backend, independent of its wire
/// format or process model.
#[derive(Debug, PartialEq)]
enum RecognizerEvent {
    /// The backend finished loading (or reported its loaded state again).
    Ready(bool),
    Error(String),
    /// A revisable, non-final decode of `id`. A recognizer may emit any number of
    /// these, including zero, before its `Final` for the same id. Never treated
    /// as an instruction. `text` is the full current transcript, not a delta.
    Partial { id: u32, text: String },
    /// The one verified result for `id`. Only this variant may ever reach
    /// [`SpokenInstructionHandler::on_spoken_instruction`].
    Final { id: u32, text: String },
    /// `id` was deliberately not recognized, so it has no result.
    Blocked { id: u32 },
}

impl From<HelperReply> for RecognizerEvent {
    fn from(reply: HelperReply) -> Self {
        match reply {
            HelperReply::Ready { ready } => RecognizerEvent::Ready(ready),
            HelperReply::Error { error } => RecognizerEvent::Error(error),
            HelperReply::Preview { id, preview } => RecognizerEvent::Partial { id, text: preview },
            HelperReply::Final { id, text } => RecognizerEvent::Final { id, text },
            HelperReply::Blocked { id, .. } => RecognizerEvent::Blocked { id },
        }
    }
}

/// A speech recognizer backend: turns one session's PCM16 audio, keyed by
/// utterance id, into [`RecognizerEvent`]s. Implementations own their own
/// process/model lifecycle; the bundled on-device [`Helper`] subprocess is the
/// default. A different on-device model or vendor can implement this trait
/// without touching [`Segmenter`], [`LocalSpeech`]'s epoch/staleness fencing, or
/// how sessions wire up a [`LocalSpeechClient`].
#[async_trait]
trait SpeechRecognizer: Send {
    /// Streams one chunk of 16 kHz mono PCM16 audio belonging to utterance `id`.
    async fn send_audio(&mut self, id: u32, samples: &[i16]) -> Result<()>;
    /// Marks utterance `id` as finished speaking; a `Final` (and, optionally,
    /// trailing `Partial`s that must be ignored) may follow for it.
    async fn end_utterance(&mut self, id: u32) -> Result<()>;
    /// Tells the backend utterance `id` was abandoned before it finished; no
    /// result for `id` should be produced, and any already produced is void.
    async fn discard_utterance(&mut self, id: u32) -> Result<()>;
    /// Waits for the next event, or `None` once the backend has exited.
    async fn next_event(&mut self) -> Option<RecognizerEvent>;
    /// True once the backend has finished loading and is answering promptly.
    fn is_ready(&self) -> bool;
}

/// Handle to the speech task of one session.
pub(crate) struct LocalSpeechClient {
    commands: Arc<SpeechInbox>,
}

impl LocalSpeechClient {
    pub(crate) fn spawn(
        session_id: String,
        helper: PathBuf,
        handler: Arc<dyn SpokenInstructionHandler>,
    ) -> Self {
        let commands = Arc::new(SpeechInbox::default());
        tokio::spawn(run_local_speech(
            session_id,
            helper,
            handler,
            commands.clone(),
        ));
        Self { commands }
    }

    pub(crate) fn push_audio_pcm16k_mono(&self, samples: Vec<i16>, epoch: u64) {
        if !samples.is_empty() {
            self.commands
                .send(Command::Audio(samples, Instant::now(), epoch));
        }
    }

    pub(crate) fn discard(&self) {
        self.commands.send(Command::Discard);
    }

    pub(crate) fn shutdown(&self) {
        self.commands.send(Command::Shutdown);
    }
}

impl Drop for LocalSpeechClient {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[derive(Debug, PartialEq)]
enum Segment {
    Audio(Vec<i16>, u64),
    End,
    TooLong,
}

/// Track a sustained drop separately from ordinary quiet frames. Freeze the
/// speech reference during a candidate so the tail cannot erase the contrast.
#[derive(Default)]
struct BackgroundTail {
    speech_rms: f32,
    low: f32,
    high: f32,
    frames: usize,
}

impl BackgroundTail {
    fn observe(&mut self, rms: f32) -> Option<f32> {
        const MAX_BACKGROUND_RMS: f32 = 1_200.0;
        const MAX_SPREAD: f32 = 1.35;
        // A quiet dip is further evidence of a pause, not renewed speech.
        // Only the audible frames define the background spread.
        if rms < MIN_SPEECH_RMS && self.frames > 0 {
            self.frames += 1;
            return (self.frames >= END_FRAMES).then_some(self.low);
        }
        if !(MIN_SPEECH_RMS..=MAX_BACKGROUND_RMS).contains(&rms)
            || rms * NOISE_RATIO > self.speech_rms
        {
            self.frames = 0;
            if rms >= MIN_SPEECH_RMS {
                self.speech_rms += 0.2 * (rms - self.speech_rms);
            }
            return None;
        }
        self.low = self.low.min(rms);
        self.high = self.high.max(rms);
        if self.frames == 0 || self.high > self.low * MAX_SPREAD {
            self.low = rms;
            self.high = rms;
            self.frames = 0;
        }
        self.frames += 1;
        (self.frames >= END_FRAMES).then_some(self.low)
    }
}

fn rms(samples: &[i16]) -> f32 {
    let power = samples.iter().map(|&s| f32::from(s).powi(2)).sum::<f32>();
    (power / samples.len().max(1) as f32).sqrt()
}

/// Finds speech by comparing loudness with the recent background level.
struct Segmenter {
    pending: Vec<i16>,
    pending_epoch: u64,
    preroll: VecDeque<i16>,
    floor: f32,
    below_floor: usize,
    tail: BackgroundTail,
    loud_frames: usize,
    onset_epoch: u64,
    quiet_frames: usize,
    /// The current pause was already reported.
    pause_reported: bool,
    speech_frames: usize,
    speaking: bool,
    /// Ignores the rest of a dropped sentence until the speaker pauses.
    muted: bool,
}

impl Segmenter {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
            pending_epoch: 0,
            preroll: VecDeque::new(),
            floor: MIN_SPEECH_RMS / NOISE_RATIO,
            below_floor: 0,
            tail: BackgroundTail::default(),
            loud_frames: 0,
            onset_epoch: 0,
            quiet_frames: 0,
            pause_reported: false,
            speech_frames: 0,
            speaking: false,
            muted: false,
        }
    }

    fn reset(&mut self) {
        let floor = self.floor;
        *self = Self::new();
        self.floor = floor;
    }

    /// Drops the current sentence, including the part that has not been spoken yet.
    fn drop_sentence(&mut self) {
        let mid_sentence = self.speaking || self.muted || self.loud_frames > 0;
        self.reset();
        self.muted = mid_sentence;
    }

    fn is_loud(&self, rms: f32) -> bool {
        rms > (self.floor * NOISE_RATIO).max(MIN_SPEECH_RMS)
    }

    /// True while speech is paused and that pause is unreported. A split frame that
    /// already sounds like resumed speech counts against it.
    fn unreported_pause(&self) -> bool {
        self.speaking
            && !self.muted
            && !self.pause_reported
            && self.quiet_frames >= PAUSE_FRAMES
            && !self.is_loud(rms(&self.pending))
    }

    fn push(&mut self, samples: &[i16]) -> Vec<Segment> {
        self.push_for_epoch(samples, 0)
    }

    fn push_for_epoch(&mut self, mut samples: &[i16], epoch: u64) -> Vec<Segment> {
        let mut out = Vec::new();
        // Only a split frame needs scratch space. Keep it outside push_frame's resets.
        let mut pending = std::mem::take(&mut self.pending);
        if !pending.is_empty() {
            let take = (FRAME - pending.len()).min(samples.len());
            pending.extend_from_slice(&samples[..take]);
            if pending.len() < FRAME {
                self.pending = pending;
                return out;
            }
            self.push_frame(&pending, self.pending_epoch, &mut out);
            pending.clear();
            samples = &samples[take..];
        }
        let mut frames = samples.chunks_exact(FRAME);
        for frame in &mut frames {
            self.push_frame(frame, epoch, &mut out);
        }
        if !frames.remainder().is_empty() {
            pending.reserve_exact(FRAME);
            pending.extend_from_slice(frames.remainder());
            self.pending_epoch = epoch;
        }
        self.pending = pending;
        out
    }

    fn push_frame(&mut self, frame: &[i16], epoch: u64, out: &mut Vec<Segment>) {
        let rms = rms(frame);
        let loud = self.is_loud(rms);
        // Brief dips in a steady background must not pull the threshold below
        // that same background and immediately start another utterance.
        if rms < self.floor {
            self.below_floor = (self.below_floor + 1).min(START_FRAMES);
            if self.below_floor == START_FRAMES {
                self.floor = self.floor * 0.8 + rms * 0.2;
            }
        } else {
            self.below_floor = 0;
            self.floor = (self.floor.max(1.0) * 1.002).min(rms);
        }

        if self.muted {
            self.quiet_frames = if loud { 0 } else { self.quiet_frames + 1 };
            if self.quiet_frames >= END_FRAMES {
                self.reset();
            }
            return;
        }

        if !self.speaking {
            self.preroll.extend(frame);
            let extra = self.preroll.len().saturating_sub(PREROLL_SAMPLES);
            self.preroll.drain(..extra);
            if loud && self.loud_frames == 0 {
                self.onset_epoch = epoch;
            }
            self.loud_frames = if loud { self.loud_frames + 1 } else { 0 };
            if self.loud_frames >= START_FRAMES {
                self.speaking = true;
                self.tail.speech_rms = rms;
                self.quiet_frames = 0;
                self.speech_frames = 0;
                out.push(Segment::Audio(
                    self.preroll.drain(..).collect(),
                    self.onset_epoch,
                ));
            }
            return;
        }

        out.push(Segment::Audio(frame.to_vec(), self.onset_epoch));
        self.speech_frames += 1;
        self.quiet_frames = if loud { 0 } else { self.quiet_frames + 1 };
        self.pause_reported &= !loud;
        if let Some(background) = self.tail.observe(rms) {
            // Keep the same noise from immediately starting another utterance.
            self.floor = self.floor.max(background * 0.5);
            self.quiet_frames = END_FRAMES;
        }
        if self.quiet_frames >= END_FRAMES {
            self.reset();
            out.push(Segment::End);
        } else if self.speech_frames >= MAX_SPEECH_FRAMES {
            self.drop_sentence();
            out.push(Segment::TooLong);
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum HelperReply {
    Ready { ready: bool },
    Error { error: String },
    Preview { id: u32, preview: String },
    // Only the bundled helper's exact final shape is executable. A queued preview
    // can reach us after end_speech has already registered the same id.
    Final { id: u32, text: String },
    Blocked { id: u32, blocked: bool },
}

impl HelperReply {
    fn parse(line: &str) -> Option<Self> {
        // Serde can also decode struct variants from positional arrays.
        if !line.trim_start().starts_with('{') {
            return None;
        }
        serde_json::from_str(line)
            .ok()
            .filter(|reply| !matches!(reply, Self::Blocked { blocked: false, .. }))
    }
}

struct Helper {
    _child: Child,
    stdin: ChildStdin,
    replies: mpsc::Receiver<HelperReply>,
    ready: bool,
}

impl Helper {
    fn start(path: &Path) -> Result<Self> {
        let mut command = tokio::process::Command::new(path);
        // The helper has no use for provider keys, so it only gets what it needs to run.
        command.env_clear();
        for key in ["HOME", "PATH", "TMPDIR", "LANG", "SKY_BRIDGE_SPEECH_LOCALE", "SKY_BRIDGE_PLAYBACK_GUARD"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("could not start speech helper {}", path.display()))?;
        let stdin = child.stdin.take().context("speech helper has no input")?;
        let stdout = child.stdout.take().context("speech helper has no output")?;
        let stderr = child.stderr.take().context("speech helper has no errors")?;
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            let mut shown = 0;
            // Keep reading after the limit so the helper cannot block on a full pipe.
            while let Ok(Some(line)) = lines.next_line().await {
                if shown < 5 {
                    warn!(line_bytes = line.len(), "speech helper message");
                    shown += 1;
                }
            }
        });
        let (tx, replies) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some(reply) = HelperReply::parse(&line) {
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
            ready: false,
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

/// The bundled on-device [`SpeechRecognizer`]: a local subprocess speaking the
/// framed-request/JSON-line protocol documented at the top of this module.
#[async_trait]
impl SpeechRecognizer for Helper {
    async fn send_audio(&mut self, id: u32, samples: &[i16]) -> Result<()> {
        self.send(b'a', id, samples).await
    }

    async fn end_utterance(&mut self, id: u32) -> Result<()> {
        self.send(b'e', id, &[]).await
    }

    async fn discard_utterance(&mut self, id: u32) -> Result<()> {
        self.send(b'x', id, &[]).await
    }

    async fn next_event(&mut self) -> Option<RecognizerEvent> {
        let reply = self.replies.recv().await?;
        // Only this implementation's own loaded-state signal may flip its own
        // readiness; a trait default could not see wire-specific shapes like this.
        if let HelperReply::Ready { ready: true } = reply {
            self.ready = true;
        }
        Some(reply.into())
    }

    fn is_ready(&self) -> bool {
        self.ready
    }
}

struct Waiting {
    id: u32,
    epoch: u64,
    /// When the speech ended.
    ended: Instant,
    /// When the helper was asked for the text.
    asked: Instant,
}

struct LocalSpeech {
    session_id: String,
    path: PathBuf,
    helper: Option<Box<dyn SpeechRecognizer>>,
    failures: u32,
    segmenter: Segmenter,
    id: u32,
    /// The newest speech that started, and when.
    started: Option<(u32, Instant, u64)>,
    /// Finished speech still waiting for text, oldest first.
    waiting: VecDeque<Waiting>,
    restart_at: Option<Instant>,
    warned_loading: bool,
    /// When the newest audio arrived, not when it was handled.
    last_audio: Instant,
    /// Empty results since words were last recognized.
    empty_finals: u32,
    /// Time and consecutive count at the last replacement in this run of empty results.
    empty_recovery: Option<(Instant, u32)>,
    blocked_reported: bool,
}

impl LocalSpeech {
    fn new(session_id: String, path: PathBuf) -> Self {
        Self {
            session_id,
            path,
            helper: None,
            failures: 0,
            segmenter: Segmenter::new(),
            id: 1,
            started: None,
            waiting: VecDeque::new(),
            restart_at: None,
            warned_loading: false,
            last_audio: Instant::now(),
            empty_finals: 0,
            empty_recovery: None,
            blocked_reported: false,
        }
    }

    fn helper_ready(&self) -> bool {
        self.helper.as_ref().is_some_and(|helper| helper.is_ready())
    }

    /// The epoch of speech that is in progress, if any.
    fn speaking_epoch(&self) -> Option<u64> {
        self.started
            .filter(|&(id, ..)| id == self.id)
            .map(|(_, _, epoch)| epoch)
    }

    /// Counts an empty result and returns what to tell the user. It stops after a few, so steady
    /// noise cannot flood the app.
    fn empty_final(&mut self, utterance: u32) -> Option<&'static str> {
        self.empty_finals = self.empty_finals.saturating_add(1);
        // Never replace a helper that still holds other speech.
        let replace = self.empty_recovery.map_or(self.empty_finals >= MAX_EMPTY_FINALS, |(at, count)| {
            at.elapsed() >= EMPTY_RECOVERY_INTERVAL
                && self.empty_finals.saturating_sub(count) >= MAX_EMPTY_FINALS
        })
            && self.waiting.is_empty()
            && self.speaking_epoch().is_none();
        warn!(
            stage = "local_speech_empty",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            utterance,
            consecutive = self.empty_finals,
            replace,
            "speech produced no words"
        );
        if replace {
            // Dropping it stops the process. The next audio starts another.
            self.helper = None;
            let first = self.empty_recovery.is_none();
            self.empty_recovery = Some((Instant::now(), self.empty_finals));
            self.warned_loading = false;
            return first.then_some(RESTARTING);
        }
        match self.empty_finals {
            1..=MAX_EMPTY_FINALS => Some(NOT_HEARD),
            3 => Some(STILL_NOT_HEARD),
            _ => None,
        }
    }

    async fn gap(&mut self, at: Instant) {
        self.discard().await;
        self.last_audio = at;
        self.segmenter.muted = true;
    }

    fn ensure_helper(&mut self) {
        if self.helper.is_some()
            || self.failures >= MAX_FAILURES
            || self.restart_at.is_some_and(|at| Instant::now() < at)
        {
            return;
        }
        match Helper::start(&self.path) {
            Ok(helper) => self.helper = Some(Box::new(helper)),
            Err(err) => self.helper_failed(&format!("{err:#}")),
        }
    }

    fn helper_failed(&mut self, reason: &str) {
        self.helper = None;
        self.waiting.clear();
        self.segmenter.drop_sentence();
        self.id += 1;
        self.failures += 1;
        self.warned_loading = false;
        self.restart_at = Some(Instant::now() + RESTART_DELAY);
        if self.failures >= MAX_FAILURES {
            warn!(%reason, "local speech is off for this session; typed instructions still work");
        } else {
            warn!(%reason, "speech helper stopped; it will restart when audio arrives");
        }
    }

    async fn send_audio_frame(&mut self, samples: &[i16]) {
        if let Some(helper) = self.helper.as_mut() {
            if let Err(err) = helper.send_audio(self.id, samples).await {
                self.helper_failed(&format!("{err:#}"));
            }
        }
    }

    async fn send_end_of_speech(&mut self) {
        if let Some(helper) = self.helper.as_mut() {
            if let Err(err) = helper.end_utterance(self.id).await {
                self.helper_failed(&format!("{err:#}"));
            }
        }
    }

    async fn send_discard_current(&mut self) {
        if let Some(helper) = self.helper.as_mut() {
            if let Err(err) = helper.discard_utterance(self.id).await {
                self.helper_failed(&format!("{err:#}"));
            }
        }
    }

    async fn audio(
        &mut self,
        samples: &[i16],
        queued: Instant,
        epoch: u64,
        previews: Option<&dyn SpokenInstructionHandler>,
    ) {
        if queued.saturating_duration_since(self.last_audio) >= AUDIO_GAP {
            let speaking = self.segmenter.speaking;
            self.segmenter.reset();
            if speaking {
                self.end_speech().await;
            }
        }
        self.last_audio = queued;
        if let (Some(helper), Some(oldest)) = (&self.helper, self.waiting.front()) {
            if helper.is_ready() && oldest.asked.elapsed() > REPLY_TIMEOUT {
                self.helper_failed("the helper stopped answering");
            } else if !helper.is_ready() && oldest.ended.elapsed() > MAX_RESULT_AGE {
                // Still loading, and this would be too late to use. Do not let audio pile up.
                if !self.warned_loading {
                    warn!("speech is ignored until the speech helper finishes loading");
                    self.warned_loading = true;
                }
                if let Some(handler) = previews {
                    handler.on_preview_discard(None).await;
                }
                self.drop_speech().await;
                self.ignore(samples);
                return;
            }
        }
        self.ensure_helper();
        if self.helper.is_none() {
            self.ignore(samples);
            return;
        }
        for segment in self.segmenter.push_for_epoch(samples, epoch) {
            match segment {
                Segment::Audio(samples, onset) => {
                    if self.started.map(|(id, ..)| id) != Some(self.id) {
                        self.speech_started(onset);
                    }
                    self.send_audio_frame(&samples).await;
                }
                Segment::End => self.end_speech().await,
                Segment::TooLong => {
                    if let Some(handler) = previews {
                        handler.on_preview_discard(None).await;
                    }
                    if let Some(handler) = previews {
                        handler.on_unheard(Some(epoch), "Speech was too long for one instruction.").await;
                    }
                    warn!("ignored speech that was too long to be one instruction");
                    self.send_discard_current().await;
                    self.id += 1;
                }
            }
            if self.helper.is_none() {
                break;
            }
        }
        // Checked after the whole packet, so speech that already ended or resumed is not a pause.
        if let Some(handler) = previews {
            let live = self
                .started
                .is_some_and(|(id, _, onset)| id == self.id && onset == epoch);
            if live && self.waiting.is_empty() && self.segmenter.unreported_pause() && queued.elapsed() <= MAX_PAUSE_LAG {
                self.segmenter.pause_reported = handler.on_natural_pause(self.id, epoch).await;
            }
        }
    }

    fn speech_started(&mut self, epoch: u64) {
        self.started = Some((self.id, self.last_audio, epoch));
        info!(
            stage = "local_speech_started",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            utterance = self.id,
            "speech started"
        );
    }

    /// Asks for the text of the current speech. The segmenter may already hold the start of the
    /// next speech from the same packet, so only callers that saw an audio gap reset it.
    async fn end_speech(&mut self) {
        let Some((_, at, epoch)) = self.started.take() else {
            return;
        };
        info!(
            stage = "local_speech_ended",
            unix_ms = unix_now_ms(),
            session_id = %self.session_id,
            utterance = self.id,
            speech_ms = (self.last_audio - at).as_millis() as u64,
            "speech ended"
        );
        self.waiting.push_back(Waiting {
            id: self.id,
            epoch,
            ended: self.last_audio,
            asked: Instant::now(),
        });
        self.send_end_of_speech().await;
        self.id += 1;
    }

    async fn discard(&mut self) {
        self.waiting.clear();
        self.drop_speech().await;
    }

    /// Keeps learning the background level without starting an instruction.
    fn ignore(&mut self, samples: &[i16]) {
        self.segmenter.push(samples);
        self.segmenter.drop_sentence();
    }

    async fn drop_speech(&mut self) {
        let active = self.started.take().is_some_and(|(id, ..)| id == self.id);
        if active || self.segmenter.speaking {
            self.send_discard_current().await;
            self.id += 1;
        }
        self.segmenter.drop_sentence();
        // Keep the tail of discarded speech muted even if the segmenter is not speaking.
        self.segmenter.muted |= active;
    }

    async fn deliver_event(&mut self, event: RecognizerEvent, handler: &dyn SpokenInstructionHandler) {
        let failed = matches!(event, RecognizerEvent::Error(_));
        let final_id = match &event {
            RecognizerEvent::Final { id, .. } | RecognizerEvent::Blocked { id } => Some(*id),
            _ => None,
        };
        // Accepting a final removes its entry.
        let ended = self
            .waiting
            .iter()
            .find(|waiting| Some(waiting.id) == final_id)
            .map(|waiting| waiting.ended);
        match self.accept_event(event) {
            SpeechOutcome::Instruction { utterance, epoch, text } => {
                let ended = ended.expect("an accepted final was waiting");
                handler.on_spoken_instruction(utterance, epoch, ended, text).await;
            }
            SpeechOutcome::Preview { utterance, epoch, text } => {
                handler.on_partial_preview(utterance, epoch, &text).await;
            }
            SpeechOutcome::Unheard { epoch, message } => {
                if final_id.is_some() {
                    handler.on_preview_discard(final_id).await;
                }
                handler.on_unheard(Some(epoch), message).await;
            }
            SpeechOutcome::None if failed || final_id.is_some() => {
                handler.on_preview_discard(final_id).await;
            }
            SpeechOutcome::None => {}
        }
    }

    /// What one recognizer event produced, for the caller to act on. Only
    /// `Instruction` may ever be dispatched as a command.
    fn accept_event(&mut self, event: RecognizerEvent) -> SpeechOutcome {
        match event {
            RecognizerEvent::Error(error) => {
                warn!(
                    error_bytes = error.len(),
                    "speech helper reported a problem"
                );
                SpeechOutcome::None
            }
            RecognizerEvent::Ready(ready) => {
                if !ready {
                    return SpeechOutcome::None;
                }
                let expired = |waiting: &Waiting| waiting.ended.elapsed() > MAX_RESULT_AGE;
                let lost = self.waiting.iter().rev().find(|w| expired(w)).map(|w| w.epoch);
                self.waiting.retain(|waiting| !expired(waiting));
                lost.map_or(SpeechOutcome::None, |epoch| SpeechOutcome::Unheard {
                    epoch,
                    message: TOO_LATE,
                })
            }
            RecognizerEvent::Blocked { id } => {
                let Some(index) = self.waiting.iter().position(|waiting| waiting.id == id) else {
                    return SpeechOutcome::None;
                };
                let Waiting { epoch, .. } = self.waiting.remove(index).unwrap();
                info!(
                    stage = "local_speech_blocked",
                    unix_ms = unix_now_ms(),
                    session_id = %self.session_id,
                    utterance = id,
                    "the playback guard ignored speech"
                );
                if std::mem::replace(&mut self.blocked_reported, true) {
                    return SpeechOutcome::None;
                }
                SpeechOutcome::Unheard { epoch, message: BLOCKED }
            }
            RecognizerEvent::Partial { id, text } => {
                // Only a preview for speech in progress or still actually waiting on
                // its final. A finished, discarded, expired or superseded id must
                // never surface a preview, exactly like a stale/duplicate final is
                // rejected below. Dropping speech advances `self.id`, so a leftover
                // `started` entry no longer matches it.
                let started = self
                    .started
                    .filter(|&(started, ..)| started == id && id == self.id)
                    .map(|(_, _, epoch)| epoch);
                let live = started.is_some();
                let Some(epoch) = started.or_else(|| {
                    self.waiting
                        .iter()
                        .find(|waiting| {
                            waiting.id == id && waiting.ended.elapsed() <= MAX_RESULT_AGE
                        })
                        .map(|waiting| waiting.epoch)
                }) else {
                    return SpeechOutcome::None;
                };
                // Metadata only: provisional text must never reach the logs.
                tracing::debug!(
                    stage = "local_speech_preview",
                    unix_ms = unix_now_ms(),
                    session_id = %self.session_id,
                    utterance = id,
                    text_chars = text.chars().count(),
                    live,
                    "speech preview received"
                );
                SpeechOutcome::Preview {
                    utterance: id,
                    epoch,
                    text,
                }
            }
            RecognizerEvent::Final { id, text } => {
                let Some(index) = self.waiting.iter().position(|waiting| waiting.id == id) else {
                    return SpeechOutcome::None;
                };
                let Waiting { ended, epoch, .. } = self.waiting.remove(index).unwrap();
                let text = text.trim().to_owned();
                if !text.is_empty() {
                    // Only words prove that the helper works.
                    self.failures = 0;
                    self.empty_finals = 0;
                    self.empty_recovery = None;
                }
                let elapsed = ended.elapsed();
                if elapsed > MAX_RESULT_AGE {
                    warn!(
                        elapsed_ms = elapsed.as_millis() as u64,
                        "ignored a late speech result"
                    );
                    return SpeechOutcome::Unheard { epoch, message: TOO_LATE };
                }
                if text.is_empty() {
                    return self.empty_final(id).map_or(SpeechOutcome::None, |message| {
                        SpeechOutcome::Unheard { epoch, message }
                    });
                }
                info!(
                    stage = "local_speech_final",
                    unix_ms = unix_now_ms(),
                    session_id = %self.session_id,
                    utterance = id,
                    text_chars = text.chars().count(),
                    elapsed_ms = elapsed.as_millis() as u64,
                    "speech recognized"
                );
                SpeechOutcome::Instruction {
                    utterance: id,
                    epoch,
                    text,
                }
            }
        }
    }
}

/// Outcome of handing one [`RecognizerEvent`] to [`LocalSpeech::accept_event`].
#[derive(Debug, PartialEq)]
enum SpeechOutcome {
    None,
    /// A non-final preview; forward only to the optional preview seam.
    Preview { utterance: u32, epoch: u64, text: String },
    /// The single verified final result; forward to the instruction handler.
    Instruction { utterance: u32, epoch: u64, text: String },
    /// Finished speech was lost. Tell the user, but never act on it.
    Unheard { epoch: u64, message: &'static str },
}

#[cfg(test)]
pub(crate) async fn deliver_empty_final(handler: &dyn SpokenInstructionHandler, id: u32) {
    let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
    let now = Instant::now();
    speech.waiting.push_back(Waiting { id, ended: now, asked: now, epoch: 3 });
    speech.deliver_event(RecognizerEvent::Final { id, text: String::new() }, handler).await;
}

async fn run_local_speech(
    session_id: String,
    path: PathBuf,
    handler: Arc<dyn SpokenInstructionHandler>,
    commands: Arc<SpeechInbox>,
) {
    let mut speech = LocalSpeech::new(session_id, path);
    // Start early so the first instruction does not wait for the recognizer to load.
    speech.ensure_helper();
    drive(speech, handler, commands).await;
}

async fn drive(
    mut speech: LocalSpeech,
    handler: Arc<dyn SpokenInstructionHandler>,
    commands: Arc<SpeechInbox>,
) {
    loop {
        let speaking = speech.segmenter.speaking;
        let failures = speech.failures;
        let ready = speech.helper_ready();
        let asked = speech.waiting.front().filter(|_| ready).map(|w| w.asked);
        let idle = speech.last_audio + HELPER_IDLE;
        // What a helper failure below would lose.
        let mut lost = speech.waiting.back().map(|w| w.epoch).or(speech.speaking_epoch());
        let gap = speech.last_audio + AUDIO_GAP;
        tokio::select! {
            // Queued commands first: a cancel must win over an older result, and queued audio
            // means the speaker has not gone quiet.
            biased;
            command = commands.recv() => match command {
                Command::Audio(samples, queued, epoch) => {
                    lost = lost.or(Some(epoch));
                    speech.audio(&samples, queued, epoch, Some(handler.as_ref())).await;
                }
                // Void previews first: telling the helper can block on a full pipe.
                Command::Discard => {
                    handler.on_preview_discard(None).await;
                    speech.discard().await;
                }
                // The inbox turns a discard into a gap when audio was still queued.
                Command::Gap(at, overflow) => {
                    handler.on_preview_discard(None).await;
                    speech.gap(at).await;
                    if let Some(epoch) = overflow {
                        handler.on_unheard(Some(epoch), "Speech input fell behind. Audio was discarded.").await;
                    }
                }
                Command::Shutdown => break,
            },
            reply = next_recognizer_event(&mut speech.helper) => match reply {
                Some(event) => speech.deliver_event(event, handler.as_ref()).await,
                None => speech.helper_failed("the helper exited"),
            },
            _ = tokio::time::sleep_until(gap), if speaking => {
                speech.segmenter.reset();
                speech.end_speech().await;
            }
            // The client may send no more audio, so a stuck helper needs its own timer.
            _ = tokio::time::sleep_until(asked.unwrap_or(idle) + REPLY_TIMEOUT), if asked.is_some() => {
                speech.helper_failed("the helper stopped answering");
            }
            // A session left open after a reconnect must not keep a loaded recognizer.
            _ = tokio::time::sleep_until(idle), if ready && asked.is_none() => {
                info!(session_id = %speech.session_id, "released the idle speech helper");
                speech.helper = None;
            }
        }
        // Any branch can lose the helper; only a final lowers the count.
        if speech.failures > failures {
            handler.on_preview_discard(None).await;
            if speech.failures >= MAX_FAILURES {
                handler.on_unheard(None, SPEECH_OFF).await;
            } else if lost.is_some() {
                handler.on_unheard(lost, HELPER_STOPPED).await;
            }
        }
    }
}

async fn next_recognizer_event(helper: &mut Option<Box<dyn SpeechRecognizer>>) -> Option<RecognizerEvent> {
    match helper {
        Some(helper) => helper.next_event().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_reply_is_not_a_transcript() {
        assert!(HelperReply::parse(r#"[7,"send"]"#).is_none());
    }

    #[test]
    fn partial_cannot_consume_the_pending_final() {
        let now = Instant::now();
        let mut speech = LocalSpeech {
            session_id: "test".into(),
            path: PathBuf::new(),
            helper: None,
            failures: 0,
            segmenter: Segmenter::new(),
            id: 8,
            started: None,
            waiting: VecDeque::from([Waiting {
                id: 7,
                epoch: 1,
                ended: now,
                asked: now,
            }]),
            restart_at: None,
            warned_loading: false,
            last_audio: now,
            empty_finals: 0,
            empty_recovery: None,
            blocked_reported: false,
        };
        let mut receive = |line: &str| {
            HelperReply::parse(line)
                .map(|reply| speech.accept_event(reply.into()))
                .unwrap_or(SpeechOutcome::None)
        };
        assert_eq!(
            receive(r#"{"id":7,"text":"send","final":false}"#),
            SpeechOutcome::None
        );
        let correction = r#"{"id":7,"text":"send nothing"}"#;
        assert_eq!(
            receive(correction),
            SpeechOutcome::Instruction {
                utterance: 7,
                epoch: 1,
                text: "send nothing".into(),
            }
        );
        assert_eq!(receive(correction), SpeechOutcome::None);
    }

    /// New backends may revise a decode any number of times before the final
    /// result; only the final one may ever reach the instruction handler.
    #[test]
    fn partial_revisions_never_become_the_dispatched_instruction() {
        let now = Instant::now();
        let mut speech = LocalSpeech {
            session_id: "test".into(),
            path: PathBuf::new(),
            helper: None,
            failures: 0,
            segmenter: Segmenter::new(),
            id: 2,
            started: None,
            waiting: VecDeque::from([Waiting {
                id: 1,
                epoch: 9,
                ended: now,
                asked: now,
            }]),
            restart_at: None,
            warned_loading: false,
            last_audio: now,
            empty_finals: 0,
            empty_recovery: None,
            blocked_reported: false,
        };
        assert_eq!(
            speech.accept_event(RecognizerEvent::Partial {
                id: 1,
                text: "turn".into(),
            }),
            SpeechOutcome::Preview {
                utterance: 1,
                epoch: 9,
                text: "turn".into(),
            }
        );
        assert_eq!(
            speech.accept_event(RecognizerEvent::Partial {
                id: 1,
                text: "turn left".into(),
            }),
            SpeechOutcome::Preview {
                utterance: 1,
                epoch: 9,
                text: "turn left".into(),
            }
        );
        // The utterance must still be pending (not already consumed by a preview)
        // and the final is the only event that produces an Instruction.
        assert_eq!(
            speech.accept_event(RecognizerEvent::Final {
                id: 1,
                text: "turn left".into(),
            }),
            SpeechOutcome::Instruction {
                utterance: 1,
                epoch: 9,
                text: "turn left".into(),
            }
        );
    }

    /// A late preview for an id that already finalized, or was discarded, must
    /// not surface a preview callback -- the same staleness/discard safety that
    /// already applies to finals.
    #[test]
    fn stale_or_discarded_partial_is_dropped_not_previewed() {
        let now = Instant::now();
        let mut speech = LocalSpeech {
            session_id: "test".into(),
            path: PathBuf::new(),
            helper: None,
            failures: 0,
            segmenter: Segmenter::new(),
            id: 2,
            started: None,
            waiting: VecDeque::from([Waiting {
                id: 1,
                epoch: 9,
                ended: now,
                asked: now,
            }]),
            restart_at: None,
            warned_loading: false,
            last_audio: now,
            empty_finals: 0,
            empty_recovery: None,
            blocked_reported: false,
        };
        // Sanity: previews work for the live pending utterance, so the later
        // `None`s below prove staleness/discard rejection, not an absent feature.
        assert_eq!(
            speech.accept_event(RecognizerEvent::Partial {
                id: 1,
                text: "stop ev".into(),
            }),
            SpeechOutcome::Preview {
                utterance: 1,
                epoch: 9,
                text: "stop ev".into(),
            }
        );
        // Finalize utterance 1, removing it from `waiting`.
        assert_eq!(
            speech.accept_event(RecognizerEvent::Final {
                id: 1,
                text: "stop".into(),
            }),
            SpeechOutcome::Instruction {
                utterance: 1,
                epoch: 9,
                text: "stop".into(),
            }
        );
        // A late partial for the same, already-finished id must not preview.
        assert_eq!(
            speech.accept_event(RecognizerEvent::Partial {
                id: 1,
                text: "stop everything".into(),
            }),
            SpeechOutcome::None
        );
        // A partial for an id that was never registered as waiting (e.g.
        // discarded before any result arrived) must not preview either.
        assert_eq!(
            speech.accept_event(RecognizerEvent::Partial {
                id: 42,
                text: "unexpected".into(),
            }),
            SpeechOutcome::None
        );
    }

    fn receive(speech: &mut LocalSpeech, line: &str) -> SpeechOutcome {
        HelperReply::parse(line)
            .map(|reply| speech.accept_event(reply.into()))
            .unwrap_or(SpeechOutcome::None)
    }

    fn preview(utterance: u32, epoch: u64, text: &str) -> SpeechOutcome {
        SpeechOutcome::Preview {
            utterance,
            epoch,
            text: text.into(),
        }
    }

    #[tokio::test]
    async fn helper_previews_revise_live_speech_and_the_final_dispatches_once() {
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.speech_started(9);
        assert_eq!(
            receive(&mut speech, r#"{"id":1,"preview":"send"}"#),
            preview(1, 9, "send")
        );
        // Each preview replaces the whole transcript, so it may change earlier words.
        assert_eq!(
            receive(&mut speech, r#"{"id":1,"preview":"spend nothing"}"#),
            preview(1, 9, "spend nothing")
        );
        let last = r#"{"id":1,"text":"send nothing"}"#;
        assert_eq!(
            receive(&mut speech, last),
            SpeechOutcome::None,
            "a final before the end of speech is not an instruction"
        );
        speech.end_speech().await;
        assert_eq!(
            receive(&mut speech, r#"{"id":1,"preview":"send nothing"}"#),
            preview(1, 9, "send nothing")
        );
        assert_eq!(
            receive(&mut speech, last),
            SpeechOutcome::Instruction {
                utterance: 1,
                epoch: 9,
                text: "send nothing".into(),
            }
        );
        assert_eq!(receive(&mut speech, last), SpeechOutcome::None);
        assert_eq!(
            receive(&mut speech, r#"{"id":1,"preview":"send"}"#),
            SpeechOutcome::None
        );
    }

    #[tokio::test]
    async fn helper_previews_stop_after_discard_or_expiry() {
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.speech_started(9);
        // Started without audio, so only the started entry marks the speech as active.
        assert!(!speech.segmenter.speaking);
        let first = r#"{"id":1,"preview":"send"}"#;
        assert_eq!(receive(&mut speech, first), preview(1, 9, "send"));
        assert_eq!(
            receive(&mut speech, r#"{"id":1,"preview":"send","text":"send"}"#),
            SpeechOutcome::None,
            "a mixed shape is neither a preview nor a final"
        );
        speech.discard().await;
        assert_eq!(receive(&mut speech, first), SpeechOutcome::None);
        assert!(speech.segmenter.push(&[6_000; 5 * FRAME]).is_empty());
        assert!(speech.segmenter.push(&[0; END_FRAMES * FRAME]).is_empty());
        assert!(!speech.segmenter.push(&[6_000; 5 * FRAME]).is_empty());

        speech.speech_started(10);
        speech.end_speech().await;
        let second = r#"{"id":2,"preview":"stop"}"#;
        assert_eq!(receive(&mut speech, second), preview(2, 10, "stop"));
        speech.waiting[0].ended -= MAX_RESULT_AGE + Duration::from_secs(1);
        assert_eq!(receive(&mut speech, second), SpeechOutcome::None);
        assert_eq!(speech.waiting.len(), 1, "a preview never consumes speech");
    }

    /// Records what reaches the recognizer as `(tag, utterance id, samples)`.
    struct RecordingRecognizer(Arc<std::sync::Mutex<Vec<(char, u32, usize)>>>);

    #[async_trait]
    impl SpeechRecognizer for RecordingRecognizer {
        async fn send_audio(&mut self, id: u32, samples: &[i16]) -> Result<()> {
            self.0.lock().unwrap().push(('a', id, samples.len()));
            Ok(())
        }
        async fn end_utterance(&mut self, id: u32) -> Result<()> {
            self.0.lock().unwrap().push(('e', id, 0));
            Ok(())
        }
        async fn discard_utterance(&mut self, id: u32) -> Result<()> {
            self.0.lock().unwrap().push(('x', id, 0));
            Ok(())
        }
        async fn next_event(&mut self) -> Option<RecognizerEvent> {
            std::future::pending().await
        }
        fn is_ready(&self) -> bool {
            true
        }
    }

    #[test]
    fn speech_packet_buffer_only_holds_the_split_frame() {
        let mut vad = Segmenter::new();
        let mut burst = vec![0; MAX_SAMPLES];
        *burst.last_mut().unwrap() = 6000;
        assert!(vad.push_for_epoch(&burst[1..], 7).is_empty());
        assert_eq!(vad.pending.len(), FRAME - 1);
        assert!(vad.pending.capacity() <= FRAME, "retained {} samples", vad.pending.capacity());
        let events = vad.push_for_epoch(&vec![6000; 1 + FRAME * (START_FRAMES - 1)], 8);
        assert!(matches!(events.as_slice(), [Segment::Audio(_, 7)]));
    }

    #[tokio::test]
    async fn speech_starting_in_the_packet_that_ends_the_last_one_is_kept() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.helper = Some(Box::new(RecordingRecognizer(sent.clone())));
        let sound = |level: i16, samples: usize| vec![level; samples];

        let first = [
            sound(6_000, 20 * FRAME),
            sound(0, (END_FRAMES - 1) * FRAME),
        ]
        .concat();
        speech.audio(&first, Instant::now(), 7, None).await;
        // The last quiet frame ends the first speech. The next onset is still one
        // frame short, and half of that frame arrives with the following packet.
        let shared = [
            sound(0, FRAME),
            sound(6_000, (START_FRAMES - 1) * FRAME + FRAME / 2),
        ]
        .concat();
        speech.audio(&shared, Instant::now(), 8, None).await;
        let last = [sound(6_000, FRAME / 2), sound(0, END_FRAMES * FRAME)].concat();
        speech.audio(&last, Instant::now(), 9, None).await;

        let sent = sent.lock().unwrap().clone();
        let ends: Vec<u32> = sent.iter().filter(|s| s.0 == 'e').map(|s| s.1).collect();
        assert_eq!(ends, [1, 2]);
        let samples = |id: u32| -> usize {
            sent.iter().filter(|s| s.0 == 'a' && s.1 == id).map(|s| s.2).sum()
        };
        assert_eq!(samples(1), (20 + END_FRAMES) * FRAME);
        assert_eq!(samples(2), (START_FRAMES + END_FRAMES) * FRAME);
        for (id, epoch, text) in [(1, 7, "first"), (2, 8, "second")] {
            assert_eq!(
                speech.accept_event(RecognizerEvent::Final {
                    id,
                    text: text.into(),
                }),
                SpeechOutcome::Instruction {
                    utterance: id,
                    epoch,
                    text: text.into(),
                }
            );
        }
    }

    #[derive(Default)]
    struct RecordingHandler {
        pauses: std::sync::Mutex<Vec<(u32, u64)>>,
        finals: std::sync::Mutex<Vec<(u32, u64, String)>>,
        unheard: std::sync::Mutex<Vec<(Option<u64>, &'static str)>>,
    }

    /// Finishes one utterance and delivers `text` as its final.
    async fn say(speech: &mut LocalSpeech, handler: &RecordingHandler, text: &str) {
        let id = speech.id;
        speech.speech_started(7);
        speech.end_speech().await;
        let event = RecognizerEvent::Final { id, text: text.into() };
        speech.deliver_event(event, handler).await;
    }

    #[tokio::test]
    async fn repeated_empty_finals_are_reported_and_replace_the_helper_once() {
        let handler = RecordingHandler::default();
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        let mut replaced = Vec::new();
        for text in ["", " ", "", "", "hello", "", ""] {
            speech.helper = Some(Box::new(RecordingRecognizer(Default::default())));
            say(&mut speech, &handler, text).await;
            replaced.push(speech.helper.is_none());
        }
        assert_eq!(replaced, [false, true, false, false, false, false, true]);
        assert_eq!(speech.failures, 0, "a replacement is not a crash");
        assert_eq!(
            *handler.unheard.lock().unwrap(),
            [NOT_HEARD, RESTARTING, STILL_NOT_HEARD, NOT_HEARD, RESTARTING].map(|m| (Some(7), m))
        );
        assert_eq!(*handler.finals.lock().unwrap(), [(5, 7, "hello".to_string())]);
    }

    #[tokio::test(start_paused = true)]
    async fn prolonged_empty_finals_recover_again_without_replaying_audio() {
        let handler = RecordingHandler::default();
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        for id in 1..=24 {
            tokio::time::advance(Duration::from_secs(3)).await;
            // Model a fresh packet, not a late result for the very first one.
            speech.last_audio = Instant::now();
            if speech.helper.is_none() {
                speech.helper = Some(Box::new(RecordingRecognizer(Default::default())));
            }
            say(&mut speech, &handler, "").await;
            assert_eq!(speech.helper.is_none(), matches!(id, 2 | 12 | 22), "utterance {id}");
        }
        say(&mut speech, &handler, "hello").await;
        assert_eq!(*handler.finals.lock().unwrap(), [(25, 7, "hello".to_owned())]);
        assert_eq!(handler.unheard.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn empty_finals_never_replace_a_helper_that_is_still_needed() {
        let handler = RecordingHandler::default();
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.helper = Some(Box::new(RecordingRecognizer(Default::default())));
        for _ in 0..2 {
            speech.speech_started(7);
            speech.end_speech().await;
        }
        speech.speech_started(7);
        for id in [1, 2] {
            let event = RecognizerEvent::Final { id, text: String::new() };
            speech.deliver_event(event, &handler).await;
        }
        assert!(speech.helper.is_some(), "the third utterance is in progress");
        // A cancelled utterance is neither counted nor reported.
        speech.discard().await;
        let event = RecognizerEvent::Final { id: 3, text: String::new() };
        speech.deliver_event(event, &handler).await;
        assert_eq!(speech.empty_finals, 2);
        assert_eq!(handler.unheard.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn blocked_speech_is_explained_once_and_is_not_an_empty_result() {
        let handler = RecordingHandler::default();
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.helper = Some(Box::new(RecordingRecognizer(Default::default())));
        for id in 1..=3 {
            speech.speech_started(7);
            speech.end_speech().await;
            let line = format!(r#"{{"id":{id},"blocked":true}}"#);
            let event = HelperReply::parse(&line).unwrap().into();
            speech.deliver_event(event, &handler).await;
        }
        assert!(speech.helper.is_some() && speech.waiting.is_empty());
        assert_eq!(speech.empty_finals, 0);
        assert_eq!(*handler.unheard.lock().unwrap(), [(Some(7), BLOCKED)]);
        assert!(HelperReply::parse(r#"{"id":1,"blocked":false}"#).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_client_cannot_hide_a_stuck_helper_or_keep_an_idle_one() {
        for (stuck, wait) in [(true, REPLY_TIMEOUT), (false, HELPER_IDLE)] {
            // The recognizer holds the other reference for as long as it lives.
            let alive = Arc::new(std::sync::Mutex::new(Vec::new()));
            let handler = Arc::new(RecordingHandler::default());
            let commands = Arc::new(SpeechInbox::default());
            let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
            speech.helper = Some(Box::new(RecordingRecognizer(alive.clone())));
            if stuck {
                speech.speech_started(7);
                speech.end_speech().await;
            }
            let task = tokio::spawn(drive(speech, handler.clone(), commands.clone()));
            tokio::time::sleep(wait - Duration::from_secs(1)).await;
            assert_eq!(Arc::strong_count(&alive), 2);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(Arc::strong_count(&alive), 1);
            let expected: &[_] = if stuck { &[(Some(7), HELPER_STOPPED)] } else { &[] };
            assert_eq!(*handler.unheard.lock().unwrap(), expected);
            commands.send(Command::Shutdown);
            task.await.unwrap();
        }
    }

    #[async_trait]
    impl SpokenInstructionHandler for RecordingHandler {
        async fn on_unheard(&self, epoch: Option<u64>, message: &'static str) {
            self.unheard.lock().unwrap().push((epoch, message));
        }
        async fn on_spoken_instruction(&self, utterance: u32, epoch: u64, _: Instant, text: String) {
            self.finals.lock().unwrap().push((utterance, epoch, text));
        }
        async fn on_natural_pause(&self, utterance: u32, epoch: u64) -> bool {
            let mut pauses = self.pauses.lock().unwrap();
            pauses.push((utterance, epoch));
            pauses.len() == 2
        }
    }

    #[tokio::test]
    async fn brief_pause_rechecks_until_handled_without_splitting_the_final() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.helper = Some(Box::new(RecordingRecognizer(sent.clone())));
        let handler = RecordingHandler::default();
        let sound = |level: i16, frames: usize| vec![level; frames * FRAME];

        let first = [sound(6_000, 20), sound(0, PAUSE_FRAMES - 1)].concat();
        speech.audio(&first, Instant::now(), 7, Some(&handler)).await;
        assert!(handler.pauses.lock().unwrap().is_empty(), "too short");
        for frame in 1..=5 {
            speech.audio(&sound(0, 1), Instant::now(), 7, Some(&handler)).await;
            assert_eq!(handler.pauses.lock().unwrap().len(), frame.min(2));
        }
        assert!(sent.lock().unwrap().iter().all(|s| s.0 == 'a'), "still speaking");

        let rest = [sound(6_000, 10), sound(0, END_FRAMES)].concat();
        speech.audio(&rest, Instant::now(), 7, Some(&handler)).await;
        let sent = sent.lock().unwrap().clone();
        let ends: Vec<u32> = sent.iter().filter(|s| s.0 != 'a').map(|s| s.1).collect();
        assert_eq!(ends, [1]);
        assert!(sent.iter().all(|s| s.1 == 1));
        let samples: usize = sent.iter().map(|s| s.2).sum();
        assert_eq!(samples, (20 + PAUSE_FRAMES + 4 + 10 + END_FRAMES) * FRAME);
        let text = "open the page and scroll down";
        let event = RecognizerEvent::Final { id: 1, text: text.into() };
        speech.deliver_event(event, &handler).await;
        assert_eq!(*handler.finals.lock().unwrap(), [(1, 7, text.to_string())]);
        assert_eq!(*handler.pauses.lock().unwrap(), [(1, 7), (1, 7)]);
    }

    #[tokio::test]
    async fn overflow_discards_backlog_and_mutes_the_sentence_tail() {
        let commands = Arc::new(SpeechInbox::default());
        let client = LocalSpeechClient {
            commands: commands.clone(),
        };
        for _ in 0..=MAX_CHUNKS {
            client.push_audio_pcm16k_mono(vec![900; FRAME], 0);
        }
        let Command::Gap(at, Some(0)) = commands.recv().await else {
            panic!("stale audio survived overflow")
        };
        assert!(commands.queue.lock().unwrap().audio.is_empty());
        let mut speech = LocalSpeech::new("test".into(), PathBuf::new());
        speech.gap(at).await;
        assert!(speech
            .segmenter
            .push(&vec![900; FRAME * START_FRAMES])
            .is_empty());
        speech.segmenter.push(&vec![0; FRAME * END_FRAMES]);
        assert!(!speech
            .segmenter
            .push(&vec![900; FRAME * START_FRAMES])
            .is_empty());
    }

    #[tokio::test]
    async fn sample_limit_applies_even_with_only_two_chunks() {
        let inbox = SpeechInbox::default();
        inbox.send(Command::Audio(vec![0; MAX_SAMPLES], Instant::now(), 0));
        assert_eq!(inbox.queue.lock().unwrap().samples, MAX_SAMPLES);
        inbox.send(Command::Audio(vec![1], Instant::now(), 0));
        assert!(matches!(inbox.recv().await, Command::Gap(_, Some(0))));
        assert_eq!(inbox.queue.lock().unwrap().samples, 0);
    }

    #[tokio::test]
    async fn shutdown_preempts_a_full_inbox_and_is_terminal() {
        let commands = Arc::new(SpeechInbox::default());
        let client = LocalSpeechClient {
            commands: commands.clone(),
        };
        client.push_audio_pcm16k_mono(vec![900; MAX_SAMPLES], 0);
        client.shutdown();
        client.discard();
        client.push_audio_pcm16k_mono(vec![900; FRAME], 0);
        assert!(matches!(commands.recv().await, Command::Shutdown));
        assert!(commands.queue.lock().unwrap().audio.is_empty());
    }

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
        assert!(matches!(&started[0], Segment::Audio(a, _) if a.len() == PREROLL_SAMPLES));
        let ended = segmenter.push(&tone(60.0, END_FRAMES));
        assert_eq!(ended.last(), Some(&Segment::End));
        assert_eq!(ended.iter().filter(|s| **s == Segment::End).count(), 1);
        // Steady noise may start once, but must stop counting as speech.
        let noise = segmenter.push(&tone(900.0, 2 * MAX_SPEECH_FRAMES));
        assert!(!noise.contains(&Segment::TooLong));
        assert!(!segmenter.speaking);
        assert!(segmenter.push(&tone(900.0, 200)).is_empty());
        segmenter.push(&tone(9_000.0, 10));
        assert!(segmenter.speaking, "speech is still heard over the noise");
    }

    #[test]
    fn quiet_dips_do_not_restart_a_background_tail() {
        let mut s = Segmenter::new();
        s.push(&vec![4_000; FRAME * 20]);
        let mut ends = 0;
        for i in 0..100 {
            let level = if i % 5 == 0 { 100 } else { 600 };
            ends += s.push(&[level; FRAME]).iter().filter(|e| **e == Segment::End).count();
        }
        assert_eq!(ends, 1);
        assert!(!s.speaking);
    }

    #[test]
    fn ends_once_over_a_steady_background_after_a_brief_pause() {
        let mut segmenter = Segmenter::new();
        let mut ends = Vec::new();
        let mut audio_frames = 0;
        // 20 ms square waves with a varying envelope, including a 600 ms pause.
        for i in 0..400 {
            let level = match i {
                100..130 | 200.. => 600 + (i % 5) * 20,
                _ => 4_000 + (i % 7) * 300,
            } as i16;
            let pcm =
                std::array::from_fn::<_, FRAME, _>(|j| if j % 80 < 40 { level } else { -level });
            for event in segmenter.push_for_epoch(&pcm, if i < 100 { 7 } else { 8 }) {
                match event {
                    Segment::Audio(samples, epoch) => {
                        assert_eq!(epoch, 7);
                        audio_frames += samples.len() / FRAME;
                    }
                    Segment::End => ends.push(i + 1),
                    Segment::TooLong => panic!("lost the instruction"),
                }
            }
        }
        eprintln!("audio frames: {audio_frames}, end positions: {ends:?}");
        assert_eq!(ends, [200 + END_FRAMES]);
        assert_eq!(audio_frames, 200 + END_FRAMES);
        assert!(!segmenter.speaking);
    }

    #[test]
    fn ignores_the_rest_of_a_dropped_sentence() {
        let sound = |level: i16, frames: usize| vec![level; frames * FRAME];
        let mut segmenter = Segmenter::new();
        segmenter.push(&sound(6_000, 20));
        assert!(segmenter.speaking);
        segmenter.drop_sentence();
        assert!(
            segmenter.push(&sound(6_000, 20)).is_empty(),
            "same sentence"
        );
        assert!(segmenter.push(&sound(0, END_FRAMES - 1)).is_empty());
        assert!(segmenter.push(&sound(6_000, 5)).is_empty(), "short pause");
        assert!(segmenter.push(&sound(0, END_FRAMES)).is_empty());
        segmenter.push(&sound(6_000, 5));
        assert!(segmenter.speaking, "a new sentence is heard");
    }
}
