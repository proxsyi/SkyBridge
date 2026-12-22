use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use reqwest::StatusCode;
use rustls::RootCertStore;
use rustls_pki_types::ServerName;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio_rustls::TlsConnector;
use tracing::{debug, warn};
use uuid::Uuid;
use webrtc::api::media_engine::{MIME_TYPE_H264, MIME_TYPE_OPUS};
use webrtc::data_channel::data_channel_init::RTCDataChannelInit;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;
use webrtc::media::Sample;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;
use webrtc::track::track_local::TrackLocal;

use crate::audio_codec::{
    OPUS_10MS_FRAMES_48K, OpusStereo48kDecoder, OpusStereo48kEncoder,
    upsample_mono16k_to_stereo48k,
};
use crate::events::{
    BootstrapAnswerEnvelope, BootstrapOfferEnvelope, BootstrapSessionWire,
    BootstrapTransportOfferWire, ClientWireEvent, CommandPayload, CommandResultItem,
    CommandUpdate, CoordinateAxis, MAX_DATACHANNEL_EVENT_BYTES, Point, ServerWireEvent,
    TimingExtensions, CommandExtensions, TaskStateSnapshot,
};
use crate::h264_sei::{H264FrameEncoder, current_ntp_q32_32, unix_ns_to_ntp_q32_32};
use crate::webrtc_peer::{build_loopback_webrtc_api, build_webrtc_api};

/// Callback invoked by `SkyBridgeSimClient` for every incoming `begin` / `delta` / `ready` / `cancelled` command update.
#[async_trait]
pub trait ActionExecutor: Send + Sync + 'static {
    /// Called on non-terminal `begin` or `delta` updates (e.g. `LiveTyping` character streaming).
    async fn on_preview_or_delta(&self, update: &CommandUpdate) {
        let _ = update;
    }

    /// Called on `op: "ready"` AFTER `FrameSubmissionFence` (`retiredPictureNTP + 50`) and
    /// `recentPictures` exact-equality `ntp_ms` checks have passed!
    /// Return `CommandResultItem` (`status: "succeeded"` by default).
    async fn execute_ready(
        &self,
        command_id: &str,
        capture_ntp_ms: Option<i64>,
        command: &CommandPayload,
    ) -> CommandResultItem {
        let _ = (capture_ntp_ms, command);
        CommandResultItem {
            command_id: command_id.to_string(),
            status: "succeeded".to_string(),
            timestamp: monotonic_uptime_sec(),
            code: None,
            output: None,
        }
    }
}

/// Default recorded trace executor useful for automated tests and benchmarks.
#[derive(Default)]
pub struct RecordingActionExecutor {
    pub updates: Mutex<Vec<(Instant, CommandUpdate)>>,
    pub cursor: StdMutex<Point>,
    pub typed_text: StdMutex<String>,
    pub live_typing_deltas: StdMutex<Vec<(Instant, String)>>,
    pub clicks: StdMutex<Vec<(Instant, Point, String)>>,
}

#[async_trait]
impl ActionExecutor for RecordingActionExecutor {
    async fn on_preview_or_delta(&self, update: &CommandUpdate) {
        let now = Instant::now();
        self.updates.lock().await.push((now, update.clone()));
        if let CommandUpdate::Delta {
            field,
            append: Some(chunk),
            ..
        } = update
        {
            if field == "text" {
                self.live_typing_deltas
                    .lock()
                    .unwrap()
                    .push((now, chunk.clone()));
            }
        }
    }

    async fn execute_ready(
        &self,
        command_id: &str,
        _capture_ntp_ms: Option<i64>,
        command: &CommandPayload,
    ) -> CommandResultItem {
        let now = Instant::now();
        self.updates.lock().await.push((
            now,
            CommandUpdate::Ready {
                command_id: command_id.to_string(),
                input_video_capture_ntp_ms: _capture_ntp_ms,
                command: command.clone(),
            },
        ));
        match command {
            CommandPayload::Move { x, y } => {
                let mut cur = self.cursor.lock().unwrap();
                match *x {
                    CoordinateAxis::Absolute(ax) => cur.x = ax,
                    CoordinateAxis::Relative(dx) => cur.x += dx,
                }
                match *y {
                    CoordinateAxis::Absolute(ay) => cur.y = ay,
                    CoordinateAxis::Relative(dy) => cur.y += dy,
                }
            }
            CommandPayload::Click { button } => {
                let pos = *self.cursor.lock().unwrap();
                self.clicks.lock().unwrap().push((now, pos, button.clone()));
            }
            CommandPayload::Text { text } => {
                self.typed_text.lock().unwrap().push_str(text);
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

pub fn monotonic_uptime_sec() -> f64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_secs_f64() + 10_000.0
}

/// Client-side frame submission fence + `recentPictures` ring buffer.
#[derive(Debug)]
pub struct ClientPictureFence {
    max_pictures: usize,
    recent_ntp_ms: VecDeque<i64>,
    retired_picture_ntp_ms: Option<i64>,
    frame_count: u64,
}

impl Default for ClientPictureFence {
    fn default() -> Self {
        Self::new(240) // ~4 seconds @ 60 fps
    }
}

impl ClientPictureFence {
    pub fn new(max_pictures: usize) -> Self {
        Self {
            max_pictures: max_pictures.max(8),
            recent_ntp_ms: VecDeque::new(),
            retired_picture_ntp_ms: None,
            frame_count: 0,
        }
    }

    /// Record an outgoing video frame (ring-buffer eviction advances `retiredPictureNTP`).
    pub fn record_captured_frame(&mut self, ntp_ms: i64) {
        self.frame_count += 1;
        if self.recent_ntp_ms.len() >= self.max_pictures {
            if let Some(evicted) = self.recent_ntp_ms.pop_front() {
                self.retired_picture_ntp_ms = Some(
                    self.retired_picture_ntp_ms
                        .map_or(evicted, |r| r.max(evicted)),
                );
            }
        }
        self.recent_ntp_ms.push_back(ntp_ms);
    }

    /// Record a physical user takeover / `nack` flush (retires `max(recentPictures)` and clears buffer).
    pub fn flush_on_user_interruption(&mut self) {
        if let Some(&max_ntp) = self.recent_ntp_ms.iter().max() {
            self.retired_picture_ntp_ms = Some(
                self.retired_picture_ntp_ms
                    .map_or(max_ntp, |r| r.max(max_ntp)),
            );
        }
        self.recent_ntp_ms.clear();
    }

    /// Validate candidate NTP ms against the frame submission fence and `recentPictures`.
    pub fn validate_command_ntp(&self, candidate: Option<i64>) -> bool {
        if self.frame_count == 0 {
            return true;
        }
        let Some(t) = candidate else {
            return false;
        };
        if t < 1 {
            return false;
        }
        if let Some(retired) = self.retired_picture_ntp_ms {
            // `retired + 50 >= T` -> false
            if retired + 50 >= t {
                return false;
            }
        }
        let (Some(&oldest), Some(&latest)) = (self.recent_ntp_ms.front(), self.recent_ntp_ms.back())
        else {
            return false;
        };
        if t < oldest - 50 || t > latest + 50 {
            return false;
        }
        // Require exact integer equality in `recentPictures`
        self.recent_ntp_ms.iter().any(|&entry| entry == t)
    }
}

struct SimClientInner {
    session_id: String,
    pc: Arc<RTCPeerConnection>,
    dc: Arc<RTCDataChannel>,
    audio_track: Arc<TrackLocalStaticSample>,
    video_track: Arc<TrackLocalStaticSample>,
    video_encoder: Mutex<H264FrameEncoder>,
    opus_encoder: Mutex<OpusStereo48kEncoder>,
    picture_fence: StdMutex<ClientPictureFence>,
    expected_batch_seq: StdMutex<u64>,
    held_modifiers: StdMutex<Vec<String>>,
    session_created_notify: Notify,
    session_created: AtomicBool,
    closed: AtomicBool,
    received_tts_samples_48k: StdMutex<usize>,
    first_tts_at: StdMutex<Option<Instant>>,
}

/// Full Rust `webrtc-rs` Skydive Transceiver v1 Client Simulator enforcing all 12 `Skydive.app` wire invariants!
pub struct SkyBridgeSimClient {
    inner: Arc<SimClientInner>,
    pub server_events_rx: Mutex<mpsc::UnboundedReceiver<ServerWireEvent>>,
    /// Timestamped stream of decoded `48,000 Hz` interleaved stereo `i16` PCM frames (`20 ms` = `1,920` samples/pkt)
    /// from the server's outbound WebRTC Opus track (ideal for sample-accurate MP4 voiceover recording).
    pub tts_pcm48k_rx: Mutex<mpsc::UnboundedReceiver<(Instant, Vec<i16>)>>,
    pub handshake_ms: f64,
}

#[derive(Debug, Clone)]
pub struct SimConnectOptions {
    pub base_url: String,
    pub bearer_token: String,
    pub initial_input: Option<Vec<String>>,
    pub reasoning_effort: String,
    pub instant_connect: bool,
    pub context: String,
    /// Tasks the app already knows about, as sent when it reconnects.
    pub state_snapshot: Option<TaskStateSnapshot>,
    /// Optional local Root CA PEM file (`~/.local/share/sky-bridge-certs/sky-bridge-ca.pem`)
    /// trusted when connecting over HTTPS (`https://chatgpt.com`).
    pub ca_cert_pem_path: Option<PathBuf>,
    /// Optional `(hostname, socket_addr)` DNS override for `reqwest` (e.g. `("chatgpt.com".into(), "127.0.0.1:8443".parse()?)`).
    pub resolve_override: Option<(String, SocketAddr)>,
    /// Optional SOCKS5 loopback proxy (`127.0.0.1:1086`) for HTTPS signaling when running from a binary not named `Skydive`.
    pub socks5_proxy: Option<SocketAddr>,
}

impl Default for SimConnectOptions {
    fn default() -> Self {
        Self {
            base_url: "http://127.0.0.1:8765".to_string(),
            bearer_token: "test_local_skydive_token".to_string(),
            initial_input: None,
            reasoning_effort: "medium".to_string(),
            instant_connect: true,
            context: "<environment_context>\nOperating System: macOS 15.4 (arm64)\n</environment_context>".to_string(),
            state_snapshot: None,
            ca_cert_pem_path: None,
            resolve_override: None,
            socks5_proxy: None,
        }
    }
}

impl SimConnectOptions {
    /// Whether signaling goes to this machine. The ICE agent nominates one pair and never
    /// replaces it, and pairs mixing loopback with another interface can stop working after
    /// nomination, so same-host simulator sessions use loopback only.
    fn is_same_host(&self) -> bool {
        if let Some(proxy) = self.socks5_proxy {
            return proxy.ip().is_loopback();
        }
        if let Some((_, addr)) = &self.resolve_override {
            return addr.ip().is_loopback();
        }
        reqwest::Url::parse(&self.base_url).is_ok_and(|url| {
            matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
        })
    }
}

/// Drop non-loopback candidates. Keeps the answer unchanged if it offers no loopback one.
fn keep_loopback_candidates(sdp: &str) -> String {
    let address = |line: &str| {
        line.strip_prefix("a=candidate:")
            .and_then(|candidate| candidate.split_whitespace().nth(4))
            .map(|address| address == "127.0.0.1")
    };
    if !sdp.lines().any(|line| address(line) == Some(true)) {
        return sdp.to_owned();
    }
    sdp.split_inclusive('\n')
        .filter(|line| address(line) != Some(false))
        .collect()
}

impl SkyBridgeSimClient {
    /// Connect to `POST {base_url}/realtime/sd?dcid=0`, verify `HTTP 201 Created` + inline ICE + Opus/H.264 SDP,
    /// wait for DataChannel `id=0` `"skydive-events"` + `session.created`, and return the live client simulator.
    pub async fn connect(
        opts: SimConnectOptions,
        executor: Arc<dyn ActionExecutor>,
    ) -> Result<Self> {
        let t0 = Instant::now();
        let same_host = opts.is_same_host();
        let api = if same_host {
            build_loopback_webrtc_api()?
        } else {
            build_webrtc_api()?
        };
        let pc = Arc::new(api.new_peer_connection(RTCConfiguration::default()).await?);

        // 1. Pre-negotiated DataChannel `"skydive-events"` (`negotiated = true, id = 0`).
        let dc = pc
            .create_data_channel(
                "skydive-events",
                Some(RTCDataChannelInit {
                    ordered: Some(true),
                    negotiated: Some(0),
                    ..Default::default()
                }),
            )
            .await?;

        // 2. Bidirectional 48 kHz stereo Opus track (`sendrecv`) + H.264 `42e01f` screen video track.
        let audio_track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_OPUS.to_owned(),
                clock_rate: 48_000,
                channels: 2,
                sdp_fmtp_line: "minptime=10;useinbandfec=1".to_owned(),
                rtcp_feedback: Vec::new(),
            },
            "client-mic".to_owned(),
            "skydive-client".to_owned(),
        ));
        let audio_sender = pc
            .add_track(Arc::clone(&audio_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await?;
        tokio::spawn(async move {
            let mut buf = vec![0u8; 1500];
            while audio_sender.read(&mut buf).await.is_ok() {}
        });

        let video_track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_H264.to_owned(),
                clock_rate: 90_000,
                channels: 0,
                sdp_fmtp_line:
                    "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f"
                        .to_owned(),
                rtcp_feedback: Vec::new(),
            },
            "client-screen".to_owned(),
            "skydive-client".to_owned(),
        ));
        let video_sender = pc
            .add_track(Arc::clone(&video_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await?;
        tokio::spawn(async move {
            let mut buf = vec![0u8; 1500];
            while video_sender.read(&mut buf).await.is_ok() {}
        });

        // 3. Create Offer + gather local ICE candidates inline.
        let offer = pc.create_offer(None).await?;
        let mut gather_done = pc.gathering_complete_promise().await;
        pc.set_local_description(offer).await?;
        let _ = tokio::time::timeout(Duration::from_secs(5), gather_done.recv()).await;
        let offer_sdp = pc
            .local_description()
            .await
            .ok_or_else(|| anyhow!("missing client local offer SDP"))?
            .sdp;

        // 4. POST `/realtime/sd?dcid=0` and enforce `HTTP 201 Created` + inline `\r\na=candidate:` + Opus & H.264!
        let url = format!("{}/realtime/sd?dcid=0", opts.base_url.trim_end_matches('/'));
        let req_body = BootstrapOfferEnvelope {
            session: BootstrapSessionWire {
                input: opts.initial_input,
                context: opts.context,
                state_snapshot: opts.state_snapshot,
                reasoning_effort: opts.reasoning_effort,
                command_extensions: Some(CommandExtensions {
                    timing: Some(TimingExtensions {
                        sleep_mode: Some("elapsed_credit".to_string()),
                        client_monotonic: Some(true),
                        client_action_freshness: Some(true),
                    }),
                    ..Default::default()
                }),
                confirm: Some(true),
                canvas: Some(true),
                ink: Some(true),
                inspect: Some(true),
                frame_telemetry: Some(true),
                ..Default::default()
            },
            transport: BootstrapTransportOfferWire {
                transport_type: "webrtc".to_string(),
                dcid: 0,
                sdp: offer_sdp,
                instant_connect: if opts.instant_connect {
                    Some(true)
                } else {
                    None
                },
            },
        };

        let answer_env: BootstrapAnswerEnvelope = if let Some(socks_addr) = opts.socks5_proxy {
            exchange_bootstrap_via_socks5(&opts.base_url, &opts.bearer_token, &req_body, socks_addr, opts.ca_cert_pem_path.as_deref()).await?
        } else {
            let mut builder = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(20))
                .no_proxy();
            if let Some(ca_path) = &opts.ca_cert_pem_path {
                let pem_bytes = std::fs::read(ca_path).with_context(|| {
                    format!("failed reading ca_cert_pem_path {}", ca_path.display())
                })?;
                let cert = reqwest::Certificate::from_pem(&pem_bytes)
                    .context("failed parsing ca_cert_pem_path as PEM certificate")?;
                builder = builder.add_root_certificate(cert);
            }
            if let Some((host, addr)) = &opts.resolve_override {
                builder = builder.resolve(host, *addr);
            }
            let http = builder.build()?;
            let resp = http
                .post(&url)
                .header("User-Agent", "Skydive/1.0 (macOS) SkydiveEvents/1")
                .bearer_auth(&opts.bearer_token)
                .json(&req_body)
                .send()
                .await?;

            if resp.status() != StatusCode::CREATED {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                bail!("Transceiver rejected the WebRTC offer (HTTP {status}): {text}");
            }

            resp.json().await?
        };
        if answer_env.session.id.trim().is_empty() {
            bail!("Invalid Skydive session ID.");
        }
        if answer_env.transport.transport_type != "webrtc" {
            bail!("Unsupported Skydive transport: {}", answer_env.transport.transport_type);
        }
        if !answer_env.transport.sdp.contains("\r\na=candidate:") {
            bail!("Invalid WebRTC answer: missing inline `\\r\\na=candidate:`");
        }
        let sdp_lower = answer_env.transport.sdp.to_ascii_lowercase();
        if !sdp_lower.contains("opus/48000") || !sdp_lower.contains("h264/90000") {
            bail!("Cannot negotiate Opus and H.264.");
        }

        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (tts_tx, tts_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(SimClientInner {
            session_id: answer_env.session.id.clone(),
            pc: Arc::clone(&pc),
            dc: Arc::clone(&dc),
            audio_track,
            video_track,
            video_encoder: Mutex::new(H264FrameEncoder::new()?),
            opus_encoder: Mutex::new(OpusStereo48kEncoder::new()?),
            picture_fence: StdMutex::new(ClientPictureFence::default()),
            expected_batch_seq: StdMutex::new(1),
            held_modifiers: StdMutex::new(Vec::new()),
            session_created_notify: Notify::new(),
            session_created: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            received_tts_samples_48k: StdMutex::new(0),
            first_tts_at: StdMutex::new(None),
        });

        // Monitor incoming remote TTS Opus voice track from server (`voiceover`).
        {
            let inner_t = Arc::clone(&inner);
            pc.on_track(Box::new(move |track, _, _| {
                let inner_tr = Arc::clone(&inner_t);
                let tts_tx_tr = tts_tx.clone();
                Box::pin(async move {
                    if track
                        .codec()
                        .capability
                        .mime_type
                        .eq_ignore_ascii_case(MIME_TYPE_OPUS)
                    {
                        tokio::spawn(async move {
                            let Ok(mut dec) = OpusStereo48kDecoder::new() else {
                                return;
                            };
                            while !inner_tr.closed.load(Ordering::Acquire) {
                                let Ok((pkt, _)) = track.read_rtp().await else {
                                    break;
                                };
                                if let Ok(pcm) = dec.decode(&pkt.payload) {
                                    let now = Instant::now();
                                    let non_silent = pcm.iter().any(|&s| s.unsigned_abs() > 48);
                                    if non_silent {
                                        let mut cnt =
                                            inner_tr.received_tts_samples_48k.lock().unwrap();
                                        *cnt += pcm.len();
                                        let mut first = inner_tr.first_tts_at.lock().unwrap();
                                        if first.is_none() {
                                            *first = Some(now);
                                        }
                                    }
                                    let _ = tts_tx_tr.send((now, pcm.to_vec()));
                                }
                            }
                        });
                    }
                })
            }));
        }

        // DataChannel `on_message` enforcing `Skydive.app`'s exact `session.created`, `batch_seq`, & `FrameSubmissionFence` rules!
        {
            let inner_m = Arc::clone(&inner);
            let exec_m = Arc::clone(&executor);
            dc.on_message(Box::new(move |msg: DataChannelMessage| {
                let inner_c = Arc::clone(&inner_m);
                let exec_c = Arc::clone(&exec_m);
                let tx = events_tx.clone();
                Box::pin(async move {
                    if let Err(e) =
                        handle_sim_server_message(&inner_c, &exec_c, &tx, msg).await
                    {
                        warn!(error = %e, "SkyBridgeSimClient protocol validation error");
                    }
                })
            }));
        }

        let answer_sdp = if same_host {
            keep_loopback_candidates(&answer_env.transport.sdp)
        } else {
            answer_env.transport.sdp
        };
        pc.set_remote_description(RTCSessionDescription::answer(answer_sdp)?)
            .await?;

        // Wait for `session.created` over DataChannel `id=0`.
        tokio::time::timeout(
            Duration::from_secs(10),
            crate::wait_for_handshake(&inner.session_created_notify, || {
                inner.session_created.load(Ordering::Acquire).then_some(())
            }),
        )
        .await
        .map_err(|_| anyhow!("timed out waiting for `session.created` on DataChannel id=0"))?;

        let handshake_ms = t0.elapsed().as_secs_f64() * 1000.0;
        debug!(session_id = %inner.session_id, handshake_ms, "SkyBridgeSimClient connected");

        Ok(Self {
            inner,
            server_events_rx: Mutex::new(events_rx),
            tts_pcm48k_rx: Mutex::new(tts_rx),
            handshake_ms,
        })
    }

    pub fn session_id(&self) -> &str {
        &self.inner.session_id
    }

    /// Encode an RGB24 frame (`width x height`) to H.264 `42e01f`, prepend real `STIME\x03` + `SVIEW\x01` Annex-B SEI NALs,
    /// record its `capture_ntp_ms` in `ClientPictureFence` (`recentPictures`), and transmit over WebRTC RTP!
    pub async fn send_video_frame_rgb24(
        &self,
        width: usize,
        height: usize,
        rgb24: &[u8],
        cursor: Option<(i32, i32)>,
    ) -> Result<i64> {
        self.send_video_frame_rgb24_with_q32(width, height, rgb24, current_ntp_q32_32(), cursor)
            .await
    }

    pub async fn send_video_frame_rgb24_at_unix_ns(
        &self,
        width: usize,
        height: usize,
        rgb24: &[u8],
        unix_ns: u128,
        cursor: Option<(i32, i32)>,
    ) -> Result<i64> {
        let q32 = unix_ns_to_ntp_q32_32(unix_ns);
        self.send_video_frame_rgb24_with_q32(width, height, rgb24, q32, cursor)
            .await
    }

    pub async fn send_video_frame_rgb24_with_q32(
        &self,
        width: usize,
        height: usize,
        rgb24: &[u8],
        ntp_q32_32: u64,
        cursor: Option<(i32, i32)>,
    ) -> Result<i64> {
        let (capture_ntp_ms, annexb) = {
            let mut enc = self.inner.video_encoder.lock().await;
            enc.encode_rgb24_with_sei(width, height, rgb24, ntp_q32_32, cursor)?
        };
        if crate::h264_sei::annexb_contains_vcl_slice(&annexb) {
            self.inner
                .picture_fence
                .lock()
                .unwrap()
                .record_captured_frame(capture_ntp_ms);

            let sample = Sample {
                data: Bytes::from(annexb),
                duration: Duration::from_millis(16),
                ..Default::default()
            };
            self.inner.video_track.write_sample(&sample).await?;
        }
        Ok(capture_ntp_ms)
    }

    /// Stream `16,000 Hz` mono `i16` PCM audio as real `10 ms` (`480`-frame) `48,000 Hz` stereo Opus WebRTC RTP packets.
    pub async fn stream_audio_pcm16k_mono(
        &self,
        pcm16k_mono: &[i16],
        realtime_pacing: bool,
    ) -> Result<()> {
        let stereo48k = upsample_mono16k_to_stereo48k(pcm16k_mono);
        self.stream_audio_pcm48k_stereo(&stereo48k, realtime_pacing)
            .await
    }

    pub async fn stream_audio_pcm48k_stereo(
        &self,
        interleaved_stereo48k: &[i16],
        realtime_pacing: bool,
    ) -> Result<()> {
        let step = OPUS_10MS_FRAMES_48K * 2; // 960 samples = 10 ms stereo
        for chunk in interleaved_stereo48k.chunks(step) {
            let mut frame = vec![0i16; step];
            frame[..chunk.len()].copy_from_slice(chunk);
            let pkt = self.inner.opus_encoder.lock().await.encode(&frame)?;
            self.inner
                .audio_track
                .write_sample(&Sample {
                    data: Bytes::from(pkt),
                    duration: Duration::from_millis(10),
                    ..Default::default()
                })
                .await?;
            if realtime_pacing {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        Ok(())
    }

    /// Send `input.text.append` on `"skydive-events"` DataChannel `id=0` and return `(event_id, submission_id)`.
    pub async fn send_text_prompt(&self, text: impl Into<String>) -> Result<(String, String)> {
        let event_id = Uuid::new_v4().to_string();
        let submission_id = Uuid::new_v4().to_string();
        let ev = ClientWireEvent::InputTextAppend {
            event_id: event_id.clone(),
            text: text.into(),
            source: "typed".to_string(),
            submission_id: Some(submission_id.clone()),
            state_revision: None,
        };
        self.send_client_event(&ev).await?;
        Ok((event_id, submission_id))
    }

    /// Trigger user physical takeover (`computer.input.nack`), flushing `recentPictures` and setting `retiredPictureNTP = max(recent)`!
    pub async fn send_input_nack(&self) -> Result<String> {
        self.inner
            .picture_fence
            .lock()
            .unwrap()
            .flush_on_user_interruption();
        let held = self.inner.held_modifiers.lock().unwrap().clone();
        let event_id = Uuid::new_v4().to_string();
        let ev = ClientWireEvent::ComputerInputNack {
            event_id: event_id.clone(),
            held_modifiers: held,
            nack: None,
        };
        self.send_client_event(&ev).await?;
        Ok(event_id)
    }

    pub async fn send_audio_clear(&self) -> Result<()> {
        self.send_client_event(&ClientWireEvent::AudioClear {}).await
    }

    pub async fn send_client_event(&self, ev: &ClientWireEvent) -> Result<()> {
        let json = serde_json::to_string(ev)?;
        self.inner.dc.send_text(json).await?;
        Ok(())
    }

    pub fn received_tts_samples_48k(&self) -> usize {
        *self.inner.received_tts_samples_48k.lock().unwrap()
    }

    pub fn first_tts_at(&self) -> Option<Instant> {
        *self.inner.first_tts_at.lock().unwrap()
    }

    pub fn reset_tts_stats(&self) {
        *self.inner.received_tts_samples_48k.lock().unwrap() = 0;
        *self.inner.first_tts_at.lock().unwrap() = None;
    }

    pub async fn close(&self) -> Result<()> {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.pc.close().await?;
        Ok(())
    }
}

async fn handle_sim_server_message(
    inner: &Arc<SimClientInner>,
    executor: &Arc<dyn ActionExecutor>,
    tx: &mpsc::UnboundedSender<ServerWireEvent>,
    msg: DataChannelMessage,
) -> Result<()> {
    if msg.data.len() > MAX_DATACHANNEL_EVENT_BYTES {
        let err = ClientWireEvent::Error {
            event_id: Uuid::new_v4().to_string(),
            observed_at_ntp_ms: 0,
            code: "oversized".to_string(),
            command_id: None,
            message: Some("Skydive event exceeds 64 KiB".to_string()),
        };
        let _ = inner.dc.send_text(serde_json::to_string(&err)?).await;
        bail!("Server event exceeded 64 KiB");
    }

    let raw = std::str::from_utf8(&msg.data)?;
    let event: ServerWireEvent = match serde_json::from_str(raw) {
        Ok(ev) => ev,
        Err(e) => {
            let err = ClientWireEvent::Error {
                event_id: Uuid::new_v4().to_string(),
                observed_at_ntp_ms: 0,
                code: "invalid_json".to_string(),
                command_id: None,
                message: Some(format!("Invalid Skydive event JSON: {e}")),
            };
            let _ = inner.dc.send_text(serde_json::to_string(&err)?).await;
            bail!("Failed decoding ServerWireEvent `{raw}`: {e}");
        }
    };

    match &event {
        ServerWireEvent::SessionCreated { session, .. } => {
            if session.id != inner.session_id {
                bail!(
                    "Bootstrap ({}) and session.created ({}) reported different Skydive session IDs.",
                    inner.session_id,
                    session.id
                );
            }
            if inner.session_created.swap(true, Ordering::AcqRel) {
                bail!("Duplicate Skydive session.created.");
            }
            inner.session_created_notify.notify_waiters();
        }
        ServerWireEvent::InputAccepted { delivery, .. } => {
            if delivery != "inference_transport" {
                bail!("Invalid Skydive input receipt delivery: {delivery}");
            }
        }
        ServerWireEvent::ComputerCommands { batch_seq, updates } => {
            let mismatch = {
                let mut exp = inner.expected_batch_seq.lock().unwrap();
                if *batch_seq != *exp {
                    Some(*exp)
                } else {
                    *exp += 1;
                    None
                }
            };
            if let Some(expected_now) = mismatch {
                let err = ClientWireEvent::Error {
                    event_id: Uuid::new_v4().to_string(),
                    observed_at_ntp_ms: 0,
                    code: "invalid_event".to_string(),
                    command_id: None,
                    message: Some(format!(
                        "Expected Skydive command batch {expected_now}, received {batch_seq}."
                    )),
                };
                let _ = inner.dc.send_text(serde_json::to_string(&err)?).await;
                bail!("Expected Skydive command batch {expected_now}, received {batch_seq}.");
            }

            let mut results = Vec::new();
            for u in updates {
                match u {
                    CommandUpdate::Begin { .. } | CommandUpdate::Delta { .. } => {
                        executor.on_preview_or_delta(u).await;
                    }
                    CommandUpdate::Cancelled { command_id, .. } => {
                        results.push(CommandResultItem {
                            command_id: command_id.clone(),
                            status: "skipped".to_string(),
                            timestamp: monotonic_uptime_sec(),
                            code: Some("cancelled".to_string()),
                            output: None,
                        });
                    }
                    CommandUpdate::Ready {
                        command_id,
                        input_video_capture_ntp_ms,
                        command,
                    } => {
                        let requires_picture_fence = !matches!(
                            command,
                            CommandPayload::Inspect {}
                                | CommandPayload::Release {}
                                | CommandPayload::Stop {}
                                | CommandPayload::Hangup {}
                                | CommandPayload::AnnotationsClear {}
                                | CommandPayload::CanvasList {}
                        );
                        let is_fresh = !requires_picture_fence
                            || inner
                                .picture_fence
                                .lock()
                                .unwrap()
                                .validate_command_ntp(*input_video_capture_ntp_ms);
                        if !is_fresh {
                            results.push(CommandResultItem {
                                command_id: command_id.clone(),
                                status: "skipped".to_string(),
                                timestamp: monotonic_uptime_sec(),
                                code: Some("stale_context".to_string()),
                                output: None,
                            });
                        } else {
                            update_sim_held_modifiers(&inner.held_modifiers, command);
                            let res = executor
                                .execute_ready(command_id, *input_video_capture_ntp_ms, command)
                                .await;
                            results.push(res);
                        }
                    }
                }
            }

            // CRITICAL: emit `computer.command.results` ONLY when `results` is non-empty!
            if !results.is_empty() {
                let held = inner.held_modifiers.lock().unwrap().clone();
                let reply = ClientWireEvent::ComputerCommandResults {
                    event_id: Uuid::new_v4().to_string(),
                    batch_seq: *batch_seq,
                    results,
                    held_modifiers: held,
                };
                inner.dc.send_text(serde_json::to_string(&reply)?).await?;
            }
        }
        _ => {}
    }

    let _ = tx.send(event);
    Ok(())
}

fn update_sim_held_modifiers(held_lock: &StdMutex<Vec<String>>, cmd: &CommandPayload) {
    let mut held = held_lock.lock().unwrap();
    match cmd {
        CommandPayload::Drag { button } => {
            if !held.contains(button) {
                held.push(button.clone());
            }
        }
        CommandPayload::Hold { key, character } => {
            if let Some(k) = key.as_ref().or(character.as_ref()) {
                if !held.contains(k) {
                    held.push(k.clone());
                }
            }
        }
        CommandPayload::Release {} => {
            held.clear();
        }
        _ => {}
    }
}

async fn exchange_bootstrap_via_socks5(
    base_url: &str,
    bearer_token: &str,
    req_body: &BootstrapOfferEnvelope,
    socks_addr: SocketAddr,
    ca_cert_pem_path: Option<&std::path::Path>,
) -> Result<BootstrapAnswerEnvelope> {
    let trimmed = base_url.trim_end_matches('/');
    let (is_tls, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        bail!("unsupported base_url scheme `{base_url}`");
    };
    let host_port = rest.split('/').next().unwrap_or(rest);
    let (domain, port) = match host_port.split_once(':') {
        Some((h, p)) => (h, p.parse::<u16>()?),
        None => (host_port, if is_tls { 443 } else { 80 }),
    };

    let mut tcp = TcpStream::connect(socks_addr)
        .await
        .with_context(|| format!("failed connecting to SOCKS5 proxy {socks_addr}"))?;
    let _ = tcp.set_nodelay(true);
    tcp.write_all(&[0x05, 0x01, 0x00]).await?;
    let mut greet = [0u8; 2];
    tcp.read_exact(&mut greet).await?;
    if greet != [0x05, 0x00] {
        bail!("SOCKS5 greeting rejected: {greet:?}");
    }

    let mut connect_pkt = Vec::with_capacity(7 + domain.len());
    connect_pkt.extend_from_slice(&[0x05, 0x01, 0x00, 0x03, domain.len() as u8]);
    connect_pkt.extend_from_slice(domain.as_bytes());
    connect_pkt.extend_from_slice(&port.to_be_bytes());
    tcp.write_all(&connect_pkt).await?;
    let mut reply = [0u8; 10];
    tcp.read_exact(&mut reply).await?;
    if reply[0] != 0x05 || reply[1] != 0x00 {
        bail!("SOCKS5 CONNECT {domain}:{port} failed with code {}", reply[1]);
    }

    let json_bytes = serde_json::to_vec(req_body)?;
    let http_req = format!(
        "POST /realtime/sd?dcid=0 HTTP/1.1\r\n\
         Host: {domain}\r\n\
         User-Agent: Skydive/1.0 (macOS) SkydiveEvents/1\r\n\
         Authorization: Bearer {bearer_token}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        json_bytes.len()
    );

    let raw_resp = if is_tls {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = RootCertStore::empty();
        if let Some(ca_path) = ca_cert_pem_path {
            let ca_pem = std::fs::read_to_string(ca_path)?;
            for cert in crate::cert::parse_cert_chain_pem(&ca_pem)? {
                roots.add(cert)?;
            }
        } else {
            let default_ca = crate::cert::default_cert_dir().join(crate::cert::CA_CERT_FILENAME);
            if default_ca.is_file() {
                let ca_pem = std::fs::read_to_string(&default_ca)?;
                for cert in crate::cert::parse_cert_chain_pem(&ca_pem)? {
                    roots.add(cert)?;
                }
            }
        }
        let cfg = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| anyhow!("rustls config error: {e}"))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(cfg));
        let sni = ServerName::try_from(domain.to_string())
            .map_err(|e| anyhow!("invalid TLS SNI `{domain}`: {e}"))?;
        let mut tls = connector.connect(sni, tcp).await?;
        tls.write_all(http_req.as_bytes()).await?;
        tls.write_all(&json_bytes).await?;
        tls.flush().await?;
        let mut out = Vec::new();
        tls.read_to_end(&mut out).await?;
        out
    } else {
        tcp.write_all(http_req.as_bytes()).await?;
        tcp.write_all(&json_bytes).await?;
        tcp.flush().await?;
        let mut out = Vec::new();
        tcp.read_to_end(&mut out).await?;
        out
    };

    let resp_str = String::from_utf8_lossy(&raw_resp);
    let (head, body_part) = resp_str
        .split_once("\r\n\r\n")
        .ok_or_else(|| anyhow!("malformed HTTP response via SOCKS5"))?;
    let status_line = head.lines().next().unwrap_or("");
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| anyhow!("missing HTTP status in `{status_line}`"))?
        .parse()?;
    if status_code != 201 {
        bail!("Transceiver rejected the WebRTC offer (HTTP {status_code}): {body_part}");
    }
    let body_trimmed = if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        decode_http11_chunked_str(body_part)
    } else {
        body_part.trim().to_string()
    };
    Ok(serde_json::from_str(&body_trimmed)?)
}

fn decode_http11_chunked_str(mut input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    while let Some((len_hex, rest)) = input.split_once("\r\n") {
        let Ok(chunk_len) = usize::from_str_radix(len_hex.trim(), 16) else {
            break;
        };
        if chunk_len == 0 || rest.len() < chunk_len {
            break;
        }
        out.push_str(&rest[..chunk_len]);
        input = rest[chunk_len..].strip_prefix("\r\n").unwrap_or(&rest[chunk_len..]);
    }
    if out.is_empty() {
        input.trim().to_string()
    } else {
        out
    }
}
