//! Native Realtime Voice+Vision WebSocket adapters for OpenAI Realtime API and
//! Google Gemini Live (`BidiGenerateContent`) API.
//!
//! Both adapters plug directly into `OmniRealtimeClient`'s `ActorCommand` and
//! `OmniSessionBridge` interfaces so `SessionOrchestrator` gets unified low-latency
//! voice+vision tool calling (`ui_task_control`, `screen_note_control`) and 24 kHz TTS
//! playout across DashScope, OpenAI, and Gemini.

use crate::config::redact_secrets;
use crate::omni_client::{
    ActorCommand, OmniClientConfig, OmniControlEvent, OmniSessionBridge, ScreenNoteControlArgs,
    ScreenNoteControlCall, UiTaskControlArgs, UiTaskControlCall, OMNI_SYSTEM_PROMPT,
};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Linear 2:3 upsampler from 16 kHz mono PCM16 to 24 kHz mono PCM16 (for OpenAI Realtime input).
pub fn resample_pcm16k_to_24k_mono(input: &[i16]) -> Vec<i16> {
    if input.is_empty() {
        return Vec::new();
    }
    let out_len = (input.len() * 3) / 2;
    let mut out = Vec::with_capacity(out_len);
    for i in 0..out_len {
        let src_pos = (i as f64) * 2.0 / 3.0;
        let idx = src_pos.floor() as usize;
        let frac = src_pos - (idx as f64);
        let s0 = input[idx.min(input.len() - 1)] as f64;
        let s1 = input[(idx + 1).min(input.len() - 1)] as f64;
        let sample = (s0 + (s1 - s0) * frac).round().clamp(-32768.0, 32767.0) as i16;
        out.push(sample);
    }
    out
}

fn pcm_i16_to_le_bytes(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for &s in samples {
        bytes.extend_from_slice(&s.to_le_bytes());
    }
    bytes
}

fn pcm_le_bytes_to_i16(bytes: &[u8]) -> Vec<i16> {
    bytes
        .chunks_exact(2)
        .map(|c| i16::from_le_bytes([c[0], c[1]]))
        .collect()
}

fn shared_tools_openai_schema() -> Value {
    json!([
        {
            "type": "function",
            "name": "ui_task_control",
            "description": "Dispatch, append, replace, pause, resume, cancel, or query a visual macOS GUI action task on the user's computer.",
            "parameters": {
                "type": "object",
                "properties": {
                    "intent": {
                        "type": "string",
                        "enum": ["start", "append", "replace", "pause", "resume", "cancel", "status", "continue_unrelated"]
                    },
                    "goal": { "type": "string" },
                    "completion_criteria": { "type": "string" },
                    "exact_text": {
                        "type": "array",
                        "items": { "type": "string" }
                    },
                    "resume_policy": {
                        "type": "string",
                        "enum": ["resume_after_reply", "stay_paused"]
                    }
                },
                "required": ["intent"]
            }
        },
        {
            "type": "function",
            "name": "screen_note_control",
            "description": "Print a floating glass note on screen, save a Markdown note, or clear on-screen ink annotations.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["print_note", "save_note", "clear_annotations"]
                    },
                    "title": { "type": "string" },
                    "content": { "type": "string" },
                    "color": { "type": "string" },
                    "x": { "type": "integer" },
                    "y": { "type": "integer" }
                },
                "required": ["action"]
            }
        }
    ])
}

fn shared_tools_gemini_schema() -> Value {
    json!([
        {
            "functionDeclarations": [
                {
                    "name": "ui_task_control",
                    "description": "Dispatch, append, replace, pause, resume, cancel, or query a visual macOS GUI action task on the user's computer.",
                    "parameters": {
                        "type": "OBJECT",
                        "properties": {
                            "intent": {
                                "type": "STRING",
                                "enum": ["start", "append", "replace", "pause", "resume", "cancel", "status", "continue_unrelated"]
                            },
                            "goal": { "type": "STRING" },
                            "completion_criteria": { "type": "STRING" },
                            "exact_text": {
                                "type": "ARRAY",
                                "items": { "type": "STRING" }
                            }
                        },
                        "required": ["intent"]
                    }
                },
                {
                    "name": "screen_note_control",
                    "description": "Print a floating glass note on screen, save a Markdown note, or clear on-screen ink annotations.",
                    "parameters": {
                        "type": "OBJECT",
                        "properties": {
                            "action": {
                                "type": "STRING",
                                "enum": ["print_note", "save_note", "clear_annotations"]
                            },
                            "title": { "type": "STRING" },
                            "content": { "type": "STRING" },
                            "color": { "type": "STRING" }
                        },
                        "required": ["action"]
                    }
                }
            ]
        }
    ])
}

/// Build the OpenAI Realtime `session.update` payload.
pub fn build_openai_realtime_session_update(voice: &str) -> Value {
    let voice_name = if voice.trim().is_empty() {
        "alloy"
    } else {
        voice.trim()
    };
    json!({
        "type": "session.update",
        "session": {
            "type": "realtime",
            "instructions": OMNI_SYSTEM_PROMPT,
            "output_modalities": ["audio"],
            "audio": {
                "input": {
                    "format": { "type": "audio/pcm", "rate": 24000 },
                    "transcription": { "model": "gpt-4o-mini-transcribe" },
                    "turn_detection": { "type": "server_vad" }
                },
                "output": {
                    "format": { "type": "audio/pcm", "rate": 24000 },
                    "voice": voice_name
                }
            },
            "tools": shared_tools_openai_schema(),
            "tool_choice": "auto"
        }
    })
}

/// Build the Gemini Live `BidiGenerateContent` initial `setup` payload.
pub fn build_gemini_live_setup_payload(model: &str, voice: &str) -> Value {
    let qualified_model = if model.starts_with("models/") {
        model.to_owned()
    } else {
        format!("models/{model}")
    };
    let mut speech_cfg = json!({});
    if !voice.trim().is_empty() {
        speech_cfg = json!({
            "voiceConfig": {
                "prebuiltVoiceConfig": { "voiceName": voice.trim() }
            }
        });
    }
    json!({
        "setup": {
            "model": qualified_model,
            "generationConfig": {
                "responseModalities": ["AUDIO"],
                "speechConfig": speech_cfg
            },
            "systemInstruction": {
                "parts": [{ "text": OMNI_SYSTEM_PROMPT }]
            },
            "inputAudioTranscription": {},
            "outputAudioTranscription": {},
            "realtimeInputConfig": {
                "activityHandling": "START_OF_ACTIVITY_INTERRUPTS"
            },
            "tools": shared_tools_gemini_schema()
        }
    })
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
type WsPair = (
    futures_util::stream::SplitSink<WsStream, Message>,
    futures_util::stream::SplitStream<WsStream>,
);

/// OpenAI Realtime WebSocket actor (`wss://api.openai.com/v1/realtime?model=...`).
pub(crate) async fn run_openai_realtime_actor(
    config: OmniClientConfig,
    bridge: Arc<dyn OmniSessionBridge>,
    mut cmd_rx: mpsc::UnboundedReceiver<ActorCommand>,
    audio_chunks_sent: Arc<AtomicU64>,
) {
    let mut ws_stream_opt: Option<WsPair> = None;
    let mut last_image_sent: Option<Instant> = None;
    let mut image_item_ids: VecDeque<String> = VecDeque::with_capacity(4);
    let mut last_user_transcript = String::new();
    let mut pending_audio: Vec<i16> = Vec::with_capacity(1600);

    loop {
        if let Some((ref mut ws_tx, ref mut ws_rx)) = ws_stream_opt {
            tokio::select! {
                maybe_cmd = cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else { break; };
                    match cmd {
                        ActorCommand::Shutdown => break,
                        ActorCommand::EnsureConnected => {}
                        ActorCommand::PushAudio16k(samples, _) => {
                            pending_audio.extend_from_slice(&samples);
                            if pending_audio.len() >= 320 {
                                let pcm24k = resample_pcm16k_to_24k_mono(&pending_audio);
                                pending_audio.clear();
                                let b64 = base64::engine::general_purpose::STANDARD
                                    .encode(pcm_i16_to_le_bytes(&pcm24k));
                                let msg = json!({
                                    "type": "input_audio_buffer.append",
                                    "audio": b64
                                });
                                if ws_tx.send(Message::Text(msg.to_string().into())).await.is_err() {
                                    ws_stream_opt = None;
                                } else {
                                    audio_chunks_sent.fetch_add(1, Ordering::Release);
                                }
                            }
                        }
                        ActorCommand::PushScreenJpeg { jpeg, force_interval } => {
                            let due = force_interval
                                || last_image_sent
                                    .map(|t| t.elapsed() >= config.image_interval)
                                    .unwrap_or(true);
                            if due && !jpeg.is_empty() {
                                last_image_sent = Some(Instant::now());
                                let item_id = format!("img_{}", &Uuid::new_v4().simple().to_string()[..12]);
                                let data_url = format!(
                                    "data:image/jpeg;base64,{}",
                                    base64::engine::general_purpose::STANDARD.encode(&jpeg)
                                );
                                let create_msg = json!({
                                    "type": "conversation.item.create",
                                    "item": {
                                        "id": item_id,
                                        "type": "message",
                                        "role": "user",
                                        "content": [
                                            { "type": "input_image", "image_url": data_url }
                                        ]
                                    }
                                });
                                if ws_tx.send(Message::Text(create_msg.to_string().into())).await.is_err() {
                                    ws_stream_opt = None;
                                } else {
                                    image_item_ids.push_back(item_id);
                                    while image_item_ids.len() > 2 {
                                        if let Some(old_id) = image_item_ids.pop_front() {
                                            let del_msg = json!({
                                                "type": "conversation.item.delete",
                                                "item_id": old_id
                                            });
                                            let _ = ws_tx.send(Message::Text(del_msg.to_string().into())).await;
                                        }
                                    }
                                }
                            }
                        }
                        ActorCommand::CancelResponse => {
                            let _ = ws_tx.send(Message::Text(json!({"type": "response.cancel"}).to_string().into())).await;
                        }
                        ActorCommand::ResetTaskUtteranceContext => {
                            last_user_transcript.clear();
                        }
                        ActorCommand::AnnounceSystemUpdate(text) => {
                            let item = json!({
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "message",
                                    "role": "user",
                                    "content": [{ "type": "input_text", "text": text }]
                                }
                            });
                            let _ = ws_tx.send(Message::Text(item.to_string().into())).await;
                            let _ = ws_tx.send(Message::Text(json!({"type": "response.create"}).to_string().into())).await;
                        }
                    }
                }
                maybe_ws = ws_rx.next() => {
                    match maybe_ws {
                        Some(Ok(Message::Text(txt))) => {
                            if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                handle_openai_realtime_event(
                                    &val,
                                    &bridge,
                                    ws_tx,
                                    &mut last_user_transcript,
                                ).await;
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws_tx.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) | None => {
                            info!("OpenAI Realtime WebSocket closed");
                            ws_stream_opt = None;
                        }
                        Some(Err(err)) => {
                            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "OpenAI Realtime WebSocket read error");
                            ws_stream_opt = None;
                        }
                        _ => {}
                    }
                }
            }
        } else {
            let Some(cmd) = cmd_rx.recv().await else {
                break;
            };
            match cmd {
                ActorCommand::Shutdown => break,
                ActorCommand::EnsureConnected
                | ActorCommand::PushAudio16k(..)
                | ActorCommand::AnnounceSystemUpdate(_) => {
                    let (initial_audio, initial_announce) = match cmd {
                        ActorCommand::PushAudio16k(s, _) => (Some(s), None),
                        ActorCommand::AnnounceSystemUpdate(t) => (None, Some(t)),
                        _ => (None, None),
                    };
                    match connect_openai_realtime(&config).await {
                        Ok((mut tx, rx)) => {
                            let setup = build_openai_realtime_session_update(&config.voice);
                            if tx.send(Message::Text(setup.to_string().into())).await.is_ok() {
                                if let Some(s) = initial_audio {
                                    pending_audio.extend_from_slice(&s);
                                }
                                if let Some(t) = initial_announce {
                                    let item = json!({
                                        "type": "conversation.item.create",
                                        "item": {
                                            "type": "message",
                                            "role": "user",
                                            "content": [{ "type": "input_text", "text": t }]
                                        }
                                    });
                                    let _ = tx.send(Message::Text(item.to_string().into())).await;
                                    let _ = tx.send(Message::Text(json!({"type": "response.create"}).to_string().into())).await;
                                }
                                ws_stream_opt = Some((tx, rx));
                            }
                        }
                        Err(err) => {
                            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "failed connecting OpenAI Realtime WS");
                            bridge
                                .on_control_event(OmniControlEvent::Warning {
                                    message: format!("OpenAI Realtime connection failed: {scrubbed}"),
                                })
                                .await;
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

async fn connect_openai_realtime(
    config: &OmniClientConfig,
) -> anyhow::Result<(
    futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
)> {
    let sep = if config.ws_url.contains('?') { "&" } else { "?" };
    let url = format!("{}{sep}model={}", config.ws_url, config.model);
    let mut req = url.into_client_request()?;
    if !config.api_key.is_empty() {
        req.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Bearer {}", config.api_key.expose()))?,
        );
    }
    let (ws, _) = tokio_tungstenite::connect_async(req).await?;
    info!(model = %config.model, "connected to OpenAI Realtime WebSocket");
    Ok(ws.split())
}

async fn handle_openai_realtime_event<S>(
    val: &Value,
    bridge: &Arc<dyn OmniSessionBridge>,
    ws_tx: &mut S,
    last_user_transcript: &mut String,
) where
    S: SinkExt<Message> + Unpin,
{
    let ev_type = val.get("type").and_then(Value::as_str).unwrap_or("");
    match ev_type {
        "session.created" | "session.updated" => {
            let sid = val
                .pointer("/session/id")
                .and_then(Value::as_str)
                .unwrap_or("openai-realtime")
                .to_owned();
            bridge
                .on_control_event(OmniControlEvent::SessionReady { session_id: sid })
                .await;
        }
        "input_audio_buffer.speech_started" => {
            bridge
                .on_control_event(OmniControlEvent::SpeechStarted {
                    audio_start_ms: val.get("audio_start_ms").and_then(Value::as_u64),
                })
                .await;
        }
        "input_audio_buffer.speech_stopped" => {
            bridge
                .on_control_event(OmniControlEvent::SpeechStopped {
                    audio_end_ms: val.get("audio_end_ms").and_then(Value::as_u64),
                })
                .await;
        }
        "conversation.item.input_audio_transcription.completed" => {
            if let Some(tr) = val.get("transcript").and_then(Value::as_str) {
                let clean = tr.trim();
                if !clean.is_empty() {
                    *last_user_transcript = clean.to_owned();
                    bridge.on_hud_stash_label(clean.to_owned()).await;
                    bridge
                        .on_control_event(OmniControlEvent::UserTranscriptCompleted {
                            transcript: clean.to_owned(),
                            item_id: val
                                .get("item_id")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned(),
                        })
                        .await;
                }
            }
        }
        "response.output_audio.delta" | "response.audio.delta" => {
            if let Some(b64) = val.get("delta").and_then(Value::as_str) {
                if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(b64) {
                    let pcm = pcm_le_bytes_to_i16(&bytes);
                    if !pcm.is_empty() {
                        bridge.on_tts_pcm24k_mono(pcm).await;
                    }
                }
            }
        }
        "response.output_audio_transcript.done" | "response.audio_transcript.done" => {
            if let Some(tr) = val.get("transcript").and_then(Value::as_str) {
                if !tr.trim().is_empty() {
                    bridge
                        .on_control_event(OmniControlEvent::AssistantTranscriptDone {
                            transcript: tr.trim().to_owned(),
                        })
                        .await;
                }
            }
        }
        "response.output_item.done" => {
            let item = val.get("item");
            if item.and_then(|i| i.get("type")).and_then(Value::as_str) == Some("function_call") {
                let name = item
                    .and_then(|i| i.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let call_id = item
                    .and_then(|i| i.get("call_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("call_oai")
                    .to_owned();
                let args_str = item
                    .and_then(|i| i.get("arguments"))
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                dispatch_tool_call(name, &call_id, args_str, last_user_transcript, bridge).await;
                let output_msg = json!({
                    "type": "conversation.item.create",
                    "item": {
                        "type": "function_call_output",
                        "call_id": call_id,
                        "output": "{\"status\":\"dispatched\"}"
                    }
                });
                let _ = ws_tx.send(Message::Text(output_msg.to_string().into())).await;
            }
        }
        "response.done" => {
            bridge.on_control_event(OmniControlEvent::ResponseDone).await;
            bridge
                .on_control_event(OmniControlEvent::UtteranceSettled)
                .await;
        }
        "error" => {
            let msg = val
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("OpenAI Realtime error");
            warn!(error = %msg, "OpenAI Realtime server error event");
            bridge
                .on_control_event(OmniControlEvent::Warning {
                    message: msg.to_owned(),
                })
                .await;
        }
        _ => {
            debug!(event_type = ev_type, "unhandled OpenAI Realtime event");
        }
    }
}

/// Google Gemini Live (`BidiGenerateContent`) WebSocket actor.
pub(crate) async fn run_gemini_live_actor(
    config: OmniClientConfig,
    bridge: Arc<dyn OmniSessionBridge>,
    mut cmd_rx: mpsc::UnboundedReceiver<ActorCommand>,
    audio_chunks_sent: Arc<AtomicU64>,
) {
    let mut ws_stream_opt: Option<WsPair> = None;
    let mut last_image_sent: Option<Instant> = None;
    let mut last_user_transcript = String::new();

    loop {
        if let Some((ref mut ws_tx, ref mut ws_rx)) = ws_stream_opt {
            tokio::select! {
                maybe_cmd = cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else { break; };
                    match cmd {
                        ActorCommand::Shutdown => break,
                        ActorCommand::EnsureConnected => {}
                        ActorCommand::PushAudio16k(samples, _) => {
                            let b64 = base64::engine::general_purpose::STANDARD
                                .encode(pcm_i16_to_le_bytes(&samples));
                            let msg = json!({
                                "realtimeInput": {
                                    "audio": {
                                        "mimeType": "audio/pcm;rate=16000",
                                        "data": b64
                                    }
                                }
                            });
                            if ws_tx.send(Message::Text(msg.to_string().into())).await.is_err() {
                                ws_stream_opt = None;
                            } else {
                                audio_chunks_sent.fetch_add(1, Ordering::Release);
                            }
                        }
                        ActorCommand::PushScreenJpeg { jpeg, force_interval } => {
                            let due = force_interval
                                || last_image_sent
                                    .map(|t| t.elapsed() >= config.image_interval)
                                    .unwrap_or(true);
                            if due && !jpeg.is_empty() {
                                last_image_sent = Some(Instant::now());
                                let b64 = base64::engine::general_purpose::STANDARD.encode(&jpeg);
                                let msg = json!({
                                    "realtimeInput": {
                                        "video": {
                                            "mimeType": "image/jpeg",
                                            "data": b64
                                        }
                                    }
                                });
                                if ws_tx.send(Message::Text(msg.to_string().into())).await.is_err() {
                                    ws_stream_opt = None;
                                }
                            }
                        }
                        ActorCommand::CancelResponse => {}
                        ActorCommand::ResetTaskUtteranceContext => {
                            last_user_transcript.clear();
                        }
                        ActorCommand::AnnounceSystemUpdate(text) => {
                            let msg = json!({
                                "clientContent": {
                                    "turns": [{
                                        "role": "user",
                                        "parts": [{ "text": text }]
                                    }],
                                    "turnComplete": true
                                }
                            });
                            let _ = ws_tx.send(Message::Text(msg.to_string().into())).await;
                        }
                    }
                }
                maybe_ws = ws_rx.next() => {
                    match maybe_ws {
                        Some(Ok(Message::Text(txt))) => {
                            if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                                handle_gemini_live_event(
                                    &val,
                                    &bridge,
                                    ws_tx,
                                    &mut last_user_transcript,
                                ).await;
                            }
                        }
                        Some(Ok(Message::Binary(bin))) => {
                            if let Ok(val) = serde_json::from_slice::<Value>(&bin) {
                                handle_gemini_live_event(
                                    &val,
                                    &bridge,
                                    ws_tx,
                                    &mut last_user_transcript,
                                ).await;
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws_tx.send(Message::Pong(p)).await;
                        }
                        Some(Ok(Message::Close(_))) | None => {
                            info!("Gemini Live WebSocket closed");
                            ws_stream_opt = None;
                        }
                        Some(Err(err)) => {
                            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "Gemini Live WebSocket read error");
                            ws_stream_opt = None;
                        }
                        _ => {}
                    }
                }
            }
        } else {
            let Some(cmd) = cmd_rx.recv().await else {
                break;
            };
            match cmd {
                ActorCommand::Shutdown => break,
                ActorCommand::EnsureConnected
                | ActorCommand::PushAudio16k(..)
                | ActorCommand::AnnounceSystemUpdate(_) => {
                    let initial_announce = match cmd {
                        ActorCommand::AnnounceSystemUpdate(t) => Some(t),
                        _ => None,
                    };
                    match connect_gemini_live(&config).await {
                        Ok((mut tx, rx)) => {
                            let setup =
                                build_gemini_live_setup_payload(&config.model, &config.voice);
                            if tx.send(Message::Text(setup.to_string().into())).await.is_ok() {
                                if let Some(t) = initial_announce {
                                    let msg = json!({
                                        "clientContent": {
                                            "turns": [{
                                                "role": "user",
                                                "parts": [{ "text": t }]
                                            }],
                                            "turnComplete": true
                                        }
                                    });
                                    let _ = tx.send(Message::Text(msg.to_string().into())).await;
                                }
                                ws_stream_opt = Some((tx, rx));
                            }
                        }
                        Err(err) => {
                            let scrubbed = redact_secrets(&err.to_string(), config.api_key.expose());
                            warn!(error = %scrubbed, "failed connecting Gemini Live WS");
                            bridge
                                .on_control_event(OmniControlEvent::Warning {
                                    message: format!("Gemini Live connection failed: {scrubbed}"),
                                })
                                .await;
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

async fn connect_gemini_live(
    config: &OmniClientConfig,
) -> anyhow::Result<(
    futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
)> {
    let mut req = config.ws_url.as_str().into_client_request()?;
    if !config.api_key.is_empty() {
        req.headers_mut()
            .insert("x-goog-api-key", HeaderValue::from_str(config.api_key.expose())?);
    }
    let (ws, _) = tokio_tungstenite::connect_async(req).await?;
    info!(model = %config.model, "connected to Gemini Live Bidi WebSocket");
    Ok(ws.split())
}

async fn handle_gemini_live_event<S>(
    val: &Value,
    bridge: &Arc<dyn OmniSessionBridge>,
    ws_tx: &mut S,
    last_user_transcript: &mut String,
) where
    S: SinkExt<Message> + Unpin,
{
    if val.get("setupComplete").is_some() {
        bridge
            .on_control_event(OmniControlEvent::SessionReady {
                session_id: "gemini-live".to_owned(),
            })
            .await;
    }

    if let Some(sc) = val.get("serverContent") {
        if sc.get("interrupted").and_then(Value::as_bool) == Some(true) {
            bridge
                .on_control_event(OmniControlEvent::SpeechStarted {
                    audio_start_ms: None,
                })
                .await;
        }
        if let Some(tr) = sc.pointer("/inputTranscription/text").and_then(Value::as_str) {
            let clean = tr.trim();
            if !clean.is_empty() {
                if !last_user_transcript.is_empty() {
                    last_user_transcript.push(' ');
                }
                last_user_transcript.push_str(clean);
                bridge.on_hud_stash_label(last_user_transcript.clone()).await;
            }
        }
        if let Some(parts) = sc.pointer("/modelTurn/parts").and_then(Value::as_array) {
            for part in parts {
                if let Some(inline) = part.get("inlineData") {
                    let mime = inline
                        .get("mimeType")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if mime.starts_with("audio/pcm") {
                        if let Some(b64) = inline.get("data").and_then(Value::as_str) {
                            if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(b64)
                            {
                                let pcm = pcm_le_bytes_to_i16(&bytes);
                                if !pcm.is_empty() {
                                    bridge.on_tts_pcm24k_mono(pcm).await;
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some(tr) = sc.pointer("/outputTranscription/text").and_then(Value::as_str) {
            if !tr.trim().is_empty() {
                bridge
                    .on_control_event(OmniControlEvent::AssistantTranscriptDone {
                        transcript: tr.trim().to_owned(),
                    })
                    .await;
            }
        }
        if sc.get("turnComplete").and_then(Value::as_bool) == Some(true) {
            bridge.on_control_event(OmniControlEvent::ResponseDone).await;
            bridge
                .on_control_event(OmniControlEvent::UtteranceSettled)
                .await;
        }
    }

    if let Some(calls) = val.pointer("/toolCall/functionCalls").and_then(Value::as_array) {
        let mut responses = Vec::with_capacity(calls.len());
        for fc in calls {
            let id = fc
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("call_gem")
                .to_owned();
            let name = fc.get("name").and_then(Value::as_str).unwrap_or("");
            let args_str = fc
                .get("args")
                .map(|a| a.to_string())
                .unwrap_or_else(|| "{}".to_owned());
            dispatch_tool_call(name, &id, &args_str, last_user_transcript, bridge).await;
            responses.push(json!({
                "id": id,
                "name": name,
                "response": { "result": "dispatched" }
            }));
        }
        if !responses.is_empty() {
            let reply = json!({
                "toolResponse": {
                    "functionResponses": responses
                }
            });
            let _ = ws_tx.send(Message::Text(reply.to_string().into())).await;
        }
    }
}

async fn dispatch_tool_call(
    name: &str,
    call_id: &str,
    args_json: &str,
    last_user_transcript: &str,
    bridge: &Arc<dyn OmniSessionBridge>,
) {
    match name {
        "ui_task_control" => {
            if let Ok(args) = serde_json::from_str::<UiTaskControlArgs>(args_json) {
                bridge
                    .on_control_event(OmniControlEvent::UiTaskControl(UiTaskControlCall {
                        call_id: call_id.to_owned(),
                        args,
                        authoritative_transcript: last_user_transcript.to_owned(),
                        early_from_delta: false,
                        speech_stopped_to_tool_ms: None,
                        fc_first_delta_ms: None,
                        fc_early_dispatch_ms: None,
                        fc_done_ms: None,
                        delta_lead_ms: None,
                    }))
                    .await;
            }
        }
        "screen_note_control" => {
            if let Ok(args) = serde_json::from_str::<ScreenNoteControlArgs>(args_json) {
                bridge
                    .on_control_event(OmniControlEvent::ScreenNoteControl(ScreenNoteControlCall {
                        call_id: call_id.to_owned(),
                        args,
                        authoritative_transcript: last_user_transcript.to_owned(),
                    }))
                    .await;
            }
        }
        _ => {}
    }
}

/// No-op actor for typed-only providers (`VoiceProtocol::None`): drains commands silently
/// without opening any WebSocket connection.
pub(crate) async fn run_noop_voice_actor(mut cmd_rx: mpsc::UnboundedReceiver<ActorCommand>) {
    while let Some(cmd) = cmd_rx.recv().await {
        if matches!(cmd, ActorCommand::Shutdown) {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resamples_16k_to_24k_with_exact_3_to_2_ratio() {
        let input: Vec<i16> = (0..320).map(|i| (i * 50) as i16).collect();
        let output = resample_pcm16k_to_24k_mono(&input);
        assert_eq!(output.len(), 480);
        assert_eq!(output[0], 0);
    }

    #[test]
    fn builds_valid_openai_and_gemini_live_setup_payloads() {
        let oai = build_openai_realtime_session_update("alloy");
        assert_eq!(oai["type"], "session.update");
        assert_eq!(oai["session"]["type"], "realtime");
        assert_eq!(oai["session"]["audio"]["output"]["voice"], "alloy");

        let gem = build_gemini_live_setup_payload("gemini-2.5-flash-native-audio-preview", "Puck");
        assert_eq!(
            gem["setup"]["model"],
            "models/gemini-2.5-flash-native-audio-preview"
        );
        assert_eq!(
            gem["setup"]["generationConfig"]["responseModalities"][0],
            "AUDIO"
        );
    }
}
