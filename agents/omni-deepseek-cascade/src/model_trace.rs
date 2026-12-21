//! Thin adapter connecting `omni-deepseek-cascade` to `sky-bridge-server-kit`'s model-agnostic
//! `SessionTracer` (`session_meta.json`, `cua_turns.jsonl`, `voice_events.jsonl`, `cua_frames.mp4`,
//! `voice_frames.mp4`, `voice_mic.m4a`, `voice_tts.m4a`).

use crate::config::{loggable_url, AgentServerConfig};
use crate::cua_client::{CuaFrameInput, DeepSeekTurnTelemetry};
use serde_json::Value;
use sky_bridge_protocol::BootstrapSessionOffer;
use sky_bridge_server_kit::{
    CuaTurnTraceRecord as KitCuaTurnTraceRecord, SessionTracer, SessionTracerConfig,
    TraceFrameInput, TraceTurnTelemetry,
};
use std::path::Path;
use tracing::warn;

pub use sky_bridge_server_kit::{parse_jpeg_dimensions, resolve_ffmpeg_bin};

/// Metadata for one DeepSeek-V4.1 CUA HTTP/SSE turn persisted via `sky-bridge-server-kit::SessionTracer`.
#[derive(Clone, Debug)]
pub struct CuaTurnTraceRecord {
    pub unix_ms: u64,
    pub task_id: u64,
    pub turn_index: usize,
    pub subgoal: String,
    pub is_verification: bool,
    pub endpoint_url: String,
    pub frame: CuaFrameInput,
    pub current_data_url: String,
    pub request_body: Value,
    pub status: String,
    pub raw_response_content: String,
    pub telemetry: Option<DeepSeekTurnTelemetry>,
    pub client_execution_outcome: String,
    pub peer_errors: Vec<String>,
}

/// Thin per-session tracer wrapper delegating all storage, redaction, MP4/AAC compression,
/// and pruning to `sky_bridge_server_kit::SessionTracer`.
#[derive(Clone)]
pub struct SessionModelTracer {
    inner: SessionTracer,
}

impl SessionModelTracer {
    pub fn spawn_if_enabled(
        config: &AgentServerConfig,
        session_id: &str,
        offer: &BootstrapSessionOffer,
    ) -> Option<Self> {
        let trace_root = config.trace_dir.as_ref()?;
        match Self::spawn(
            trace_root,
            config.trace_max_sessions,
            config.dashscope_api_key.expose().to_owned(),
            session_id,
            &config.omni_model,
            &config.omni_voice,
            &config.cua_model,
            offer,
        ) {
            Ok(tracer) => Some(tracer),
            Err(err) => {
                warn!(
                    session_id = %session_id,
                    trace_root = %trace_root.display(),
                    %err,
                    "failed initializing local model request tracer; continuing session without disk trace"
                );
                None
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        trace_root: &Path,
        max_sessions: usize,
        api_key_for_redaction: String,
        session_id: &str,
        omni_model: &str,
        omni_voice: &str,
        cua_model: &str,
        offer: &BootstrapSessionOffer,
    ) -> std::io::Result<Self> {
        let secrets = if api_key_for_redaction.is_empty() {
            Vec::new()
        } else {
            vec![api_key_for_redaction]
        };
        let inner = SessionTracer::spawn(
            SessionTracerConfig {
                trace_root: trace_root.to_path_buf(),
                max_sessions,
                secrets_to_redact: secrets,
                session_id: session_id.to_owned(),
                source: "agent_server".to_owned(),
                agent_name: "omni-deepseek-cascade".to_owned(),
                voice_model: omni_model.to_owned(),
                voice_name: omni_voice.to_owned(),
                cua_model: cua_model.to_owned(),
            },
            offer,
        )?;
        Ok(Self { inner })
    }

    pub fn session_dir(&self) -> &Path {
        self.inner.session_dir()
    }

    pub fn record_cua_turn(&self, rec: CuaTurnTraceRecord) {
        self.inner.record_cua_turn(KitCuaTurnTraceRecord {
            unix_ms: rec.unix_ms,
            task_id: rec.task_id,
            turn_index: rec.turn_index,
            subgoal: rec.subgoal,
            is_verification: rec.is_verification,
            endpoint_url: loggable_url(&rec.endpoint_url),
            frame: TraceFrameInput {
                width: rec.frame.width,
                height: rec.frame.height,
                capture_ntp_ms: Some(rec.frame.capture_ntp_ms),
                jpeg_bytes: rec.frame.jpeg_bytes,
            },
            current_data_url: rec.current_data_url,
            request_body: rec.request_body,
            status: rec.status,
            raw_response_content: rec.raw_response_content,
            telemetry: rec.telemetry.map(|t| TraceTurnTelemetry {
                turn_index: t.turn_index,
                width: t.width,
                height: t.height,
                capture_ntp_ms: t.capture_ntp_ms,
                ttft_ms: t.ttft_ms,
                first_line_ms: t.first_line_ms,
                total_ms: t.total_ms,
                prompt_tokens: u64::from(t.prompt_tokens),
                completion_tokens: u64::from(t.completion_tokens),
                cached_tokens: u64::from(t.cached_tokens),
                image_tokens: u64::from(t.image_tokens),
                reasoning_tokens: u64::from(t.reasoning_tokens),
                chunk_count: t.chunk_count,
            }),
            client_execution_outcome: rec.client_execution_outcome,
            peer_errors: rec.peer_errors,
        });
    }

    pub fn record_omni_outbound_json(&self, payload: Value) {
        self.inner.record_voice_outbound_json(payload);
    }

    pub fn record_omni_outbound_image(&self, event_id: Option<String>, jpeg_bytes: Vec<u8>) {
        self.inner.record_voice_outbound_image(event_id, jpeg_bytes);
    }

    pub fn record_omni_outbound_mic_pcm16k(&self, pcm_s16le: Vec<u8>) {
        self.inner.record_voice_outbound_mic_pcm16k(pcm_s16le);
    }

    pub fn record_omni_inbound_json(&self, payload: Value) {
        self.inner.record_voice_inbound_json(payload);
    }

    pub fn record_omni_inbound_tts_pcm24k(&self, pcm_s16le: Vec<u8>) {
        self.inner.record_voice_inbound_tts_pcm24k(pcm_s16le);
    }

    pub async fn flush_and_close(&self) {
        self.inner.flush_and_close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cua_client::CuaConversationHistory;
    use crate::omni_client::unix_now_ms;
    use serde_json::json;
    use sky_bridge_protocol::DecodedVideoFrame;
    use std::fs;
    use std::time::Instant;

    fn make_test_jpeg(w: u32, h: u32, r: u8, g: u8, b: u8, ntp_ms: i64) -> CuaFrameInput {
        let mut rgb24 = Vec::with_capacity((w * h * 3) as usize);
        for _ in 0..(w * h) {
            rgb24.push(r);
            rgb24.push(g);
            rgb24.push(b);
        }
        let vf = DecodedVideoFrame {
            width: w,
            height: h,
            rgb24,
            capture_ntp_ms: ntp_ms,
            ntp_q32_32: 0,
            source_capture_time_us: 0,
            display_time_us: 0,
            view_id: 0,
            cursor_present: false,
            cursor_x: 0,
            cursor_y: 0,
            rtp_timestamp: 0,
            frame_seq: 1,
            received_at: Instant::now(),
        };
        let jpeg_bytes = vf.encode_jpeg(85).expect("encode test jpeg");
        CuaFrameInput {
            width: w,
            height: h,
            capture_ntp_ms: ntp_ms,
            jpeg_bytes,
        }
    }

    #[tokio::test]
    async fn persists_cua_and_voice_requests_as_standard_v2_compact_mp4() {
        let temp_root = std::env::temp_dir().join(format!(
            "skydive_model_trace_test_{}",
            uuid::Uuid::new_v4()
        ));
        let offer = BootstrapSessionOffer {
            context: "Screen 640x360. Bearer sk-secret-should-be-redacted".to_owned(),
            reasoning_effort: "medium".to_owned(),
            symbolic_hotkeys: Some(vec!["space_left".to_owned(), "space_right".to_owned()]),
            ..BootstrapSessionOffer::default()
        };

        let tracer = SessionModelTracer::spawn(
            &temp_root,
            5,
            "sk-secret-should-be-redacted".to_owned(),
            "sess_unit_trace",
            "qwen3.8-omni-flash-realtime",
            "Tina",
            "deepseek-v4.1-flash-1214",
            &offer,
        )
        .expect("spawn tracer");

        let mut history = CuaConversationHistory::new("打开 Chrome", None, Vec::new(), 2);
        history.set_enabled_symbolic_hotkeys(offer.enabled_symbolic_hotkeys());

        let f1 = make_test_jpeg(640, 360, 40, 90, 180, 100_001);
        assert_eq!(parse_jpeg_dimensions(&f1.jpeg_bytes), Some((640, 360)));
        let (p1, u1, m1) = history.build_messages(&f1);
        tracer.record_cua_turn(CuaTurnTraceRecord {
            unix_ms: unix_now_ms(),
            task_id: 1,
            turn_index: 1,
            subgoal: "打开 Chrome".to_owned(),
            is_verification: false,
            endpoint_url: "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions"
                .to_owned(),
            frame: f1.clone(),
            current_data_url: u1.clone(),
            request_body: json!({
                "model": "deepseek-v4.1-flash-1214",
                "messages": m1,
                "stream": true
            }),
            status: "completed".to_owned(),
            raw_response_content: "move320,340\nclick left\n".to_owned(),
            telemetry: None,
            client_execution_outcome: "completed (2/2 succeeded)".to_owned(),
            peer_errors: Vec::new(),
        });
        history.record_completed_turn(&f1, p1, u1, "move320,340\nclick left".into(), "completed");

        let f2 = make_test_jpeg(640, 360, 200, 120, 60, 100_450);
        let (_p2, u2, m2) = history.build_messages(&f2);
        tracer.record_cua_turn(CuaTurnTraceRecord {
            unix_ms: unix_now_ms(),
            task_id: 1,
            turn_index: 2,
            subgoal: "打开 Chrome".to_owned(),
            is_verification: true,
            endpoint_url: "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions"
                .to_owned(),
            frame: f2,
            current_data_url: u2,
            request_body: json!({
                "model": "deepseek-v4.1-flash-1214",
                "messages": m2,
                "stream": true
            }),
            status: "completed".to_owned(),
            raw_response_content: "finish\n".to_owned(),
            telemetry: None,
            client_execution_outcome: "subgoal verified".to_owned(),
            peer_errors: Vec::new(),
        });

        tracer.record_omni_outbound_json(json!({
            "type": "session.update",
            "note": "Authorization: Bearer sk-secret-should-be-redacted"
        }));
        tracer.record_omni_outbound_mic_pcm16k(vec![0u8; 640 * 5]);
        tracer.record_omni_outbound_image(Some("evt_img_1".into()), f1.jpeg_bytes.clone());
        tracer.record_omni_inbound_tts_pcm24k(vec![0u8; 960 * 5]);
        tracer.record_omni_inbound_json(json!({ "type": "response.done" }));

        tracer.flush_and_close().await;

        let cua_jsonl = fs::read_to_string(tracer.session_dir().join("cua_turns.jsonl")).unwrap();
        assert!(!cua_jsonl.contains("data:image/jpeg;base64,"));
        assert!(!cua_jsonl.contains("sk-secret-should-be-redacted"));
        let lines: Vec<Value> = cua_jsonl
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        let turn2_str = serde_json::to_string(&lines[1]["request_body"]).unwrap();
        assert!(turn2_str.contains("frame=0"));
        assert!(turn2_str.contains("frame=1"));

        let voice_jsonl =
            fs::read_to_string(tracer.session_dir().join("voice_events.jsonl")).unwrap();
        assert!(!voice_jsonl.contains("sk-secret-should-be-redacted"));
        assert!(voice_jsonl.contains("voice_frames."));

        let _ = fs::remove_dir_all(&temp_root);
    }
}
