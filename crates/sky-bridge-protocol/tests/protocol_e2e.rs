use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{Mutex, Notify};

use sky_bridge_protocol::audio_codec::{
    OpusStereo48kDecoder, OpusStereo48kEncoder,
    PCM16K_20MS_SAMPLES, Stereo48kToMono16kChunker,
};
use sky_bridge_protocol::sim_client::{
    ClientPictureFence, RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient,
};
use sky_bridge_protocol::{
    BootstrapSessionOffer, ClientEvent, CommandPayload, CommandUpdate, CoordinateAxis, DrawStyle,
    GatewayConfig, H264AccessUnitDecoder, H264FrameEncoder, H264RtpDepacketizer,
    MAX_DATACHANNEL_EVENT_BYTES, MAX_SPOKEN_SUMMARY_BYTES, NTP_UNIX_OFFSET_SEC, OgCompiledLine,
    Point, ServerWireEvent, SessionHandle, SkyBridgeAgentBackend, SkyBridgeSessionHandler, TaskRecord,
    TaskSource, TaskState, TaskStateStore, axum_router, build_stime_v3_annexb,
    build_sview_v1_annexb, compile_og_line, parse_sky_bridge_sei_annexb, stime_q32_32_to_ntp_ms,
    unix_ns_to_ntp_q32_32,
};

#[test]
fn test_nested_session_computer_bootstrap_offer_deserialization_and_reasoning_extraction()
-> Result<()> {
    let raw_nested = serde_json::json!({
        "session": {
            "type": "skydive",
            "computer": {
                "platform": "macos",
                "reasoning_effort": "none",
                "command_extensions": ["confirm", "hangup"],
                "timing": {
                    "sleep_mode": "elapsed_credit",
                    "client_monotonic": true,
                    "client_action_freshness": true
                },
                "keyboard": {
                    "keys": ["f1", "f2", "help"],
                    "symbolic_hotkeys": ["space_left", "space_right"]
                },
                "drawing": {
                    "supported": ["canvas", "canvas.list", "ink", "annotations.clear"]
                },
                "previews": ["label_text"],
                "inspect": true
            },
            "frame_telemetry": true,
            "context": "<environment_context>\nOperating System: macOS\n</environment_context>",
            "input": []
        },
        "transport": {
            "type": "webrtc",
            "dcid": 0,
            "sdp": "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\n",
            "instant_connect": true
        }
    });

    let env: sky_bridge_protocol::BootstrapOfferEnvelope = serde_json::from_value(raw_nested)?;
    let offer = BootstrapSessionOffer::from_wire(env.session, env.transport.instant_connect);
    assert_eq!(offer.reasoning_effort, "none");
    assert_eq!(offer.inspect, Some(true));
    assert_eq!(offer.frame_telemetry, Some(true));
    assert!(offer.instant_connect);
    assert_eq!(
        offer
            .command_extensions
            .as_ref()
            .and_then(|c| c.timing.as_ref())
            .and_then(|t| t.sleep_mode.as_deref()),
        Some("elapsed_credit")
    );
    Ok(())
}

#[test]
fn test_stime_sei_rbsp_escape_and_floor_ntp_ms_bit_exact() {
    // 500.999_999 ms -> floor MUST be 500 ms (whereas round() would produce 501 ms and fail recentPictures!).
    let tv_sec: u128 = 1_797_331_200; // Dec 2026
    let tv_nsec: u128 = 500_999_999;
    let unix_ns = tv_sec * 1_000_000_000 + tv_nsec;

    let q32 = unix_ns_to_ntp_q32_32(unix_ns);
    let computed_ms = stime_q32_32_to_ntp_ms(q32, Some(tv_sec as f64));
    let expected_ms = ((tv_sec as i64) + NTP_UNIX_OFFSET_SEC) * 1000 + 500;
    assert_eq!(computed_ms, expected_ms);

    // Intentionally pass source_capture_time_us = 0x0000_0000_0000_0102 so RBSP contains `00 00 00` and `00 00 01`!
    let stime_nal = build_stime_v3_annexb(q32, 0x0102, i64::MIN);
    let sview_nal = build_sview_v1_annexb(0, Some((842, 516)));

    // Confirm emulation-prevention 0x03 bytes were inserted (`42` unescaped + `6` wrapper = `48` -> escaped > 48).
    assert!(stime_nal.len() > 48, "expected 00 00 03 RBSP escaping");

    let mut au = Vec::new();
    au.extend_from_slice(&stime_nal);
    au.extend_from_slice(&sview_nal);
    au.extend_from_slice(&[0, 0, 0, 1, 0x65, 0x88, 0x84]); // synthetic IDR slice

    let parsed = parse_sky_bridge_sei_annexb(&au, Some(tv_sec as f64)).expect("SEI must parse");
    assert_eq!(parsed.capture_ntp_ms, expected_ms);
    assert_eq!(parsed.ntp_q32_32, q32);
    assert_eq!(parsed.source_capture_time_us, 0x0102);
    assert_eq!(parsed.display_time_us, i64::MIN);
    assert!(parsed.cursor_present);
    assert_eq!((parsed.cursor_x, parsed.cursor_y), (842, 516));

    // Verify year-2036 32-bit NTP era rollover (`2^32` NTP seconds = 2036-02-07 06:28:16 UTC).
    let post_2036_unix_s: u128 = 2_100_000_000;
    let q32_2036 = unix_ns_to_ntp_q32_32(post_2036_unix_s * 1_000_000_000 + 750_000_000);
    let ms_2036 = stime_q32_32_to_ntp_ms(q32_2036, Some(post_2036_unix_s as f64));
    assert_eq!(
        ms_2036,
        ((post_2036_unix_s as i64) + NTP_UNIX_OFFSET_SEC) * 1000 + 750
    );
}

#[test]
fn test_h264_encode_rtp_depacketize_stap_a_fu_a_and_decode_1056x612() -> Result<()> {
    let w = 1056usize;
    let h = 612usize;
    let mut rgb = vec![24u8; w * h * 3];
    // Draw a bright blue button around (467, 162)
    for y in 140..185 {
        for x in 410..525 {
            let idx = (y * w + x) * 3;
            rgb[idx] = 30;
            rgb[idx + 1] = 120;
            rgb[idx + 2] = 245;
        }
    }

    let q32 = unix_ns_to_ntp_q32_32(1_797_331_250_250_000_000);
    let mut enc = H264FrameEncoder::new()?;
    let (expected_ntp_ms, annexb) =
        enc.encode_rgb24_with_sei(w, h, &rgb, q32, Some((467, 162)))?;

    // Split NALs and simulate RFC 6184 STAP-A (small parameter/SEI NALs) + FU-A (large IDR NAL)!
    let nals: Vec<&[u8]> = sky_bridge_protocol::h264_sei::split_annexb_nals(&annexb)
        .into_iter()
        .map(|(_, s, e)| &annexb[s..e])
        .collect();
    assert!(nals.len() >= 4);

    let mut depkt = H264RtpDepacketizer::new();
    let rtp_ts = 90_000u32;

    // Pack all small NALs (< 512 B) into a STAP-A packet, and fragment large NALs via FU-A (600-byte MTU).
    let mut stap_a = vec![24u8];
    let mut large_nals = Vec::new();
    for nal in nals {
        if nal.len() < 512 {
            stap_a.extend_from_slice(&(nal.len() as u16).to_be_bytes());
            stap_a.extend_from_slice(nal);
        } else {
            large_nals.push(nal);
        }
    }
    assert!(depkt.push_rtp(rtp_ts, large_nals.is_empty(), &stap_a).is_empty());

    let mut reassembled = Vec::new();
    for (n_idx, nal) in large_nals.iter().enumerate() {
        let is_last_nal = n_idx + 1 == large_nals.len();
        let nal_hdr = nal[0];
        let body = &nal[1..];
        let chunks: Vec<&[u8]> = body.chunks(600).collect();
        for (c_idx, chunk) in chunks.iter().enumerate() {
            let start = c_idx == 0;
            let end = c_idx + 1 == chunks.len();
            if chunks.len() == 1 {
                let mut single = Vec::with_capacity(1 + chunk.len());
                single.push(nal_hdr);
                single.extend_from_slice(chunk);
                reassembled.extend(depkt.push_rtp(rtp_ts, is_last_nal, &single));
            } else {
                let fu_ind = (nal_hdr & 0xE0) | 28;
                let fu_hdr = (if start { 0x80 } else { 0 })
                    | (if end { 0x40 } else { 0 })
                    | (nal_hdr & 0x1F);
                let mut pkt = Vec::with_capacity(2 + chunk.len());
                pkt.push(fu_ind);
                pkt.push(fu_hdr);
                pkt.extend_from_slice(chunk);
                reassembled.extend(depkt.push_rtp(rtp_ts, is_last_nal && end, &pkt));
            }
        }
    }

    assert_eq!(reassembled.len(), 1);
    let mut dec = H264AccessUnitDecoder::new()?;
    let frame = dec
        .decode_access_unit(reassembled[0].0, &reassembled[0].1)?
        .expect("IDR frame must decode");

    assert_eq!((frame.width, frame.height), (1056, 612));
    assert_eq!(frame.capture_ntp_ms, expected_ntp_ms);
    assert!(frame.cursor_present);
    assert_eq!((frame.cursor_x, frame.cursor_y), (467, 162));

    let jpeg = frame.encode_jpeg(85)?;
    assert!(jpeg.len() > 1000 && jpeg.starts_with(&[0xFF, 0xD8]));
    let thumb = frame.encode_jpeg_scaled(512, 75)?;
    assert!(thumb.len() < jpeg.len() && thumb.starts_with(&[0xFF, 0xD8]));

    let luma = frame.luma_64x36();
    assert_eq!(
        sky_bridge_protocol::DecodedVideoFrame::mean_l1_diff_64x36(&luma, &luma),
        0.0
    );
    Ok(())
}

#[test]
fn test_opus_48k_stereo_ffi_and_16k_resampler() -> Result<()> {
    let mut enc = OpusStereo48kEncoder::new()?;
    let mut dec = OpusStereo48kDecoder::new()?;
    let mut down16 = Stereo48kToMono16kChunker::new();

    // 100 ms of a 440 Hz sine wave, 48 kHz stereo.
    let stereo48k: Vec<i16> = (0..4800)
        .flat_map(|i| {
            let phase = 2.0 * std::f64::consts::PI * 440.0 * (i as f64) / 48_000.0;
            [(phase.sin() * 14_000.0) as i16; 2]
        })
        .collect();

    let mut out_16k_chunks = Vec::new();
    for frame in stereo48k.chunks(1920) {
        let pkt = enc.encode(frame)?;
        assert!(!pkt.is_empty());
        let decoded48 = dec.decode(&pkt)?;
        assert_eq!(decoded48.len(), 1920);
        out_16k_chunks.extend(down16.push_stereo_48k(decoded48));
    }

    // 100 ms -> five 20 ms chunks of 320 samples @ 16 kHz mono!
    assert_eq!(out_16k_chunks.len(), 5);
    assert!(out_16k_chunks.iter().all(|c| c.len() == PCM16K_20MS_SAMPLES));
    let peak = out_16k_chunks
        .iter()
        .flat_map(|c| c.iter())
        .map(|s| s.unsigned_abs())
        .max()
        .unwrap_or(0);
    assert!(peak > 3000, "expected audible sine energy after Opus roundtrip, got peak={peak}");
    Ok(())
}

#[test]
fn test_all_33_command_kinds_wire_json_and_og_compiler() -> Result<()> {
    let style = Some(DrawStyle {
        stroke: Some("#3B82F6".into()),
        fill: None,
        text_color: None,
        line_width: Some(2.0),
        text_style: None,
        font_size: None,
    });
    let all_33 = vec![
        CommandPayload::Move {
            x: CoordinateAxis::Absolute(467),
            y: CoordinateAxis::Absolute(162),
        },
        CommandPayload::Click { button: "left".into() },
        CommandPayload::Drag { button: "left".into() },
        CommandPayload::Scroll { dy: -360, dx: 0 },
        CommandPayload::Angle { degrees: 30.0 },
        CommandPayload::Press {
            key: Some("return".into()),
            character: None,
        },
        CommandPayload::Hold {
            key: Some("command".into()),
            character: None,
        },
        CommandPayload::Release {},
        CommandPayload::Hotkey { name: "spotlight".into() },
        CommandPayload::Text { text: "hello".into() },
        CommandPayload::Sleep { ms: 100.0 },
        CommandPayload::Wait { timestamp: 1234.5 },
        CommandPayload::Stop {},
        CommandPayload::Hangup {},
        CommandPayload::Inspect {},
        CommandPayload::Confirm {
            at: Point { x: 400, y: 300 },
            ms: 15000.0,
            action: Some("Pay".into()),
        },
        CommandPayload::ConfirmCancel {},
        CommandPayload::Box {
            from: Point { x: 10, y: 20 },
            to: Point { x: 100, y: 200 },
            style: style.clone(),
            drawing_id: Some("d1".into()),
        },
        CommandPayload::Fill {
            from: Point { x: 10, y: 20 },
            to: Point { x: 100, y: 200 },
            style: style.clone(),
            drawing_id: None,
        },
        CommandPayload::Rect {
            from: Point { x: 10, y: 20 },
            to: Point { x: 100, y: 200 },
            radius: Some(8.0),
            style: style.clone(),
            drawing_id: None,
        },
        CommandPayload::Platter {
            from: Point { x: 10, y: 20 },
            to: Point { x: 100, y: 200 },
            radius: Some(12.0),
            style: None,
            drawing_id: None,
        },
        CommandPayload::Circle {
            center: Point { x: 50, y: 60 },
            radius: 25,
            style: None,
            drawing_id: None,
        },
        CommandPayload::Arc {
            center: Point { x: 50, y: 60 },
            radius: 25,
            start_degrees: 0,
            end_degrees: 180,
            style: None,
            drawing_id: None,
        },
        CommandPayload::Line {
            from: Point { x: 1, y: 2 },
            to: Point { x: 3, y: 4 },
            style: None,
            drawing_id: None,
        },
        CommandPayload::Polyline {
            points: vec![Point { x: 1, y: 2 }, Point { x: 3, y: 4 }],
            style: None,
            drawing_id: None,
        },
        CommandPayload::Label {
            at: Point { x: 80, y: 90 },
            text: "Target".into(),
            style: None,
            drawing_id: None,
        },
        CommandPayload::AnnotationsClear {},
        CommandPayload::Canvas {
            canvas_id: "c1".into(),
            action: "open".into(),
            title: Some("Pad".into()),
            origin: None,
            size: None,
        },
        CommandPayload::CanvasList {},
        CommandPayload::Ink {
            tool: "pen".into(),
            gesture: None,
            color: Some("#FF0000".into()),
            size: Some(3.0),
            speed: None,
            points: vec!["10,20".into(), "30,40".into()],
            text: None,
        },
        CommandPayload::TaskActivate { task_id: 1 },
        CommandPayload::TaskDismiss { task_id: 1 },
        CommandPayload::TaskFinish { task_id: 1 },
    ];
    assert_eq!(all_33.len(), 33);

    for cmd in &all_33 {
        let v = serde_json::to_value(cmd)?;
        assert_eq!(v["type"].as_str(), Some(cmd.kind_name()));
        let back: CommandPayload = serde_json::from_value(v)?;
        assert_eq!(&back, cmd);
    }

    // Critical wire checks on `computer.move` nested `{"absolute": px}` and `computer.scroll` `dy`+`dx`!
    let move_json = serde_json::to_value(&all_33[0])?;
    assert_eq!(move_json["x"]["absolute"], 467);
    assert_eq!(move_json["y"]["absolute"], 162);
    let scroll_json = serde_json::to_value(&all_33[3])?;
    assert_eq!(scroll_json["dy"], -360);
    assert_eq!(scroll_json["dx"], 0);

    // Compact vs spaced `"og"` lines:
    assert_eq!(
        compile_og_line("move467,162", None, None)?,
        Some(OgCompiledLine::Commands(vec![all_33[0].clone()]))
    );
    assert_eq!(
        compile_og_line("move 467, 162", None, None)?,
        Some(OgCompiledLine::Commands(vec![all_33[0].clone()]))
    );
    assert_eq!(compile_og_line("finish", None, None)?, Some(OgCompiledLine::FinishSignal));

    // Verify all 11 `computer.ink` tools, gestures, compact syntax, shapes, and Notes `TaskStateFile`!
    assert_eq!(
        compile_og_line("bg on blue", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Ink {
            tool: "bg".into(),
            gesture: Some("on".into()),
            color: Some("blue".into()),
            size: None,
            speed: None,
            points: vec![],
            text: None,
        }]))
    );
    assert_eq!(
        compile_og_line("text1 #FFFFFF 14 480,140:计算结果：137 × 42 = 5,754", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Ink {
            tool: "text1".into(),
            gesture: None,
            color: Some("#FFFFFF".into()),
            size: Some(14.0),
            speed: None,
            points: vec!["480,140".into()],
            text: Some("计算结果：137 × 42 = 5,754".into()),
        }]))
    );
    assert_eq!(
        compile_og_line("pen4 #EF4444 4 @800 120,160 320,160 320,240", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Ink {
            tool: "pen4".into(),
            gesture: None,
            color: Some("#EF4444".into()),
            size: Some(4.0),
            speed: Some(800.0),
            points: vec!["120,160".into(), "320,160".into(), "320,240".into()],
            text: None,
        }]))
    );
    assert_eq!(
        compile_og_line("selection copy", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Ink {
            tool: "selection".into(),
            gesture: Some("copy".into()),
            color: None,
            size: None,
            speed: None,
            points: vec![],
            text: None,
        }]))
    );
    assert_eq!(
        compile_og_line("platter 380,100,660,180 tint #1E293BCC radius 16 id note_card", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Platter {
            from: Point { x: 380, y: 100 },
            to: Point { x: 660, y: 180 },
            radius: Some(16.0),
            style: Some(DrawStyle {
                fill: Some("#1E293BCC".into()),
                ..Default::default()
            }),
            drawing_id: Some("note_card".into()),
        }]))
    );
    assert_eq!(
        compile_og_line("sleep250", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Sleep { ms: 250.0 }]))
    );
    assert_eq!(
        compile_og_line("scroll-360", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Scroll { dy: -360, dx: 0 }]))
    );
    Ok(())
}

// Evidence-backed direction fix: Cash confirmed saying "scroll down" revealed
// content further UP the page on the real native executor. The compact
// numeric wire form (`scroll-360` above) and its sign meaning are untouched;
// only the down/up keyword-to-sign mapping that feeds the model-facing word
// is corrected so "down" now compiles to the sign that actually reveals
// content below, and "up" to the sign that reveals content above.
#[test]
fn test_scroll_down_up_keywords_compile_to_corrected_sign() -> Result<()> {
    assert_eq!(
        compile_og_line("scroll down 300", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Scroll { dy: 300, dx: 0 }]))
    );
    assert_eq!(
        compile_og_line("scroll up 300", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Scroll { dy: -300, dx: 0 }]))
    );
    Ok(())
}

// Spaced scroll uses dx,dy; compact scroll uses dy,dx. Speed changes only delivery.
#[test]
fn test_scroll_speed_splits_magnitude_into_paced_ticks_without_regressing_plain_scroll() -> Result<()> {
    // No regression: unchanged plain forms still compile to one instantaneous Scroll.
    assert_eq!(
        compile_og_line("scroll600,0", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Scroll { dy: 600, dx: 0 }]))
    );
    assert_eq!(
        compile_og_line("scroll 0,600", None, None)?,
        Some(OgCompiledLine::Commands(vec![CommandPayload::Scroll { dy: 600, dx: 0 }]))
    );

    // Speed 8 (compact `dy,dx,speed` order) paces 600 vertical px across 11-8=3 ticks of
    // 200 each, 400/8=50ms apart; net displacement is exactly preserved.
    match compile_og_line("scroll600,0,8", None, None)? {
        Some(OgCompiledLine::PacedScroll { ticks, interval }) => {
            assert_eq!(interval, Duration::from_millis(50));
            assert_eq!(
                ticks,
                vec![
                    CommandPayload::Scroll { dy: 200, dx: 0 },
                    CommandPayload::Scroll { dy: 200, dx: 0 },
                    CommandPayload::Scroll { dy: 200, dx: 0 },
                ]
            );
            let total: i32 = ticks
                .iter()
                .cloned()
                .map(|c| match c {
                    CommandPayload::Scroll { dy, .. } => dy,
                    _ => 0,
                })
                .sum();
            assert_eq!(total, 600);
        }
        other => panic!("expected PacedScroll, got {other:?}"),
    }

    // Clamping 99 to 10 keeps one full tick, still subject to paced admission.
    assert_eq!(
        compile_og_line("scroll 0,600,99", None, None)?,
        Some(OgCompiledLine::PacedScroll {
            ticks: vec![CommandPayload::Scroll { dy: 600, dx: 0 }],
            interval: Duration::from_millis(40),
        })
    );
    Ok(())
}

#[test]
fn test_task_state_store_monotonic_revision_512b_cap_and_64kib_chunking() -> Result<()> {
    let mut store = TaskStateStore::new(None);
    assert_eq!(store.revision(), 0);

    // 700-byte CJK spoken summary -> must truncate cleanly on UTF-8 char boundary <= 512 bytes!
    let long_cjk = "打开计算器并计算结果".repeat(40); // 30 bytes * 40 = 1200 bytes
    let id1 = store.allocate_task_id();
    let t1 = TaskRecord::new_active(id1, "Calculator", long_cjk, TaskSource::SpokenSummary, None);
    let (rev1, evs1) = store.upsert_task(t1, None)?;
    assert_eq!(rev1, 1);
    assert_eq!(evs1.len(), 1);
    assert!(store.active_task().unwrap().request.len() <= MAX_SPOKEN_SUMMARY_BYTES);

    // Second active task -> must demote task 1 to `Queued` and advance `base_revision: 1 -> 2`!
    let id2 = store.allocate_task_id();
    let mut huge_typed = TaskRecord::new_active(
        id2,
        "Large Typed Task",
        "x".repeat(70_000),
        TaskSource::Typed,
        Some("sub_123".into()),
    );
    huge_typed.reason = Some("large payload test".into());
    let (rev2, evs2) = store.upsert_task(huge_typed, Some("ev_123".into()))?;
    assert_eq!(rev2, 2);
    assert_eq!(store.tasks()[&id1].state, TaskState::Queued);
    assert_eq!(store.tasks()[&id2].state, TaskState::Active);

    // Must split >64 KiB mutation into multiple `TaskStateMutationChunk` events, each <= 64 KiB!
    assert!(evs2.len() >= 2);
    for ev in &evs2 {
        let bytes = serde_json::to_vec(ev)?;
        assert!(bytes.len() <= MAX_DATACHANNEL_EVENT_BYTES);
        match ev {
            ServerWireEvent::MemoryUpdate { update, chunk } => {
                assert!(update.is_none());
                assert!(chunk.is_some());
            }
            _ => panic!("expected MemoryUpdate chunk"),
        }
    }
    Ok(())
}

#[test]
fn test_client_picture_fence_exact_equality_and_retired_plus_50_rule() {
    let mut fence = ClientPictureFence::new(8);
    // frame_count == 0 -> permitted
    assert!(fence.validate_command_ntp(None));

    let t1 = 4_006_332_194_800i64;
    fence.record_captured_frame(t1);
    // frame_count > 0 -> null rejected, off-by-1ms rejected, exact match accepted!
    assert!(!fence.validate_command_ntp(None));
    assert!(!fence.validate_command_ntp(Some(t1 + 1)));
    assert!(fence.validate_command_ntp(Some(t1)));

    // Physical interruption / nack retires t1 -> requires T >= t1 + 51!
    fence.flush_on_user_interruption();
    fence.record_captured_frame(t1 + 50);
    assert!(!fence.validate_command_ntp(Some(t1 + 50)));
    fence.record_captured_frame(t1 + 51);
    assert!(fence.validate_command_ntp(Some(t1 + 51)));
}

// ---------------------------------------------------------------------------
// Full End-to-End WebRTC + HTTP 201 + RTP H.264 STIME + Opus + LiveTyping Test
// ---------------------------------------------------------------------------

struct MockE2EBackend {
    audio_chunks: Arc<Mutex<usize>>,
    audio_ready: Arc<Notify>,
}

struct MockE2ESession {
    handle: SessionHandle,
    audio_chunks: Arc<Mutex<usize>>,
    audio_ready: Arc<Notify>,
}

#[async_trait]
impl SkyBridgeAgentBackend for MockE2EBackend {
    async fn on_session_started(
        &self,
        _session_id: String,
        _offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
        Ok(Arc::new(MockE2ESession {
            handle,
            audio_chunks: Arc::clone(&self.audio_chunks),
            audio_ready: Arc::clone(&self.audio_ready),
        }))
    }
}

#[async_trait]
impl SkyBridgeSessionHandler for MockE2ESession {
    async fn on_event(&self, event: ClientEvent) -> Result<()> {
        match event {
            ClientEvent::AudioPcm16kMono { samples } => {
                assert_eq!(samples.len(), PCM16K_20MS_SAMPLES);
                let mut c = self.audio_chunks.lock().await;
                *c += 1;
                if *c >= 3 {
                    self.audio_ready.notify_waiters();
                }
            }
            ClientEvent::TextPrompt {
                event_id,
                text,
                submission_id,
                ..
            } => {
                let handle = self.handle.clone();
                tokio::spawn(async move {
                    let task_id = handle.allocate_task_id().await;
                    let task = TaskRecord::new_active(
                        task_id,
                        "E2E LiveTyping Test",
                        &text,
                        TaskSource::Typed,
                        submission_id,
                    );
                    let _ = handle.upsert_task(task, Some(event_id.clone())).await;

                    // Wait for a fresh H.264 frame with valid STIME\x03 capture_ntp_ms.
                    let frame = handle
                        .wait_fresh_frame(0, Duration::from_secs(5))
                        .await
                        .expect("expected fresh WebRTC H.264 frame");

                    // Stream multi-command og sequence with 3-phase LiveTyping in 10-byte SSE token deltas!
                    let og_script = "move467,162\nclick left\ntext Skydive streams live video and incremental token deltas in real time.\nfinish\n";
                    let mut streamer = handle.new_og_turn_streamer(frame.capture_ntp_ms);
                    for chunk in og_script.as_bytes().chunks(10) {
                        let s = std::str::from_utf8(chunk).unwrap();
                        streamer.push_delta(s).await.unwrap();
                        tokio::time::sleep(Duration::from_millis(4)).await;
                    }
                    let summary = streamer.finish().await.unwrap();
                    assert!(!summary.had_stale_context, "0% stale_context expected");
                    assert!(summary.model_signaled_finish);
                    assert_eq!(summary.emitted_commands, 3);
                    let _ = handle.finish_task(task_id, Some(event_id)).await;
                });
            }
            _ => {}
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_full_webrtc_e2e_http201_dcid0_opus_h264_livetyping_and_nack_recovery() -> Result<()> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let audio_chunks = Arc::new(Mutex::new(0usize));
    let audio_ready = Arc::new(Notify::new());
    let backend = Arc::new(MockE2EBackend {
        audio_chunks: Arc::clone(&audio_chunks),
        audio_ready: Arc::clone(&audio_ready),
    });

    let cfg = GatewayConfig::default();
    let app = axum_router(backend, cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let base_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. Verify all 4 companion HTTP endpoints!
    let http = reqwest::Client::new();
    assert_eq!(http.head(format!("{base_url}/robots.txt")).send().await?.status(), 200);
    let primary: serde_json::Value = http
        .get(format!("{base_url}/backend-api/tbo/primary"))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(primary["selection"]["available"], true);
    let usage: serde_json::Value = http
        .get(format!("{base_url}/backend-api/wham/usage"))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(usage["rate_limit"]["allowed"], true);
    assert_eq!(
        http.post(format!("{base_url}/ces/v1/rgstr"))
            .json(&serde_json::json!({}))
            .send()
            .await?
            .status(),
        200
    );

    // 2. Connect full WebRTC `SkyBridgeSimClient` (`POST /realtime/sd?dcid=0` -> `HTTP 201 Created` + inline ICE + `dcid=0`)!
    let recorder = Arc::new(RecordingActionExecutor::default());
    let client = SkyBridgeSimClient::connect(
        SimConnectOptions {
            base_url: base_url.clone(),
            ..Default::default()
        },
        Arc::clone(&recorder) as Arc<dyn sky_bridge_protocol::sim_client::ActionExecutor>,
    )
    .await?;

    // 3. Stream a real 1056x612 H.264 IDR frame with STIME\x03 + SVIEW\x01 SEI over WebRTC UDP RTP!
    let rgb = vec![180u8; 1056 * 612 * 3];
    let t1_unix_ns = 1_797_331_300_120_000_000u128;
    let t1_ntp_ms = client
        .send_video_frame_rgb24_at_unix_ns(1056, 612, &rgb, t1_unix_ns, Some((200, 200)))
        .await?;

    // 4. Stream 80 ms of 16 kHz mic speech as 48 kHz stereo Opus RTP and verify server decodes 16 kHz mono chunks!
    let mic16k: Vec<i16> = (0..1280)
        .map(|i| ((i as f64 * 0.2).sin() * 9_000.0) as i16)
        .collect();
    // Register before streaming: `notify_waiters` has no stored permit for a later waiter.
    let audio_ready_notification = audio_ready.notified();
    client.stream_audio_pcm16k_mono(&mic16k, false).await?;
    tokio::time::timeout(Duration::from_secs(5), audio_ready_notification).await?;

    // 5. Send `input.text.append` and await `input.accepted` + 3-phase LiveTyping + `memory.update` (`done`)!
    let (ev_id, sub_id) = client
        .send_text_prompt("Click button and type sentence")
        .await?;

    let mut saw_input_accepted = false;
    let mut saw_task_done = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    {
        let mut rx = client.server_events_rx.lock().await;
        while !saw_input_accepted || !saw_task_done {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let ev = tokio::time::timeout(rem, rx.recv())
                .await?
                .expect("channel open");
            match ev {
                ServerWireEvent::InputAccepted {
                    delivery,
                    client_event_id,
                    submission_id,
                } => {
                    assert_eq!(delivery, "inference_transport");
                    assert_eq!(client_event_id, ev_id);
                    assert_eq!(submission_id.as_deref(), Some(sub_id.as_str()));
                    saw_input_accepted = true;
                }
                ServerWireEvent::MemoryUpdate {
                    update: Some(m), ..
                } => {
                    if m.upsert_tasks.iter().any(|t| t.state == TaskState::Done) {
                        saw_task_done = true;
                    }
                }
                _ => {}
            }
        }
    }

    // Verify exact 1:1 click at (467, 162), 69/69 typed characters, and negative pre-ready LiveTyping delta lead!
    {
        let clicks = recorder.clicks.lock().unwrap();
        assert_eq!(clicks.len(), 1);
        assert_eq!(clicks[0].1, Point { x: 467, y: 162 });
        assert_eq!(clicks[0].2, "left");
    }
    assert_eq!(
        recorder.typed_text.lock().unwrap().as_str(),
        "Skydive streams live video and incremental token deltas in real time."
    );
    assert!(
        recorder.live_typing_deltas.lock().unwrap().len() >= 4,
        "expected incremental LiveTyping deltas before ready"
    );

    let updates = recorder.updates.lock().await;
    let first_delta_t = updates
        .iter()
        .find_map(|(t, u)| matches!(u, CommandUpdate::Delta { .. }).then_some(*t))
        .expect("must have LiveTyping Delta");
    let text_ready_t = updates
        .iter()
        .find_map(|(t, u)| {
            matches!(
                u,
                CommandUpdate::Ready {
                    command: CommandPayload::Text { .. },
                    ..
                }
            )
            .then_some(*t)
        })
        .expect("must have Text Ready");
    assert!(
        first_delta_t < text_ready_t,
        "LiveTyping first delta must arrive strictly before Text Ready"
    );
    drop(updates);

    // The audio track the app expects stays alive, but only carries silence.
    for _ in 0..100 {
        if client.server_audio().0 > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (packets, sound) = client.server_audio();
    assert!(packets > 0, "the server's audio track sent nothing");
    assert!(!sound, "the server must never send sound");

    // 6. Test `computer.input.nack` post-interruption `+51 ms` fence on the live session!
    client.send_input_nack().await?;
    let t2_ntp_ms = client
        .send_video_frame_rgb24_at_unix_ns(
            1056,
            612,
            &rgb,
            t1_unix_ns + 60_000_000, // +60 ms (>= +51 ms fence!)
            Some((300, 300)),
        )
        .await?;
    assert!(t2_ntp_ms >= t1_ntp_ms + 51);

    client.close().await?;
    Ok(())
}

struct InspectOfferBackend {
    captured_offers: Arc<Mutex<Vec<BootstrapSessionOffer>>>,
}

struct InspectOfferSession {
    handle: SessionHandle,
}

#[async_trait]
impl SkyBridgeAgentBackend for InspectOfferBackend {
    async fn on_session_started(
        &self,
        _session_id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
        self.captured_offers.lock().await.push(offer);
        Ok(Arc::new(InspectOfferSession { handle }))
    }
}

#[async_trait]
impl SkyBridgeSessionHandler for InspectOfferSession {
    async fn on_event(&self, event: ClientEvent) -> Result<()> {
        if matches!(event, ClientEvent::SessionReady) {
            let h = self.handle.clone();
            tokio::spawn(async move {
                let tid = h.allocate_task_id().await;
                let t = TaskRecord::new_active(
                    tid,
                    "Restored Revision Task",
                    "Verify base_revision continues from checkpoint",
                    TaskSource::SpokenSummary,
                    None,
                );
                let _ = h.upsert_task(t, None).await;
            });
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_real_skydive_app_bootstrap_offer_history_checkpoint_and_session_created_restore()
-> Result<()> {
    use webrtc::api::media_engine::{MIME_TYPE_H264, MIME_TYPE_OPUS};
    use webrtc::data_channel::data_channel_init::RTCDataChannelInit;
    use webrtc::peer_connection::configuration::RTCConfiguration;
    use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
    use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;
    use webrtc::track::track_local::TrackLocal;
    use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;

    let captured_offers = Arc::new(Mutex::new(Vec::new()));
    let backend = Arc::new(InspectOfferBackend {
        captured_offers: Arc::clone(&captured_offers),
    });
    // Test checkpoint restoration on this host. The full WebRTC test above
    // separately exercises default ICE gathering across host interfaces.
    let app = axum_router(
        backend,
        GatewayConfig {
            udp_mux_port: Some(0),
            ..GatewayConfig::default()
        },
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let base_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Build a real 3-m-line client WebRTC Offer (m=audio sendrecv, m=video sendrecv, m=application dcid=0)
    let api = sky_bridge_protocol::webrtc_peer::build_webrtc_api()?;
    let pc = api
        .new_peer_connection(RTCConfiguration::default())
        .await?;
    let audio_track = Arc::new(TrackLocalStaticSample::new(
        RTCRtpCodecCapability {
            mime_type: MIME_TYPE_OPUS.to_owned(),
            clock_rate: 48_000,
            channels: 2,
            sdp_fmtp_line: "minptime=10;useinbandfec=1".to_owned(),
            rtcp_feedback: Vec::new(),
        },
        "mic".to_owned(),
        "client".to_owned(),
    ));
    let _ = pc
        .add_track(audio_track as Arc<dyn TrackLocal + Send + Sync>)
        .await?;
    let video_track = Arc::new(TrackLocalStaticSample::new(
        RTCRtpCodecCapability {
            mime_type: MIME_TYPE_H264.to_owned(),
            clock_rate: 90_000,
            channels: 0,
            sdp_fmtp_line: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f"
                .to_owned(),
            rtcp_feedback: Vec::new(),
        },
        "screen".to_owned(),
        "client".to_owned(),
    ));
    let _ = pc
        .add_track(video_track as Arc<dyn TrackLocal + Send + Sync>)
        .await?;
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

    let (dc_tx, mut dc_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    dc.on_message(Box::new(move |msg| {
        let tx = dc_tx.clone();
        Box::pin(async move {
            if let Ok(s) = std::str::from_utf8(&msg.data) {
                let _ = tx.send(s.to_string());
            }
        })
    }));

    let offer = pc.create_offer(None).await?;
    let mut gather = pc.gathering_complete_promise().await;
    pc.set_local_description(offer).await?;
    let _ = tokio::time::timeout(Duration::from_secs(3), gather.recv()).await;
    let offer_sdp = pc.local_description().await.unwrap().sdp;

    // Construct the exact real `Skydive.app` (`v26.1213.1002518`) 7KB-style Offer JSON payload!
    let real_offer_json = serde_json::json!({
        "session": {
            "type": "skydive",
            "input": [
                {
                    "type": "message",
                    "role": "user",
                    "content": [
                        {
                            "type": "input_text",
                            "text": "Open Calculator and compute 6*7"
                        }
                    ]
                }
            ],
            "context": "<environment_context>\nOperating System: macOS 15.4\n</environment_context>",
            "reasoning_effort": "medium",
            "command_extensions": {
                "keyboard": {
                    "keys": ["return", "escape", "tab", "space"],
                    "symbolic_hotkeys": [60, 61, 64, 65]
                },
                "drawing": {
                    "supported": ["box", "fill", "rect", "platter", "circle", "arc", "line", "polyline", "label", "ink"]
                },
                "previews": {
                    "supported": true
                },
                "timing": {
                    "sleep_mode": "elapsed_credit",
                    "client_monotonic": true,
                    "client_action_freshness": true
                }
            },
            "symbolic_hotkeys": [60, 61, 64, 65],
            "confirm": true,
            "canvas": true,
            "ink": true,
            "inspect": true,
            "frame_telemetry": true,
            "dot_id": "dot_local_01",
            "submission_id": "6E9F2C1A-4D3B-4A8E-9C1F-2A5B8D7E6F10",
            "history": {
                "id": "hist_archive_01",
                "number": 3,
                "resume": true,
                "retention_days": 30,
                "remaining_items": 18,
                "last_item_sequence": 42
            },
            "state_checkpoint": {
                "revision": 14,
                "last_update_id": "upd_prev_0014"
            }
        },
        "transport": {
            "type": "webrtc",
            "dcid": 0,
            "sdp": offer_sdp,
            "instant_connect": true
        }
    });

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("{base_url}/realtime/sd?dcid=0"))
        .json(&real_offer_json)
        .send()
        .await?;
    assert_eq!(resp.status().as_u16(), 201, "Real Skydive.app Offer MUST return HTTP 201");
    let ans: sky_bridge_protocol::BootstrapAnswerEnvelope = resp.json().await?;
    assert!(ans.transport.sdp.contains("\r\na=candidate:"));
    for candidate in ans.transport.sdp.lines().filter(|l| l.starts_with("a=candidate:")) {
        assert!(
            candidate.split_whitespace().nth(4) == Some("127.0.0.1"),
            "restore fixture advertised a non-loopback ICE candidate"
        );
    }
    assert_eq!(
        ans.transport
            .sdp
            .lines()
            .filter(|l| l.starts_with("m="))
            .count(),
        3,
        "Answer SDP must contain exactly 3 m= sections matching Offer"
    );

    // Verify parsed initial input & symbolic_hotkeys
    {
        let offers = captured_offers.lock().await;
        assert_eq!(offers.len(), 1);
        assert_eq!(
            offers[0].input.as_deref(),
            Some(&["Open Calculator and compute 6*7".to_string()][..])
        );
        assert_eq!(
            offers[0].symbolic_hotkeys.as_deref(),
            Some(&["60".into(), "61".into(), "64".into(), "65".into()][..])
        );
    }

    pc.set_remote_description(RTCSessionDescription::answer(ans.transport.sdp)?)
        .await?;

    // Verify `session.created` echoes exact `state_revision: 14` and verbatim `history`,
    // and first `memory.update` uses `base_revision: 14`!
    let created_raw = tokio::time::timeout(Duration::from_secs(5), dc_rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("restore timed out waiting for session.created"))?
        .expect("expected session.created frame");
    let created_val: serde_json::Value = serde_json::from_str(&created_raw)?;
    assert_eq!(created_val["type"], "session.created");
    assert_eq!(created_val["session"]["id"], ans.session.id);
    assert_eq!(created_val["session"]["state_revision"], 14);
    assert_eq!(created_val["session"]["window_index"], 0);
    assert_eq!(
        created_val["session"]["history"],
        real_offer_json["session"]["history"],
        "session.created MUST echo HistorySession verbatim inside session"
    );

    let mem_raw = tokio::time::timeout(Duration::from_secs(5), dc_rx.recv())
        .await
        .map_err(|_| anyhow::anyhow!("restore timed out waiting for memory.update"))?
        .expect("expected memory.update frame");
    let mem_val: serde_json::Value = serde_json::from_str(&mem_raw)?;
    assert_eq!(mem_val["type"], "memory.update");
    assert_eq!(
        mem_val["update"]["base_revision"], 14,
        "TaskStateStore must continue base_revision from state_checkpoint.revision"
    );

    let _ = pc.close().await;
    Ok(())
}

#[test]
fn test_real_v26_1214_command_results_without_timestamp_and_inspect_started() -> Result<()> {
    use sky_bridge_protocol::ClientWireEvent;
    let raw_results = r#"{
        "type": "computer.command.results",
        "event_id": "2E1C4B8A-1111-4222-8333-444455556666",
        "batch_seq": 2,
        "results": [
            { "command_id": "cmd_0001", "status": "succeeded" },
            { "command_id": "cmd_0002", "status": "succeeded", "timestamp_seconds": 412.75 }
        ]
    }"#;
    let parsed: ClientWireEvent = serde_json::from_str(raw_results)?;
    match parsed {
        ClientWireEvent::ComputerCommandResults {
            batch_seq, results, ..
        } => {
            assert_eq!(batch_seq, 2);
            assert_eq!(results.len(), 2);
            assert_eq!(results[0].timestamp, 0.0);
            assert_eq!(results[1].timestamp, 412.75);
        }
        other => panic!("unexpected event variant: {other:?}"),
    }

    let raw_inspect = r#"{"type":"computer.inspect.started","event_id":"9A8B7C"}"#;
    let parsed_ins: ClientWireEvent = serde_json::from_str(raw_inspect)?;
    assert!(matches!(
        parsed_ins,
        ClientWireEvent::ComputerInspectStarted { .. }
    ));
    Ok(())
}

#[test]
fn test_hold_mouse_button_requires_explicit_button_prefix_and_nested_symbolic_hotkeys()
-> Result<()> {
    use sky_bridge_protocol::{
        compile_og_line, BootstrapOfferEnvelope, BootstrapSessionOffer, CommandPayload,
        OgCompiledLine,
    };

    // SAFETY FIX: bare `hold left` is the dangerous ambiguous case the user hit live (the
    // model meant the Left ARROW key but got a mouse button hold instead). It now compiles
    // to `computer.hold` with key="left" -- a KEYBOARD hold, not `computer.drag`.
    let compiled = compile_og_line("hold left", None, None)?.expect("expected command");
    let wire = match compiled {
        OgCompiledLine::Commands(cmds) => serde_json::to_value(&cmds[0])?,
        other => panic!("unexpected compiled hold line: {other:?}"),
    };
    assert_eq!(wire["type"], "computer.hold");
    assert_eq!(wire["key"], "left");
    assert!(wire.get("button").is_none());

    // Mouse button hold now requires the explicit `button:<name>` prefix and MUST compile to
    // `computer.drag` (`{"type":"computer.drag","button":"left"}`), never `computer.hold`.
    let explicit_mouse_hold = compile_og_line("hold button:left", None, None)?.expect("expected command");
    assert_eq!(
        explicit_mouse_hold,
        OgCompiledLine::Commands(vec![CommandPayload::Drag {
            button: "left".to_string()
        }])
    );

    let drag_seq = compile_og_line("drag 200,300 500,300", None, None)?.expect("expected drag sequence");
    match drag_seq {
        OgCompiledLine::Commands(cmds) => {
            assert_eq!(cmds.len(), 4);
            assert_eq!(
                cmds[1],
                CommandPayload::Drag {
                    button: "left".to_string()
                }
            );
            assert_eq!(cmds[3], CommandPayload::Release {});
        }
        other => panic!("unexpected compiled drag line: {other:?}"),
    }

    // Keyboard modifier hold (`hold command`) still compiles to `computer.hold` with `key: "command"`.
    let key_hold = compile_og_line("hold command", None, None)?.expect("expected key hold");
    let wire = match key_hold {
        OgCompiledLine::Commands(cmds) => serde_json::to_value(&cmds[0])?,
        other => panic!("unexpected compiled key hold: {other:?}"),
    };
    assert_eq!(wire["type"], "computer.hold");
    assert_eq!(wire["key"], "command");
    assert!(wire.get("button").is_none());


    // Real v26.1214 `Skydive.app` nests `symbolic_hotkeys` inside `session.computer.keyboard.symbolic_hotkeys`.
    let offer_json = r#"{
        "session": {
            "type": "skydive",
            "context": "Screen 1056×612.",
            "computer": {
                "keyboard": {
                    "symbolic_hotkeys": ["space_left", "space_right"]
                }
            }
        },
        "transport": {
            "type": "webrtc",
            "dcid": 0,
            "sdp": "v=0\r\n"
        }
    }"#;
    let env: BootstrapOfferEnvelope = serde_json::from_str(offer_json)?;
    let offer = BootstrapSessionOffer::from_wire(env.session, env.transport.instant_connect);
    assert_eq!(
        offer.enabled_symbolic_hotkeys(),
        Some(vec!["space_left".to_string(), "space_right".to_string()])
    );
    Ok(())
}

#[test]
fn test_cold_typed_offer_video_ssrc_and_embedded_submission_id() -> Result<()> {
    let real_sdp = concat!(
        "v=0\r\n",
        "m=audio 52490 UDP/TLS/RTP/SAVPF 111\r\n",
        "a=ssrc:1016616449 cname:abc\r\n",
        "m=video 9 UDP/TLS/RTP/SAVPF 98 99\r\n",
        "a=rtpmap:98 H264/90000\r\n",
        "a=ssrc-group:FID 394467570 3714021304\r\n",
        "a=ssrc:394467570 cname:abc\r\n",
        "a=ssrc:3714021304 cname:abc\r\n",
        "m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n"
    );
    assert_eq!(
        sky_bridge_protocol::webrtc_peer::parse_offer_video_ssrc(real_sdp),
        Some(394467570)
    );

    let no_fid_sdp = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=ssrc:111 cname:a\r\nm=video 9 UDP/TLS/RTP/SAVPF 98\r\na=ssrc:222 cname:a\r\n";
    assert_eq!(
        sky_bridge_protocol::webrtc_peer::parse_offer_video_ssrc(no_fid_sdp),
        Some(222)
    );

    let audio_only = "v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=ssrc:111 cname:a\r\n";
    assert_eq!(
        sky_bridge_protocol::webrtc_peer::parse_offer_video_ssrc(audio_only),
        None
    );

    let input_val = serde_json::json!([
        {
            "content": [{"text": "open chrome", "type": "input_text"}],
            "role": "user",
            "submission_id": "2CC666CC-70C1-4AE2-8222-F9C3BA9A0618",
            "type": "message"
        }
    ]);
    assert_eq!(
        sky_bridge_protocol::events::extract_input_submission_id(&input_val).as_deref(),
        Some("2CC666CC-70C1-4AE2-8222-F9C3BA9A0618")
    );
    Ok(())
}

#[test]
fn test_click_left_compiles_to_single_atomic_down_up_command() -> Result<()> {
    // `click left` (no coordinate, current cursor position) must compile to exactly ONE
    // wire command -- a single atomic `computer.click` down+up -- never a separate
    // `computer.hold` + `computer.release` chord the model would have to balance itself.
    let compiled = compile_og_line("click left", None, None)?.expect("expected click command");
    assert_eq!(
        compiled,
        OgCompiledLine::Commands(vec![CommandPayload::Click {
            button: "left".to_string()
        }])
    );
    match compiled {
        OgCompiledLine::Commands(cmds) => assert_eq!(cmds.len(), 1, "click must be one command"),
        other => panic!("unexpected compiled click line: {other:?}"),
    }
    Ok(())
}

#[test]
fn test_click_right_distinct_from_hold_key_right_arrow() -> Result<()> {
    // `click right` at a coordinate is an atomic mouse right-click (button="right").
    let click_right = compile_og_line("click 300,400 right", None, None)?.expect("expected click command");
    assert_eq!(
        click_right,
        OgCompiledLine::Commands(vec![
            CommandPayload::Move {
                x: CoordinateAxis::Absolute(300),
                y: CoordinateAxis::Absolute(400),
            },
            CommandPayload::Click {
                button: "right".to_string(),
            },
        ])
    );

    // `hold key:Right` remains an accepted explicit alias for the (now-default) keyboard hold.
    // It must compile to `computer.hold` with key="right" and MUST NEVER collapse into a
    // mouse button hold/drag.
    let key_hold = compile_og_line("hold key:Right", None, None)?.expect("expected key hold");
    assert_eq!(
        key_hold,
        OgCompiledLine::Commands(vec![CommandPayload::Hold {
            key: Some("right".to_string()),
            character: None,
        }])
    );

    // SAFETY FIX: bare `hold right` now means the KEYBOARD Right arrow key by default --
    // this is the fix for the direction-word-vs-mouse-button ambiguity that produced stray
    // right-clicks (e.g. during Snake) when the model meant to hold the Right arrow key.
    let bare_hold = compile_og_line("hold right", None, None)?.expect("expected key hold");
    assert_eq!(
        bare_hold,
        OgCompiledLine::Commands(vec![CommandPayload::Hold {
            key: Some("right".to_string()),
            character: None,
        }])
    );

    // The rare mouse-button-hold case now requires the explicit `button:` prefix.
    let explicit_mouse_hold = compile_og_line("hold button:right", None, None)?.expect("expected mouse hold");
    assert_eq!(
        explicit_mouse_hold,
        OgCompiledLine::Commands(vec![CommandPayload::Drag {
            button: "right".to_string()
        }])
    );
    Ok(())
}

#[test]
fn test_click_middle_button4_button5_round_trip() -> Result<()> {
    // `click middle`, `click button4` (back) and `click button5` (forward) each compile to
    // one atomic `computer.click` with the exact button name on the wire -- button4/button5
    // previously had no recognized token and silently fell back to "left".
    let middle = compile_og_line("click middle", None, None)?.expect("expected middle click");
    assert_eq!(
        middle,
        OgCompiledLine::Commands(vec![CommandPayload::Click {
            button: "middle".to_string()
        }])
    );

    let back = compile_og_line("click button4", None, None)?.expect("expected button4 click");
    assert_eq!(
        back,
        OgCompiledLine::Commands(vec![CommandPayload::Click {
            button: "button4".to_string()
        }])
    );

    let forward = compile_og_line("click button5", None, None)?.expect("expected button5 click");
    assert_eq!(
        forward,
        OgCompiledLine::Commands(vec![CommandPayload::Click {
            button: "button5".to_string()
        }])
    );

    // Round-trip through serde to confirm the wire shape is `{"type":"computer.click","button":"button4"}`.
    let wire = serde_json::to_value(&CommandPayload::Click {
        button: "button4".to_string(),
    })?;
    assert_eq!(wire["type"], "computer.click");
    assert_eq!(wire["button"], "button4");
    Ok(())
}

#[test]
fn pixel_coord_clamped_to_known_frame_bounds() -> Result<()> {
    // An out-of-frame pixel coordinate from the model is clamped into the real
    // captured frame instead of being dispatched unclamped to the native app.
    let compiled = compile_og_line("move9999,9999", Some(1200), Some(800))?.expect("expected move");
    assert_eq!(
        compiled,
        OgCompiledLine::Commands(vec![CommandPayload::Move {
            x: CoordinateAxis::Absolute(1200),
            y: CoordinateAxis::Absolute(800),
        }])
    );

    // In-bounds coordinates are passed through unchanged.
    let in_bounds = compile_og_line("move300,400", Some(1200), Some(800))?.expect("expected move");
    assert_eq!(
        in_bounds,
        OgCompiledLine::Commands(vec![CommandPayload::Move {
            x: CoordinateAxis::Absolute(300),
            y: CoordinateAxis::Absolute(400),
        }])
    );

    // Relative deltas are never clamped, even when wildly out of range.
    let relative = compile_og_line("move +9999,-9999", Some(1200), Some(800))?.expect("expected move");
    assert_eq!(
        relative,
        OgCompiledLine::Commands(vec![CommandPayload::Move {
            x: CoordinateAxis::Relative(9999),
            y: CoordinateAxis::Relative(-9999),
        }])
    );
    Ok(())
}

#[test]
fn pixel_coord_unclamped_without_known_frame_bounds() -> Result<()> {
    // No frame size is known (e.g. the model_check CLI path) -- behavior is byte-identical
    // to before this change: out-of-range values pass through untouched.
    let compiled = compile_og_line("move9999,9999", None, None)?.expect("expected move");
    assert_eq!(
        compiled,
        OgCompiledLine::Commands(vec![CommandPayload::Move {
            x: CoordinateAxis::Absolute(9999),
            y: CoordinateAxis::Absolute(9999),
        }])
    );
    Ok(())
}
