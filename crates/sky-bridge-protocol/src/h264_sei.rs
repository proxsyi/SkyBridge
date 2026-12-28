use std::io::Cursor;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Result};
use image::codecs::jpeg::JpegEncoder;
use image::{ColorType, ImageReader, RgbImage};
use openh264::decoder::Decoder as OpenH264Decoder;
use openh264::encoder::{BitRate, Encoder as OpenH264Encoder, EncoderConfig, FrameRate};
use openh264::formats::{RgbSliceU8, YUVBuffer, YUVSource};
use openh264::OpenH264API;
use tokio::sync::watch;

/// Seconds between 1900-01-01 00:00:00 UTC (NTP epoch) and 1970-01-01 00:00:00 UTC (Unix epoch).
pub const NTP_UNIX_OFFSET_SEC: i64 = 2_208_988_800; // 0x83AA7E80

/// `768bb58b-6d65-473f-a68d-5354494d4503` (ASCII tail `"STIME\x03"`).
pub const STIME_V3_UUID: [u8; 16] = [
    0x76, 0x8b, 0xb5, 0x8b, 0x6d, 0x65, 0x47, 0x3f, 0xa6, 0x8d, 0x53, 0x54, 0x49, 0x4d, 0x45, 0x03,
];

/// `768bb58b-6d65-473f-a68d-535649455701` (ASCII tail `"SVIEW\x01"`).
pub const SVIEW_V1_UUID: [u8; 16] = [
    0x76, 0x8b, 0xb5, 0x8b, 0x6d, 0x65, 0x47, 0x3f, 0xa6, 0x8d, 0x53, 0x56, 0x49, 0x45, 0x57, 0x01,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkyBridgeSeiMetadata {
    /// Exact 1900-epoch floor NTP milliseconds for `input_video_capture_ntp_ms`.
    pub capture_ntp_ms: i64,
    pub ntp_q32_32: u64,
    pub source_capture_time_us: i64,
    pub display_time_us: i64,
    pub view_id: u8,
    pub cursor_present: bool,
    pub cursor_x: i32,
    pub cursor_y: i32,
}

/// Remove H.264 emulation-prevention `0x03` bytes after `0x00 0x00`.
pub fn rbsp_unescape(nal_body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(nal_body.len());
    let mut zeros = 0usize;
    for &b in nal_body {
        if zeros == 2 && b == 0x03 {
            zeros = 0;
            continue;
        }
        out.push(b);
        if b == 0x00 {
            zeros += 1;
        } else {
            zeros = 0;
        }
    }
    out
}

/// Insert H.264 emulation-prevention `0x03` bytes before `00 00 {00..03}`.
pub fn rbsp_escape(rbsp: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(rbsp.len() + 8);
    let mut zeros = 0usize;
    for &b in rbsp {
        if zeros == 2 && b <= 0x03 {
            out.push(0x03);
            zeros = 0;
        }
        out.push(b);
        if b == 0x00 {
            zeros += 1;
        } else {
            zeros = 0;
        }
    }
    out
}

/// Convert Unix epoch nanoseconds to RFC 5905 Q32.32 fixed-point NTP timestamp.
pub fn unix_ns_to_ntp_q32_32(unix_ns: u128) -> u64 {
    let unix_sec = (unix_ns / 1_000_000_000) as i64;
    let nsec = unix_ns % 1_000_000_000;
    let ntp_sec = ((unix_sec + NTP_UNIX_OFFSET_SEC) as u64) & 0xFFFF_FFFF;
    let ntp_frac = ((nsec << 32) / 1_000_000_000) as u64;
    (ntp_sec << 32) | (ntp_frac & 0xFFFF_FFFF)
}

pub fn current_ntp_q32_32() -> u64 {
    let ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    unix_ns_to_ntp_q32_32(ns)
}

/// Converts Q32.32 NTP to 1900-epoch floor milliseconds (`full_sec * 1000 + ((frac * 1000) >> 32)`).
pub fn stime_q32_32_to_ntp_ms(ntp_q32_32: u64, now_unix_s: Option<f64>) -> i64 {
    let now_s = now_unix_s.unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0)
    });
    let now_ntp_sec = (now_s + (NTP_UNIX_OFFSET_SEC as f64)) as i64;
    let era = now_ntp_sec >> 32;

    let sec_u32 = ((ntp_q32_32 >> 32) & 0xFFFF_FFFF) as i64;
    let frac_u32 = ntp_q32_32 & 0xFFFF_FFFF;

    let mut best_sec = (era << 32) | sec_u32;
    let mut best_dist = (best_sec - now_ntp_sec).abs();
    for delta in [-1i64, 1i64] {
        let cand_era = era + delta;
        if cand_era >= 0 {
            let cand = (cand_era << 32) | sec_u32;
            let dist = (cand - now_ntp_sec).abs();
            if dist < best_dist {
                best_dist = dist;
                best_sec = cand;
            }
        }
    }

    (best_sec * 1000) + (((frac_u32 * 1000) >> 32) as i64)
}

/// Build an Annex-B wrapped `STIME\x03` SEI NAL unit (`00 00 00 01 06 <escaped_rbsp> 80`).
pub fn build_stime_v3_annexb(
    ntp_q32_32: u64,
    source_capture_time_us: i64,
    display_time_us: i64,
) -> Vec<u8> {
    let mut rbsp = Vec::with_capacity(42);
    rbsp.push(0x05); // user_data_unregistered
    rbsp.push(0x28); // 40 bytes = 16 UUID + 24 body
    rbsp.extend_from_slice(&STIME_V3_UUID);
    rbsp.extend_from_slice(&ntp_q32_32.to_be_bytes());
    rbsp.extend_from_slice(&source_capture_time_us.to_be_bytes());
    rbsp.extend_from_slice(&display_time_us.to_be_bytes());

    wrap_sei_nal(&rbsp)
}

/// Build an Annex-B wrapped `SVIEW\x01` SEI NAL unit.
pub fn build_sview_v1_annexb(view_id: u8, cursor: Option<(i32, i32)>) -> Vec<u8> {
    let mut rbsp = Vec::with_capacity(28);
    rbsp.push(0x05);
    rbsp.push(0x1a); // 26 bytes = 16 UUID + 10 body
    rbsp.extend_from_slice(&SVIEW_V1_UUID);
    rbsp.push(view_id);
    if let Some((cx, cy)) = cursor {
        rbsp.push(1);
        rbsp.extend_from_slice(&cx.to_be_bytes());
        rbsp.extend_from_slice(&cy.to_be_bytes());
    } else {
        rbsp.extend_from_slice(&[0u8; 9]);
    }

    wrap_sei_nal(&rbsp)
}

fn wrap_sei_nal(rbsp_payload: &[u8]) -> Vec<u8> {
    let escaped = rbsp_escape(rbsp_payload);
    let mut out = Vec::with_capacity(6 + escaped.len());
    out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x06]);
    out.extend_from_slice(&escaped);
    out.push(0x80);
    out
}

/// Find `(start_code_offset, nal_header_offset, nal_end_offset)` for every NAL in an Annex-B buffer.
pub fn split_annexb_nals(annexb: &[u8]) -> Vec<(usize, usize, usize)> {
    let mut starts: Vec<(usize, usize)> = Vec::new();
    let n = annexb.len();
    let mut i = 0usize;
    while i + 3 < n {
        if annexb[i..i + 4] == [0, 0, 0, 1] {
            starts.push((i, i + 4));
            i += 4;
        } else if annexb[i..i + 3] == [0, 0, 1] {
            starts.push((i, i + 3));
            i += 3;
        } else {
            i += 1;
        }
    }
    if i + 3 == n && annexb[i..i + 3] == [0, 0, 1] {
        starts.push((i, i + 3));
    }

    let mut ranges = Vec::with_capacity(starts.len());
    for (idx, &(sc_start, payload_start)) in starts.iter().enumerate() {
        let end = if idx + 1 < starts.len() {
            starts[idx + 1].0
        } else {
            n
        };
        if payload_start < end {
            ranges.push((sc_start, payload_start, end));
        }
    }
    ranges
}

/// Extract `STIME\x03` and `SVIEW\x01` metadata from an Annex-B H.264 access unit.
pub fn parse_sky_bridge_sei_annexb(
    annexb: &[u8],
    now_unix_s: Option<f64>,
) -> Option<SkyBridgeSeiMetadata> {
    let mut capture_ntp_ms: Option<i64> = None;
    let mut ntp_q32_32 = 0u64;
    let mut src_us = 0i64;
    let mut disp_us = i64::MIN;
    let mut view_id = 0u8;
    let mut cursor_present = false;
    let mut cursor_x = 0i32;
    let mut cursor_y = 0i32;

    for (_, payload_start, payload_end) in split_annexb_nals(annexb) {
        let nal_header = annexb[payload_start];
        if (nal_header & 0x1F) != 6 {
            continue;
        }
        let rbsp = rbsp_unescape(&annexb[payload_start + 1..payload_end]);
        let mut p = 0usize;
        while p + 2 <= rbsp.len() && rbsp[p] != 0x80 {
            let mut ptype = 0usize;
            while p < rbsp.len() && rbsp[p] == 0xFF {
                ptype += 255;
                p += 1;
            }
            if p >= rbsp.len() {
                break;
            }
            ptype += rbsp[p] as usize;
            p += 1;

            let mut psize = 0usize;
            while p < rbsp.len() && rbsp[p] == 0xFF {
                psize += 255;
                p += 1;
            }
            if p >= rbsp.len() {
                break;
            }
            psize += rbsp[p] as usize;
            p += 1;

            if p + psize > rbsp.len() {
                break;
            }
            let sei = &rbsp[p..p + psize];
            p += psize;

            if ptype == 5 && psize == 40 && sei[..16] == STIME_V3_UUID {
                ntp_q32_32 = u64::from_be_bytes(sei[16..24].try_into().unwrap());
                src_us = i64::from_be_bytes(sei[24..32].try_into().unwrap());
                disp_us = i64::from_be_bytes(sei[32..40].try_into().unwrap());
                capture_ntp_ms = Some(stime_q32_32_to_ntp_ms(ntp_q32_32, now_unix_s));
            } else if ptype == 5 && psize == 26 && sei[..16] == SVIEW_V1_UUID {
                view_id = sei[16];
                cursor_present = sei[17] != 0;
                cursor_x = i32::from_be_bytes(sei[18..22].try_into().unwrap());
                cursor_y = i32::from_be_bytes(sei[22..26].try_into().unwrap());
            }
        }
    }

    capture_ntp_ms.map(|ms| SkyBridgeSeiMetadata {
        capture_ntp_ms: ms,
        ntp_q32_32,
        source_capture_time_us: src_us,
        display_time_us: disp_us,
        view_id,
        cursor_present,
        cursor_x,
        cursor_y,
    })
}

// ---------------------------------------------------------------------------
// RFC 6184 H.264 RTP Depacketizer (Single NAL, STAP-A, FU-A -> Annex-B AU)
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
pub struct H264RtpDepacketizer {
    current_timestamp: Option<u32>,
    access_unit: Vec<u8>,
    fua_buffer: Vec<u8>,
    fua_active: bool,
}

impl H264RtpDepacketizer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Push one RTP packet payload and return any completed `(rtp_timestamp, annexb_access_unit)`s.
    pub fn push_rtp(&mut self, rtp_timestamp: u32, marker: bool, payload: &[u8]) -> Vec<(u32, Vec<u8>)> {
        let mut completed = Vec::new();
        if payload.is_empty() {
            return completed;
        }

        if let Some(prev_ts) = self.current_timestamp {
            if prev_ts != rtp_timestamp && !self.access_unit.is_empty() {
                self.flush_fua_if_any();
                completed.push((prev_ts, std::mem::take(&mut self.access_unit)));
            }
        }
        self.current_timestamp = Some(rtp_timestamp);

        let nal_header = payload[0];
        let nal_type = nal_header & 0x1F;

        match nal_type {
            1..=23 => {
                self.flush_fua_if_any();
                self.access_unit.extend_from_slice(&[0, 0, 0, 1]);
                self.access_unit.extend_from_slice(payload);
            }
            24 => {
                // STAP-A: [24][u16 len][nal]...[u16 len][nal]
                self.flush_fua_if_any();
                let mut offset = 1usize;
                while offset + 2 <= payload.len() {
                    let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                    offset += 2;
                    if size == 0 || offset + size > payload.len() {
                        break;
                    }
                    self.access_unit.extend_from_slice(&[0, 0, 0, 1]);
                    self.access_unit.extend_from_slice(&payload[offset..offset + size]);
                    offset += size;
                }
            }
            28 => {
                // FU-A: [FU indicator][FU header][fragment...]
                if payload.len() >= 2 {
                    let fu_indicator = payload[0];
                    let fu_header = payload[1];
                    let start = (fu_header & 0x80) != 0;
                    let end = (fu_header & 0x40) != 0;
                    let orig_nal_header = (fu_indicator & 0xE0) | (fu_header & 0x1F);

                    if start {
                        self.fua_buffer.clear();
                        self.fua_buffer.push(orig_nal_header);
                        self.fua_buffer.extend_from_slice(&payload[2..]);
                        self.fua_active = true;
                    } else if self.fua_active {
                        self.fua_buffer.extend_from_slice(&payload[2..]);
                    }

                    if end && self.fua_active {
                        self.access_unit.extend_from_slice(&[0, 0, 0, 1]);
                        self.access_unit.extend_from_slice(&self.fua_buffer);
                        self.fua_buffer.clear();
                        self.fua_active = false;
                    }
                }
            }
            _ => {}
        }

        if marker && !self.access_unit.is_empty() {
            self.flush_fua_if_any();
            completed.push((rtp_timestamp, std::mem::take(&mut self.access_unit)));
        }

        completed
    }

    fn flush_fua_if_any(&mut self) {
        if self.fua_active && !self.fua_buffer.is_empty() {
            self.access_unit.extend_from_slice(&[0, 0, 0, 1]);
            self.access_unit.extend_from_slice(&self.fua_buffer);
        }
        self.fua_buffer.clear();
        self.fua_active = false;
    }
}

// ---------------------------------------------------------------------------
// DecodedVideoFrame, OpenH264 Decoder/Encoder, & Fresh-Frame Buffer
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct DecodedVideoFrame {
    pub width: u32,
    pub height: u32,
    pub rgb24: Vec<u8>,
    pub capture_ntp_ms: i64,
    pub ntp_q32_32: u64,
    pub source_capture_time_us: i64,
    pub display_time_us: i64,
    pub view_id: u8,
    pub cursor_present: bool,
    pub cursor_x: i32,
    pub cursor_y: i32,
    pub rtp_timestamp: u32,
    pub frame_seq: u64,
    pub received_at: Instant,
}

impl DecodedVideoFrame {
    pub fn encode_jpeg(&self, quality: u8) -> Result<Vec<u8>> {
        let mut buf = Vec::with_capacity((self.width * self.height / 4) as usize);
        let mut encoder = JpegEncoder::new_with_quality(&mut buf, quality.clamp(1, 100));
        encoder.encode(&self.rgb24, self.width, self.height, ColorType::Rgb8.into())?;
        Ok(buf)
    }

    pub fn encode_jpeg_scaled(&self, max_width: u32, quality: u8) -> Result<Vec<u8>> {
        if max_width == 0 || self.width <= max_width {
            return self.encode_jpeg(quality);
        }
        let target_w = max_width.max(16);
        let target_h = ((self.height as u64 * target_w as u64) / (self.width as u64).max(1)).max(16) as u32;
        let src = RgbImage::from_raw(self.width, self.height, self.rgb24.clone())
            .ok_or_else(|| anyhow!("invalid rgb24 buffer length"))?;
        let resized = image::imageops::resize(
            &src,
            target_w,
            target_h,
            image::imageops::FilterType::Triangle,
        );
        let mut buf = Vec::with_capacity((target_w * target_h / 4) as usize);
        let mut encoder = JpegEncoder::new_with_quality(&mut buf, quality.clamp(1, 100));
        encoder.encode(resized.as_raw(), target_w, target_h, ColorType::Rgb8.into())?;
        Ok(buf)
    }

    pub fn from_jpeg_bytes(jpeg: &[u8], capture_ntp_ms: i64) -> Result<Self> {
        let img = ImageReader::new(Cursor::new(jpeg))
            .with_guessed_format()?
            .decode()?
            .to_rgb8();
        let (width, height) = img.dimensions();
        Ok(Self {
            width,
            height,
            rgb24: img.into_raw(),
            capture_ntp_ms,
            ntp_q32_32: 0,
            source_capture_time_us: 0,
            display_time_us: i64::MIN,
            view_id: 0,
            cursor_present: false,
            cursor_x: 0,
            cursor_y: 0,
            rtp_timestamp: 0,
            frame_seq: 0,
            received_at: Instant::now(),
        })
    }

    /// Fast `64x36` BT.601 luma thumbnail for adaptive screen-settle detection.
    pub fn luma_64x36(&self) -> [u8; 64 * 36] {
        let mut out = [0u8; 64 * 36];
        if self.width == 0 || self.height == 0 || self.rgb24.len() < (self.width * self.height * 3) as usize {
            return out;
        }
        let w = self.width as usize;
        let h = self.height as usize;
        for gy in 0..36usize {
            let sy = ((gy * 2 + 1) * h) / 72;
            let row_off = sy.min(h - 1) * w * 3;
            for gx in 0..64usize {
                let sx = ((gx * 2 + 1) * w) / 128;
                let idx = row_off + sx.min(w - 1) * 3;
                let r = self.rgb24[idx] as u32;
                let g = self.rgb24[idx + 1] as u32;
                let b = self.rgb24[idx + 2] as u32;
                out[gy * 64 + gx] = ((77 * r + 150 * g + 29 * b) >> 8) as u8;
            }
        }
        out
    }

    /// Mean absolute L1 pixel difference (`0.0..=255.0`) between two `64x36` luma thumbnails.
    pub fn mean_l1_diff_64x36(a: &[u8; 64 * 36], b: &[u8; 64 * 36]) -> f32 {
        let sum: u32 = a
            .iter()
            .zip(b.iter())
            .map(|(&x, &y)| (x as i32 - y as i32).unsigned_abs())
            .sum();
        (sum as f32) / ((64 * 36) as f32)
    }
}

/// Returns `true` iff `annexb` contains at least one H.264 VCL slice NAL (`nal_unit_type` `1..=5`).
pub fn annexb_contains_vcl_slice(annexb: &[u8]) -> bool {
    split_annexb_nals(annexb)
        .into_iter()
        .any(|(_, payload_start, payload_end)| {
            payload_start < payload_end && matches!(annexb[payload_start] & 0x1F, 1..=5)
        })
}

pub struct H264AccessUnitDecoder {
    decoder: OpenH264Decoder,
    next_seq: u64,
    last_decoded_rgb24: Option<(u32, u32, Vec<u8>)>,
}

impl H264AccessUnitDecoder {
    pub fn new() -> Result<Self> {
        let decoder = OpenH264Decoder::new().map_err(|e| anyhow!("OpenH264 decoder init failed: {e}"))?;
        Ok(Self {
            decoder,
            next_seq: 1,
            last_decoded_rgb24: None,
        })
    }

    /// Extract `STIME\x03` / `SVIEW\x01` SEI BEFORE OpenH264 decode, then decode YUV420 -> RGB24.
    /// If an SEI-only heartbeat access unit arrives after an initial frame has been decoded,
    /// refreshes `capture_ntp_ms` on the last decoded RGB24 buffer so `ClientPictureFence` never goes stale.
    pub fn decode_access_unit(
        &mut self,
        rtp_timestamp: u32,
        annexb: &[u8],
    ) -> Result<Option<DecodedVideoFrame>> {
        let sei = parse_sky_bridge_sei_annexb(annexb, None);

        // Strip custom SEI NAL units (type 6) so OpenH264 receives clean SPS/PPS/IDR/Slice NALs.
        let mut clean_bitstream = Vec::with_capacity(annexb.len());
        for (_, payload_start, payload_end) in split_annexb_nals(annexb) {
            let nal_type = annexb[payload_start] & 0x1F;
            if nal_type != 6 {
                clean_bitstream.extend_from_slice(&[0, 0, 0, 1]);
                clean_bitstream.extend_from_slice(&annexb[payload_start..payload_end]);
            }
        }
        let (w_u32, h_u32, rgb24) = if clean_bitstream.is_empty() {
            let (Some(meta), Some((prev_w, prev_h, prev_rgb))) = (sei, &self.last_decoded_rgb24)
            else {
                return Ok(None);
            };
            let seq = self.next_seq;
            self.next_seq += 1;
            return Ok(Some(DecodedVideoFrame {
                width: *prev_w,
                height: *prev_h,
                rgb24: prev_rgb.clone(),
                capture_ntp_ms: meta.capture_ntp_ms,
                ntp_q32_32: meta.ntp_q32_32,
                source_capture_time_us: meta.source_capture_time_us,
                display_time_us: meta.display_time_us,
                view_id: meta.view_id,
                cursor_present: meta.cursor_present,
                cursor_x: meta.cursor_x,
                cursor_y: meta.cursor_y,
                rtp_timestamp,
                frame_seq: seq,
                received_at: Instant::now(),
            }));
        } else {
            let maybe_yuv = self
                .decoder
                .decode(&clean_bitstream)
                .map_err(|e| anyhow!("OpenH264 decode error: {e}"))?;
            let Some(yuv) = maybe_yuv else {
                return Ok(None);
            };
            let (w, h) = yuv.dimensions();
            let mut rgb = vec![0u8; w * h * 3];
            yuv.write_rgb8(&mut rgb);
            self.last_decoded_rgb24 = Some((w as u32, h as u32, rgb.clone()));
            (w as u32, h as u32, rgb)
        };

        let fallback_q32 = current_ntp_q32_32();
        let meta = sei.unwrap_or_else(|| SkyBridgeSeiMetadata {
            capture_ntp_ms: stime_q32_32_to_ntp_ms(fallback_q32, None),
            ntp_q32_32: fallback_q32,
            source_capture_time_us: 0,
            display_time_us: i64::MIN,
            view_id: 0,
            cursor_present: false,
            cursor_x: 0,
            cursor_y: 0,
        });

        let seq = self.next_seq;
        self.next_seq += 1;

        Ok(Some(DecodedVideoFrame {
            width: w_u32,
            height: h_u32,
            rgb24,
            capture_ntp_ms: meta.capture_ntp_ms,
            ntp_q32_32: meta.ntp_q32_32,
            source_capture_time_us: meta.source_capture_time_us,
            display_time_us: meta.display_time_us,
            view_id: meta.view_id,
            cursor_present: meta.cursor_present,
            cursor_x: meta.cursor_x,
            cursor_y: meta.cursor_y,
            rtp_timestamp,
            frame_seq: seq,
            received_at: Instant::now(),
        }))
    }
}

/// Encodes RGB24 frames to H.264 Constrained Baseline (`42e01f`) with prepended `STIME\x03` + `SVIEW\x01` SEI.
pub struct H264FrameEncoder {
    encoder: OpenH264Encoder,
}

impl H264FrameEncoder {
    pub fn new() -> Result<Self> {
        // Match `Skydive.app`'s screen-sharing target (~2.5-2.72 Mbps @ 30 fps) with `skip_frames = false`
        // so OpenH264's default 120 kbps rate-control bucket never drops VCL slices at 1280x720!
        let config = EncoderConfig::new()
            .bitrate(BitRate::from_bps(2_500_000))
            .max_frame_rate(FrameRate::from_hz(30.0))
            .skip_frames(false)
            .debug(false);
        let encoder = OpenH264Encoder::with_api_config(OpenH264API::from_source(), config)
            .map_err(|e| anyhow!("OpenH264 encoder init failed: {e}"))?;
        Ok(Self { encoder })
    }

    pub fn force_idr(&mut self) {
        self.encoder.force_intra_frame();
    }

    /// Returns `(capture_ntp_ms, annexb_with_stime_and_sview_sei)`.
    pub fn encode_rgb24_with_sei(
        &mut self,
        width: usize,
        height: usize,
        rgb24: &[u8],
        ntp_q32_32: u64,
        cursor: Option<(i32, i32)>,
    ) -> Result<(i64, Vec<u8>)> {
        if width % 2 != 0 || height % 2 != 0 {
            bail!("H.264 YUV420 requires even dimensions, got {width}x{height}");
        }
        if rgb24.len() < width * height * 3 {
            bail!("RGB24 slice too short for {width}x{height}");
        }

        let yuv = YUVBuffer::from_rgb8_source(RgbSliceU8::new(
            &rgb24[..width * height * 3],
            (width, height),
        ));
        let mut h264_bytes = self
            .encoder
            .encode(&yuv)
            .map_err(|e| anyhow!("OpenH264 encode failed: {e}"))?
            .to_vec();
        if !annexb_contains_vcl_slice(&h264_bytes) {
            self.encoder.force_intra_frame();
            h264_bytes = self
                .encoder
                .encode(&yuv)
                .map_err(|e| anyhow!("OpenH264 forced-IDR encode failed: {e}"))?
                .to_vec();
        }

        let stime = build_stime_v3_annexb(ntp_q32_32, 0, i64::MIN);
        let sview = build_sview_v1_annexb(0, cursor);

        let mut annexb = Vec::with_capacity(stime.len() + sview.len() + h264_bytes.len());
        annexb.extend_from_slice(&stime);
        annexb.extend_from_slice(&sview);
        annexb.extend_from_slice(&h264_bytes);

        let capture_ntp_ms = stime_q32_32_to_ntp_ms(ntp_q32_32, None);
        Ok((capture_ntp_ms, annexb))
    }
}

/// Lock-free + `tokio::sync::watch` video frame buffer enforcing Skydive's post-nack `+51 ms` fence.
#[derive(Clone)]
pub struct FrameBuffer {
    tx: Arc<watch::Sender<Option<Arc<DecodedVideoFrame>>>>,
    rx: watch::Receiver<Option<Arc<DecodedVideoFrame>>>,
    latest_seen_ntp_ms: Arc<AtomicI64>,
    min_fresh_ntp_ms: Arc<AtomicI64>,
    frame_count: Arc<AtomicU64>,
}

impl Default for FrameBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameBuffer {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(None);
        Self {
            tx: Arc::new(tx),
            rx,
            latest_seen_ntp_ms: Arc::new(AtomicI64::new(0)),
            min_fresh_ntp_ms: Arc::new(AtomicI64::new(0)),
            frame_count: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn publish(&self, frame: Arc<DecodedVideoFrame>) {
        self.latest_seen_ntp_ms
            .fetch_max(frame.capture_ntp_ms, Ordering::SeqCst);
        self.frame_count.fetch_add(1, Ordering::SeqCst);
        let _ = self.tx.send(Some(frame));
    }

    /// Wait for transport activity, not evidence of a visual change.
    pub(crate) async fn wait_for_arrival(&self) {
        let mut rx = self.tx.subscribe();
        let _ = rx.changed().await;
    }

    pub fn frame_count(&self) -> u64 {
        self.frame_count.load(Ordering::SeqCst)
    }

    pub fn min_fresh_ntp_ms(&self) -> i64 {
        self.min_fresh_ntp_ms.load(Ordering::SeqCst)
    }

    /// Record a user interruption / `computer.input.nack` fence (`retiredPictureNTP + 50 < T` -> `T >= latest + 51`).
    pub fn mark_nack_fence(&self) -> i64 {
        let latest = self.latest_seen_ntp_ms.load(Ordering::SeqCst);
        if latest > 0 {
            let fence = latest + 51;
            self.min_fresh_ntp_ms.fetch_max(fence, Ordering::SeqCst);
            fence
        } else {
            0
        }
    }

    pub fn latest_unfiltered(&self) -> Option<Arc<DecodedVideoFrame>> {
        self.rx.borrow().clone()
    }

    pub fn latest_fresh(&self) -> Option<Arc<DecodedVideoFrame>> {
        let min_ntp = self.min_fresh_ntp_ms();
        self.rx
            .borrow()
            .clone()
            .filter(|f| f.capture_ntp_ms >= min_ntp)
    }

    /// Await a frame whose `capture_ntp_ms > after_ntp_ms` AND `capture_ntp_ms >= min_fresh_ntp_ms()`.
    pub async fn wait_fresh_after(
        &self,
        after_ntp_ms: i64,
        timeout: Duration,
    ) -> Option<Arc<DecodedVideoFrame>> {
        let mut rx = self.rx.clone();
        let check = |opt: &Option<Arc<DecodedVideoFrame>>| -> Option<Arc<DecodedVideoFrame>> {
            let min_ntp = self.min_fresh_ntp_ms();
            opt.as_ref()
                .filter(|f| f.capture_ntp_ms > after_ntp_ms && f.capture_ntp_ms >= min_ntp)
                .cloned()
        };

        if let Some(f) = check(&rx.borrow_and_update()) {
            return Some(f);
        }

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    if let Some(f) = check(&rx.borrow_and_update()) {
                        return Some(f);
                    }
                }
                _ => return None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoder_2_5mbps_never_skips_vcl_frames_at_1280x720_and_decoder_refreshes_sei_heartbeat() {
        let width = 1280usize;
        let height = 720usize;
        let mut rgb = vec![0u8; width * height * 3];
        let mut enc = H264FrameEncoder::new().unwrap();
        let mut dec = H264AccessUnitDecoder::new().unwrap();

        let base_unix_ns: u128 = 1_797_378_500_000_000_000;
        let mut last_ntp_ms = 0i64;
        for idx in 0..90u64 {
            // Mutate frame texture every tick so rate-control faces realistic 720p motion load.
            let offset = ((idx as usize) * 4099) % (rgb.len() - 4096);
            for (k, px) in rgb[offset..offset + 4096].iter_mut().enumerate() {
                *px = ((idx as usize + k * 13) & 0xFF) as u8;
            }
            let q32 = unix_ns_to_ntp_q32_32(base_unix_ns + (idx as u128) * 33_333_333);
            let (ntp_ms, annexb) = enc
                .encode_rgb24_with_sei(width, height, &rgb, q32, Some((640, 360)))
                .unwrap();
            assert!(
                annexb_contains_vcl_slice(&annexb),
                "frame {idx} missing VCL slice"
            );
            let decoded = dec
                .decode_access_unit((idx * 3000) as u32, &annexb)
                .unwrap()
                .expect("every 1280x720 frame must decode without rate-control skip");
            assert_eq!(decoded.capture_ntp_ms, ntp_ms);
            assert!(decoded.capture_ntp_ms > last_ntp_ms);
            last_ntp_ms = decoded.capture_ntp_ms;
        }

        // Also verify SEI-only heartbeat access unit refreshes `capture_ntp_ms`.
        let hb_q32 = unix_ns_to_ntp_q32_32(base_unix_ns + 91 * 33_333_333);
        let hb_annexb = build_stime_v3_annexb(hb_q32, 0, i64::MIN);
        let hb_frame = dec
            .decode_access_unit(91 * 3000, &hb_annexb)
            .unwrap()
            .expect("SEI-only heartbeat should refresh capture_ntp_ms on cached RGB24");
        assert!(hb_frame.capture_ntp_ms > last_ntp_ms);
    }
}
