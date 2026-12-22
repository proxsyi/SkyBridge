use anyhow::{bail, Result};

const OPUS_OK: i32 = 0;
const OPUS_APPLICATION_VOIP: i32 = 2048;

pub const WEBRTC_OPUS_SAMPLE_RATE: i32 = 48_000;
pub const WEBRTC_OPUS_CHANNELS: i32 = 2;
/// 20 ms @ 48 kHz = 960 stereo frames (`1,920` interleaved `i16` samples).
pub const OPUS_20MS_FRAMES_48K: usize = 960;
/// 10 ms @ 48 kHz = 480 stereo frames (`960` interleaved `i16` samples, matching `DirectAudioDevice`).
pub const OPUS_10MS_FRAMES_48K: usize = 480;
/// 20 ms @ 16 kHz mono = 320 `i16` samples (`640` bytes).
pub const PCM16K_20MS_SAMPLES: usize = 320;

#[repr(C)]
struct OpusEncoderOpaque {
    _private: [u8; 0],
}

#[repr(C)]
struct OpusDecoderOpaque {
    _private: [u8; 0],
}

unsafe extern "C" {
    fn opus_encoder_create(
        fs: i32,
        channels: i32,
        application: i32,
        error: *mut i32,
    ) -> *mut OpusEncoderOpaque;
    fn opus_encode(
        st: *mut OpusEncoderOpaque,
        pcm: *const i16,
        frame_size: i32,
        data: *mut u8,
        max_data_bytes: i32,
    ) -> i32;
    fn opus_encoder_destroy(st: *mut OpusEncoderOpaque);

    fn opus_decoder_create(fs: i32, channels: i32, error: *mut i32) -> *mut OpusDecoderOpaque;
    fn opus_decode(
        st: *mut OpusDecoderOpaque,
        data: *const u8,
        len: i32,
        pcm: *mut i16,
        frame_size: i32,
        decode_fec: i32,
    ) -> i32;
    fn opus_decoder_destroy(st: *mut OpusDecoderOpaque);
}

pub struct OpusStereo48kEncoder {
    ptr: *mut OpusEncoderOpaque,
}

// Each OpusEncoderOpaque instance owns independent heap state with no thread-local globals.
unsafe impl Send for OpusStereo48kEncoder {}

impl OpusStereo48kEncoder {
    pub fn new() -> Result<Self> {
        let mut err: i32 = 0;
        let ptr = unsafe {
            opus_encoder_create(
                WEBRTC_OPUS_SAMPLE_RATE,
                WEBRTC_OPUS_CHANNELS,
                OPUS_APPLICATION_VOIP,
                &mut err,
            )
        };
        if err != OPUS_OK || ptr.is_null() {
            bail!("opus_encoder_create(48000, 2) failed with error code {err}");
        }
        Ok(Self { ptr })
    }

    /// Encode `interleaved_stereo_pcm` (`frame_size * 2` samples where `frame_size` is 480 for 10ms or 960 for 20ms).
    pub fn encode(&mut self, interleaved_stereo_pcm: &[i16]) -> Result<Vec<u8>> {
        if interleaved_stereo_pcm.len() % 2 != 0 {
            bail!("interleaved stereo PCM length must be even");
        }
        let frame_size = interleaved_stereo_pcm.len() / 2;
        let mut out = vec![0u8; 4000];
        let n = unsafe {
            opus_encode(
                self.ptr,
                interleaved_stereo_pcm.as_ptr(),
                frame_size as i32,
                out.as_mut_ptr(),
                out.len() as i32,
            )
        };
        if n < 0 {
            bail!("opus_encode failed with error code {n}");
        }
        out.truncate(n as usize);
        Ok(out)
    }
}

impl Drop for OpusStereo48kEncoder {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { opus_encoder_destroy(self.ptr) };
            self.ptr = std::ptr::null_mut();
        }
    }
}

pub struct OpusStereo48kDecoder {
    ptr: *mut OpusDecoderOpaque,
    scratch: Vec<i16>,
}

unsafe impl Send for OpusStereo48kDecoder {}

impl OpusStereo48kDecoder {
    pub fn new() -> Result<Self> {
        let mut err: i32 = 0;
        let ptr =
            unsafe { opus_decoder_create(WEBRTC_OPUS_SAMPLE_RATE, WEBRTC_OPUS_CHANNELS, &mut err) };
        if err != OPUS_OK || ptr.is_null() {
            bail!("opus_decoder_create(48000, 2) failed with error code {err}");
        }
        // Max Opus packet is 120 ms @ 48 kHz = 5760 stereo frames = 11520 i16 samples.
        Ok(Self {
            ptr,
            scratch: vec![0i16; 5760 * 2],
        })
    }

    /// Decode an Opus RTP payload into interleaved `48,000 Hz` stereo `i16` samples (`[L0, R0, L1, R1, ...]`).
    pub fn decode(&mut self, packet: &[u8]) -> Result<&[i16]> {
        if packet.is_empty() {
            return Ok(&[]);
        }
        let frames = unsafe {
            opus_decode(
                self.ptr,
                packet.as_ptr(),
                packet.len() as i32,
                self.scratch.as_mut_ptr(),
                5760,
                0,
            )
        };
        if frames < 0 {
            bail!("opus_decode failed with error code {frames}");
        }
        Ok(&self.scratch[..(frames as usize) * 2])
    }
}

impl Drop for OpusStereo48kDecoder {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { opus_decoder_destroy(self.ptr) };
            self.ptr = std::ptr::null_mut();
        }
    }
}

/// Stateful `48,000 Hz` stereo -> `16,000 Hz` mono anti-aliased 3:1 decimator & `20 ms` (`320`-sample) chunker.
#[derive(Debug, Default)]
pub struct Stereo48kToMono16kChunker {
    carry_stereo: Vec<i16>,
    mono16k_buf: Vec<i16>,
}

impl Stereo48kToMono16kChunker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Push interleaved `48,000 Hz` stereo samples and drain any completed `20 ms` (`320`-sample) `16,000 Hz` mono chunks.
    pub fn push_stereo_48k(&mut self, interleaved_stereo: &[i16]) -> Vec<Vec<i16>> {
        self.carry_stereo.extend_from_slice(interleaved_stereo);
        // 3 stereo frames = 6 interleaved samples -> 1 output 16 kHz mono sample.
        let groups = self.carry_stereo.len() / 6;
        if groups > 0 {
            self.mono16k_buf.reserve(groups);
            for g in 0..groups {
                let base = g * 6;
                let sum: i32 = (self.carry_stereo[base] as i32)
                    + (self.carry_stereo[base + 1] as i32)
                    + (self.carry_stereo[base + 2] as i32)
                    + (self.carry_stereo[base + 3] as i32)
                    + (self.carry_stereo[base + 4] as i32)
                    + (self.carry_stereo[base + 5] as i32);
                let avg = (sum / 6).clamp(i16::MIN as i32, i16::MAX as i32) as i16;
                self.mono16k_buf.push(avg);
            }
            self.carry_stereo.drain(..groups * 6);
        }

        let mut chunks = Vec::new();
        while self.mono16k_buf.len() >= PCM16K_20MS_SAMPLES {
            let chunk: Vec<i16> = self.mono16k_buf.drain(..PCM16K_20MS_SAMPLES).collect();
            chunks.push(chunk);
        }
        chunks
    }
}

/// Upsample `16,000 Hz` mono `i16` PCM into `48,000 Hz` interleaved stereo `i16` PCM (`6` `i16`s per input sample),
/// convenient for `sim_client` synthesizing `16 kHz` / `22.05 kHz` speech into `48 kHz` WebRTC Opus RTP.
pub fn upsample_mono16k_to_stereo48k(pcm16k_mono: &[i16]) -> Vec<i16> {
    if pcm16k_mono.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(pcm16k_mono.len() * 6);
    let mut prev = pcm16k_mono[0] as i32;
    for &s in pcm16k_mono {
        let cur = s as i32;
        let s1 = ((prev * 2 + cur) / 3) as i16;
        let s2 = ((prev + cur * 2) / 3) as i16;
        let s3 = s;
        out.extend_from_slice(&[s1, s1, s2, s2, s3, s3]);
        prev = cur;
    }
    out
}
