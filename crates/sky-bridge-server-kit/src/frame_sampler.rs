use anyhow::{bail, Context, Result};
use sky_bridge_protocol::{DecodedVideoFrame, SessionHandle};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use tracing::debug;

const INITIAL_FRAME_WAIT_TIMEOUT: Duration = Duration::from_millis(5_000);
const INSPECT_RETRY_SLICE: Duration = Duration::from_millis(500);
const SUBSEQUENT_NATURAL_FRAME_WAIT: Duration = Duration::from_millis(360);
const SETTLE_INTER_FRAME_WAIT: Duration = Duration::from_millis(35);

// A frame or cancellation can arrive while inspection waits for transport.
// Keep the same frame deadline even if the request completes immediately.
async fn inspect_while_waiting(
    handle: &SessionHandle,
    after: i64,
    budget: Duration,
) -> Option<Arc<DecodedVideoFrame>> {
    let frame = handle.wait_fresh_frame(after, budget);
    tokio::pin!(frame);
    tokio::select! {
        biased;
        ready = &mut frame => ready,
        _ = handle.request_screen_inspect() => frame.await,
    }
}

/// Sampled H.264 video frame encoded as 1:1 JPEG with settle timing metrics.
#[derive(Clone)]
pub struct SampledTurnFrame {
    pub frame: Arc<DecodedVideoFrame>,
    pub jpeg_bytes: Vec<u8>,
    pub wait_fresh_ms: f64,
    pub settle_ms: f64,
    pub last_l1_delta: Option<f32>,
    pub frames_inspected: usize,
}

/// Reusable protocol-level adaptive video frame sampler for any Skydive CUA Agent Server.
///
/// Automatically handles:
/// - Cold typed-only sessions where `Skydive.app` delays `ScreenCaptureKit` startup until receiving `computer.inspect`
/// - `0.0 ms` initial frame grab when a valid frame is already buffered
/// - Subsequent-turn strictly newer `capture_ntp_ms` waiting + `+51 ms` post-`nack` fence enforcement
/// - `64x36` luma L1 pixel-delta dynamic animation settling (`settle_threshold <= 2.5` up to `max_settle`)
#[derive(Clone, Debug)]
pub struct AdaptiveFrameSampler {
    pub settle_threshold: f32,
    pub max_settle: Duration,
    pub fresh_frame_timeout: Duration,
    pub jpeg_quality: u8,
}

/// Session-local JPEG encoder that reuses the last result for an identical frame.
#[derive(Default)]
pub struct SessionJpeg {
    last: std::sync::Mutex<Option<(Arc<DecodedVideoFrame>, u8, Arc<Vec<u8>>)>>,
}

impl SessionJpeg {
    const MAX_CACHED_RGB_BYTES: usize = 32 * 1024 * 1024;

    /// Returns `Ok(None)` if `cancel` fires before the result is ready.
    pub(crate) async fn encode(
        &self,
        frame: Arc<DecodedVideoFrame>,
        quality: u8,
        cancel: &CancellationToken,
    ) -> Result<Option<Arc<Vec<u8>>>> {
        // Shared by all sessions to bound concurrent CPU work.
        static PERMITS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

        let permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(None),
            permit = PERMITS.acquire() => permit.context("JPEG encode semaphore closed")?,
        };

        let quality = quality.clamp(1, 100);
        let cached = self.last.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let work_frame = Arc::clone(&frame);
        let work_cancel = cancel.clone();
        let work = tokio::task::spawn_blocking(move || -> Result<Option<(Arc<Vec<u8>>, bool)>> {
            // Blocking work outlives a dropped caller, so it must own the permit.
            let _permit = permit;
            if work_cancel.is_cancelled() {
                return Ok(None);
            }
            if let Some((last, last_quality, jpeg)) = cached {
                if last_quality == quality
                    && last.width == work_frame.width
                    && last.height == work_frame.height
                    && last.view_id == work_frame.view_id
                    && (Arc::ptr_eq(&last, &work_frame) || last.rgb24 == work_frame.rgb24)
                {
                    return Ok(Some((jpeg, true)));
                }
            }
            if work_cancel.is_cancelled() {
                return Ok(None);
            }
            let jpeg = work_frame
                .encode_jpeg(quality)
                .context("failed encoding H.264 frame to JPEG")?;
            Ok(Some((Arc::new(jpeg), false)))
        });

        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(None),
            joined = work => joined.context("JPEG encode task failed")??,
        };
        let Some((jpeg, reused)) = outcome else {
            return Ok(None);
        };

        // Publish here, not in the blocking task, so a dropped caller never updates the cache.
        if !reused {
            let replaced = {
                let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
                if cancel.is_cancelled() {
                    return Ok(None);
                }
                if frame.rgb24.capacity() <= Self::MAX_CACHED_RGB_BYTES {
                    last.replace((frame, quality, Arc::clone(&jpeg)))
                } else {
                    last.take()
                }
            };
            drop(replaced);
        }
        if cancel.is_cancelled() {
            return Ok(None);
        }
        Ok(Some(jpeg))
    }
}

impl Default for AdaptiveFrameSampler {
    fn default() -> Self {
        Self {
            settle_threshold: 2.5,
            max_settle: Duration::from_millis(120),
            fresh_frame_timeout: Duration::from_millis(550),
            jpeg_quality: 85,
        }
    }
}

impl AdaptiveFrameSampler {
    pub fn new(
        settle_threshold: f32,
        max_settle_ms: u64,
        fresh_frame_timeout_ms: u64,
        jpeg_quality: u8,
    ) -> Self {
        Self {
            settle_threshold,
            max_settle: Duration::from_millis(max_settle_ms),
            fresh_frame_timeout: Duration::from_millis(fresh_frame_timeout_ms),
            jpeg_quality,
        }
    }

    pub async fn sample_turn_frame(
        &self,
        handle: &SessionHandle,
        prev_turn_ntp_ms: Option<i64>,
        cancel: &CancellationToken,
    ) -> Result<Option<SampledTurnFrame>> {
        self.sample_with_encoder(handle, prev_turn_ntp_ms, cancel, &SessionJpeg::default())
            .await
    }

    /// Samples like [`Self::sample_turn_frame`], encoding through a caller-owned session encoder.
    ///
    /// Returned metadata always comes from the currently selected frame, even when the encoder
    /// reuses JPEG bytes from an earlier one. Returns `Ok(None)` if cancelled.
    pub async fn sample_with_encoder(
        &self,
        handle: &SessionHandle,
        prev_turn_ntp_ms: Option<i64>,
        cancel: &CancellationToken,
        encoder: &SessionJpeg,
    ) -> Result<Option<SampledTurnFrame>> {
        if cancel.is_cancelled() {
            return Ok(None);
        }

        let Some(last_ntp) = prev_turn_ntp_ms else {
            let t0 = Instant::now();
            let frame = if let Some(ready) = handle.latest_frame() {
                ready
            } else {
                let mut acquired = None;
                let deadline = Instant::now() + INITIAL_FRAME_WAIT_TIMEOUT;
                while Instant::now() < deadline {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    let slice = rem.min(INSPECT_RETRY_SLICE);
                    let next = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Ok(None),
                        f = inspect_while_waiting(handle, 0, slice) => f,
                    };
                    if let Some(f) = next.or_else(|| handle.latest_frame()) {
                        acquired = Some(f);
                        break;
                    }
                }
                match acquired {
                    Some(f) => f,
                    None => bail!(
                        "timed out after {} ms waiting for initial H.264 video frame from Skydive client",
                        INITIAL_FRAME_WAIT_TIMEOUT.as_millis()
                    ),
                }
            };
            let wait_fresh_ms = t0.elapsed().as_secs_f64() * 1_000.0;
            let Some(jpeg) = encoder
                .encode(frame.clone(), self.jpeg_quality, cancel)
                .await
                .context("failed encoding initial H.264 frame to JPEG")?
            else {
                return Ok(None);
            };
            return Ok(Some(SampledTurnFrame {
                frame,
                jpeg_bytes: Arc::unwrap_or_clone(jpeg),
                wait_fresh_ms,
                settle_ms: 0.0,
                last_l1_delta: None,
                frames_inspected: 1,
            }));
        };

        let wait_started = Instant::now();
        let natural_slice = self.fresh_frame_timeout.min(SUBSEQUENT_NATURAL_FRAME_WAIT);
        let first_fresh = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(None),
            res = handle.wait_fresh_frame(last_ntp, natural_slice) => res,
        };

        let mut current = match first_fresh {
            Some(fresh) => fresh,
            None => {
                let rem = self
                    .fresh_frame_timeout
                    .saturating_sub(wait_started.elapsed())
                    .max(Duration::from_millis(220));
                let after_inspect = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Ok(None),
                    res = inspect_while_waiting(handle, last_ntp, rem) => res,
                };
                match after_inspect {
                    Some(f) => f,
                    None => match handle.latest_frame() {
                        Some(fallback) => fallback,
                        None => bail!(
                            "no fresh post-fence video frame available (min_fresh_ntp_ms={})",
                            handle.min_fresh_ntp_ms()
                        ),
                    },
                }
            }
        };
        let wait_fresh_ms = wait_started.elapsed().as_secs_f64() * 1_000.0;

        let settle_started = Instant::now();
        let mut prev_luma = current.luma_64x36();
        let mut last_l1_delta: Option<f32> = None;
        let mut frames_inspected = 1usize;

        while settle_started.elapsed() < self.max_settle {
            let remaining = self.max_settle.saturating_sub(settle_started.elapsed());
            if remaining.is_zero() {
                break;
            }
            let slice = remaining.min(SETTLE_INTER_FRAME_WAIT);
            let next_opt = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(None),
                res = handle.wait_fresh_frame(current.capture_ntp_ms, slice) => res,
            };

            let Some(next_frame) = next_opt else {
                break;
            };

            frames_inspected += 1;
            let next_luma = next_frame.luma_64x36();
            let l1_delta = DecodedVideoFrame::mean_l1_diff_64x36(&prev_luma, &next_luma);
            last_l1_delta = Some(l1_delta);
            current = next_frame;
            prev_luma = next_luma;

            if l1_delta <= self.settle_threshold {
                break;
            }
        }
        let settle_ms = settle_started.elapsed().as_secs_f64() * 1_000.0;
        debug!(
            capture_ntp_ms = current.capture_ntp_ms,
            wait_fresh_ms,
            settle_ms,
            ?last_l1_delta,
            frames_inspected,
            "sampled settled video frame for subsequent CUA turn"
        );

        let Some(jpeg) = encoder
            .encode(current.clone(), self.jpeg_quality, cancel)
            .await
            .context("failed encoding settled H.264 frame to JPEG")?
        else {
            return Ok(None);
        };

        Ok(Some(SampledTurnFrame {
            frame: current,
            jpeg_bytes: Arc::unwrap_or_clone(jpeg),
            wait_fresh_ms,
            settle_ms,
            last_l1_delta,
            frames_inspected,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_solid_frame(w: u32, h: u32, val: u8, ntp_ms: i64) -> DecodedVideoFrame {
        DecodedVideoFrame {
            width: w,
            height: h,
            rgb24: vec![val; (w * h * 3) as usize],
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
        }
    }

    #[tokio::test]
    async fn session_jpeg_reuses_only_identical_visible_pixels() {
        let encoder = SessionJpeg::default();
        let cancel = CancellationToken::new();
        let first = Arc::new(make_solid_frame(160, 90, 20, 1000));
        let next = Arc::new(make_solid_frame(160, 90, 20, 1016));
        let changed = Arc::new(make_solid_frame(160, 90, 200, 1033));
        let a = encoder.encode(first, 85, &cancel).await.unwrap().unwrap();
        let b = encoder.encode(next, 85, &cancel).await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        let c = encoder.encode(changed.clone(), 85, &cancel).await.unwrap().unwrap();
        assert_eq!(*c, changed.encode_jpeg(85).unwrap());
        assert_ne!(a, c);
        cancel.cancel();
        assert!(encoder.encode(changed, 85, &cancel).await.unwrap().is_none());
    }

    #[test]
    fn luma_diff_detects_motion_vs_settled_frames() {
        let f_dark = make_solid_frame(160, 90, 20, 1000);
        let f_almost_same = make_solid_frame(160, 90, 21, 1016);
        let f_bright = make_solid_frame(160, 90, 200, 1033);

        let settled_delta =
            DecodedVideoFrame::mean_l1_diff_64x36(&f_dark.luma_64x36(), &f_almost_same.luma_64x36());
        let moving_delta =
            DecodedVideoFrame::mean_l1_diff_64x36(&f_dark.luma_64x36(), &f_bright.luma_64x36());

        assert!(settled_delta <= 2.5);
        assert!(moving_delta > 100.0);
    }
}
