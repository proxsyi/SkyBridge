use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use tokio::sync::{Mutex, Notify, oneshot};
use tracing::{debug, info, trace, warn};
use uuid::Uuid;
use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::{MIME_TYPE_H264, MIME_TYPE_OPUS, MediaEngine};
use webrtc::api::setting_engine::SettingEngine;
use webrtc::api::APIBuilder;
use webrtc::data_channel::data_channel_init::RTCDataChannelInit;
use webrtc::data_channel::data_channel_message::DataChannelMessage;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice::udp_mux::{UDPMuxDefault, UDPMuxParams};
use webrtc::ice::udp_network::UDPNetwork;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::interceptor::registry::Registry;
use webrtc::media::Sample;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::{
    RTCRtpCodecCapability, RTCRtpCodecParameters, RTPCodecType,
};
use webrtc::rtp_transceiver::RTCPFeedback;
use webrtc::rtcp::payload_feedbacks::full_intra_request::{FirEntry, FullIntraRequest};
use webrtc::rtcp::payload_feedbacks::picture_loss_indication::PictureLossIndication;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;
use webrtc::track::track_local::TrackLocal;
use webrtc::track::track_remote::TrackRemote;

use crate::audio_codec::{
    OPUS_20MS_FRAMES_48K, OpusStereo48kDecoder, OpusStereo48kEncoder,
    Stereo48kToMono16kChunker,
};
use crate::events::{
    BootstrapAnswerSessionWire, BootstrapSessionOffer, ClientEvent, ClientWireEvent,
    CommandBatchOutcome, CommandPayload, CommandResultItem, CommandUpdate, FrameTelemetryMetrics,
    FrameTokenTotals, MAX_DATACHANNEL_EVENT_BYTES, ServerErrorBody, ServerWireEvent,
    SessionCloseReason, TaskRecord, known_event_names,
};
use crate::h264_sei::{DecodedVideoFrame, FrameBuffer, H264AccessUnitDecoder, H264RtpDepacketizer};
use crate::og_compiler::TurnCommandTimes;
use crate::task_store::TaskStateStore;
use crate::{GatewayConfig, SessionHandle, SkyBridgeAgentBackend, SkyBridgeSessionHandler};

pub(crate) const ICE_DISCONNECT: Duration = Duration::from_secs(10);
pub(crate) const ICE_KEEPALIVE: Duration = Duration::from_secs(2);

pub(crate) struct PendingBatchWaiter {
    pub(crate) expected_ids: Vec<String>,
    pub(crate) collected_results: Vec<CommandResultItem>,
    pub(crate) tx: oneshot::Sender<CommandBatchOutcome>,
    pub(crate) times: Option<Arc<TurnCommandTimes>>,
}

impl PendingBatchWaiter {
    fn collect_consistent_results(&mut self, results: &[CommandResultItem]) -> bool {
        for item in results {
            if let Some(existing) = self.collected_results.iter_mut()
                .find(|r| r.command_id == item.command_id)
            {
                if (existing.status != item.status || existing.code != item.code)
                    && self.expected_ids.contains(&item.command_id)
                {
                    return false;
                }
                *existing = item.clone();
            } else {
                self.collected_results.push(item.clone());
            }
        }
        true
    }
}

pub(crate) struct TurnScope<'a> {
    pub(crate) attempt: &'a crate::og_compiler::DispatchAttempt,
    pub(crate) epoch: u64,
    pub(crate) input_epoch: u64,
    pub(crate) policy: &'a crate::guardian::TaskInputPolicy,
    pub(crate) generation: u64,
    pub(crate) task_id: Option<u64>,
    pub(crate) continuation: bool,
}

enum CommandOwner {
    Writing,
    Issued(u64),
    Ambiguous,
}

pub(crate) struct SessionInner {
    pub(crate) session_id: String,
    metadata: Option<ChannelCapture>,
    pub(crate) frames: FrameBuffer,
    pub(crate) dc: Arc<RTCDataChannel>,
    pub(crate) dc_open: AtomicBool,
    pub(crate) dc_open_notify: Notify,
    pub(crate) dc_send_lock: Arc<Mutex<()>>,
    handler: OnceLock<std::sync::Weak<dyn SkyBridgeSessionHandler>>,
    stop_writes: tokio::sync::watch::Sender<bool>,
    #[cfg(test)]
    stall_write: bool,
    #[cfg(test)]
    capture_writes: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    pub(crate) next_batch_seq: AtomicU64,
    pub(crate) dispatch_gate: OnceLock<Arc<crate::DispatchGate>>,
    command_owners: StdMutex<HashMap<String, CommandOwner>>,
    pub(crate) pending_batches: Mutex<HashMap<u64, PendingBatchWaiter>>,
    pub(crate) in_flight_begins: Mutex<BTreeSet<String>>,
    abort_cleanup: Mutex<()>,
    abort_epoch: AtomicU64,
    // NACKs can retire the same picture repeatedly without aborting a turn.
    input_epoch: AtomicU64,
    abort_notice: Notify,
    pub(crate) last_held_modifiers: Mutex<Vec<String>>,
    /// Latest `hold` or `drag` command sent without a later `release`. Kept after the client
    /// confirms it, because `held_modifiers` may not list mouse buttons or ordinary keys.
    pub(crate) open_press: StdMutex<Option<String>>,
    pub(crate) tasks: Mutex<TaskStateStore>,
    pub(crate) pc: Arc<RTCPeerConnection>,
    pub(crate) remote_video_ssrc: AtomicU32,
    pub(crate) fir_seq: AtomicU8,
    pub(crate) closed: AtomicBool,
}

fn unix_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Extract the remote client's primary video media SSRC from its SDP Offer (`m=video` section).
/// Prefers the first SSRC of `a=ssrc-group:FID <media_ssrc> <rtx_ssrc>` (RFC 4588) and falls back
/// to the first `a=ssrc:<ssrc>` line under `m=video`. This lets the server emit RTCP PLI/FIR
/// before the first inbound video RTP packet arrives (since `webrtc-rs` only fires `on_track`
/// after receiving the first RTP packet).
pub fn parse_offer_video_ssrc(offer_sdp: &str) -> Option<u32> {
    let mut in_video = false;
    let mut fallback_ssrc: Option<u32> = None;
    for raw_line in offer_sdp.lines() {
        let line = raw_line.trim();
        if line.starts_with("m=") {
            in_video = line.starts_with("m=video ");
            continue;
        }
        if !in_video {
            continue;
        }
        if let Some(rest) = line.strip_prefix("a=ssrc-group:FID ") {
            if let Some(first) = rest.split_whitespace().next() {
                if let Ok(ssrc) = first.parse::<u32>() {
                    if ssrc != 0 {
                        return Some(ssrc);
                    }
                }
            }
        } else if fallback_ssrc.is_none() {
            if let Some(rest) = line.strip_prefix("a=ssrc:") {
                if let Some(first) = rest.split_whitespace().next() {
                    if let Ok(ssrc) = first.parse::<u32>() {
                        if ssrc != 0 {
                            fallback_ssrc = Some(ssrc);
                        }
                    }
                }
            }
        }
    }
    fallback_ssrc
}

#[derive(Debug, thiserror::Error)]
#[error("command batch aborted before registration")]
pub(crate) struct TurnPreempted;

impl SessionInner {
    fn record_metadata(&self, direction: &'static str, raw: &str) {
        if let Some(capture) = &self.metadata {
            capture.record(direction, raw);
        }
    }

    /// Closes the connection and drops its callbacks. They hold this session, which holds the
    /// connection, so without this no session would ever leave memory.
    async fn close_connection(&self) {
        // DataChannel::close needs the same internal mutex as send_text. Wake
        // stalled writers first, even when the peer initiated the disconnect.
        self.stop_writes.send_replace(true);
        self.dc_open_notify.notify_waiters();
        // The peer marks itself closed before its first await. Cancelling that future
        // would permanently skip the remaining transports, even if we retried close.
        let peer = self.pc.clone();
        let session_id = self.session_id.clone();
        let teardown = tokio::spawn(async move {
            if let Err(error) = peer.close().await {
                warn!(%session_id, %error, "Peer teardown failed");
            }
        });
        match tokio::time::timeout(Duration::from_secs(2), teardown).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(session_id = %self.session_id, %error, "Peer task failed"),
            Err(_) => warn!(session_id = %self.session_id, "Peer teardown continuing in background"),
        }
        self.pc
            .on_peer_connection_state_change(Box::new(|_| Box::pin(async {})));
        self.pc.on_track(Box::new(|_, _, _| Box::pin(async {})));
        self.dc.on_open(Box::new(|| Box::pin(async {})));
        self.dc.on_message(Box::new(|_| Box::pin(async {})));
        self.dc.on_close(Box::new(|| Box::pin(async {})));
    }

    pub(crate) async fn wait_dc_open(&self) -> Result<()> {
        if self.dc_open.load(Ordering::Acquire) {
            return Ok(());
        }
        tokio::time::timeout(
            Duration::from_secs(15),
            crate::wait_for_handshake(&self.dc_open_notify, || {
                if self.dc_open.load(Ordering::Acquire) {
                    Some(Ok(()))
                } else if self.closed.load(Ordering::Acquire) {
                    Some(Err(anyhow!(
                        "WebRTC session closed before DataChannel id=0 opened"
                    )))
                } else {
                    None
                }
            }),
        )
        .await
        .map_err(|_| anyhow!("timed out waiting for skydive-events DataChannel id=0 to open"))?
    }

    pub(crate) async fn send_wire_event(&self, event: &ServerWireEvent) -> Result<()> {
        self.wait_dc_open().await?;
        self.send_wire_event_already_open(event).await
    }

    async fn until_stopped<T>(&self, operation: impl std::future::Future<Output = T>) -> Result<T> {
        let mut stop = self.stop_writes.subscribe();
        tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => bail!("WebRTC session closed during send"),
            value = operation => Ok(value),
        }
    }

    async fn write_text(&self, json: String) -> Result<()> {
        #[cfg(test)]
        if let Some(tx) = &self.capture_writes {
            tx.send(json)?;
            return Ok(());
        }
        let write = async {
            #[cfg(test)]
            if self.stall_write {
                std::future::pending::<()>().await;
            }
            self.dc.send_text(json).await
        };
        self.until_stopped(write).await??;
        Ok(())
    }

    async fn send_wire_event_already_open(&self, event: &ServerWireEvent) -> Result<()> {
        let json = serde_json::to_string(event)?;
        if json.len() > MAX_DATACHANNEL_EVENT_BYTES {
            bail!(
                "ServerWireEvent exceeds 64 KiB DataChannel cap ({} bytes)",
                json.len()
            );
        }
        let _guard = self.until_stopped(self.dc_send_lock.lock()).await?;
        if self.closed.load(Ordering::Acquire) {
            bail!("WebRTC session closed before event send");
        }
        self.record_metadata("server_to_client", &json);
        self.write_text(json)
            .await
            .context("RTCDataChannel::send_text failed")
    }

    fn track_begins(begins: &mut BTreeSet<String>, updates: &[CommandUpdate]) {
        for u in updates {
            match u {
                CommandUpdate::Begin { command_id, .. } => {
                    begins.insert(command_id.clone());
                }
                CommandUpdate::Ready { command_id, .. }
                | CommandUpdate::Cancelled { command_id, .. } => {
                    begins.remove(command_id);
                }
                CommandUpdate::Delta { .. } => {}
            }
        }
    }

    pub(crate) async fn send_command_updates(
        &self,
        updates: Vec<CommandUpdate>,
        wait_for_results: bool,
        times: Option<Arc<TurnCommandTimes>>,
    ) -> Result<(u64, Option<oneshot::Receiver<CommandBatchOutcome>>)> {
        self.send_for_turn(updates, wait_for_results, times, None)
            .await
    }

    pub(crate) async fn wait_for_turn_end(&self, epoch: u64) {
        let aborted = self.abort_notice.notified();
        if self.abort_epoch() == epoch {
            let _ = self.until_stopped(aborted).await;
        }
    }

    pub(crate) fn turn_is_live(&self, epoch: u64) -> bool {
        !self.closed.load(Ordering::Acquire) && !*self.stop_writes.borrow() && self.abort_epoch() == epoch
    }

    pub(crate) fn abort_epoch(&self) -> u64 {
        self.abort_epoch.load(Ordering::Acquire)
    }

    fn retire_observation(&self) {
        // A sampler acquiring the new epoch must also see the new cutoff.
        self.frames.mark_nack_fence();
        self.input_epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn input_epoch(&self) -> u64 {
        self.input_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn issued_by_prior_task(&self, id: &str, current: u64) -> bool {
        matches!(
            self.command_owners.lock().unwrap().get(id),
            Some(CommandOwner::Issued(task_id)) if *task_id < current
        )
    }

    // Never evict: forgetting an earlier use could make a collision look unique.
    // After saturation new IDs stay unknown, but existing IDs can still be invalidated.
    fn reserve_command_ids(&self, updates: &[CommandUpdate], turn: Option<&TurnScope>) {
        const MAX_IDS: usize = 4096;
        const MAX_ID_BYTES: usize = 64;
        let owner = turn.and_then(|scope| scope.task_id);
        let continuation = turn.is_some_and(|scope| scope.continuation);
        let mut owners = self.command_owners.lock().unwrap();
        for update in updates {
            let id = update.command_id();
            if let Some(entry) = owners.get_mut(id) {
                if !continuation || !matches!(entry, CommandOwner::Issued(id) if Some(*id) == owner)
                {
                    *entry = CommandOwner::Ambiguous;
                }
            } else if owners.len() < MAX_IDS && !id.is_empty() && id.len() <= MAX_ID_BYTES {
                let entry = if owner.is_some() && !continuation {
                    CommandOwner::Writing
                } else {
                    CommandOwner::Ambiguous
                };
                owners.insert(id.to_owned(), entry);
            }
        }
    }

    pub(crate) async fn send_for_turn(
        &self,
        updates: Vec<CommandUpdate>,
        wait_for_results: bool,
        times: Option<Arc<TurnCommandTimes>>,
        turn: Option<TurnScope<'_>>,
    ) -> Result<(u64, Option<oneshot::Receiver<CommandBatchOutcome>>)> {
        self.send_batch(updates, wait_for_results, times, turn, None).await
    }

    async fn send_batch(
        &self,
        updates: Vec<CommandUpdate>,
        wait_for_results: bool,
        times: Option<Arc<TurnCommandTimes>>,
        turn: Option<TurnScope<'_>>,
        inspect_owner: Option<&Arc<Self>>,
    ) -> Result<(u64, Option<oneshot::Receiver<CommandBatchOutcome>>)> {
        if updates.is_empty() {
            bail!("computer.commands updates array must not be empty");
        }
        let turn_epoch = turn.as_ref().map(|scope| scope.epoch);
        let epoch = turn_epoch.unwrap_or_else(|| self.abort_epoch());
        self.wait_dc_open().await?;

        let expected_ids: Vec<String> = updates
            .iter()
            .filter(|u| u.is_terminal())
            .map(|u| u.command_id().to_string())
            .collect();
        let has_terminal = !expected_ids.is_empty();
        let register = has_terminal && wait_for_results;
        // Only cleanup already in line ahead of the final notice may drain on close.
        let cleanup = !wait_for_results
            && !self.closed.load(Ordering::Acquire)
            && updates.iter().all(|update| {
                matches!(
                    update,
                    CommandUpdate::Cancelled { .. }
                        | CommandUpdate::Ready {
                            command: CommandPayload::Release {} | CommandPayload::Stop {},
                            ..
                        }
                )
            });
        // Track Begin early for interruption. Claim a standalone discard here too:
        // a later abort must not replace its queued cancellation behind close.
        let early = !register
            && (turn_epoch.is_none()
                || updates.iter().all(|u| {
                    matches!(
                        u,
                        CommandUpdate::Begin { .. } | CommandUpdate::Cancelled { .. }
                    )
                }));
        let mut send = std::pin::pin!(self.until_stopped(self.dc_send_lock.clone().lock_owned()));
        let first = if early {
            let mut begins = self.in_flight_begins.lock().await;
            if turn_epoch.is_some() && self.abort_epoch() != epoch {
                return Err(TurnPreempted.into());
            }
            // Join the send FIFO before publishing Begin to abort. A cooperative
            // yield could otherwise return Pending without queueing. Poll only
            // once here: the current sender may itself need the begins lock.
            let first = futures_util::poll!(tokio::task::unconstrained(send.as_mut()))?;
            Self::track_begins(&mut begins, &updates);
            first
        } else {
            std::task::Poll::Pending
        };

        // Hold `dc_send_lock` across `batch_seq` allocation AND `dc.send_text` so packets
        // ALWAYS hit SCTP stream 0 in strictly consecutive 1-indexed order (1, 2, 3, ...).
        let _guard = match first {
            std::task::Poll::Ready(guard) => guard,
            std::task::Poll::Pending => send.await?,
        };
        if self.closed.load(Ordering::Acquire) && !cleanup {
            bail!("WebRTC session closed before command registration");
        }
        // Decide admission before consuming a sequence number or changing cleanup state.
        // A queued cancellation or release must still be able to use the next number.
        let (begins, registration) = if !early {
            let begins = self.in_flight_begins.lock().await;
            if self.abort_epoch.load(Ordering::Acquire) != epoch {
                return Err(TurnPreempted.into());
            }
            let pending = if register {
                Some(self.pending_batches.lock().await)
            } else {
                None
            };
            if self.closed.load(Ordering::Acquire) && !cleanup {
                bail!("WebRTC session closed before command registration");
            }
            (Some(begins), pending)
        } else {
            (None, None)
        };
        // Order retirement and admission under the same short lock. Never hold
        // it across I/O; previously admitted writes still own their cleanup.
        let batch_seq = {
            let _admission = if let Some(gate) = self.dispatch_gate.get().filter(|_| !cleanup) {
                // Unlike an ordinary preemption, retirement is terminal for this profile.
                let retired = gate.0.lock().map_err(|_| crate::guardian::InputBlocked)?;
                if *retired {
                    return Err(crate::guardian::InputBlocked.into());
                }
                Some(retired)
            } else {
                None
            };
            if !cleanup && turn.as_ref().is_some_and(|scope| {
                scope.input_epoch != self.input_epoch()
                    || scope.policy.generation() != scope.generation
            }) {
                return Err(crate::guardian::InputBlocked.into());
            }
            self.next_batch_seq.fetch_add(1, Ordering::SeqCst)
        };
        let rx = registration.map(|mut pending| {
            let (tx, rx) = oneshot::channel();
            pending.insert(
                batch_seq,
                PendingBatchWaiter {
                    expected_ids,
                    collected_results: Vec::new(),
                    tx,
                    times: times.clone(),
                },
            );
            rx
        });
        if let Some(mut begins) = begins {
            Self::track_begins(&mut begins, &updates);
        }
        {
            // Recorded before sending, so an abort during the send still releases the press.
            let mut press = self.open_press.lock().unwrap();
            for update in &updates {
                if let CommandUpdate::Ready {
                    command_id,
                    command,
                    ..
                } = update
                {
                    match command {
                        CommandPayload::Hold { .. } | CommandPayload::Drag { .. } => {
                            *press = Some(command_id.clone());
                        }
                        CommandPayload::Release {} => *press = None,
                        _ => {}
                    }
                }
            }
        }

        let wire = ServerWireEvent::ComputerCommands { batch_seq, updates };
        let json = serde_json::to_string(&wire)?;
        if json.len() > MAX_DATACHANNEL_EVENT_BYTES {
            if has_terminal && wait_for_results {
                self.pending_batches.lock().await.remove(&batch_seq);
            }
            bail!(
                "computer.commands batch_seq={batch_seq} exceeds 64 KiB ({} bytes)",
                json.len()
            );
        }

        trace!(
            session_id = %self.session_id,
            batch_seq,
            bytes = json.len(),
            "Outbound skydive-events computer.commands"
        );
        self.record_metadata("server_to_client", &json);
        // dc_send_lock serializes reservations through publication. Invalidate a
        // reused ID before the peer can see it; a failed or dropped write proves nothing.
        let ServerWireEvent::ComputerCommands { updates, .. } = &wire else {
            unreachable!()
        };
        self.reserve_command_ids(updates, turn.as_ref());
        if let Some(scope) = &turn {
            scope.attempt.mark_started();
        }
        let sent_at = Instant::now();
        if let Some(owner) = inspect_owner {
            // Only the sampler can abandon a passive inspection. Transfer the FIFO
            // guard before yielding so cancellation never splits an ordered write.
            let owner = Arc::clone(owner);
            tokio::spawn(async move {
                let _fifo = _guard;
                let result = tokio::time::timeout(ICE_DISCONNECT, owner.write_text(json)).await;
                if !matches!(result, Ok(Ok(()))) && !*owner.stop_writes.borrow() {
                    owner.stop_writes.send_replace(true);
                    if let Some(handler) = owner.handler.get().and_then(std::sync::Weak::upgrade) {
                        end_session(&owner, &handler, "inspect_write_failed".into());
                    } else {
                        owner.closed.store(true, Ordering::Release);
                        owner.close_connection().await;
                    }
                }
                result.context("screen inspection write timed out")?
            }).await??;
            return Ok((batch_seq, None));
        }
        if let Err(e) = self.write_text(json).await {
            if has_terminal && wait_for_results {
                self.pending_batches.lock().await.remove(&batch_seq);
            }
            bail!("failed sending computer.commands batch_seq={batch_seq}: {e}");
        }
        if let Some(task_id) = turn.and_then(|scope| scope.task_id) {
            let mut owners = self.command_owners.lock().unwrap();
            for update in updates {
                if let Some(entry @ CommandOwner::Writing) = owners.get_mut(update.command_id()) {
                    *entry = CommandOwner::Issued(task_id);
                }
            }
        }
        if let Some(times) = times {
            let _ = times.sent.set(sent_at);
        }

        Ok((batch_seq, rx))
    }

    pub(crate) async fn send_rtcp_pli(&self) {
        let ssrc = self.remote_video_ssrc.load(Ordering::Acquire);
        if ssrc != 0 && !self.closed.load(Ordering::Acquire) {
            let pli = PictureLossIndication {
                sender_ssrc: 0,
                media_ssrc: ssrc,
            };
            let fir_seq = self.fir_seq.fetch_add(1, Ordering::Relaxed);
            let fir = FullIntraRequest {
                sender_ssrc: 0,
                media_ssrc: ssrc,
                fir: vec![FirEntry {
                    ssrc,
                    sequence_number: fir_seq,
                }],
            };
            if let Err(err) = self
                .pc
                .write_rtcp(&[Box::new(pli), Box::new(fir)])
                .await
            {
                debug!(
                    session_id = %self.session_id,
                    ssrc,
                    error = %err,
                    "write_rtcp(PLI+FIR) failed"
                );
            }
        }
    }

    /// Trigger screen capture (`_inspectorAccess`) + H.264 IDR keyframe on typed-only or static
    /// `Skydive.app` sessions via both RTCP `PLI`+`FIR` and DataChannel `computer.inspect`.
    pub(crate) async fn request_screen_inspect(self: &Arc<Self>) -> Result<()> {
        if *self.stop_writes.borrow() {
            bail!("screen inspection on stopped transport");
        }
        self.send_rtcp_pli().await;
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        self.wait_dc_open().await?;
        // Only reference a picture the client actually sent. On cold start there is none.
        let ntp_ms = self.frames.latest_fresh().map(|f| f.capture_ntp_ms);
        let update = CommandUpdate::Ready {
            command_id: format!("cmd_inspect_{}", &Uuid::new_v4().simple().to_string()[..8]),
            input_video_capture_ntp_ms: ntp_ms,
            command: CommandPayload::Inspect {},
        };
        self.send_batch(vec![update], false, None, None, Some(self)).await?;
        Ok(())
    }

    pub(crate) async fn abort_in_flight(&self) -> Result<()> {
        self.abort_turn(None).await
    }

    pub(crate) async fn abort_turn(&self, expected: Option<u64>) -> Result<()> {
        // A replacement abort must not overtake a prior turn's release or
        // claim its press twice. Keep ownership through the write (or retry
        // bookkeeping), without holding the begins lock across the send FIFO.
        let _cleanup = self.abort_cleanup.lock().await;
        let unfinished: Vec<String> = {
            let mut begins = self.in_flight_begins.lock().await;
            if expected.is_some_and(|epoch| epoch != self.abort_epoch()) {
                return Ok(());
            }
            let mut pending = self.pending_batches.lock().await;
            // Claim pending terminals before queuing their cancellations.
            self.abort_epoch.fetch_add(1, Ordering::AcqRel);
            self.abort_notice.notify_waiters();
            let list: Vec<String> = begins.iter().cloned().collect();
            begins.clear();
            pending.clear();
            list
        };
        let need_release = {
            let mut held = self.last_held_modifiers.lock().await;
            let non_empty = !held.is_empty();
            held.clear();
            let open_press = self.open_press.lock().unwrap().is_some();
            non_empty || open_press
        };

        let mut updates = Vec::new();
        for command_id in unfinished {
            updates.push(CommandUpdate::Cancelled {
                command_id,
                input_video_capture_ntp_ms: None,
            });
        }
        if need_release {
            updates.push(CommandUpdate::Ready {
                command_id: format!("cmd_release_{}", &Uuid::new_v4().simple().to_string()[..8]),
                input_video_capture_ntp_ms: self.frames.latest_unfiltered().map(|f| f.capture_ntp_ms),
                command: CommandPayload::Release {},
            });
        }

        if !updates.is_empty() && self.dc_open.load(Ordering::Acquire) {
            if let Err(err) = self.send_command_updates(updates, false, None).await {
                if need_release {
                    // The release did not go out, so let a later abort try again.
                    *self.open_press.lock().unwrap() = Some(String::new());
                }
                return Err(err);
            }
        }
        Ok(())
    }

    pub(crate) async fn upsert_task(
        &self,
        task: TaskRecord,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        let (rev, events) = {
            let mut store = self.tasks.lock().await;
            store.upsert_task(task, origin_event_id)?
        };
        for ev in &events {
            self.send_wire_event(ev).await?;
        }
        Ok(rev)
    }

    pub(crate) async fn replace_task(
        &self,
        task: TaskRecord,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        let (rev, events) = {
            let mut store = self.tasks.lock().await;
            store.replace_task(task, origin_event_id)?
        };
        for ev in &events {
            self.send_wire_event(ev).await?;
        }
        Ok(rev)
    }

    pub(crate) async fn finish_task(
        &self,
        task_id: u64,
        origin_event_id: Option<String>,
        reason: Option<&str>,
    ) -> Result<Option<u64>> {
        let maybe = {
            let mut store = self.tasks.lock().await;
            store.finish_with_reason(task_id, origin_event_id, reason)?
        };
        if let Some((rev, events)) = maybe {
            for ev in &events {
                self.send_wire_event(ev).await?;
            }
            Ok(Some(rev))
        } else {
            Ok(None)
        }
    }

    pub(crate) async fn delete_task(
        &self,
        task_id: u64,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        let maybe = {
            let mut store = self.tasks.lock().await;
            store.delete_task(task_id, origin_event_id)?
        };
        if let Some((rev, events)) = maybe {
            for ev in &events {
                self.send_wire_event(ev).await?;
            }
            Ok(Some(rev))
        } else {
            Ok(None)
        }
    }

    pub(crate) async fn upsert_file(
        &self,
        file: crate::events::TaskStateFile,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        let (rev, events) = {
            let mut store = self.tasks.lock().await;
            store.upsert_file(file, origin_event_id)?
        };
        for ev in &events {
            self.send_wire_event(ev).await?;
        }
        Ok(rev)
    }

    pub(crate) async fn upsert_markdown_note(
        &self,
        file_id: String,
        owner_task_id: Option<u64>,
        markdown: &str,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        let (rev, events) = {
            let mut store = self.tasks.lock().await;
            store.upsert_markdown_note(file_id, owner_task_id, markdown, origin_event_id)?
        };
        for ev in &events {
            self.send_wire_event(ev).await?;
        }
        Ok(rev)
    }

    pub(crate) async fn delete_file(
        &self,
        file_id: &str,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        let maybe = {
            let mut store = self.tasks.lock().await;
            store.delete_file(file_id, origin_event_id)?
        };
        if let Some((rev, events)) = maybe {
            for ev in &events {
                self.send_wire_event(ev).await?;
            }
            Ok(Some(rev))
        } else {
            Ok(None)
        }
    }

    pub(crate) async fn upsert_item(
        &self,
        item: serde_json::Value,
        origin_event_id: Option<String>,
    ) -> Result<u64> {
        let (rev, events) = {
            let mut store = self.tasks.lock().await;
            store.upsert_item(item, origin_event_id)?
        };
        for ev in &events {
            self.send_wire_event(ev).await?;
        }
        Ok(rev)
    }

    pub(crate) async fn delete_item(
        &self,
        item_id: &str,
        origin_event_id: Option<String>,
    ) -> Result<Option<u64>> {
        let maybe = {
            let mut store = self.tasks.lock().await;
            store.delete_item(item_id, origin_event_id)?
        };
        if let Some((rev, events)) = maybe {
            for ev in &events {
                self.send_wire_event(ev).await?;
            }
            Ok(Some(rev))
        } else {
            Ok(None)
        }
    }

    pub(crate) async fn send_telemetry(
        &self,
        frame_id: u64,
        capture_ntp_ms: i64,
        service: BTreeMap<String, f64>,
        engine: BTreeMap<String, f64>,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
    ) -> Result<()> {
        let totals = match (input_tokens, output_tokens) {
            (Some(i), Some(o)) => Some(FrameTokenTotals {
                input_tokens: i,
                output_tokens: o,
            }),
            _ => None,
        };
        self.send_wire_event(&ServerWireEvent::TelemetryFrame {
            event_id: Some(Uuid::new_v4().to_string()),
            frame_id,
            input_video_capture_ntp_ms: capture_ntp_ms,
            metrics: FrameTelemetryMetrics { service, engine },
            frame_token_totals: totals,
        })
        .await
    }

    pub(crate) async fn send_error(
        &self,
        message: &str,
        code: Option<&str>,
        client_event_id: Option<&str>,
    ) -> Result<()> {
        self.send_wire_event(&ServerWireEvent::Error {
            error: ServerErrorBody {
                message: message.to_string(),
                code: code.map(str::to_string),
                error_type: Some("server_error".to_string()),
                client_event_id: client_event_id.map(str::to_string),
            },
        })
        .await
    }
}

/// Normalize SDP line endings to CRLF (`\r\n`) as required by WebRTC clients (`"\r\na=candidate:"`).
pub fn ensure_crlf_sdp(sdp: &str) -> String {
    let mut out = String::with_capacity(sdp.len() + 64);
    for line in sdp.lines() {
        let clean = line.trim_end_matches('\r');
        if !clean.is_empty() {
            out.push_str(clean);
            out.push_str("\r\n");
        }
    }
    out
}

pub fn build_webrtc_api() -> Result<webrtc::api::API> {
    build_webrtc_api_for_offer_with_mode("", false, None)
}

pub fn build_webrtc_api_for_offer(offer_sdp: &str) -> Result<webrtc::api::API> {
    build_webrtc_api_for_offer_with_mode(offer_sdp, false, None)
}

async fn get_or_bind_loopback_udp_mux(port: u16) -> Result<Arc<UDPMuxDefault>> {
    static MUX_REGISTRY: OnceLock<tokio::sync::Mutex<HashMap<u16, Arc<UDPMuxDefault>>>> =
        OnceLock::new();
    let registry = MUX_REGISTRY.get_or_init(|| tokio::sync::Mutex::new(HashMap::new()));
    let mut guard = registry.lock().await;
    if let Some(existing) = guard.get(&port) {
        return Ok(Arc::clone(existing));
    }
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let sock = tokio::net::UdpSocket::bind(addr)
        .await
        .with_context(|| format!("failed binding WebRTC loopback UDP mux on {addr}"))?;
    let mux = UDPMuxDefault::new(UDPMuxParams::new(sock));
    info!(%addr, "bound fixed WebRTC loopback UDP mux socket");
    guard.insert(port, Arc::clone(&mux));
    Ok(mux)
}

/// Build a `webrtc::api::API` restricted strictly to `audio/opus` (48 kHz/2) and `video/H264` (90000 Hz)
/// so clients requiring Opus + H.264 never negotiate VP8/VP9,
/// while enabling `127.0.0.1` loopback ICE candidates, filtering out un-scoped IPv6 link-local `fe80::` addresses,
/// and extending ICE `Checking` lifetime to 1 hour on pre-warmed `WebRTCReservation` (`instant_connect = true`).
pub fn build_webrtc_api_for_offer_with_mode(
    offer_sdp: &str,
    is_reservation: bool,
    udp_mux: Option<Arc<UDPMuxDefault>>,
) -> Result<webrtc::api::API> {
    build_webrtc_api_inner(offer_sdp, is_reservation, udp_mux, false)
}

/// Client API that gathers only `127.0.0.1`, for a simulator on the server's machine.
pub(crate) fn build_loopback_webrtc_api() -> Result<webrtc::api::API> {
    build_webrtc_api_inner("", false, None, true)
}

fn build_webrtc_api_inner(
    offer_sdp: &str,
    is_reservation: bool,
    udp_mux: Option<Arc<UDPMuxDefault>>,
    loopback_only: bool,
) -> Result<webrtc::api::API> {
    let mut m = MediaEngine::default();

    let mut rtpmaps: Vec<(u8, String)> = Vec::new();
    let mut fmtps: HashMap<u8, String> = HashMap::new();
    for raw_line in offer_sdp.lines() {
        let line = raw_line.trim();
        if let Some(rest) = line.strip_prefix("a=rtpmap:") {
            if let Some((pt_str, codec_str)) = rest.split_once(' ') {
                if let Ok(pt) = pt_str.trim().parse::<u8>() {
                    rtpmaps.push((pt, codec_str.trim().to_string()));
                }
            }
        } else if let Some(rest) = line.strip_prefix("a=fmtp:") {
            if let Some((pt_str, fmtp_str)) = rest.split_once(' ') {
                if let Ok(pt) = pt_str.trim().parse::<u8>() {
                    fmtps.insert(pt, fmtp_str.trim().to_string());
                }
            }
        }
    }

    let mut used_audio_pts = BTreeSet::new();
    for (pt, codec) in &rtpmaps {
        if codec.to_ascii_lowercase().starts_with("opus/48000") {
            let fmtp = fmtps
                .get(pt)
                .cloned()
                .unwrap_or_else(|| "minptime=10;useinbandfec=1".to_string());
            m.register_codec(
                RTCRtpCodecParameters {
                    capability: RTCRtpCodecCapability {
                        mime_type: MIME_TYPE_OPUS.to_owned(),
                        clock_rate: 48_000,
                        channels: 2,
                        sdp_fmtp_line: fmtp,
                        rtcp_feedback: Vec::new(),
                    },
                    payload_type: *pt,
                    ..Default::default()
                },
                RTPCodecType::Audio,
            )?;
            used_audio_pts.insert(*pt);
        }
    }
    if !used_audio_pts.contains(&111) {
        m.register_codec(
            RTCRtpCodecParameters {
                capability: RTCRtpCodecCapability {
                    mime_type: MIME_TYPE_OPUS.to_owned(),
                    clock_rate: 48_000,
                    channels: 2,
                    sdp_fmtp_line: "minptime=10;useinbandfec=1".to_owned(),
                    rtcp_feedback: Vec::new(),
                },
                payload_type: 111,
                ..Default::default()
            },
            RTPCodecType::Audio,
        )?;
    }

    let video_rtcp_feedback = vec![
        RTCPFeedback {
            typ: "goog-remb".to_owned(),
            parameter: String::new(),
        },
        RTCPFeedback {
            typ: "ccm".to_owned(),
            parameter: "fir".to_owned(),
        },
        RTCPFeedback {
            typ: "nack".to_owned(),
            parameter: String::new(),
        },
        RTCPFeedback {
            typ: "nack".to_owned(),
            parameter: "pli".to_owned(),
        },
    ];

    let mut used_video_pts = BTreeSet::new();
    for (pt, codec) in &rtpmaps {
        if codec.to_ascii_lowercase().starts_with("h264/90000") {
            let fmtp = fmtps.get(pt).cloned().unwrap_or_else(|| {
                "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f".to_string()
            });
            m.register_codec(
                RTCRtpCodecParameters {
                    capability: RTCRtpCodecCapability {
                        mime_type: MIME_TYPE_H264.to_owned(),
                        clock_rate: 90_000,
                        channels: 0,
                        sdp_fmtp_line: fmtp,
                        rtcp_feedback: video_rtcp_feedback.clone(),
                    },
                    payload_type: *pt,
                    ..Default::default()
                },
                RTPCodecType::Video,
            )?;
            used_video_pts.insert(*pt);
        }
    }

    for (pt, fmtp) in [
        (
            102u8,
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42001f",
        ),
        (
            125u8,
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
        ),
        (
            108u8,
            "level-asymmetry-allowed=1;packetization-mode=0;profile-level-id=42e01f",
        ),
        (
            127u8,
            "level-asymmetry-allowed=1;packetization-mode=0;profile-level-id=42001f",
        ),
        (
            123u8,
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=640032",
        ),
        (
            114u8,
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=640c1f",
        ),
    ] {
        if !used_video_pts.contains(&pt) {
            m.register_codec(
                RTCRtpCodecParameters {
                    capability: RTCRtpCodecCapability {
                        mime_type: MIME_TYPE_H264.to_owned(),
                        clock_rate: 90_000,
                        channels: 0,
                        sdp_fmtp_line: fmtp.to_owned(),
                        rtcp_feedback: video_rtcp_feedback.clone(),
                    },
                    payload_type: pt,
                    ..Default::default()
                },
                RTPCodecType::Video,
            )?;
        }
    }

    let mut registry = Registry::new();
    registry = register_default_interceptors(registry, &mut m)?;

    let mut setting_engine = SettingEngine::default();
    setting_engine.set_include_loopback_candidate(true);
    if let Some(mux) = udp_mux {
        setting_engine.set_udp_network(UDPNetwork::Muxed(mux));
        // Restrict gathered host candidates to 127.0.0.1 so SSH-tunneled clients connect straight to the loopback mux port.
        setting_engine.set_ip_filter(Box::new(|ip| ip == IpAddr::V4(Ipv4Addr::LOCALHOST)));
    } else if loopback_only {
        setting_engine.set_ip_filter(Box::new(|ip| ip == IpAddr::V4(Ipv4Addr::LOCALHOST)));
    } else {
        setting_engine.set_ip_filter(Box::new(|ip| match ip {
            std::net::IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) != 0xfe80,
            std::net::IpAddr::V4(_) => true,
        }));
    }
    let failed_timeout = if is_reservation {
        Duration::from_secs(3600)
    } else {
        Duration::from_secs(120)
    };
    setting_engine.set_ice_timeouts(
        Some(ICE_DISCONNECT),
        Some(failed_timeout),
        Some(ICE_KEEPALIVE),
    );

    Ok(APIBuilder::new()
        .with_media_engine(m)
        .with_interceptor_registry(registry)
        .with_setting_engine(setting_engine)
        .build())
}

/// Accept a `SkydiveAppBootstrap` WebRTC SDP offer, spawn all media/DataChannel workers,
/// wait for local ICE candidate gathering to finish inline, and return `(session_id, crlf_answer_sdp)`.
pub async fn accept_webrtc_session(
    offer_sdp: String,
    offer_meta: BootstrapSessionOffer,
    config: &GatewayConfig,
    backend: Arc<dyn SkyBridgeAgentBackend>,
) -> Result<(String, String)> {
    accept_webrtc_session_with_ice_scope(offer_sdp, offer_meta, config, backend, false).await
}

pub(crate) async fn accept_webrtc_session_with_ice_scope(
    offer_sdp: String,
    offer_meta: BootstrapSessionOffer,
    config: &GatewayConfig,
    backend: Arc<dyn SkyBridgeAgentBackend>,
    loopback_only: bool,
) -> Result<(String, String)> {
    let udp_mux = match config.udp_mux_port {
        Some(port) => Some(get_or_bind_loopback_udp_mux(port).await?),
        None => None,
    };
    let api = build_webrtc_api_inner(&offer_sdp, offer_meta.instant_connect, udp_mux, loopback_only)?;

    let ice_servers = if config.ice_urls.is_empty() {
        Vec::new()
    } else {
        vec![RTCIceServer {
            urls: config.ice_urls.clone(),
            ..Default::default()
        }]
    };

    let pc = Arc::new(
        api.new_peer_connection(RTCConfiguration {
            ice_servers,
            ..Default::default()
        })
        .await?,
    );

    // 1. Pre-negotiated DataChannel `"skydive-events"` (`negotiated = true, id = 0, ordered = true`).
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

    // 2. Outbound 48 kHz stereo Opus track (`sendrecv`) added BEFORE `set_remote_description`.
    let audio_track = Arc::new(TrackLocalStaticSample::new(
        RTCRtpCodecCapability {
            mime_type: MIME_TYPE_OPUS.to_owned(),
            clock_rate: 48_000,
            channels: 2,
            sdp_fmtp_line: "minptime=10;useinbandfec=1".to_owned(),
            rtcp_feedback: Vec::new(),
        },
        "sky-bridge-voice".to_owned(),
        "sky-bridge-server".to_owned(),
    ));
    let rtp_sender = pc
        .add_track(Arc::clone(&audio_track) as Arc<dyn TrackLocal + Send + Sync>)
        .await?;

    // Drain incoming RTCP packets on the audio sender so WebRTC internal buffers never stall.
    tokio::spawn(async move {
        let mut rtcp_buf = vec![0u8; 1500];
        while rtp_sender.read(&mut rtcp_buf).await.is_ok() {}
    });

    let session_id = format!("sess_{}", &Uuid::new_v4().simple().to_string()[..16]);
    // Protocol state-echo rules:
    // - Echo `Some(revision)` iff Offer requested `state_snapshot` or `state_checkpoint`; omit (`None`) otherwise!
    // - Echo `history` verbatim iff Offer requested `history`; omit (`None`) otherwise!
    let requested_state_revision: Option<u64> = offer_meta
        .state_snapshot
        .as_ref()
        .map(|s| s.revision)
        .or_else(|| offer_meta.state_checkpoint.as_ref().map(|c| c.revision));
    let requested_history = offer_meta.history.clone();
    let task_store = TaskStateStore::new_with_checkpoint(
        offer_meta.state_snapshot.as_ref(),
        offer_meta.state_checkpoint.as_ref().map(|c| c.revision),
    );

    let initial_video_ssrc = parse_offer_video_ssrc(&offer_sdp).unwrap_or(0);
    let inner = Arc::new(SessionInner {
        session_id: session_id.clone(),
        metadata: ChannelCapture::configured(&session_id),
        frames: FrameBuffer::new(),
        dc: Arc::clone(&dc),
        dc_open: AtomicBool::new(false),
        dc_open_notify: Notify::new(),
        dc_send_lock: Arc::new(Mutex::new(())),
        handler: OnceLock::new(),
        stop_writes: tokio::sync::watch::channel(false).0,
        #[cfg(test)]
        stall_write: false,
        #[cfg(test)]
        capture_writes: None,
        dispatch_gate: OnceLock::new(),
        next_batch_seq: AtomicU64::new(1), // 1-indexed
        command_owners: StdMutex::default(),
        pending_batches: Mutex::new(HashMap::new()),
        in_flight_begins: Mutex::new(BTreeSet::new()),
        abort_cleanup: Mutex::new(()),
        abort_epoch: AtomicU64::new(0),
        input_epoch: AtomicU64::new(0),
        abort_notice: Notify::new(),
        last_held_modifiers: Mutex::new(Vec::new()),
        open_press: StdMutex::new(None),
        tasks: Mutex::new(task_store),
        pc: Arc::clone(&pc),
        remote_video_ssrc: AtomicU32::new(initial_video_ssrc),
        fir_seq: AtomicU8::new(1),
        closed: AtomicBool::new(false),
    });

    let handle = SessionHandle {
        inner: Arc::clone(&inner),
    };

    let handler = backend
        .on_session_started(session_id.clone(), offer_meta, handle.clone())
        .await?;

    let _ = inner.handler.set(Arc::downgrade(&handler));
    let mut setup = SessionSetup {
        inner: Arc::clone(&inner),
        handler: Arc::clone(&handler),
        finished: false,
    };

    // 3. Keep the outbound audio track alive with silence. SkyBridge never speaks.
    spawn_silent_audio(Arc::clone(&inner), audio_track);

    // 4. Register remote RTP track handlers (`audio/opus` & `video/H264`).
    {
        let inner_tracks = Arc::clone(&inner);
        let handler_tracks = Arc::clone(&handler);
        pc.on_track(Box::new(move |track, _receiver, _transceiver| {
            let inner_t = Arc::clone(&inner_tracks);
            let handler_t = Arc::clone(&handler_tracks);
            Box::pin(async move {
                let mime = track.codec().capability.mime_type.clone();
                debug!(session_id = %inner_t.session_id, mime = %mime, "Remote WebRTC RTP track started");
                if mime.eq_ignore_ascii_case(MIME_TYPE_OPUS) {
                    info!(
                        stage = "microphone_started",
                        unix_ms = unix_now_ms(),
                        session_id = %inner_t.session_id,
                        "first microphone audio arrived"
                    );
                    tokio::spawn(run_inbound_opus_worker(track, inner_t, handler_t));
                } else if mime.eq_ignore_ascii_case(MIME_TYPE_H264) {
                    info!(stage = "screen_rtp_started", session_id = %inner_t.session_id, "First H.264 packet received");
                    inner_t
                        .remote_video_ssrc
                        .store(track.ssrc(), Ordering::Release);
                    inner_t.send_rtcp_pli().await;
                    tokio::spawn(run_inbound_h264_worker(track, inner_t, handler_t));
                }
            })
        }));
    }

    // 5. Register PeerConnection state monitor for clean `on_closed` notification.
    {
        let inner_state = Arc::clone(&inner);
        let handler_state = Arc::clone(&handler);
        pc.on_peer_connection_state_change(Box::new(move |state: RTCPeerConnectionState| {
            let inner_s = Arc::clone(&inner_state);
            let handler_s = Arc::clone(&handler_state);
            Box::pin(async move {
                info!(
                    stage = "connection_state",
                    unix_ms = unix_now_ms(),
                    session_id = %inner_s.session_id,
                    ?state,
                    "WebRTC PeerConnection state changed"
                );
                if state == RTCPeerConnectionState::Connected
                    && inner_s.frames.latest_unfiltered().is_none()
                {
                    inner_s.send_rtcp_pli().await;
                }
                if matches!(
                    state,
                    RTCPeerConnectionState::Closed
                        | RTCPeerConnectionState::Failed
                        | RTCPeerConnectionState::Disconnected
                ) {
                    end_session(&inner_s, &handler_s, format!("{state:?}"));
                }
            })
        }));
    }

    // 6. Register DataChannel `id=0` `on_open` -> immediate `session.created` + `ClientEvent::SessionReady`.
    {
        let inner_open = Arc::clone(&inner);
        let handler_open = Arc::clone(&handler);
        let sid = session_id.clone();
        dc.on_open(Box::new(move || {
            let inner_o = Arc::clone(&inner_open);
            let handler_o = Arc::clone(&handler_open);
            let sid_o = sid.clone();
            let history_o = requested_history.clone();
            Box::pin(async move {
                let window_index = history_o.as_ref().map(|_| 0);
                let created = ServerWireEvent::SessionCreated {
                    session: BootstrapAnswerSessionWire {
                        id: sid_o,
                        state_revision: requested_state_revision,
                        history: history_o,
                        window_index,
                    },
                };
                if let Err(e) = inner_o.send_wire_event_already_open(&created).await {
                    warn!(session_id = %inner_o.session_id, error = %e, "Failed sending session.created");
                    return;
                }
                info!(
                    stage = "session_ready",
                    unix_ms = unix_now_ms(),
                    session_id = %inner_o.session_id,
                    ?requested_state_revision,
                    "DataChannel dcid=0 opened; sent session.created"
                );
                if inner_o.closed.load(Ordering::Acquire) {
                    return;
                }
                inner_o.dc_open.store(true, Ordering::Release);
                inner_o.dc_open_notify.notify_waiters();
                if inner_o.frames.latest_unfiltered().is_none() {
                    inner_o.send_rtcp_pli().await;
                }
                if let Err(e) = handler_o.on_event(ClientEvent::SessionReady).await {
                    warn!(session_id = %inner_o.session_id, error = %e, "on_event(SessionReady) error");
                }
            })
        }));
    }

    // 7. Register DataChannel `id=0` `on_message` -> parse all 9 ClientWireEvents.
    {
        let inner_msg = Arc::clone(&inner);
        let handler_msg = Arc::clone(&handler);
        dc.on_message(Box::new(move |msg: DataChannelMessage| {
            let inner_m = Arc::clone(&inner_msg);
            let handler_m = Arc::clone(&handler_msg);
            Box::pin(async move {
                if handle_datachannel_message(&inner_m, &handler_m, msg).await.is_err() {
                    warn!(session_id = %inner_m.session_id, "Error handling client DataChannel event");
                }
            })
        }));
    }

    // 7b. Register DataChannel `id=0` `on_close` so clean client disconnect triggers `on_closed`
    // immediately without waiting for ICE consent timeout (releases active backend sessions promptly).
    {
        let inner_close = Arc::clone(&inner);
        let handler_close = Arc::clone(&handler);
        dc.on_close(Box::new(move || {
            let inner_c = Arc::clone(&inner_close);
            let handler_c = Arc::clone(&handler_close);
            Box::pin(async move {
                end_session(&inner_c, &handler_c, "datachannel_closed".to_owned());
            })
        }));
    }

    // 8. Apply client SDP Offer, create SDP Answer, and await full inline ICE candidate gathering.
    let remote_offer = RTCSessionDescription::offer(offer_sdp)?;
    pc.set_remote_description(remote_offer).await?;

    let answer = pc.create_answer(None).await?;
    let mut gather_complete = pc.gathering_complete_promise().await;
    pc.set_local_description(answer).await?;
    let _ = tokio::time::timeout(Duration::from_secs(5), gather_complete.recv()).await;

    let local_desc = pc
        .local_description()
        .await
        .ok_or_else(|| anyhow!("missing local SDP description after set_local_description"))?;
    let answer_sdp = ensure_crlf_sdp(&local_desc.sdp);

    if !answer_sdp.contains("\r\na=candidate:") {
        bail!("generated WebRTC Answer SDP did not contain inline `\\r\\na=candidate:`");
    }

    setup.finished = true;
    Ok((session_id, answer_sdp))
}

/// Closes a session that the backend already knows about if its setup fails, or if the client goes
/// away before setup ends and the request is dropped.
struct SessionSetup {
    inner: Arc<SessionInner>,
    handler: Arc<dyn SkyBridgeSessionHandler>,
    finished: bool,
}

impl Drop for SessionSetup {
    fn drop(&mut self) {
        if !self.finished {
            end_session(&self.inner, &self.handler, "setup_failed".to_owned());
        }
    }
}

/// Ends a session once, whichever of its callbacks notices first.
///
/// This runs in its own task because closing the connection from inside one of its callbacks makes
/// it wait for that same callback.
fn end_session(
    inner: &Arc<SessionInner>,
    handler: &Arc<dyn SkyBridgeSessionHandler>,
    reason: String,
) {
    if inner.closed.swap(true, Ordering::AcqRel) {
        return;
    }
    let inner = Arc::clone(inner);
    let handler = Arc::clone(handler);
    tokio::spawn(async move {
        inner.pending_batches.lock().await.clear();
        inner.close_connection().await;
        let _ = handler.on_closed(reason).await;
    });
}

async fn handle_datachannel_message(
    inner: &Arc<SessionInner>,
    handler: &Arc<dyn SkyBridgeSessionHandler>,
    msg: DataChannelMessage,
) -> Result<()> {
    if msg.data.len() > MAX_DATACHANNEL_EVENT_BYTES {
        bail!("client DataChannel frame exceeded 64 KiB ({} B)", msg.data.len());
    }
    let text = std::str::from_utf8(&msg.data)?;
    trace!(session_id = %inner.session_id, bytes = text.len(), "Inbound skydive-events frame");
    inner.record_metadata("client_to_server", text);
    let wire: ClientWireEvent = serde_json::from_str(text)
        .map_err(|_| anyhow!("invalid client DataChannel event"))?;

    match wire {
        ClientWireEvent::InputTextAppend {
            event_id,
            text,
            source,
            submission_id,
            state_revision,
        } => {
            // Mandatory `input.accepted` receipt with `"delivery": "inference_transport"`.
            let receipt = ServerWireEvent::InputAccepted {
                delivery: "inference_transport".to_string(),
                client_event_id: event_id.clone(),
                submission_id: submission_id.clone(),
            };
            inner.send_wire_event(&receipt).await?;

            handler
                .on_event(ClientEvent::TextPrompt {
                    event_id,
                    text,
                    source,
                    submission_id,
                    state_revision,
                })
                .await?;
        }
        ClientWireEvent::ComputerCommandResults {
            event_id,
            batch_seq,
            results,
            held_modifiers,
        } => {
            if results.iter().any(|item| {
                item.status == "interrupted" || item.code.as_deref() == Some("stale_context")
            }) {
                inner.retire_observation();
            }
            let mut effective_batch_seq = batch_seq;
            {
                let mut held = inner.last_held_modifiers.lock().await;
                if !held_modifiers.is_empty() {
                    held.clone_from(&held_modifiers);
                }
                let mut pending = inner.pending_batches.lock().await;
                let matched_seq = if batch_seq != 0 && pending.contains_key(&batch_seq) {
                    Some(batch_seq)
                } else if batch_seq == 0 {
                    pending
                        .iter()
                        // Only legacy peers omit the sequence.
                        .find(|(_, waiter)| {
                            results.iter().any(|r| {
                                waiter
                                    .expected_ids
                                    .iter()
                                    .any(|exp| exp == &r.command_id)
                            })
                        })
                        .map(|(&seq, _)| seq)
                } else {
                    None
                };

                if let Some(seq) = matched_seq {
                    if batch_seq == 0 {
                        effective_batch_seq = seq;
                    }
                    // Drop conflicting evidence before a skip can disarm cleanup.
                    // The closed receiver marks outstanding actions uncertain.
                    if pending.get_mut(&seq).is_some_and(|waiter| {
                        !waiter.collect_consistent_results(&results)
                    }) {
                        pending.remove(&seq);
                    }
                    let should_complete = if let Some(waiter) = pending.get_mut(&seq) {
                        // Unrelated receipts cannot cancel cleanup for an open press.
                        if results.iter().any(|item| waiter.expected_ids.contains(&item.command_id)) {
                            if held_modifiers.is_empty() {
                                held.clear();
                            }
                            let mut press = inner.open_press.lock().unwrap();
                            if press.as_ref().is_some_and(|id| waiter.expected_ids.contains(id)) {
                                forget_skipped_press(&mut press, &results);
                            }
                        }
                        if let Some(times) = &waiter.times {
                            let _ = times.result.set(Instant::now());
                        }

                        // A clean "skipped"/"failed" item is already a known, non-ambiguous
                        // outcome (see `has_uncertain_effects`); it must not cut off collection
                        // for a still-outstanding sibling in the same batch. Only a genuinely
                        // unrecognized status justifies releasing the batch early.
                        let has_abort_status = waiter.collected_results.iter().any(|r| {
                            !r.status.is_empty()
                                && r.status != "succeeded"
                                && r.status != "completed"
                                && r.status != "ok"
                                && r.status != "skipped"
                                && r.status != "failed"
                        });
                        let all_expected_received = waiter.expected_ids.iter().all(|exp| {
                            waiter
                                .collected_results
                                .iter()
                                .any(|r| &r.command_id == exp)
                        });
                        // A numbered move + click may arrive one result at a time.
                        // Keep only clean partial acknowledgments open, under the
                        // original deadline. Never reissue the batch.
                        let split = !results.is_empty()
                            && results.iter().all(|r| {
                                waiter.expected_ids.contains(&r.command_id) && r.code.is_none()
                            });
                        (batch_seq != 0 && !split) || has_abort_status || all_expected_received
                    } else {
                        false
                    };

                    if should_complete {
                        if let Some(waiter) = pending.remove(&seq) {
                            let outcome = CommandBatchOutcome {
                                event_id: event_id.clone(),
                                batch_seq: seq,
                                results: waiter.collected_results,
                                held_modifiers: held_modifiers.clone(),
                            };
                            let _ = waiter.tx.send(outcome);
                        }
                    }
                }
            }
            handler
                .on_event(ClientEvent::CommandResults {
                    event_id,
                    batch_seq: effective_batch_seq,
                    results,
                    held_modifiers,
                })
                .await?;
        }
        ClientWireEvent::ComputerInputNack {
            event_id,
            held_modifiers,
            ..
        } => {
            inner.retire_observation();
            *inner.last_held_modifiers.lock().await = held_modifiers.clone();
            handler
                .on_event(ClientEvent::InputNack {
                    event_id,
                    held_modifiers,
                })
                .await?;
        }
        ClientWireEvent::AudioClear {} => {
            handler.on_event(ClientEvent::AudioClear).await?;
        }
        ClientWireEvent::ToolResultSubmit {
            event_id,
            call_id,
            output,
        } => {
            handler
                .on_event(ClientEvent::ToolResult {
                    event_id,
                    call_id,
                    output,
                })
                .await?;
        }
        ClientWireEvent::TelemetryReport { event_id, records } => {
            handler
                .on_event(ClientEvent::TelemetryReport { event_id, records })
                .await?;
        }
        ClientWireEvent::Error {
            event_id,
            observed_at_ntp_ms,
            code,
            command_id,
            message,
        } => {
            warn!(
                session_id = %inner.session_id,
                "Skydive client reported protocol error"
            );
            handler
                .on_event(ClientEvent::PeerError {
                    event_id,
                    observed_at_ntp_ms,
                    code,
                    command_id,
                    message,
                })
                .await?;
        }
        ClientWireEvent::SessionClose { .. } => {
            info!(
                session_id = %inner.session_id,
                "Skydive client sent graceful session.close"
            );
            close_with_notice(inner, SessionCloseReason::ClientClosed, Some(handler.clone()))
                .await?;
        }
        ClientWireEvent::ComputerInspectStarted { .. } => {
            debug!(
                session_id = %inner.session_id,
                "Skydive client started screen inspection"
            );
            inner.send_rtcp_pli().await;
        }
        ClientWireEvent::MemoryUpdated {
            event_id,
            update_id,
            revision,
            outcome,
        } => {
            handler
                .on_event(ClientEvent::MemoryUpdated {
                    event_id,
                    update_id,
                    revision,
                    outcome,
                })
                .await?;
        }
        ClientWireEvent::MemoryHistoryPage { .. }
        | ClientWireEvent::MemoryAttachmentChunk { .. }
        | ClientWireEvent::MemoryAttachmentUnavailable { .. }
        | ClientWireEvent::Unknown => {}
    }
    Ok(())
}

fn channel_metadata(ts_us: u64, direction: &'static str, raw_json: &str) -> serde_json::Value {
    // Only canonical event names may leave the process; unknown names are untrusted too.
    let names = known_event_names(direction).unwrap_or_default();
    let parsed = serde_json::from_str::<serde_json::Value>(raw_json).ok();
    let kind = parsed
        .as_ref()
        .and_then(|value| value.get("type"))
        .and_then(|name| name.as_str())
        .and_then(|name| names.iter().copied().find(|&known| known == name))
        .unwrap_or("unknown");
    let mut event = serde_json::json!({"type": kind});
    if matches!(kind, "computer.commands" | "computer.command.results") {
        // A plain counter. Anything but an unsigned integer is left out.
        let batch_seq = parsed
            .as_ref()
            .and_then(|value| value.get("batch_seq"))
            .and_then(|seq| seq.as_u64());
        if let Some(batch_seq) = batch_seq {
            event["batch_seq"] = batch_seq.into();
        }
    }
    serde_json::json!({
        "ts_unix_us": ts_us,
        "direction": direction,
        "bytes": raw_json.len(),
        "event": event,
    })
}

/// A skipped press never ran, so nothing needs releasing.
fn forget_skipped_press(open_press: &mut Option<String>, results: &[CommandResultItem]) {
    if results
        .iter()
        .any(|r| r.status == "skipped" && open_press.as_ref() == Some(&r.command_id))
    {
        *open_press = None;
    }
}

#[cfg(test)]
#[test]
fn confirmed_press_stays_open_until_skipped_or_released() {
    let result = |id: &str, status: &str| CommandResultItem {
        command_id: id.to_owned(),
        status: status.to_owned(),
        timestamp: 0.0,
        code: None,
        output: None,
    };
    let mut press = Some("drag".to_owned());
    forget_skipped_press(&mut press, &[result("drag", "succeeded")]);
    forget_skipped_press(&mut press, &[result("other", "skipped")]);
    assert_eq!(press.as_deref(), Some("drag"));
    forget_skipped_press(&mut press, &[result("drag", "skipped")]);
    assert_eq!(press, None);
}

type MetadataSender = std::sync::mpsc::SyncSender<MetadataRow>;

static CAPTURE: std::sync::LazyLock<Arc<CaptureControl>> = std::sync::LazyLock::new(Default::default);

/// Metadata capture in this process. Sessions hosted elsewhere are not covered.
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct ChannelCaptureStatus {
    /// A directory was configured at launch. It may still turn out not to be writable.
    pub available: bool,
    pub recording: bool,
    /// Session files created since the last start.
    pub files: u64,
    /// At least one session since the last start lost rows or could not be recorded.
    pub incomplete: bool,
}

pub fn channel_capture_status() -> ChannelCaptureStatus {
    let available = metadata_dir().is_some();
    let state = CAPTURE.state.read().unwrap();
    ChannelCaptureStatus {
        available,
        recording: available && state.recording,
        files: state.run.files.load(Ordering::Relaxed),
        incomplete: state.run.incomplete.load(Ordering::Relaxed),
    }
}

/// Stopping ends capture for every open session. Starting covers only sessions created
/// afterwards, and records nothing unless a directory was configured at launch.
pub fn set_channel_capture(recording: bool) {
    CAPTURE.set_recording(recording);
}

fn metadata_dir() -> Option<String> {
    std::env::var("SKY_BRIDGE_CHANNEL_METADATA_DIR")
        .ok()
        .filter(|dir| !dir.trim().is_empty())
}

#[derive(Default)]
struct CaptureControl {
    state: std::sync::RwLock<CaptureState>,
}

struct CaptureState {
    recording: bool,
    /// Replaced on every start, so a session from an earlier run can never resume
    /// and pair rows across the gap.
    run: Arc<CaptureRun>,
}

impl Default for CaptureState {
    fn default() -> Self {
        Self { recording: true, run: Default::default() }
    }
}

#[derive(Default)]
struct CaptureRun {
    files: AtomicU64,
    incomplete: AtomicBool,
}

impl CaptureControl {
    fn set_recording(&self, recording: bool) {
        let mut state = self.state.write().unwrap();
        if recording && !state.recording {
            state.run = Default::default();
        }
        state.recording = recording;
    }
}

impl CaptureState {
    fn admits(&self, run: &Arc<CaptureRun>) -> bool {
        self.recording && Arc::ptr_eq(&self.run, run)
    }
}

struct ChannelCapture {
    control: Arc<CaptureControl>,
    target: Arc<MetadataTarget>,
    sender: StdMutex<Option<MetadataSender>>,
}

struct MetadataTarget {
    run: Arc<CaptureRun>,
    path: std::path::PathBuf,
    file: OnceLock<std::io::Result<std::fs::File>>,
    failed: AtomicBool,
}

struct MetadataRow {
    target: Arc<MetadataTarget>,
    line: Vec<u8>,
}

impl MetadataRow {
    // One worker owns all file operations, including opening each session file.
    fn append(&self) -> std::io::Result<()> {
        use std::io::Write;
        let mut file = self.target.file.get_or_init(|| {
            let path = &self.target.path;
            std::fs::create_dir_all(path.parent().unwrap())?;
            let mut options = std::fs::OpenOptions::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.create_new(true).write(true).open(path)?;
            self.target.run.files.fetch_add(1, Ordering::Relaxed);
            Ok(file)
        }).as_ref().map_err(|err| err.kind())?;
        file.write_all(&self.line)
    }
}

impl ChannelCapture {
    fn configured(session_id: &str) -> Option<Self> {
        let dir = metadata_dir()?;
        static WRITER: OnceLock<Option<MetadataSender>> = OnceLock::new();
        let sender = WRITER.get_or_init(|| {
            let (tx, rx) = std::sync::mpsc::sync_channel::<MetadataRow>(256);
            let started = std::thread::Builder::new().name("channel-metadata".into()).spawn(move || {
                for row in rx {
                    if !row.target.failed.load(Ordering::Acquire) && row.append().is_err() {
                        row.target.failed.store(true, Ordering::Release);
                        row.target.run.incomplete.store(true, Ordering::Relaxed);
                        warn!("Channel metadata write failed; session capture stopped");
                    }
                }
            });
            if started.is_err() {
                warn!("Cannot start channel metadata writer");
                return None;
            }
            Some(tx)
        });
        let Some(sender) = sender else {
            CAPTURE.state.read().unwrap().run.incomplete.store(true, Ordering::Relaxed);
            return None;
        };
        Self::new(dir.as_ref(), session_id, sender.clone(), &CAPTURE)
    }

    /// `None` while capture is stopped. That session stays unrecorded after a later start.
    fn new(
        dir: &std::path::Path,
        session_id: &str,
        sender: MetadataSender,
        control: &Arc<CaptureControl>,
    ) -> Option<Self> {
        let run = {
            let state = control.state.read().unwrap();
            state.recording.then(|| state.run.clone())?
        };
        Some(Self {
            control: control.clone(),
            target: Arc::new(MetadataTarget {
                run,
                path: dir.join(format!("channel_metadata_{session_id}.jsonl")),
                file: OnceLock::new(),
                failed: AtomicBool::new(false),
            }),
            sender: StdMutex::new(Some(sender)),
        })
    }

    fn record(&self, direction: &'static str, raw_json: &str) {
        if self.target.failed.load(Ordering::Acquire)
            || !self.control.state.read().unwrap().admits(&self.target.run)
            || self.sender.lock().unwrap().is_none()
        {
            return;
        }
        let ts_us = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_micros() as u64;
        let Ok(mut line) = serde_json::to_vec(&channel_metadata(ts_us, direction, raw_json)) else {
            return;
        };
        line.push(b'\n');
        // Serialize admission only. Stop on overflow rather than silently pairing
        // later replies across a hole. Already queued rows can still drain.
        let mut sender = self.sender.lock().unwrap();
        // Held through the send, so no row is admitted once a stop has returned.
        let state = self.control.state.read().unwrap();
        if !state.admits(&self.target.run) {
            return;
        }
        let Some(tx) = sender.as_ref() else { return };
        if tx.try_send(MetadataRow { target: self.target.clone(), line }).is_err() {
            self.target.run.incomplete.store(true, Ordering::Relaxed);
            *sender = None;
            drop(state);
            drop(sender);
            warn!("Channel metadata queue unavailable; session capture stopped");
        }
    }
}

fn spawn_silent_audio(
    inner: Arc<SessionInner>,
    audio_track: Arc<TrackLocalStaticSample>,
) {
    tokio::spawn(async move {
        let Ok(mut encoder) = OpusStereo48kEncoder::new() else {
            warn!(session_id = %inner.session_id, "Failed initializing OpusStereo48kEncoder");
            return;
        };
        let mut ticker = tokio::time::interval(Duration::from_millis(20));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let samples_per_packet = OPUS_20MS_FRAMES_48K * 2; // 1920 interleaved stereo i16s
        let silence = vec![0i16; samples_per_packet];

        let mut stop = inner.stop_writes.subscribe();
        while !inner.closed.load(Ordering::Acquire) {
            ticker.tick().await;
            if inner.closed.load(Ordering::Acquire) {
                break;
            }
            if let Ok(opus_bytes) = encoder.encode(&silence) {
                let sample = Sample {
                    data: Bytes::from(opus_bytes),
                    duration: Duration::from_millis(20),
                    ..Default::default()
                };
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => break,
                    result = audio_track.write_sample(&sample) => {
                        if result.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });
}

async fn run_inbound_opus_worker(
    track: Arc<TrackRemote>,
    inner: Arc<SessionInner>,
    handler: Arc<dyn SkyBridgeSessionHandler>,
) {
    let Ok(mut decoder) = OpusStereo48kDecoder::new() else {
        warn!(session_id = %inner.session_id, "Failed initializing OpusStereo48kDecoder");
        return;
    };
    let mut chunker = Stereo48kToMono16kChunker::new();

    let mut stop = inner.stop_writes.subscribe();
    while !inner.closed.load(Ordering::Acquire) {
        let packet = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => break,
            packet = track.read_rtp() => packet,
        };
        let Ok((rtp_pkt, _)) = packet else {
            break;
        };
        if rtp_pkt.payload.is_empty() {
            continue;
        }
        let chunks = match decoder.decode(&rtp_pkt.payload) {
            Ok(stereo_48k) => chunker.push_stereo_48k(stereo_48k),
            Err(e) => {
                trace!(session_id = %inner.session_id, error = %e, "Opus packet decode skipped");
                continue;
            }
        };
        for samples in chunks {
            if let Err(e) = handler
                .on_event(ClientEvent::AudioPcm16kMono { samples })
                .await
            {
                warn!(session_id = %inner.session_id, error = %e, "on_event(AudioPcm16kMono) error");
            }
        }
    }
}

async fn run_inbound_h264_worker(
    track: Arc<TrackRemote>,
    inner: Arc<SessionInner>,
    handler: Arc<dyn SkyBridgeSessionHandler>,
) {
    let Ok(mut h264_decoder) = H264AccessUnitDecoder::new() else {
        warn!(session_id = %inner.session_id, "Failed initializing OpenH264 decoder");
        return;
    };
    let mut depacketizer = H264RtpDepacketizer::new();
    let mut logged_first_frame = false;
    let mut first_unit = true;

    let mut stop = inner.stop_writes.subscribe();
    while !inner.closed.load(Ordering::Acquire) {
        let packet = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => break,
            packet = track.read_rtp() => packet,
        };
        let Ok((rtp_pkt, _)) = packet else {
            break;
        };
        let access_units = depacketizer.push_rtp(
            rtp_pkt.header.timestamp,
            rtp_pkt.header.marker,
            &rtp_pkt.payload,
        );
        for (ts, annexb) in access_units {
            if first_unit {
                first_unit = false;
                info!(stage = "screen_decode_started", session_id = %inner.session_id, "First H.264 unit assembled");
            }
            let decoded: Result<Option<DecodedVideoFrame>> =
                tokio::task::block_in_place(|| h264_decoder.decode_access_unit(ts, &annexb));
            match decoded {
                Ok(Some(frame)) => {
                    if !logged_first_frame {
                        logged_first_frame = true;
                        info!(
                            stage = "first_screen_frame",
                            unix_ms = unix_now_ms(),
                            session_id = %inner.session_id,
                            width = frame.width,
                            height = frame.height,
                            capture_ntp_ms = frame.capture_ntp_ms,
                            cursor_present = frame.cursor_present,
                            cursor_x = frame.cursor_x,
                            cursor_y = frame.cursor_y,
                            "First H.264 STIME video frame decoded"
                        );
                    }
                    let arc_frame = Arc::new(frame);
                    inner.frames.publish(Arc::clone(&arc_frame));
                    if let Err(e) = handler.on_event(ClientEvent::VideoFrame(arc_frame)).await {
                        warn!(session_id = %inner.session_id, error = %e, "on_event(VideoFrame) error");
                    }
                }
                Ok(None) => {
                    if !logged_first_frame {
                        inner.send_rtcp_pli().await;
                    }
                }
                Err(e) => {
                    if !logged_first_frame {
                        inner.send_rtcp_pli().await;
                    }
                    trace!(session_id = %inner.session_id, error = %e, "H.264 AU decode skipped");
                }
            }
        }
    }
}

/// Returns whether this call ended the session. It may already have ended.
pub(crate) async fn close_session_inner(
    inner: &Arc<SessionInner>,
    reason: SessionCloseReason,
) -> Result<bool> {
    close_with_notice(inner, reason, None).await
}

async fn close_with_notice(
    inner: &Arc<SessionInner>,
    reason: SessionCloseReason,
    client_handler: Option<Arc<dyn SkyBridgeSessionHandler>>,
) -> Result<bool> {
    {
        // Wake result receivers before the close packet can block on another send.
        let mut pending = inner.pending_batches.lock().await;
        if inner.closed.swap(true, Ordering::AcqRel) {
            return Ok(false);
        }
        pending.clear();
    }
    // Once we claim shutdown, dropping the caller must not cancel teardown.
    let inner = Arc::clone(inner);
    tokio::spawn(async move {
        if inner.dc_open.load(Ordering::Acquire) {
            // Give the current write and the final packet one shared grace period.
            // Never resume ordered SCTP traffic after cancelling a partial write.
            let notice = async {
                let _guard = inner.dc_send_lock.lock().await;
                // Stop later FIFO waiters before releasing the lock, even on write failure.
                if inner.stop_writes.send_replace(true) {
                    return;
                }
                let event = ServerWireEvent::SessionClosed {
                    reason,
                    frame_token_totals: None,
                };
                if let Ok(json) = serde_json::to_string(&event) {
                    inner.record_metadata("server_to_client", &json);
                    let _ = inner.dc.send_text(json).await;
                }
            };
            let _ = tokio::time::timeout(Duration::from_millis(500), notice).await;
        }
        inner.close_connection().await;
        if let Some(handler) = client_handler {
            let _ = handler.on_closed("client_closed".to_owned()).await;
        }
    })
    .await?;
    Ok(true)
}

#[cfg(test)]
mod channel_capture_tests {
    use super::*;

    #[test]
    fn stalled_writer_keeps_only_the_redacted_prefix() {
        let dir = std::env::temp_dir().join(Uuid::new_v4().to_string());
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let capture = ChannelCapture::new(&dir, "local", tx, &Default::default()).unwrap();
        let private = r#"{"type":"input.text.append","text":"secret"}"#;
        capture.record("client_to_server", private);
        capture.record("client_to_server", "overflow");
        let row = rx.try_recv().unwrap();
        assert!(!dir.exists());
        assert!(!std::str::from_utf8(&row.line).unwrap().contains("secret"));
        capture.record("client_to_server", "later");
        assert!(rx.try_recv().is_err());
        row.append().unwrap();
        let bytes = std::fs::read(dir.join("channel_metadata_local.jsonl")).unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(saved, channel_metadata(saved["ts_unix_us"].as_u64().unwrap(), "client_to_server", private));
    }

    #[test]
    fn stop_ends_open_sessions_and_start_covers_only_new_ones() {
        let control = Arc::new(CaptureControl::default());
        let (tx, rx) = std::sync::mpsc::sync_channel(8);
        let open = |id: &str| {
            ChannelCapture::new(std::path::Path::new("unused"), id, tx.clone(), &control)
        };
        let typed = r#"{"type":"input.text.append"}"#;
        let accepted = r#"{"type":"input.accepted"}"#;

        let before = open("before").unwrap();
        before.record("client_to_server", typed);
        control.set_recording(false);
        before.record("server_to_client", accepted);
        assert!(open("during").is_none());

        control.set_recording(true);
        // A late reply must not follow the gap in the old session's file.
        before.record("server_to_client", accepted);
        open("after").unwrap().record("client_to_server", typed);

        let files: Vec<_> = rx
            .try_iter()
            .map(|row| row.target.path.file_name().unwrap().to_owned())
            .collect();
        assert_eq!(files, ["channel_metadata_before.jsonl", "channel_metadata_after.jsonl"]);
    }

    #[test]
    fn typed_input_is_metadata_only() {
        let raw = r#"{"type":"input.text.append","text":"private","event_id":"secret"}"#;
        assert_eq!(
            channel_metadata(42, "client_to_server", raw),
            serde_json::json!({
                "ts_unix_us": 42, "direction": "client_to_server", "bytes": raw.len(),
                "event": {"type": "input.text.append"}
            })
        );

        // Command rows also keep the batch counter, but only as an unsigned integer.
        for (direction, kind) in [
            ("server_to_client", "computer.commands"),
            ("client_to_server", "computer.command.results"),
        ] {
            let event = |batch_seq: &str| {
                let raw = format!(
                    r#"{{"type":"{kind}","batch_seq":{batch_seq},"event_id":"secret","results":["private"]}}"#
                );
                channel_metadata(1, direction, &raw)["event"].clone()
            };
            assert_eq!(event("7"), serde_json::json!({"type": kind, "batch_seq": 7}));
            for other in ["-1", "1.5", "null", r#""private""#, r#"["private"]"#] {
                assert_eq!(event(other), serde_json::json!({"type": kind}));
            }
        }
        let row = channel_metadata(
            1,
            "client_to_server",
            r#"{"type":"input.text.append","batch_seq":7}"#,
        );
        assert_eq!(row["event"], serde_json::json!({"type": "input.text.append"}));
    }

    #[test]
    fn unrecognized_event_never_echoes_its_name() {
        let row = channel_metadata(1, "client_to_server", r#"{"type":"private"}"#);
        assert_eq!(row["event"], serde_json::json!({"type": "unknown"}));
    }

    #[test]
    fn malformed_frame_never_falls_back_to_raw_data() {
        let row = channel_metadata(1, "client_to_server", "private");
        assert_eq!(row["event"], serde_json::json!({"type": "unknown"}));
    }
}

#[cfg(test)]
mod session_end_tests {
    use super::*;
    use crate::sim_client::{RecordingActionExecutor, SimConnectOptions, SkyBridgeSimClient};
    use std::sync::Weak;
    use tokio::sync::mpsc;

    enum Seen {
        Started(Weak<SessionInner>),
        Closed(String),
    }

    /// Reports the start and the end of each session.
    struct Backend(mpsc::UnboundedSender<Seen>);

    /// Keeps the session handle, as real agents do.
    struct Handler(mpsc::UnboundedSender<Seen>, #[allow(dead_code)] SessionHandle);

    #[async_trait::async_trait]
    impl SkyBridgeSessionHandler for Handler {
        async fn on_event(&self, _event: ClientEvent) -> Result<()> {
            Ok(())
        }

        async fn on_closed(&self, reason: String) -> Result<()> {
            let _ = self.0.send(Seen::Closed(reason));
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl SkyBridgeAgentBackend for Backend {
        async fn on_session_started(
            &self,
            _session_id: String,
            _offer: BootstrapSessionOffer,
            handle: SessionHandle,
        ) -> Result<Arc<dyn SkyBridgeSessionHandler>> {
            let _ = self.0.send(Seen::Started(Arc::downgrade(&handle.inner)));
            Ok(Arc::new(Handler(self.0.clone(), handle)))
        }
    }

    async fn started(seen: &mut mpsc::UnboundedReceiver<Seen>) -> Weak<SessionInner> {
        match seen.recv().await {
            Some(Seen::Started(session)) => session,
            _ => panic!("the session did not start"),
        }
    }

    async fn open_test_session() -> Arc<SessionInner> {
        let api = build_webrtc_api_for_offer_with_mode("", false, None).unwrap();
        let pc = Arc::new(api.new_peer_connection(Default::default()).await.unwrap());
        let dc = pc.create_data_channel("test", None).await.unwrap();
        let inner = Arc::new(SessionInner {
            session_id: "test".into(),
            metadata: None,
            frames: FrameBuffer::new(),
            dc,
            dc_open: AtomicBool::new(true),
            dc_open_notify: Notify::new(),
            dc_send_lock: Arc::new(Mutex::new(())),
            handler: OnceLock::new(),
            stop_writes: tokio::sync::watch::channel(false).0,
            stall_write: false,
            capture_writes: None,
            dispatch_gate: OnceLock::new(),
            next_batch_seq: AtomicU64::new(2),
            command_owners: StdMutex::default(),
            pending_batches: Mutex::new(HashMap::new()),
            in_flight_begins: Mutex::new(BTreeSet::new()),
            abort_cleanup: Mutex::new(()),
            abort_epoch: AtomicU64::new(0),
            input_epoch: AtomicU64::new(0),
            abort_notice: Notify::new(),
            last_held_modifiers: Mutex::new(Vec::new()),
            open_press: StdMutex::new(None),
            tasks: Mutex::new(TaskStateStore::new_with_checkpoint(None, None)),
            pc,
            remote_video_ssrc: AtomicU32::new(0),
            fir_seq: AtomicU8::new(1),
            closed: AtomicBool::new(false),
        });
        inner
    }

    #[tokio::test]
    async fn replacing_a_task_is_one_wire_mutation() {
        use crate::{TaskSource, TaskState};

        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle { inner };
        let task = |id| TaskRecord::new_active(id, "Task", "request", TaskSource::SpokenSummary, None);
        let first = handle.allocate_task_id().await;
        let base = handle.upsert_task(task(first), None).await.unwrap();
        writes.try_recv().unwrap();

        let next = handle.allocate_task_id().await;
        let revision = handle.replace_task(task(next), Some("evt".into())).await.unwrap();
        assert_eq!(revision, base + 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert!(writes.try_recv().is_err(), "replacement must be a single packet");
        assert_eq!(packet["type"], "memory.update");
        let update = &packet["update"];
        assert_eq!(update["base_revision"], base);
        assert_eq!(update["origin_event_id"], "evt");
        let tasks = update["upsert_tasks"].as_array().unwrap();
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0]["id"], first);
        assert_eq!(tasks[0]["state"], "done");
        assert_eq!(tasks[0]["reason"], "Superseded by a new instruction");
        assert!(tasks[0]["deactivated"].is_number());
        assert_eq!(tasks[1]["id"], next);
        assert_eq!(tasks[1]["state"], "active");
        {
            let store = handle.inner.tasks.lock().await;
            assert_eq!(store.revision(), revision);
            assert_eq!(store.tasks()[&first].state, TaskState::Done);
            assert_eq!(store.active_task().map(|t| t.id), Some(next));
        }

        // An ordinary upsert still queues the task it displaces.
        let last = handle.allocate_task_id().await;
        handle.upsert_task(task(last), None).await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let displaced = &packet["update"]["upsert_tasks"][0];
        assert_eq!(displaced["id"], next);
        assert_eq!(displaced["state"], "queued");
        assert!(displaced["reason"].is_null());
        handle.inner.close_connection().await;
    }

    #[tokio::test]
    async fn model_limit_notice_is_native_and_profile_scoped() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle { inner };
        let gate = Arc::new(crate::DispatchGate::default());
        handle.bind_dispatch_gate(gate.clone()).unwrap();
        handle.send_error(crate::LIMIT_MESSAGE, Some(crate::LIMIT_CODE), None).await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(packet["type"], "client.error");
        assert_eq!(packet["error"]["code"], "rate_limit_exceeded");
        assert!(packet["error"]["message"].as_str().unwrap().contains("SkyBridge Settings"));
        assert!(gate.limit_reached());
        assert!(!crate::DispatchGate::default().limit_reached());
        handle.inner.close_connection().await;
    }

    #[tokio::test]
    async fn peer_error_only_spares_a_replacement_for_a_known_prior_command() {
        use crate::guardian::TaskInputPolicy;

        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle { inner };
        let first = handle.allocate_task_id().await;
        let policy = TaskInputPolicy::default();
        let mut turn = crate::OgTurnStreamer::for_task(handle.clone(), 10, policy.clone(), None)
            .with_task_id(first);
        turn.push_delta("press down\n").await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let id = packet["updates"][0]["command_id"].as_str().unwrap();
        let mut feedback = Vec::new();
        handle.record_peer_error(
            Some((first, &policy)),
            Some(id),
            "current".into(),
            &mut feedback,
        );
        assert_eq!(policy.generation(), 1);
        assert_eq!(feedback, ["current"]);
        turn.abort().await.unwrap();

        let next = handle.allocate_task_id().await;
        let replacement = TaskInputPolicy::default();
        feedback.clear();
        let current = Some((next, &replacement));
        handle.record_peer_error(current, Some(id), "delayed".into(), &mut feedback);
        assert_eq!(replacement.generation(), 0);
        assert!(feedback.is_empty());

        let unknown = format!("{id}0");
        handle.record_peer_error(current, Some(&unknown), "unknown".into(), &mut feedback);
        assert_eq!(replacement.generation(), 1);
        assert_eq!(feedback, ["unknown"]);
        handle.inner.close_connection().await;
    }

    async fn counted_turns(goal: &str, first: &str, retry: &str, excess: &str, expected: &[usize]) {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let policy = crate::guardian::TaskInputPolicy::for_goal(goal);
        let turn = |capture| {
            crate::OgTurnStreamer::for_task(
                SessionHandle {
                    inner: inner.clone(),
                },
                capture,
                policy.clone(),
                None,
            )
        };
        let mut initial = turn(10);
        initial.push_delta(first).await.unwrap();
        // A new turn uses the current generation even without a receipt.
        policy.revoke_submission();
        let mut next = turn(20);
        next.push_delta(retry).await.unwrap();
        let result = next.push_delta(excess).await;
        let sizes: Vec<_> = std::iter::from_fn(|| writes.try_recv().ok())
            .map(|wire| serde_json::from_str::<serde_json::Value>(&wire).unwrap())
            .filter(|event| event["type"] == "computer.commands")
            .map(|event| event["updates"].as_array().unwrap().len())
            .collect();
        assert_eq!(sizes, expected);
        assert!(result.is_ok());
        initial.abort().await.unwrap();
        next.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn counted_tab_chords_follow_model_count() {
        counted_turns(
            "Close two tabs",
            "press cmd+w\n",
            "press cmd+w\n",
            "press cmd+w\n",
            &[3, 3, 3],
        )
        .await;
    }

    #[tokio::test]
    async fn counted_line_movement_permits_extra_arrows() {
        counted_turns(
            "Move down two lines",
            "press down\n",
            "press down\n",
            "press down\npress return\n",
            &[1, 1, 1, 1],
        )
        .await;
    }

    #[tokio::test]
    async fn counted_clicks_preserve_double_click_and_suffix() {
        counted_turns(
            "Click three times",
            "double_click left\n",
            "click left\n",
            "click left\n",
            &[2, 1, 1],
        )
        .await;
    }

    async fn scroll_turn() -> (
        SessionHandle,
        crate::guardian::TaskInputPolicy,
        crate::OgTurnStreamer,
        mpsc::UnboundedReceiver<String>,
    ) {
        let mut inner = open_test_session().await;
        let (tx, writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle { inner };
        let goal = "scroll down slowly";
        let policy = crate::guardian::TaskInputPolicy::for_goal(goal);
        assert!(policy.accept_observation(&handle, 10));
        let turn = crate::OgTurnStreamer::for_task(handle.clone(), 10, policy.clone(), None);
        (handle, policy, turn, writes)
    }

    #[tokio::test]
    async fn scroll_speed_keeps_model_suffix_without_focus_observer() {
        let (handle, _, mut turn, mut writes) = scroll_turn().await;
        let result = {
            let mut push = std::pin::pin!(turn.push_delta("scroll 0,600,8\nclick left\n"));
            assert!(futures_util::poll!(&mut push).is_pending());
            assert!(writes.try_recv().unwrap().contains("computer.scroll"));
            push.await
        };
        assert_eq!(result.unwrap(), 4);
        assert!(writes.try_recv().unwrap().contains("computer.scroll"));
        assert!(writes.try_recv().unwrap().contains("computer.scroll"));
        assert!(writes.try_recv().unwrap().contains("computer.click"));
        assert_eq!(turn.push_delta("click left\n").await.unwrap(), 1);
        handle.inner.close_connection().await;
    }

    #[tokio::test]
    async fn scroll_speed_physical_input_blocks_queued_tick() {
        let (handle, policy, mut turn, mut writes) = scroll_turn().await;
        let mut push = std::pin::pin!(turn.push_delta("scroll 0,600,8\nclick left\n"));
        assert!(futures_util::poll!(&mut push).is_pending());
        assert!(writes.try_recv().unwrap().contains("computer.scroll"));
        let fifo = handle.inner.dc_send_lock.lock().await;
        // Drive past the 50 ms delay into the locked send queue. With no video
        // published the NACK cannot advance the frame fence or abort epoch.
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut push).await.is_err());
        let next = handle.inner.next_batch_seq.load(Ordering::Acquire);
        policy.physical_input(&handle);
        drop(fifo);
        let result = push.await;
        assert_eq!(handle.inner.next_batch_seq.load(Ordering::Acquire), next);
        assert!(writes.try_recv().is_err());
        assert!(result.unwrap_err().is::<crate::guardian::InputBlocked>());
        handle.inner.close_connection().await;
    }

    #[tokio::test]
    async fn scroll_speed_max_speed_single_tick_still_checks_fence_before_dispatch() {
        // A single tick must also check for stale input after waiting in the FIFO.
        let (handle, policy, mut turn, mut writes) = scroll_turn().await;
        let mut push = std::pin::pin!(turn.push_delta("scroll 0,600,10\nclick left\n"));
        let fifo = handle.inner.dc_send_lock.lock().await;
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut push).await.is_err());
        let next = handle.inner.next_batch_seq.load(Ordering::Acquire);
        policy.physical_input(&handle);
        drop(fifo);
        let result = push.await;
        assert_eq!(handle.inner.next_batch_seq.load(Ordering::Acquire), next);
        assert!(writes.try_recv().is_err(), "the single speed-10 tick dispatched anyway");
        assert!(result.unwrap_err().is::<crate::guardian::InputBlocked>());
        handle.inner.close_connection().await;
    }

    #[tokio::test]
    async fn scroll_speed_dispatches_separate_paced_ticks_preserving_total_displacement() {
        let (handle, _, mut turn, mut writes) = scroll_turn().await;
        let inner = &handle.inner;
        // speed 8 -> 11-8=3 ticks of 200 each, 400/8=50ms apart.
        let sent = turn.push_delta("scroll600,0,8\n").await.unwrap();
        assert_eq!(sent, 3);
        turn.finish_with_timeout(Duration::ZERO).await.unwrap();

        let batches: Vec<_> = std::iter::from_fn(|| writes.try_recv().ok())
            .map(|wire| serde_json::from_str::<serde_json::Value>(&wire).unwrap())
            .filter(|event| event["type"] == "computer.commands")
            .collect();
        // One wire batch per tick.
        assert_eq!(batches.len(), 3);
        let mut total_dy = 0i64;
        for batch in &batches {
            let updates = batch["updates"].as_array().unwrap();
            assert_eq!(updates.len(), 1);
            assert_eq!(updates[0]["command"]["type"], "computer.scroll");
            total_dy += updates[0]["command"]["dy"].as_i64().unwrap();
        }
        assert_eq!(total_dy, 600);
        inner.close_connection().await;
    }

    /// Cancellation mid-sequence (a new instruction/abort bumping the abort epoch)
    /// must stop any remaining queued ticks immediately -- no tick fires after cancellation.
    #[tokio::test]
    async fn scroll_speed_cancellation_stops_remaining_ticks_immediately() {
        let (handle, _, mut turn, mut writes) = scroll_turn().await;
        let inner = &handle.inner;
        // speed 5 -> 11-5=6 ticks of 100 each, 400/5=80ms apart: enough ticks and headroom to
        // reliably cancel after the first tick lands but well before the sixth would.
        let task = tokio::spawn(async move {
            let sent = turn.push_delta("scroll600,0,5\n").await.unwrap();
            let summary = turn.finish_with_timeout(Duration::ZERO).await.unwrap();
            assert!(summary.was_interrupted && summary.uncertain_action);
            sent
        });

        // Wait for the first tick's wire write, then cancel the task's turn.
        let first = tokio::time::timeout(Duration::from_secs(2), writes.recv())
            .await
            .expect("first tick did not arrive in time")
            .expect("writes channel closed early");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&first).unwrap()["type"],
            "computer.commands"
        );
        inner.abort_turn(Some(0)).await.unwrap();

        let sent = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("turn did not stop promptly after cancellation")
            .unwrap();
        assert!(sent < 6, "expected cancellation before all 6 ticks sent, got {sent}");

        // No further tick arrives after cancellation, even after waiting past the pacing
        // interval that would have delivered the next one.
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(
            writes.try_recv().is_err(),
            "a queued tick fired after cancellation"
        );
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn single_tab_close_can_repeat_across_streams() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy =
            crate::guardian::TaskInputPolicy::for_goal("Could you please close just one tab?");
        let mut first = crate::OgTurnStreamer::for_task(handle.clone(), 10, policy.clone(), None);
        assert_eq!(first.push_delta("press cmd+w\n").await.unwrap(), 3);
        let mut next = crate::OgTurnStreamer::for_task(handle, 20, policy, None);
        let repeat = next.push_delta("press cmd+w\n").await;
        let batches: Vec<_> = std::iter::from_fn(|| writes.try_recv().ok())
            .map(|wire| serde_json::from_str::<serde_json::Value>(&wire).unwrap())
            .filter(|event| event["type"] == "computer.commands")
            .collect();
        assert_eq!(batches.len(), 2);
        let updates = batches[0]["updates"].as_array().unwrap();
        assert_eq!(updates.len(), 3);
        assert_eq!(updates[0]["command"]["key"], "command");
        assert_eq!(updates[1]["command"]["character"], "w");
        assert_eq!(updates[2]["command"]["type"], "computer.release");
        assert_eq!(repeat.unwrap(), 3);
        first.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn chord_release_does_not_drop_unrelated_held_key() {
        // Regression for item 17: a held movement key from one line (`hold w`)
        // must not be silently released by a later, unrelated chord line
        // (`press ctrl+c`) whose own trailing `computer.release` has no
        // selectivity on the wire and would otherwise clear every open hold.
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn = crate::OgTurnStreamer::for_task(handle, 10, Default::default(), None);
        turn.push_delta("hold w\n").await.unwrap();
        let chord = turn.push_delta("press ctrl+c\n").await;
        assert!(
            chord.is_err(),
            "chord that would also drop the already-held w key must be rejected"
        );
        // The earlier hold must remain tracked as open; the rejected chord
        // must not have reached the wire at all.
        assert!(turn.has_open_press());
        let batches: Vec<_> = std::iter::from_fn(|| writes.try_recv().ok())
            .map(|wire| serde_json::from_str::<serde_json::Value>(&wire).unwrap())
            .filter(|event| event["type"] == "computer.commands")
            .collect();
        assert_eq!(batches.len(), 1, "only the original `hold w` batch was sent");
        turn.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn single_tab_close_accepts_normalized_key_alias() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal("close this tab");
        let mut turn = crate::OgTurnStreamer::for_task(handle, 10, policy, None);
        assert_eq!(turn.push_delta("key cmd+w\n").await.unwrap(), 3);
        assert!(writes.try_recv().unwrap().contains("computer.release"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn single_tab_close_allows_streaming_typing() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal("close the current tab");
        let mut turn = crate::OgTurnStreamer::for_task(handle, 10, policy, None);
        assert_eq!(turn.push_delta("text ab").await.unwrap(), 2);
        assert_eq!(turn.push_delta("c\n").await.unwrap(), 2);
        let packets: Vec<serde_json::Value> = std::iter::from_fn(|| writes.try_recv().ok())
            .map(|wire| serde_json::from_str(&wire).unwrap()).collect();
        assert_eq!(packets.len(), 4);
        assert_eq!(packets[3]["updates"][0]["command"]["text"], "abc");
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn multiword_destination_does_not_gate_typing() {
        assert_model_dispatch("In the Hermes Beta app, type hello", None, "text hello\n").await;
    }

    #[tokio::test]
    async fn focus_route_unknown_destination_can_cycle_apps() {
        assert_model_dispatch("Focus the Hermes Beta app", None, "press cmd+tab\n").await;
    }

    #[tokio::test]
    async fn courtesy_word_does_not_gate_typing() {
        assert_model_dispatch("Focus the Hermes app, please.", None, "text hi\n").await;
    }

    #[tokio::test]
    async fn bare_return_without_explicit_send_dispatches_after_drafting_text() {
        let (inner, mut writes, turn) = local_task("type hello into the message box").await;
        let mut turn = turn(10);
        assert_eq!(turn.push_delta("text hello\n").await.unwrap(), 1);
        let drafted: serde_json::Value =
            serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(drafted["updates"][0]["command"]["text"], "hello");
        assert_eq!(turn.push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    async fn local_task(
        goal: &str,
    ) -> (
        Arc<SessionInner>,
        mpsc::UnboundedReceiver<String>,
        impl Fn(i64) -> crate::OgTurnStreamer,
    ) {
        let mut inner = open_test_session().await;
        let (tx, writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal(goal);
        (inner, writes, move |capture| {
            crate::OgTurnStreamer::for_task(handle.clone(), capture, policy.clone(), None)
        })
    }

    #[tokio::test]
    async fn early_skip_in_batch_does_not_abandon_sibling_command() {
        // A note renders as two sibling commands (bg + text1) in one batch.
        let (inner, mut writes, turn) = local_task("Show a note").await;
        let mut step = turn(10);
        step.push_delta("note 312,38:Hi\n").await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let updates = packet["updates"].as_array().unwrap();
        assert_eq!(updates.len(), 2, "note must dispatch bg and text1 together");
        let bg_id = updates[0]["command_id"].as_str().unwrap();
        let text1_id = updates[1]["command_id"].as_str().unwrap();

        let handler: Arc<dyn SkyBridgeSessionHandler> = Arc::new(Handler(
            mpsc::unbounded_channel().0,
            SessionHandle { inner: inner.clone() },
        ));
        // Only the bg toggle reports back, and it is a clean no-op skip, not an error.
        let result = serde_json::json!({
            "type": "computer.command.results",
            "batch_seq": packet["batch_seq"],
            "results": [{"command_id": bg_id, "status": "skipped"}]
        });
        handle_datachannel_message(&inner, &handler, DataChannelMessage {
            is_string: true, data: result.to_string().into_bytes().into(),
        }).await.unwrap();

        // The sibling text1 command's result arrives shortly after.
        text_result(&inner, &packet, text1_id).await;

        let summary = step.finish_with_timeout(Duration::from_millis(200)).await.unwrap();
        assert_eq!(summary.results.len(), 2, "both sibling results must be collected");
        assert!(!summary.uncertain_action, "a clean skip must not abandon its sibling's receipt");
        inner.close_connection().await;
    }

    async fn text_result(inner: &Arc<SessionInner>, packet: &serde_json::Value, id: &str) {
        let handler: Arc<dyn SkyBridgeSessionHandler> = Arc::new(Handler(
            mpsc::unbounded_channel().0,
            SessionHandle {
                inner: inner.clone(),
            },
        ));
        let result = serde_json::json!({
            "type": "computer.command.results",
            "batch_seq": packet["batch_seq"],
            "results": [{"command_id": id, "status": "succeeded"}]
        });
        handle_datachannel_message(
            inner,
            &handler,
            DataChannelMessage {
                is_string: true,
                data: result.to_string().into_bytes().into(),
            },
        )
        .await
        .unwrap();
    }

    const DICTATION: &str =
        "In Hermes, move down two lines then type \"Ready,  José!\" but do not send.";

    #[tokio::test]
    async fn multistep_dictation_preserves_model_finish_and_edit() {
        let (inner, mut writes, turn) = local_task(DICTATION).await;
        for capture in [10, 20] {
            let mut step = turn(capture);
            assert_eq!(step.push_delta("press down\n").await.unwrap(), 1);
            let packet: serde_json::Value =
                serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
            assert_eq!(packet["updates"][0]["command"]["key"], "down");
            text_result(
                &inner,
                &packet,
                packet["updates"][0]["command_id"].as_str().unwrap(),
            )
            .await;
            assert!(step.finish().await.unwrap().ran_action);
        }
        let mut early = turn(30);
        early.push_delta("finish\n").await.unwrap();
        assert!(early.finish().await.unwrap().model_signaled_finish);
        let mut edit = turn(40);
        assert_eq!(edit.push_delta("text Ready,  José!\n").await.unwrap(), 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(packet["updates"][0]["command"]["text"], "Ready,  José!");
        text_result(
            &inner,
            &packet,
            packet["updates"][0]["command_id"].as_str().unwrap(),
        )
        .await;
        assert!(edit.finish().await.unwrap().ran_action);
        let mut done = turn(50);
        done.push_delta("finish\n").await.unwrap();
        assert!(done.finish().await.unwrap().model_signaled_finish);
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn multistep_dictation_needs_no_app_observer() {
        let (inner, mut writes, turn) = local_task(DICTATION).await;
        assert_eq!(turn(20).push_delta("press down\n").await.unwrap(), 1);
        assert_eq!(turn(20).push_delta("text Ready,  José!\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        assert!(writes.try_recv().unwrap().contains("Ready,  José!"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn multistep_dictation_no_replay_after_steering() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal(DICTATION);
        let turn = || {
            crate::OgTurnStreamer::for_task(handle.clone(), 20, policy.clone(), None)
        };
        assert_eq!(turn().push_delta("press down\n").await.unwrap(), 1);
        assert!(writes.try_recv().is_ok());
        let mut stale = turn();
        policy.revoke_submission();
        assert!(stale.push_delta("press down\n").await.is_err());
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn navigation_return_dispatches_a_key_event() {
        let (inner, mut writes, turn) = local_task("Open the project website").await;
        let mut edit = turn(10);
        edit.push_delta("text https://example.org/\n").await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        text_result(&inner, &packet, packet["updates"][0]["command_id"].as_str().unwrap()).await;
        assert!(edit.finish().await.unwrap().ran_action);
        assert_eq!(turn(20).push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn explicit_send_instruction_allows_return_press() {
        let (inner, mut writes, turn) = local_task("send the message hello").await;
        let mut first = turn(10);
        assert_eq!(first.push_delta("text hello\n").await.unwrap(), 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(packet["updates"][0]["command"]["text"], "hello");
        let id = packet["updates"][0]["command_id"].as_str().unwrap();
        text_result(&inner, &packet, id).await;
        let summary = first.finish().await.unwrap();
        assert_eq!(summary.results.len(), 1);
        assert_eq!(summary.results[0].command_id, id);
        assert_eq!(summary.results[0].status, "succeeded");
        let mut next = turn(20);
        assert_eq!(next.push_delta("press return\n").await.unwrap(), 1);
        let sent: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(sent["updates"][0]["command"]["key"], "return");
        next.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_return_needs_no_new_picture() {
        let (inner, mut writes, turn) = local_task("send the message hello").await;
        let mut first = turn(10);
        assert_eq!(first.push_delta("text hello\n").await.unwrap(), 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let id = packet["updates"][0]["command_id"].as_str().unwrap();
        text_result(&inner, &packet, id).await;
        assert!(first.finish().await.unwrap().ran_action);
        let mut stale = turn(10);
        assert_eq!(stale.push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_same_turn_can_submit() {
        let (inner, mut writes, turn) = local_task("send the message hello").await;
        let mut first = turn(10);
        assert_eq!(first.push_delta("text hello\n").await.unwrap(), 1);
        assert!(writes.try_recv().is_ok());
        assert_eq!(first.push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_unrelated_success_remains_uncertain() {
        let (inner, mut writes, turn) = local_task("send the message hello").await;
        let mut first = turn(10);
        assert_eq!(first.push_delta("text hello\n").await.unwrap(), 1);
        let packet = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        text_result(&inner, &packet, "unrelated").await;
        let summary = first
            .finish_with_timeout(Duration::from_millis(100))
            .await
            .unwrap();
        assert!(!summary.ran_action);
        assert!(summary.uncertain_action);
        assert_eq!(summary.results[0].command_id, "unrelated");
        assert_eq!(turn(20).push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_does_not_parse_click_prohibition() {
        assert_model_dispatch("Do not click the paper airplane", None, "click left\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_does_not_parse_shortcut_prohibition() {
        assert_model_dispatch("Don’t press Command-D", None, "press cmd+d\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_negated_enter_does_not_gate_click() {
        assert_model_dispatch("Do not press Enter", None, "click left\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_quoted_return_does_not_gate_shortcut() {
        assert_model_dispatch("\"press return\"", None, "press cmd+d\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_chat_icon_is_not_classified() {
        assert_model_dispatch("Click the Chat icon", None, "click left\n").await;
    }

    #[tokio::test]
    async fn icon_click_and_return_dispatch_without_classification() {
        let goal = "Click the Chat icon";
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal(goal);
        let mut first = crate::OgTurnStreamer::for_task(handle.clone(), 10, policy.clone(), None);
        assert_eq!(first.push_delta("click left\n").await.unwrap(), 1);
        assert!(writes.try_recv().is_ok());
        let mut next = crate::OgTurnStreamer::for_task(handle, 20, policy, None);
        assert_eq!(next.push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_allows_mail_icon() {
        let (inner, mut writes, turn) = local_task("Click the Mail icon").await;
        assert_eq!(turn(10).push_delta("click left\n").await.unwrap(), 1);
        assert!(writes.try_recv().is_ok());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn missing_action_receipt_stops_even_if_an_unrelated_command_succeeded() {
        let (inner, mut writes, turn) = local_task("Move the pointer").await;
        let mut step = turn(10);
        assert_eq!(step.push_delta("move 100,200\n").await.unwrap(), 1);
        let packet = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        text_result(&inner, &packet, "unrelated").await;
        let summary = step.finish().await.unwrap();
        assert_eq!(summary.results.len(), 1);
        assert!(!summary.ran_action && !summary.skipped_or_failed_action);
        assert!(summary.uncertain_action);
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn receipt_batch_correlation_rejects_wrong_sequence_but_accepts_legacy_id() {
        let (inner, mut writes, turn) = local_task("Move the pointer").await;
        let mut step = turn(10);
        assert_eq!(step.push_delta("move 100,200\n").await.unwrap(), 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let id = packet["updates"][0]["command_id"].as_str().unwrap();
        let seq = packet["batch_seq"].as_u64().unwrap();
        text_result(&inner, &serde_json::json!({"batch_seq": seq + 1}), id).await;
        assert!(inner.pending_batches.lock().await.contains_key(&seq));
        text_result(&inner, &serde_json::json!({"batch_seq": 0}), id).await;
        let summary = step.finish_with_timeout(Duration::from_millis(100)).await.unwrap();
        assert!(summary.ran_action && !summary.uncertain_action);
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn conflicting_hold_results_preserve_uncertainty_and_release() {
        let (inner, mut writes, turn) = local_task("Hold w").await;
        let mut step = turn(10);
        step.push_delta("hold w\n").await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let id = &packet["updates"][0]["command_id"];
        let handler: Arc<dyn SkyBridgeSessionHandler> = Arc::new(Handler(
            mpsc::unbounded_channel().0,
            SessionHandle { inner: inner.clone() },
        ));
        let result = serde_json::json!({
            "type": "computer.command.results",
            "batch_seq": packet["batch_seq"],
            "results": [
                {"command_id": id, "status": "skipped"},
                {"command_id": id, "status": "succeeded"}
            ]
        });
        handle_datachannel_message(&inner, &handler, DataChannelMessage {
            is_string: true,
            data: result.to_string().into_bytes().into(),
        }).await.unwrap();
        assert!(inner.pending_batches.lock().await.is_empty());
        let summary = step.finish_with_timeout(Duration::from_millis(100)).await.unwrap();
        assert_eq!((summary.ran_action, summary.uncertain_action), (false, true));
        inner.abort_in_flight().await.unwrap();
        let cleanup: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(cleanup["updates"][0]["command"]["type"], "computer.release");
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn receipt_batch_correlation_wrong_skip_cannot_disarm_release() {
        let (inner, mut writes, turn) = local_task("Hold w").await;
        let mut step = turn(10);
        step.push_delta("hold w\n").await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let handler: Arc<dyn SkyBridgeSessionHandler> = Arc::new(Handler(
            mpsc::unbounded_channel().0,
            SessionHandle { inner: inner.clone() },
        ));
        let result = serde_json::json!({
            "type": "computer.command.results",
            "batch_seq": packet["batch_seq"].as_u64().unwrap() + 1,
            "results": [{"command_id": packet["updates"][0]["command_id"], "status": "skipped"}]
        });
        handle_datachannel_message(&inner, &handler, DataChannelMessage {
            is_string: true,
            data: result.to_string().into_bytes().into(),
        }).await.unwrap();
        assert!(inner.open_press.lock().unwrap().is_some());
        step.abort().await.unwrap();
        let cleanup: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(cleanup["updates"][0]["command"]["type"], "computer.release");
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn action_turn_collects_split_numbered_click_results_without_replay() {
        let (inner, mut writes, turn) = local_task("Click the target once").await;
        let mut step = turn(10);
        step.push_delta("click 100,200 left\n").await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let updates = packet["updates"].as_array().unwrap();
        assert_eq!(updates.len(), 2);
        for update in updates {
            text_result(&inner, &packet, update["command_id"].as_str().unwrap()).await;
        }
        let summary = step.finish_with_timeout(Duration::from_millis(100)).await.unwrap();
        assert_eq!(summary.results.len(), 2);
        assert!(summary.ran_action && !summary.uncertain_action);
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn missing_action_receipt_at_deadline_is_uncertain() {
        let (inner, mut writes, turn) = local_task("Move the pointer").await;
        let mut step = turn(10);
        assert_eq!(step.push_delta("move 100,200\n").await.unwrap(), 1);
        assert!(writes.try_recv().is_ok());
        let summary = step.finish_with_timeout(Duration::ZERO).await.unwrap();
        assert!(summary.results.is_empty());
        assert!(summary.uncertain_action);
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn stale_receipt_without_status_is_skipped_not_run() {
        check_action_receipt(Some("stale_context"), None, false, false).await;
    }

    #[tokio::test]
    async fn coded_receipt_without_status_cannot_confirm_execution() {
        check_action_receipt(None, None, true, false).await;
        check_action_receipt(Some("cancelled"), None, false, true).await;
        check_action_receipt(Some("cancelled"), Some("ok"), false, true).await;
    }

    #[tokio::test]
    async fn unknown_action_status_prevents_retry() {
        check_action_receipt(None, Some("pending"), false, true).await;
    }

    async fn check_action_receipt(code: Option<&str>, status: Option<&str>, ran: bool, uncertain: bool) {
        let (inner, mut writes, turn) = local_task("Click the Mail icon").await;
        let mut step = turn(10);
        assert_eq!(step.push_delta("move 100,200\n").await.unwrap(), 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let handler: Arc<dyn SkyBridgeSessionHandler> = Arc::new(Handler(
            mpsc::unbounded_channel().0,
            SessionHandle {
                inner: inner.clone(),
            },
        ));
        if code == Some("stale_context") {
            publish_input_frame(&inner, 100);
        }
        let mut result = serde_json::json!({
            "type": "computer.command.results",
            "batch_seq": packet["batch_seq"],
            "results": [{
                "command_id": packet["updates"][0]["command_id"],
                "code": code
            }]
        });
        if let Some(status) = status {
            result["results"][0]["status"] = status.into();
        }
        handle_datachannel_message(
            &inner,
            &handler,
            DataChannelMessage {
                is_string: true,
                data: result.to_string().into_bytes().into(),
            },
        )
        .await
        .unwrap();
        let summary = step.finish().await.unwrap();
        assert_eq!(summary.results.len(), 1);
        assert_eq!(summary.ran_action, ran, "receipt code: {code:?}");
        assert_eq!(summary.uncertain_action, uncertain, "receipt status: {status:?}");
        if code == Some("stale_context") {
            assert!(inner.frames.latest_fresh().is_none());
            publish_input_frame(&inner, 151);
            assert_eq!(inner.frames.latest_fresh().unwrap().capture_ntp_ms, 151);
        }
        assert_eq!(summary.had_stale_context, code == Some("stale_context"));
        assert_eq!(summary.skipped_or_failed_action, code == Some("stale_context"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_allows_text_selection() {
        let (inner, mut writes, turn) = local_task("Select all text with Command-A").await;
        assert_eq!(turn(10).push_delta("press cmd+a\n").await.unwrap(), 3);
        assert!(writes.try_recv().is_ok());
        inner.close_connection().await;
    }

    async fn assert_model_dispatch(goal: &str, draft: Option<&str>, line: &str) {
        let (inner, mut writes, turn) = local_task(goal).await;
        if let Some(text) = draft {
            assert_eq!(turn(10).push_delta(text).await.unwrap(), 1);
            assert!(writes.try_recv().is_ok());
        }
        let count = turn(20).push_delta(line).await.unwrap();
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert!(count > 0);
        assert_eq!(packet["updates"].as_array().unwrap().len(), count);
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    fn publish_input_frame(inner: &SessionInner, capture_ntp_ms: i64) {
        inner.frames.publish(Arc::new(DecodedVideoFrame {
            width: 1,
            height: 1,
            rgb24: vec![0; 3],
            capture_ntp_ms,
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
        }));
    }

    #[tokio::test]
    async fn draft_dispatch_initial_release_requires_fresh_observation() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal("send it");
        publish_input_frame(&inner, 100);
        let sampling = handle.latest_frame().unwrap();
        policy.physical_input(&handle);
        assert_eq!(handle.min_fresh_ntp_ms(), 151);
        assert!(!policy.accept_observation(&handle, sampling.capture_ntp_ms));
        publish_input_frame(&inner, 151);
        let capture = handle.latest_frame().unwrap().capture_ntp_ms;
        assert!(policy.accept_observation(&handle, capture));
        let mut turn = crate::OgTurnStreamer::for_task(handle, capture, policy, None);
        assert_eq!(turn.push_delta("press return\n").await.unwrap(), 1);
        let packet: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(packet["updates"][0]["command"]["key"], "return");
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_fresh_turn_after_physical_input_can_dispatch() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let policy = crate::guardian::TaskInputPolicy::for_goal("send it");
        publish_input_frame(&inner, 100);
        assert!(policy.accept_observation(&handle, 100));
        policy.clone().physical_input(&handle);
        publish_input_frame(&inner, 151);
        assert!(policy.accept_observation(&handle, 151));
        let mut turn = crate::OgTurnStreamer::for_task(handle, 151, policy, None);
        assert_eq!(turn.push_delta("press return\n").await.unwrap(), 1);
        assert!(writes.try_recv().unwrap().contains("computer.press"));
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn draft_dispatch_symbolic_prohibition_does_not_gate_click() {
        assert_model_dispatch("Do not press ⏎", None, "click left\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_negation_does_not_gate_shortcut() {
        assert_model_dispatch("Do not send the message", None, "key cmd+enter\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_dictated_send_does_not_gate_click() {
        assert_model_dispatch("Type 'send it'", Some("text send it\n"), "click left\n").await;
    }

    #[tokio::test]
    async fn draft_dispatch_focus_does_not_gate_return() {
        assert_model_dispatch("Focus the Hermes app", None, "press return\n").await;
    }

    struct TestGuardian(crate::guardian::Decision);

    #[async_trait::async_trait]
    impl crate::guardian::Guardian for TestGuardian {
        async fn review(&self, commands: &[crate::CommandPayload]) -> crate::guardian::Decision {
            assert_eq!(
                commands,
                &[crate::CommandPayload::Text { text: "abc".into() }]
            );
            self.0
        }
    }

    #[tokio::test]
    async fn guardian_blocks_partial_typing_and_dependent_commands() {
        use crate::guardian::Decision;
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn =
            crate::OgTurnStreamer::guarded(handle, 10, Arc::new(TestGuardian(Decision::Block)));
        assert_eq!(turn.push_delta("text ab").await.unwrap(), 0);
        assert!(writes.try_recv().is_err());
        assert!(turn.push_delta("c\nclick left\n").await.is_err());
        assert!(turn.push_delta("click left\n").await.is_err());
        assert!(turn.finish().await.is_err());
        let start: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let end: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(start["type"], "computer.safety.started");
        assert!(start["check_id"].is_string());
        assert_eq!(end["type"], "computer.safety.finished");
        assert_eq!(end["check_id"], start["check_id"]);
        assert_eq!(end["outcome"], "block");
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_allows_only_complete_text_after_review() {
        use crate::guardian::Decision;
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn =
            crate::OgTurnStreamer::guarded(handle, 10, Arc::new(TestGuardian(Decision::Allow)));
        turn.push_delta("text a").await.unwrap();
        assert!(writes.try_recv().is_err());
        assert_eq!(turn.push_delta("bc\n").await.unwrap(), 1);
        let mut next =
            || serde_json::from_str::<serde_json::Value>(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(next()["type"], "computer.safety.started");
        assert_eq!(next()["outcome"], "allow");
        let batch = next();
        assert_eq!(batch["type"], "computer.commands");
        assert_eq!(batch["updates"][0]["op"], "ready");
        assert_eq!(batch["updates"][0]["command"]["text"], "abc");
        assert!(writes.try_recv().is_err());
        turn.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_pending_review_stops_on_abort() {
        struct Pending(Notify);
        #[async_trait::async_trait]
        impl crate::guardian::Guardian for Pending {
            async fn review(&self, _: &[crate::CommandPayload]) -> crate::guardian::Decision {
                self.0.notify_one();
                std::future::pending().await
            }
        }
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let reviewer = Arc::new(Pending(Notify::new()));
        let mut turn = crate::OgTurnStreamer::guarded(handle.clone(), 10, reviewer.clone());
        let mut send = Box::pin(turn.push_delta("click left\n"));
        let started = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::select! {
                _ = &mut send => panic!("review ended before cancellation"),
                _ = reviewer.0.notified() => writes.try_recv().unwrap(),
            }
        })
        .await
        .unwrap();
        let start: serde_json::Value = serde_json::from_str(&started).unwrap();
        assert_eq!(start["type"], "computer.safety.started");
        handle.abort_in_flight().await.unwrap();
        // Cancellation may discard the caller before it polls the abort notice.
        drop(send);
        assert!(turn.finish().await.is_err());
        let finished = tokio::time::timeout(Duration::from_secs(1), writes.recv())
            .await
            .unwrap()
            .unwrap();
        let end: serde_json::Value = serde_json::from_str(&finished).unwrap();
        assert_eq!(end["type"], "computer.safety.finished");
        assert_eq!(end["check_id"], start["check_id"]);
        assert_eq!(end["outcome"], "cancelled");
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_confirm_without_resolver_fails_closed_like_block() {
        use crate::guardian::Decision;
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn =
            crate::OgTurnStreamer::guarded(handle, 10, Arc::new(TestGuardian(Decision::Confirm)));
        assert_eq!(turn.push_delta("text ab").await.unwrap(), 0);
        assert!(writes.try_recv().is_err());
        assert!(turn.push_delta("c\nclick left\n").await.is_err());
        assert!(turn.push_delta("click left\n").await.is_err());
        assert!(turn.finish().await.is_err());
        let start: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        let end: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
        assert_eq!(start["type"], "computer.safety.started");
        assert!(start["check_id"].is_string());
        assert_eq!(end["type"], "computer.safety.finished");
        assert_eq!(end["check_id"], start["check_id"]);
        assert_eq!(end["outcome"], "confirm");
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_confirm_resolved_allow_dispatches_after_pause() {
        use crate::guardian::{Decision, PendingConfirmations};
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let confirmations = Arc::new(PendingConfirmations::new());
        let mut turn =
            crate::OgTurnStreamer::guarded(handle, 10, Arc::new(TestGuardian(Decision::Confirm)))
                .with_confirm_resolver(confirmations.clone());
        turn.push_delta("text a").await.unwrap();
        assert!(writes.try_recv().is_err());
        let send = turn.push_delta("bc\n");
        let resolve = async {
            let started: serde_json::Value =
                serde_json::from_str(&writes.recv().await.unwrap()).unwrap();
            assert_eq!(started["type"], "computer.safety.started");
            let check_id = started["check_id"].as_str().unwrap().to_owned();
            // A real external allow/deny decision, bound to this exact check
            // id. Registration of the pending wait races this task's own
            // polling, so retry briefly rather than assume `check()` has
            // already reached `await_decision` on the first try.
            while !confirmations.resolve(&check_id, true) {
                tokio::task::yield_now().await;
            }
        };
        let (sent, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(send, resolve)
        })
        .await
        .unwrap();
        assert_eq!(sent.unwrap(), 1);
        let mut next =
            || serde_json::from_str::<serde_json::Value>(&writes.try_recv().unwrap()).unwrap();
        let finished = next();
        assert_eq!(finished["type"], "computer.safety.finished");
        assert_eq!(finished["outcome"], "confirm");
        let batch = next();
        assert_eq!(batch["type"], "computer.commands");
        assert_eq!(batch["updates"][0]["op"], "ready");
        assert_eq!(batch["updates"][0]["command"]["text"], "abc");
        assert!(writes.try_recv().is_err());
        turn.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_confirm_cannot_outlive_input_at_admission() {
        reject_stale_confirmation(false).await;
    }

    #[tokio::test]
    async fn guardian_confirm_cannot_outlive_profile_at_admission() {
        reject_stale_confirmation(true).await;
    }

    async fn reject_stale_confirmation(retire_profile: bool) {
        use crate::guardian::{ConfirmResolver, Decision};
        struct Allow;
        #[async_trait::async_trait]
        impl ConfirmResolver for Allow {
            async fn await_decision(&self, _: &str) -> bool { false }

            async fn await_proposal(
                &self,
                id: &str,
                scope: &crate::guardian::ConfirmScope,
                commands: &[crate::CommandPayload],
            ) -> bool {
                assert!(!id.is_empty() && scope.is_live());
                matches!(commands, [crate::CommandPayload::Text { text }] if text == "abc")
            }
        }
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle { inner: inner.clone() };
        let profile = Arc::new(crate::DispatchGate::default());
        handle.bind_dispatch_gate(profile.clone()).unwrap();
        let mut turn = crate::OgTurnStreamer::guarded(handle, 10, Arc::new(TestGuardian(Decision::Confirm)))
            .with_confirm_resolver(Arc::new(Allow));
        let pending = inner.pending_batches.lock().await;
        let mut send = Box::pin(turn.push_delta("text abc\n"));
        // Hold registration until the reviewed command owns the send queue.
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                assert!(futures_util::poll!(&mut send).is_pending());
                if inner.in_flight_begins.try_lock().is_err() { break; }
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        for kind in ["computer.safety.started", "computer.safety.finished"] {
            let event: serde_json::Value = serde_json::from_str(&writes.try_recv().unwrap()).unwrap();
            assert_eq!(event["type"], kind);
        }
        let seq = inner.next_batch_seq.load(Ordering::SeqCst);
        if retire_profile {
            profile.retire();
        } else {
            inner.input_epoch.fetch_add(1, Ordering::AcqRel);
        }
        drop(pending);
        assert!(send.await.is_err(), "admitted stale approved text");
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), seq);
        assert!(writes.try_recv().is_err());
        assert!(inner.pending_batches.lock().await.is_empty());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_confirm_has_time_after_slow_review() {
        use crate::guardian::{ConfirmResolver, Decision, Guardian};
        struct Delayed;
        #[async_trait::async_trait]
        impl Guardian for Delayed {
            async fn review(&self, _: &[crate::CommandPayload]) -> Decision {
                tokio::time::sleep(Duration::from_secs(6)).await;
                Decision::Confirm
            }
        }
        #[async_trait::async_trait]
        impl ConfirmResolver for Delayed {
            async fn await_decision(&self, _: &str) -> bool {
                tokio::time::sleep(Duration::from_secs(6)).await;
                true
            }
        }
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle { inner: inner.clone() };
        let mut turn = crate::OgTurnStreamer::guarded(handle, 10, Arc::new(Delayed))
            .with_confirm_resolver(Arc::new(Delayed));
        #[derive(Clone, Default)]
        struct Log(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt().without_time().with_ansi(false)
            .with_writer(move || writer.clone()).finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        tokio::time::pause();
        let result = turn.push_delta("click left\n").await;
        tokio::time::resume();
        let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        let rows: Vec<_> = text.lines().filter(|line| line.contains("guardian_decision")).collect();
        assert_eq!(rows.len(), 1);
        for field in ["review_ms=", "confirmation_ms="] {
            let value = rows[0].split_whitespace().find_map(|word| word.strip_prefix(field)).unwrap();
            assert!((6000..6010).contains(&value.parse::<u64>().unwrap()));
        }
        assert!(!rows[0].contains("click"));
        assert_eq!(result.unwrap(), 1);
        let mut next = || serde_json::from_str::<serde_json::Value>(&writes.try_recv().unwrap()).unwrap();
        let started = next();
        assert_eq!(started["type"], "computer.safety.started");
        let finished = next();
        assert_eq!(finished["type"], "computer.safety.finished");
        assert_eq!(finished["check_id"], started["check_id"]);
        assert_eq!(finished["outcome"], "confirm");
        assert_eq!(next()["type"], "computer.commands");
        assert!(writes.try_recv().is_err());
        turn.abort().await.unwrap();
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn guardian_confirm_pending_resolution_stops_on_abort() {
        check_retired_confirmation(false).await;
    }

    #[tokio::test]
    async fn guardian_confirm_rejects_input_change_before_abort() {
        check_retired_confirmation(true).await;
    }

    async fn check_retired_confirmation(input_changed: bool) {
        use crate::guardian::{Decision, PendingConfirmations};
        struct ConfirmOnly;
        #[async_trait::async_trait]
        impl crate::guardian::Guardian for ConfirmOnly {
            async fn review(&self, _: &[crate::CommandPayload]) -> Decision {
                Decision::Confirm
            }
        }
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let confirmations = Arc::new(PendingConfirmations::new());
        let mut turn = crate::OgTurnStreamer::guarded(handle.clone(), 10, Arc::new(ConfirmOnly))
            .with_confirm_resolver(confirmations.clone());
        let mut send = Box::pin(turn.push_delta("click left\n"));
        let started = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::select! {
                _ = &mut send => panic!("confirm pause ended before cancellation"),
                value = writes.recv() => value.unwrap(),
            }
        })
        .await
        .unwrap();
        let start: serde_json::Value = serde_json::from_str(&started).unwrap();
        assert_eq!(start["type"], "computer.safety.started");
        let id = start["check_id"].as_str().unwrap();
        // Poll through registration but leave the waiter suspended across the abort.
        assert!(futures_util::poll!(&mut send).is_pending());
        assert!(confirmations.is_pending(id));
        if input_changed {
            // An input nack advances this before the handler can abort the turn.
            inner.input_epoch.fetch_add(1, Ordering::AcqRel);
            assert!(!confirmations.resolve(id, true), "accepted a stale confirmation");
            assert!(send.await.is_err());
        } else {
            handle.abort_in_flight().await.unwrap();
            assert!(!confirmations.resolve(id, true), "acknowledged a cancelled check");
            drop(send);
        }
        assert!(turn.finish().await.is_err());
        let finished = tokio::time::timeout(Duration::from_secs(1), writes.recv())
            .await
            .unwrap()
            .unwrap();
        let end: serde_json::Value = serde_json::from_str(&finished).unwrap();
        assert_eq!(end["type"], "computer.safety.finished");
        assert_eq!(end["check_id"], start["check_id"]);
        assert_eq!(end["outcome"], if input_changed { "confirm" } else { "cancelled" });
        assert!(writes.try_recv().is_err());
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn interrupted_stream_queues_begin_before_its_cancellation() {
        use tokio::task::coop;

        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn = handle.new_og_turn_streamer(10);
        let guard = inner.dc_send_lock.lock().await;
        let mut typing = Box::pin(turn.push_delta("text abc"));
        // Leave just one cooperative operation for the begins lock. A normal
        // send-lock poll would yield before joining the FIFO.
        loop {
            let permit = std::future::poll_fn(coop::poll_proceed).await;
            if !coop::has_budget_remaining() {
                break; // Dropping the last permit restores it.
            }
            permit.made_progress();
        }
        assert!(futures_util::poll!(&mut typing).is_pending());
        tokio::task::yield_now().await;
        assert!(handle.has_in_flight_begins().await);
        let mut abort = Box::pin(handle.abort_in_flight());
        assert!(futures_util::poll!(&mut abort).is_pending());
        drop(guard);
        let (sent, cancelled) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(typing, abort)
        })
        .await
        .expect("queued typing and abort must both drain");
        sent.unwrap();
        cancelled.unwrap();
        let mut ops = Vec::new();
        while let Ok(json) = writes.try_recv() {
            let packet: serde_json::Value = serde_json::from_str(&json).unwrap();
            ops.push((
                packet["batch_seq"].as_u64().unwrap(),
                packet["updates"][0]["op"].as_str().unwrap().to_owned(),
            ));
        }
        assert_eq!(ops, [(2, "begin".to_owned()), (3, "cancelled".to_owned())]);
        assert!(!handle.has_in_flight_begins().await);
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn interrupted_stream_preserves_discard_queued_before_close() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn = handle.new_og_turn_streamer(10);
        turn.push_delta("text abc").await.unwrap();
        let guard = inner.dc_send_lock.lock().await;
        let mut discard = Box::pin(turn.discard_partial_line());
        assert!(futures_util::poll!(&mut discard).is_pending());
        let mut close = Box::pin(close_session_inner(
            &inner,
            SessionCloseReason::ClientClosed,
        ));
        assert!(futures_util::poll!(&mut close).is_pending());
        let mut abort = Box::pin(handle.abort_in_flight());
        let first = futures_util::poll!(&mut abort);
        drop(guard);
        discard.await.unwrap();
        if first.is_pending() {
            let _ = abort.await;
        }
        assert!(close.await.unwrap());
        let mut ops = Vec::new();
        while let Ok(json) = writes.try_recv() {
            let packet: serde_json::Value = serde_json::from_str(&json).unwrap();
            ops.push(packet["updates"][0]["op"].as_str().unwrap().to_owned());
        }
        assert_eq!(ops, ["begin", "delta", "cancelled"]);
    }

    #[tokio::test]
    async fn stalled_command_write_is_uncertain_only_after_admission() {
        let mut inner = open_test_session().await;
        Arc::get_mut(&mut inner).unwrap().stall_write = true;
        let handle = SessionHandle { inner: inner.clone() };
        let mut turn = handle.new_og_turn_streamer(10);
        let times = turn.command_times();
        let attempt = turn.dispatch_attempt();
        let guard = inner.dc_send_lock.lock().await;
        let mut send = Box::pin(turn.push_delta("press down\n"));
        assert!(futures_util::poll!(&mut send).is_pending());
        assert!(times.sent.get().is_none());
        assert!(!attempt.started());
        drop(guard);
        assert!(futures_util::poll!(&mut send).is_pending());
        assert!(inner.pending_batches.lock().await.contains_key(&2));
        let uncertain = attempt.started();
        drop(send);
        inner.close_connection().await;
        assert!(times.sent.get().is_none(), "not a successful send");
        assert!(uncertain, "missing warning for an admitted, unresolved write");
    }

    #[tokio::test]
    async fn action_sequence_stops_at_preempted_write() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        // A parse error at the end makes traversing the stale suffix observable.
        let chunk = "move 1,2\n".repeat(1024) + "{invalid}\n";
        let mut samples = Vec::new();
        let mut outcomes = Vec::new();
        for _ in 0..6 {
            let mut turn = handle.new_og_turn_streamer(10);
            let guard = inner.dc_send_lock.lock().await;
            let mut send = Box::pin(turn.push_delta(&chunk));
            assert!(futures_util::poll!(&mut send).is_pending());
            handle.abort_in_flight().await.unwrap();
            let start = Instant::now();
            drop(guard);
            outcomes.push(send.await);
            samples.push(start.elapsed());
            assert!(writes.try_recv().is_err());
            let summary = turn.finish_with_timeout(Duration::ZERO).await.unwrap();
            assert!(summary.was_interrupted);
            assert_eq!(summary.emitted_commands, 0);
        }
        inner.close_connection().await;
        eprintln!("preempted write to return: {samples:?}");
        for result in outcomes {
            assert_eq!(result.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn action_sequence_keeps_each_batch_in_order() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let chunk = "move 1,2\r\n".repeat(1024);
        let mut samples = Vec::new();
        for _ in 0..6 {
            let mut turn = handle.new_og_turn_streamer(10);
            let first = inner.next_batch_seq.load(Ordering::SeqCst);
            let start = Instant::now();
            assert_eq!(turn.push_delta(&chunk).await.unwrap(), 1024);
            samples.push(start.elapsed());
            for seq in first..first + 1024 {
                let wire = writes.try_recv().unwrap();
                let event: serde_json::Value = serde_json::from_str(&wire).unwrap();
                assert_eq!(event["batch_seq"], seq);
                assert_eq!(event["updates"].as_array().unwrap().len(), 1);
            }
            assert!(writes.try_recv().is_err());
            turn.abort().await.unwrap();
        }
        inner.close_connection().await;
        eprintln!("1024 moves to capture: {samples:?}");
    }

    #[tokio::test]
    async fn interrupted_stream_does_not_count_a_rejected_ready() {
        let inner = open_test_session().await;
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut turn = handle.new_og_turn_streamer(10);
        let guard = inner.dc_send_lock.lock().await;
        let mut send = Box::pin(turn.push_delta("inspect\n"));
        assert!(futures_util::poll!(&mut send).is_pending());
        handle.abort_in_flight().await.unwrap();
        drop(guard);
        let count = send.await.unwrap();
        let summary = turn.finish_with_timeout(Duration::ZERO).await.unwrap();
        assert!(summary.was_interrupted);
        assert_eq!((count, summary.emitted_commands), (0, 0));
        close_session_inner(&inner, SessionCloseReason::ClientClosed)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn interrupted_stream_cannot_resume_or_abort_new_work() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut old = handle.new_og_turn_streamer(10);
        let delayed = old.abort_on_failure();
        old.push_delta("inspect\ntext a").await.unwrap();
        handle.abort_in_flight().await.unwrap();
        let mut fresh = handle.new_og_turn_streamer(20);
        // A cancelled provider can return after the replacement has already started.
        delayed.await.unwrap();
        assert_eq!(fresh.push_delta("inspect\n").await.unwrap(), 1);
        let _ = old.push_delta("b").await;
        let _ = old.push_delta("\ninspect\n").await;
        old.abort().await.unwrap();

        let mut ops = Vec::new();
        while let Ok(json) = writes.try_recv() {
            let packet: serde_json::Value = serde_json::from_str(&json).unwrap();
            ops.push((
                packet["batch_seq"].as_u64().unwrap(),
                packet["updates"][0]["op"].as_str().unwrap().to_owned(),
            ));
        }
        let expected = [
            (2, "ready"),
            (3, "begin"),
            (4, "delta"),
            (5, "cancelled"),
            (6, "ready"),
        ];
        assert_eq!(ops, expected.map(|(seq, op)| (seq, op.to_owned())));
        assert!(inner.pending_batches.lock().await.contains_key(&6));
        close_session_inner(&inner, SessionCloseReason::ClientClosed)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn abort_preempts_queued_ready_before_admission() {
        let inner = open_test_session().await;
        inner.in_flight_begins.lock().await.insert("queued".into());
        let guard = inner.dc_send_lock.lock().await;
        let mut send = Box::pin(inner.send_command_updates(
            vec![CommandUpdate::Ready {
                command: CommandPayload::Inspect {},
                command_id: "queued".into(),
                input_video_capture_ntp_ms: None,
            }],
            true,
            None,
        ));
        assert!(futures_util::poll!(&mut send).is_pending());
        let mut abort = Box::pin(inner.abort_in_flight());
        assert!(futures_util::poll!(&mut abort).is_pending());
        drop(guard);
        let error = send.await.err().expect("abort must win");
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 2);
        assert_eq!(error.to_string(), "command batch aborted before registration");
        // The synthetic channel is not connected; only the cancellation attempts a send.
        assert!(abort.await.is_err());
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 3);
        assert!(inner.pending_batches.lock().await.is_empty());
        assert!(close_session_inner(&inner, SessionCloseReason::ClientClosed)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn close_cancels_pending_results_and_rejects_queued_registration() {
        let inner = open_test_session().await;
        let (tx, mut rx) = oneshot::channel();
        inner.pending_batches.lock().await.insert(
            1,
            PendingBatchWaiter {
                expected_ids: vec!["first".into()],
                collected_results: Vec::new(),
                tx,
                times: None,
            },
        );

        // Queue a second command past the open check, then block the close packet too.
        inner.in_flight_begins.lock().await.insert("second".into());
        *inner.open_press.lock().unwrap() = Some("held".into());
        let guard = inner.dc_send_lock.lock().await;
        let mut send = Box::pin(inner.send_command_updates(
            vec![CommandUpdate::Ready {
                command: CommandPayload::Release {},
                command_id: "second".into(),
                input_video_capture_ntp_ms: None,
            }],
            true,
            None,
        ));
        assert!(futures_util::poll!(&mut send).is_pending());
        let mut close = Box::pin(close_session_inner(
            &inner,
            SessionCloseReason::ClientClosed,
        ));
        assert!(futures_util::poll!(&mut close).is_pending());
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        drop(guard);
        let err = send.await.err().expect("queued registration must fail");
        assert_eq!(
            err.to_string(),
            "WebRTC session closed before command registration"
        );
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 2);
        assert!(inner.in_flight_begins.lock().await.contains("second"));
        assert_eq!(inner.open_press.lock().unwrap().as_deref(), Some("held"));
        assert!(close.await.unwrap());
        assert!(inner.pending_batches.lock().await.is_empty());
    }

    #[tokio::test]
    async fn sampling_failure_and_replacement_share_one_release() {
        let mut inner = open_test_session().await;
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        Arc::get_mut(&mut inner).unwrap().capture_writes = Some(tx);
        *inner.open_press.lock().unwrap() = Some("drag".into());
        let guard = inner.dc_send_lock.lock().await;
        let mut failure = Box::pin(inner.abort_turn(Some(0)));
        let mut replacement = Box::pin(inner.abort_in_flight());
        assert!(futures_util::poll!(&mut failure).is_pending());
        assert!(futures_util::poll!(&mut replacement).is_pending());
        drop(guard);
        failure.await.unwrap();
        replacement.await.unwrap();
        assert!(writes.try_recv().unwrap().contains("cmd_release_"));
        assert!(writes.try_recv().is_err(), "duplicate release after replacement");
        assert_eq!(inner.abort_epoch(), 2);
        inner.close_connection().await;
    }

    #[tokio::test]
    async fn queued_abort_cleanup_precedes_close_notice() {
        let inner = open_test_session().await;
        inner.in_flight_begins.lock().await.insert("started".into());
        *inner.open_press.lock().unwrap() = Some("held".into());
        let guard = inner.dc_send_lock.lock().await;
        let mut cleanup = Box::pin(inner.abort_in_flight());
        assert!(futures_util::poll!(&mut cleanup).is_pending());
        let handle = SessionHandle {
            inner: inner.clone(),
        };
        let mut stop = Box::pin(handle.send_stop());
        assert!(futures_util::poll!(&mut stop).is_pending());
        let mut close = Box::pin(close_session_inner(
            &inner,
            SessionCloseReason::ClientClosed,
        ));
        assert!(futures_util::poll!(&mut close).is_pending());
        drop(guard);
        // The synthetic channel is unconnected, but cleanup must reach the write.
        assert!(cleanup.await.is_err());
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 3);
        assert!(stop.await.is_err());
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 4);
        assert!(close.await.unwrap());
    }

    #[tokio::test]
    async fn slow_peer_close_continues_after_shutdown_deadline() {
        let inner = open_test_session().await;
        let resume = Arc::new(Notify::new());
        let gate = resume.clone();
        let (done, mut events) = mpsc::unbounded_channel();
        inner.pc.on_peer_connection_state_change(Box::new(move |state| {
            let gate = gate.clone();
            let done = done.clone();
            Box::pin(async move {
                if state == RTCPeerConnectionState::Closed {
                    let _ = done.send("entered");
                    gate.notified().await;
                    let _ = done.send("finished");
                }
            })
        }));
        tokio::time::timeout(Duration::from_secs(4), inner.close_connection())
            .await
            .expect("shutdown must return while peer teardown is blocked");
        assert_eq!(events.try_recv().unwrap(), "entered");
        resume.notify_one();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), events.recv()).await.unwrap(),
            Some("finished")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn inspect_cancellation_preserves_admitted_write_until_transport_timeout() {
        let mut inner = open_test_session().await;
        Arc::get_mut(&mut inner).unwrap().stall_write = true;
        let fifo = inner.dc_send_lock.lock().await;
        let mut queued = Box::pin(inner.request_screen_inspect());
        assert!(futures_util::poll!(&mut queued).is_pending());
        tokio::task::yield_now().await;
        drop(queued);
        drop(fifo);
        tokio::task::yield_now().await;
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 2);

        let mut active = Box::pin(inner.request_screen_inspect());
        assert!(futures_util::poll!(&mut active).is_pending());
        tokio::task::yield_now().await;
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 3);
        drop(active);
        tokio::task::yield_now().await;
        assert!(inner.dc_send_lock.try_lock().is_err());
        tokio::time::advance(ICE_DISCONNECT + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(*inner.stop_writes.borrow());
        assert!(inner.request_screen_inspect().await.is_err());
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn client_close_releases_stalled_write_and_queued_command() {
        let mut inner = open_test_session().await;
        Arc::get_mut(&mut inner).unwrap().stall_write = true;
        let (events, mut seen) = mpsc::unbounded_channel();
        let handler: Arc<dyn SkyBridgeSessionHandler> = Arc::new(Handler(
            events,
            SessionHandle {
                inner: inner.clone(),
            },
        ));
        let command = || {
            vec![CommandUpdate::Ready {
                command: CommandPayload::Inspect {},
                command_id: "inspect".into(),
                input_video_capture_ntp_ms: None,
            }]
        };
        let mut active = Box::pin(inner.send_command_updates(command(), true, None));
        assert!(futures_util::poll!(&mut active).is_pending());
        assert!(inner.pending_batches.lock().await.contains_key(&2));
        let mut queued = Box::pin(inner.send_command_updates(command(), false, None));
        assert!(futures_util::poll!(&mut queued).is_pending());
        let close = handle_datachannel_message(
            &inner,
            &handler,
            DataChannelMessage {
                is_string: true,
                data: Bytes::from_static(br#"{"type":"session.close"}"#),
            },
        );
        tokio::time::timeout(Duration::from_secs(4), async {
            let (closed, active, queued) = tokio::join!(close, active, queued);
            closed.unwrap();
            assert!(active.is_err() && queued.is_err());
            assert!(matches!(
                seen.recv().await,
                Some(Seen::Closed(reason)) if reason == "client_closed"
            ));
        })
        .await
        .expect("shutdown stranded a sender or the close callback");
        assert!(inner.pending_batches.lock().await.is_empty());
        assert_eq!(inner.next_batch_seq.load(Ordering::SeqCst), 3);
    }

    /// The session must end once and then leave memory.
    async fn assert_ends(seen: &mut mpsc::UnboundedReceiver<Seen>, session: Weak<SessionInner>) {
        let reason = match tokio::time::timeout(Duration::from_secs(30), seen.recv()).await {
            Ok(Some(Seen::Closed(reason))) => reason,
            _ => panic!("the session never ended"),
        };
        for _ in 0..100 {
            if session.strong_count() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(seen.try_recv().is_err(), "ended twice, first: {reason}");
        assert_eq!(session.strong_count(), 0, "still in memory after: {reason}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_ends_once_when_setup_fails_or_is_abandoned() {
        let api = build_webrtc_api_for_offer_with_mode("", false, None).unwrap();
        let client = api.new_peer_connection(Default::default()).await.unwrap();
        client.create_data_channel("test", None).await.unwrap();
        let valid = client.create_offer(None).await.unwrap().sdp;

        for (offer, abandon) in [("not an offer".to_owned(), false), (valid, true)] {
            let (events, mut seen) = mpsc::unbounded_channel();
            let config = GatewayConfig::default();
            let mut setup = Box::pin(accept_webrtc_session(
                offer,
                BootstrapSessionOffer::default(),
                &config,
                Arc::new(Backend(events)),
            ));
            let session = if abandon {
                // The request is dropped at the first wait after the session has started.
                tokio::select! {
                    biased;
                    session = started(&mut seen) => session,
                    result = &mut setup => panic!("setup finished first: {}", result.is_ok()),
                }
            } else {
                assert!((&mut setup).await.is_err());
                started(&mut seen).await
            };
            drop(setup);
            assert_ends(&mut seen, session).await;
        }
        client.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simulator_counts_invalid_batches_and_stale_commands() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (events, mut seen) = mpsc::unbounded_channel();
        let router = crate::axum_router(Arc::new(Backend(events)), GatewayConfig::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let executor = Arc::new(RecordingActionExecutor::default());
        let client = SkyBridgeSimClient::connect(
            SimConnectOptions {
                base_url: format!("http://{addr}"),
                ..SimConnectOptions::default()
            },
            executor.clone(),
        )
        .await
        .unwrap();
        let session = started(&mut seen).await.upgrade().unwrap();
        client
            .send_video_frame_rgb24(64, 64, &[0; 64 * 64 * 3], None)
            .await
            .unwrap();
        session
            .write_text(r#"{"type":"computer.commands","batch_seq":1}"#.into())
            .await
            .unwrap();
        let batch = |batch_seq| ServerWireEvent::ComputerCommands {
            batch_seq,
            updates: vec![CommandUpdate::Ready {
                command_id: "stale".into(),
                input_video_capture_ntp_ms: None,
                command: CommandPayload::Click {
                    button: "left".into(),
                },
            }],
        };
        session.send_wire_event(&batch(2)).await.unwrap();
        session.send_wire_event(&batch(1)).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut events = client.server_events_rx.lock().await;
            while !matches!(
                events.recv().await.unwrap(),
                ServerWireEvent::ComputerCommands { batch_seq: 1, .. }
            ) {}
            while client.protocol_faults() > 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!((client.protocol_faults(), client.stale_commands()), (2, 1));
        assert!(executor.clicks.lock().unwrap().is_empty());
        client.close().await.unwrap();
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_ends_once_when_the_client_leaves_or_vanishes() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (events, mut seen) = mpsc::unbounded_channel();
        let router = crate::axum_router(Arc::new(Backend(events)), GatewayConfig::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await });

        for ending in ["goodbye", "hang up", "vanish"] {
            // The client runs apart from the server, so it can stop without saying goodbye.
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let client = runtime
                .spawn(SkyBridgeSimClient::connect(
                    SimConnectOptions {
                        base_url: format!("http://{addr}"),
                        ..SimConnectOptions::default()
                    },
                    Arc::new(RecordingActionExecutor::default()),
                ))
                .await
                .unwrap()
                .unwrap();
            let session = started(&mut seen).await;
            let goodbye = ClientWireEvent::SessionClose {
                event_id: "bye".to_owned(),
            };
            match ending {
                "goodbye" => client.send_client_event(&goodbye).await.unwrap(),
                "hang up" => client.close().await.unwrap(),
                _ => {}
            }
            if ending == "vanish" {
                runtime.shutdown_background();
                assert_ends(&mut seen, session).await;
            } else {
                assert_ends(&mut seen, session).await;
                runtime.shutdown_background();
            }
        }
        server.abort();
    }
}
