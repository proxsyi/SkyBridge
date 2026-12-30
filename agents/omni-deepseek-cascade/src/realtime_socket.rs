//! Shared Realtime WebSocket connection.
//!
//! One task owns each socket and routes events to the request that caused them.
//! It lives only as long as a `Hub` or an unfinished `Feed` needs it. Failure
//! reasons are fixed strings, so provider text, URLs and keys never reach a log.

use crate::config::SecretApiKey;
use crate::cua_client::CuaFrameInput;
use crate::realtime_wire::{self, rejected};
use anyhow::{anyhow, bail, Result};
use futures_util::future::BoxFuture;
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Mutex, Notify};
use tokio::time::{sleep, sleep_until, timeout, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{header::AUTHORIZATION, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a cancelled response may stay unfinished before the socket is retired.
const CANCEL_GRACE: Duration = Duration::from_secs(5);

const MAX_REQUEST_BYTES: usize = 32 * 1024 * 1024;
const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_QUEUED_BYTES: usize = 16 * 1024 * 1024;
const MAX_QUEUED_EVENTS: usize = 1024;
const MAX_ACTIVE: usize = 16;
const MAX_OUTBOUND: usize = 64;
const MAX_FINISHED_IDS: usize = 256;
const MAX_ID_BYTES: usize = 256;

const CANCEL_PREFIX: &str = "skybridge-cancel-";
const OBSERVATION_PREFIX: &str = "skybridge-observation-";

/// Offered in the handshake only after an opt-in. The provider must answer with the same header.
const EXTENSION_HEADER: &str = "skybridge-extensions";
const DUPLEX_OBSERVATIONS: &str = "duplex-observations.v1";
/// Shortest time between two pictures for one response.
const OBSERVATION_INTERVAL: Duration = Duration::from_millis(500);
const OBSERVATION_POLL: Duration = Duration::from_millis(50);
/// A picture that waited longer for the writer is dropped, and a new one is taken.
const MAX_OBSERVATION_AGE: Duration = Duration::from_secs(1);
/// Bounds how long one picture can hold up a cancellation behind it.
const MAX_OBSERVATION_BYTES: usize = 2 * 1024 * 1024;

const CLOSED: &str = "Realtime connection closed before the response finished";
const SEND_FAILED: &str = "Realtime connection could not send";
const MALFORMED: &str = "Realtime provider sent a malformed event";
const AMBIGUOUS: &str = "Realtime provider sent conflicting response IDs";
const REJECTED: &str = "Realtime provider reported an error";
const OVERFLOW: &str = "Realtime response exceeded its buffer";

type Failure = &'static str;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Clones share one lazily opened socket.
#[derive(Clone)]
pub(crate) struct Hub {
    inner: Arc<Inner>,
}

struct Inner {
    endpoint: String,
    model: String,
    key: SecretApiKey,
    /// Whether to offer the observation extension.
    duplex: bool,
    next_serial: AtomicU64,
    connection: Mutex<Option<Connection>>,
}

#[derive(Clone)]
struct Connection {
    // Cloning a connection under the slot lock reserves it through admission.
    leases: Arc<()>,
    commands: mpsc::Sender<Start>,
    /// Carries at most one message per `Feed`, so it stays small.
    drops: mpsc::UnboundedSender<u64>,
    /// Present only if this provider accepted the observation extension.
    lane: Option<Arc<Lane>>,
}

/// Returns a screen newer than the given capture time, or `None` if there is none yet.
pub(crate) type NextScreen =
    Arc<dyn Fn(i64) -> BoxFuture<'static, Option<CuaFrameInput>> + Send + Sync>;

/// Where one turn gets later screens, and whether they may still be sent.
#[derive(Clone)]
pub(crate) struct Observations {
    /// `None` is final: it ends the updates of this turn.
    pub(crate) floor: FrameFloor,
    pub(crate) next: NextScreen,
}

/// Holds at most one picture, outside the message queue, so a newer one replaces it and
/// cancellations never wait for one that has not started.
#[derive(Default)]
struct Lane {
    waiting: std::sync::Mutex<Option<Picture>>,
    ready: Notify,
    issued: AtomicU64,
}

struct Picture {
    // Weak, so a waiting picture never keeps an idle connection reserved.
    shared: Weak<Shared>,
    floor: FrameFloor,
    offered: Instant,
    capture: i64,
    size: (u32, u32),
    image_url: String,
}

impl Lane {
    fn waiting(&self) -> std::sync::MutexGuard<'_, Option<Picture>> {
        self.waiting.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn offer(&self, picture: Picture) {
        let replaced = self.waiting().replace(picture);
        drop(replaced);
        self.ready.notify_one();
    }

    /// The writer calls this when it is idle and sends the result at once. Every condition is
    /// checked here, because the picture may have waited behind another write.
    fn admit(&self) -> Option<Message> {
        let picture = self.waiting().take()?;
        let shared = picture.shared.upgrade()?;
        let mut observing = shared.observing();
        if !observing.wants_picture()
            || picture.capture <= observing.after
            || picture.offered.elapsed() > MAX_OBSERVATION_AGE
        {
            return None;
        }
        let response_id = observing.response_id.clone()?;
        let id = format!("{OBSERVATION_PREFIX}{}", self.issued.load(Ordering::Relaxed));
        let event = realtime_wire::observation(
            &id,
            &response_id,
            picture.capture,
            picture.size,
            picture.image_url,
        );
        let message = Message::text(event.to_string());
        // Last, so nothing slow separates this check from the write.
        if frame_retired(picture.capture, &picture.floor) {
            return None;
        }
        self.issued.fetch_add(1, Ordering::Relaxed);
        observing.after = picture.capture;
        observing.sent_at = Some(Instant::now());
        observing.in_flight = Some(id);
        Some(message)
    }

    /// Whether this exact event ID was sent on this connection.
    fn has_issued(&self, serial: &str) -> bool {
        serial.parse::<u64>().is_ok_and(|number| {
            number < self.issued.load(Ordering::Relaxed) && serial == number.to_string()
        })
    }
}

/// Pends forever on a connection without the extension.
async fn picture_offered(lane: Option<&Lane>) {
    match lane {
        Some(lane) => lane.ready.notified().await,
        None => std::future::pending().await,
    }
}

/// What one response may still receive.
#[derive(Default)]
struct Observing {
    /// Known once the provider created the response.
    response_id: Option<String>,
    /// Set for good when the text is final or the response ended, failed or was cancelled.
    ended: bool,
    /// The picture that the provider has not accepted yet.
    in_flight: Option<String>,
    sent_at: Option<Instant>,
    /// Capture time of the newest picture the provider has.
    after: i64,
}

impl Observing {
    fn wants_picture(&self) -> bool {
        !self.ended
            && self.response_id.is_some()
            && self.in_flight.is_none()
            && self.sent_at.is_none_or(|sent| sent.elapsed() >= OBSERVATION_INTERVAL)
    }
}

/// Takes later screens for one response. Dropping it stops that.
pub(crate) struct Observer(tokio::task::JoinHandle<()>);

impl Drop for Observer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Screen frame retired before provider admission")]
pub(crate) struct RetiredFrame;

/// A bound check returning None retires the request regardless of its video timestamp.
pub(crate) type FrameFloor = Arc<dyn Fn() -> Option<i64> + Send + Sync>;

pub(crate) fn frame_retired(capture: i64, floor: &FrameFloor) -> bool {
    floor().is_none_or(|minimum| capture < minimum)
}

struct Start {
    frame: Option<(i64, FrameFloor)>,
    serial: u64,
    tag: String,
    text: Utf8Bytes,
    events: mpsc::Sender<(usize, Value)>,
    shared: Arc<Shared>,
    /// Dropped unanswered only if the request was never queued for sending.
    admitted: oneshot::Sender<Result<()>>,
}

struct Shared {
    // Held by both the consumer and the router, including pending cancellations.
    _lease: Arc<()>,
    queued_bytes: AtomicUsize,
    failure: OnceLock<Failure>,
    observing: std::sync::Mutex<Observing>,
}

impl Shared {
    fn observing(&self) -> std::sync::MutexGuard<'_, Observing> {
        self.observing.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn end_observing(&self) {
        self.observing().ended = true;
    }
}

/// Events for one response. Dropping it early cancels the response.
pub(crate) struct Feed {
    lane: Option<Arc<Lane>>,
    serial: u64,
    events: mpsc::Receiver<(usize, Value)>,
    shared: Arc<Shared>,
    drops: mpsc::UnboundedSender<u64>,
}

/// One transport-only handshake. The worker never writes the live slot; dropping
/// this owner cancels a handshake or releases the idle candidate's channels.
pub(crate) struct Replacement {
    inner: Arc<Inner>,
    original: std::sync::Weak<()>,
    task: tokio::task::JoinHandle<()>,
    result: oneshot::Receiver<Connection>,
    candidate: Option<Connection>,
}

impl Drop for Replacement {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Replacement {
    pub(crate) fn finished(&self) -> bool {
        self.task.is_finished()
    }

    pub(crate) fn obsolete(&mut self) -> bool {
        if self.original.strong_count() == 0 {
            return true;
        }
        if self.candidate.is_none() && self.finished() {
            self.candidate = self.result.try_recv().ok();
            if self.candidate.is_none() {
                return true;
            }
        }
        self.candidate.as_ref().is_some_and(|c| c.commands.is_closed())
    }

    pub(crate) fn try_install(&mut self) -> bool {
        if self.obsolete() || self.candidate.is_none() {
            return false;
        }
        let Ok(mut slot) = self.inner.connection.try_lock() else { return false };
        let Some(current) = slot.as_ref() else { return false };
        // No other lease can be acquired while we hold the slot. Don't replace
        // a newer reconnect, a queued request, or a feed still draining events.
        if !self.original.ptr_eq(&Arc::downgrade(&current.leases))
            || Arc::strong_count(&current.leases) != 1
        {
            return false;
        }
        *slot = self.candidate.take();
        true
    }
}

impl Hub {
    pub(crate) fn prepare_replacement(&self) -> Option<Replacement> {
        let slot = self.inner.connection.try_lock().ok()?;
        let current = slot.as_ref().filter(|c| !c.commands.is_closed())?;
        let original = Arc::downgrade(&current.leases);
        let inner = self.inner.clone();
        let (tx, result) = oneshot::channel();
        let task = tokio::spawn(async move {
            if let Ok(connection) = inner.open().await {
                let _ = tx.send(connection);
            }
        });
        Some(Replacement { inner: self.inner.clone(), original, task, result, candidate: None })
    }

    pub(crate) fn new(endpoint: String, model: String, key: SecretApiKey) -> Self {
        Self::with_duplex(endpoint, model, key, false)
    }

    /// `duplex` offers the observation extension to the provider in each handshake.
    pub(crate) fn with_duplex(
        endpoint: String,
        model: String,
        key: SecretApiKey,
        duplex: bool,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                endpoint,
                model,
                key,
                duplex,
                next_serial: AtomicU64::new(0),
                connection: Mutex::new(None),
            }),
        }
    }

    /// Opens the shared socket if none is open. Sends no request, and a
    /// concurrent `start` waits for this handshake instead of opening another.
    pub(crate) async fn preconnect(&self) -> Result<()> {
        self.inner.connection().await?;
        Ok(())
    }

    pub(crate) async fn start(&self, tag: String, request: Value) -> Result<Feed> {
        self.start_checked(tag, request, None).await
    }

    pub(crate) async fn start_checked(
        &self,
        tag: String,
        request: Value,
        frame: Option<(i64, FrameFloor)>,
    ) -> Result<Feed> {
        let text = serde_json::to_string(&request)
            .map_err(|_| anyhow!("Realtime request could not be encoded"))?;
        if text.len() > MAX_REQUEST_BYTES {
            bail!("Realtime request is too large");
        }
        let text = Utf8Bytes::from(text);

        // The second attempt covers a socket that ended before it accepted the
        // request. A request that may have been sent is never repeated.
        for _ in 0..2 {
            let connection = self.inner.connection().await?;
            let serial = self.inner.next_serial.fetch_add(1, Ordering::Relaxed);
            let (events, receiver) = mpsc::channel(MAX_QUEUED_EVENTS);
            let (admitted, admission) = oneshot::channel();
            let shared = Arc::new(Shared {
                _lease: connection.leases.clone(),
                queued_bytes: AtomicUsize::new(0),
                failure: OnceLock::new(),
                observing: Default::default(),
            });
            let feed = Feed {
                lane: connection.lane.clone(),
                serial,
                events: receiver,
                shared: shared.clone(),
                drops: connection.drops.clone(),
            };
            let start = Start {
                frame: frame.clone(),
                serial,
                tag: tag.clone(),
                text: text.clone(),
                events,
                shared,
                admitted,
            };
            if connection.commands.send(start).await.is_err() {
                continue;
            }
            match admission.await {
                Ok(Ok(())) => return Ok(feed),
                Ok(Err(reason)) => return Err(reason),
                Err(_) => continue,
            }
        }
        bail!("Realtime connection closed before accepting the request")
    }
}

impl Inner {
    async fn connection(&self) -> Result<Connection> {
        let mut slot = self.connection.lock().await;
        if let Some(connection) = slot.as_ref().filter(|open| !open.commands.is_closed()) {
            return Ok(connection.clone());
        }
        *slot = None;
        let connection = self.open().await?;
        *slot = Some(connection.clone());
        Ok(connection)
    }

    async fn open(&self) -> Result<Connection> {
        let (socket, duplex) = self.connect().await?;
        let lane = duplex.then(Arc::<Lane>::default);
        let (commands, command_rx) = mpsc::channel(MAX_ACTIVE);
        let (drops, drop_rx) = mpsc::unbounded_channel();
        // Ends once its channels close or the socket fails; every wait after
        // that point has a deadline.
        tokio::spawn(run(socket, command_rx, drop_rx, lane.clone()));
        Ok(Connection { leases: Arc::new(()), commands, drops, lane })
    }

    /// Also returns whether the provider accepted the observation extension.
    async fn connect(&self) -> Result<(Socket, bool)> {
        // Underlying errors can quote the URL, so they are replaced, not wrapped.
        let mut url =
            Url::parse(&self.endpoint).map_err(|_| anyhow!("Realtime endpoint is invalid"))?;
        url.query_pairs_mut().append_pair("model", &self.model);
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| anyhow!("Realtime endpoint is invalid"))?;
        if !self.key.is_empty() {
            let mut value = HeaderValue::from_str(&format!("Bearer {}", self.key.expose()))
                .map_err(|_| anyhow!("Realtime API key is not a valid header value"))?;
            value.set_sensitive(true);
            request.headers_mut().insert(AUTHORIZATION, value);
        }
        if self.duplex {
            let offer = HeaderValue::from_static(DUPLEX_OBSERVATIONS);
            request.headers_mut().insert(EXTENSION_HEADER, offer);
        }
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
        }
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES))
            .max_write_buffer_size(2 * MAX_REQUEST_BYTES);
        // A redirect is a failed handshake here; the key is never forwarded.
        match timeout(
            CONNECT_TIMEOUT,
            connect_async_with_config(request, Some(config), true),
        )
        .await
        {
            Ok(Ok((socket, response))) => {
                let mut answers = response.headers().get_all(EXTENSION_HEADER).iter();
                let accepted = answers
                    .next()
                    .is_some_and(|value| value.as_bytes() == DUPLEX_OBSERVATIONS.as_bytes())
                    && answers.next().is_none();
                Ok((socket, self.duplex && accepted))
            }
            Ok(Err(_)) => bail!("Realtime connection failed"),
            Err(_) => bail!("Realtime connection timed out"),
        }
    }
}

impl Feed {
    /// Returns the next text delta, the end of the text or the final `response.done`.
    pub(crate) async fn recv(&mut self) -> Result<Value> {
        match self.events.recv().await {
            Some((bytes, event)) => {
                if let Some(reason) = self.shared.failure.get() {
                    bail!(*reason);
                }
                self.shared.queued_bytes.fetch_sub(bytes, Ordering::Relaxed);
                Ok(event)
            }
            None => Err(anyhow!(self.shared.failure.get().copied().unwrap_or(CLOSED))),
        }
    }

    /// Sends later screens while this response streams text. Returns `None` if the provider did
    /// not accept the extension. `after` is the capture time of the picture in the request.
    pub(crate) fn observe(&self, source: Observations, after: i64) -> Option<Observer> {
        let lane = self.lane.clone()?;
        self.shared.observing().after = after;
        let shared = Arc::downgrade(&self.shared);
        Some(Observer(tokio::spawn(async move {
            loop {
                sleep(OBSERVATION_POLL).await;
                let wanted = {
                    let Some(shared) = shared.upgrade() else { return };
                    let observing = shared.observing();
                    if observing.ended {
                        return;
                    }
                    observing.wants_picture().then_some(observing.after)
                };
                if (source.floor)().is_none() {
                    return;
                }
                let Some(after) = wanted else { continue };
                let Some(screen) = (source.next)(after).await else { continue };
                let image_url = realtime_wire::jpeg_url(&screen.jpeg_bytes);
                if image_url.len() > MAX_OBSERVATION_BYTES {
                    return;
                }
                lane.offer(Picture {
                    shared: shared.clone(),
                    floor: source.floor.clone(),
                    offered: Instant::now(),
                    capture: screen.capture_ntp_ms,
                    size: (screen.width, screen.height),
                    image_url,
                });
            }
        })))
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        // Before the socket task sees the drop, so no picture can overtake the cancellation.
        self.shared.end_observing();
        // Close first: if the request is still waiting to be accepted, the
        // socket task sees a closed channel and never sends it.
        self.events.close();
        let _ = self.drops.send(self.serial);
    }
}

async fn run(
    socket: Socket,
    commands: mpsc::Receiver<Start>,
    drops: mpsc::UnboundedReceiver<u64>,
    lane: Option<Arc<Lane>>,
) {
    let (mut sink, mut stream) = socket.split();
    let (outbound, mut queue) = mpsc::channel::<Message>(MAX_OUTBOUND);
    let pictures = lane.clone();
    // Writes run beside reads so a large request cannot stall other responses.
    let write = async move {
        loop {
            let message = tokio::select! {
                // Requests and cancellations always go before a picture.
                biased;
                message = queue.recv() => match message {
                    Some(message) => message,
                    None => break,
                },
                // Each earlier write was flushed, so an admitted picture is written now.
                () = picture_offered(pictures.as_deref()) => {
                    match pictures.as_ref().and_then(|lane| lane.admit()) {
                        Some(message) => message,
                        None => continue,
                    }
                }
            };
            if !matches!(timeout(SEND_TIMEOUT, sink.send(message)).await, Ok(Ok(()))) {
                return;
            }
        }
        let _ = sink.close().await;
    };
    tokio::pin!(write);

    let mut session = Session {
        lane,
        commands,
        drops,
        outbound,
        active: HashMap::new(),
        finished: VecDeque::new(),
        next_cancel: 0,
        open: true,
        retiring: false,
    };
    let (result, writable) = tokio::select! {
        () = &mut write => (Err(SEND_FAILED), false),
        result = session.run(&mut stream) => (result, true),
    };
    session.commands.close();
    if let Err(reason) = result {
        for entry in session.active.values() {
            let _ = entry.shared.failure.set(reason);
        }
    }
    // Ends every feed, returns unaccepted requests and closes the write queue.
    drop(session);
    if writable && result.is_ok() {
        let _ = timeout(CLOSE_TIMEOUT, write).await;
    }
}

struct Entry {
    serial: u64,
    response_id: Option<String>,
    seen: std::collections::HashSet<String>,
    item: Option<String>,
    /// Set by `response.output_text.done`; any later text event is invalid.
    text_ended: bool,
    /// `None` once the feed is dropped or failed; later events are discarded.
    events: Option<mpsc::Sender<(usize, Value)>>,
    shared: Arc<Shared>,
    cancel_deadline: Option<Instant>,
}

struct Session {
    lane: Option<Arc<Lane>>,
    commands: mpsc::Receiver<Start>,
    drops: mpsc::UnboundedReceiver<u64>,
    outbound: mpsc::Sender<Message>,
    active: HashMap<String, Entry>,
    finished: VecDeque<String>,
    next_cancel: u64,
    /// Whether the command channel can still yield requests.
    open: bool,
    /// Set when a cancellation went unanswered; new requests use a new socket.
    retiring: bool,
}

impl Session {
    async fn run(&mut self, stream: &mut SplitStream<Socket>) -> Result<(), Failure> {
        loop {
            let live = self.active.values().any(|entry| entry.events.is_some());
            if !live && (self.retiring || (!self.open && self.active.is_empty())) {
                return Ok(());
            }
            let deadline = self
                .active
                .values()
                .filter_map(|entry| entry.cancel_deadline)
                .min()
                .filter(|_| !self.retiring);
            tokio::select! {
                command = self.commands.recv(), if self.open => match command {
                    Some(start) if !self.retiring => self.admit(start)?,
                    // Dropping it unanswered sends the caller to a new socket.
                    Some(_) => {}
                    None => self.open = false,
                },
                Some(serial) = self.drops.recv() => self.abandon(serial)?,
                frame = stream.next() => match frame {
                    Some(Ok(Message::Text(text))) => self.event(&text)?,
                    Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
                    Some(Ok(Message::Binary(_))) => return Err(MALFORMED),
                    Some(Ok(Message::Close(_)) | Err(_)) | None => return Err(CLOSED),
                },
                () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    self.retiring = true;
                    self.commands.close();
                }
            }
        }
    }

    fn admit(&mut self, start: Start) -> Result<(), Failure> {
        if start.events.is_closed() {
            return Ok(());
        }
        let refusal = if self.active.contains_key(&start.tag) {
            Some("Realtime request tag is already active")
        } else if self.active.len() >= MAX_ACTIVE {
            Some("Too many active Realtime responses")
        } else {
            None
        };
        if let Some(reason) = refusal {
            let _ = start.admitted.send(Err(anyhow!(reason)));
            return Ok(());
        }
        // Handshake, reconnection and channel backpressure can outlive the picture.
        // No await between this check and committing the request to the writer.
        if start.frame.is_some_and(|(capture, floor)| frame_retired(capture, &floor)) {
            let _ = start.admitted.send(Err(RetiredFrame.into()));
            return Ok(());
        }
        self.send(Message::Text(start.text))?;
        self.active.insert(
            start.tag,
            Entry {
                serial: start.serial,
                response_id: None,
                seen: Default::default(),
                item: None,
                text_ended: false,
                events: Some(start.events),
                shared: start.shared,
                cancel_deadline: None,
            },
        );
        let _ = start.admitted.send(Ok(()));
        Ok(())
    }

    fn send(&self, message: Message) -> Result<(), Failure> {
        self.outbound.try_send(message).map_err(|_| SEND_FAILED)
    }

    fn abandon(&mut self, serial: u64) -> Result<(), Failure> {
        let tag = self
            .active
            .iter()
            .find(|(_, entry)| entry.serial == serial)
            .map(|(tag, _)| tag.clone());
        match tag {
            Some(tag) => self.cancel(&tag),
            None => Ok(()),
        }
    }

    /// Stops delivery now and cancels at the provider once the ID is known.
    /// The entry stays until `response.done` so late events have an owner.
    fn cancel(&mut self, tag: &str) -> Result<(), Failure> {
        let Some(entry) = self.active.get_mut(tag) else {
            return Ok(());
        };
        if entry.events.take().is_none() {
            return Ok(());
        }
        entry.shared.end_observing();
        entry.cancel_deadline = Some(Instant::now() + CANCEL_GRACE);
        match entry.response_id.clone() {
            Some(id) => self.send_cancel(&id),
            None => Ok(()),
        }
    }

    fn send_cancel(&mut self, response_id: &str) -> Result<(), Failure> {
        let event_id = format!("{CANCEL_PREFIX}{}", self.next_cancel);
        self.next_cancel += 1;
        let event = json!({
            "type": "response.cancel",
            "event_id": event_id,
            "response_id": response_id,
        });
        self.send(Message::text(event.to_string()))
    }

    fn fail(&mut self, tag: &str, reason: Failure) -> Result<(), Failure> {
        if let Some(entry) = self.active.get(tag) {
            let _ = entry.shared.failure.set(reason);
        }
        self.cancel(tag)
    }

    fn event(&mut self, text: &str) -> Result<(), Failure> {
        let event: Value = serde_json::from_str(text).map_err(|_| MALFORMED)?;
        let rejection = if [&event["error"], &event["response"]["error"],
            &event["response"]["status_details"]["error"]].into_iter().any(crate::cua_client::exhausted) {
            crate::cua_client::LIMIT
        } else { REJECTED };
        match event["type"].as_str() {
            Some("response.created") => {
                let response = &event["response"];
                self.created(response)?;
                // Some compatible servers omit status, but an explicit terminal
                // state cannot start a stream of executable text.
                if rejected(&event)
                    || rejected(response)
                    || response.get("status").is_some_and(|status| status != "in_progress")
                    || !response["status_details"].is_null()
                {
                    // Bind first so the cancellation targets only this response.
                    let tag = response["metadata"]["turn"].as_str().ok_or(MALFORMED)?;
                    return self.fail(tag, rejection);
                }
                Ok(())
            }
            Some(kind @ ("response.output_text.delta" | "response.output_text.done"
                | "response.refusal.delta" | "response.refusal.done"
                | "response.content_part.added" | "response.content_part.done")) => {
                let refused = match kind {
                    "response.refusal.delta" | "response.refusal.done" => true,
                    "response.content_part.added" | "response.content_part.done" => {
                        let part = &event["part"];
                        if part["type"] != "refusal" && !rejected(part) && !rejected(&event) {
                            return Ok(());
                        }
                        true
                    }
                    _ => rejected(&event),
                };
                let Some(tag) = self.owner(&event["response_id"]) else {
                    let id = valid_id(&event["response_id"]).ok_or(MALFORMED)?;
                    return if self.finished.iter().any(|old| old == id) { Ok(()) } else { Err(AMBIGUOUS) };
                };
                let entry = self.active.get_mut(&tag).ok_or(AMBIGUOUS)?;
                if entry.events.is_none() { return Ok(()); }
                if refused {
                    return self.fail(&tag, rejection);
                }
                let ends = kind == "response.output_text.done";
                let field = if ends { "text" } else { "delta" };
                let (Some(item), Some(id)) =
                    (valid_id(&event["item_id"]), valid_id(&event["event_id"]))
                else {
                    return self.fail(&tag, MALFORMED);
                };
                if entry.text_ended
                    || entry.seen.len() >= 16384 || !entry.seen.insert(id.to_owned())
                    || event["output_index"] != 0 || event["content_index"] != 0
                    || entry.item.get_or_insert_with(|| item.to_owned()) != item
                    || !event[field].is_string() {
                    return self.fail(&tag, MALFORMED);
                }
                entry.text_ended = ends;
                if ends {
                    entry.shared.end_observing();
                }
                self.deliver(&tag, text.len(), event)
            }
            Some("response.done") => {
                let response = &event["response"];
                let id = valid_id(&response["id"]).ok_or(MALFORMED)?;
                let tag = response["metadata"]["turn"].as_str().ok_or(MALFORMED)?;
                let Some(active) = self.active.get(tag) else {
                    // Only a previously completed response can safely arrive late.
                    return if self.finished.iter().any(|old| old == id) {
                        Ok(())
                    } else {
                        Err(AMBIGUOUS)
                    };
                };
                if active.response_id.as_deref() != Some(id) {
                    return Err(AMBIGUOUS);
                }
                // The provider is finished, so an overflow here needs no cancel.
                if let Some(mut entry) = self.active.remove(tag) {
                    entry.shared.end_observing();
                    if let Some(id) = entry.response_id.take() {
                        self.finished.push_back(id);
                        if self.finished.len() > MAX_FINISHED_IDS {
                            // Retire before forgetting an ID: a late event must never bind to a new turn.
                            self.retiring = true;
                            self.commands.close();
                        }
                    }
                    // Streamed text is always output 0, so the final item there must match it.
                    let final_item = event.pointer("/response/output/0/id");
                    let mismatched = entry.item.as_deref().is_some_and(|item| {
                        final_item.and_then(valid_id) != Some(item)
                            && event["response"]["status"] == "completed"
                    });
                    if rejection != REJECTED || rejected(&event) || rejected(&event["response"]) {
                        let _ = entry.shared.failure.set(rejection);
                    } else if mismatched {
                        let _ = entry.shared.failure.set(MALFORMED);
                    } else if !entry.offer(text.len(), event) {
                        let _ = entry.shared.failure.set(OVERFLOW);
                    }
                }
                Ok(())
            }
            // Frees the slot only for the exact picture and response. Anything else is ignored,
            // because an acceptance can arrive after its response ended.
            Some("skybridge.observation.accepted") => {
                let entry = self.owner(&event["response_id"]).and_then(|tag| self.active.get(&tag));
                if let Some(entry) = entry {
                    let mut observing = entry.shared.observing();
                    if observing.in_flight.as_deref() == event["observation_id"].as_str() {
                        observing.in_flight = None;
                    }
                }
                Ok(())
            }
            Some("error") => self.provider_error(&event["error"]["event_id"], rejection),
            Some(_) => Ok(()),
            None => Err(MALFORMED),
        }
    }

    fn created(&mut self, response: &Value) -> Result<(), Failure> {
        let (Some(id), Some(tag)) = (
            valid_id(&response["id"]),
            response["metadata"]["turn"].as_str(),
        ) else {
            return Err(MALFORMED);
        };
        let Some(entry) = self.active.get(tag) else {
            return Err(AMBIGUOUS);
        };
        if let Some(known) = entry.response_id.as_deref() {
            return if known == id { Ok(()) } else { Err(AMBIGUOUS) };
        }
        // An ID already used by another response cannot be routed safely.
        if self.owner(&response["id"]).is_some() || self.finished.iter().any(|old| old == id) {
            return Err(AMBIGUOUS);
        }
        let mut cancelled = false;
        if let Some(entry) = self.active.get_mut(tag) {
            entry.response_id = Some(id.to_owned());
            cancelled = entry.events.is_none();
            entry.shared.observing().response_id = Some(id.to_owned());
        }
        if cancelled {
            self.send_cancel(id)?;
        }
        Ok(())
    }

    fn provider_error(&mut self, event_id: &Value, rejection: Failure) -> Result<(), Failure> {
        // Without a request to blame, no active response can be trusted.
        let event_id = event_id.as_str().ok_or(rejection)?;
        // A cancel can lose the race with completion. Ignore only exact IDs
        // issued on this socket, not arbitrary errors sharing the prefix.
        if let Some(suffix) = event_id.strip_prefix(CANCEL_PREFIX) {
            let serial = suffix.parse::<u64>().map_err(|_| REJECTED)?;
            return if serial < self.next_cancel && suffix == serial.to_string() {
                Ok(())
            } else {
                Err(REJECTED)
            };
        }
        // A refused picture ends the updates, not the response. It can also lose the race with
        // completion. Only an exact ID issued on this socket is excused.
        if let (Some(lane), Some(serial)) =
            (&self.lane, event_id.strip_prefix(OBSERVATION_PREFIX))
        {
            if !lane.has_issued(serial) {
                return Err(REJECTED);
            }
            for entry in self.active.values() {
                let mut observing = entry.shared.observing();
                if observing.in_flight.as_deref() == Some(event_id) {
                    observing.ended = true;
                }
            }
            return Ok(());
        }
        let entry = self.active.get(event_id).ok_or(REJECTED)?;
        if entry.response_id.is_some() {
            return self.fail(event_id, rejection);
        }
        let _ = entry.shared.failure.set(rejection);
        self.active.remove(event_id);
        Ok(())
    }

    fn deliver(&mut self, tag: &str, bytes: usize, event: Value) -> Result<(), Failure> {
        let accepted = self
            .active
            .get(tag)
            .is_none_or(|entry| entry.offer(bytes, event));
        if accepted {
            Ok(())
        } else {
            self.fail(tag, OVERFLOW)
        }
    }

    fn owner(&self, id: &Value) -> Option<String> {
        let id = valid_id(id)?;
        self.active
            .iter()
            .find(|(_, entry)| entry.response_id.as_deref() == Some(id))
            .map(|(tag, _)| tag.clone())
    }
}

impl Entry {
    /// Returns false only when the feed's buffer is full.
    fn offer(&self, bytes: usize, event: Value) -> bool {
        let Some(events) = &self.events else {
            return true;
        };
        let queued = self.shared.queued_bytes.fetch_add(bytes, Ordering::Relaxed);
        if queued.saturating_add(bytes) > MAX_QUEUED_BYTES {
            return false;
        }
        !matches!(
            events.try_send((bytes, event)),
            Err(mpsc::error::TrySendError::Full(_))
        )
    }
}

fn valid_id(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= MAX_ID_BYTES)
}
