//! Keeps the latest view ready on its own thread, so callers never wait for the desktop.

use crate::context::{Context, Observation, Request};
use crate::filter;
use crate::model::{Source, Unavailable};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Longest time one capture may take.
const BUDGET: Duration = Duration::from_millis(400);
/// Oldest view that may be used, measured from the start of its capture.
pub(crate) const MAX_AGE: Duration = Duration::from_millis(1_500);
/// Pause between captures. It grows while nothing changes, and a view still stays usable.
const MIN_INTERVAL: Duration = Duration::from_millis(150);
const MAX_INTERVAL: Duration = Duration::from_millis(600);

/// Returns a number that changes whenever earlier views must be dropped, such as after physical
/// input, or `None` once observation is no longer permitted.
pub type Live = Arc<dyn Fn() -> Option<i64> + Send + Sync>;

/// Watches the authorized window until it is dropped.
pub struct Observer {
    shared: Arc<Shared>,
    source: Arc<dyn Source>,
    live: Live,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
}

struct State {
    stop: bool,
    wake: bool,
    /// Only a capture that began at or after this moment can show the result of every action.
    fence: Instant,
    latest: Result<Arc<Observation>, Unavailable>,
    /// The last view a model received.
    delivered: Option<Arc<Observation>>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            stop: false,
            wake: false,
            fence: Instant::now(),
            latest: Err(Unavailable::Stale),
            delivered: None,
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State>, time: Duration) -> MutexGuard<'a, State> {
        self.wake
            .wait_timeout(state, time)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }
}

impl Observer {
    /// Start watching. `None` if the thread could not be created.
    pub fn start(source: Arc<dyn Source>, live: Live) -> Option<Self> {
        let shared = Arc::new(Shared::default());
        let worker = (shared.clone(), source.clone(), live.clone());
        std::thread::Builder::new()
            .name("text-vision".into())
            .spawn(move || watch(&worker.0, &*worker.1, &worker.2))
            .ok()?;
        Some(Self { shared, source, live })
    }

    /// Capture again soon. Does not wait.
    pub fn refresh(&self) {
        self.shared.lock().wake = true;
        self.shared.wake.notify_all();
    }

    /// Actions just finished and need `settle` to show. Every earlier view is retired now.
    pub fn acted(&self, settle: Duration) {
        let mut state = self.shared.lock();
        state.fence = Instant::now() + settle;
        state.latest = Err(Unavailable::Stale);
        state.wake = true;
        drop(state);
        self.shared.wake.notify_all();
    }

    /// A model received `context`, so the next view reports changes relative to it.
    pub fn delivered(&self, context: &Context) {
        let incoming = &context.observation;
        if (self.live)() != Some(incoming.generation) {
            return;
        }
        let mut state = self.shared.lock();
        // A failed capture does not change what the model saw. Keep delivery
        // independent of latest, but never let an older reply roll back the baseline.
        if state.delivered.as_ref().is_none_or(|old| old.started <= incoming.started) {
            state.delivered = Some(incoming.clone());
        }
    }

    /// The latest view, if it is still true. Never waits for a new capture, but checks the
    /// current app and window first, which can block briefly.
    pub fn take(&self, request: &Request<'_>) -> Result<Context, Unavailable> {
        let (observation, delivered) = {
            let state = self.shared.lock();
            (state.latest.clone()?, state.delivered.clone())
        };
        self.check_fresh(&observation)?;
        if self.source.scope()? != observation.scope {
            return Err(Unavailable::Changed);
        }
        // Input or an action may have arrived during that check.
        self.check_fresh(&observation)?;
        Ok(Context::build(observation, delivered.as_deref(), request))
    }

    fn check_fresh(&self, observation: &Arc<Observation>) -> Result<(), Unavailable> {
        let generation = (self.live)().ok_or(Unavailable::Closed)?;
        // A failed scan can retire the view while the caller checks the window.
        let state = self.shared.lock();
        let latest = state.latest.as_ref().map_err(|reason| *reason)?;
        let fresh = Arc::ptr_eq(latest, observation)
            && generation == observation.generation
            && observation.started >= state.fence
            && observation.started.elapsed() <= MAX_AGE;
        fresh.then_some(()).ok_or(Unavailable::Stale)
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        state.stop = true;
        state.latest = Err(Unavailable::Closed);
        state.delivered = None;
        drop(state);
        self.shared.wake.notify_all();
    }
}

fn watch(shared: &Shared, source: &dyn Source, live: &Live) {
    let mut interval = MIN_INTERVAL;
    let mut state = shared.lock();
    loop {
        // A capture before the last action has settled would only be thrown away.
        while !state.stop {
            let settling = state.fence.saturating_duration_since(Instant::now());
            if settling.is_zero() {
                break;
            }
            state = shared.wait(state, settling);
        }
        if state.stop {
            return;
        }
        state.wake = false;
        drop(state);

        let observed = observe(source, live);

        state = shared.lock();
        if state.stop {
            return;
        }
        let quiet = match (&observed, &state.latest) {
            (Ok(new), Ok(old)) => new.shows_same_as(old),
            (new, _) => new.is_err(),
        };
        interval = if quiet { (interval * 2).min(MAX_INTERVAL) } else { MIN_INTERVAL };
        if let (Ok(new), Some(old)) = (&observed, &state.delivered) {
            if new.generation != old.generation {
                state.delivered = None;
            }
        }
        // A failure also retires the previous view.
        state.latest = observed.map(Arc::new);
        let next = Instant::now() + interval;
        while !state.stop && !state.wake {
            let pause = next.saturating_duration_since(Instant::now());
            if pause.is_zero() {
                break;
            }
            state = shared.wait(state, pause);
        }
    }
}

fn observe(source: &dyn Source, live: &Live) -> Result<Observation, Unavailable> {
    let generation = live().ok_or(Unavailable::Closed)?;
    let started = Instant::now();
    let capture = source.capture(started + BUDGET)?;
    let visible = filter::visible(&capture)?;
    if started.elapsed() > BUDGET {
        return Err(Unavailable::TimedOut);
    }
    if live() != Some(generation) {
        return Err(Unavailable::Stale);
    }
    Ok(Observation {
        scope: capture.scope,
        displays: capture.displays,
        items: visible.items,
        ambiguous: visible.ambiguous,
        started,
        generation,
    })
}
