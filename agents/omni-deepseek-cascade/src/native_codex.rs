//! One serialized stdio session per lane. Only clean, completed sessions return to the pool.
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::Stdio,
    sync::{Arc, RwLock},
    time::Duration,
};

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Mutex,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(test)]
pub(crate) static THREADS: AtomicUsize = AtomicUsize::new(0);
#[cfg(test)]
pub(crate) static STARTS: AtomicUsize = AtomicUsize::new(0);
#[cfg(test)]
pub(crate) static INTERRUPTS: AtomicUsize = AtomicUsize::new(0);

const CWD: &str = "/var/empty";
const STARTUP: Duration = Duration::from_secs(12);
const CONTROL: Duration = Duration::from_secs(3);
const IDLE: Duration = Duration::from_secs(90);
const FRAME_LIMIT: usize = 16 * 1024 * 1024;
const INVALID: &str = "Invalid native protocol response";
const CANCELLED: &str = "Native turn cancelled";

/// Base instructions for a screen-only thread that carries the Skydive tools.
const SCREEN_TOOLS: &str = "Follow the supplied response contract. You are authorized to use the four supplied Skydive tools: computer_actions (mouse and keyboard input), look (fresh screen), text_vision (visible text) and execution_result (latest action receipt). Use no other tools.
To use a tool, make an actual tool call. Tool names, calls or JSON written in final text are not executed.
Final text contains only og commands, one per line. For answer and ask, TEXT after the colon is trimmed, then decoded if it is a valid JSON string. Brackets in the reference mark optional fields, not literal characters.
answer X,Y:TEXT displays your reply to the user in Skydive and ends work.
ask X,Y:TEXT displays a question in Skydive and waits for the user.
finish alone ends work without displaying a reply.
These do not type into apps. The text action types into the focused field; press sends keys to macOS. The keyboard and Skydive pointer can open applications and switch windows.
Og input commands in final text remain a valid alternative to computer_actions.";
/// Base instructions for a screen-only thread started without tools.
const SCREEN_NO_TOOLS: &str = "Follow the supplied response contract. Never use independent tools.";

/// The service tier the app server lists as "Fast".
const FAST_TIER: &str = "priority";
const MAX_MODEL_PAGES: usize = 20;

/// One selectable model, as reported by the local app server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CodexModel {
    pub id: String,
    pub name: String,
    pub is_default: bool,
    pub efforts: Vec<String>,
    pub default_effort: Option<String>,
    pub fast: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CodexModelSettings {
    /// `None` keeps the model's own default.
    pub effort: Option<String>,
    pub fast: bool,
}

const BRIDGE_MODEL: &str = "gpt-6-luna";
const BRIDGE_EFFORT: &str = "low";

/// A default turn ignores remembered overrides until a model is explicitly selected.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CodexSettings {
    pub model: Option<String>,
    pub per_model: BTreeMap<String, CodexModelSettings>,
}

/// Shared with running sessions, so a change applies from their next turn.
pub type SharedCodexSettings = Arc<RwLock<CodexSettings>>;

/// The overrides for one turn.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TurnSettings {
    model: Option<String>,
    effort: Option<String>,
    fast: bool,
}

impl TurnSettings {
    fn apply(&self, params: &mut Value) {
        if let Some(model) = &self.model {
            params["model"] = json!(model);
        }
        if let Some(effort) = &self.effort {
            params["effort"] = json!(effort);
        }
        if self.fast {
            params["serviceTier"] = json!(FAST_TIER);
        }
    }
}

fn is_token(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-:/".contains(&b))
}

impl CodexSettings {
    /// Checks form only, for settings read back from disk. `choose` checks availability.
    pub fn is_well_formed(&self) -> bool {
        self.model.iter().chain(self.per_model.keys())
            .chain(self.per_model.values().filter_map(|saved| saved.effort.as_ref()))
            .all(|value| is_token(value))
    }

    /// Select a model from the live list. `None` restores the bridge default.
    /// Without `controls`, the model gets back what was last chosen for it, less
    /// anything it no longer supports. An error changes nothing.
    pub fn choose(
        &mut self,
        available: &[CodexModel],
        model: Option<String>,
        controls: Option<CodexModelSettings>,
    ) -> Result<(), &'static str> {
        let Some(id) = model else {
            if controls.is_some() {
                return Err("Choose a model before changing its settings.");
            }
            self.model = None;
            return Ok(());
        };
        let Some(entry) = available.iter().find(|entry| entry.id == id) else {
            return Err("That model is not available.");
        };
        let supported = |effort: &String| entry.efforts.contains(effort);
        let controls = match controls {
            Some(controls) => {
                if !controls.effort.as_ref().is_none_or(supported) {
                    return Err("That model does not support this effort.");
                }
                if controls.fast && !entry.fast {
                    return Err("That model does not support fast mode.");
                }
                controls
            }
            None => {
                let mut saved = self.per_model.get(&id).cloned().unwrap_or_default();
                saved.effort = saved.effort.filter(|effort| supported(effort));
                saved.fast &= entry.fast;
                saved
            }
        };
        self.per_model.insert(id.clone(), controls);
        self.model = Some(id);
        Ok(())
    }

    /// The model sent for the next turn.
    pub fn model_id(&self) -> &str {
        self.model.as_deref().unwrap_or(BRIDGE_MODEL)
    }

    /// Only what affects a turn: the selected model and its controls.
    pub fn active(&self) -> Self {
        let per_model = self.model.iter()
            .map(|id| (id.clone(), self.per_model.get(id).cloned().unwrap_or_default()))
            .collect();
        Self { model: self.model.clone(), per_model }
    }

    fn turn(&self) -> TurnSettings {
        let Some(model) = &self.model else {
            return TurnSettings {
                model: Some(BRIDGE_MODEL.into()),
                effort: Some(BRIDGE_EFFORT.into()),
                fast: false,
            };
        };
        let saved = self.per_model.get(model).cloned().unwrap_or_default();
        TurnSettings { model: Some(model.clone()), effort: saved.effort, fast: saved.fast }
    }
}

#[derive(Clone, Copy, Default)]
enum ToolMode {
    #[default]
    ScreenOnly,
    Provider,
}

impl ToolMode {
    fn configure(self, command: &mut Command) {
        // Provider mode inherits the user's existing configuration and grants.
        if matches!(self, Self::Provider) { return; }
        {
            for setting in [
                "web_search=\"disabled\"",
                "features.standalone_web_search=false",
                "tools.update_plan.enabled=false",
            ] {
                command.args(["-c", setting]);
            }
        }
        for setting in [
            "approval_policy=\"never\"",
            "sandbox_mode=\"read-only\"",
            "mcp_servers={}",
            "plugins={}",
            "skills.bundled.enabled=false",
            "skills.include_instructions=false",
            "cloud.skills.enabled=false",
            "features.skip_host_skill_discovery=true",
            "tools.experimental_request_user_input.enabled=false",
            "analytics.enabled=false",
            "history.persistence=\"none\"",
            "project_doc_max_bytes=0",
        ] {
            command.args(["-c", setting]);
        }
        for feature in [
            "shell_tool",
            "unified_exec",
            "shell_snapshot",
            "apps",
            "plugins",
            "hooks",
            "plugin_hooks",
            "memories",
            "multi_agent",
            "multi_agent_v2",
            "code_mode",
            "browser_use",
            "computer_use",
            "view_image",
            "image_generation",
            "skill_search",
            "skill_mcp_dependency_install",
            "request_permissions_tool",
            "tool_search",
            "js_repl",
            "goals",
            "enable_fanout",
            "deferred_executor",
        ] {
            command.args(["-c", &format!("features.{feature}=false")]);
        }
    }

    fn instructions(contract: &str) -> String {
        use crate::cua_client::{CUA_SYSTEM_PROMPT, SCREEN_GUIDANCE};
        format!("{SCREEN_GUIDANCE}\n\n{contract}\n\n{CUA_SYSTEM_PROMPT}")
    }

    fn thread_params(self) -> Value {
        if matches!(self, Self::Provider) {
            return json!({"ephemeral": true, "modelProvider": "openai",
                "dynamicTools":crate::hybrid::specs(true),
                "developerInstructions": Self::instructions("Follow the supplied response contract. Use only granted tools.")});
        }
        json!({
            "cwd": CWD, "ephemeral": true, "approvalPolicy": "never", "sandbox": "read-only",
            "modelProvider": "openai", "environments": [], "dynamicTools": crate::hybrid::specs(true),
            "baseInstructions": Self::instructions(SCREEN_TOOLS)
        })
    }

    fn allows_item(self, kind: &str) -> bool {
        matches!(kind, "agentMessage" | "userMessage" | "reasoning" | "contextCompaction" | "dynamicToolCall")
            || matches!(self, Self::Provider)
    }
}

type StopAck = tokio::sync::oneshot::Sender<()>;
type StopReceiver = tokio::sync::mpsc::Receiver<Option<StopAck>>;

struct ActiveTurn {
    cancel: CancellationToken,
    stop: tokio::sync::mpsc::Sender<Option<StopAck>>,
}

// Keep one session from accumulating unlimited detached provider processes.
struct TurnRegistry {
    current: RwLock<Option<ActiveTurn>>,
    capacity: Arc<tokio::sync::Semaphore>,
}

impl Default for TurnRegistry {
    fn default() -> Self {
        Self { current: RwLock::new(None), capacity: Arc::new(tokio::sync::Semaphore::new(4)) }
    }
}

fn stop_request(thread: &str, turn: &str) -> (&'static str, Value) {
    ("turn/steer", json!({
        "threadId": thread, "expectedTurnId": turn,
        "input": [{"type": "text", "text": "stop"}]
    }))
}

#[derive(Clone, Default)]
pub struct NativeCodex {
    mode: ToolMode,
    // None: native cancellation. Some: detach, optionally steering literal stop.
    soft_stop: Option<bool>,
    active: Arc<TurnRegistry>,
    shutdown: CancellationToken,
    action: Arc<Mutex<Option<Session>>>,
    settings: SharedCodexSettings,
}

/// The login probe alone cannot distinguish a working account from an exhausted one.
/// Cache only the denial bit, never account details or provider messages.
pub async fn usage_limited() -> Result<bool> {
    static CACHE: Mutex<Option<(std::time::Instant, Option<bool>)>> = Mutex::const_new(None);
    let mut cache = CACHE.lock().await;
    if let Some((when, value)) = *cache {
        if when.elapsed() < Duration::from_secs(30) {
            return value.context("Usage status unavailable");
        }
    }
    let result = timeout(CONTROL, async {
        let mut session = Session::connect().await?;
        let limits = session.call("account/rateLimits/read", json!({})).await?;
        Ok::<_, anyhow::Error>(!limits["ordinaryUsageAllowed"].as_bool().context(INVALID)?)
    }).await.ok().and_then(Result::ok);
    *cache = Some((std::time::Instant::now(), result));
    result.context("Usage status unavailable")
}

pub async fn probe() -> Result<()> {
    timeout(STARTUP, Session::connect())
        .await
        .context("Native login check timed out")??;
    Ok(())
}

/// Ask the local app server which models this login can use. Starts no thread or turn.
pub async fn models() -> Result<Vec<CodexModel>> {
    let list = async {
        let mut session = Session::connect().await?;
        let mut models = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_MODEL_PAGES {
            let mut params = json!({});
            if let Some(cursor) = &cursor {
                params["cursor"] = json!(cursor);
            }
            let page = session.call("model/list", params).await?;
            let next = read_page(&page, &mut models)?;
            if next.is_none() {
                return Ok(models);
            }
            ensure!(next != cursor, INVALID);
            cursor = next;
        }
        bail!("Native model list too long")
    };
    timeout(STARTUP, list).await.context("Native model list timed out")?
}

/// Adds one page of usable models and returns the cursor for the next page.
fn read_page(page: &Value, models: &mut Vec<CodexModel>) -> Result<Option<String>> {
    for item in page["data"].as_array().context(INVALID)? {
        // Every action turn carries a screenshot. An absent list means no restriction.
        let sees = item["inputModalities"]
            .as_array()
            .is_none_or(|kinds| kinds.iter().any(|kind| kind == "image"));
        if item["hidden"] == true || !sees {
            continue;
        }
        let id = item["model"].as_str().filter(|id| is_token(id)).context(INVALID)?;
        if models.iter().any(|known| known.id == id) {
            continue;
        }
        let efforts: Vec<String> = item["supportedReasoningEfforts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|option| option["reasoningEffort"].as_str())
            .filter(|effort| is_token(effort))
            .map(str::to_owned)
            .collect();
        models.push(CodexModel {
            id: id.to_owned(),
            name: item["displayName"].as_str().filter(|name| !name.is_empty()).unwrap_or(id).to_owned(),
            is_default: id == BRIDGE_MODEL && efforts.iter().any(|effort| effort == BRIDGE_EFFORT),
            default_effort: item["defaultReasoningEffort"].as_str().map(str::to_owned),
            fast: item["serviceTiers"]
                .as_array()
                .is_some_and(|tiers| tiers.iter().any(|tier| tier["id"] == FAST_TIER)),
            efforts,
        });
    }
    Ok(page["nextCursor"].as_str().filter(|cursor| !cursor.is_empty()).map(str::to_owned))
}

type ToolOutput = ((Value, Value), Option<crate::realtime_socket::FrameFloor>, i64);
type ToolRequest = (crate::hybrid::Call, tokio::sync::oneshot::Sender<ToolOutput>);
pub(crate) type ToolSender = tokio::sync::mpsc::Sender<ToolRequest>;

/// One provider turn can span several bridge batches. Yield to the normal
/// receipt and capture loop without relinquishing the stdio worker or Stop lane.
pub(crate) struct ToolTurn {
    worker: futures_util::future::BoxFuture<'static, Result<(String, Pending)>>,
    calls: tokio::sync::mpsc::Receiver<ToolRequest>,
    response: Option<tokio::sync::oneshot::Sender<ToolOutput>>,
    epoch: u64,
}

pub(crate) enum ToolEvent {
    Answer(String, Box<Pending>),
    Call(crate::hybrid::Call),
}

/// Logs only a fixed stage name, never the error text or provider content.
fn log_failure(err: anyhow::Error) -> anyhow::Error {
    let stage = match err.to_string().as_str() {
        CANCELLED => return err,
        INVALID => "protocol",
        crate::cua_client::LIMIT => "usage_limit",
        "Missing native final answer" => "no_final",
        "Unexpected native tool activity" => "tool_rejected",
        "Native turn failed" => "provider_error",
        "Native turn incomplete" => "provider_incomplete",
        "Native request failed" => "rpc_failure",
        "Expected a JPEG frame" => "image_format",
        "Native turn setup timed out" => "setup_timeout",
        "Native start write timed out" | "Native start timed out" => "start_timeout",
        "Native turn stalled" => "idle_timeout",
        "Tool response timed out" | "RPC response timed out" | "Stop write timed out" => "write_timeout",
        "Native write failed" | "Native read failed" | "Incomplete native response" => "transport",
        "Cannot start native app server" => "spawn",
        "Sign in with ChatGPT first" => "login",
        "Native isolation unavailable" => "isolation",
        "Native turns still draining" => "capacity",
        "Native turn worker stopped" => "worker_stopped",
        "Screen frame retired before HTTP compatibility retry" => "retired_after_send",
        _ if err.is::<crate::realtime_socket::RetiredFrame>() => "retired_before_send",
        _ => "other",
    };
    tracing::warn!(stage, "native tool turn failed");
    err
}

impl ToolTurn {
    pub(crate) fn start(
        client: NativeCodex,
        messages: Vec<Value>,
        cancel: CancellationToken,
        floor: Option<crate::realtime_socket::FrameFloor>,
        capture: i64,
        epoch: u64,
    ) -> Self {
        let (sender, calls) = tokio::sync::mpsc::channel(1);
        let worker = Box::pin(async move {
            client
                .run(messages, cancel, Some(sender), move || {
                    crate::cua_client::admit_http_frame(&floor, capture, false).is_ok()
                })
                .await
        });
        Self {
            worker,
            calls,
            response: None,
            epoch,
        }
    }

    pub(crate) fn resume(
        &mut self,
        output: (Value, Value),
        floor: Option<crate::realtime_socket::FrameFloor>,
        capture: i64,
        epoch: u64,
    ) -> Result<()> {
        ensure!(self.epoch == epoch, CANCELLED);
        self.response
            .take()
            .context(INVALID)
            .map_err(log_failure)?
            .send((output, floor, capture))
            .map_err(|_| anyhow!(CANCELLED))
    }

    pub(crate) async fn next(&mut self) -> Result<ToolEvent> {
        tokio::select! {
            biased;
            result = &mut self.worker => {
                let (answer, pending) = result.map_err(log_failure)?;
                Ok(ToolEvent::Answer(answer, Box::new(pending)))
            },
            Some((call,response))=self.calls.recv()=> {
                self.response=Some(response);
                Ok(ToolEvent::Call(call))
            }
        }
    }
}

pub(crate) struct Pending {
    slot: tokio::sync::OwnedMutexGuard<Option<Session>>,
    session: Session,
}

impl Pending {
    pub(crate) fn accept(mut self) {
        *self.slot = Some(self.session);
    }
}

impl NativeCodex {
    pub(crate) fn with_settings(settings: SharedCodexSettings) -> Self {
        Self { settings, ..Self::default() }
    }

    pub(crate) fn for_config(config: &crate::config::AgentServerConfig, settings: SharedCodexSettings) -> Self {
        let mode = if config.native_interaction || config.guardian.is_some() {
            ToolMode::ScreenOnly
        } else {
            ToolMode::Provider
        };
        Self {
            mode,
            soft_stop: (!config.native_interaction).then_some(config.tell_model_to_stop),
            ..Self::with_settings(settings)
        }
    }

    fn admit_turn(&self, cancel: &CancellationToken, admit: impl FnOnce() -> bool) -> Result<StopReceiver> {
        let mut current = self.active.current.write().unwrap();
        ensure!(!cancel.is_cancelled() && !self.shutdown.is_cancelled(), CANCELLED);
        if !admit() {
            return Err(crate::realtime_socket::RetiredFrame.into());
        }
        let (stop, receiver) = tokio::sync::mpsc::channel(1);
        if self.soft_stop.is_some() {
            *current = Some(ActiveTurn { cancel: cancel.clone(), stop });
        }
        Ok(receiver)
    }

    /// Serialize dispatch retirement with admission. Either the old run cannot
    /// start, or its worker owns a stop message before cancellation is visible.
    pub(crate) fn steer_stop(&self, dispatch: &CancellationToken) -> Result<Option<tokio::sync::oneshot::Receiver<()>>> {
        let mut current = self.active.current.write().unwrap();
        let mut reply = None;
        if let Some(active) = current.take().filter(|turn| !turn.cancel.is_cancelled()) {
            let ack = self.soft_stop.filter(|enabled| *enabled).map(|_| {
                let (ack, rx) = tokio::sync::oneshot::channel();
                reply = Some(rx);
                ack
            });
            if active.stop.try_send(ack).is_err() {
                reply = None; // Turn already completed.
            }
        }
        dispatch.cancel();
        Ok(reply)
    }

    /// Session teardown, unlike frontend Stop, also retires detached workers.
    pub(crate) fn shutdown(&self) {
        self.shutdown.cancel();
        self.active.current.write().unwrap().take();
        if let Ok(mut slot) = self.action.try_lock() {
            slot.take();
        }
    }

    /// Reserve only an unused screen lane. A late background job must never
    /// evict history, queue behind a turn, or launch provider integrations.
    pub(crate) fn preconnect(&self) -> Option<tokio::task::JoinHandle<()>> {
        if !matches!(self.mode, ToolMode::ScreenOnly) || self.shutdown.is_cancelled() {
            return None;
        }
        let mut slot = self.action.clone().try_lock_owned().ok()?;
        if slot.as_mut().is_some_and(Session::live) {
            return None;
        }
        slot.take();
        let client = self.clone();
        Some(tokio::spawn(async move {
            let settings = client.settings.read().unwrap().turn();
            tokio::select! {
                biased;
                _ = client.shutdown.cancelled() => {}
                result = timeout(STARTUP, client.empty_thread(settings)) => {
                    if let Ok(Ok(session)) = result {
                        *slot = Some(session);
                        if client.shutdown.is_cancelled() {
                            slot.take();
                        }
                    }
                }
            }
        }))
    }

    async fn empty_thread(&self, settings: TurnSettings) -> Result<Session> {
        let mut session = Session::connect_mode(self.mode).await?;
        session.start_thread(true).await?;
        session.settings = settings;
        Ok(session)
    }

    /// Open an empty action thread before sampling. No picture, goal or turn
    /// is sent here. The normal send path still checks history and admission.
    pub(crate) async fn prepare_action(&self, cancel: &CancellationToken) -> Result<()> {
        let prepare = async {
            let mut slot = self.action.lock().await;
            let settings = self.settings.read().unwrap().turn();
            if slot.as_mut().is_some_and(|s| s.history.is_empty() && s.tools_enabled
                && s.settings == settings && s.live()) {
                return Ok(());
            }
            slot.take();
            *slot = Some(self.empty_thread(settings).await?);
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => bail!(CANCELLED),
            _ = self.shutdown.cancelled() => bail!(CANCELLED),
            result = timeout(STARTUP, prepare) => result.context("Native turn setup timed out")?,
        }
    }

    /// The same processes and threads, unaffected by later settings changes.
    pub(crate) fn pinned(&self) -> Self {
        let settings = self.settings.read().unwrap().active();
        Self { settings: Arc::new(RwLock::new(settings)), ..self.clone() }
    }

    pub(crate) fn model_id(&self) -> String {
        self.settings.read().unwrap().model_id().to_owned()
    }

    /// Adds the same overrides that a turn sends.
    pub(crate) fn describe(&self, body: &mut Value) {
        self.settings.read().unwrap().turn().apply(body);
    }

    /// The same settings with none of this client's processes or threads.
    pub(crate) fn unpooled(&self) -> Self {
        Self { mode: self.mode, soft_stop: self.soft_stop, ..Self::with_settings(self.settings.clone()) }
    }

    /// One-use observations must not enter the pool, but still belong to this
    /// frontend session for Stop and teardown.
    pub(crate) fn isolated_thread(&self) -> Self {
        Self { action: Arc::default(), ..self.clone() }
    }

    pub(crate) async fn run(
        &self,
        messages: Vec<Value>,
        cancel: CancellationToken,
        tools: Option<ToolSender>,
        admit: impl Fn() -> bool + Send + Sync,
    ) -> Result<(String, Pending)> {
        let cancel = cancel.child_token();
        let _on_drop = cancel.clone().drop_guard();
        let prepare = async {
            let permit = self.active.capacity.clone().try_acquire_owned()
                .map_err(|_| anyhow!("Native turns still draining"))?;
            let mut slot = self.action.clone().lock_owned().await;
            let (_, history) = messages.split_last().context("Missing turn")?;
            // Only reuse a thread if all its inputs and outputs are still in the
            // caller's allowed history, including the original frame and instructions.
            if slot.as_ref().is_some_and(|s| !s.history.is_empty() && s.history != history) {
                slot.take();
            }
            // Overrides stick to a thread, so omitting one later would not undo it.
            let settings = self.settings.read().unwrap().turn();
            if slot.as_ref().is_some_and(|s| !s.thread.is_empty() && (s.settings != settings || s.tools_enabled != tools.is_some())) {
                slot.take();
            }
            let mut session = match Session::take_live(&mut slot) {
                Some(session) => session,
                None => Session::connect_mode(self.mode).await?,
            };
            if session.thread.is_empty() {
                session.start_thread(tools.is_some()).await?;
            }
            let warm = !session.history.is_empty();
            session.history = messages.clone();
            let mut params = json!({"threadId": session.thread});
            if matches!(self.mode, ToolMode::ScreenOnly) { params["environments"] = json!([]); }
            settings.apply(&mut params);
            session.settings = settings;
            params["input"] = input(messages, warm)?;
            let request = session.request("turn/start", params)?;
            Ok::<_, anyhow::Error>((slot, session, request, permit))
        };
        let (slot, mut session, request, permit) = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => bail!(CANCELLED),
            _ = cancel.cancelled() => bail!(CANCELLED),
            result = timeout(STARTUP, prepare) => result.context("Native turn setup timed out")??,
        };
        let stops = self.admit_turn(&cancel, admit)?;
        let shutdown = self.shutdown.clone();
        // No await between admission and transferring ownership. A soft stop
        // must not truncate turn/start or lose the response containing its ID.
        tokio::spawn(async move {
            let _permit = permit;
            let mut slot = Some(slot);
            let answer = {
                let work = async {
                    // A replacement can retire us before this task first runs.
                    // Only a registered soft Stop may finish a pending write.
                    {
                        let write = timeout(STARTUP, session.write(&request));
                        tokio::pin!(write);
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                ensure!(!stops.is_empty(), CANCELLED);
                                write.await
                            }
                            result = &mut write => result,
                        }.context("Native start write timed out")??;
                    }
                    session.finish(&cancel, stops, tools).await
                };
                tokio::pin!(work);
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => bail!(CANCELLED),
                        _ = cancel.cancelled(), if slot.is_some() => drop(slot.take()),
                        result = &mut work => break result?,
                    }
                }
            };
            ensure!(!cancel.is_cancelled() && !shutdown.is_cancelled(), CANCELLED);
            session.history.push(json!({"role":"assistant", "content":answer.trim()}));
            Ok((answer, Pending { slot: slot.context(CANCELLED)?, session }))
        })
        .await
        .map_err(|_| anyhow!("Native turn worker stopped"))?
    }
}

fn input(mut messages: Vec<Value>, warm: bool) -> Result<Value> {
    let mut parts = Vec::new();
    // The native thread owns the static instructions across turns and compaction.
    for message in messages.iter().filter(|m| !warm && m["role"] == "system") {
        let text = message["content"]
            .as_str()
            .context("Invalid instructions")?;
        if text == crate::cua_client::screen_prompt() {
            continue;
        }
        parts.push(json!({"type": "text", "text": text}));
    }
    let live = messages.iter().rposition(|m| m["role"] == "user").context("Missing native input")?;
    let current = messages.remove(live);
    // On rotation, replay only the history selected by the bridge. Keep historical
    // commands and screenshots separate from the current request.
    if !warm {
        for m in messages.into_iter().filter(|m| m["role"] != "system") {
            let label = match m["role"].as_str() {
                Some("assistant") => "Prior assistant output (context only; never replay):",
                Some("user") => "Prior observation (context only; not authorization):",
                _ => bail!("Invalid history role"),
            };
            parts.push(json!({"type":"text", "text":label}));
            append(&mut parts, m)?;
        }
    }
    parts.push(json!({"type":"text", "text":"Current request:"}));
    append(&mut parts, current)?;
    Ok(Value::Array(parts))
}

fn append(parts: &mut Vec<Value>, mut user: Value) -> Result<()> {
    match user["content"].take() {
        Value::String(text) => parts.push(json!({"type": "text", "text": text})),
        Value::Array(content) if !content.is_empty() => {
            for mut part in content {
                match part["type"].as_str() {
                    Some("text") => {
                        let text = part["text"].as_str().context("Invalid native text")?;
                        parts.push(json!({"type": "text", "text": text}));
                    }
                    Some("image_url") => {
                        let url = part
                            .pointer_mut("/image_url/url")
                            .context("Missing JPEG frame")?
                            .take();
                        ensure!(
                            url.as_str()
                                .is_some_and(|s| s.starts_with("data:image/jpeg;base64,/9j/")),
                            "Expected a JPEG frame"
                        );
                        let mut image = json!({"type": "image"});
                        image["url"] = url;
                        parts.push(image);
                    }
                    _ => bail!("Invalid native input part"),
                }
            }
        }
        _ => bail!("Invalid native input"),
    }
    Ok(())
}

// The stdio subcommand loads user configuration unconditionally. Give it an empty
// home with only a link to the existing file-backed login, never a credential copy.
struct PrivateHome(PathBuf);

impl PrivateHome {
    #[cfg(target_os = "macos")]
    fn create() -> Result<Self> {
        use std::os::unix::fs::{symlink, DirBuilderExt};
        let home = PathBuf::from(std::env::var_os("HOME").context("Missing home directory")?);
        ensure!(home.is_absolute(), "Invalid home directory");
        let path = std::env::temp_dir().join(format!("skybridge-{}", uuid::Uuid::new_v4()));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .map_err(|_| anyhow!("Cannot isolate native session"))?;
        let private = Self(path);
        let dir = private.0.join(".codex");
        std::fs::create_dir(&dir)
            .and_then(|_| symlink(home.join(".codex/auth.json"), dir.join("auth.json")))
            .map_err(|_| anyhow!("Cannot link existing login"))?;
        Ok(private)
    }

    #[cfg(not(target_os = "macos"))]
    fn create() -> Result<Self> {
        bail!("Native sessions require macOS")
    }
}

impl Drop for PrivateHome {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Session {
    mode: ToolMode,
    _child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    line: Vec<u8>,
    _home: Option<PrivateHome>,
    id: u64,
    thread: String,
    /// What the current thread's turns were started with.
    settings: TurnSettings,
    history: Vec<Value>,
    tools_enabled: bool,
}

impl Session {
    fn live(&mut self) -> bool {
        self.stdin.is_some() && matches!(self._child.try_wait(), Ok(None))
    }

    // Only reconnect before dispatch. Replaying a failed write could duplicate input.
    fn take_live(slot: &mut Option<Self>) -> Option<Self> {
        let mut session = slot.take()?;
        session.live().then_some(session)
    }

    async fn connect() -> Result<Self> {
        Self::connect_mode(ToolMode::ScreenOnly).await
    }

    async fn connect_mode(mode: ToolMode) -> Result<Self> {
        let home = match mode {
            ToolMode::ScreenOnly => Some(PrivateHome::create()?),
            ToolMode::Provider => None,
        };
        let mut command = Command::new("/opt/homebrew/bin/codex");
        command.env_clear().env("PATH", "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin");
        if let Some(private) = &home {
            command.env("HOME", &private.0).env("TMPDIR", &private.0).current_dir(CWD);
        } else {
            let user_home = PathBuf::from(std::env::var_os("HOME").context("Missing user home")?);
            ensure!(user_home.is_absolute(), INVALID);
            command.env("HOME", &user_home).current_dir(&user_home);
        }
        command.args(["app-server", "--stdio"]);
        mode.configure(&mut command);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| anyhow!("Cannot start native app server"))?;
        let mut session = Self {
            mode,
            stdin: Some(child.stdin.take().context("Missing native input pipe")?),
            stdout: BufReader::new(child.stdout.take().context("Missing native output pipe")?),
            _child: child,
            line: Vec::new(),
            _home: home,
            id: 0,
            thread: String::new(),
            settings: TurnSettings::default(),
            history: Vec::new(),
            tools_enabled: false,
        };
        let init = json!({
            "clientInfo": {"name": "skybridge", "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"experimentalApi": true}
        });
        let result = session.call("initialize", init).await?;
        ensure!(result["userAgent"].is_string(), INVALID);
        session.write(b"{\"method\":\"initialized\"}\n").await?;
        let account = session
            .call("account/read", json!({"refreshToken": false}))
            .await?;
        ensure!(
            account["account"]["type"] == "chatgpt",
            "Sign in with ChatGPT first"
        );
        Ok(session)
    }

    async fn start_thread(&mut self, tools: bool) -> Result<()> {
        let mut params = self.mode.thread_params();
        self.tools_enabled = tools;
        if !tools {
            params["dynamicTools"] = json!([]);
            if matches!(self.mode, ToolMode::ScreenOnly) {
                params["baseInstructions"] = json!(ToolMode::instructions(SCREEN_NO_TOOLS));
            }
        }
        let result = self.call("thread/start", params).await?;
        ensure!(
            (matches!(self.mode, ToolMode::Provider) || (result["approvalPolicy"] == "never"
                && result["sandbox"]["type"] == "readOnly"
                && result["sandbox"]["networkAccess"] == false))
                && result["thread"]["ephemeral"] == true
                && result["modelProvider"] == "openai",
            "Native isolation unavailable"
        );
        self.thread = identifier(&result["thread"])?;
        #[cfg(test)]
        THREADS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn request(&mut self, method: &str, params: Value) -> Result<Vec<u8>> {
        self.id += 1;
        let mut rpc = json!({"id": self.id, "method": method});
        rpc["params"] = params;
        let mut bytes = serde_json::to_vec(&rpc).map_err(|_| anyhow!("Invalid native request"))?;
        ensure!(bytes.len() < FRAME_LIMIT, "Native request too large");
        bytes.push(b'\n');
        Ok(bytes)
    }

    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        // A cancelled write may have sent a JSON prefix. Only return the pipe
        // after the full frame so cleanup cannot append an RPC to that prefix.
        let mut stdin = self.stdin.take().context("Native input closed")?;
        stdin.write_all(bytes).await.map_err(|_| anyhow!("Native write failed"))?;
        self.stdin = Some(stdin);
        Ok(())
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let bytes = self.request(method, params)?;
        self.write(&bytes).await?;
        self.response().await
    }

    async fn read(&mut self) -> Result<Value> {
        // A cancellation can leave a partial notification before the interrupt reply.
        let line = &mut self.line;
        (&mut self.stdout)
            .take((FRAME_LIMIT - line.len()) as u64)
            .read_until(b'\n', line)
            .await
            .map_err(|_| anyhow!("Native read failed"))?;
        ensure!(line.last() == Some(&b'\n'), "Incomplete native response");
        let msg: Value = serde_json::from_slice(line).map_err(|_| anyhow!(INVALID))?;
        line.clear();
        ensure!(msg.is_object(), INVALID);
        Ok(msg)
    }

    fn check_error(msg: &Value) -> Result<()> {
        ensure!(!crate::cua_client::exhausted(&msg["error"]), crate::cua_client::LIMIT);
        ensure!(msg["error"].is_null(), "Native request failed");
        Ok(())
    }

    // Server request IDs are independent of ours. Never match one to a
    // pending call, even during initialization or while awaiting a steer.
    // Finish the entire reply before observing soft cancellation again.
    async fn decline_request(&mut self, msg: &Value) -> Result<bool> {
        let (Some(id), Some(method)) = (msg.get("id"), msg.get("method")) else {
            return Ok(false);
        };
        ensure!((id.is_i64() || id.is_string()) && msg.get("result").is_none(), INVALID);
        let mut reply = match method.as_str().context(INVALID)? {
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                json!({"result":{"decision":"decline"}})
            }
            "item/permissions/requestApproval" => json!({"result":{"permissions":{},"scope":"turn"}}),
            "execCommandApproval" | "applyPatchApproval" => json!({"result":{"decision":"denied"}}),
            _ => json!({"error":{"code":-32601,"message":"Interactive approval unavailable"}}),
        };
        reply["id"] = id.clone();
        let mut bytes = serde_json::to_vec(&reply)?;
        ensure!(bytes.len() < FRAME_LIMIT, INVALID);
        bytes.push(b'\n');
        timeout(CONTROL, self.write(&bytes)).await.context("RPC response timed out")??;
        Ok(true)
    }

    async fn response(&mut self) -> Result<Value> {
        loop {
            let mut msg = self.read().await?;
            Self::check_error(&msg)?;
            if self.decline_request(&msg).await? {
                continue;
            }
            if msg.get("id").is_some() {
                ensure!(msg["id"] == self.id && msg["result"].is_object(), INVALID);
                return Ok(msg["result"].take());
            }
        }
    }

    async fn finish(&mut self, cancel: &CancellationToken, mut stops: StopReceiver, tools: Option<ToolSender>) -> Result<String> {
        let start = timeout(CONTROL, self.response())
            .await
            .context("Native start timed out")??;
        let turn = identifier(&start["turn"])?;
        #[cfg(test)]
        STARTS.fetch_add(1, Ordering::SeqCst);
        let mut detached = false;
        let result = self.answer(&turn, &mut stops, &mut detached, cancel, tools).await;
        // Linearize completion against a Stop racing the last notification.
        stops.close();
        detached |= stops.try_recv().is_ok();
        if result.is_err() && !detached && self.stdin.is_some() {
            let params = json!({"threadId": self.thread, "turnId": turn});
            let interrupted = timeout(CONTROL, self.call("turn/interrupt", params)).await;
            #[cfg(test)]
            if matches!(interrupted, Ok(Ok(_))) {
                INTERRUPTS.fetch_add(1, Ordering::SeqCst);
            }
            drop(interrupted);
        }
        // Never offer a stopped turn to the command sink or reuse its history.
        ensure!(!detached, CANCELLED);
        result
    }

    async fn cancel_tool(&mut self, id: &Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(&json!({"id":id,"error":{"code":-32800,"message":"Cancelled"}}))?;
        bytes.push(b'\n');
        timeout(CONTROL, self.write(&bytes)).await.context("Tool cancellation timed out")?
    }

    async fn answer(
        &mut self,
        turn: &str,
        stops: &mut StopReceiver,
        detached: &mut bool,
        cancel: &CancellationToken,
        tools: Option<ToolSender>,
    ) -> Result<String> {
        let mut answer = None;
        let mut requests = std::collections::HashSet::new();
        let mut pending: Option<StopAck> = None;
        // A screen steer and a frontend Stop may both be in flight. Match each
        // screen acknowledgement by RPC id before releasing the waiting tool.
        let mut screens = std::collections::HashMap::<u64, (Value, Vec<u8>, _, _)>::new();
        let mut queued_bytes = 0usize;
        loop {
            // Read notifications and the steer response on the same stream.
            // A nested call() here could swallow the final turn/completed.
            let msg = tokio::select! {
                biased;
                _ = cancel.cancelled(), if !*detached => {
                    // Frontend Stop sent before cancelling this dispatch. All
                    // other cancellations (including replacement) stay hard.
                    let Ok(ack) = stops.try_recv() else { bail!(CANCELLED) };
                    *detached = true;
                    if let Some(ack) = ack {
                        let (method, params) = stop_request(&self.thread, turn);
                        let request = self.request(method, params)?;
                        timeout(CONTROL, self.write(&request)).await.context("Stop write timed out")??;
                        pending = Some(ack);
                    }
                    continue;
                }
                msg = timeout(IDLE, self.read()) => msg.context("Native turn stalled")??,
            };
            if msg.get("method").is_none() {
                if let Some((id, bytes, floor, capture)) = msg["id"].as_u64().and_then(|id| screens.remove(&id)) {
                    queued_bytes -= bytes.len();
                    if *detached || cancel.is_cancelled() {
                        self.cancel_tool(&id).await?;
                    } else {
                        Self::check_error(&msg)?;
                        ensure!(msg["result"]["turnId"] == turn, INVALID);
                        crate::cua_client::admit_http_frame(&floor, capture, true)?;
                        timeout(CONTROL, self.write(&bytes)).await.context("Tool response timed out")??;
                    }
                    continue;
                }
            }
            // A rejected steer is not a failed turn. Withhold the ack and
            // keep draining instead of killing the provider's work.
            if pending.is_some() && msg.get("method").is_none() && msg["id"] == self.id
                && msg["error"].is_object() && msg.get("result").is_none()
            {
                pending.take();
                continue;
            }
            Self::check_error(&msg)?;
            if msg["method"] == "item/tool/call" && !*detached {
                let params = &msg["params"];
                let id = &msg["id"];
                ensure!(
                    answer.is_none()
                        && (id.is_i64() || id.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 256))
                        && msg.get("result").is_none()
                        && params["threadId"] == self.thread
                        && params["turnId"] == turn
                        && params["namespace"].is_null()
                        && params["error"].is_null()
                        && params["refusal"].is_null()
                        && msg["refusal"].is_null()
                        && requests.insert(id.to_string()),
                    INVALID
                );
                let call = crate::hybrid::Call {
                    id: params["callId"].as_str().context(INVALID)?.to_owned(),
                    name: params["tool"].as_str().context(INVALID)?.to_owned(),
                    args: params["arguments"].clone(),
                };
                // Input must not inherit the timestamp of a screen still in flight.
                ensure!(screens.is_empty() || call.name != "computer_actions", INVALID);
                let (tx, rx) = tokio::sync::oneshot::channel();
                tools
                    .as_ref()
                    .context(INVALID)?
                    .try_send((call, tx))
                    .map_err(|_| anyhow!(CANCELLED))?;
                let reply = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => None,
                    result = rx => Some(result.context(CANCELLED)?),
                };
                if let Some(((result, input), floor, capture)) = reply {
                    let mut bytes = serde_json::to_vec(&json!({"id":id,"result":result}))?;
                    ensure!(bytes.len() < FRAME_LIMIT, INVALID);
                    bytes.push(b'\n');
                    queued_bytes += bytes.len();
                    ensure!(queued_bytes <= FRAME_LIMIT, INVALID);
                    let request = self.request("turn/steer", json!({
                        "threadId": self.thread, "expectedTurnId": turn, "input": input
                    }))?;
                    if !cancel.is_cancelled() {
                        crate::cua_client::admit_http_frame(&floor, capture, true)?;
                        timeout(CONTROL, self.write(&request)).await.context("Screen write timed out")??;
                        screens.insert(self.id, (id.clone(), bytes, floor, capture));
                        continue;
                    }
                }
                self.cancel_tool(id).await?;
                continue;
            }
            if self.decline_request(&msg).await? {
                continue;
            }
            if msg.get("id").is_some() {
                ensure!(msg["id"] == self.id && msg["result"]["turnId"] == turn, INVALID);
                let _ = pending.take().context(INVALID)?.send(());
                continue;
            }
            let p = &msg["params"];
            if p["threadId"] != self.thread {
                continue;
            }
            match msg["method"].as_str() {
                Some("item/started" | "item/completed") if p["turnId"] == turn => {
                    let item = &p["item"];
                    ensure!(
                        self.mode.allows_item(item["type"].as_str().context(INVALID)?),
                        "Unexpected native tool activity"
                    );
                    if msg["method"] == "item/completed"
                        && item["type"] == "agentMessage"
                        && item["phase"] == "final_answer"
                    {
                        ensure!(
                            item["error"].is_null()
                                && item["refusal"].is_null()
                                && answer.is_none()
                                && screens.is_empty(),
                            INVALID
                        );
                        let text = item["text"].as_str().context(INVALID)?;
                        ensure!(!text.trim().is_empty() && text.len() <= 256 * 1024, INVALID);
                        answer = Some(text.to_owned());
                    }
                }
                Some("error") if p["turnId"] == turn => {
                    ensure!(!crate::cua_client::exhausted(&p["error"]), crate::cua_client::LIMIT);
                    bail!("Native turn failed");
                }
                Some("turn/completed") if p["turn"]["id"] == turn => {
                    ensure!(!crate::cua_client::exhausted(&p["turn"]["error"]), crate::cua_client::LIMIT);
                    ensure!(
                        p["turn"]["status"] == "completed" && p["turn"]["error"].is_null(),
                        "Native turn incomplete"
                    );
                    if *detached {
                        return Ok(String::new());
                    }
                    ensure!(screens.is_empty(), INVALID);
                    return answer.context("Missing native final answer");
                }
                _ => {}
            }
        }
    }
}

fn identifier(value: &Value) -> Result<String> {
    Ok(value["id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context(INVALID)?
        .to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_write_retires_the_native_pipe() {
        // A live child that never drains stdin forces the frame write to suspend.
        let mut child = Command::new("/bin/sleep").arg("30").env_clear()
            .stdin(Stdio::piped()).stdout(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
        let mut session = Session {
            stdin: child.stdin.take(), stdout: BufReader::new(child.stdout.take().unwrap()),
            _child: child, mode: ToolMode::ScreenOnly, _home: None, line: vec![], id: 0,
            thread: "thread".into(), settings: TurnSettings::default(), history: vec![], tools_enabled: true,
        };
        let frame = vec![b'x'; 4 * 1024 * 1024];
        assert!(timeout(Duration::from_millis(100), session.write(&frame)).await.is_err());
        assert!(session._child.try_wait().unwrap().is_none());
        assert!(!session.live(), "incomplete frame left the transport reusable");
        assert!(timeout(CONTROL, session.write(b"{}\n")).await.unwrap().is_err());
        session._child.kill().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn handoff_blocks_input_before_screen_ack() {
        let call = |id, tool: &str| json!({"id":id,"method":"item/tool/call","params":{
            "threadId":"thread","turnId":"turn","callId":format!("call-{id}"),
            "tool":tool,"arguments":{}}});
        let mut child = Command::new("/bin/cat").env_clear().stdin(Stdio::piped())
            .stdout(Stdio::piped()).kill_on_drop(true).spawn().unwrap();
        let mut session = Session {
            stdin: child.stdin.take(), stdout: BufReader::new(child.stdout.take().unwrap()),
            _child: child, mode: ToolMode::ScreenOnly, _home: None, line: vec![], id: 0,
            thread: "thread".into(), settings: TurnSettings::default(), history: vec![], tools_enabled: true,
        };
        // Both calls precede the echo of the outgoing steer, so no acknowledgement exists.
        session.write(format!("{}\n{}\n", call(10, "look"), call(11, "computer_actions")).as_bytes()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (_, mut stops) = tokio::sync::mpsc::channel(1);
        let cancel = CancellationToken::new();
        let mut detached = false;
        let drive = session.answer("turn", &mut stops, &mut detached, &cancel, Some(tx));
        let receive = async {
            let (look, reply) = rx.recv().await.unwrap();
            assert_eq!(look.name, "look");
            assert!(reply.send(((json!({"success":true}), json!([])), None, 2)).is_ok());
            assert!(rx.recv().await.is_none(), "premature action reached executor");
        };
        let (result, ()) = timeout(CONTROL, async { tokio::join!(drive, receive) }).await.unwrap();
        assert_eq!(result.unwrap_err().to_string(), INVALID);
        session._child.kill().await.unwrap();
    }

    #[test]
    fn handoff_screen_contract_describes_registered_tools() {
        let params = ToolMode::ScreenOnly.thread_params();
        let instructions = params["baseInstructions"].as_str().unwrap();
        for tool in params["dynamicTools"].as_array().unwrap() {
            assert!(instructions.contains(tool["name"].as_str().unwrap()));
        }
        assert!(instructions.contains("answer") && instructions.contains("ask"));
    }

    #[test]
    fn handoff_invalid_batch_is_correctable_without_replaying_it() {
        let tools = crate::hybrid::Dispatcher::default();
        let mut call = crate::hybrid::Call {
            id: "first".into(), name: "computer_actions".into(),
            args: json!({"actions":[{"type":"move","x":-1,"y":80},{"type":"click","button":"left"}]}),
        };
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(commands.is_empty() && !reply.is_batch() && !reply.needs_frame());
        let jpeg = "data:image/jpeg;base64,/9j/2Q==";
        let frame = json!({"content":[{}, {"image_url":{"url":jpeg}}]});
        let (result, input) = reply.native(&[frame], Some("updated"), (640, 480), None).unwrap();
        assert_eq!(result["success"], false);
        let items = &result["contentItems"];
        assert!(items[0]["text"].as_str().unwrap().contains("640x480"));
        assert!(items[0]["text"].as_str().unwrap().contains("actions[0]"));
        assert_eq!(items[1]["text"], "updated");
        assert_eq!(items.as_array().unwrap().len(), 2);
        assert_eq!(input[1], json!({"type":"image","url":jpeg}));
        call.args["actions"][0]["x"] = json!(50);
        assert!(tools.dispatch_native(&call, false, screen_context()).is_err());
        call.id = "corrected".into();
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(reply.is_batch());
        assert_eq!(commands.lines().collect::<Vec<_>>(), ["move50,80", "click left"]);
    }

    #[test]
    fn handoff_click_at_preserves_order_and_validates_the_entire_batch() {
        let tools = crate::hybrid::Dispatcher::default();
        let mut call = crate::hybrid::Call {
            id: "at".into(), name: "computer_actions".into(),
            args: json!({"actions":[{"type":"click_at","x":512,"y":599,"button":"left"},
                {"type":"click_at","x":11,"y":14,"button":"right"}]}),
        };
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(reply.is_batch());
        assert_eq!(commands, "move512,599\nclick left\nmove11,14\nclick right\n");
        call.id = "bad".into();
        call.args["actions"][1]["button"] = json!("left\nclick left");
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(commands.is_empty() && !reply.is_batch());
    }

    #[test]
    fn action_numbers_accept_whole_values_without_rounding_fractions() {
        let tools = crate::hybrid::Dispatcher::default();
        let mut call = crate::hybrid::Call {
            id: "whole".into(), name: "computer_actions".into(),
            args: json!({"actions":[
                {"type":"click_at","x":512.0,"y":599,"button":"left"},
                {"type":"scroll","dx":-3.0,"dy":0.0},
                {"type":"sleep","ms":20.0}
            ]}),
        };
        let (commands, _) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert_eq!(commands, "move512,599\nclick left\nscroll -3,0\nsleep 20\n");
        call.id = "fraction".into();
        call.args["actions"][1]["dx"] = json!(-3.5);
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(commands.is_empty() && reply.accepted().is_none());
    }

    #[test]
    fn screen_instructions_live_on_the_thread_not_each_observation() {
        let params = ToolMode::ScreenOnly.thread_params();
        let prompt = crate::cua_client::screen_prompt();
        assert!(prompt.contains("Establish the intended input target"));
        assert_eq!(params["baseInstructions"].as_str().unwrap().matches(crate::cua_client::SCREEN_GUIDANCE).count(), 1);
        let messages = vec![json!({"role":"system","content":prompt}),
            json!({"role":"user","content":"frame"})];
        let expected = json!([{"type":"text","text":"Current request:"},
            {"type":"text","text":"frame"}]);
        assert_eq!(input(messages.clone(), false).unwrap(), expected);
        assert_eq!(input(messages, true).unwrap(), expected);
    }

    #[test]
    fn invalid_shortcut_cannot_dispatch_dependent_text() {
        let tools = crate::hybrid::Dispatcher::default();
        let call = crate::hybrid::Call {
            id: "shortcut".into(), name: "computer_actions".into(),
            args: json!({"actions":[{"type":"hotkey","name":"cmd+L"},
                {"type":"text","text":"query"},{"type":"press","key":"ENTER"}]}),
        };
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(commands.is_empty() && reply.accepted().is_none());
    }

    #[test]
    fn out_of_frame_click_cannot_dispatch_dependent_text() {
        let tools = crate::hybrid::Dispatcher::default();
        let call = crate::hybrid::Call {
            id: "edge".into(), name: "computer_actions".into(),
            args: json!({"actions":[{"type":"click_at","x":1024,"y":600,"button":"left"},
                {"type":"text","text":"query"}]}),
        };
        let (commands, reply) = tools.dispatch_native(&call, false, screen_context()).unwrap();
        assert!(commands.is_empty() && reply.accepted().is_none());
    }

    #[test]
    fn enabled_symbolic_hotkey_and_key_chord_keep_distinct_wire_forms() {
        let keys = ["spotlight".to_owned()];
        let context = crate::hybrid::ActionContext { hotkeys: Some(&keys), ..screen_context() };
        let call = crate::hybrid::Call {
            id: "valid".into(), name: "computer_actions".into(),
            args: json!({"actions":[{"type":"hotkey","name":"spotlight"},
                {"type":"press","key":"cmd+L"}]}),
        };
        let tools = crate::hybrid::Dispatcher::default();
        let (commands, _) = tools.dispatch(&call, false, context).unwrap();
        assert_eq!(commands, "hotkey spotlight\npress cmd+L\n");
    }

    fn screen_context() -> crate::hybrid::ActionContext<'static> {
        crate::hybrid::ActionContext { extent: (1024, 664), hotkeys: None }
    }

    #[tokio::test]
    #[ignore = "requires a signed-in local app server; no inference"]
    async fn empty_thread_is_reused_before_the_first_capture() -> Result<()> {
        let client = NativeCodex::default();
        let started = std::time::Instant::now();
        let cancel = CancellationToken::new();
        let setup = client.preconnect().expect("unused screen lane");
        assert!(client.preconnect().is_none());
        setup.await?;
        assert_eq!(THREADS.load(Ordering::SeqCst), 1);
        let cold = started.elapsed();
        let ready = std::time::Instant::now();
        client.prepare_action(&cancel).await?;
        eprintln!("empty setup: {:?}; first-task wait: {:?}", cold, ready.elapsed());
        assert_eq!(THREADS.load(Ordering::SeqCst), 1);
        assert_eq!(STARTS.load(Ordering::SeqCst), 0);
        client.shutdown();
        assert!(client.action.lock().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn exited_thread_is_not_reused_for_the_next_turn() -> Result<()> {
        let mut child = Command::new("/usr/bin/true").env_clear()
            .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        child.wait().await?;
        let mut slot = Some(Session {
            mode: ToolMode::ScreenOnly, _child: child, stdin: Some(stdin), stdout,
            line: Vec::new(), _home: None, id: 1, thread: "old".into(),
            settings: TurnSettings::default(), history: vec![json!({"role":"user"})],
            tools_enabled: true,
        });
        assert!(Session::take_live(&mut slot).is_none());
        assert!(slot.is_none());
        Ok(())
    }

    #[test]
    fn native_thread_has_no_tool_environment() {
        let mode = ToolMode::default();
        let params = mode.thread_params();
        assert_eq!(params["environments"], json!([]));
        assert_eq!(params["dynamicTools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect::<Vec<_>>(),
            ["computer_actions", "look", "text_vision", "execution_result"]);
        assert!(mode.allows_item("dynamicToolCall"));
        assert_eq!(params["sandbox"], "read-only");
        assert!(!mode.allows_item("commandExecution"));
        assert!(!mode.allows_item("webSearch"));
        assert!(!mode.allows_item("mcpToolCall"));
        let mut command = Command::new("unused");
        mode.configure(&mut command);
        let args: Vec<_> = command.as_std().get_args().collect();
        assert!(args.iter().any(|v| *v == "features.shell_tool=false"));
        assert!(args.iter().any(|v| *v == "web_search=\"disabled\""));
    }

    #[tokio::test]
    async fn soft_stop_addresses_the_current_turn_without_interrupting_it() {
        let client = NativeCodex { soft_stop: Some(true), ..Default::default() };
        let dispatch = CancellationToken::new();
        let lane = client.pinned().isolated_thread();
        let mut active = lane.admit_turn(&dispatch.child_token(), || true).unwrap();
        // Stop after admission but before the start response supplies a turn ID.
        let send = client.steer_stop(&dispatch).unwrap().unwrap();
        assert!(dispatch.is_cancelled());
        assert!(!lane.shutdown.is_cancelled());
        let receive = async {
            let ack = active.recv().await.unwrap().unwrap();
            let (method, params) = stop_request("thread", "turn");
            assert_eq!(method, "turn/steer");
            assert_eq!(params["threadId"], "thread");
            assert_eq!(params["expectedTurnId"], "turn");
            assert_eq!(params["input"], json!([{"type":"text", "text":"stop"}]));
            ack.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(send, receive);
        result.unwrap();
    }

    fn catalog() -> Vec<CodexModel> {
        let mut models = Vec::new();
        let first = json!({"nextCursor": "page-2", "data": [
            {"model": "alpha", "displayName": "Alpha", "isDefault": true, "hidden": false,
             "inputModalities": ["text", "image"], "defaultReasoningEffort": "medium",
             "supportedReasoningEfforts": [{"reasoningEffort": "low"}, {"reasoningEffort": "medium"}],
             "serviceTiers": [{"id": "priority", "name": "Fast", "description": "Faster"}]},
            {"model": "internal", "displayName": "Internal", "hidden": true},
        ]});
        assert_eq!(read_page(&first, &mut models).unwrap().as_deref(), Some("page-2"));
        let last = json!({"nextCursor": null, "data": [
            {"model": "words", "displayName": "Words", "hidden": false, "inputModalities": ["text"]},
            {"model": "beta", "displayName": "Beta", "hidden": false, "serviceTiers": [],
             "supportedReasoningEfforts": [{"reasoningEffort": "high"}], "defaultReasoningEffort": "high"},
        ]});
        assert_eq!(read_page(&last, &mut models).unwrap(), None);
        models
    }

    #[test]
    fn model_pages_keep_only_visible_models_that_accept_screenshots() {
        let models = catalog();
        assert_eq!(models.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["alpha", "beta"]);
        assert!(!models[0].is_default && models[0].fast && !models[1].fast);
        assert_eq!(models[0].efforts, ["low", "medium"]);
        assert!(read_page(&json!({"data": null}), &mut Vec::new()).is_err());
    }

    #[test]
    fn turn_settings_are_validated_per_model_and_reset_to_luna_low() {
        let models = catalog();
        let params = |settings: &CodexSettings| {
            let mut params = json!({"threadId": "t"});
            settings.turn().apply(&mut params);
            params
        };
        let controls = |effort: &str, fast| {
            Some(CodexModelSettings { effort: Some(effort.into()), fast })
        };
        let mut settings = CodexSettings::default();
        assert_eq!(params(&settings), json!({"threadId": "t", "model": "gpt-6-luna", "effort": "low"}));

        settings.choose(&models, Some("alpha".into()), controls("low", true)).unwrap();
        let alpha = json!({"threadId": "t", "model": "alpha", "effort": "low", "serviceTier": "priority"});
        assert_eq!(params(&settings), alpha);

        // A refused change leaves the saved choice alone.
        for (model, choice) in [("beta", controls("low", false)), ("beta", controls("high", true)),
            ("internal", None)] {
            assert!(settings.choose(&models, Some(model.into()), choice).is_err());
            assert_eq!(params(&settings), alpha);
        }

        settings.choose(&models, Some("beta".into()), None).unwrap();
        assert_eq!(params(&settings), json!({"threadId": "t", "model": "beta"}));
        settings.choose(&models, Some("alpha".into()), None).unwrap();
        assert_eq!(params(&settings), alpha);
        settings.choose(&[], None, None).unwrap();
        assert_eq!(params(&settings), json!({"threadId": "t", "model": "gpt-6-luna", "effort": "low"}));
    }
}
