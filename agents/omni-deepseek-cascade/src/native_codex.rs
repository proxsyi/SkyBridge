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
const TURN: Duration = Duration::from_secs(90);
const FRAME_LIMIT: usize = 16 * 1024 * 1024;
const INVALID: &str = "Invalid native protocol response";
const CANCELLED: &str = "Native turn cancelled";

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

#[derive(Clone, Default)]
pub struct NativeCodex {
    action: Arc<Mutex<Option<Session>>>,
    speech: Arc<Mutex<Option<Session>>>,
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

pub(crate) struct Pending {
    slot: tokio::sync::OwnedMutexGuard<Option<Session>>,
    session: Session,
}

impl Pending {
    pub(crate) fn accept(mut self) {
        if self.session.history.is_empty() {
            // A label is complete. Never keep the caller waiting for housekeeping,
            // or expose a previous transcript to another classification.
            tokio::spawn(async move {
                let params = json!({"threadId": self.session.thread});
                if matches!(timeout(CONTROL, self.session.call("thread/unsubscribe", params)).await, Ok(Ok(_))) {
                    self.session.thread.clear();
                    *self.slot = Some(self.session);
                }
            });
        } else {
            *self.slot = Some(self.session);
        }
    }
}

impl NativeCodex {
    pub(crate) fn with_settings(settings: SharedCodexSettings) -> Self {
        Self { settings, ..Self::default() }
    }

    /// Prepare an empty, isolated thread while audio is arriving. No turn or
    /// transcript is sent. Never compete with a real request for the lane.
    pub(crate) fn prepare_speech(&self) -> tokio::task::JoinHandle<()> {
        let lane = self.speech.clone();
        let settings = self.settings.read().unwrap().turn();
        tokio::spawn(async move {
            let ready = timeout(STARTUP, async {
                let mut session = Session::connect().await?;
                session.start_thread().await?;
                session.settings = settings;
                Ok::<_, anyhow::Error>(session)
            }).await;
            if let Ok(Ok(session)) = ready {
                if let Ok(mut slot) = lane.try_lock() {
                    if slot.is_none() {
                        *slot = Some(session);
                        tracing::debug!(stage = "native_speech_ready", "empty speech thread ready");
                    }
                }
            }
        })
    }

    /// Open an empty action thread before sampling. No picture, goal or turn
    /// is sent here. The normal send path still checks history and admission.
    pub(crate) async fn prepare_action(&self, cancel: &CancellationToken) -> Result<()> {
        let prepare = async {
            let mut slot = self.action.lock().await;
            let settings = self.settings.read().unwrap().turn();
            if slot.as_ref().is_some_and(|s| s.history.is_empty() && s.settings == settings) {
                return Ok(());
            }
            slot.take();
            let mut session = Session::connect().await?;
            session.start_thread().await?;
            session.settings = settings;
            *slot = Some(session);
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => bail!(CANCELLED),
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
        Self::with_settings(self.settings.clone())
    }

    pub(crate) async fn run(
        &self,
        messages: Vec<Value>,
        cancel: CancellationToken,
        admit: impl Fn() -> bool + Send + Sync,
    ) -> Result<(String, Pending)> {
        let speech = messages
            .iter()
            .any(|m| m["role"] == "system" && m["content"] == crate::spoken_intent::ROUTING_PROMPT);
        let lane = if speech { &self.speech } else { &self.action };
        let cancel = cancel.child_token();
        let _on_drop = cancel.clone().drop_guard();
        let prepare = async {
            // A superseded draft can still be draining an interrupt. A final must
            // not spend its decision window waiting behind that cancelled work.
            let mut slot = if speech && !messages.last().is_some_and(|m| m["role"] == "system") {
                match lane.clone().try_lock_owned() {
                    Ok(slot) => slot,
                    Err(_) => Arc::new(Mutex::new(None)).lock_owned().await,
                }
            } else {
                lane.clone().lock_owned().await
            };
            let (_, history) = messages.split_last().context("Missing turn")?;
            // Only reuse a thread if all its inputs and outputs are still in the
            // caller's allowed history, including the original frame and instructions.
            if slot.as_ref().is_some_and(|s| !s.history.is_empty() && s.history != history) {
                slot.take();
            }
            // Overrides stick to a thread, so omitting one later would not undo it.
            let settings = self.settings.read().unwrap().turn();
            if slot.as_ref().is_some_and(|s| !s.thread.is_empty() && s.settings != settings) {
                slot.take();
            }
            let mut session = match slot.take() {
                Some(session) => session,
                None => Session::connect().await?,
            };
            if session.thread.is_empty() {
                session.start_thread().await?;
            }
            let warm = !session.history.is_empty();
            if !speech {
                session.history = messages.clone();
            }
            let mut params = json!({"threadId": session.thread, "environments": []});
            settings.apply(&mut params);
            session.settings = settings;
            params["input"] = input(messages, warm)?;
            let request = session.request("turn/start", params)?;
            ensure!(!cancel.is_cancelled(), CANCELLED);
            if !admit() {
                // No bytes written: the caller may resample exactly once.
                return Err(crate::realtime_socket::RetiredFrame.into());
            }
            session.write(&request).await?;
            Ok::<_, anyhow::Error>((slot, session))
        };
        let (slot, mut session) = tokio::select! {
            biased;
            _ = cancel.cancelled() => bail!(CANCELLED),
            result = timeout(STARTUP, prepare) => result.context("Native turn setup timed out")??,
        };
        // No await between writing the terminating newline and transferring ownership.
        // Even a dropped caller must drain the start acknowledgement to learn the turn id.
        tokio::spawn(async move {
            let answer = session.finish(&cancel).await?;
            ensure!(!cancel.is_cancelled(), CANCELLED);
            if !speech {
                session.history.push(json!({"role":"assistant", "content":answer.trim()}));
            }
            Ok((answer, Pending { slot, session }))
        })
        .await
        .map_err(|_| anyhow!("Native turn worker stopped"))?
    }
}

fn input(mut messages: Vec<Value>, warm: bool) -> Result<Value> {
    let mut parts = Vec::new();
    for message in messages.iter().filter(|m| m["role"] == "system") {
        let text = message["content"]
            .as_str()
            .context("Invalid instructions")?;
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
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    line: Vec<u8>,
    _home: PrivateHome,
    id: u64,
    thread: String,
    /// What the current thread's turns were started with.
    settings: TurnSettings,
    history: Vec<Value>,
}

impl Session {
    async fn connect() -> Result<Self> {
        let home = PrivateHome::create()?;
        let mut command = Command::new("/opt/homebrew/bin/codex");
        command
            .env_clear()
            .env("HOME", &home.0)
            .env("TMPDIR", &home.0)
            .env("PATH", "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin")
            .current_dir(CWD)
            .args(["app-server", "--stdio"]);
        for setting in [
            "approval_policy=\"never\"",
            "sandbox_mode=\"read-only\"",
            "web_search=\"disabled\"",
            "mcp_servers={}",
            "plugins={}",
            "skills.bundled.enabled=false",
            "skills.include_instructions=false",
            "cloud.skills.enabled=false",
            "features.skip_host_skill_discovery=true",
            "tools.update_plan.enabled=false",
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
            "standalone_web_search",
            "request_permissions_tool",
            "tool_search",
            "js_repl",
            "goals",
            "enable_fanout",
            "deferred_executor",
        ] {
            command.args(["-c", &format!("features.{feature}=false")]);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| anyhow!("Cannot start native app server"))?;
        let mut session = Self {
            stdin: child.stdin.take().context("Missing native input pipe")?,
            stdout: BufReader::new(child.stdout.take().context("Missing native output pipe")?),
            _child: child,
            line: Vec::new(),
            _home: home,
            id: 0,
            thread: String::new(),
            settings: TurnSettings::default(),
            history: Vec::new(),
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

    async fn start_thread(&mut self) -> Result<()> {
        let params = json!({
            "cwd": CWD, "ephemeral": true, "approvalPolicy": "never", "sandbox": "read-only",
            "modelProvider": "openai", "environments": [], "dynamicTools": [],
            "baseInstructions": "Follow the supplied response contract. Return only the final answer. Never use tools."
        });
        let result = self.call("thread/start", params).await?;
        ensure!(
            result["approvalPolicy"] == "never"
                && result["sandbox"]["type"] == "readOnly"
                && result["sandbox"]["networkAccess"] == false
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
        self.stdin
            .write_all(bytes)
            .await
            .map_err(|_| anyhow!("Native write failed"))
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
        ensure!(!crate::cua_client::exhausted(&msg["error"]), crate::cua_client::LIMIT);
        line.clear();
        ensure!(
            msg.is_object() && msg["error"].is_null(),
            "Native request failed"
        );
        ensure!(
            msg.get("id").is_none() || msg.get("method").is_none(),
            "Unexpected native request"
        );
        Ok(msg)
    }

    async fn response(&mut self) -> Result<Value> {
        loop {
            let mut msg = self.read().await?;
            if msg.get("id").is_some() {
                ensure!(msg["id"] == self.id && msg["result"].is_object(), INVALID);
                return Ok(msg["result"].take());
            }
        }
    }

    async fn finish(&mut self, cancel: &CancellationToken) -> Result<String> {
        let start = timeout(CONTROL, self.response())
            .await
            .context("Native start timed out")??;
        let turn = identifier(&start["turn"])?;
        #[cfg(test)]
        STARTS.fetch_add(1, Ordering::SeqCst);
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(anyhow!(CANCELLED)),
            answer = timeout(TURN, self.answer(&turn)) => answer.unwrap_or_else(|_| Err(anyhow!("Native turn timed out"))),
        };
        if result.is_err() || cancel.is_cancelled() {
            let params = json!({"threadId": self.thread, "turnId": turn});
            let interrupted = timeout(CONTROL, self.call("turn/interrupt", params)).await;
            #[cfg(test)]
            if matches!(interrupted, Ok(Ok(_))) {
                INTERRUPTS.fetch_add(1, Ordering::SeqCst);
            }
            drop(interrupted);
        }
        result
    }

    async fn answer(&mut self, turn: &str) -> Result<String> {
        let mut answer = None;
        loop {
            let msg = self.read().await?;
            let p = &msg["params"];
            if p["threadId"] != self.thread {
                continue;
            }
            match msg["method"].as_str() {
                Some("item/started" | "item/completed") if p["turnId"] == turn => {
                    let item = &p["item"];
                    ensure!(
                        matches!(
                            item["type"].as_str(),
                            Some(
                                "agentMessage" | "userMessage" | "reasoning" | "contextCompaction"
                            )
                        ),
                        "Unexpected native tool activity"
                    );
                    if msg["method"] == "item/completed"
                        && item["type"] == "agentMessage"
                        && item["phase"] == "final_answer"
                    {
                        ensure!(
                            item["error"].is_null()
                                && item["refusal"].is_null()
                                && answer.is_none(),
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
