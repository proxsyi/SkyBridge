//! One serialized stdio session per lane. Only clean, completed sessions return to the pool.
use std::{path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use anyhow::{anyhow, bail, ensure, Context, Result};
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

#[derive(Clone, Default)]
pub struct NativeCodex {
    action: Arc<Mutex<Option<Session>>>,
    speech: Arc<Mutex<Option<Session>>>,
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
