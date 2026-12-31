//! In-process native signaling for dedicated loopback model profiles, each with an
//! optional API key of its own.
use sky_bridge_agent_server::CODEX_LOCAL;
use sky_bridge_agent_server::config::*;
use sky_bridge_agent_server::orchestrator::CascadeOrchestratorBackend;
use sky_bridge_agent_server::providers::{CoordinateSpace, ProviderId, VoiceProtocol};
use sky_bridge_protocol::{
    BootstrapSessionOffer, ClientEvent, SessionCloseReason, SessionHandle, SkyBridgeAgentBackend,
    SkyBridgeSessionHandler,
};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

static DISCOVERY: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("local discovery client")
});

// None is terminal. Registration and retirement share a lock so an offer
// completing after a switch cannot join the replacement generation.
pub(crate) struct Generation {
    sessions: Mutex<Option<Vec<Weak<Session>>>>,
    pub(crate) dispatch: Arc<sky_bridge_protocol::DispatchGate>,
    pub(crate) health: crate::admin_api::StatusHealth,
}

impl Default for Generation {
    fn default() -> Self {
        Self { sessions: Mutex::new(Some(Vec::new())), dispatch: Default::default(), health: Default::default() }
    }
}

impl Generation {
    #[cfg(test)]
    pub(crate) fn test_handle(&self) -> SessionHandle {
        self.sessions.lock().unwrap().as_ref().unwrap()[0]
            .upgrade()
            .unwrap()
            .handle
            .clone()
    }

    pub(crate) fn retired(&self) -> bool {
        self.sessions.lock().unwrap().is_none()
    }
    pub(crate) fn retire(&self) {
        let sessions = {
            let mut sessions = self.sessions.lock().unwrap();
            self.dispatch.retire();
            sessions.take().unwrap_or_default()
        };
        for session in sessions.into_iter().filter_map(|s| s.upgrade()) {
            session.stop();
        }
    }
}

struct Backend(Arc<Generation>, CascadeOrchestratorBackend);
struct Session {
    generation: Arc<Generation>,
    handle: SessionHandle,
    handler: Arc<dyn SkyBridgeSessionHandler>,
    closed: tokio::sync::Mutex<bool>,
}

impl Session {
    fn stop(self: Arc<Self>) {
        tokio::spawn(async move {
            let _ = tokio::join!(
                self.handle.close_session(SessionCloseReason::ServerClosed),
                self.on_closed("profile changed".into())
            );
        });
    }
}

#[async_trait::async_trait]
impl SkyBridgeSessionHandler for Session {
    async fn on_event(&self, event: ClientEvent) -> anyhow::Result<()> {
        let closed = self.closed.lock().await;
        if *closed || self.generation.retired() {
            return Ok(());
        }
        self.handler.on_event(event).await
    }
    async fn on_closed(&self, reason: String) -> anyhow::Result<()> {
        let mut closed = self.closed.lock().await;
        if *closed {
            return Ok(());
        }
        *closed = true;
        self.handler.on_closed(reason).await
    }
}

#[async_trait::async_trait]
impl SkyBridgeAgentBackend for Backend {
    async fn on_session_started(
        &self,
        id: String,
        offer: BootstrapSessionOffer,
        handle: SessionHandle,
    ) -> anyhow::Result<Arc<dyn SkyBridgeSessionHandler>> {
        handle.bind_dispatch_gate(self.0.dispatch.clone())?;
        let handler = self.1.on_session_started(id, offer, handle.clone()).await?;
        let session = Arc::new(Session {
            generation: self.0.clone(),
            handle,
            handler,
            closed: Default::default(),
        });
        let mut generation = self.0.sessions.lock().unwrap();
        let Some(list) = generation.as_mut() else {
            session.stop();
            anyhow::bail!("profile changed");
        };
        list.retain(|weak| weak.strong_count() > 0);
        list.push(Arc::downgrade(&session));
        Ok(session)
    }
}

/// Why a profile cannot be used. The text is fixed, so nothing a server or the
/// Keychain reports can reach a response or a log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProfileError {
    KeyRequired,
    KeyRejected,
    KeyStorage,
    Unavailable,
}

impl ProfileError {
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::KeyRequired => "API key required",
            Self::KeyRejected => "API key rejected",
            Self::KeyStorage => "Cannot access saved API key",
            Self::Unavailable => "Profile unavailable or model mismatch",
        }
    }

    /// Status for refusing a switch, or `None` when the key is not the problem.
    pub(crate) fn key_status(self) -> Option<axum::http::StatusCode> {
        use axum::http::StatusCode;
        match self {
            Self::KeyRequired => Some(StatusCode::UNAUTHORIZED),
            Self::KeyRejected => Some(StatusCode::FORBIDDEN),
            Self::KeyStorage => Some(StatusCode::SERVICE_UNAVAILABLE),
            Self::Unavailable => None,
        }
    }
}

impl std::fmt::Display for ProfileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for ProfileError {}

/// Saved keys, looked up only by a profile's complete URL.
trait KeyStore: Sync {
    /// An empty key means none is saved. An unreadable key is an error.
    fn load(&self, profile: &str) -> Result<SecretApiKey, ProfileError>;
    fn save(&self, profile: &str, key: &SecretApiKey) -> Result<(), ProfileError>;
    fn forget(&self, profile: &str) -> Result<(), ProfileError>;
}

/// Only the packaged helper may touch real credentials or the client's desktop.
fn packaged() -> bool {
    cfg!(target_os = "macos")
        && std::env::current_exe().is_ok_and(|path| path.ends_with("Contents/Helpers/sky-bridge"))
}

/// Header-safe characters only. This also keeps a blank key from reading as "none".
fn usable_key(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic())
}

/// The login Keychain in the packaged helper. Any other build has no saved keys.
struct Keychain;

#[cfg(target_os = "macos")]
impl KeyStore for Keychain {
    fn load(&self, profile: &str) -> Result<SecretApiKey, ProfileError> {
        if !packaged() {
            return Ok(SecretApiKey::default());
        }
        let Some(bytes) = keychain::read(&keychain::account(profile)).map_err(|_| ProfileError::KeyStorage)? else {
            return Ok(SecretApiKey::default());
        };
        match String::from_utf8(bytes) {
            Ok(key) if usable_key(&key) => Ok(SecretApiKey::new(key)),
            _ => Err(ProfileError::KeyStorage),
        }
    }

    fn save(&self, profile: &str, key: &SecretApiKey) -> Result<(), ProfileError> {
        if !packaged() {
            return Err(ProfileError::KeyStorage);
        }
        keychain::write(&keychain::account(profile), key.expose().as_bytes()).map_err(|_| ProfileError::KeyStorage)
    }

    fn forget(&self, profile: &str) -> Result<(), ProfileError> {
        if !packaged() {
            return Err(ProfileError::KeyStorage);
        }
        keychain::delete(&keychain::account(profile)).map_err(|_| ProfileError::KeyStorage)
    }
}

#[cfg(not(target_os = "macos"))]
impl KeyStore for Keychain {
    fn load(&self, _profile: &str) -> Result<SecretApiKey, ProfileError> {
        Ok(SecretApiKey::default())
    }
    fn save(&self, _profile: &str, _key: &SecretApiKey) -> Result<(), ProfileError> {
        Err(ProfileError::KeyStorage)
    }
    fn forget(&self, _profile: &str) -> Result<(), ProfileError> {
        Err(ProfileError::KeyStorage)
    }
}

/// Generic passwords under one service name, with the profile URL as the account.
/// Every lookup names both, and errors are bare status codes.
#[cfg(target_os = "macos")]
mod keychain {
    use std::ffi::c_void;
    use std::ptr::{null, null_mut};

    // Encode bytes so even a case-insensitive lookup distinguishes profile paths.
    pub(super) fn account(url: &str) -> String {
        url.bytes().map(|byte| format!("{byte:02x}")).collect()
    }

    const SERVICE: &str = "SkyBridge Profile API Key";
    const NOT_FOUND: i32 = -25300;

    #[link(name = "Security", kind = "framework")]
    unsafe extern "C" {
        fn SecKeychainSetUserInteractionAllowed(state: u8) -> i32;
        fn SecKeychainFindGenericPassword(
            keychain: *const c_void,
            service_length: u32,
            service: *const u8,
            account_length: u32,
            account: *const u8,
            password_length: *mut u32,
            password: *mut *mut c_void,
            item: *mut *mut c_void,
        ) -> i32;
        fn SecKeychainAddGenericPassword(
            keychain: *const c_void,
            service_length: u32,
            service: *const u8,
            account_length: u32,
            account: *const u8,
            password_length: u32,
            password: *const c_void,
            item: *mut *mut c_void,
        ) -> i32;
        fn SecKeychainItemModifyAttributesAndData(
            item: *mut c_void,
            attributes: *const c_void,
            length: u32,
            data: *const c_void,
        ) -> i32;
        fn SecKeychainItemDelete(item: *mut c_void) -> i32;
        fn SecKeychainItemFreeContent(attributes: *mut c_void, data: *mut c_void) -> i32;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        fn CFRelease(object: *const c_void);
    }

    struct Item(*mut c_void);

    impl Drop for Item {
        fn drop(&mut self) {
            // SAFETY: a non-null item reference this value owns, released once.
            unsafe { CFRelease(self.0) }
        }
    }

    fn check(status: i32) -> Result<(), i32> {
        if status == 0 { Ok(()) } else { Err(status) }
    }

    /// A status poll must fail rather than wait behind a system prompt.
    fn without_prompts() -> Result<(), i32> {
        // SAFETY: takes a plain flag and has no pointer arguments.
        check(unsafe { SecKeychainSetUserInteractionAllowed(0) })
    }

    pub(super) fn read(account: &str) -> Result<Option<Vec<u8>>, i32> {
        without_prompts()?;
        let (mut length, mut data) = (0u32, null_mut());
        // SAFETY: both strings are valid for their stated lengths, both outputs are
        // writable, and a null keychain or item is documented as optional.
        let status = unsafe {
            SecKeychainFindGenericPassword(
                null(),
                SERVICE.len() as u32,
                SERVICE.as_ptr(),
                account.len() as u32,
                account.as_ptr(),
                &mut length,
                &mut data,
                null_mut(),
            )
        };
        if status == NOT_FOUND {
            return Ok(None);
        }
        check(status)?;
        if data.is_null() {
            return Ok(Some(Vec::new()));
        }
        // SAFETY: on success the buffer holds `length` bytes. It is copied, then
        // freed once with its matching function.
        let bytes = unsafe {
            let bytes = std::slice::from_raw_parts(data.cast::<u8>(), length as usize).to_vec();
            SecKeychainItemFreeContent(null_mut(), data);
            bytes
        };
        Ok(Some(bytes))
    }

    /// Finds the item without reading its secret.
    fn find(account: &str) -> Result<Option<Item>, i32> {
        without_prompts()?;
        let mut item = null_mut();
        // SAFETY: as in `read`; null password outputs request no secret.
        let status = unsafe {
            SecKeychainFindGenericPassword(
                null(),
                SERVICE.len() as u32,
                SERVICE.as_ptr(),
                account.len() as u32,
                account.as_ptr(),
                null_mut(),
                null_mut(),
                &mut item,
            )
        };
        if status == NOT_FOUND {
            return Ok(None);
        }
        check(status)?;
        Ok((!item.is_null()).then(|| Item(item)))
    }

    pub(super) fn write(account: &str, secret: &[u8]) -> Result<(), i32> {
        if let Some(item) = find(account)? {
            // SAFETY: a live item, no attribute changes, and a buffer valid for its length.
            let status = unsafe {
                SecKeychainItemModifyAttributesAndData(
                    item.0,
                    null(),
                    secret.len() as u32,
                    secret.as_ptr().cast(),
                )
            };
            return check(status);
        }
        // SAFETY: every buffer is valid for its stated length; the item output is optional.
        check(unsafe {
            SecKeychainAddGenericPassword(
                null(),
                SERVICE.len() as u32,
                SERVICE.as_ptr(),
                account.len() as u32,
                account.as_ptr(),
                secret.len() as u32,
                secret.as_ptr().cast(),
                null_mut(),
            )
        })
    }

    pub(super) fn delete(account: &str) -> Result<(), i32> {
        match find(account)? {
            // SAFETY: a live item owned for the duration of the call.
            Some(item) => check(unsafe { SecKeychainItemDelete(item.0) }),
            None => Ok(()),
        }
    }
}

const KEY_FLAG: &str = "--profile-key-stdin";
const MAX_KEY_REQUEST: u64 = 16 * 1024;

// No `Debug`: this holds the key as plain text.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyRequest {
    url: String,
    key: String,
}

/// Saves or forgets one profile's key if this process was started only for that.
/// The request arrives on stdin and the only reply is the exit code.
pub(crate) fn run_key_update_if_requested() -> Option<i32> {
    use std::io::Read;

    let mut args = std::env::args_os().skip(1);
    if args.next()? != KEY_FLAG || args.next().is_some() {
        return None;
    }
    if !packaged() {
        return Some(4);
    }
    let mut input = Vec::new();
    let read = std::io::stdin()
        .lock()
        .take(MAX_KEY_REQUEST + 1)
        .read_to_end(&mut input);
    if read.is_err() || input.len() as u64 > MAX_KEY_REQUEST {
        return Some(2);
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
        return Some(5);
    };
    Some(runtime.block_on(update_key(&input, &Keychain)))
}

/// 0 done, 2 unsupported profile or request, 3 key rejected, 4 storage error,
/// 5 server unreachable or wrong model.
async fn update_key(input: &[u8], keys: &dyn KeyStore) -> i32 {
    let Ok(request) = serde_json::from_slice::<KeyRequest>(input) else {
        return 2;
    };
    if request.url == CODEX_LOCAL { return 2; }
    let Some(profile) = Profile::with_keys(&request.url, keys) else {
        return 2;
    };
    let result = if request.key.is_empty() {
        keys.forget(profile.base)
    } else if !usable_key(&request.key) {
        Err(ProfileError::KeyRejected)
    } else {
        let key = SecretApiKey::new(request.key);
        match profile.discover(&key).await {
            Ok(()) => keys.save(profile.base, &key).and_then(|()| {
                // A successful Keychain update need not grant this build read access.
                match keys.load(profile.base) {
                    Ok(saved) if saved.expose() == key.expose() => Ok(()),
                    _ => Err(ProfileError::KeyStorage),
                }
            }),
            Err(err) => Err(err),
        }
    };
    match result {
        Ok(()) => 0,
        Err(ProfileError::KeyRequired | ProfileError::KeyRejected) => 3,
        Err(ProfileError::KeyStorage) => 4,
        Err(ProfileError::Unavailable) => 5,
    }
}

pub(crate) struct Profile<'a> {
    base: &'a str,
    model: &'a str,
    keys: &'a dyn KeyStore,
}

#[cfg(target_os = "macos")]
async fn authorized(peer: sky_bridge_protocol::proxy::SplitPeer) -> bool {
    let localhost = match peer.addr.ip() {
        std::net::IpAddr::V4(ip) => ip == std::net::Ipv4Addr::LOCALHOST,
        std::net::IpAddr::V6(ip) => ip == std::net::Ipv6Addr::LOCALHOST,
    };
    if !localhost || peer.addr.port() == 0 {
        return false;
    }
    let check = tokio::task::spawn_blocking(move || {
        unsafe extern "C" {
            fn sky_local_client(pid: u32, port: u16, ipv6: bool) -> bool;
        }
        // SAFETY: scalar socket metadata only, no pointers or borrowed memory.
        unsafe { sky_local_client(peer.pid, peer.addr.port(), peer.addr.is_ipv6()) }
    });
    matches!(
        tokio::time::timeout(std::time::Duration::from_secs(1), check).await,
        Ok(Ok(true))
    )
}

#[cfg(target_os = "macos")]
#[path = "screen_text.rs"]
mod screen_text;

impl<'a> Profile<'a> {
    pub(crate) fn parse(url: &'a str) -> Option<Self> {
        Self::with_keys(url, &Keychain)
    }

    fn with_keys(url: &'a str, keys: &'a dyn KeyStore) -> Option<Self> {
        let (base, model) = if url == CODEX_LOCAL {
            (url, "codex-default")
        } else if let Some(rest) = url.strip_prefix("ws://127.0.0.1:") {
            // The socket is a consent identity, so accept exactly one spelling.
            let (port, path) = rest.split_once("/p/")?;
            let number = port.parse::<u16>().ok()?;
            if number == 0 || number.to_string() != port {
                return None;
            }
            (url, path.strip_suffix("/v1/realtime")?)
        } else {
            let base = url.trim_end_matches('/');
            let (port, path) = base.strip_prefix("http://127.0.0.1:")?.split_once("/p/")?;
            port.parse::<u16>().ok()?;
            (base, path.strip_suffix("/v1")?)
        };
        if model.is_empty()
            || !model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return None;
        }
        Some(Self { base, model, keys })
    }

    fn is_socket(&self) -> bool {
        self.base.starts_with("ws://")
    }

    /// Model discovery is always HTTP, on the same port and model path.
    fn models_url(&self) -> String {
        match self
            .base
            .strip_prefix("ws://")
            .and_then(|rest| rest.strip_suffix("/realtime"))
        {
            Some(root) => format!("http://{root}/models"),
            None => format!("{}/models", self.base),
        }
    }

    /// Check the profile with its own saved key, if it has one.
    pub(crate) async fn verify(&self) -> Result<(), ProfileError> {
        if self.base == CODEX_LOCAL {
            return sky_bridge_agent_server::probe_codex().await.map_err(|_| ProfileError::Unavailable);
        }
        let key = self.keys.load(self.base)?;
        self.discover(&key).await
    }

    // Pin the full path and model; never retry at the origin or follow redirects.
    async fn discover(&self, key: &SecretApiKey) -> Result<(), ProfileError> {
        let mut request = DISCOVERY
            .get(self.models_url())
            .timeout(Duration::from_millis(1200));
        if !key.is_empty() {
            request = request.bearer_auth(key.expose());
        }
        let response = request.send().await.map_err(|_| ProfileError::Unavailable)?;
        match response.status().as_u16() {
            401 | 403 if key.is_empty() => Err(ProfileError::KeyRequired),
            401 | 403 => Err(ProfileError::KeyRejected),
            200..=299 => self
                .check_model(response)
                .await
                .map_err(|_| ProfileError::Unavailable),
            _ => Err(ProfileError::Unavailable),
        }
    }

    async fn check_model(&self, mut response: reqwest::Response) -> anyhow::Result<()> {
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            anyhow::ensure!(bytes.len() + chunk.len() <= 65536, "model list too large");
            bytes.extend_from_slice(&chunk);
        }
        let list: serde_json::Value = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            matches!(list["data"].as_array().map(Vec::as_slice),
            Some([item]) if item["id"].as_str() == Some(self.model)),
            "profile mismatch"
        );
        Ok(())
    }

    // A configured URL is a restriction, even when empty or not UTF-8.
    // Never widen it to the app default when changing profiles.
    fn speech_target<'s>(
        &'s self,
        setting: Option<&'s std::ffi::OsStr>,
        bundled: bool,
    ) -> Option<&'s str> {
        match setting {
            Some(value) => value.to_str(),
            None => bundled.then_some(self.base),
        }
    }

    // Share the exact endpoint check with status. Never expose the configured URL.
    pub(crate) fn guardian_target(&self) -> anyhow::Result<Option<&str>> {
        match std::env::var_os("SKY_BRIDGE_GUARDIAN_PROFILE_URL") {
            None => Ok(None),
            Some(url) if url == self.base && self.base != CODEX_LOCAL => Ok(Some(self.base)),
            Some(_) => anyhow::bail!("Guardian URL must exactly match the saved profile"),
        }
    }

    /// Build the same `AgentServerConfig` a session on this profile would use. Exposed
    /// crate-wide so the admin API's capability check reuses this exact construction
    /// (and `model_check::check_model`) instead of duplicating it.
    pub(crate) fn agent_config(
        &self,
        speech_url: Option<&str>,
        guardian_url: Option<&str>,
    ) -> anyhow::Result<AgentServerConfig> {
        // Scope consent to the whole endpoint, not a model name shared by other ports.
        let (voice_protocol, speech_helper) = if speech_url == Some(self.base) {
            let helper = std::env::current_exe()?.with_file_name("sky-bridge-speech");
            (VoiceProtocol::LocalSpeech, Some(helper))
        } else {
            (VoiceProtocol::None, None)
        };
        anyhow::ensure!(self.base != CODEX_LOCAL || guardian_url.is_none(), "Native backend does not support a separate Guardian");
        let chat_url = if self.base == CODEX_LOCAL || self.is_socket() {
            self.base.to_owned()
        } else {
            format!("{}/chat/completions", self.base)
        };
        // Only an absent setting permits an unguarded session.
        let guardian = match guardian_url {
            None => None,
            // The reviewer reuses the session's own endpoint, socket or HTTP.
            Some(url) if url == self.base => {
                Some(GuardianConfig::new(chat_url.clone(), self.model.to_owned()))
            }
            Some(_) => anyhow::bail!("Guardian URL must exactly match the saved profile"),
        };
        // Never inherit unrelated provider credentials or CLI dotenv settings. The only
        // key a session gets is the one saved for this exact profile.
        let config = AgentServerConfig {
            host: std::net::Ipv4Addr::LOCALHOST.into(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::OpenAiCompatible,
            voice_protocol,
            speech_helper,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: if self.base == CODEX_LOCAL { Default::default() } else { self.keys.load(self.base)? },
            dashscope_http_url: chat_url,
            cua_model: self.model.to_owned(),
            guardian,
            native_interaction: true,
            execution_feedback: true,
            tell_model_to_stop: true,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: DEFAULT_MAX_CUA_TURNS,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        };
        Ok(config)
    }

    pub(crate) async fn router(
        &self,
        generation: Arc<Generation>,
        peer: Option<sky_bridge_protocol::proxy::SplitPeer>,
        codex: sky_bridge_agent_server::SharedCodexSettings,
    ) -> anyhow::Result<axum::Router> {
        let setting = std::env::var_os("SKY_BRIDGE_SPEECH_PROFILE_URL");
        let bundled = std::env::var_os("SKY_BRIDGE_BUNDLED_SPEECH").as_deref()
            == Some(std::ffi::OsStr::new("1"));
        let speech_url = self.speech_target(setting.as_deref(), bundled);
        let mut config = self.agent_config(speech_url, self.guardian_target()?)?;
        #[cfg(target_os = "macos")]
        let local = match peer {
            Some(peer) if packaged() => authorized(peer).await,
            _ => false,
        };
        #[cfg(not(target_os = "macos"))]
        let local = false;
        if packaged() {
            // Only an explicit opt-out can widen the tool surface. A remote
            // peer cannot borrow this Mac's provider tools or desktop grants.
            let enabled = |name| std::env::var_os(name).as_deref() != Some(std::ffi::OsStr::new("0"));
            config.native_interaction = !local || enabled("SKY_BRIDGE_NATIVE_INTERACTION");
            config.execution_feedback = enabled("SKY_BRIDGE_EXECUTION_FEEDBACK");
            config.tell_model_to_stop = enabled("SKY_BRIDGE_TELL_MODEL_TO_STOP");
        }
        #[cfg(target_os = "macos")]
        let text_allowed = local && !config.native_interaction && config.guardian.is_none();
        config.validate()?;
        // Match the standalone agent before WebRTC constructs its TLS context.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let gateway = sky_bridge_agent_server::build_gateway_config(&config);
        let agent = CascadeOrchestratorBackend::new(config)?.with_codex_settings(codex);
        #[cfg(target_os = "macos")]
        let agent = if text_allowed {
            match screen_text::requested(self.base, &generation) {
                Some(source) => agent.with_text_vision(source),
                None => agent,
            }
        } else {
            agent
        };
        let agent = if local && crate::guardian_prompt::requested() {
            agent.with_guardian_confirm_resolver(Arc::new(
                crate::guardian_prompt::HumanConfirmation(generation.clone()),
            ))
        } else {
            agent
        };
        let backend = Backend(generation, agent);
        // SplitPeer comes from the accepted socket, not the model URL or HTTP headers.
        // Limit ICE paths independently of the desktop authorization check above.
        let loopback_only = peer.is_some_and(|peer| peer.addr.ip().is_loopback());
        Ok(sky_bridge_protocol::bootstrap::axum_router_with_ice_scope(
            Arc::new(backend), gateway, loopback_only,
        ))
    }
}

#[cfg(test)]
mod key_tests {
    use super::*;
    use axum::http::{header, HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use std::collections::HashMap;

    const KEY: &str = "fixture-profile-key";

    #[derive(Default)]
    struct MemoryKeys {
        deny_read: bool,
        saved: Mutex<HashMap<String, SecretApiKey>>,
    }

    impl KeyStore for MemoryKeys {
        fn load(&self, profile: &str) -> Result<SecretApiKey, ProfileError> {
            if self.deny_read { return Err(ProfileError::KeyStorage); }
            Ok(self.saved.lock().unwrap().get(profile).cloned().unwrap_or_default())
        }
        fn save(&self, profile: &str, key: &SecretApiKey) -> Result<(), ProfileError> {
            self.saved.lock().unwrap().insert(profile.to_owned(), key.clone());
            Ok(())
        }
        fn forget(&self, profile: &str) -> Result<(), ProfileError> {
            self.saved.lock().unwrap().remove(profile);
            Ok(())
        }
    }

    async fn serve(router: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        addr.to_string()
    }

    async fn protected_models(headers: HeaderMap) -> axum::response::Response {
        let expected = format!("Bearer {KEY}");
        match headers.get(header::AUTHORIZATION) {
            Some(value) if value == expected.as_str() => {
                axum::Json(serde_json::json!({"data": [{"id": "demo"}]})).into_response()
            }
            _ => StatusCode::UNAUTHORIZED.into_response(),
        }
    }

    async fn update(keys: &MemoryKeys, url: &str, key: &str) -> i32 {
        let request = serde_json::json!({"url": url, "key": key}).to_string();
        update_key(request.as_bytes(), keys).await
    }

    #[tokio::test]
    async fn saved_key_reaches_discovery_and_the_session_config() {
        let addr = serve(axum::Router::new().route("/p/demo/v1/models", get(protected_models))).await;
        let url = format!("http://{addr}/p/demo/v1");
        let keys = MemoryKeys::default();
        let profile = Profile::with_keys(&url, &keys).unwrap();
        assert_eq!(update(&keys, &url, KEY).await, 0);
        assert_eq!(profile.verify().await, Ok(()));
        let config = profile.agent_config(None, Some(&url)).unwrap();
        config.validate().unwrap();
        assert_eq!(config.api_key().expose(), KEY);
        assert!(!format!("{config:?}").contains(KEY));
    }

    #[tokio::test]
    async fn unreadable_save_reports_storage_failure() {
        let addr = serve(axum::Router::new().route("/p/demo/v1/models", get(protected_models))).await;
        let url = format!("http://{addr}/p/demo/v1");
        let keys = MemoryKeys { deny_read: true, ..Default::default() };
        assert_eq!(update(&keys, &url, KEY).await, 4);
        assert!(keys.saved.lock().unwrap().contains_key(&url));
    }

    #[tokio::test]
    async fn rejected_key_is_not_saved() {
        let addr = serve(axum::Router::new().route("/p/demo/v1/models", get(protected_models))).await;
        let url = format!("http://{addr}/p/demo/v1");
        let keys = MemoryKeys::default();
        assert_eq!(update(&keys, &url, "wrong").await, 3);
        assert!(keys.saved.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod speech_tests {
    use super::*;

    #[test]
    fn bundled_voice_defaults_on_without_guardian_or_recording() {
        let profile = Profile::parse("http://127.0.0.1:8181/p/local/v1").unwrap();
        let config = profile.agent_config(profile.speech_target(None, true), None).unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::LocalSpeech);
        assert!(config.guardian.is_none());
        assert!(config.native_interaction && config.execution_feedback && config.tell_model_to_stop);
        assert!(config.trace_dir.is_none());
    }

    #[test]
    fn explicit_off_overrides_app_default() {
        let profile = Profile::parse("http://127.0.0.1:8181/p/local/v1").unwrap();
        let target = profile.speech_target(Some(std::ffi::OsStr::new("off")), true);
        assert_eq!(profile.agent_config(target, None).unwrap().voice_protocol, VoiceProtocol::None);
    }

    #[test]
    fn realtime_profile_keeps_the_selected_socket() {
        let url = "ws://127.0.0.1:8181/p/local/v1/realtime";
        let profile = Profile::parse(url).expect("explicit local Realtime profile");
        let config = profile.agent_config(profile.speech_target(None, true), None).unwrap();
        assert_eq!(config.dashscope_http_url, url);
        assert_eq!(config.cua_model, "local");
        assert_eq!(config.voice_protocol, VoiceProtocol::LocalSpeech);
        // Cargo's test binary has no bundled helper. Validate the socket independently.
        profile.agent_config(None, None).unwrap().validate().unwrap();
    }

    #[test]
    fn exact_profile_selects_local_speech() {
        let url = "http://127.0.0.1:8181/p/local/v1";
        let profile = Profile::parse(url).unwrap();
        let config = profile.agent_config(Some(url), None).unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::LocalSpeech);
        assert_eq!(
            config.speech_helper.unwrap(),
            std::env::current_exe()
                .unwrap()
                .with_file_name("sky-bridge-speech")
        );
        assert!(config.trace_dir.is_none());
    }

    #[test]
    fn switching_ports_does_not_transfer_speech_consent() {
        let profile = Profile::parse("http://127.0.0.1:8182/p/local/v1").unwrap();
        let other = std::ffi::OsStr::new("http://127.0.0.1:8181/p/local/v1");
        let config = profile
            .agent_config(profile.speech_target(Some(other), true), None)
            .unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::None);
        assert!(config.speech_helper.is_none());
    }

    #[test]
    fn no_app_capability_keeps_typed_sessions_available() {
        let profile = Profile::parse("http://127.0.0.1:8181/p/local/v1").unwrap();
        let config = profile.agent_config(profile.speech_target(None, false), None).unwrap();
        assert!(config.guardian.is_none());
        assert_eq!(config.voice_protocol, VoiceProtocol::None);
        assert!(config.speech_helper.is_none());
    }
}

#[cfg(test)]
mod guardian_tests {
    use super::*;

    #[test]
    fn exact_profile_guardian_url_enables_review() {
        let url = "http://127.0.0.1:8181/p/local/v1";
        let profile = Profile::parse(url).unwrap();
        let config = profile.agent_config(None, Some(url)).unwrap();
        assert!(
            config.guardian.is_some(),
            "exact saved-profile opt-in must enable Guardian"
        );
        // Validation checks that the reviewer uses the primary chat endpoint.
        assert!(config.validate().is_ok());
    }

    #[test]
    fn exact_realtime_guardian_url_enables_review_without_speech() {
        let url = "ws://127.0.0.1:8181/p/local/v1/realtime";
        let profile = Profile::parse(url).unwrap();
        let config = profile.agent_config(None, Some(url)).unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::None);
        assert!(config.guardian.is_some());
        // Validation checks that the reviewer uses the same full socket.
        config.validate().unwrap();
    }

    #[test]
    fn mismatched_profile_port_rejects_session() {
        let profile = Profile::parse("http://127.0.0.1:8182/p/local/v1").unwrap();
        assert!(profile
            .agent_config(None, Some("http://127.0.0.1:8181/p/local/v1"))
            .is_err());
    }

    #[test]
    fn unicode_lookalike_rejects_session() {
        let url = "http://127.0.0.1:8181/p/local/v1";
        let profile = Profile::parse(url).unwrap();
        let lookalike = format!("{url}\u{200B}");
        assert!(profile.agent_config(None, Some(&lookalike)).is_err());
    }

    #[test]
    fn empty_guardian_url_rejects_session() {
        let profile = Profile::parse("http://127.0.0.1:8181/p/local/v1").unwrap();
        assert!(profile.agent_config(None, Some("")).is_err());
    }
}
