//! In-process native signaling for dedicated, keyless loopback model profiles.
use sky_bridge_agent_server::config::*;
use sky_bridge_agent_server::CODEX_LOCAL;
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
    dispatch: Arc<sky_bridge_protocol::DispatchGate>,
}

impl Default for Generation {
    fn default() -> Self {
        Self { sessions: Mutex::new(Some(Vec::new())), dispatch: Default::default() }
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

pub(crate) struct Profile<'a> {
    base: &'a str,
    model: &'a str,
}

#[cfg(target_os = "macos")]
#[path = "activation.rs"]
mod activation;

#[cfg(target_os = "macos")]
#[path = "screen_text.rs"]
mod screen_text;

#[cfg(target_os = "macos")]
fn frontmost() -> Option<(String, String)> {
    unsafe extern "C" {
        fn sky_frontmost(name: *mut u8, bundle: *mut u8, capacity: usize) -> bool;
    }
    let mut name = [0u8; 1024];
    let mut bundle = [0u8; 1024];
    // SAFETY: both buffers are writable for capacity bytes. The native side
    // only ever writes a NUL-terminated string (or nothing on failure) and
    // retains neither pointer past the call.
    if !unsafe { sky_frontmost(name.as_mut_ptr(), bundle.as_mut_ptr(), name.len()) } {
        return None;
    }
    let decode = |buf: &[u8]| {
        std::ffi::CStr::from_bytes_until_nul(buf)
            .ok()?
            .to_str()
            .ok()
            .map(str::to_owned)
    };
    Some((decode(&name)?, decode(&bundle)?))
}

impl<'a> Profile<'a> {
    pub(crate) fn parse(url: &'a str) -> Option<Self> {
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
        Some(Self { base, model })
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

    // Pin the full path and model; never retry at the origin or follow redirects.
    pub(crate) async fn verify(&self) -> anyhow::Result<()> {
        if self.base == CODEX_LOCAL {
            return sky_bridge_agent_server::probe_codex().await;
        }
        let mut response = DISCOVERY
            .get(self.models_url())
            .timeout(Duration::from_millis(1200))
            .send()
            .await?;
        anyhow::ensure!(response.status().is_success(), "profile unavailable");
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
        anyhow::ensure!(self.base != CODEX_LOCAL || guardian_url.is_none(),
            "Native Codex does not support a separate Guardian");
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
        // Never inherit unrelated provider credentials or CLI dotenv settings.
        let config = AgentServerConfig {
            host: std::net::Ipv4Addr::LOCALHOST.into(),
            port: 0,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::OpenAiCompatible,
            voice_protocol,
            speech_helper,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::default(),
            dashscope_http_url: chat_url,
            cua_model: self.model.to_owned(),
            guardian,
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
        _peer: Option<sky_bridge_protocol::proxy::SplitPeer>,
    ) -> anyhow::Result<axum::Router> {
        let setting = std::env::var_os("SKY_BRIDGE_SPEECH_PROFILE_URL");
        let bundled = std::env::var_os("SKY_BRIDGE_BUNDLED_SPEECH").as_deref()
            == Some(std::ffi::OsStr::new("1"));
        let speech_url = self.speech_target(setting.as_deref(), bundled);
        let config = self.agent_config(speech_url, self.guardian_target()?)?;
        config.validate()?;
        // Match the standalone agent before WebRTC constructs its TLS context.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let gateway = sky_bridge_agent_server::build_gateway_config(&config);
        let agent = CascadeOrchestratorBackend::new(config)?;
        // Only the packaged daemon shares the native client's desktop. This
        // boundary is independent of voice availability and Guardian opt-in.
        #[cfg(target_os = "macos")]
        let agent = if std::env::current_exe()?.ends_with("Contents/Helpers/sky-bridge") {
            let agent = agent.with_frontmost(frontmost);
            if let Some(peer) = _peer {
                if activation::authorized(peer).await {
                    let agent = agent
                        .with_app_activation(Arc::new(activation::Desktop(generation.clone())));
                    // The verified client shows this same desktop, so its text may be read here.
                    let agent = match screen_text::requested(self.base, &generation) {
                        Some(source) => agent.with_text_vision(source),
                        None => agent,
                    };
                    // Only the verified local client may ask the person here.
                    if crate::guardian_prompt::requested() {
                        agent.with_guardian_confirm_resolver(Arc::new(
                            crate::guardian_prompt::HumanConfirmation(generation.clone()),
                        ))
                    } else {
                        agent
                    }
                } else {
                    agent
                }
            } else {
                agent
            }
        } else {
            agent
        };
        let backend = Backend(generation, agent);
        Ok(sky_bridge_protocol::axum_router(Arc::new(backend), gateway))
    }
}

#[cfg(test)]
mod activation_tests;

#[cfg(test)]
mod speech_tests {
    use super::*;

    #[test]
    fn bundled_voice_defaults_on_without_guardian_or_recording() {
        let profile = Profile::parse("http://127.0.0.1:8181/p/local/v1").unwrap();
        let config = profile.agent_config(profile.speech_target(None, true), None).unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::LocalSpeech);
        assert!(config.guardian.is_none());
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
