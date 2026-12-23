//! In-process native signaling for dedicated, keyless loopback model profiles.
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
pub(crate) struct Generation(Mutex<Option<Vec<Weak<Session>>>>);

impl Default for Generation {
    fn default() -> Self {
        Self(Mutex::new(Some(Vec::new())))
    }
}

impl Generation {
    #[cfg(test)]
    pub(crate) fn test_handle(&self) -> SessionHandle {
        self.0.lock().unwrap().as_ref().unwrap()[0]
            .upgrade()
            .unwrap()
            .handle
            .clone()
    }

    pub(crate) fn retired(&self) -> bool {
        self.0.lock().unwrap().is_none()
    }
    pub(crate) fn retire(&self) {
        let sessions = self.0.lock().unwrap().take().unwrap_or_default();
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
        let handler = self.1.on_session_started(id, offer, handle.clone()).await?;
        let session = Arc::new(Session {
            generation: self.0.clone(),
            handle,
            handler,
            closed: Default::default(),
        });
        let mut generation = self.0 .0.lock().unwrap();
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

impl<'a> Profile<'a> {
    pub(crate) fn parse(url: &'a str) -> Option<Self> {
        let base = url.trim_end_matches('/');
        let (port, path) = base.strip_prefix("http://127.0.0.1:")?.split_once("/p/")?;
        port.parse::<u16>().ok()?;
        let model = path.strip_suffix("/v1")?;
        if model.is_empty()
            || !model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        {
            return None;
        }
        Some(Self { base, model })
    }

    // Pin the full path and model; never retry at the origin or follow redirects.
    pub(crate) async fn verify(&self) -> anyhow::Result<()> {
        let mut response = DISCOVERY
            .get(format!("{}/models", self.base))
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

    fn agent_config(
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
        let chat_url = format!("{}/chat/completions", self.base);
        // Guardian opt-in is scoped to this exact saved base, the same way speech
        // consent is. A mismatched, missing or Unicode-altered value fails closed:
        // it simply leaves review off for this session rather than approximating a
        // match. Reusing `chat_url` and `self.model` verbatim for both the primary
        // and Guardian fields means a matched opt-in is always internally
        // consistent, so there is no path where it "matches" but still ends up
        // running the session unguarded.
        let guardian = (guardian_url == Some(self.base))
            .then(|| GuardianConfig::new(chat_url.clone(), self.model.to_owned()));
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

    pub(crate) fn router(&self, generation: Arc<Generation>) -> anyhow::Result<axum::Router> {
        let speech_url = std::env::var("SKY_BRIDGE_SPEECH_PROFILE_URL").ok();
        let guardian_url = std::env::var("SKY_BRIDGE_GUARDIAN_PROFILE_URL").ok();
        let config = self.agent_config(speech_url.as_deref(), guardian_url.as_deref())?;
        config.validate()?;
        // Match the standalone agent before WebRTC constructs its TLS context.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let gateway = sky_bridge_agent_server::build_gateway_config(&config);
        let backend = Backend(generation, CascadeOrchestratorBackend::new(config)?);
        Ok(sky_bridge_protocol::axum_router(Arc::new(backend), gateway))
    }
}

#[cfg(test)]
mod speech_tests {
    use super::*;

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
        let config = profile
            .agent_config(Some("http://127.0.0.1:8181/p/local/v1"), None)
            .unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::None);
        assert!(config.speech_helper.is_none());
    }

    #[test]
    fn speech_is_off_by_default() {
        let profile = Profile::parse("http://127.0.0.1:8181/p/local/v1").unwrap();
        let config = profile.agent_config(None, None).unwrap();
        assert_eq!(config.voice_protocol, VoiceProtocol::None);
        assert!(config.speech_helper.is_none());
    }
}

#[cfg(test)]
mod guardian_tests {
    use super::*;

    #[test]
    fn exact_profile_guardian_url_enables_review_with_verified_model() {
        let url = "http://127.0.0.1:8181/p/local/v1";
        let profile = Profile::parse(url).unwrap();
        let config = profile.agent_config(None, Some(url)).unwrap();
        assert!(
            config.guardian.is_some(),
            "exact saved-profile opt-in must enable Guardian"
        );
        // GuardianConfig's fields stay private to the agent-server crate; proving
        // AgentServerConfig::validate (which runs GuardianConfig::validate) still
        // succeeds is the only cross-crate evidence that the review endpoint and
        // model agree with this profile's own verified primary model.
        assert!(config.validate().is_ok());
    }

    #[test]
    fn mismatched_profile_port_does_not_grant_guardian_consent() {
        let profile = Profile::parse("http://127.0.0.1:8182/p/local/v1").unwrap();
        let config = profile
            .agent_config(None, Some("http://127.0.0.1:8181/p/local/v1"))
            .unwrap();
        assert!(
            config.guardian.is_none(),
            "opt-in for a different saved profile must not cross over"
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn unicode_lookalike_opt_in_fails_closed_without_guardian() {
        let url = "http://127.0.0.1:8181/p/local/v1";
        let profile = Profile::parse(url).unwrap();
        // A trailing zero-width space is invisible but makes this value
        // byte-for-byte different from the saved base.
        let lookalike = format!("{url}\u{200B}");
        let config = profile.agent_config(None, Some(&lookalike)).unwrap();
        assert!(
            config.guardian.is_none(),
            "a non-exact opt-in must fail closed rather than guess a match"
        );
        assert!(config.validate().is_ok());
    }
}
