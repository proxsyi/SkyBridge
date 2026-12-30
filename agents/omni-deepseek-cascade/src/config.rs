use crate::providers::{
    CoordinateSpace, ProviderId, ResolvedCoordSpace, VoiceProtocol,
    DEFAULT_DASHSCOPE_HTTP_URL as PROVIDERS_DASHSCOPE_HTTP_URL,
};
use anyhow::{bail, Context, Result};
use clap::{builder::TypedValueParser, Parser};
use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};

pub const DEFAULT_DASHSCOPE_HTTP_URL: &str = PROVIDERS_DASHSCOPE_HTTP_URL;
pub const CUA_MODEL: &str = "deepseek-v4.1-flash-1214";
pub const DEFAULT_HOST: &str = "127.0.0.1";
pub const DEFAULT_PORT: u16 = 8765;
pub const DEFAULT_FRAME_SETTLE_THRESHOLD: f32 = 2.5;
pub const DEFAULT_MAX_SETTLE_MS: u64 = 120;
pub const DEFAULT_FRESH_FRAME_TIMEOUT_MS: u64 = 550;
pub const DEFAULT_SLIDING_WINDOW_IMAGES: usize = 2;
pub const DEFAULT_JPEG_QUALITY: u8 = 85;
pub const DEFAULT_MAX_CUA_TURNS: usize = 16;
pub const DEFAULT_TRACE_DIR: &str = "";
pub const DEFAULT_TRACE_MAX_SESSIONS: usize = 30;

/// Settings of the removed cloud voice model. They may still be in an old `.env` file.
const REMOVED_VOICE_SETTINGS: [&str; 7] = [
    "OMNI_MODEL",
    "OMNI_VOICE",
    "DASHSCOPE_REALTIME_WS_URL",
    "SKY_BRIDGE_VOICE_WS_URL",
    "SKY_BRIDGE_OMNI_IMAGE_INTERVAL_MS",
    "SKY_BRIDGE_SIDECAR_URL",
    "SKY_BRIDGE_RECORD_TTS_DIR",
];

/// Wrapper around sensitive API credentials that never prints secret bytes in `Debug` or `Display`.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretApiKey(String);

impl SecretApiKey {
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into().trim().to_owned())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"[REDACTED]\"")
    }
}

impl fmt::Display for SecretApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Pure Agent Server CLI configuration (100% decoupled from `sky-bridge` proxy & audio hardware).
#[derive(Parser, Clone)]
#[command(
    name = "omni-deepseek-cascade",
    about = "Multi-provider SkyBridge Agent Server built on sky-bridge-server-kit"
)]
pub struct CliArgs {
    /// Bind host address for HTTP/HTTPS WebRTC signaling endpoints.
    #[arg(long, env = "SKY_BRIDGE_HOST", default_value = DEFAULT_HOST)]
    pub host: String,

    /// Bind TCP port for HTTP/HTTPS WebRTC signaling endpoints.
    #[arg(long, env = "SKY_BRIDGE_PORT", default_value_t = DEFAULT_PORT)]
    pub port: u16,

    /// Optional PEM certificate chain path for direct rustls HTTPS serving.
    #[arg(long, env = "SKY_BRIDGE_TLS_CERT")]
    pub tls_cert: Option<PathBuf>,

    /// Optional PEM private key path for direct rustls HTTPS serving.
    #[arg(long, env = "SKY_BRIDGE_TLS_KEY")]
    pub tls_key: Option<PathBuf>,

    /// Optional `.env` file path loaded at startup for provider credentials & overrides.
    #[arg(long, env = "SKY_BRIDGE_ENV_FILE")]
    pub env_file: Option<PathBuf>,

    /// Check the configured model with a generated image, print results, then exit.
    /// Sends one request (up to two with OpenRouter) and may cost a small amount.
    #[arg(long)]
    pub check_model: bool,

    /// Active provider preset (`dashscope | openai | openai-compatible | gemini | openrouter | anthropic | deepseek | local`).
    #[arg(long, env = "SKY_BRIDGE_PROVIDER")]
    pub provider: Option<String>,

    /// Generic API key override for the selected provider (otherwise read from provider's `key_env`).
    #[arg(long, env = "SKY_BRIDGE_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,

    /// DashScope API key (legacy backward-compatible flag/env; read at runtime, never hardcoded).
    #[arg(long, env = "DASHSCOPE_API_KEY", hide_env_values = true)]
    pub dashscope_api_key: Option<String>,

    /// Optional custom CUA HTTP endpoint override (`SKY_BRIDGE_CUA_BASE_URL`).
    #[arg(long, env = "SKY_BRIDGE_CUA_BASE_URL", hide_env_values = true)]
    pub cua_base_url: Option<String>,

    /// Opt into Guardian at the exact resolved OpenAI-compatible chat completions or Realtime URL.
    #[arg(long, requires = "guardian_model", conflicts_with = "check_model")]
    pub guardian_endpoint: Option<String>,

    /// Exact reviewer model ID on that service (repeat the primary ID to reuse it).
    /// A Realtime URL requires the primary ID.
    #[arg(long, requires = "guardian_endpoint")]
    pub guardian_model: Option<String>,

    /// DashScope OpenAI-compatible HTTP chat completions endpoint (legacy override).
    #[arg(long, env = "DASHSCOPE_HTTP_URL", hide_env_values = true)]
    pub dashscope_http_url: Option<String>,

    /// `local` turns on on-device speech-to-text with any provider; `none` is the default.
    #[arg(long, env = "SKY_BRIDGE_VOICE_MODEL")]
    pub voice_model: Option<String>,

    /// On-device speech-to-text helper, used when the voice model is `local`.
    /// Defaults to `sky-bridge-speech` next to this program.
    #[arg(long, env = "SKY_BRIDGE_SPEECH_HELPER")]
    pub speech_helper: Option<PathBuf>,

    /// CUA vision model (`SKY_BRIDGE_CUA_MODEL`).
    #[arg(
        long = "cua-model",
        alias = "sky-bridge-cua-model",
        env = "SKY_BRIDGE_CUA_MODEL"
    )]
    pub sky_bridge_cua_model: Option<String>,

    /// Legacy `CUA_MODEL` setting. Lower priority, and ignored by `openai-compatible`.
    #[arg(long = "legacy-cua-model", env = "CUA_MODEL", hide = true)]
    pub cua_model: Option<String>,

    /// Coordinate space override (`auto | pixels | norm1000`).
    #[arg(long, env = "SKY_BRIDGE_COORDINATE_SPACE")]
    pub coordinate_space: Option<String>,

    /// Mean L1 pixel delta threshold (`0..=255` on `64x36` luma) to consider animations settled.
    #[arg(
        long,
        env = "SKY_BRIDGE_FRAME_SETTLE_THRESHOLD",
        default_value_t = DEFAULT_FRAME_SETTLE_THRESHOLD
    )]
    pub frame_settle_threshold: f32,

    /// Maximum dynamic animation settle window in milliseconds after a fresh frame arrives.
    #[arg(
        long,
        env = "SKY_BRIDGE_MAX_SETTLE_MS",
        default_value_t = DEFAULT_MAX_SETTLE_MS
    )]
    pub max_settle_ms: u64,

    /// Maximum wait in milliseconds for a strictly newer `capture_ntp_ms` frame between turns.
    #[arg(
        long,
        env = "SKY_BRIDGE_FRESH_FRAME_TIMEOUT_MS",
        default_value_t = DEFAULT_FRESH_FRAME_TIMEOUT_MS
    )]
    pub fresh_frame_timeout_ms: u64,

    /// Sliding window count `K` of recent JPEG screenshots retained in CUA multi-turn history.
    #[arg(
        long,
        env = "SKY_BRIDGE_SLIDING_WINDOW_IMAGES",
        default_value_t = DEFAULT_SLIDING_WINDOW_IMAGES
    )]
    pub sliding_window_images: usize,

    /// JPEG encoding quality (`1..=100`) for CUA screen frames.
    #[arg(
        long,
        env = "SKY_BRIDGE_JPEG_QUALITY",
        default_value_t = DEFAULT_JPEG_QUALITY
    )]
    pub jpeg_quality: u8,

    /// Legacy option retained for launch compatibility; no task turn cap.
    #[arg(
        long, hide = true,
        env = "SKY_BRIDGE_MAX_CUA_TURNS",
        default_value_t = DEFAULT_MAX_CUA_TURNS
    )]
    pub max_cua_turns: usize,

    /// Emit structured JSON logs instead of human-formatted logs.
    #[arg(long, env = "SKY_BRIDGE_JSON_LOGS", default_value_t = false)]
    pub json_logs: bool,

    /// Opt in to recording screen frames and model requests and responses in this directory.
    #[arg(
        long,
        env = "SKY_BRIDGE_TRACE_DIR",
        default_value = DEFAULT_TRACE_DIR,
        value_parser = clap::builder::OsStringValueParser::new().map(PathBuf::from)
    )]
    pub trace_dir: PathBuf,

    /// Disable local model request/response trace persistence (`--no-model-trace`).
    #[arg(long, env = "SKY_BRIDGE_NO_MODEL_TRACE", default_value_t = false)]
    pub no_model_trace: bool,

    /// Maximum number of recent session trace directories retained under `--trace-dir`.
    #[arg(
        long,
        env = "SKY_BRIDGE_TRACE_MAX_SESSIONS",
        default_value_t = DEFAULT_TRACE_MAX_SESSIONS
    )]
    pub trace_max_sessions: usize,

    /// Log this server's CPU, memory and WebRTC traffic every N seconds. Off by default.
    #[arg(
        long,
        env = "SKY_BRIDGE_RESOURCE_LOG_SECONDS",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub resource_log_seconds: Option<u64>,
}

impl fmt::Debug for CliArgs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CliArgs")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("provider", &self.provider)
            .field("api_key", &"[REDACTED]")
            .field("dashscope_api_key", &"[REDACTED]")
            .field("voice_model", &self.voice_model)
            .field("cua_model", &self.cua_model)
            .field("trace_dir", &self.trace_dir)
            .finish()
    }
}

/// Explicit, CLI-only consent. Never infer a recipient from a provider preset.
#[derive(Clone)]
pub struct GuardianConfig {
    endpoint: String,
    pub(crate) model: String,
}

impl fmt::Debug for GuardianConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GuardianConfig([REDACTED])")
    }
}

impl GuardianConfig {
    /// Build Guardian settings for the exact endpoint and model already resolved
    /// for this session's own provider configuration. Validity is established by
    /// `validate` below, run from `AgentServerConfig::validate`; this constructor
    /// performs no checks itself.
    pub fn new(endpoint: String, model: String) -> Self {
        Self { endpoint, model }
    }

    pub(crate) fn validate(&self, config: &AgentServerConfig) -> Result<()> {
        if config.provider != ProviderId::OpenAiCompatible
            || self.endpoint != config.cua_http_url()
            || self.endpoint.contains('#')
        {
            bail!("Guardian endpoint must match the exact openai-compatible chat completions or Realtime URL");
        }
        if self.model.is_empty()
            || self.model.trim() != self.model
            || self.model.contains(char::is_control)
        {
            bail!("Guardian requires an exact nonempty model ID");
        }
        if config.wire_protocol() == crate::providers::CuaWireProtocol::Realtime
            && self.model != config.cua_model
        {
            bail!("Guardian on a Realtime socket must use the exact primary model ID");
        }
        Ok(())
    }
}

/// Validated runtime configuration shared across all sessions of the SkyBridge reference agent.
#[derive(Clone, Debug)]
pub struct AgentServerConfig {
    pub host: IpAddr,
    pub port: u16,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub provider: ProviderId,
    pub voice_protocol: VoiceProtocol,
    pub speech_helper: Option<PathBuf>,
    pub coordinate_space: CoordinateSpace,
    /// Active provider API key (kept under `dashscope_api_key` name for backward compatibility).
    pub dashscope_api_key: SecretApiKey,
    /// Active provider CUA HTTP endpoint URL.
    pub dashscope_http_url: String,
    /// Active CUA vision model identifier.
    pub cua_model: String,
    pub guardian: Option<GuardianConfig>,
    pub native_interaction: bool,
    pub execution_feedback: bool,
    pub tell_model_to_stop: bool,
    pub frame_settle_threshold: f32,
    pub max_settle_ms: u64,
    pub fresh_frame_timeout_ms: u64,
    pub sliding_window_images: usize,
    pub jpeg_quality: u8,
    pub max_cua_turns: usize,
    pub json_logs: bool,
    pub trace_dir: Option<PathBuf>,
    pub trace_max_sessions: usize,
}

impl AgentServerConfig {
    pub fn from_cli(args: CliArgs) -> Result<Self> {
        let mut dotenv_vars = HashMap::new();
        if let Some(path) = args.env_file.as_deref() {
            let parsed = load_dotenv_file(path)
                .with_context(|| format!("failed to read env file {}", path.display()))?;
            dotenv_vars.extend(parsed);
        } else {
            for candidate in default_dotenv_candidates() {
                if candidate.is_file() {
                    if let Ok(parsed) = load_dotenv_file(&candidate) {
                        for (k, v) in parsed {
                            dotenv_vars.entry(k).or_insert(v);
                        }
                    }
                }
            }
        }

        let raw_provider = non_empty(args.provider)
            .or_else(|| lookup_env_or_dotenv("SKY_BRIDGE_PROVIDER", &dotenv_vars))
            .unwrap_or_else(|| ProviderId::Dashscope.as_str().to_owned());
        let provider = ProviderId::parse_str(&raw_provider).with_context(|| {
            format!(
                "unsupported SKY_BRIDGE_PROVIDER '{raw_provider}' (expected one of: dashscope, openai, openai-compatible, gemini, openrouter, anthropic, deepseek, local)"
            )
        })?;

        let raw_api_key = non_empty(args.api_key)
            .or_else(|| {
                if provider == ProviderId::Dashscope {
                    non_empty(args.dashscope_api_key.clone())
                } else {
                    None
                }
            })
            .or_else(|| lookup_env_or_dotenv(provider.key_env(), &dotenv_vars))
            .or_else(|| {
                provider
                    .fallback_key_envs()
                    .iter()
                    .find_map(|k| lookup_env_or_dotenv(k, &dotenv_vars))
            })
            .unwrap_or_default();

        let cua_http_url = non_empty(args.cua_base_url)
            .or_else(|| lookup_env_or_dotenv("SKY_BRIDGE_CUA_BASE_URL", &dotenv_vars))
            .or_else(|| {
                if provider == ProviderId::Dashscope {
                    non_empty(args.dashscope_http_url)
                        .or_else(|| lookup_env_or_dotenv("DASHSCOPE_HTTP_URL", &dotenv_vars))
                } else {
                    None
                }
            })
            .unwrap_or_else(|| provider.default_cua_http_url().to_owned());
        let cua_http_url = if provider == ProviderId::OpenAiCompatible && !cua_http_url.is_empty()
        {
            chat_completions_url(&cua_http_url)?
        } else {
            cua_http_url
        };

        let cua_model = non_empty(args.sky_bridge_cua_model)
            .or_else(|| lookup_env_or_dotenv("SKY_BRIDGE_CUA_MODEL", &dotenv_vars))
            .or_else(|| {
                // This variable usually holds a DashScope model, so a custom server must not
                // pick it up by accident.
                if provider == ProviderId::OpenAiCompatible {
                    None
                } else {
                    non_empty(args.cua_model)
                        .or_else(|| lookup_env_or_dotenv("CUA_MODEL", &dotenv_vars))
                }
            })
            .unwrap_or_else(|| provider.default_cua_model().to_owned());

        let voice_protocol = match non_empty(args.voice_model)
            .or_else(|| lookup_env_or_dotenv("SKY_BRIDGE_VOICE_MODEL", &dotenv_vars))
        {
            None => {
                // Without a choice, an old setup would start up and silently ignore speech.
                let leftover = REMOVED_VOICE_SETTINGS
                    .into_iter()
                    .filter(|key| lookup_env_or_dotenv(key, &dotenv_vars).is_some())
                    .collect::<Vec<_>>();
                if !leftover.is_empty() {
                    bail!(
                        "cloud voice was removed; delete {}, or set --voice-model or SKY_BRIDGE_VOICE_MODEL to local or none",
                        leftover.join(", ")
                    );
                }
                VoiceProtocol::None
            }
            Some(m) if is_voice_disabled_sentinel(&m) => VoiceProtocol::None,
            Some(m) if m.eq_ignore_ascii_case("local") => VoiceProtocol::LocalSpeech,
            Some(_) => bail!(
                "cloud voice was removed; set --voice-model or SKY_BRIDGE_VOICE_MODEL to local or none"
            ),
        };

        let speech_helper = if voice_protocol == VoiceProtocol::LocalSpeech {
            args.speech_helper
                .or_else(|| {
                    lookup_env_or_dotenv("SKY_BRIDGE_SPEECH_HELPER", &dotenv_vars)
                        .map(PathBuf::from)
                })
                .or_else(|| Some(std::env::current_exe().ok()?.with_file_name("sky-bridge-speech")))
                // A bare name would be checked here but run from PATH.
                .map(std::path::absolute)
                .transpose()
                .context("invalid speech helper path")?
        } else {
            None
        };

        let raw_coord_space = non_empty(args.coordinate_space)
            .or_else(|| lookup_env_or_dotenv("SKY_BRIDGE_COORDINATE_SPACE", &dotenv_vars))
            .unwrap_or_else(|| "auto".to_owned());
        let coordinate_space = CoordinateSpace::parse_str(&raw_coord_space).with_context(|| {
            format!(
                "unsupported SKY_BRIDGE_COORDINATE_SPACE '{raw_coord_space}' (expected auto, pixels, or norm1000)"
            )
        })?;

        let host: IpAddr = args
            .host
            .parse()
            .with_context(|| format!("invalid bind host IP address '{}'", args.host))?;

        let cfg = Self {
            host,
            port: args.port,
            tls_cert: args.tls_cert,
            tls_key: args.tls_key,
            provider,
            voice_protocol,
            speech_helper,
            coordinate_space,
            dashscope_api_key: SecretApiKey::new(raw_api_key),
            dashscope_http_url: cua_http_url,
            cua_model,
            native_interaction: true,
            execution_feedback: true,
            tell_model_to_stop: true,
            guardian: match (args.guardian_endpoint, args.guardian_model) {
                (None, None) => None,
                (Some(endpoint), Some(model)) => Some(GuardianConfig { endpoint, model }),
                _ => bail!("Guardian requires both --guardian-endpoint and --guardian-model"),
            },
            frame_settle_threshold: args.frame_settle_threshold,
            max_settle_ms: args.max_settle_ms,
            fresh_frame_timeout_ms: args.fresh_frame_timeout_ms,
            sliding_window_images: args.sliding_window_images,
            jpeg_quality: args.jpeg_quality,
            max_cua_turns: args.max_cua_turns,
            json_logs: args.json_logs,
            trace_dir: if args.no_model_trace || args.trace_dir.as_os_str().is_empty() {
                None
            } else {
                Some(args.trace_dir)
            },
            trace_max_sessions: args.trace_max_sessions.max(1),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn bind_addr(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.port)
    }

    pub fn api_key(&self) -> &SecretApiKey {
        &self.dashscope_api_key
    }

    pub fn cua_http_url(&self) -> &str {
        &self.dashscope_http_url
    }

    pub(crate) fn wire_protocol(&self) -> crate::providers::CuaWireProtocol {
        let endpoint = self.cua_http_url();
        if self.provider == ProviderId::OpenAiCompatible
            && (endpoint.starts_with("wss://") || endpoint.starts_with("ws://"))
        {
            crate::providers::CuaWireProtocol::Realtime
        } else {
            self.provider.cua_wire_protocol()
        }
    }

    pub fn resolved_coord_space(&self) -> ResolvedCoordSpace {
        self.coordinate_space.resolve(self.provider, &self.cua_model)
    }

    pub fn validate(&self) -> Result<()> {
        if self.wire_protocol() == crate::providers::CuaWireProtocol::Realtime {
            chat_completions_url(self.cua_http_url())?;
        }
        if let Some(guardian) = &self.guardian {
            guardian.validate(self)?;
        }
        if self.provider.key_required() && self.dashscope_api_key.is_empty() {
            bail!(
                "{} is missing for provider '{}'; set it in the environment or pass --env-file <path>",
                self.provider.key_env(),
                self.provider.as_str()
            );
        }
        if self.cua_model.trim().is_empty() {
            bail!(
                "no model set for provider '{}'; use --cua-model or SKY_BRIDGE_CUA_MODEL",
                self.provider.as_str()
            );
        }
        if self.dashscope_http_url.trim().is_empty() {
            bail!(
                "no endpoint set for provider '{}'; use --cua-base-url or SKY_BRIDGE_CUA_BASE_URL",
                self.provider.as_str()
            );
        }
        if self.voice_protocol == VoiceProtocol::LocalSpeech {
            let helper = self.speech_helper.as_deref().unwrap_or(Path::new(""));
            let runnable = helper.metadata().is_ok_and(|m| {
                m.is_file() && std::os::unix::fs::PermissionsExt::mode(&m.permissions()) & 0o111 != 0
            });
            if !runnable {
                bail!(
                    "no runnable speech helper at '{}'; run scripts/build_speech_helper.sh or set SKY_BRIDGE_SPEECH_HELPER",
                    helper.display()
                );
            }
        }
        match (&self.tls_cert, &self.tls_key) {
            (Some(cert), Some(key)) => {
                if !cert.is_file() {
                    bail!("TLS certificate file does not exist: {}", cert.display());
                }
                if !key.is_file() {
                    bail!("TLS private key file does not exist: {}", key.display());
                }
            }
            (None, None) => {}
            _ => bail!("--tls-cert and --tls-key must be provided together"),
        }
        if self.sliding_window_images == 0 {
            bail!("--sliding-window-images (K) must be >= 1");
        }
        if !(1..=100).contains(&self.jpeg_quality) {
            bail!("--jpeg-quality must be between 1 and 100");
        }
        if !(0.0..=255.0).contains(&self.frame_settle_threshold) {
            bail!("--frame-settle-threshold must be between 0.0 and 255.0");
        }
        Ok(())
    }

    pub fn redact(&self, text: &str) -> String {
        redact_secrets(text, self.dashscope_api_key.expose())
    }
}

fn non_empty(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

/// URL without its query, fragment or credentials, for logs and traces.
pub fn loggable_url(raw: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(raw) else {
        return "[invalid URL]".to_owned();
    };
    if !matches!(url.scheme(), "http" | "https" | "ws" | "wss") {
        return "[invalid URL]".to_owned();
    }
    url.set_query(None);
    url.set_fragment(None);
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.into()
}

/// Accept either a base URL (`https://host/v1`) or a full Chat Completions URL.
/// A bare host gets the conventional `/v1` prefix. Any query string is kept.
fn chat_completions_url(raw: &str) -> Result<String> {
    // The input is left out of errors because it may contain credentials.
    let mut url = reqwest::Url::parse(raw)
        .context("SKY_BRIDGE_CUA_BASE_URL is not a valid URL, for example https://host/v1")?;
    if matches!(url.scheme(), "ws" | "wss") {
        let local = url.host_str().is_some_and(|h| {
            h == "[::1]" || h.parse::<std::net::Ipv4Addr>().is_ok_and(|ip| ip.is_loopback())
        });
        if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some()
            || url.query().is_some() || (url.scheme() == "ws" && !local)
        {
            bail!("Use a full wss:// endpoint without credentials, query or fragment; ws:// requires a loopback IP");
        }
        return Ok(url.into());
    }
    if !matches!(url.scheme(), "http" | "https") {
        bail!("SKY_BRIDGE_CUA_BASE_URL must start with http:// or https://");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("SKY_BRIDGE_CUA_BASE_URL must not contain credentials; set the API key separately");
    }
    let path = url.path().trim_end_matches('/').to_owned();
    if !path.ends_with("/chat/completions") {
        let base = if path.is_empty() { "/v1" } else { &path };
        url.set_path(&format!("{base}/chat/completions"));
    } else {
        url.set_path(&path);
    }
    Ok(url.into())
}

fn is_voice_disabled_sentinel(v: &str) -> bool {
    matches!(
        v.trim().to_ascii_lowercase().as_str(),
        "none" | "off" | "disabled" | "false"
    )
}

fn lookup_env_or_dotenv(key: &str, dotenv_vars: &HashMap<String, String>) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            dotenv_vars
                .get(key)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        })
}

fn default_dotenv_candidates() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        paths.push(cwd.join(".env"));
        if let Some(parent) = cwd.parent() {
            paths.push(parent.join(".env"));
            if let Some(grandparent) = parent.parent() {
                paths.push(grandparent.join(".env"));
            }
        }
    }
    paths
}

pub fn load_dotenv_file(path: &Path) -> Result<HashMap<String, String>> {
    let content = std::fs::read_to_string(path)?;
    Ok(parse_dotenv_str(&content))
}

pub fn parse_dotenv_str(content: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for raw_line in content.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("export ") {
            line = rest.trim_start();
        }
        let Some((raw_key, raw_val)) = line.split_once('=') else {
            continue;
        };
        let key = raw_key.trim();
        if key.is_empty() {
            continue;
        }
        let mut val = raw_val.trim();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = &val[1..val.len() - 1];
        } else if let Some((uncommented, _)) = val.split_once(" #") {
            val = uncommented.trim_end();
        }
        map.insert(key.to_owned(), val.to_owned());
    }
    map
}

/// `redact_secrets`, plus the endpoint's query string and its parts, which a server may echo.
/// Parts under six bytes, such as version numbers, are only removed with the whole query.
pub fn redact_endpoint_secrets(input: &str, api_key: &str, endpoint_url: &str) -> String {
    let mut secrets = vec![api_key.to_owned()];
    if let Ok(url) = reqwest::Url::parse(endpoint_url) {
        let raw = url.query().unwrap_or_default();
        if raw.len() >= 6 || raw.contains('=') {
            secrets.push(raw.to_owned());
        }
        let raw_parts = raw
            .split('&')
            .map(|pair| pair.split_once('=').map_or(pair, |(_, value)| value).to_owned());
        let decoded_parts = url.query_pairs().map(|(name, value)| {
            // A part without `=` parses as a name with no value.
            if value.is_empty() { name } else { value }.into_owned()
        });
        secrets.extend(raw_parts.chain(decoded_parts).filter(|part| part.len() >= 6));
    }
    secrets.retain(|secret| !secret.is_empty());
    // Longest first, so a secret contained in another cannot leave part of it behind.
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    let mut out = input.to_owned();
    for secret in &secrets {
        out = out.replace(secret.as_str(), "[REDACTED]");
    }
    redact_secrets(&out, api_key)
}

pub fn redact_secrets(input: &str, api_key: &str) -> String {
    let mut out = if !api_key.is_empty() && input.contains(api_key) {
        input.replace(api_key, "[REDACTED]")
    } else {
        input.to_owned()
    };

    if let Some(idx) = out.find("Bearer ") {
        let token_start = idx + "Bearer ".len();
        let token_len = out[token_start..]
            .chars()
            .take_while(|c| {
                c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~' | '+' | '/' | '=')
            })
            .map(char::len_utf8)
            .sum::<usize>();
        if token_len > 0 {
            out.replace_range(token_start..token_start + token_len, "[REDACTED]");
        }
    }

    for prefix in ["sk-", "AIza"] {
        let mut search_from = 0;
        while let Some(rel) = out[search_from..].find(prefix) {
            let start = search_from + rel;
            let len = out[start..]
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .map(char::len_utf8)
                .sum::<usize>();
            if len >= 8 {
                out.replace_range(start..start + len, "[REDACTED]");
                search_from = start + "[REDACTED]".len();
            } else {
                search_from = start + prefix.len();
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_test_config() -> AgentServerConfig {
        AgentServerConfig {
            host: "127.0.0.1".parse().unwrap(),
            port: DEFAULT_PORT,
            tls_cert: None,
            tls_key: None,
            provider: ProviderId::Dashscope,
            voice_protocol: VoiceProtocol::None,
            speech_helper: None,
            coordinate_space: CoordinateSpace::Auto,
            dashscope_api_key: SecretApiKey::new("unit_test_dummy_key"),
            dashscope_http_url: DEFAULT_DASHSCOPE_HTTP_URL.to_owned(),
            cua_model: CUA_MODEL.to_owned(),
            native_interaction: true,
            execution_feedback: true,
            tell_model_to_stop: true,
            guardian: None,
            frame_settle_threshold: DEFAULT_FRAME_SETTLE_THRESHOLD,
            max_settle_ms: DEFAULT_MAX_SETTLE_MS,
            fresh_frame_timeout_ms: DEFAULT_FRESH_FRAME_TIMEOUT_MS,
            sliding_window_images: DEFAULT_SLIDING_WINDOW_IMAGES,
            jpeg_quality: DEFAULT_JPEG_QUALITY,
            max_cua_turns: DEFAULT_MAX_CUA_TURNS,
            json_logs: false,
            trace_dir: None,
            trace_max_sessions: DEFAULT_TRACE_MAX_SESSIONS,
        }
    }

    #[test]
    fn dotenv_parser_handles_export_quotes_and_comments() {
        let sample = r#"
            # Comment line
            export DASHSCOPE_API_KEY="placeholder_unit_test_credential"
            DASHSCOPE_HTTP_URL='https://example.invalid/v1/chat/completions'
            SKY_BRIDGE_PORT=9001 # inline comment
        "#;
        let parsed = parse_dotenv_str(sample);
        assert_eq!(
            parsed.get("DASHSCOPE_API_KEY").map(String::as_str),
            Some("placeholder_unit_test_credential")
        );
        assert_eq!(parsed.get("SKY_BRIDGE_PORT").map(String::as_str), Some("9001"));
    }

    #[test]
    fn secret_key_never_leaks_in_debug_or_redactor() {
        let key = SecretApiKey::new("unit_test_secret_token_value");
        assert_eq!(format!("{key:?}"), "\"[REDACTED]\"");
        let msg = "upstream failed with Authorization: Bearer unit_test_secret_token_value";
        let scrubbed = redact_secrets(msg, key.expose());
        assert!(!scrubbed.contains("unit_test_secret_token_value"));
    }

    #[test]
    fn allows_keyless_local_provider() {
        let mut cfg = base_test_config();
        assert!(cfg.validate().is_ok());

        // Local provider allows an empty API key.
        cfg.provider = ProviderId::Local;
        cfg.dashscope_api_key = SecretApiKey::new("");
        cfg.dashscope_http_url = ProviderId::Local.default_cua_http_url().to_owned();
        cfg.cua_model = ProviderId::Local.default_cua_model().to_owned();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn openai_compatible_requires_endpoint_and_model_but_not_a_key() {
        let mut cfg = base_test_config();
        cfg.provider = ProviderId::OpenAiCompatible;
        cfg.dashscope_api_key = SecretApiKey::default();
        cfg.dashscope_http_url = cfg.provider.default_cua_http_url().to_owned();
        cfg.cua_model = "vision-model".to_owned();
        let error = cfg.validate().unwrap_err().to_string();
        assert!(error.contains("SKY_BRIDGE_CUA_BASE_URL"), "{error}");

        cfg.dashscope_http_url = "http://127.0.0.1:8000/v1/chat/completions".to_owned();
        assert!(cfg.validate().is_ok());

        cfg.cua_model = cfg.provider.default_cua_model().to_owned();
        let error = cfg.validate().unwrap_err().to_string();
        assert!(error.contains("SKY_BRIDGE_CUA_MODEL"), "{error}");
    }

    #[test]
    fn openai_compatible_model_flag_wins_and_legacy_model_is_ignored() {
        let path = std::env::temp_dir().join(format!("sb-compat-{}.env", uuid::Uuid::new_v4()));
        std::fs::write(&path, "SKY_BRIDGE_CUA_MODEL=from-file\nCUA_MODEL=legacy\n").unwrap();
        let load = |file: &Path, extra: &[&str]| {
            let mut args = vec![
                "omni-deepseek-cascade",
                "--provider",
                "openai-compatible",
                "--cua-base-url",
                "https://host.example/v1?api-key=hidden",
                "--env-file",
                file.to_str().unwrap(),
            ];
            args.extend_from_slice(extra);
            AgentServerConfig::from_cli(CliArgs::parse_from(args))
        };
        let cfg = load(&path, &["--cua-model", "from-flag"]).unwrap();
        assert_eq!(cfg.cua_model, "from-flag");
        assert_eq!(cfg.voice_protocol, VoiceProtocol::None);
        assert_eq!(
            loggable_url(cfg.cua_http_url()),
            "https://host.example/v1/chat/completions"
        );

        std::fs::write(&path, "CUA_MODEL=legacy\n").unwrap();
        let error = load(&path, &["--legacy-cua-model", "legacy"])
            .err()
            .expect("legacy model must not satisfy the requirement");
        assert!(error.to_string().contains("no model set"), "{error}");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn redacts_endpoint_query_values_echoed_by_a_server() {
        let url = "https://host.example/v1/chat/completions?api-key=hid%2Fden1&v=1";
        for echoed in [
            "Cannot POST /v1/chat/completions?api-key=hid%2Fden1&v=1",
            "bad key hid%2Fden1",
            "bad key hid/den1, step 1 of 1",
        ] {
            let out = redact_endpoint_secrets(echoed, "", url);
            assert!(!out.contains("den1"), "{out}");
            assert!(out.contains("[REDACTED]"), "{out}");
        }
        // A key inside a query value, or the reverse, must not leave part of either behind.
        for (key, query, echoed) in [
            ("acme-corp-9f8e7d", "tenant=acme-corp", "acme-corp-9f8e7d"),
            ("9f8e7d", "token=acme-9f8e7d-corp", "acme-9f8e7d-corp"),
            ("", "acme-9f8e7d&v=1", "acme-9f8e7d"),
        ] {
            let url = format!("https://host.example/v1?{query}");
            assert_eq!(redact_endpoint_secrets(echoed, key, &url), "[REDACTED]");
        }
        let plain = "step 1 of 1";
        assert_eq!(redact_endpoint_secrets(plain, "", url), plain);
        assert_eq!(redact_endpoint_secrets(plain, "", "https://host.example/v1"), plain);
        assert_eq!(loggable_url("user:hidden@host/v1"), "[invalid URL]");
    }

    #[test]
    fn chat_completions_url_accepts_base_or_full_urls() {
        for (input, expected) in [
            ("http://127.0.0.1:8000", "http://127.0.0.1:8000/v1/chat/completions"),
            ("https://host.example/v1/", "https://host.example/v1/chat/completions"),
            ("https://host.example/api/chat/completions/", "https://host.example/api/chat/completions"),
            ("https://host.example/x?api-version=1", "https://host.example/x/chat/completions?api-version=1"),
        ] {
            assert_eq!(chat_completions_url(input).unwrap(), expected);
        }
        for bad in ["host.example/v1", "ftp://host.example", "https://user:hidden@host.example/v1"] {
            let error = format!("{:#}", chat_completions_url(bad).unwrap_err());
            assert!(!error.contains("hidden"), "{error}");
        }
    }

    #[test]
    fn loads_multi_provider_dotenv_config_cleanly() {
        let tmp = std::env::temp_dir().join(format!(
            "skybridge_cfg_test_{}.env",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::write(
            &tmp,
            "SKY_BRIDGE_PROVIDER=anthropic\nANTHROPIC_API_KEY=sk-ant-test-12345678\nSKY_BRIDGE_CUA_MODEL=claude-sonnet-4-20250514\n",
        )
        .unwrap();

        use clap::{CommandFactory, FromArgMatches};
        let matches = CliArgs::command()
            .mut_arg("trace_dir", |arg| arg.env(None::<&str>))
            .get_matches_from(["omni-deepseek-cascade", "--env-file", tmp.to_str().unwrap()]);
        let args = CliArgs::from_arg_matches(&matches).unwrap();
        let cfg = AgentServerConfig::from_cli(args).unwrap();
        assert_eq!(cfg.provider, ProviderId::Anthropic);
        assert!(cfg.trace_dir.is_none());
        assert_eq!(cfg.voice_protocol, VoiceProtocol::None);
        assert_eq!(cfg.cua_model, "claude-sonnet-4-20250514");
        assert_eq!(cfg.cua_http_url(), ProviderId::Anthropic.default_cua_http_url());
        assert_eq!(cfg.api_key().expose(), "sk-ant-test-12345678");
        assert_eq!(cfg.resolved_coord_space(), ResolvedCoordSpace::Pixels);

        let _ = std::fs::remove_file(&tmp);
    }

    fn config_with_env_file(contents: &str, extra: &[&str]) -> Result<AgentServerConfig> {
        let path = std::env::temp_dir().join(format!("sb-voice-{}.env", uuid::Uuid::new_v4()));
        std::fs::write(&path, contents).unwrap();
        let mut args = vec![
            "omni-deepseek-cascade",
            "--api-key",
            "test-key",
            "--env-file",
            path.to_str().unwrap(),
        ];
        args.extend_from_slice(extra);
        let result = AgentServerConfig::from_cli(CliArgs::parse_from(args));
        let _ = std::fs::remove_file(&path);
        result
    }

    #[test]
    fn realtime_provider_preserves_explicit_socket_route() {
        let config = config_with_env_file("", &["--provider", "openai-compatible", "--cua-base-url", "ws://127.0.0.1:8080/custom/realtime", "--cua-model", "fixture", "--voice-model", "none"]).unwrap();
        assert_eq!(config.cua_http_url(), "ws://127.0.0.1:8080/custom/realtime");
        assert!(crate::cua_client::CuaClient::new(&config).is_ok());
    }

    #[test]
    fn requested_cloud_voice_model_stops_startup() {
        for provider in ["dashscope", "openai", "gemini", "anthropic"] {
            let args = ["--provider", provider];
            let from_file =
                config_with_env_file("SKY_BRIDGE_VOICE_MODEL=old-realtime-model\n", &args);
            let from_flag = config_with_env_file(
                "",
                &[&args[..], &["--voice-model", "gpt-realtime"]].concat(),
            );
            for result in [from_file, from_flag] {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("cloud voice was removed"), "{error}");
                assert!(error.contains("local or none"), "{error}");
            }
            // An off value on the command line still wins over an old file, and off is the default.
            for (contents, extra) in [
                (
                    "SKY_BRIDGE_VOICE_MODEL=old-realtime-model\n",
                    &["--voice-model", "off"][..],
                ),
                ("", &[]),
            ] {
                let cfg = config_with_env_file(contents, &[&args[..], extra].concat()).unwrap();
                assert_eq!(cfg.voice_protocol, VoiceProtocol::None);
            }
        }
    }

    #[test]
    fn leftover_cloud_voice_settings_stop_startup_until_voice_is_chosen() {
        let old = "OMNI_MODEL=hidden-model\nOMNI_VOICE=hidden-voice\n\
                   DASHSCOPE_REALTIME_WS_URL=wss://hidden.example\n";
        let error = config_with_env_file(old, &[]).unwrap_err().to_string();
        for text in [
            "OMNI_MODEL",
            "OMNI_VOICE",
            "DASHSCOPE_REALTIME_WS_URL",
            "local or none",
        ] {
            assert!(error.contains(text), "{error}");
        }
        assert!(!error.contains("hidden"), "{error}");

        let cfg = config_with_env_file(old, &["--voice-model", "none"]).unwrap();
        assert_eq!(cfg.voice_protocol, VoiceProtocol::None);
    }
}
