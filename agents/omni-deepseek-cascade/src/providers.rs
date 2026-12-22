//! Modular multi-provider registry for the SkyBridge reference agent.
//!
//! Supports DashScope (default, backward compatible), OpenAI Realtime+Vision,
//! Google Gemini Live+Vision, OpenRouter, Anthropic Claude, DeepSeek Direct,
//! and keyless Local/OpenAI-compatible servers (Ollama, LM Studio, vLLM).

use serde::{Deserialize, Serialize};
use std::fmt;

pub const DEFAULT_DASHSCOPE_HTTP_URL: &str =
    "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions";
pub const DEFAULT_DASHSCOPE_REALTIME_WS_URL: &str =
    "wss://dashscope.aliyuncs.com/api-ws/v1/realtime";
pub const DEFAULT_OPENAI_HTTP_URL: &str = "https://api.openai.com/v1/chat/completions";
pub const DEFAULT_OPENAI_REALTIME_WS_URL: &str = "wss://api.openai.com/v1/realtime";
pub const DEFAULT_GEMINI_HTTP_URL: &str =
    "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions";
pub const DEFAULT_GEMINI_LIVE_WS_URL: &str =
    "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
pub const DEFAULT_OPENROUTER_HTTP_URL: &str = "https://openrouter.ai/api/v1/chat/completions";
pub const DEFAULT_ANTHROPIC_HTTP_URL: &str = "https://api.anthropic.com/v1/messages";
pub const DEFAULT_DEEPSEEK_HTTP_URL: &str = "https://api.deepseek.com/chat/completions";
pub const DEFAULT_LOCAL_HTTP_URL: &str = "http://127.0.0.1:11434/v1/chat/completions";

/// Supported provider presets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderId {
    #[default]
    Dashscope,
    Openai,
    /// Any Chat Completions server, selected by base URL and model.
    #[serde(rename = "openai-compatible", alias = "openai_compatible")]
    OpenAiCompatible,
    Gemini,
    Openrouter,
    Anthropic,
    Deepseek,
    Local,
}

impl ProviderId {
    pub const ALL: [Self; 8] = [
        Self::Dashscope,
        Self::Openai,
        Self::OpenAiCompatible,
        Self::Gemini,
        Self::Openrouter,
        Self::Anthropic,
        Self::Deepseek,
        Self::Local,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dashscope => "dashscope",
            Self::Openai => "openai",
            Self::OpenAiCompatible => "openai-compatible",
            Self::Gemini => "gemini",
            Self::Openrouter => "openrouter",
            Self::Anthropic => "anthropic",
            Self::Deepseek => "deepseek",
            Self::Local => "local",
        }
    }

    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dashscope" | "bailian" | "qwen" | "qwen-omni" => Some(Self::Dashscope),
            "openai" | "openai-realtime" => Some(Self::Openai),
            "gemini" | "google" | "gemini-live" => Some(Self::Gemini),
            "openrouter" => Some(Self::Openrouter),
            "anthropic" | "claude" => Some(Self::Anthropic),
            "deepseek" => Some(Self::Deepseek),
            "openai-compatible" | "openai_compatible" => Some(Self::OpenAiCompatible),
            "local" | "ollama" | "lmstudio" | "vllm" | "custom" => Some(Self::Local),
            _ => None,
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Dashscope => "DashScope (Qwen Omni + DeepSeek)",
            Self::Openai => "OpenAI (Realtime + Vision)",
            Self::Gemini => "Google Gemini (Live + Vision)",
            Self::Openrouter => "OpenRouter (Claude / Gemini / Qwen / GPT)",
            Self::Anthropic => "Anthropic Claude",
            Self::Deepseek => "DeepSeek Direct",
            Self::OpenAiCompatible => "OpenAI-compatible server (base URL and model)",
            Self::Local => "Local (Ollama, LM Studio, vLLM)",
        }
    }

    pub fn key_env(self) -> &'static str {
        match self {
            Self::Dashscope => "DASHSCOPE_API_KEY",
            Self::Openai => "OPENAI_API_KEY",
            Self::Gemini => "GEMINI_API_KEY",
            Self::Openrouter => "OPENROUTER_API_KEY",
            Self::Anthropic => "ANTHROPIC_API_KEY",
            Self::Deepseek => "DEEPSEEK_API_KEY",
            Self::Local | Self::OpenAiCompatible => "OPENAI_COMPATIBLE_API_KEY",
        }
    }

    /// Secondary fallback environment variables accepted for convenience.
    pub fn fallback_key_envs(self) -> &'static [&'static str] {
        match self {
            Self::Gemini => &["GOOGLE_API_KEY"],
            Self::Anthropic => &["CLAUDE_API_KEY"],
            Self::Local => &["OLLAMA_API_KEY"],
            _ => &[],
        }
    }

    pub fn key_required(self) -> bool {
        !matches!(self, Self::Local | Self::OpenAiCompatible)
    }

    pub fn key_help_url(self) -> Option<&'static str> {
        match self {
            Self::Dashscope => Some("https://bailian.console.aliyun.com/?apiKey=1"),
            Self::Openai => Some("https://platform.openai.com/api-keys"),
            Self::Gemini => Some("https://aistudio.google.com/apikey"),
            Self::Openrouter => Some("https://openrouter.ai/keys"),
            Self::Anthropic => Some("https://console.anthropic.com/settings/keys"),
            Self::Deepseek => Some("https://platform.deepseek.com/api_keys"),
            Self::Local | Self::OpenAiCompatible => None,
        }
    }

    pub fn voice_supported(self) -> bool {
        matches!(self, Self::Dashscope | Self::Openai | Self::Gemini)
    }

    pub fn default_voice_protocol(self) -> VoiceProtocol {
        match self {
            Self::Dashscope => VoiceProtocol::DashScopeRealtime,
            Self::Openai => VoiceProtocol::OpenAiRealtime,
            Self::Gemini => VoiceProtocol::GeminiLive,
            Self::Openrouter
            | Self::Anthropic
            | Self::Deepseek
            | Self::Local
            | Self::OpenAiCompatible => VoiceProtocol::None,
        }
    }

    pub fn default_voice_model(self) -> Option<&'static str> {
        match self {
            Self::Dashscope => Some("qwen3.8-omni-flash-realtime"),
            Self::Openai => Some("gpt-realtime"),
            Self::Gemini => Some("gemini-2.5-flash-native-audio-preview"),
            Self::Openrouter
            | Self::Anthropic
            | Self::Deepseek
            | Self::Local
            | Self::OpenAiCompatible => None,
        }
    }

    pub fn default_voice_ws_url(self) -> Option<&'static str> {
        match self {
            Self::Dashscope => Some(DEFAULT_DASHSCOPE_REALTIME_WS_URL),
            Self::Openai => Some(DEFAULT_OPENAI_REALTIME_WS_URL),
            Self::Gemini => Some(DEFAULT_GEMINI_LIVE_WS_URL),
            Self::Openrouter
            | Self::Anthropic
            | Self::Deepseek
            | Self::Local
            | Self::OpenAiCompatible => None,
        }
    }

    /// Empty when the user must choose, so requests never go to a guessed service.
    pub fn default_cua_model(self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "",
            Self::Dashscope => "deepseek-v4.1-flash-1214",
            Self::Openai => "gpt-4o",
            Self::Gemini => "gemini-2.5-flash",
            Self::Openrouter => "anthropic/claude-sonnet-4",
            Self::Anthropic => "claude-sonnet-4-20250514",
            Self::Deepseek => "deepseek-flash",
            Self::Local => "qwen3-vl:4b-instruct",
        }
    }

    /// Empty when the user must choose, so requests never go to a guessed service.
    pub fn default_cua_http_url(self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "",
            Self::Dashscope => DEFAULT_DASHSCOPE_HTTP_URL,
            Self::Openai => DEFAULT_OPENAI_HTTP_URL,
            Self::Gemini => DEFAULT_GEMINI_HTTP_URL,
            Self::Openrouter => DEFAULT_OPENROUTER_HTTP_URL,
            Self::Anthropic => DEFAULT_ANTHROPIC_HTTP_URL,
            Self::Deepseek => DEFAULT_DEEPSEEK_HTTP_URL,
            Self::Local => DEFAULT_LOCAL_HTTP_URL,
        }
    }

    pub fn cua_wire_protocol(self) -> CuaWireProtocol {
        match self {
            Self::Anthropic => CuaWireProtocol::AnthropicMessages,
            _ => CuaWireProtocol::OpenAiCompat,
        }
    }
}

impl fmt::Display for ProviderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Wire protocol used for live bidirectional voice+vision streaming.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoiceProtocol {
    #[default]
    DashScopeRealtime,
    OpenAiRealtime,
    GeminiLive,
    /// On-device speech-to-text. Spoken instructions go to the main model.
    LocalSpeech,
    None,
}

impl VoiceProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DashScopeRealtime => "dashscope_realtime",
            Self::OpenAiRealtime => "openai_realtime",
            Self::GeminiLive => "gemini_live",
            Self::LocalSpeech => "local_speech",
            Self::None => "none",
        }
    }
}

/// Wire protocol used for CUA vision-to-`og` streaming turns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CuaWireProtocol {
    #[default]
    OpenAiCompat,
    AnthropicMessages,
}

/// User-configurable coordinate space setting (`SKY_BRIDGE_COORDINATE_SPACE`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinateSpace {
    #[default]
    Auto,
    Pixels,
    Norm1000,
}

impl CoordinateSpace {
    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Some(Self::Auto),
            "pixels" | "pixel" | "px" | "1:1" => Some(Self::Pixels),
            "norm1000" | "1000" | "normalized" => Some(Self::Norm1000),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Pixels => "pixels",
            Self::Norm1000 => "norm1000",
        }
    }

    /// Resolve the effective coordinate space for `(provider, model)`.
    pub fn resolve(self, provider: ProviderId, model: &str) -> ResolvedCoordSpace {
        match self {
            Self::Pixels => ResolvedCoordSpace::Pixels,
            Self::Norm1000 => ResolvedCoordSpace::Norm1000,
            Self::Auto => {
                let lower = model.trim().to_ascii_lowercase();
                if matches!(provider, ProviderId::Gemini | ProviderId::Deepseek) {
                    return ResolvedCoordSpace::Norm1000;
                }
                if lower.contains("gemini")
                    || lower.contains("qwen3-vl")
                    || lower.contains("qwen3.5")
                    || lower.contains("holo-3")
                {
                    return ResolvedCoordSpace::Norm1000;
                }
                ResolvedCoordSpace::Pixels
            }
        }
    }
}

/// Concrete coordinate space enforced during prompt generation and `og` rescaling.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ResolvedCoordSpace {
    #[default]
    Pixels,
    Norm1000,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_id_parses_canonical_and_aliases() {
        assert_eq!(ProviderId::parse_str("dashscope"), Some(ProviderId::Dashscope));
        assert_eq!(ProviderId::parse_str("openai"), Some(ProviderId::Openai));
        assert_eq!(ProviderId::parse_str("google"), Some(ProviderId::Gemini));
        assert_eq!(ProviderId::parse_str("claude"), Some(ProviderId::Anthropic));
        assert_eq!(ProviderId::parse_str("openrouter"), Some(ProviderId::Openrouter));
        assert_eq!(ProviderId::parse_str("deepseek"), Some(ProviderId::Deepseek));
        assert_eq!(ProviderId::parse_str("ollama"), Some(ProviderId::Local));
        assert_eq!(ProviderId::parse_str("lmstudio"), Some(ProviderId::Local));
        assert_eq!(ProviderId::parse_str("unknown-vendor"), None);
    }

    #[test]
    fn coordinate_space_auto_resolution_matches_vendor_and_model_conventions() {
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Dashscope, "deepseek-v4.1-flash-1214"),
            ResolvedCoordSpace::Pixels
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Openai, "gpt-4o"),
            ResolvedCoordSpace::Pixels
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Anthropic, "claude-sonnet-4-20250514"),
            ResolvedCoordSpace::Pixels
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Gemini, "gemini-2.5-flash"),
            ResolvedCoordSpace::Norm1000
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Deepseek, "deepseek-flash"),
            ResolvedCoordSpace::Norm1000
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Openrouter, "google/gemini-2.5-flash"),
            ResolvedCoordSpace::Norm1000
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Openrouter, "anthropic/claude-sonnet-4"),
            ResolvedCoordSpace::Pixels
        );
        assert_eq!(
            CoordinateSpace::Auto.resolve(ProviderId::Local, "qwen3-vl:4b-instruct"),
            ResolvedCoordSpace::Norm1000
        );
        assert_eq!(
            CoordinateSpace::Pixels.resolve(ProviderId::Gemini, "gemini-2.5-flash"),
            ResolvedCoordSpace::Pixels
        );
    }
}
