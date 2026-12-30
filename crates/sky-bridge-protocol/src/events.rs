use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::h264_sei::DecodedVideoFrame;

pub const MAX_DATACHANNEL_EVENT_BYTES: usize = 65_536;
pub const MAX_SPOKEN_SUMMARY_BYTES: usize = 512;
pub const MAX_TYPED_INPUT_BYTES: usize = 8_192;

// ---------------------------------------------------------------------------
// HTTP Signaling Bootstrap Schemas (`SkydiveAppBootstrap`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TimingExtensions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_monotonic: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_action_freshness: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CommandExtensions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<TimingExtensions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keyboard: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drawing: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previews: Option<serde_json::Value>,
}

/// Wire `HistorySession`:
/// `{"id", "number", "resume", "retention_days", "remaining_items", "last_item_sequence"?}`.
/// Preserves all wire fields verbatim so `session.created` echoes `HistorySession` identically.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistorySession {
    pub id: String,
    pub number: Option<u64>,
    pub resume: Option<bool>,
    pub retention_days: Option<u64>,
    pub remaining_items: Option<u64>,
    pub last_item_sequence: Option<u64>,
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl Serialize for HistorySession {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;
        // If `extra` holds the full original wire map, serialize that exact map verbatim;
        // otherwise serialize populated typed fields + extra keys.
        let mut out = BTreeMap::new();
        if !self.id.is_empty() || !self.extra.contains_key("id") {
            out.insert("id".to_string(), serde_json::Value::String(self.id.clone()));
        }
        if let Some(v) = self.number {
            out.insert("number".to_string(), serde_json::Value::from(v));
        }
        if let Some(v) = self.resume {
            out.insert("resume".to_string(), serde_json::Value::from(v));
        }
        if let Some(v) = self.retention_days {
            out.insert("retention_days".to_string(), serde_json::Value::from(v));
        }
        if let Some(v) = self.remaining_items {
            out.insert("remaining_items".to_string(), serde_json::Value::from(v));
        }
        if let Some(v) = self.last_item_sequence {
            out.insert("last_item_sequence".to_string(), serde_json::Value::from(v));
        }
        for (k, v) in &self.extra {
            out.insert(k.clone(), v.clone());
        }
        let mut map_ser = serializer.serialize_map(Some(out.len()))?;
        for (k, v) in &out {
            map_ser.serialize_entry(k, v)?;
        }
        map_ser.end()
    }
}

impl<'de> Deserialize<'de> for HistorySession {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let val = serde_json::Value::deserialize(deserializer)?;
        Ok(Self::from_json_value(val))
    }
}

impl HistorySession {
    pub fn from_json_value(val: serde_json::Value) -> Self {
        match val {
            serde_json::Value::Object(map) => {
                let id = map
                    .get("id")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                let number = map.get("number").and_then(|v| v.as_u64());
                let resume = map.get("resume").and_then(|v| v.as_bool());
                let retention_days = map.get("retention_days").and_then(|v| v.as_u64());
                let remaining_items = map.get("remaining_items").and_then(|v| v.as_u64());
                let last_item_sequence = map.get("last_item_sequence").and_then(|v| v.as_u64());
                let extra: BTreeMap<String, serde_json::Value> = map.into_iter().collect();
                Self {
                    id,
                    number,
                    resume,
                    retention_days,
                    remaining_items,
                    last_item_sequence,
                    extra,
                }
            }
            serde_json::Value::String(s) => Self {
                id: s,
                ..Default::default()
            },
            _ => Self::default(),
        }
    }
}

/// Wire `TaskStateCheckpoint`:
/// `{"revision": Int, "last_update_id"?: String}`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct TaskStateCheckpoint {
    #[serde(default)]
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_update_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl TaskStateCheckpoint {
    pub fn from_json_value(val: serde_json::Value) -> Option<Self> {
        let serde_json::Value::Object(mut map) = val else {
            return None;
        };
        let revision = map
            .remove("revision")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let last_update_id = map
            .remove("last_update_id")
            .and_then(|v| v.as_str().map(str::to_string));
        let archive_id = map
            .remove("archive_id")
            .and_then(|v| v.as_str().map(str::to_string));
        let sha256 = map
            .remove("sha256")
            .and_then(|v| v.as_str().map(str::to_string));
        let extra = map.into_iter().collect();
        Some(Self {
            revision,
            last_update_id,
            archive_id,
            sha256,
            extra,
        })
    }
}

/// Wire `TaskStateSnapshot`.
/// Note: Swift keyed dictionaries in `state_snapshot` (`tasks`, `files`, `items`, `deferred_*`)
/// may serialize on the wire as either JSON arrays `[...]` or JSON maps `{...}`!
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct TaskStateSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(default)]
    pub revision: u64,
    #[serde(default = "default_next_task_id")]
    pub next_task_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_update_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_forgiving_tasks")]
    pub tasks: Vec<TaskRecord>,
    #[serde(default, deserialize_with = "deserialize_forgiving_value_list")]
    pub files: Vec<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_forgiving_value_list")]
    pub items: Vec<serde_json::Value>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_forgiving_value_list"
    )]
    pub deferred_tasks: Vec<serde_json::Value>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_forgiving_value_list"
    )]
    pub deferred_files: Vec<serde_json::Value>,
}

impl TaskStateSnapshot {
    pub fn from_json_value(val: serde_json::Value) -> Option<Self> {
        let serde_json::Value::Object(map) = val else {
            return None;
        };
        let version = map.get("version").and_then(|v| v.as_u64());
        let revision = map.get("revision").and_then(|v| v.as_u64()).unwrap_or(0);
        let next_task_id = map
            .get("next_task_id")
            .and_then(|v| v.as_u64())
            .unwrap_or_else(default_next_task_id);
        let last_update_id = map
            .get("last_update_id")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let tasks = map
            .get("tasks")
            .map(extract_forgiving_tasks)
            .unwrap_or_default();
        let files = map
            .get("files")
            .map(extract_forgiving_value_list)
            .unwrap_or_default();
        let items = map
            .get("items")
            .map(extract_forgiving_value_list)
            .unwrap_or_default();
        let deferred_tasks = map
            .get("deferred_tasks")
            .map(extract_forgiving_value_list)
            .unwrap_or_default();
        let deferred_files = map
            .get("deferred_files")
            .map(extract_forgiving_value_list)
            .unwrap_or_default();
        Some(Self {
            version,
            revision,
            next_task_id,
            last_update_id,
            tasks,
            files,
            items,
            deferred_tasks,
            deferred_files,
        })
    }
}

fn default_next_task_id() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BootstrapSessionWire {
    #[serde(
        rename = "type",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_string"
    )]
    pub session_type: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_string"
    )]
    pub model: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_flexible_input"
    )]
    pub input: Option<Vec<String>>,
    #[serde(default, deserialize_with = "deserialize_forgiving_string")]
    pub context: String,
    #[serde(
        default,
        deserialize_with = "deserialize_forgiving_reasoning_effort"
    )]
    pub reasoning_effort: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub computer: Option<serde_json::Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_command_extensions"
    )]
    pub command_extensions: Option<CommandExtensions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_flexible_string_list"
    )]
    pub symbolic_hotkeys: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_bool"
    )]
    pub confirm: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_bool"
    )]
    pub canvas: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_bool"
    )]
    pub ink: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_bool"
    )]
    pub inspect: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_bool"
    )]
    pub frame_telemetry: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_string"
    )]
    pub dot_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_opt_string"
    )]
    pub submission_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_history"
    )]
    pub history: Option<HistorySession>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_checkpoint"
    )]
    pub state_checkpoint: Option<TaskStateCheckpoint>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_forgiving_snapshot"
    )]
    pub state_snapshot: Option<TaskStateSnapshot>,
}

fn default_reasoning_effort() -> String {
    "medium".to_string()
}

fn extract_input_texts_from_value(val: &serde_json::Value, out: &mut Vec<String>) {
    match val {
        serde_json::Value::Null => {}
        serde_json::Value::String(s) => {
            if !s.is_empty() {
                out.push(s.clone());
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                extract_input_texts_from_value(item, out);
            }
        }
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::String(text)) = map.get("text") {
                if !text.is_empty() {
                    out.push(text.clone());
                    return;
                }
            }
            if let Some(content) = map.get("content") {
                extract_input_texts_from_value(content, out);
            }
        }
        other => {
            out.push(other.to_string());
        }
    }
}

fn deserialize_flexible_input<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    let Some(val) = val else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let mut texts = Vec::new();
    extract_input_texts_from_value(&val, &mut texts);
    Ok(Some(texts))
}

/// Extract the first non-empty `submission_id` embedded inside `session.input` message objects
/// (real `Skydive.app` cold-typed offers put `submission_id` inside `session.input[0]` rather than top-level).
pub fn extract_input_submission_id(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::Array(items) => {
            for item in items {
                if let Some(sub) = extract_input_submission_id(item) {
                    return Some(sub);
                }
            }
            None
        }
        serde_json::Value::Object(map) => map
            .get("submission_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        _ => None,
    }
}

fn deserialize_flexible_string_list<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    let Some(val) = val else {
        return Ok(None);
    };
    match val {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Array(arr) => {
            let list = arr
                .into_iter()
                .filter_map(|v| match v {
                    serde_json::Value::Null => None,
                    serde_json::Value::String(s) => Some(s),
                    other => Some(other.to_string()),
                })
                .collect();
            Ok(Some(list))
        }
        serde_json::Value::Object(map) => {
            Ok(Some(map.into_iter().map(|(k, _)| k).collect()))
        }
        serde_json::Value::String(s) => Ok(Some(vec![s])),
        other => Ok(Some(vec![other.to_string()])),
    }
}

fn deserialize_forgiving_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => String::new(),
        Some(serde_json::Value::String(s)) => s,
        Some(other) => other.to_string(),
    })
}

fn deserialize_forgiving_reasoning_effort<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => String::new(),
        Some(serde_json::Value::String(s)) => s,
        Some(serde_json::Value::Object(map)) => map
            .get("effort")
            .and_then(|v| v.as_str())
            .unwrap_or("medium")
            .to_string(),
        Some(other) => other.to_string(),
    })
}

fn deserialize_forgiving_opt_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Bool(b)) => Some(b),
        Some(serde_json::Value::Object(_)) | Some(serde_json::Value::Array(_)) => Some(true),
        Some(serde_json::Value::String(s)) => Some(!s.is_empty() && s != "false" && s != "0"),
        Some(serde_json::Value::Number(n)) => Some(n.as_i64() != Some(0)),
    })
}

fn deserialize_forgiving_command_extensions<'de, D>(
    deserializer: D,
) -> Result<Option<CommandExtensions>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => None,
        Some(v @ serde_json::Value::Object(_)) => serde_json::from_value(v).ok(),
        Some(_) => None,
    })
}

fn deserialize_forgiving_opt_string<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s),
        Some(other) => Some(other.to_string()),
    })
}

fn deserialize_forgiving_history<'de, D>(
    deserializer: D,
) -> Result<Option<HistorySession>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(HistorySession::from_json_value(v)),
    })
}

fn deserialize_forgiving_checkpoint<'de, D>(
    deserializer: D,
) -> Result<Option<TaskStateCheckpoint>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(val.and_then(TaskStateCheckpoint::from_json_value))
}

fn deserialize_forgiving_snapshot<'de, D>(
    deserializer: D,
) -> Result<Option<TaskStateSnapshot>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(val.and_then(TaskStateSnapshot::from_json_value))
}

fn extract_forgiving_value_list(val: &serde_json::Value) -> Vec<serde_json::Value> {
    match val {
        serde_json::Value::Null => Vec::new(),
        serde_json::Value::Array(arr) => arr.clone(),
        serde_json::Value::Object(map) => map.values().cloned().collect(),
        other => vec![other.clone()],
    }
}

fn deserialize_forgiving_value_list<'de, D>(
    deserializer: D,
) -> Result<Vec<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(val
        .as_ref()
        .map(extract_forgiving_value_list)
        .unwrap_or_default())
}

fn extract_forgiving_tasks(val: &serde_json::Value) -> Vec<TaskRecord> {
    match val {
        serde_json::Value::Null => Vec::new(),
        serde_json::Value::Array(items) => items
            .iter()
            .filter_map(|item| serde_json::from_value::<TaskRecord>(item.clone()).ok())
            .collect(),
        serde_json::Value::Object(map) => {
            if let Ok(single) = serde_json::from_value::<TaskRecord>(val.clone()) {
                return vec![single];
            }
            map.values()
                .filter_map(|item| serde_json::from_value::<TaskRecord>(item.clone()).ok())
                .collect()
        }
        _ => Vec::new(),
    }
}

fn deserialize_forgiving_tasks<'de, D>(deserializer: D) -> Result<Vec<TaskRecord>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(val.as_ref().map(extract_forgiving_tasks).unwrap_or_default())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapTransportOfferWire {
    #[serde(rename = "type")]
    pub transport_type: String,
    #[serde(default)]
    pub dcid: u16,
    pub sdp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instant_connect: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapOfferEnvelope {
    pub session: BootstrapSessionWire,
    pub transport: BootstrapTransportOfferWire,
}

/// High-level parsed bootstrap offer passed to `SkyBridgeAgentBackend::on_session_started`.
#[derive(Debug, Clone, Default)]
pub struct BootstrapSessionOffer {
    pub model: Option<String>,
    pub input: Option<Vec<String>>,
    pub context: String,
    pub reasoning_effort: String,
    pub command_extensions: Option<CommandExtensions>,
    pub symbolic_hotkeys: Option<Vec<String>>,
    pub confirm: Option<bool>,
    pub canvas: Option<bool>,
    pub ink: Option<bool>,
    pub inspect: Option<bool>,
    pub frame_telemetry: Option<bool>,
    pub dot_id: Option<String>,
    pub submission_id: Option<String>,
    pub history: Option<HistorySession>,
    pub state_checkpoint: Option<TaskStateCheckpoint>,
    pub state_snapshot: Option<TaskStateSnapshot>,
    /// `true` for immediate calls, `false` when pre-warming a `WebRTCReservation`.
    pub instant_connect: bool,
}

impl BootstrapSessionOffer {
    pub fn from_wire(session: BootstrapSessionWire, instant_connect: Option<bool>) -> Self {
        let computer_effort = session.computer.as_ref().and_then(|c| {
            c.get("reasoning_effort")
                .and_then(|v| {
                    v.as_str()
                        .or_else(|| v.get("effort").and_then(|e| e.as_str()))
                })
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
                .or_else(|| {
                    c.get("reasoning")
                        .and_then(|r| {
                            r.get("effort")
                                .and_then(|v| v.as_str())
                                .or_else(|| r.as_str())
                        })
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_string)
                })
        });

        let reasoning_effort = if !session.reasoning_effort.trim().is_empty() {
            session.reasoning_effort
        } else if let Some(ce) = computer_effort {
            ce
        } else if let Some(r) = &session.reasoning {
            r.get("effort")
                .and_then(|v| v.as_str())
                .or_else(|| r.as_str())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("medium")
                .to_string()
        } else {
            default_reasoning_effort()
        };

        let command_extensions = session.command_extensions.or_else(|| {
            let comp = session.computer.as_ref()?;
            let timing = comp
                .get("timing")
                .and_then(|t| serde_json::from_value::<TimingExtensions>(t.clone()).ok());
            let keyboard = comp.get("keyboard").cloned();
            let drawing = comp.get("drawing").cloned();
            let previews = comp.get("previews").cloned();
            if timing.is_some() || keyboard.is_some() || drawing.is_some() || previews.is_some() {
                Some(CommandExtensions {
                    timing,
                    keyboard,
                    drawing,
                    previews,
                })
            } else {
                None
            }
        });

        let inspect = session.inspect.or_else(|| {
            session
                .computer
                .as_ref()
                .and_then(|c| c.get("inspect"))
                .and_then(|v| v.as_bool())
        });

        let symbolic_hotkeys = session
            .symbolic_hotkeys
            .map(|keys| {
                keys.into_iter()
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .or_else(|| {
                session
                    .computer
                    .as_ref()
                    .and_then(|c| c.pointer("/keyboard/symbolic_hotkeys"))
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|item| item.as_str().map(|s| s.trim().to_ascii_lowercase()))
                            .filter(|s| !s.is_empty())
                            .collect::<Vec<_>>()
                    })
            });

        Self {
            model: session.model,
            input: session.input,
            context: session.context,
            reasoning_effort,
            command_extensions,
            symbolic_hotkeys,
            confirm: session.confirm,
            canvas: session.canvas,
            ink: session.ink,
            inspect,
            frame_telemetry: session.frame_telemetry,
            dot_id: session.dot_id,
            submission_id: session.submission_id,
            history: session.history,
            state_checkpoint: session.state_checkpoint,
            state_snapshot: session.state_snapshot,
            instant_connect: instant_connect.unwrap_or(false),
        }
    }

    /// Returns the host Mac's enabled symbolic hotkeys (lowercased) when reported by `Skydive.app`
    /// (`None` if the client did not report `symbolic_hotkeys`).
    pub fn enabled_symbolic_hotkeys(&self) -> Option<Vec<String>> {
        self.symbolic_hotkeys.as_ref().map(|keys| {
            keys.iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect()
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct BootstrapAnswerSessionWire {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<HistorySession>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_index: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapAnswerTransportWire {
    #[serde(rename = "type")]
    pub transport_type: String,
    pub sdp: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapAnswerEnvelope {
    pub session: BootstrapAnswerSessionWire,
    pub transport: BootstrapAnswerTransportWire,
}

// ---------------------------------------------------------------------------
// Task State & `memory.update` Schemas
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskSource {
    Typed,
    SpokenSummary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Active,
    Queued,
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskRecord {
    pub id: u64,
    pub title: String,
    pub request: String,
    pub source: TaskSource,
    pub state: TaskState,
    pub hidden: bool,
    pub created: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activated: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deactivated: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_accessed: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_item_id: Option<String>,
}

impl TaskRecord {
    pub fn new_active(
        id: u64,
        title: impl Into<String>,
        request: impl Into<String>,
        source: TaskSource,
        submission_id: Option<String>,
    ) -> Self {
        let now = unix_now_sec();
        Self {
            id,
            title: title.into(),
            request: request.into(),
            source,
            state: TaskState::Active,
            hidden: false,
            created: now,
            changed: Some(now),
            activated: Some(now),
            deactivated: None,
            reason: None,
            submission_id,
            last_accessed: Some(now),
            origin_item_id: None,
        }
    }
}

pub fn unix_now_sec() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskStateFile {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_task_id: Option<u64>,
    pub revision: u64,
    pub ciphertext: String,
    #[serde(default)]
    pub referenced_task_ids: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub referenced_item_ids: Vec<String>,
}

impl TaskStateFile {
    /// Encode a UTF-8 Markdown note into a `TaskStateFile` wire record (`upsert_files`).
    pub fn from_markdown_note(
        id: impl Into<String>,
        owner_task_id: Option<u64>,
        revision: u64,
        markdown: &str,
    ) -> Self {
        use base64::Engine as _;
        let mut raw = b"MD1:".to_vec();
        raw.extend_from_slice(markdown.as_bytes());
        let ciphertext = base64::engine::general_purpose::STANDARD.encode(&raw);
        let referenced_task_ids = owner_task_id.into_iter().collect();
        Self {
            id: id.into(),
            owner_task_id,
            revision: revision.max(1),
            ciphertext,
            referenced_task_ids,
            referenced_item_ids: Vec::new(),
        }
    }

    /// Decode a `TaskStateFile` created via [`Self::from_markdown_note`], returning `None` for
    /// opaque third-party AES-GCM ciphertexts (`AQAA...`).
    pub fn decode_markdown_note(&self) -> Option<String> {
        use base64::Engine as _;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(self.ciphertext.as_bytes())
            .ok()?;
        let payload = bytes.strip_prefix(b"MD1:")?;
        String::from_utf8(payload.to_vec()).ok()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskStateMutation {
    pub update_id: String,
    pub base_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_event_id: Option<String>,
    pub next_task_id: u64,
    pub upsert_tasks: Vec<TaskRecord>,
    pub delete_task_ids: Vec<u64>,
    pub upsert_files: Vec<serde_json::Value>,
    pub delete_file_ids: Vec<String>,
    pub upsert_items: Vec<serde_json::Value>,
    pub delete_item_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TaskStateMutationChunk {
    pub update_id: String,
    pub chunk_index: usize,
    pub chunk_count: usize,
    pub data: String,
}

// ---------------------------------------------------------------------------
// 33 `Command.Kind` Payloads & 4-Phase `CommandUpdate`
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Point {
    pub x: i32,
    pub y: i32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CoordinateAxis {
    Absolute(i32),
    Relative(i32),
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct DrawStyle {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stroke: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill: Option<String>,
    #[serde(
        rename = "color",
        alias = "text_color",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub text_color: Option<String>,
    #[serde(
        rename = "width",
        alias = "line_width",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub line_width: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_style: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub font_size: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CommandPreview {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<Point>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<DrawStyle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<f64>,
}

/// All 33 `Command.Kind` JSON wire structures.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type")]
pub enum CommandPayload {
    #[serde(rename = "computer.move", alias = "move")]
    Move {
        x: CoordinateAxis,
        y: CoordinateAxis,
    },
    #[serde(rename = "computer.click", alias = "click")]
    Click { button: String },
    #[serde(rename = "computer.drag", alias = "drag")]
    Drag { button: String },
    #[serde(rename = "computer.scroll", alias = "scroll")]
    Scroll { dy: i32, dx: i32 },
    #[serde(rename = "computer.angle", alias = "angle")]
    Angle { degrees: f64 },
    #[serde(rename = "computer.press", alias = "press")]
    Press {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        character: Option<String>,
    },
    #[serde(rename = "computer.hold", alias = "hold")]
    Hold {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        character: Option<String>,
    },
    #[serde(rename = "computer.release", alias = "release")]
    Release {},
    #[serde(rename = "computer.hotkey", alias = "hotkey")]
    Hotkey { name: String },
    #[serde(rename = "computer.text", alias = "text")]
    Text { text: String },
    #[serde(rename = "computer.sleep", alias = "sleep")]
    Sleep { ms: f64 },
    #[serde(rename = "computer.wait", alias = "wait")]
    Wait { timestamp: f64 },
    #[serde(rename = "computer.stop", alias = "stop")]
    Stop {},
    #[serde(rename = "computer.hangup", alias = "hangup")]
    Hangup {},
    #[serde(rename = "computer.inspect", alias = "inspect")]
    Inspect {},
    #[serde(rename = "computer.confirm", alias = "confirm")]
    Confirm {
        at: Point,
        ms: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        action: Option<String>,
    },
    #[serde(rename = "computer.confirm.cancel", alias = "confirm.cancel")]
    ConfirmCancel {},
    #[serde(rename = "computer.box", alias = "box")]
    Box {
        from: Point,
        to: Point,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.fill", alias = "fill")]
    Fill {
        from: Point,
        to: Point,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.rect", alias = "rect")]
    Rect {
        from: Point,
        to: Point,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        radius: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.platter", alias = "platter")]
    Platter {
        from: Point,
        to: Point,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        radius: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.circle", alias = "circle")]
    Circle {
        center: Point,
        radius: i32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.arc", alias = "arc")]
    Arc {
        center: Point,
        radius: i32,
        start_degrees: i32,
        end_degrees: i32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.line", alias = "line")]
    Line {
        from: Point,
        to: Point,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.polyline", alias = "polyline")]
    Polyline {
        points: Vec<Point>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.label", alias = "label")]
    Label {
        at: Point,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        style: Option<DrawStyle>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drawing_id: Option<String>,
    },
    #[serde(rename = "computer.annotations.clear", alias = "annotations.clear")]
    AnnotationsClear {},
    #[serde(rename = "computer.canvas", alias = "canvas")]
    Canvas {
        canvas_id: String,
        action: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<Point>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<Point>,
    },
    #[serde(rename = "computer.canvas.list", alias = "canvas.list")]
    CanvasList {},
    #[serde(rename = "computer.ink", alias = "ink")]
    Ink {
        tool: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gesture: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        color: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        speed: Option<f64>,
        #[serde(default)]
        points: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
    },
    #[serde(rename = "computer.task.activate", alias = "task.activate")]
    TaskActivate { task_id: u64 },
    #[serde(rename = "computer.task.dismiss", alias = "task.dismiss")]
    TaskDismiss { task_id: u64 },
    #[serde(rename = "computer.task.finish", alias = "task.finish")]
    TaskFinish { task_id: u64 },
}

impl CommandPayload {
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Move { .. } => "computer.move",
            Self::Click { .. } => "computer.click",
            Self::Drag { .. } => "computer.drag",
            Self::Scroll { .. } => "computer.scroll",
            Self::Angle { .. } => "computer.angle",
            Self::Press { .. } => "computer.press",
            Self::Hold { .. } => "computer.hold",
            Self::Release { .. } => "computer.release",
            Self::Hotkey { .. } => "computer.hotkey",
            Self::Text { .. } => "computer.text",
            Self::Sleep { .. } => "computer.sleep",
            Self::Wait { .. } => "computer.wait",
            Self::Stop { .. } => "computer.stop",
            Self::Hangup { .. } => "computer.hangup",
            Self::Inspect { .. } => "computer.inspect",
            Self::Confirm { .. } => "computer.confirm",
            Self::ConfirmCancel { .. } => "computer.confirm.cancel",
            Self::Box { .. } => "computer.box",
            Self::Fill { .. } => "computer.fill",
            Self::Rect { .. } => "computer.rect",
            Self::Platter { .. } => "computer.platter",
            Self::Circle { .. } => "computer.circle",
            Self::Arc { .. } => "computer.arc",
            Self::Line { .. } => "computer.line",
            Self::Polyline { .. } => "computer.polyline",
            Self::Label { .. } => "computer.label",
            Self::AnnotationsClear { .. } => "computer.annotations.clear",
            Self::Canvas { .. } => "computer.canvas",
            Self::CanvasList { .. } => "computer.canvas.list",
            Self::Ink { .. } => "computer.ink",
            Self::TaskActivate { .. } => "computer.task.activate",
            Self::TaskDismiss { .. } => "computer.task.dismiss",
            Self::TaskFinish { .. } => "computer.task.finish",
        }
    }
}

/// 4-phase command update inside `computer.commands` (`begin`, `delta`, `ready`, `cancelled`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CommandUpdate {
    Begin {
        command_id: String,
        command_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_video_capture_ntp_ms: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preview: Option<CommandPreview>,
    },
    Delta {
        command_id: String,
        field: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        append: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        points: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_video_capture_ntp_ms: Option<i64>,
    },
    Ready {
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_video_capture_ntp_ms: Option<i64>,
        command: CommandPayload,
    },
    Cancelled {
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_video_capture_ntp_ms: Option<i64>,
    },
}

impl CommandUpdate {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Ready { .. } | Self::Cancelled { .. })
    }

    pub fn command_id(&self) -> &str {
        match self {
            Self::Begin { command_id, .. }
            | Self::Delta { command_id, .. }
            | Self::Ready { command_id, .. }
            | Self::Cancelled { command_id, .. } => command_id,
        }
    }
}

// ---------------------------------------------------------------------------
// Bidirectional DataChannel `skydive_v1_event` Wire Envelopes
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CommandResultItem {
    pub command_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, alias = "timestamp_seconds")]
    pub timestamp: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<serde_json::Value>,
}

impl CommandResultItem {
    /// A missing status is a legacy acknowledgement only without an error code.
    pub fn confirms_execution(&self) -> bool {
        self.code.is_none() && matches!(self.status.as_str(), "" | "ok" | "completed" | "succeeded")
    }

    /// Unknown statuses cannot establish whether an action took effect.
    pub fn has_uncertain_effects(&self) -> bool {
        if self.code.as_deref() == Some("stale_context") {
            return false;
        }
        match self.status.as_str() {
            "skipped" | "failed" => false,
            "" => self.code.is_some(),
            "succeeded" | "completed" | "ok" | "interrupted" => {
                self.code.as_deref() == Some("cancelled")
            }
            _ => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CommandBatchOutcome {
    pub event_id: String,
    pub batch_seq: u64,
    pub results: Vec<CommandResultItem>,
    pub held_modifiers: Vec<String>,
}

/// All Client -> Server JSON events on `"skydive-events"` (`dcid = 0`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type")]
pub enum ClientWireEvent {
    #[serde(rename = "input.text.append")]
    InputTextAppend {
        event_id: String,
        text: String,
        #[serde(default = "default_typed_source")]
        source: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        submission_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state_revision: Option<u64>,
    },
    #[serde(rename = "computer.command.results")]
    ComputerCommandResults {
        #[serde(default)]
        event_id: String,
        #[serde(default)]
        batch_seq: u64,
        #[serde(default)]
        results: Vec<CommandResultItem>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        held_modifiers: Vec<String>,
    },
    #[serde(rename = "computer.input.nack")]
    ComputerInputNack {
        #[serde(default)]
        event_id: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        held_modifiers: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nack: Option<String>,
    },
    #[serde(rename = "computer.inspect.started")]
    ComputerInspectStarted {
        #[serde(default)]
        event_id: Option<String>,
    },
    #[serde(rename = "audio_clear")]
    AudioClear {},
    #[serde(rename = "tool.result.submit")]
    ToolResultSubmit {
        event_id: String,
        call_id: String,
        #[serde(default)]
        output: serde_json::Value,
    },
    #[serde(rename = "telemetry.report")]
    TelemetryReport {
        #[serde(default)]
        event_id: String,
        #[serde(default, deserialize_with = "deserialize_forgiving_value_list")]
        records: Vec<serde_json::Value>,
    },
    #[serde(rename = "memory.updated")]
    MemoryUpdated {
        #[serde(default)]
        event_id: String,
        #[serde(default)]
        update_id: String,
        #[serde(default)]
        revision: u64,
        #[serde(default)]
        outcome: String,
    },
    #[serde(rename = "memory.history.page")]
    MemoryHistoryPage {
        id: String,
        origin_revision: u64,
        page_index: u64,
        chunk_index: usize,
        chunk_count: usize,
        data: String,
    },
    #[serde(rename = "memory.attachment.chunk")]
    MemoryAttachmentChunk {
        update_id: String,
        file_id: String,
        chunk_index: usize,
        chunk_count: usize,
        data: String,
    },
    #[serde(rename = "memory.attachment.unavailable")]
    MemoryAttachmentUnavailable {
        update_id: String,
        file_id: String,
    },
    #[serde(rename = "client.error", alias = "error")]
    Error {
        event_id: String,
        observed_at_ntp_ms: i64,
        code: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    #[serde(rename = "session.close")]
    SessionClose {
        #[serde(default)]
        event_id: String,
    },
    #[serde(other)]
    Unknown,
}

fn default_typed_source() -> String {
    "typed".to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionCloseReason {
    ClientClosed,
    Expired,
    ProtocolError,
    ServerClosed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FrameTelemetryMetrics {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub service: BTreeMap<String, f64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub engine: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrameTokenTotals {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ServerErrorBody {
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub error_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_event_id: Option<String>,
}

/// All 16 Server -> Client wire `"type"` events (`17` Swift enum cases including `memory.update` update/chunk).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type")]
pub enum ServerWireEvent {
    #[serde(rename = "session.created")]
    SessionCreated {
        session: BootstrapAnswerSessionWire,
    },
    #[serde(rename = "input.accepted")]
    InputAccepted {
        delivery: String,
        client_event_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        submission_id: Option<String>,
    },
    #[serde(rename = "computer.commands")]
    ComputerCommands {
        batch_seq: u64,
        updates: Vec<CommandUpdate>,
    },
    #[serde(rename = "computer.label.updated")]
    ComputerLabelUpdated {
        label_id: String,
        title: Option<String>,
    },
    #[serde(rename = "computer.safety.started")]
    ComputerSafetyStarted { check_id: String },
    #[serde(rename = "computer.safety.finished")]
    ComputerSafetyFinished {
        check_id: String,
        outcome: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        explanation: Option<String>,
    },
    #[serde(rename = "computer.inspect.started")]
    ComputerInspectStarted { input_video_capture_ntp_ms: i64 },
    #[serde(rename = "tool.call")]
    ToolCall {
        call_id: String,
        name: String,
        arguments: String,
    },
    #[serde(rename = "memory.update")]
    MemoryUpdate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        update: Option<TaskStateMutation>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chunk: Option<TaskStateMutationChunk>,
    },
    #[serde(rename = "memory.history.request")]
    MemoryHistoryRequest { id: String, page_index: u64 },
    #[serde(rename = "memory.attachment.request")]
    MemoryAttachmentRequest { update_id: String, file_id: String },
    #[serde(rename = "memory.attachment.chunk")]
    MemoryAttachmentChunk {
        update_id: String,
        file_id: String,
        chunk_index: usize,
        chunk_count: usize,
        data: String,
    },
    #[serde(rename = "memory.attachment.unavailable")]
    MemoryAttachmentUnavailable { update_id: String, file_id: String },
    #[serde(rename = "telemetry.frame")]
    TelemetryFrame {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
        frame_id: u64,
        input_video_capture_ntp_ms: i64,
        metrics: FrameTelemetryMetrics,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        frame_token_totals: Option<FrameTokenTotals>,
    },
    #[serde(rename = "session.closed")]
    SessionClosed {
        reason: SessionCloseReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        frame_token_totals: Option<FrameTokenTotals>,
    },
    #[serde(rename = "client.error", alias = "error")]
    Error { error: ServerErrorBody },
}

/// Event names that may be written to or shown from channel metadata, for `"client_to_server"` or
/// `"server_to_client"`. Any other direction returns `None`. Report a name not listed as `unknown`.
pub fn known_event_names(direction: &str) -> Option<&'static [&'static str]> {
    match direction {
        "client_to_server" => Some(&[
            "input.text.append",
            "computer.command.results",
            "computer.input.nack",
            "computer.inspect.started",
            "audio_clear",
            "tool.result.submit",
            "telemetry.report",
            "memory.updated",
            "memory.history.page",
            "memory.attachment.chunk",
            "memory.attachment.unavailable",
            "client.error",
            "session.close",
        ]),
        "server_to_client" => Some(&[
            "session.created",
            "input.accepted",
            "computer.commands",
            "computer.label.updated",
            "computer.safety.started",
            "computer.safety.finished",
            "computer.inspect.started",
            "tool.call",
            "memory.update",
            "memory.history.request",
            "memory.attachment.request",
            "memory.attachment.chunk",
            "memory.attachment.unavailable",
            "telemetry.frame",
            "session.closed",
            "client.error",
        ]),
        _ => None,
    }
}

/// Decoded high-level session event delivered to `SkyBridgeSessionHandler::on_event`.
#[derive(Debug, Clone)]
pub enum ClientEvent {
    /// DataChannel id=0 ("skydive-events") opened and `session.created` has been sent.
    SessionReady,
    /// Typed user prompt (`input.text.append`). Note: `input.accepted` (`delivery = "inference_transport"`)
    /// is sent automatically by `sky-bridge-protocol` before dispatching `TextPrompt`.
    TextPrompt {
        event_id: String,
        text: String,
        source: String,
        submission_id: Option<String>,
        state_revision: Option<u64>,
    },
    /// 20 ms (`320` samples = `640` bytes) of `16,000 Hz` mono `i16` PCM resampled from 48 kHz stereo Opus.
    AudioPcm16kMono { samples: Vec<i16> },
    /// Newly decoded H.264 video frame with `STIME\x03` `capture_ntp_ms` & `SVIEW\x01` cursor.
    VideoFrame(Arc<DecodedVideoFrame>),
    /// Terminal command batch execution results (`computer.command.results`).
    CommandResults {
        event_id: String,
        batch_seq: u64,
        results: Vec<CommandResultItem>,
        held_modifiers: Vec<String>,
    },
    /// User physical interruption / takeover (`computer.input.nack`).
    InputNack {
        event_id: String,
        held_modifiers: Vec<String>,
    },
    /// Client audio-clear interruption signal (`audio_clear`).
    AudioClear,
    /// Client response to a declared tool call (`tool.result.submit`).
    ToolResult {
        event_id: String,
        call_id: String,
        output: serde_json::Value,
    },
    /// Client telemetry batch (`telemetry.report`).
    TelemetryReport {
        event_id: String,
        records: Vec<serde_json::Value>,
    },
    /// Client acknowledged a `memory.update` state mutation (`memory.updated`).
    MemoryUpdated {
        event_id: String,
        update_id: String,
        revision: u64,
        outcome: String,
    },
    /// Client rejected a server DataChannel event (`error`).
    PeerError {
        event_id: String,
        observed_at_ntp_ms: i64,
        code: String,
        command_id: Option<String>,
        message: Option<String>,
    },
}
