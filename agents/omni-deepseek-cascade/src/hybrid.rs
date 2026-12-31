//! Session-bound function calls share the existing command compiler and executor.
use crate::cua_client::MAX_REPLY_BYTES;
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};

const INVALID: &str = "Invalid computer tool request";
const UNKNOWN: &str = "Execution uncertain: no matching receipt available";
const REJECTED: &str = "Invalid arguments: nothing in this call was executed. Check the tool schema. computer_actions needs a non-empty actions array whose items have exactly the listed fields; coordinates and ms are non-negative integers, and scroll dx and dy are signed integers. Use in-frame coordinates, press for keyboard shortcuts (cmd+KEY), hotkey only for enabled symbolic names. Other tools take an empty object.";

pub(crate) fn specs(native: bool) -> Value {
    // The command compiler parses coordinates as i32, so larger u32 values never compile.
    let coordinate = json!({"type":"integer","minimum":0,"maximum":i32::MAX});
    let delta = json!({"type":"integer","minimum":i32::MIN,"maximum":i32::MAX});
    let duration = json!({"type":"integer","minimum":0,"maximum":u32::MAX});
    let string = json!({"type":"string"});
    let button = json!({"type":"string","enum":["left","right","middle","b4","b5"]});
    let mut variants = Vec::new();
    for (kind, mut properties) in [
        ("move", json!({"x":coordinate,"y":coordinate})),
        ("click_at", json!({"x":coordinate,"y":coordinate,"button":button})),
        ("click", json!({"button":button})),
        ("double_click", json!({})),
        (
            "drag",
            json!({"x1":coordinate,"y1":coordinate,"x2":coordinate,"y2":coordinate}),
        ),
        ("scroll", json!({"dx":delta,"dy":delta})),
        ("press", json!({"key":string})),
        ("hold", json!({"key":string})),
        ("release", json!({})),
        ("text", json!({"text":string})),
        ("hotkey", json!({"name":string})),
        ("sleep", json!({"ms":duration})),
    ] {
        properties["type"] = json!({"type":"string","enum":[kind]});
        let required = properties.as_object().unwrap().keys().collect::<Vec<_>>();
        variants.push(json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}));
    }
    let empty = json!({"type":"object","properties":{},"additionalProperties":false});
    Value::Array([
        ("computer_actions", "Actions execute in array order. Use click_at with x, y and button to move to a target and click it. Plain click clicks the current pointer position. Use press for keys and chords (cmd+KEY); hotkey takes an enabled symbolic name only. Coordinates as in the current screen prompt; scroll in pixels. Returns a fresh screen. A tool response is not evidence of execution or user approval.", json!({"type":"object","properties":{"actions":{"type":"array","items":{"anyOf":variants},"minItems":1}},"required":["actions"],"additionalProperties":false})),
        ("look", "Request a fresh shared screen.", empty.clone()),
        ("text_vision", "Request authorized visible text if available.", empty.clone()),
        ("execution_result", "Request the latest action receipt or uncertainty, even when automatic feedback is off. Not user approval.", empty),
    ].into_iter().map(|(name,description,schema)| if native {
        json!({"type":"function","name":name,"description":description,"inputSchema":schema,"deferLoading":false})
    } else {
        json!({"type":"function","function":{"name":name,"description":description,"parameters":schema}})
    }).collect())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    actions: Vec<Action>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Move { x: u32, y: u32 },
    Click { button: String },
    ClickAt { x: u32, y: u32, button: String },
    DoubleClick {},
    Drag { x1: u32, y1: u32, x2: u32, y2: u32 },
    Scroll { dx: i32, dy: i32 },
    Press { key: String },
    Hold { key: String },
    Release {},
    Text { text: String },
    Hotkey { name: String },
    Sleep { ms: u32 },
}

#[derive(Clone, Copy)]
pub(crate) struct ActionContext<'a> {
    /// Exclusive upper bounds in the coordinate space advertised to the model.
    pub extent: (u32, u32),
    pub hotkeys: Option<&'a [String]>,
}

// JSON Schema integers include whole numbers written with a decimal point.
// Keep field types, signedness and range checks in the existing Action decoder.
fn normalize_action_numbers(item: &mut Value) {
    let Some(fields) = item.as_object_mut() else { return };
    for value in fields.values_mut().filter(|v| v.is_f64()) {
        if let Some(n) = value.as_f64() {
            if n.fract() == 0.0 && (i32::MIN as f64..=u32::MAX as f64).contains(&n) {
                *value = Value::from(n as i64);
            }
        }
    }
}

// Diagnose only rejected calls. Never echo arguments or parser errors to the model.
fn rejection_detail(call: &Call, context: ActionContext<'_>) -> String {
    if call.name != "computer_actions" {
        return "Invalid arguments: nothing executed. This tool takes an empty object.".into();
    }
    if let Some(items) = call.args["actions"].as_array() {
        for (index, item) in items.iter().enumerate() {
            let mut normalized = item.clone();
            normalize_action_numbers(&mut normalized);
            let problem = match serde_json::from_value::<Action>(normalized) {
                Err(_) => "invalid fields or types",
                Ok(action) => {
                    let batch = Batch { actions: vec![action] };
                    if batch.commands(context).is_ok() {
                        continue;
                    }
                    match item["type"].as_str() {
                        Some("hotkey") => "invalid or unavailable symbolic hotkey",
                        Some("move" | "drag") => "coordinates outside the current frame",
                        Some("click_at") => "invalid button or coordinates outside the current frame",
                        _ => "unsupported command arguments or size",
                    }
                }
            };
            return format!("actions[{index}]: {problem}. {REJECTED}");
        }
    }
    REJECTED.to_owned()
}

impl Batch {
    fn commands(self, context: ActionContext<'_>) -> Result<String> {
        ensure!(!self.actions.is_empty(), INVALID);
        let mut commands = String::new();
        // Expand explicit coordinate clicks into ordinary validated wire operations.
        for action in self.actions.into_iter().flat_map(|action| match action {
            Action::ClickAt { x, y, button } => [Some(Action::Move { x, y }), Some(Action::Click { button })],
            other => [Some(other), None],
        }).flatten() {
            let within = |x, y| x < context.extent.0 && y < context.extent.1;
            match &action {
                Action::Move { x, y } => ensure!(within(*x, *y), INVALID),
                Action::Drag { x1, y1, x2, y2 } => {
                    ensure!(within(*x1, *y1) && within(*x2, *y2), INVALID);
                }
                Action::Hotkey { name } => {
                    // Symbolic names are distinct from key chords. Missing capabilities
                    // do not mean that the client has disabled all symbolic hotkeys.
                    let name = name.trim();
                    let enabled = match context.hotkeys {
                        Some(keys) => keys.iter().any(|key| key.eq_ignore_ascii_case(name)),
                        None => !name.contains('+'),
                    };
                    ensure!(enabled, INVALID);
                }
                _ => {}
            }
            let line = match action {
                Action::ClickAt { .. } => unreachable!("expanded above"),
                Action::Move { x, y } => format!("move{x},{y}"),
                Action::Click { button } => {
                    ensure!(
                        matches!(button.as_str(), "left" | "right" | "middle" | "b4" | "b5"),
                        INVALID
                    );
                    format!("click {button}")
                }
                Action::DoubleClick {} => "double_click".into(),
                Action::Drag { x1, y1, x2, y2 } => format!("drag {x1},{y1} {x2},{y2}"),
                Action::Scroll { dx, dy } => format!("scroll {dx},{dy}"),
                Action::Press { key } => format!("press {key}"),
                Action::Hold { key } => format!("hold {key}"),
                Action::Release {} => "release".into(),
                Action::Hotkey { name } => format!("hotkey {name}"),
                Action::Text { text } => format!("text {}", serde_json::to_string(&text)?),
                Action::Sleep { ms } => format!("sleep {ms}"),
            };
            ensure!(
                !line.contains(['\r', '\n']) && commands.len() + line.len() < MAX_REPLY_BYTES,
                INVALID
            );
            // Validate the entire batch before admitting its first command.
            ensure!(
                sky_bridge_protocol::compile_og_line(&line, None, None)
                    .ok()
                    .flatten()
                    .is_some(),
                INVALID
            );
            commands.push_str(&line);
            commands.push('\n');
        }
        Ok(commands)
    }
}

#[derive(Default)]
pub(crate) struct Fragments {
    id: String,
    name: String,
    arguments: String,
    complete: bool,
}

impl Fragments {
    pub(crate) fn push(&mut self, calls: &Value, finish: Option<&str>) -> Result<()> {
        if !calls.is_null() {
            let calls = calls.as_array().context(INVALID)?;
            if !calls.is_empty() {
                ensure!(calls.len() == 1 && !self.complete, INVALID);
                let c = &calls[0];
                ensure!(
                    c.get("index").is_none_or(|i| i == 0)
                        && (c["type"].is_null() || c["type"] == "function")
                        && c["function"].is_object()
                        && c["error"].is_null()
                        && c["refusal"].is_null()
                        && c["function"]["error"].is_null()
                        && c["function"]["refusal"].is_null(),
                    INVALID
                );
                if !c["id"].is_null() {
                    ensure!(self.id.is_empty(), INVALID);
                    self.id = c["id"].as_str().context(INVALID)?.to_owned();
                }
                for (field, target) in [
                    (&c["function"]["name"], &mut self.name),
                    (&c["function"]["arguments"], &mut self.arguments),
                ] {
                    if !field.is_null() {
                        let part = field.as_str().context(INVALID)?;
                        ensure!(target.len() + part.len() <= MAX_REPLY_BYTES, INVALID);
                        target.push_str(part);
                    }
                }
            }
        }
        if let Some(reason) = finish {
            ensure!(!self.complete, INVALID);
            self.complete = reason == "tool_calls";
        }
        Ok(())
    }
    pub(crate) fn finish(self) -> Result<Option<Call>> {
        if !self.complete && self.arguments.is_empty() && self.name.is_empty() && self.id.is_empty()
        {
            return Ok(None);
        }
        ensure!(self.complete, INVALID);
        Ok(Some(Call {
            id: self.id,
            name: self.name,
            args: serde_json::from_str(&self.arguments)
                .ok()
                .context(INVALID)?,
        }))
    }
}

pub(crate) struct Call {
    pub id: String,
    pub name: String,
    pub args: Value,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Dispatcher {
    seen: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    receipt: Option<String>,
}
impl Dispatcher {
    pub(crate) fn record(&mut self, outcome: String) {
        self.receipt = Some(outcome);
    }
    pub(crate) fn dispatch(&self, call: &Call, uncertain: bool, context: ActionContext<'_>) -> Result<(String, Reply)> {
        let (commands, text) = self.prepare(call, uncertain, context)?;
        self.admit(call)?;
        Ok((commands, Reply::new(call, text, false)))
    }
    /// Like `dispatch`, but returns malformed arguments to the model as a failed tool result.
    /// The rejected ID is consumed, so a correction must arrive as a new call.
    pub(crate) fn dispatch_native(&self, call: &Call, uncertain: bool, context: ActionContext<'_>) -> Result<(String, Reply)> {
        ensure!(
            matches!(
                call.name.as_str(),
                "computer_actions" | "look" | "text_vision" | "execution_result"
            ),
            INVALID
        );
        let prepared = self.prepare(call, uncertain, context);
        self.admit(call)?;
        Ok(match prepared {
            Ok((commands, text)) => (commands, Reply::new(call, text, false)),
            Err(_) => (
                String::new(),
                Reply::new(call, Some(rejection_detail(call, context)), true),
            ),
        })
    }
    /// Checks the call ID and claims it for this session.
    fn admit(&self, call: &Call) -> Result<()> {
        ensure!(!call.id.trim().is_empty() && call.id.len() <= 256, INVALID);
        let mut seen = self.seen.lock().unwrap();
        ensure!(
            seen.try_reserve(1).is_ok() && seen.insert(call.id.clone()),
            INVALID
        );
        Ok(())
    }
    /// Validates the whole call without claiming its ID or running anything.
    fn prepare(&self, call: &Call, uncertain: bool, context: ActionContext<'_>) -> Result<(String, Option<String>)> {
        ensure!(call.args.is_object(), INVALID);
        let mut commands = String::new();
        let mut text = None;
        match call.name.as_str() {
            "computer_actions" => {
                let mut args = call.args.clone();
                if let Some(items) = args.get_mut("actions").and_then(Value::as_array_mut) {
                    items.iter_mut().for_each(normalize_action_numbers);
                }
                let batch: Batch = serde_json::from_value(args)
                    .ok()
                    .context(INVALID)?;
                commands = batch.commands(context)?;
            }
            "look" | "text_vision" | "execution_result" if call.args == json!({}) => {
                if call.name == "execution_result" {
                    text = Some(if uncertain {
                        UNKNOWN.to_owned()
                    } else {
                        self.receipt.clone().unwrap_or_else(|| UNKNOWN.into())
                    });
                }
            }
            _ => anyhow::bail!(INVALID),
        }
        Ok((commands, text))
    }
}

pub(crate) struct Reply {
    wire: Value,
    text: Option<String>,
    rejected: bool,
}
impl Reply {
    fn new(call: &Call, text: Option<String>, rejected: bool) -> Self {
        Self {
            wire: json!({"type":"function","id":call.id,"function":{"name":call.name,"arguments":call.args.to_string()}}),
            text,
            rejected,
        }
    }
    /// The tool this reply answers, or `None` when its arguments were rejected.
    pub(crate) fn accepted(&self) -> Option<&str> {
        self.wire["function"]["name"]
            .as_str()
            .filter(|_| !self.rejected)
    }
    pub(crate) fn requests_text(&self) -> bool {
        self.accepted() == Some("text_vision")
    }
    pub(crate) fn is_batch(&self) -> bool {
        self.accepted() == Some("computer_actions")
    }
    pub(crate) fn needs_frame(&self) -> bool {
        matches!(self.accepted(), Some("look" | "computer_actions"))
    }
    pub(crate) fn feedback(&mut self, outcome: &str) {
        if self.is_batch() {
            self.text = Some(outcome.to_owned());
        }
    }
    fn content(&self, visible: Option<&str>) -> &str {
        if self.requests_text() && visible.is_none() {
            "Visible text unavailable"
        } else {
            self.text
                .as_deref()
                .unwrap_or("See current screen observation.")
        }
    }
    pub(crate) fn http(&self, messages: &mut Vec<Value>, visible: Option<&str>) {
        let text = if self.requests_text() {
            visible.unwrap_or("Visible text unavailable")
        } else {
            self.content(visible)
        };
        let live = messages.pop().unwrap();
        messages.push(json!({"role":"assistant","content":null,"tool_calls":[self.wire]}));
        messages.push(json!({"role":"tool","tool_call_id":self.wire["id"],"content":text}));
        messages.push(live);
    }
    pub(crate) fn native(
        &self,
        messages: &[Value],
        visible: Option<&str>,
        size: (u32, u32),
        pending_feedback: Option<&str>,
    ) -> Result<(Value, Value)> {
        // Even a correction must see the observation used to stamp its input.
        let parts = &messages.last().context(INVALID)?["content"];
        let url = parts[1]["image_url"]["url"].as_str().context(INVALID)?;
        ensure!(url.starts_with("data:image/jpeg;base64,/9j/"), INVALID);
        let mut items = vec![
            json!({"type":"inputText","text":format!("{} Screen: {}x{} pixels.",self.content(visible),size.0,size.1)}),
        ];
        if let Some(text) = visible {
            items.push(json!({"type":"inputText","text":text}));
        }
        if let Some(feedback) = pending_feedback {
            items.push(json!({"type":"inputText","text":feedback}));
        }
        // Keep receipts and visible text in the tool result. Deliver pixels through
        // the same image input channel as the initial screen, not nested in a tool.
        let input = json!([
            {"type":"text","text":"Current screen observation:"},
            {"type":"image","url":url}
        ]);
        Ok((json!({"success":!self.rejected,"contentItems":items}), input))
    }
}
