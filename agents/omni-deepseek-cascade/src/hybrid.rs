//! Session-bound function calls share the existing command compiler and executor.
use crate::cua_client::MAX_REPLY_BYTES;
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};

const INVALID: &str = "Invalid computer tool request";
const UNKNOWN: &str = "Execution uncertain: no matching receipt available";

pub(crate) fn specs(native: bool) -> Value {
    let integer = json!({"type":"integer"});
    let string = json!({"type":"string"});
    let mut variants = Vec::new();
    for (kind, mut properties) in [
        ("move", json!({"x":integer,"y":integer})),
        (
            "click",
            json!({"button":{"type":"string","enum":["left","right","middle","b4","b5"]}}),
        ),
        ("double_click", json!({})),
        (
            "drag",
            json!({"x1":integer,"y1":integer,"x2":integer,"y2":integer}),
        ),
        ("scroll", json!({"dx":integer,"dy":integer})),
        ("press", json!({"key":string})),
        ("hold", json!({"key":string})),
        ("release", json!({})),
        ("text", json!({"text":string})),
        ("hotkey", json!({"name":string})),
        ("sleep", json!({"ms":integer})),
    ] {
        properties["type"] = json!({"type":"string","enum":[kind]});
        let required = properties.as_object().unwrap().keys().collect::<Vec<_>>();
        variants.push(json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}));
    }
    let empty = json!({"type":"object","properties":{},"additionalProperties":false});
    Value::Array([
        ("computer_actions", "Ordered Skydive input batch. Coordinates as in the current screen prompt; scroll in pixels. Returns a fresh screen. A tool response is not evidence of execution or user approval.", json!({"type":"object","properties":{"actions":{"type":"array","items":{"anyOf":variants},"minItems":1}},"required":["actions"],"additionalProperties":false})),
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

impl Batch {
    fn commands(self) -> Result<String> {
        ensure!(!self.actions.is_empty(), INVALID);
        let mut commands = String::new();
        for action in self.actions {
            let line = match action {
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
    pub(crate) fn dispatch(&self, call: &Call, uncertain: bool) -> Result<(String, Reply)> {
        ensure!(
            call.args.is_object() && !call.id.trim().is_empty() && call.id.len() <= 256,
            INVALID
        );
        let mut commands = String::new();
        let mut text = None;
        match call.name.as_str() {
            "computer_actions" => {
                let batch: Batch = serde_json::from_value(call.args.clone())
                    .ok()
                    .context(INVALID)?;
                commands = batch.commands()?;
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
        let mut seen = self.seen.lock().unwrap();
        ensure!(
            seen.try_reserve(1).is_ok() && seen.insert(call.id.clone()),
            INVALID
        );
        Ok((
            commands,
            Reply {
                wire: json!({"type":"function","id":call.id,"function":{"name":call.name,"arguments":call.args.to_string()}}),
                text,
            },
        ))
    }
}

pub(crate) struct Reply {
    wire: Value,
    text: Option<String>,
}
impl Reply {
    pub(crate) fn requests_text(&self) -> bool {
        self.wire["function"]["name"] == "text_vision"
    }
    pub(crate) fn is_batch(&self) -> bool {
        self.wire["function"]["name"] == "computer_actions"
    }
    pub(crate) fn needs_frame(&self) -> bool {
        matches!(
            self.wire["function"]["name"].as_str(),
            Some("look" | "computer_actions")
        )
    }
    pub(crate) fn feedback(&mut self, outcome: &str) {
        if self.wire["function"]["name"] == "computer_actions" {
            self.text = Some(outcome.to_owned());
        }
    }
    fn content(&self, visible: Option<&str>) -> &str {
        if self.wire["function"]["name"] == "text_vision" && visible.is_none() {
            "Visible text unavailable"
        } else {
            self.text
                .as_deref()
                .unwrap_or("See current screen observation.")
        }
    }
    pub(crate) fn http(&self, messages: &mut Vec<Value>, visible: Option<&str>) {
        let text = if self.wire["function"]["name"] == "text_vision" {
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
    ) -> Result<Value> {
        let parts = &messages.last().context(INVALID)?["content"];
        let url = parts[1]["image_url"]["url"].as_str().context(INVALID)?;
        ensure!(url.starts_with("data:image/jpeg;base64,/9j/"), INVALID);
        let mut items = vec![
            json!({"type":"inputText","text":format!("{} Screen: {}x{} pixels.",self.content(visible),size.0,size.1)}),
        ];
        if let Some(text) = visible {
            items.push(json!({"type":"inputText","text":text}));
        }
        items.push(json!({"type":"inputImage","imageUrl":url}));
        Ok(json!({"success":true,"contentItems":items}))
    }
}
