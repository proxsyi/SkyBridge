//! Translates chat `messages` into one Realtime `response.create` event.
//!
//! Errors are fixed text. They never hold message content, because callers may log them.

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};

const JPEG_DATA_URL: &str = "data:image/jpeg;base64,";

/// Build a self-contained request. It neither reads nor extends the socket's shared
/// conversation, so turns on one socket cannot see each other. `tag` correlates its events.
pub(crate) fn request(messages: Vec<Value>, tag: &str) -> Result<Value> {
    let mut instructions = Vec::new();
    let mut input = Vec::with_capacity(messages.len());

    for mut message in messages {
        let content = message
            .get_mut("content")
            .map(Value::take)
            .context("realtime message has no content")?;
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .context("realtime message has no role")?;
        match role {
            "system" => instructions.push(plain_text(content)?),
            "user" => {
                // `json!` copies interpolated values, so the content is moved in afterwards.
                let mut item = json!({ "type": "message", "role": "user", "content": null });
                item["content"] = Value::Array(user_content(content)?);
                input.push(item);
            }
            "assistant" => input.push(json!({
                "type": "message",
                "role": "assistant",
                "content": [{ "type": "output_text", "text": plain_text(content)? }],
            })),
            _ => bail!("realtime message role is not supported"),
        }
    }
    if input.is_empty() {
        bail!("realtime request has no input");
    }

    let mut event = json!({
        "type": "response.create",
        "event_id": tag,
        "response": {
            "conversation": "none",
            "metadata": { "turn": tag },
            "output_modalities": ["text"],
            "tools": [],
            // Always sent, so the session's default instructions never apply.
            "instructions": instructions.join("\n\n"),
            "input": null,
        },
    });
    event["response"]["input"] = Value::Array(input);
    Ok(event)
}

/// Build one screen update for a response that is still streaming. `capture` and `size` describe
/// the picture, and `size` always matches the picture in the original request.
pub(crate) fn observation(
    event_id: &str,
    response_id: &str,
    capture: i64,
    size: (u32, u32),
    image_url: String,
) -> Value {
    let mut event = json!({
        "type": "skybridge.observation",
        "event_id": event_id,
        "response_id": response_id,
        "capture_ntp_ms": capture,
        "width": size.0,
        "height": size.1,
        "image_url": null,
    });
    event["image_url"] = Value::String(image_url);
    event
}

pub(crate) fn jpeg_url(jpeg: &[u8]) -> String {
    use base64::Engine;
    let mut url = JPEG_DATA_URL.to_owned();
    base64::engine::general_purpose::STANDARD.encode_string(jpeg, &mut url);
    url
}

pub(crate) fn rejected(value: &Value) -> bool {
    !value["error"].is_null() || !value["refusal"].is_null()
}

/// Check that a completed `response.done` holds one assistant text message, and that its text
/// is exactly what the deltas added up to.
pub(crate) fn validate_output(event: &Value, accumulated: &str) -> Result<()> {
    let is = |value: &Value, key: &str, expected: &str| {
        value.get(key).and_then(Value::as_str) == Some(expected)
    };

    let response = event
        .get("response")
        .filter(|response| is(event, "type", "response.done") && is(response, "status", "completed"))
        .context("realtime event is not a completed response")?;
    let Some([message]) = response
        .get("output")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
    else {
        bail!("realtime response does not have exactly one output item");
    };
    if !is(message, "type", "message")
        || !is(message, "role", "assistant")
        || !is(message, "status", "completed")
    {
        bail!("realtime output item is not a completed assistant message");
    }
    let Some([part]) = message
        .get("content")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
    else {
        bail!("realtime output message does not have exactly one content part");
    };
    if rejected(message) || rejected(part) || !response["status_details"].is_null() {
        bail!("realtime output contains an error or refusal");
    }
    if !is(part, "type", "output_text") {
        bail!("realtime output content part is not text");
    }
    let text = part
        .get("text")
        .and_then(Value::as_str)
        .context("realtime output text part has no text")?;
    if text != accumulated {
        bail!("realtime output text does not match the streamed text");
    }
    Ok(())
}

fn plain_text(content: Value) -> Result<String> {
    match content {
        Value::String(text) => Ok(text),
        _ => bail!("realtime message content is not text"),
    }
}

fn user_content(content: Value) -> Result<Vec<Value>> {
    let parts = match content {
        Value::String(text) => return Ok(vec![json!({ "type": "input_text", "text": text })]),
        Value::Array(parts) if !parts.is_empty() => parts,
        _ => bail!("realtime user content is not supported"),
    };
    parts.into_iter().map(user_part).collect()
}

fn user_part(mut part: Value) -> Result<Value> {
    match part.get("type").and_then(Value::as_str) {
        Some("text") => match part.get("text").and_then(Value::as_str) {
            Some(text) => Ok(json!({ "type": "input_text", "text": text })),
            None => bail!("realtime text part has no text"),
        },
        Some("image_url") => match part.pointer_mut("/image_url/url") {
            Some(url) if url.as_str().is_some_and(|url| url.starts_with(JPEG_DATA_URL)) => {
                let mut item = json!({ "type": "input_image", "image_url": null });
                item["image_url"] = url.take();
                Ok(item)
            }
            _ => bail!("realtime image part is not JPEG data"),
        },
        _ => bail!("realtime user content part is not supported"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_envelope_preserves_realtime_image_storage() {
        let url = format!("{JPEG_DATA_URL}{}", "AAAA".repeat(8192));
        let messages = vec![json!({"role":"user","content":[
            {"type":"image_url","image_url":{"url":url,"detail":"auto"},"extra":"discard"}
        ]})];
        let expected = json!({"type":"response.create","event_id":"turn","response":{
            "conversation":"none","metadata":{"turn":"turn"},"output_modalities":["text"],
            "tools":[],"instructions":"","input":[{"type":"message","role":"user",
                "content":[{"type":"input_image","image_url":url}]}]
        }});
        let original = messages[0]["content"][0]["image_url"]["url"].as_str().unwrap().as_ptr();
        let event = request(messages, "turn").unwrap();
        assert_eq!(event.to_string(), expected.to_string());
        let image = &event["response"]["input"][0]["content"][0]["image_url"];
        assert_eq!(image.as_str().unwrap().as_ptr(), original);
    }
}
