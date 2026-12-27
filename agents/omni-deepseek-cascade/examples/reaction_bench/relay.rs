//! Keyless HTTP streaming for the authenticated, two-admission fixture only.
use axum::{
    body::Body,
    extract::DefaultBodyLimit,
    http::{header::CONTENT_TYPE, StatusCode},
    response::Response,
    routing::post,
    Json, Router,
};
use futures_util::TryStreamExt;
use serde_json::Value;
use std::{num::NonZeroU16, time::Duration};

pub fn validate(model: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=192).contains(&model.len())
            && model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-:/".contains(&b)),
        "expected a plain model identifier"
    );
    Ok(())
}

pub fn router(port: NonZeroU16, model: &str) -> anyhow::Result<Router> {
    validate(model)?;
    let model = model.to_owned();
    let url = format!("http://127.0.0.1:{port}/v1/chat/completions");
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .http1_only()
        .pool_max_idle_per_host(0)
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(30))
        .build()?;
    Ok(Router::new()
        .route(
            "/v1/chat/completions",
            post(move |Json(body): Json<Value>| {
                let client = client.clone();
                let url = url.clone();
                let model = model.clone();
                async move {
                    if body.as_object().map(|obj| obj.len()) != Some(5)
                        || body["model"] != model
                        || body["stream"] != true
                        || body["temperature"].as_f64() != Some(0.0)
                        || body["max_tokens"] != 512
                        || !body["messages"].is_array()
                    {
                        return Err(StatusCode::BAD_REQUEST);
                    }
                    // No inbound headers, redirects, retries or provider error bodies.
                    let response = client
                        .post(url)
                        .json(&body)
                        .send()
                        .await
                        .map_err(|_| StatusCode::BAD_GATEWAY)?;
                    let sse = response
                        .headers()
                        .get(CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|s| s.split(';').next())
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("text/event-stream"));
                    if response.status() != StatusCode::OK || !sse {
                        return Err(StatusCode::BAD_GATEWAY);
                    }
                    let mut remaining = 1024 * 1024usize;
                    let stream = response
                        .bytes_stream()
                        .map_err(|_| std::io::Error::other("response read failed"))
                        .and_then(move |chunk| {
                            let result = remaining
                                .checked_sub(chunk.len())
                                .ok_or_else(|| std::io::Error::other("response too large"))
                                .map(|left| {
                                    remaining = left;
                                    chunk
                                });
                            std::future::ready(result)
                        });
                    Response::builder()
                        .header(CONTENT_TYPE, "text/event-stream")
                        .body(Body::from_stream(stream))
                        .map_err(|_| StatusCode::BAD_GATEWAY)
                }
            }),
        )
        .layer(DefaultBodyLimit::max(1024 * 1024)))
}
