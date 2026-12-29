//! Requests to the model, in the OpenAI Responses format. CLIProxyAPI, on this
//! machine, passes them to the provider and translates them if needed.

use crate::{Event, OnEvent};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const ATTEMPTS: u32 = 6;
/// How long to wait when the plan's limit is reached and nobody says until when.
const UNKNOWN_LIMIT: Duration = Duration::from_secs(15 * 60);
/// Upper bound on server-supplied limit waits so malformed timestamps cannot hang a task.
const MAX_LIMIT_WAIT: Duration = Duration::from_secs(60 * 60);
/// Upper bound on server-supplied `Retry-After` waits for temporary failures.
const MAX_TEMPORARY_WAIT: Duration = Duration::from_secs(5 * 60);
/// Another model is better than a longer wait.
const PATIENCE: Duration = Duration::from_secs(60);

pub struct Gateway {
    http: reqwest::Client,
    url: String,
    key: String,
    first_wait: Duration,
}

/// A complete reply. A reply that was cut off is never returned.
pub struct Reply {
    /// Messages, tool calls and the model's (encrypted) reasoning, in order.
    pub items: Vec<Value>,
    pub usage: Usage,
}

#[derive(Debug, Default, PartialEq)]
pub struct Usage {
    /// Includes `cached`.
    pub input: i64,
    pub cached: i64,
    pub output: i64,
}

pub struct Request<'a> {
    pub model: &'a str,
    pub instructions: &'a str,
    pub items: &'a [&'a Value],
    pub tools: &'a Value,
    /// The same for all requests of a conversation, so that the provider finds
    /// its cached start.
    pub conversation: &'a str,
    /// Another model can do it. Then a long wait is an error.
    pub replaceable: bool,
}

impl Gateway {
    /// `url` ends with `/v1`.
    pub fn new(url: &str, key: &str) -> Result<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .user_agent("zosima")
            .connect_timeout(Duration::from_secs(10))
            // Between two pieces of a reply. The model may think for long.
            .read_timeout(Duration::from_secs(600))
            .build()?;
        let url = url.trim_end_matches('/');
        Ok(Self {
            http,
            url: format!("{url}/responses"),
            key: key.to_string(),
            first_wait: Duration::from_secs(2),
        })
    }

    pub fn with_first_wait(mut self, wait: Duration) -> Self {
        self.first_wait = wait;
        self
    }

    /// The names of all models that can be used.
    pub async fn models(&self) -> Result<Vec<String>> {
        let url = match self.url.strip_suffix("/responses") {
            Some(base) => format!("{base}/models"),
            None => self.url.clone(),
        };
        let request = self
            .http
            .get(url)
            .bearer_auth(&self.key)
            .timeout(Duration::from_secs(5));
        let answer = request.send().await?.error_for_status()?.text().await?;
        let answer: Value = serde_json::from_str(&answer)?;
        let models = answer["data"].as_array().into_iter().flatten();
        let mut names: Vec<_> = models
            .filter_map(|model| Some(model["id"].as_str()?.to_string()))
            .collect();
        names.sort(); // The gateway changes the order.
        Ok(names)
    }

    /// Asks the model. Repeats the request when that can help, and waits when
    /// the plan's limit is reached.
    pub async fn ask(&self, request: &Request<'_>, on: OnEvent<'_>) -> Result<Reply> {
        // Built once so retries share the serialized bytes without copying.
        let base = self
            .http
            .post(&self.url)
            .bearer_auth(&self.key)
            .header("content-type", "application/json")
            .body(encode_request(request)?);

        let mut failed = 0;
        let mut limit_hits: u32 = 0;
        loop {
            let attempt_req = base.try_clone().context("request is not reusable")?;
            let (reason, wait) = match self.attempt(attempt_req).await {
                Ok(reply) => return Ok(reply),
                Err(Failure::ContextTooLong(reason)) => return Err(ContextTooLong(reason).into()),
                Err(Failure::PayloadTooLarge(reason)) => {
                    return Err(PayloadTooLarge(reason).into());
                }
                Err(Failure::BadRequest(reason)) => return Err(BadRequest(reason).into()),
                Err(Failure::Final(reason)) => bail!("the model request failed: {reason}"),
                Err(Failure::Limit(_)) if request.replaceable => {
                    bail!("the usage limit is reached")
                }
                Err(Failure::Limit(reset)) => {
                    limit_hits = limit_hits.saturating_add(1);
                    let min_wait = self.first_wait * 2u32.pow((limit_hits - 1).min(5));
                    (
                        "the usage limit is reached".to_string(),
                        reset
                            .unwrap_or(UNKNOWN_LIMIT)
                            .max(min_wait)
                            .min(MAX_LIMIT_WAIT),
                    )
                }
                Err(Failure::Timeout(reason)) if request.replaceable => bail!("{reason}"),
                Err(Failure::Timeout(reason)) => {
                    failed += 1;
                    if failed == ATTEMPTS {
                        bail!("the model request failed {ATTEMPTS} times: {reason}");
                    }
                    (reason, self.first_wait * 2u32.pow(failed - 1))
                }
                Err(Failure::Temporary(reason, wait)) => {
                    failed += 1;
                    if failed == ATTEMPTS {
                        bail!("the model request failed {ATTEMPTS} times: {reason}");
                    }
                    let backoff = self.first_wait * 2u32.pow(failed - 1);
                    (
                        reason,
                        wait.map_or(backoff, |w| w.max(backoff))
                            .min(MAX_TEMPORARY_WAIT),
                    )
                }
            };
            if request.replaceable && wait > PATIENCE {
                bail!("{reason}");
            }
            on(Event::Retry {
                reason: &reason,
                wait,
            });
            tokio::time::sleep(wait).await;
        }
    }

    async fn attempt(&self, request: reqwest::RequestBuilder) -> Result<Reply, Failure> {
        let mut response = request.send().await?;
        let status = response.status().as_u16();
        if status != 200 {
            let wait = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()?.trim().parse().ok())
                .map(Duration::from_secs);
            let text = response.text().await.unwrap_or_default();
            return Err(Failure::from_answer(Some(status), &text, wait));
        }

        let mut items = Vec::new();
        let mut buffer: Vec<u8> = Vec::new();
        let mut scan_from = 0usize;
        let mut saw_sse = false;
        let mut non_sse: Vec<u8> = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            buffer.extend_from_slice(&chunk);
            // Each event has its JSON on one line that starts with "data:".
            while let Some(rel) = buffer[scan_from..].iter().position(|b| *b == b'\n') {
                let end = scan_from + rel;
                let line: Vec<u8> = buffer.drain(..=end).collect();
                scan_from = 0;
                if line.starts_with(b"data:") {
                    saw_sse = true;
                } else if !saw_sse && non_sse.len() < 16_384 {
                    let take = (16_384 - non_sse.len()).min(line.len());
                    non_sse.extend_from_slice(&line[..take]);
                }
                if let Some(done) = handle_sse_line(&line, &mut items) {
                    return done;
                }
            }
            scan_from = buffer.len();
        }
        if !buffer.is_empty() {
            if buffer.starts_with(b"data:") {
                saw_sse = true;
            } else if !saw_sse && non_sse.len() < 16_384 {
                let take = (16_384 - non_sse.len()).min(buffer.len());
                non_sse.extend_from_slice(&buffer[..take]);
            }
            if let Some(done) = handle_sse_line(&buffer, &mut items) {
                return done;
            }
        }
        if !saw_sse && !non_sse.is_empty() {
            let text = String::from_utf8_lossy(&non_sse);
            if let Ok(json) = serde_json::from_str::<Value>(text.trim())
                && (json["error"].is_object() || json["type"] == "error")
            {
                return Err(Failure::from_answer(None, text.trim(), None));
            }
        }
        Err(Failure::Temporary("the reply was cut off".into(), None))
    }
}

/// Serializes the request body directly without cloning `request.items` into an
/// intermediate JSON tree.
fn encode_request(request: &Request<'_>) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(1024);
    out.extend_from_slice(b"{\"model\":");
    serde_json::to_writer(&mut out, request.model)?;
    out.extend_from_slice(b",\"instructions\":");
    serde_json::to_writer(&mut out, request.instructions)?;
    out.extend_from_slice(b",\"input\":[");
    for (i, item) in request.items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        serde_json::to_writer(&mut out, item)?;
    }
    out.extend_from_slice(b"],\"tools\":");
    serde_json::to_writer(&mut out, request.tools)?;
    out.extend_from_slice(b",\"prompt_cache_key\":");
    serde_json::to_writer(&mut out, request.conversation)?;
    // The conversation is kept here and not at the provider. Its reasoning comes
    // back to us encrypted, and we send it again.
    out.extend_from_slice(
        b",\"stream\":true,\"store\":false,\"include\":[\"reasoning.encrypted_content\"]}",
    );
    Ok(out)
}

fn handle_sse_line(line: &[u8], items: &mut Vec<Value>) -> Option<Result<Reply, Failure>> {
    let data = line.strip_prefix(b"data:")?;
    let mut event: Value = serde_json::from_slice(data).ok()?;
    match event["type"].as_str().unwrap_or_default() {
        "response.output_item.done" => {
            items.push(event["item"].take());
            None
        }
        "response.completed" => Some(complete(std::mem::take(items), event["response"].take())),
        "response.incomplete" => {
            let why = &event["response"]["incomplete_details"]["reason"];
            Some(Err(Failure::Final(format!(
                "the reply is incomplete: {why}"
            ))))
        }
        "response.failed" | "error" => {
            Some(Err(Failure::from_answer(None, &event.to_string(), None)))
        }
        _ if event["error"].is_object() => {
            Some(Err(Failure::from_answer(None, &event.to_string(), None)))
        }
        _ => None,
    }
}

fn complete(mut items: Vec<Value>, mut response: Value) -> Result<Reply, Failure> {
    let is_reply_item = |i: &Value| {
        i["type"] == "function_call" || (i["type"] == "message" && !item_text(i).trim().is_empty())
    };
    let reply_count = |list: &[Value]| list.iter().filter(|i| is_reply_item(i)).count();
    let call_count = |list: &[Value]| list.iter().filter(|i| i["type"] == "function_call").count();
    if let Value::Array(output) = response["output"].take()
        && reply_count(&output) > 0
        && (reply_count(&items) == 0
            || call_count(&output) > call_count(&items)
            || reply_count(&output) > reply_count(&items))
    {
        items = output;
    }
    if reply_count(&items) == 0 {
        return Err(Failure::Temporary("the reply was empty".into(), None));
    }
    for item in &mut items {
        // These refer to a copy at the provider, and there is none.
        if let Some(item) = item.as_object_mut() {
            item.remove("id");
            item.remove("status");
        }
    }
    let usage = &response["usage"];
    let count = |value: &Value| value.as_i64().unwrap_or(0);
    Ok(Reply {
        items,
        usage: Usage {
            input: count(&usage["input_tokens"]),
            cached: count(&usage["input_tokens_details"]["cached_tokens"]),
            output: count(&usage["output_tokens"]),
        },
    })
}

#[derive(Debug)]
struct ContextTooLong(String);

impl std::fmt::Display for ContextTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the model request failed: {}", self.0)
    }
}

impl std::error::Error for ContextTooLong {}

/// True when the provider rejected the request because the conversation is too long.
pub fn is_context_too_long(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<ContextTooLong>())
}

#[derive(Debug)]
struct PayloadTooLarge(String);

impl std::fmt::Display for PayloadTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the model request failed: {}", self.0)
    }
}

impl std::error::Error for PayloadTooLarge {}

/// True when the gateway rejected the HTTP body as too large (HTTP 413).
pub fn is_payload_too_large(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<PayloadTooLarge>())
}

#[derive(Debug)]
struct BadRequest(String);

impl std::fmt::Display for BadRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the model request failed: {}", self.0)
    }
}

impl std::error::Error for BadRequest {}

/// True when the provider rejected the request format (e.g. unsupported media or
/// foreign tool history after switching models).
pub fn is_bad_request(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<BadRequest>())
}

#[derive(Debug)]
enum Failure {
    /// The same request may work a little later.
    Temporary(String, Option<Duration>),
    /// The model timed out while responding.
    Timeout(String),
    /// The plan is used up, and works again after this time.
    Limit(Option<Duration>),
    /// The conversation exceeded the model's context limit.
    ContextTooLong(String),
    /// The HTTP request body exceeded the gateway's payload limit (HTTP 413).
    PayloadTooLarge(String),
    /// The provider rejected the request structure (HTTP 400 or invalid_request_error).
    BadRequest(String),
    Final(String),
}

impl From<reqwest::Error> for Failure {
    fn from(error: reqwest::Error) -> Self {
        if error.is_connect() {
            return Self::Temporary("cannot connect to the model gateway".into(), None);
        }
        let is_timeout = error.is_timeout();
        let text = format!("{:#}", anyhow::Error::from(error));
        if is_timeout || text.to_ascii_lowercase().contains("timed out") {
            return Self::Timeout(text);
        }
        Self::Temporary(text, None)
    }
}

fn is_context_limit(is: impl Fn(&str) -> bool, status: Option<u16>, message: &str) -> bool {
    if is("context_length_exceeded") {
        return true;
    }
    if !matches!(status, None | Some(400)) {
        return false;
    }
    let lower = message.to_ascii_lowercase();
    [
        "context_length_exceeded",
        "maximum context length",
        "context length exceeded",
        "exceeds the context window",
        "token count exceeds",
        "exceeds the maximum number of tokens",
        "prompt is too long",
        "input is too long",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

impl Failure {
    /// `status` is missing for an error inside a reply that had started.
    fn from_answer(status: Option<u16>, text: &str, wait: Option<Duration>) -> Self {
        let json: Value = serde_json::from_str(text).unwrap_or_default();
        let error = [&json["response"]["error"], &json["error"], &json]
            .into_iter()
            .find(|e| e.is_object())
            .unwrap_or(&Value::Null);
        let field = |name: &str| error[name].as_str().unwrap_or_default();
        let is = |name: &str| field("type") == name || field("code") == name;

        if is("usage_limit_reached") || is("model_cooldown") {
            let seconds = |name: &str| error[name].as_u64();
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let reset = seconds("resets_in_seconds")
                .or(seconds("reset_seconds"))
                .or(seconds("resets_at").map(|at| {
                    // Some providers report Unix timestamps in milliseconds.
                    let at_secs = if at > 10_000_000_000 { at / 1000 } else { at };
                    at_secs.saturating_sub(now)
                }));
            // One second more, so that we are not just too early.
            return Self::Limit(
                reset
                    .map(|s| Duration::from_secs(s.saturating_add(1)))
                    .or(wait),
            );
        }

        let message = match field("message") {
            "" => text,
            message => message,
        };
        let mut reason: String = message.split_whitespace().collect::<Vec<_>>().join(" ");
        if let Some((end, _)) = reason.char_indices().nth(400) {
            reason.truncate(end);
        }
        if let Some(status) = status {
            reason = format!("{status} {reason}");
        }
        if status == Some(413) {
            return Self::PayloadTooLarge(reason);
        }
        if is_context_limit(is, status, message) {
            return Self::ContextTooLong(reason);
        }
        let non_compat_fatal = is("authentication_error")
            || is("permission_error")
            || is("model_not_found")
            || is("not_found_error")
            || is("insufficient_quota");
        let retryable_status = status.is_some_and(|s| matches!(s, 408 | 409 | 429) || s >= 500);
        let retryable_error = is("rate_limit_exceeded")
            || is("overloaded_error")
            || is("server_error")
            || is("timeout");
        if (retryable_status || retryable_error) && !non_compat_fatal {
            return Self::Temporary(reason, wait);
        }
        let bad_request_code = is("invalid_request_error")
            || ["type", "code"].iter().any(|k| {
                let v = field(k);
                v != "invalid_prompt"
                    && (v.starts_with("invalid_") || v.starts_with("unsupported_"))
            });
        if (status == Some(400) || bad_request_code) && !non_compat_fatal {
            return Self::BadRequest(reason);
        }
        let fatal_sse = is("invalid_prompt")
            || is("content_policy_violation")
            || is("policy_violation")
            || non_compat_fatal;
        if status.is_none() && !fatal_sse {
            Self::Temporary(reason, wait)
        } else {
            Self::Final(reason)
        }
    }
}

/// A message from the user, with its step number and local timestamp.
pub fn message(text: &str, step: i64, time: &str) -> Value {
    let tag = if time.is_empty() {
        format!("[step {step}]")
    } else {
        format!("[step {step}; {time}]")
    };
    json!({ "type": "message", "role": "user", "content": [
        { "type": "input_text", "text": text },
        { "type": "input_text", "text": tag }
    ] })
}

/// The readable part of an item. Empty for reasoning, which is encrypted.
pub fn item_text(item: &Value) -> String {
    let parts = |list: &Value| -> String {
        let texts = list.as_array().into_iter().flatten();
        texts
            .filter_map(
                |part| match (&part["text"], &part["refusal"], &part["filename"]) {
                    (Value::String(text), _, _) => Some(text.clone()),
                    (_, Value::String(refusal), _) => Some(refusal.clone()),
                    (_, _, Value::String(name)) => Some(format!("[file: {name}]")),
                    _ if part["type"] == "input_file" => Some("[file]".into()),
                    _ if part["type"] == "input_image" => Some("[image]".into()),
                    _ => None,
                },
            )
            .collect::<Vec<_>>()
            .join("\n")
    };
    let text = |value: &Value| value.as_str().map(str::to_string);
    match item["type"].as_str() {
        Some("function_call") => format!(
            "{} {}",
            item["name"].as_str().unwrap_or_default(),
            item["arguments"].as_str().unwrap_or_default()
        ),
        Some("function_call_output") => {
            text(&item["output"]).unwrap_or_else(|| parts(&item["output"]))
        }
        Some("message") => text(&item["content"]).unwrap_or_else(|| parts(&item["content"])),
        _ => String::new(),
    }
}

/// The key that CLIProxyAPI expects from us.
pub fn read_key(path: &std::path::Path) -> Result<String> {
    let key = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read the gateway key in {}", path.display()))?;
    Ok(key.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_request_matches_expected_json() {
        let a = json!({"type": "message", "role": "user", "content": "hi \"there\"\n"});
        let b = json!({"type": "function_call", "name": "shell"});
        let items = [&a, &b];
        let tools = json!([{"type": "function", "name": "shell"}]);
        let req = Request {
            model: "test-model",
            instructions: "Be concise.",
            items: &items,
            tools: &tools,
            conversation: "zosima-1",
            replaceable: true,
        };
        let encoded = encode_request(&req).unwrap();
        let parsed: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(
            parsed,
            json!({
                "model": "test-model",
                "instructions": "Be concise.",
                "input": [a, b],
                "tools": tools,
                "prompt_cache_key": "zosima-1",
                "stream": true,
                "store": false,
                "include": ["reasoning.encrypted_content"],
            })
        );
    }

    #[test]
    fn from_answer_prioritizes_retryable_status_and_codes_over_invalid_request_type() {
        let retry_429 = Failure::from_answer(
            Some(429),
            r#"{"error":{"type":"invalid_request_error","message":"rate limited"}}"#,
            Some(Duration::from_secs(3)),
        );
        assert!(matches!(retry_429, Failure::Temporary(_, Some(d)) if d == Duration::from_secs(3)));

        let retry_409 = Failure::from_answer(
            Some(409),
            r#"{"error":{"type":"invalid_request_error","message":"conflict"}}"#,
            None,
        );
        assert!(matches!(retry_409, Failure::Temporary(_, None)));

        let retry_sse_rate_limit = Failure::from_answer(
            None,
            r#"{"error":{"type":"invalid_request_error","code":"rate_limit_exceeded","message":"slow down"}}"#,
            None,
        );
        assert!(matches!(retry_sse_rate_limit, Failure::Temporary(_, None)));

        let bad_400 = Failure::from_answer(
            Some(400),
            r#"{"error":{"type":"invalid_request_error","message":"unsupported attachment"}}"#,
            None,
        );
        assert!(matches!(bad_400, Failure::BadRequest(_)));

        let quota_429 = Failure::from_answer(
            Some(429),
            r#"{"error":{"code":"insufficient_quota","message":"out of credit"}}"#,
            None,
        );
        assert!(matches!(quota_429, Failure::Final(_)));
    }

    #[test]
    fn from_answer_normalizes_millisecond_resets_at_and_classifies_sse_and_413() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let ms_reset = (now + 120) * 1000;
        let body = format!(r#"{{"error":{{"code":"model_cooldown","resets_at":{ms_reset}}}}}"#);
        let limit = Failure::from_answer(Some(429), &body, None);
        assert!(
            matches!(limit, Failure::Limit(Some(d)) if d >= Duration::from_secs(110) && d <= Duration::from_secs(130)),
            "expected ~121s wait from ms resets_at"
        );

        let too_large = Failure::from_answer(Some(413), "payload too large", None);
        assert!(matches!(too_large, Failure::PayloadTooLarge(_)));

        let sse_invalid_image = Failure::from_answer(
            None,
            r#"{"type":"response.failed","response":{"error":{"code":"invalid_image","message":"bad image"}}}"#,
            None,
        );
        assert!(matches!(sse_invalid_image, Failure::BadRequest(_)));

        let sse_unsupported = Failure::from_answer(
            None,
            r#"{"error":{"code":"unsupported_file","message":"pdf not supported"}}"#,
            None,
        );
        assert!(matches!(sse_unsupported, Failure::BadRequest(_)));

        let sse_policy = Failure::from_answer(
            None,
            r#"{"error":{"code":"content_policy_violation","message":"blocked"}}"#,
            None,
        );
        assert!(matches!(sse_policy, Failure::Final(_)));
    }

    #[test]
    fn complete_recovers_missing_function_call_from_response_output() {
        let msg = json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "checking"}]
        });
        let call = json!({
            "type": "function_call",
            "call_id": "c1",
            "name": "shell",
            "arguments": "{\"command\":\"ls\"}"
        });
        let response = json!({
            "output": [msg.clone(), call.clone()],
            "usage": {"input_tokens": 10, "output_tokens": 5}
        });
        let reply = complete(vec![msg], response).unwrap();
        assert_eq!(reply.items.len(), 2);
        assert_eq!(reply.items[1]["type"], "function_call");
        assert_eq!(reply.items[1]["call_id"], "c1");
    }
}
