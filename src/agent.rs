//! The loop: ask the model, run its tools, repeat until it answers.

use crate::gateway::{self, Gateway, Request, item_text};
use crate::history::{History, Item, Report, Task};
use crate::tools::{self, Output, Tools};
use crate::{Event, OnEvent};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use tokio::task::JoinSet;

/// Tell the model when the same call failed in the same way this many times.
const SAME_FAILURES: u32 = 5;
/// Default maximum conversation length, in tokens.
const DEFAULT_CONTEXT: i64 = 1_000_000;
/// Maximum number of `read` calls started at the same time.
const MAX_PARALLEL_READS: usize = 16;
/// Highest compatibility fallback level tried on HTTP 400 / invalid_request_error.
const MAX_COMPAT_LEVEL: u8 = 4;
/// Uncollidable sentinel placed by `expand_template` for `{model}`, so a literal
/// `{model}` inside a folder path or notes cannot hijack model substitution.
pub const MODEL_PLACEHOLDER: &str = "\0MODEL\0";
/// Persisted into `steps` when `finish()` suppresses a reply because a new user
/// message arrived first, so a crash or restart before the next reply preserves it.
const UNSENT_NOTE: &str = "[Note: your previous reply was not sent to the user because a new \
                           message arrived first. Include anything from it the user still needs.]";

/// The longest conversation each model can read, in tokens.
#[derive(Clone, Debug, PartialEq)]
pub struct ContextLimits {
    default: i64,
    /// Longest matching model prefix wins.
    rules: Vec<(String, i64)>,
}

impl ContextLimits {
    pub fn fixed(limit: i64) -> Self {
        Self {
            default: limit,
            rules: Vec::new(),
        }
    }

    /// Parses `ZOSIMA_CONTEXT`: a number like `1000000`, optionally with
    /// comma-separated `prefix=limit` overrides like `1000000,deepseek=128000`.
    pub fn parse(spec: &str) -> Result<Self> {
        let spec = spec.trim();
        if spec.is_empty() {
            bail!("ZOSIMA_CONTEXT is empty");
        }
        let mut default = DEFAULT_CONTEXT;
        let mut rules = Vec::new();
        for part in spec.split(',') {
            let part = part.trim();
            if part.is_empty() {
                bail!("ZOSIMA_CONTEXT has an empty entry");
            }
            if let Some((prefix, value)) = part.split_once('=') {
                let prefix = prefix.trim();
                if prefix.is_empty() {
                    bail!("ZOSIMA_CONTEXT has an empty model prefix");
                }
                let limit = parse_limit(value.trim())?;
                rules.push((prefix.to_string(), limit));
            } else {
                default = parse_limit(part)?;
            }
        }
        Ok(Self { default, rules })
    }

    pub fn for_model(&self, model: &str) -> i64 {
        self.rules
            .iter()
            .filter(|(prefix, _)| model.starts_with(prefix.as_str()))
            .max_by_key(|(prefix, _)| prefix.len())
            .map_or(self.default, |(_, limit)| *limit)
    }
}

fn parse_limit(text: &str) -> Result<i64> {
    let limit: i64 = text
        .parse()
        .with_context(|| format!("ZOSIMA_CONTEXT limit '{text}' is not a number"))?;
    if limit <= 0 {
        bail!("ZOSIMA_CONTEXT limit must be positive");
    }
    Ok(limit)
}

/// The task was stopped by another process (its state in PostgreSQL changed from `running`).
#[derive(Debug)]
pub struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stopped")
    }
}

impl std::error::Error for Stopped {}

pub struct Agent {
    pub gateway: Gateway,
    pub history: History,
    pub tools: Tools,
    /// Contains `{model}`, because the model can change.
    pub instructions: String,
    /// The longest conversation that each model can read, in tokens.
    pub max_context: ContextLimits,
    /// Set when the user gets the answer on Telegram.
    pub report: Option<Report>,
}

impl Agent {
    /// Works on the task until the model answers without using a tool. Dropping
    /// the future stops the work, and another `run` continues it.
    pub async fn run(
        &mut self,
        task: &Task,
        message: Option<&str>,
        on: OnEvent<'_>,
    ) -> Result<String> {
        self.run_inner(task, message, on, false).await
    }

    /// Like `run`, for callers that already marked `task` as `running`: if another
    /// process stopped the task before or during entry, returns `Stopped` instead
    /// of setting `state = 'running'` again.
    pub async fn run_while_running(
        &mut self,
        task: &Task,
        message: Option<&str>,
        on: OnEvent<'_>,
    ) -> Result<String> {
        self.run_inner(task, message, on, true).await
    }

    async fn run_inner(
        &mut self,
        task: &Task,
        message: Option<&str>,
        on: OnEvent<'_>,
        expected_running: bool,
    ) -> Result<String> {
        let was_running = self.history.is_running(task).await?;
        if expected_running && !was_running {
            bail!(Stopped);
        }
        let mut items = self.history.items(task).await?;
        let interrupted = interrupted_calls(&items);
        let last_meaningful = items.iter().rev().find(|i| i.value["type"] != "reasoning");
        let ended_with_assistant = last_meaningful
            .is_some_and(|i| i.value["type"] == "message" && i.value["role"] == "assistant");
        if interrupted.is_empty() && (items.is_empty() || ended_with_assistant) {
            let has_unread = self.history.has_unread_messages(task).await?;
            if message.is_none() && !has_unread {
                // It stopped between the answer and the end of the task.
                if !items.is_empty() && was_running {
                    let answer = trailing_answer(&items);
                    if self
                        .history
                        .finish(task, &answer, self.report.as_ref())
                        .await?
                    {
                        return Ok(answer);
                    }
                    if !self.history.is_running(task).await? {
                        bail!(Stopped);
                    }
                    if self.report.is_some() || self.history.took_telegram() {
                        items.push(Item::plain(
                            self.history.add_message(task, UNSENT_NOTE).await?,
                        ));
                    }
                } else {
                    bail!(
                        "task {} is finished; give it a message to continue",
                        task.id
                    );
                }
            } else if ended_with_assistant
                && self.report.is_some()
                && self.history.has_undelivered_answer(task).await?
            {
                // A previous run crashed between saving the answer and `finish()`, and
                // a follow-up message arrived before restart. Deliver the completed
                // answer before `take_messages` so a crash before delivery never loses it.
                let answer = trailing_answer(&items);
                if !answer.trim().is_empty() {
                    self.history.send_answer(task.id, &answer).await?;
                }
            }
        }
        if was_running && !self.history.is_running(task).await? {
            bail!(Stopped);
        }
        // Results come directly after their calls, so messages wait for them.
        let new = if interrupted.is_empty() {
            self.history.take_messages(task).await?
        } else {
            Vec::new()
        };
        if was_running {
            if !self.history.is_running(task).await? {
                bail!(Stopped);
            }
        } else {
            self.history.set_state(task, "running").await?;
        }
        for (call, text) in interrupted {
            let item = |step| result(&call, format!("{text}\n[step {step}]").into());
            items.push(Item::plain(
                self.history
                    .add_numbered(task, "function_call_output", item)
                    .await?,
            ));
        }
        if let Some(text) = message {
            items.push(Item::plain(self.history.add_message(task, text).await?));
        }
        items.extend(new.into_iter().map(Item::plain));

        let tools = tools::definitions();
        let conversation = format!("zosima-{}", task.id);
        let mut last_failure = (String::new(), 0);
        let mut compacted = false;
        let mut last_model = String::new();
        let mut compat_level: HashMap<String, u8> = HashMap::new();
        loop {
            self.history.ensure_connected(Some(task.id)).await?;
            items.extend(
                self.history
                    .take_messages(task)
                    .await?
                    .into_iter()
                    .map(Item::plain),
            );
            let models = self.history.models(task).await?;
            let (model, others) = match models.split_once(',') {
                Some((model, others)) => (model, Some(others)),
                None => (models.as_str(), None),
            };
            if last_model != model {
                compacted = false;
                last_model.clear();
                last_model.push_str(model);
            }
            let instructions = render_instructions(&self.instructions, model);
            let level = compat_level.get(model).copied().unwrap_or(0);
            let prepared = prepare_items(&items, model, level);
            let sent_items: Vec<&Value> = prepared.iter().map(Cow::as_ref).collect();
            let request = Request {
                model,
                instructions: &instructions,
                items: &sent_items,
                tools: &tools,
                conversation: &conversation,
                replaceable: others.is_some(),
            };
            let reply = tokio::select! {
                reply = self.gateway.ask(&request, on) => reply,
                // The user has chosen another one.
                () = self.history.models_changed(task, &models) => continue,
            };
            let reply = match reply {
                Ok(reply) => {
                    compacted = false;
                    reply
                }
                Err(error) if gateway::is_payload_too_large(&error) => {
                    // HTTP 413 is a body-size limit: strip inline media first so a large
                    // attachment does not wipe conversation text, then compact if needed.
                    // Compare against level.max(1) so foreign tool flattening alone does
                    // not falsely match as media omission.
                    let baseline = prepare_items(&items, model, level.max(1));
                    let media_level = ((level.max(1) + 1)..=3).find(|&next_level| {
                        let candidate = prepare_items(&items, model, next_level);
                        candidate.len() != baseline.len()
                            || candidate
                                .iter()
                                .zip(baseline.iter())
                                .any(|(a, b)| a.as_ref() != b.as_ref())
                    });
                    if let Some(next_level) = media_level {
                        compat_level.insert(model.to_string(), next_level);
                        let note = match next_level {
                            2 => {
                                "The request exceeded the payload size limit; retrying with file attachments omitted."
                            }
                            _ => {
                                "The request exceeded the payload size limit; retrying with image and file attachments omitted."
                            }
                        };
                        on(Event::Note(note));
                        continue;
                    }
                    if !compacted && can_compact(&items) {
                        self.history.ensure_connected(Some(task.id)).await?;
                        let start = self.history.compact_overflow(task, &items).await?;
                        items = vec![Item::plain(start)];
                        compacted = true;
                        compat_level.clear();
                        on(Event::Note(
                            "The request exceeded the payload size limit; shortened the conversation automatically to continue.",
                        ));
                        continue;
                    }
                    if let Some(others) = others {
                        self.history.ensure_connected(Some(task.id)).await?;
                        if self.history.change_models(task, &models, others).await? {
                            on(Event::Switch {
                                reason: &format!("{error:#}"),
                                from: model,
                                to: first(others),
                            });
                        }
                        continue;
                    }
                    return Err(error);
                }
                Err(error)
                    if gateway::is_context_too_long(&error)
                        && !others.is_some_and(|others| {
                            self.max_context.for_model(first(others))
                                > self.max_context.for_model(model)
                        })
                        && !compacted
                        && can_compact(&items) =>
                {
                    self.history.ensure_connected(Some(task.id)).await?;
                    let start = self.history.compact_overflow(task, &items).await?;
                    items = vec![Item::plain(start)];
                    compacted = true;
                    compat_level.clear();
                    on(Event::Note(
                        "The conversation exceeded the context limit; shortened it automatically to continue.",
                    ));
                    continue;
                }
                Err(error) if gateway::is_bad_request(&error) && level < MAX_COMPAT_LEVEL => {
                    let next = ((level + 1)..=MAX_COMPAT_LEVEL).find(|&next_level| {
                        let candidate = prepare_items(&items, model, next_level);
                        candidate.len() != sent_items.len()
                            || candidate
                                .iter()
                                .zip(sent_items.iter())
                                .any(|(a, b)| a.as_ref() != *b)
                    });
                    if let Some(next_level) = next {
                        compat_level.insert(model.to_string(), next_level);
                        let note = match next_level {
                            1 => "Retrying with foreign tool history flattened.",
                            2 => "Retrying with file attachments omitted.",
                            3 => "Retrying with image and file attachments omitted.",
                            _ => "Retrying with tool history flattened and media omitted.",
                        };
                        on(Event::Note(note));
                        continue;
                    }
                    if let Some(others) = others {
                        self.history.ensure_connected(Some(task.id)).await?;
                        if self.history.change_models(task, &models, others).await? {
                            on(Event::Switch {
                                reason: &format!("{error:#}"),
                                from: model,
                                to: first(others),
                            });
                        }
                        continue;
                    }
                    return Err(error);
                }
                Err(error) => {
                    if let Some(others) = others {
                        self.history.ensure_connected(Some(task.id)).await?;
                        if self.history.change_models(task, &models, others).await? {
                            on(Event::Switch {
                                reason: &format!("{error:#}"),
                                from: model,
                                to: first(others),
                            });
                        }
                        continue;
                    }
                    return Err(error);
                }
            };
            self.history.ensure_connected(Some(task.id)).await?;
            // Saved before the tools run. After a crash, a call without a result
            // shows what was going on.
            let reply_items = self
                .history
                .add(task, reply.items, Some((model, &reply.usage)))
                .await?;
            items.extend(reply_items.iter().cloned());

            let of_type = |kind: &'static str| {
                reply_items
                    .iter()
                    .map(|i| &i.value)
                    .filter(move |i| i["type"] == kind)
            };
            let text = of_type("message")
                .map(item_text)
                .collect::<Vec<_>>()
                .join("\n\n");
            if of_type("function_call").next().is_none() {
                if !self.history.is_running(task).await? {
                    bail!(Stopped);
                }
                if self
                    .history
                    .finish(task, &text, self.report.as_ref())
                    .await?
                {
                    return Ok(text);
                }
                if !self.history.is_running(task).await? {
                    bail!(Stopped);
                }
                if self.report.is_some() || self.history.took_telegram() {
                    items.push(Item::plain(
                        self.history.add_message(task, UNSENT_NOTE).await?,
                    ));
                }
                continue; // The user has sent another message.
            }
            if !text.is_empty() {
                on(Event::Note(&text));
            }

            // The next request also contains the reply.
            let size = reply.usage.input + reply.usage.output;
            let limit = self.max_context.for_model(model);
            let calls: Vec<&Value> = of_type("function_call").collect();
            let mut read = VecDeque::new();
            for (n, call) in calls.iter().enumerate() {
                let name = call["name"].as_str().unwrap_or_default();
                let arguments = call["arguments"].as_str().unwrap_or_default();
                on(Event::ToolStart {
                    name,
                    detail: &tools::describe(arguments),
                });
                if name == "read" && read.is_empty() {
                    read = self.read_together(&calls[n..]).await;
                }
                let mut output = if let Some(output) = read.pop_front() {
                    output
                } else if name != "context" {
                    self.tools.run(name, arguments).await
                } else if calls.len() > 1 {
                    Output::text(
                        false,
                        "Error: use context alone, not together with other tools".into(),
                    )
                } else {
                    self.history.ensure_connected(Some(task.id)).await?;
                    match self.shorten(task, arguments).await {
                        Ok(start) => {
                            if !self.history.is_running(task).await? {
                                bail!(Stopped);
                            }
                            on(Event::ToolEnd {
                                ok: true,
                                output: "",
                            });
                            last_failure = (String::new(), 0);
                            compat_level.clear();
                            items = vec![Item::plain(start)];
                            break;
                        }
                        Err(error) => Output::text(false, format!("Error: {error:#}")),
                    }
                };
                self.history.ensure_connected(Some(task.id)).await?;
                if !self.history.is_running(task).await? {
                    bail!(Stopped);
                }
                on(Event::ToolEnd {
                    ok: output.ok,
                    output: &output.text,
                });

                if output.ok {
                    last_failure = (String::new(), 0);
                } else {
                    let failure = format!("{name} {arguments} {}", output.text);
                    if last_failure.0 != failure {
                        last_failure = (failure, 0);
                    }
                    last_failure.1 += 1;
                    if last_failure.1 >= SAME_FAILURES {
                        output.text += &format!(
                            "\n[This exact step has now failed {} times in a row with the same result.]",
                            last_failure.1
                        );
                    }
                }
                let near_limit = i128::from(size) * 100 > i128::from(limit) * 85;
                let item = |step| {
                    output.text += &format!("\n[step {step}; conversation: {size} tokens]");
                    if near_limit {
                        output.text += &format!(
                            "\n[This is close to your limit of {limit} tokens. Use the context tool \
                             now. Above the limit, no request works.]"
                        );
                    }
                    result(call, output.into_content())
                };
                items.push(Item::plain(
                    self.history
                        .add_numbered(task, "function_call_output", item)
                        .await?,
                ));
            }
        }
    }

    /// Runs the `read` calls that `calls` starts with, up to `MAX_PARALLEL_READS`
    /// at a time. The results are in the order of the calls.
    async fn read_together(&self, calls: &[&Value]) -> VecDeque<Output> {
        let mut reads: Vec<String> = calls
            .iter()
            .take_while(|call| call["name"] == "read")
            .map(|call| call["arguments"].as_str().unwrap_or_default().to_string())
            .collect();
        let mut outputs: Vec<Option<Output>> = (0..reads.len()).map(|_| None).collect();
        let mut work = JoinSet::new();
        let mut next = 0;
        while next < reads.len() || !work.is_empty() {
            while next < reads.len() && work.len() < MAX_PARALLEL_READS {
                let n = next;
                next += 1;
                let tools = self.tools.clone();
                let arguments = std::mem::take(&mut reads[n]);
                work.spawn(async move { (n, tools.run("read", &arguments).await) });
            }
            if let Some(joined) = work.join_next().await {
                match joined {
                    Ok((n, output)) => outputs[n] = Some(output),
                    Err(error) => eprintln!("read task failed: {error}"),
                }
            }
        }
        outputs
            .into_iter()
            .map(|o| o.unwrap_or_else(|| Output::text(false, "Error: read task failed".into())))
            .collect()
    }

    /// The context tool.
    async fn shorten(&self, task: &Task, arguments: &str) -> Result<Value> {
        let arguments: Value =
            serde_json::from_str(arguments).context("the arguments are not JSON")?;
        let summary = arguments["summary"].as_str().unwrap_or_default().trim();
        if summary.is_empty() {
            bail!("summary is missing");
        }
        let keep = match &arguments["keep"] {
            Value::Null => Vec::new(),
            list => serde_json::from_value(list.clone())
                .context("keep must be a list of step numbers")?,
        };
        self.history.shorten(task, summary, &keep).await
    }
}

/// The model that works now, of a list like "one,two".
pub fn first(models: &str) -> &str {
    models.split(',').next().unwrap_or(models)
}

fn result(call: &Value, output: Value) -> Value {
    json!({ "type": "function_call_output", "call_id": call["call_id"], "output": output })
}

/// Collects all assistant messages from the trailing reply, matching how normal
/// completion joins multiple message items.
fn trailing_answer(items: &[Item]) -> String {
    let mut parts: Vec<String> = items
        .iter()
        .rev()
        .take_while(|item| {
            item.value["type"] == "reasoning"
                || (item.value["type"] == "message" && item.value["role"] == "assistant")
        })
        .filter(|item| item.value["type"] == "message")
        .map(|item| item_text(&item.value))
        .collect();
    parts.reverse();
    parts.join("\n\n")
}

fn render_instructions(template: &str, model: &str) -> String {
    if template.contains(MODEL_PLACEHOLDER) {
        template.replace(MODEL_PLACEHOLDER, model)
    } else {
        template.replacen("{model}", model, 1)
    }
}

/// Prepares conversation items for `model` at compatibility level `level`:
/// - `0`: drop foreign reasoning items only (preserves prompt cache and full tool history).
/// - `1`: also flatten foreign/unattributed tool calls and their outputs into plain messages
///   while preserving all media attachments.
/// - `2`: same as level 1, plus replace `input_file` parts with text placeholders.
/// - `3`: same as level 2, plus replace `input_image` parts with text placeholders while
///   keeping the current model's own reasoning and tool calls.
/// - `4`: drop all reasoning, flatten all tool calls/outputs, and replace both `input_file`
///   and `input_image` parts with text placeholders.
fn prepare_items<'a>(items: &'a [Item], model: &str, level: u8) -> Vec<Cow<'a, Value>> {
    if level == 0 {
        return items
            .iter()
            .filter(|item| {
                item.value["type"] != "reasoning" || item.model.is_empty() || item.model == model
            })
            .map(|item| Cow::Borrowed(&item.value))
            .collect();
    }

    let strip_files = level >= 2;
    let strip_images = level >= 3;
    let flatten_all = level >= 4;
    let mut flattened_calls: HashSet<&str> = HashSet::new();
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let kind = item.value["type"].as_str().unwrap_or_default();
        if kind == "reasoning" {
            if !flatten_all && !item.model.is_empty() && item.model == model {
                out.push(Cow::Borrowed(&item.value));
            }
            continue;
        }
        if kind == "function_call" {
            if flatten_all || item.model != model {
                if let Some(call_id) = item.value["call_id"].as_str() {
                    flattened_calls.insert(call_id);
                }
                out.push(Cow::Owned(json!({
                    "type": "message",
                    "role": "assistant",
                    "content": [{
                        "type": "output_text",
                        "text": format!("[tool call: {}]", item_text(&item.value))
                    }]
                })));
                continue;
            }
            if let Some(call_id) = item.value["call_id"].as_str() {
                flattened_calls.remove(call_id);
            }
        }
        if kind == "function_call_output"
            && (flatten_all
                || item.value["call_id"]
                    .as_str()
                    .is_some_and(|id| flattened_calls.contains(id)))
        {
            out.push(Cow::Owned(flatten_output(
                &item.value,
                strip_files,
                strip_images,
            )));
            continue;
        }
        out.push(sanitize_item(&item.value, strip_files, strip_images));
    }
    out
}

fn flatten_output(item: &Value, strip_files: bool, strip_images: bool) -> Value {
    let content = match &item["output"] {
        Value::String(text) => vec![json!({
            "type": "input_text",
            "text": format!("[tool result]\n{text}")
        })],
        Value::Array(parts) => {
            let mut out = Vec::with_capacity(parts.len() + 1);
            out.push(json!({ "type": "input_text", "text": "[tool result]" }));
            out.extend(sanitize_parts(parts, strip_files, strip_images));
            out
        }
        _ => vec![json!({ "type": "input_text", "text": "[tool result]" })],
    };
    json!({ "type": "message", "role": "user", "content": content })
}

fn sanitize_item<'a>(item: &'a Value, strip_files: bool, strip_images: bool) -> Cow<'a, Value> {
    let field = match item["type"].as_str() {
        Some("message") => "content",
        Some("function_call_output") => "output",
        _ => return Cow::Borrowed(item),
    };
    let Some(parts) = item[field].as_array() else {
        return Cow::Borrowed(item);
    };
    let needs_change = parts.iter().any(|p| {
        (strip_files && p["type"] == "input_file") || (strip_images && p["type"] == "input_image")
    });
    if !needs_change {
        return Cow::Borrowed(item);
    }
    let mut cloned = item.clone();
    cloned[field] = Value::Array(sanitize_parts(parts, strip_files, strip_images));
    Cow::Owned(cloned)
}

fn sanitize_parts(parts: &[Value], strip_files: bool, strip_images: bool) -> Vec<Value> {
    parts
        .iter()
        .map(|part| match part["type"].as_str() {
            Some("input_file") if strip_files => {
                let text = match part["filename"].as_str() {
                    Some(name) if !name.is_empty() => {
                        format!("[file omitted: not accepted by this model: {name}]")
                    }
                    _ => "[file omitted: not accepted by this model]".to_string(),
                };
                json!({ "type": "input_text", "text": text })
            }
            Some("input_image") if strip_images => {
                json!({ "type": "input_text", "text": "[image omitted: not accepted by this model]" })
            }
            _ => part.clone(),
        })
        .collect()
}

/// True when `compact_overflow` can make the conversation meaningfully shorter.
fn can_compact(items: &[Item]) -> bool {
    if items.len() > 1 {
        return true;
    }
    let Some(only) = items.first() else {
        return false;
    };
    let has_media = only.value["content"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|p| p["type"] == "input_image" || p["type"] == "input_file");
    has_media || item_text(&only.value).chars().count() > 8_000
}

/// Every call needs a result, also when the work was stopped in the middle.
/// Matches calls to outputs in order so a provider reusing `call_id` in a later
/// turn still detects an interrupted call.
fn interrupted_calls(items: &[Item]) -> Vec<(Value, &'static str)> {
    let mut open: Vec<&Value> = Vec::new();
    for item in items {
        match item.value["type"].as_str() {
            Some("function_call") => open.push(&item.value),
            Some("function_call_output") => {
                let id = &item.value["call_id"];
                if let Some(pos) = open.iter().position(|call| &call["call_id"] == id) {
                    open.remove(pos);
                }
            }
            _ => {}
        }
    }
    // Calls run in order, so only the first one can have started. Reads after it
    // can have started too, but they have no effect.
    let texts = std::iter::once(
        "Interrupted. This step may have had an effect, and may even still be running. \
         Check before you do it again.",
    )
    .chain(std::iter::repeat(
        "Not started, because the work was interrupted.",
    ));
    open.into_iter()
        .zip(texts)
        .map(|(call, text)| (call.clone(), text))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepare_items_keeps_reused_call_id_for_current_model() {
        let items = vec![
            Item {
                value: json!({
                    "type": "function_call",
                    "call_id": "c0",
                    "name": "shell",
                    "arguments": "{\"command\":\"echo old\"}"
                }),
                model: "model-old".into(),
            },
            Item::plain(json!({
                "type": "function_call_output",
                "call_id": "c0",
                "output": "old output"
            })),
            Item {
                value: json!({
                    "type": "function_call",
                    "call_id": "c0",
                    "name": "shell",
                    "arguments": "{\"command\":\"echo new\"}"
                }),
                model: "model-new".into(),
            },
            Item::plain(json!({
                "type": "function_call_output",
                "call_id": "c0",
                "output": "new output"
            })),
        ];

        for level in [1, 2, 3] {
            let prepared = prepare_items(&items, "model-new", level);
            assert_eq!(prepared.len(), 4, "level={level}");
            // Foreign call + its output are flattened to messages.
            assert_eq!(prepared[0]["type"], "message", "level={level}");
            assert_eq!(prepared[1]["type"], "message", "level={level}");
            // Current model's call + its output with the same call_id "c0" are BOTH preserved.
            assert_eq!(prepared[2]["type"], "function_call", "level={level}");
            assert_eq!(prepared[2]["call_id"], "c0", "level={level}");
            assert_eq!(prepared[3]["type"], "function_call_output", "level={level}");
            assert_eq!(prepared[3]["call_id"], "c0", "level={level}");
            assert_eq!(prepared[3]["output"], "new output", "level={level}");
        }
    }

    #[test]
    fn prepare_items_splits_foreign_tools_from_files_and_images() {
        let items = vec![
            Item {
                value: json!({
                    "type": "function_call",
                    "call_id": "f1",
                    "name": "read",
                    "arguments": "{}"
                }),
                model: "old-model".into(),
            },
            Item::plain(json!({
                "type": "function_call_output",
                "call_id": "f1",
                "output": [
                    {"type": "input_file", "filename": "a.pdf", "file_data": "data:application/pdf;base64,AA=="},
                    {"type": "input_image", "image_url": "data:image/png;base64,AA=="}
                ]
            })),
        ];

        // Level 1 flattens foreign tool history while keeping both PDF and image intact.
        let l1 = prepare_items(&items, "new-model", 1);
        assert_eq!(l1[0]["type"], "message");
        assert_eq!(l1[1]["type"], "message");
        assert_eq!(l1[1]["content"][1]["type"], "input_file");
        assert_eq!(l1[1]["content"][2]["type"], "input_image");

        // Level 2 omits input_file while keeping input_image.
        let l2 = prepare_items(&items, "new-model", 2);
        assert_eq!(l2[1]["content"][1]["type"], "input_text");
        assert_eq!(l2[1]["content"][2]["type"], "input_image");

        // Level 3 omits both input_file and input_image.
        let l3 = prepare_items(&items, "new-model", 3);
        assert_eq!(l3[1]["content"][1]["type"], "input_text");
        assert_eq!(l3[1]["content"][2]["type"], "input_text");
    }

    #[test]
    fn render_instructions_preserves_literal_model_in_folder_path() {
        let template = format!("Folder is /tmp/{{model}}/work. You are {MODEL_PLACEHOLDER}.");
        let rendered = render_instructions(&template, "my-model");
        assert_eq!(rendered, "Folder is /tmp/{model}/work. You are my-model.");
    }
}
