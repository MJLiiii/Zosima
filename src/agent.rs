//! The loop: ask the model, run its tools, repeat until it answers.

use crate::gateway::{self, Gateway, Request, item_text};
use crate::history::{History, Item, Report, Task};
use crate::tools::{self, Output, Tools};
use crate::{Event, OnEvent};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::collections::VecDeque;
use tokio::task::JoinSet;

/// Tell the model when the same call failed in the same way this many times.
const SAME_FAILURES: u32 = 5;
/// Default maximum conversation length, in tokens.
const DEFAULT_CONTEXT: i64 = 1_000_000;
/// Maximum number of `read` calls started at the same time.
const MAX_PARALLEL_READS: usize = 16;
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
        let mut items = self.history.items(task).await?;
        let interrupted = interrupted_calls(&items);
        let last_meaningful = items.iter().rev().find(|i| i.value["type"] != "reasoning");
        let ended_with_assistant = last_meaningful
            .is_some_and(|i| i.value["type"] == "message" && i.value["role"] == "assistant");
        if interrupted.is_empty() && (items.is_empty() || ended_with_assistant) {
            let has_unread = self.history.has_unread_messages(task).await?;
            if message.is_none() && !has_unread {
                // It stopped between the answer and the end of the task.
                if !items.is_empty() && self.history.is_running(task).await? {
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
                    if self.report.is_some() {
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
                    self.history.send(Some(task.id), &answer, None).await?;
                }
            }
        }
        // Results come directly after their calls, so messages wait for them.
        let new = if interrupted.is_empty() {
            self.history.take_messages(task).await?
        } else {
            Vec::new()
        };
        self.history.set_state(task, "running").await?;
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
        loop {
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
            let instructions = self.instructions.replacen("{model}", model, 1);
            let sent_items = items_for_model(&items, model);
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
                Err(error)
                    if gateway::is_context_too_long(&error)
                        && !others.is_some_and(|others| {
                            self.max_context.for_model(first(others))
                                > self.max_context.for_model(model)
                        })
                        && !compacted
                        && can_compact(&items) =>
                {
                    let start = self.history.compact_overflow(task, &items).await?;
                    items = vec![Item::plain(start)];
                    compacted = true;
                    on(Event::Note(
                        "The conversation exceeded the context limit; shortened it automatically to continue.",
                    ));
                    continue;
                }
                Err(error) => {
                    if let Some(others) = others {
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
                if self.report.is_some() {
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
                            items = vec![Item::plain(start)];
                            break;
                        }
                        Err(error) => Output::text(false, format!("Error: {error:#}")),
                    }
                };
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

/// Reasoning items are encrypted or formatted for the model that made them.
/// Another model cannot use them and may reject the request, so drop foreign ones.
fn items_for_model<'a>(items: &'a [Item], model: &str) -> Vec<&'a Value> {
    items
        .iter()
        .filter(|item| {
            item.value["type"] != "reasoning" || item.model.is_empty() || item.model == model
        })
        .map(|item| &item.value)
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
