//! The loop: ask the model, run its tools, repeat until it answers.

use crate::gateway::{self, Gateway, Request, item_text};
use crate::history::{History, Report, Task};
use crate::tools::{self, Output, Tools};
use crate::{Event, OnEvent};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::collections::VecDeque;
use tokio::task::JoinSet;

/// Tell the model when the same call failed in the same way this many times.
const SAME_FAILURES: u32 = 5;

pub struct Agent {
    pub gateway: Gateway,
    pub history: History,
    pub tools: Tools,
    /// Contains `{model}`, because the model can change.
    pub instructions: String,
    /// The longest conversation that the model can read, in tokens.
    pub max_context: i64,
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
        // Results come directly after their calls, so messages wait for them.
        let new = if interrupted.is_empty() {
            self.history.take_messages(task).await?
        } else {
            Vec::new()
        };
        let last = items.last().filter(|last| last["role"] != "assistant");
        if interrupted.is_empty() && message.is_none() && new.is_empty() && last.is_none() {
            // It stopped between the answer and the end of the task.
            if let Some(answer) = items.last()
                && self.history.is_running(task).await?
            {
                let answer = item_text(answer);
                self.history
                    .finish(task, &answer, self.report.as_ref())
                    .await?;
                return Ok(answer);
            }
            bail!(
                "task {} is finished; give it a message to continue",
                task.id
            );
        }
        self.history.set_state(task, "running").await?;
        for (call, text) in interrupted {
            let item = |step| result(&call, format!("{text}\n[step {step}]").into());
            items.push(
                self.history
                    .add_numbered(task, "function_call_output", item)
                    .await?,
            );
        }
        if let Some(text) = message {
            let item = |step| gateway::message(text, step);
            items.push(self.history.add_numbered(task, "message", item).await?);
        }
        items.extend(new);

        let tools = tools::definitions();
        let conversation = format!("zosima-{}", task.id);
        let mut last_failure = (String::new(), 0);
        loop {
            items.extend(self.history.take_messages(task).await?);
            let models = self.history.models(task).await?;
            let (model, others) = match models.split_once(',') {
                Some((model, others)) => (model, Some(others)),
                None => (models.as_str(), None),
            };
            let instructions = self.instructions.replace("{model}", model);
            let request = Request {
                model,
                instructions: &instructions,
                items: &items,
                tools: &tools,
                conversation: &conversation,
                replaceable: others.is_some(),
            };
            let reply = tokio::select! {
                reply = self.gateway.ask(&request, on) => reply,
                // The user has chosen another one.
                () = self.history.models_changed(task, &models) => continue,
            };
            let reply = match (reply, others) {
                (Err(error), Some(others)) => {
                    if self.history.change_models(task, &models, others).await? {
                        on(Event::Switch {
                            reason: &format!("{error:#}"),
                            from: model,
                            to: first(others),
                        });
                    }
                    continue;
                }
                (reply, _) => reply?,
            };
            // Saved before the tools run. After a crash, a call without a result
            // shows what was going on.
            let reply_items = self
                .history
                .add(task, reply.items, Some((model, &reply.usage)))
                .await?;
            items.extend(reply_items.iter().cloned());

            let of_type =
                |kind: &'static str| reply_items.iter().filter(move |i| i["type"] == kind);
            let text = of_type("message")
                .map(item_text)
                .collect::<Vec<_>>()
                .join("\n\n");
            if of_type("function_call").next().is_none() {
                if self
                    .history
                    .finish(task, &text, self.report.as_ref())
                    .await?
                {
                    return Ok(text);
                }
                continue; // The user has sent another message.
            }
            if !text.is_empty() {
                on(Event::Note(&text));
            }

            // The next request also contains the reply.
            let size = reply.usage.input + reply.usage.output;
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
                            items = vec![start];
                            break;
                        }
                        Err(error) => Output::text(false, format!("Error: {error:#}")),
                    }
                };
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
                let near_limit = size > self.max_context * 85 / 100;
                let item = |step| {
                    output.text += &format!("\n[step {step}; conversation: {size} tokens]");
                    if near_limit {
                        output.text += &format!(
                            "\n[This is close to your limit of {} tokens. Use the context tool \
                             now. Above the limit, no request works.]",
                            self.max_context
                        );
                    }
                    result(call, output.into_content())
                };
                items.push(
                    self.history
                        .add_numbered(task, "function_call_output", item)
                        .await?,
                );
            }
        }
    }

    /// Runs the `read` calls that `calls` starts with, all at the same time. The
    /// results are in the order of the calls.
    async fn read_together(&self, calls: &[&Value]) -> VecDeque<Output> {
        let mut work = JoinSet::new();
        let reads = calls.iter().take_while(|call| call["name"] == "read");
        for (n, call) in reads.enumerate() {
            let tools = self.tools.clone();
            let arguments = call["arguments"].as_str().unwrap_or_default().to_string();
            work.spawn(async move { (n, tools.run("read", &arguments).await) });
        }
        let mut outputs = work.join_all().await;
        outputs.sort_by_key(|(n, _)| *n);
        outputs.into_iter().map(|(_, output)| output).collect()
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

/// Every call needs a result, also when the work was stopped in the middle.
fn interrupted_calls(items: &[Value]) -> Vec<(Value, &'static str)> {
    let has_result = |call: &Value| {
        items
            .iter()
            .any(|i| i["type"] == "function_call_output" && i["call_id"] == call["call_id"])
    };
    // Calls run in order, so only the first one can have started. Reads after it
    // can have started too, but they have no effect.
    let texts = std::iter::once(
        "Interrupted. This step may have had an effect, and may even still be running. \
         Check before you do it again.",
    )
    .chain(std::iter::repeat(
        "Not started, because the work was interrupted.",
    ));
    items
        .iter()
        .filter(|i| i["type"] == "function_call" && !has_result(i))
        .zip(texts)
        .map(|(call, text)| (call.clone(), text))
        .collect()
}
