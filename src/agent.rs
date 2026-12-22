//! The loop: ask the model, run its tools, repeat until it answers.

use crate::gateway::{self, Gateway, Request, item_text};
use crate::history::{History, Task};
use crate::tools::{self, Tools};
use crate::{Event, OnEvent};
use anyhow::{Result, bail};
use serde_json::{Value, json};

/// Tell the model when the same call failed in the same way this many times.
const SAME_FAILURES: u32 = 5;

pub struct Agent {
    pub gateway: Gateway,
    pub history: History,
    pub tools: Tools,
    pub instructions: String,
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
        let mut new = interrupted_calls(&items);
        new.extend(message.map(gateway::message));
        if new.is_empty() && items.last().is_none_or(|last| last["role"] == "assistant") {
            bail!(
                "task {} is finished; give it a message to continue",
                task.id
            );
        }
        self.history.set_state(task, "running").await?;
        items.extend(self.history.add(task, new, None).await?);

        let tools = tools::definitions();
        let conversation = format!("zosima-{}", task.id);
        let mut last_failure = (String::new(), 0);
        loop {
            let request = Request {
                model: &task.model,
                instructions: &self.instructions,
                items: &items,
                tools: &tools,
                conversation: &conversation,
            };
            let reply = self.gateway.ask(&request, on).await?;
            // Saved before the tools run. After a crash, a call without a result
            // shows what was going on.
            let reply_items = self
                .history
                .add(task, reply.items, Some(&reply.usage))
                .await?;
            items.extend(reply_items.iter().cloned());

            let of_type =
                |kind: &'static str| reply_items.iter().filter(move |i| i["type"] == kind);
            let text = of_type("message")
                .map(item_text)
                .collect::<Vec<_>>()
                .join("\n\n");
            if of_type("function_call").next().is_none() {
                self.history.set_state(task, "finished").await?;
                return Ok(text);
            }
            if !text.is_empty() {
                on(Event::Note(&text));
            }

            for call in of_type("function_call") {
                let name = call["name"].as_str().unwrap_or_default();
                let arguments = call["arguments"].as_str().unwrap_or_default();
                on(Event::ToolStart {
                    name,
                    detail: &tools::describe(arguments),
                });
                let mut output = self.tools.run(name, arguments).await;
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
                let result = result(call, output.into_content());
                items.extend(self.history.add(task, vec![result], None).await?);
            }
        }
    }
}

fn result(call: &Value, output: Value) -> Value {
    json!({ "type": "function_call_output", "call_id": call["call_id"], "output": output })
}

/// Every call needs a result, also when the work was stopped in the middle.
fn interrupted_calls(items: &[Value]) -> Vec<Value> {
    let has_result = |call: &Value| {
        items
            .iter()
            .any(|i| i["type"] == "function_call_output" && i["call_id"] == call["call_id"])
    };
    // Calls run in order, so only the first one can have started.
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
        .map(|(call, text)| result(call, text.into()))
        .collect()
}
