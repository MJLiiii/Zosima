//! Chat platforms and a model for the tests of the service.
#![allow(dead_code)] // Not every test uses everything.

pub mod discord;
pub mod telegram;

use crate::common::{answer, error, shell};
use serde_json::{Value, json};

/// Runs `run: COMMAND` and reports its output. Answers other messages at once.
pub fn model(request: &Value) -> String {
    if request["model"] == "x-bad" {
        return error(
            "403 Forbidden",
            "",
            json!({"error": {"message": "blocked"}}),
        );
    }
    let items = request["input"].as_array().unwrap();
    let text = |item: &Value| {
        item["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .to_string()
    };
    let last = items.last().unwrap();
    if last["type"] == "function_call_output" {
        let out = last["output"].as_str().unwrap();
        if let Some(next) = out.lines().find_map(|line| line.strip_prefix("NEXT: ")) {
            return shell("step-2", next);
        }
        return answer(&format!("RESULT {out}"));
    }
    let said: Vec<String> = items
        .iter()
        .filter(|i| i["role"] == "user")
        .map(text)
        .collect();
    let last = said.last().unwrap();
    if last.starts_with("[This is your daily look") {
        return shell("look", "zosima send LOOKED");
    }
    let last = match last.strip_prefix("[This is a wake-up") {
        Some(wake) => wake.rsplit_once(".]\n\n").unwrap().1,
        None => last,
    };
    match last.strip_prefix("run: ") {
        Some(command) => {
            let command = command.split("\n\n[").next().unwrap();
            shell(&format!("call-{}", items.len()), command)
        }
        None => answer(&format!("HEARD {}", said.join(" | "))),
    }
}
