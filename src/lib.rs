//! Zosima, a general agent for NixOS. See docs/detailed-design.md.

pub mod agent;
pub mod gateway;
pub mod history;
pub mod tools;

use std::time::Duration;

/// What happens during a run, for whoever shows it to the user.
pub enum Event<'a> {
    /// Something the model says while it works.
    Note(&'a str),
    ToolStart {
        name: &'a str,
        detail: &'a str,
    },
    ToolEnd {
        ok: bool,
        output: &'a str,
    },
    /// The model request failed. It is sent again after `wait`.
    Retry {
        reason: &'a str,
        wait: Duration,
    },
}

pub type OnEvent<'a> = &'a (dyn Fn(Event<'_>) + Send + Sync);
