//! The command line of Zosima.

use anyhow::{Context, Result, bail};
use std::io::IsTerminal;
use std::path::PathBuf;
use zosima::Event;
use zosima::agent::Agent;
use zosima::gateway::{Gateway, read_key};
use zosima::history::History;
use zosima::tools::Tools;

const HELP: &str = "\
Usage:
  zosima run [--model NAME] TASK       Do a task and print the answer
  zosima run --continue ID [MESSAGE]   Continue a task

Settings, as environment variables:
  ZOSIMA_MODEL      The model for new tasks. Default: deepseek-v4-pro
  ZOSIMA_GATEWAY    Default: http://127.0.0.1:8317/v1
  ZOSIMA_DATABASE   Default: host=/run/postgresql user=zosima dbname=zosima

The key for the gateway is in ~/.config/zosima/gateway-key.";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("run") => run(args).await,
        Some("help" | "--help" | "-h") => {
            println!("{HELP}");
            Ok(())
        }
        _ => bail!("{HELP}"),
    }
}

async fn run(args: impl Iterator<Item = String>) -> Result<()> {
    let mut args = args.peekable();
    let mut model = setting("ZOSIMA_MODEL", "deepseek-v4-pro");
    let mut old_task = None;
    while let Some(option) = args.next_if(|arg| arg.starts_with("--")) {
        let value = args
            .next()
            .with_context(|| format!("{option} needs a value"))?;
        match option.as_str() {
            "--model" => model = value,
            "--continue" => old_task = Some(value.parse().context("the task ID is a number")?),
            other => bail!("unknown option {other}\n\n{HELP}"),
        }
    }
    let message = args.collect::<Vec<_>>().join(" ");
    let message = Some(message.trim()).filter(|m| !m.is_empty());

    let home = PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?);
    let gateway = Gateway::new(
        &setting("ZOSIMA_GATEWAY", "http://127.0.0.1:8317/v1"),
        &read_key(&home.join(".config/zosima/gateway-key"))?,
    )?;
    let history = History::open(
        &setting(
            "ZOSIMA_DATABASE",
            "host=/run/postgresql user=zosima dbname=zosima",
        ),
        &setting("USER", ""),
    )
    .await?;
    let task = match (old_task, message) {
        (Some(id), _) => history.open_task(id).await?,
        (None, Some(text)) => {
            let title: String = text.chars().take(100).collect();
            let folder = std::env::current_dir()?.display().to_string();
            history.new_task(&title, &folder, &model).await?
        }
        (None, None) => bail!("what is the task?\n\n{HELP}"),
    };

    let mut agent = Agent {
        gateway,
        history,
        tools: Tools::new(task.folder.clone().into(), home.join(".local/state/zosima")),
        instructions: include_str!("system.md").replace("{folder}", &task.folder),
    };
    // Progress is for people. Another program only gets the answer.
    let watched = std::io::stderr().is_terminal();
    let show = move |event: Event<'_>| {
        if watched {
            show(event);
        }
    };
    let result = tokio::select! {
        result = agent.run(&task, message, &show) => result,
        _ = tokio::signal::ctrl_c() => Err(anyhow::anyhow!("stopped")),
    };
    match &result {
        Ok(answer) => println!("{answer}"),
        Err(_) => agent.history.set_state(&task, "waiting").await?,
    }
    if watched {
        let u = agent.history.usage(&task).await?;
        eprintln!(
            "\n[task {}; tokens: {} in, {} of them cached, {} out]\n\
             [continue with: zosima run --continue {} \"...\"]",
            task.id, u.input, u.cached, u.output, task.id
        );
    }
    result
        .map(|_| ())
        .with_context(|| format!("task {}", task.id))
}

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn show(event: Event<'_>) {
    match event {
        Event::Note(text) => eprintln!("\n{text}"),
        Event::ToolStart { name, detail } => eprintln!("\n[{name}] {detail}"),
        Event::ToolEnd { ok: true, .. } => {}
        Event::ToolEnd { ok: false, output } => {
            for line in output.lines().take(6) {
                eprintln!("  {line}");
            }
        }
        Event::Retry { reason, wait } => {
            eprintln!("\n[{reason}; trying again in {} s]", wait.as_secs())
        }
    }
}
