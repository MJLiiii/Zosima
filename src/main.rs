//! The command line of Zosima.

mod serve;
mod switch;
mod telegram;

use anyhow::{Context, Result, bail};
use serde_json::json;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use zosima::Event;
use zosima::agent::Agent;
use zosima::gateway::{Gateway, read_key};
use zosima::history::{History, Report, Task};
use zosima::tools::{self, Tools};

/// The variable that tells a run which task started it as a helper.
const PARENT: &str = "ZOSIMA_PARENT";
/// Its value inside a helper.
const NO_HELPERS: &str = "none";

const HELP: &str = "\
Usage:
  zosima run [--model NAMES] [--sandbox] TASK  Do a task and print the answer
  zosima run --continue ID [MESSAGE]           Continue a task
  zosima send [--file PATH] [TEXT]             Send the user a message on Telegram
  zosima serve                                 The service: Telegram and its tasks
  zosima switch SYSTEM                         Try a built NixOS system
  zosima switch --keep | --back                Then keep it, or go back
  zosima switch --previous                     Go to the system before this one

With --sandbox, the task sees only the current folder and the internet.

Settings, as environment variables:
  ZOSIMA_MODEL      The model for new tasks. Default: deepseek-flash
                    With several (one,two), the next one goes on with the
                    task when one does not work
  ZOSIMA_CONTEXT    The longest conversation of the model, in tokens. Default: 1000000
  ZOSIMA_GATEWAY    Default: http://127.0.0.1:8317/v1
  ZOSIMA_DATABASE   Default: host=/run/postgresql user=zosima dbname=zosima

In ~/.config/zosima/ are the files gateway-key, telegram-token (from @BotFather)
and telegram-user (the number of the only account that may use the bot).";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("serve") => serve::serve(Setup::read()?).await,
        Some("run") => run(args).await,
        Some("send") => send(args).await,
        Some("switch") => {
            println!("{}", switch::command(args).await?);
            Ok(())
        }
        Some("guard") => switch::guard(Setup::read()?, args).await,
        Some("tool") => tool(args).await,
        Some("help" | "--help" | "-h") => {
            println!("{HELP}");
            Ok(())
        }
        _ => bail!("{HELP}"),
    }
}

async fn run(args: impl Iterator<Item = String>) -> Result<()> {
    let mut args = args.peekable();
    let setup = Setup::read()?;
    let mut model = None;
    let mut old_task = None;
    let mut sandbox = false;
    while let Some(option) = args.next_if(|arg| arg.starts_with("--")) {
        if option == "--sandbox" {
            sandbox = true;
            continue;
        }
        let value = args
            .next()
            .with_context(|| format!("{option} needs a value"))?;
        match option.as_str() {
            "--model" => model = Some(model_list(&value)?),
            "--continue" => old_task = Some(value.parse().context("the task ID is a number")?),
            other => bail!("unknown option {other}\n\n{HELP}"),
        }
    }
    let message = args.collect::<Vec<_>>().join(" ");
    let message = Some(message.trim()).filter(|m| !m.is_empty());

    // Set by the shell tool. Then this is a helper.
    let parent = match std::env::var(PARENT) {
        Err(_) => None,
        Ok(value) if value == NO_HELPERS => {
            bail!("a helper cannot start helpers; do this part yourself")
        }
        Ok(value) => Some(
            value
                .parse::<i64>()
                .with_context(|| format!("wrong {PARENT}"))?,
        ),
    };

    let history = setup.history().await?;
    if let Some(parent) = parent {
        history.take_helper_place(parent).await?;
    }
    let task = match (old_task, message) {
        (Some(id), _) => history.open_task(id).await?,
        (None, Some(text)) => {
            let model = match (model, parent) {
                (Some(model), _) => model,
                (None, Some(parent)) => history.models_of(parent).await?,
                (None, None) => setup.model.clone(),
            };
            let title: String = text.chars().take(100).collect();
            let folder = std::env::current_dir()?;
            if sandbox && setup.home.starts_with(&folder) {
                bail!("the sandbox can write in this folder; start it in a folder below your home");
            }
            let folder = folder.display().to_string();
            history
                .new_task(&title, &folder, &model, parent, sandbox)
                .await?
        }
        (None, None) => bail!("what is the task?\n\n{HELP}"),
    };

    let mut agent = setup.agent(history, &task, parent.is_some(), None).await?;
    // Progress is for people. Another program only gets the answer.
    let watched = std::io::stderr().is_terminal();
    let show = move |event: Event<'_>| {
        if watched {
            show(event);
        }
    };
    // The agent uses its own connection all the time.
    let watcher = setup.history().await?;
    let mut terminate = signal(SignalKind::terminate())?;
    let result = tokio::select! {
        result = agent.run(&task, message, &show) => result,
        _ = tokio::signal::ctrl_c() => Err(anyhow::anyhow!("stopped")),
        _ = terminate.recv() => Err(anyhow::anyhow!("stopped")),
        _ = watcher.stop_requested(task.id) => Err(anyhow::anyhow!("stopped")),
    };
    match &result {
        Ok(answer) => println!("{answer}"),
        Err(_) => {
            agent.history.set_state(&task, "waiting").await?;
            agent.history.stop_helpers(task.id).await?;
            tools::stop_all(task.id);
        }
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

/// The settings, and what a task needs to run.
struct Setup {
    home: PathBuf,
    model: String,
    gateway: String,
    database: String,
    max_context: i64,
}

impl Setup {
    fn read() -> Result<Self> {
        Ok(Self {
            home: PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?),
            model: model_list(&setting("ZOSIMA_MODEL", "deepseek-flash"))?,
            gateway: setting("ZOSIMA_GATEWAY", "http://127.0.0.1:8317/v1"),
            database: setting(
                "ZOSIMA_DATABASE",
                "host=/run/postgresql user=zosima dbname=zosima",
            ),
            max_context: setting("ZOSIMA_CONTEXT", "1000000")
                .parse()
                .context("ZOSIMA_CONTEXT is not a number")?,
        })
    }

    async fn history(&self) -> Result<History> {
        History::open(&self.database, &setting("USER", "")).await
    }

    fn gateway(&self) -> Result<Gateway> {
        let key = read_key(&self.home.join(".config/zosima/gateway-key"))?;
        Gateway::new(&self.gateway, &key)
    }

    /// With `report`, the user gets the answer on Telegram.
    async fn agent(
        &self,
        history: History,
        task: &Task,
        is_helper: bool,
        report: Option<Report>,
    ) -> Result<Agent> {
        let gateway = self.gateway()?;
        let mut instructions = instructions(task, &gateway, is_helper).await;
        if report.is_some() {
            instructions += include_str!("prompts/telegram.md");
        }
        Ok(Agent {
            gateway,
            history,
            tools: make_tools(task, &self.home, is_helper)?,
            instructions,
            max_context: self.max_context,
            report,
        })
    }
}

/// Leaves a message for the user. The service sends it.
async fn send(args: impl Iterator<Item = String>) -> Result<()> {
    let mut args = args.peekable();
    let mut file = None;
    if args.next_if(|arg| arg == "--file").is_some() {
        let path = args.next().context("--file needs a path")?;
        let path = std::fs::canonicalize(&path).with_context(|| format!("cannot read {path}"))?;
        if !path.is_file() {
            bail!("{} is not a file", path.display());
        }
        file = Some(path.display().to_string());
    }
    let text = args.collect::<Vec<_>>().join(" ");
    if text.trim().is_empty() && file.is_none() {
        bail!("what is the message?\n\n{HELP}");
    }
    let task = match std::env::var(PARENT) {
        Err(_) => None,
        Ok(value) if value == NO_HELPERS => {
            bail!("only the main agent writes to the user; put it in your answer")
        }
        Ok(value) => Some(value.parse().with_context(|| format!("wrong {PARENT}"))?),
    };
    let history = Setup::read()?.history().await?;
    let id = history.send(task, &text, file.as_deref()).await?;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        if history.was_sent(id).await? {
            println!("sent");
            return Ok(());
        }
    }
    println!("not sent yet; the service sends it as soon as it can");
    Ok(())
}

fn make_tools(task: &Task, home: &Path, is_helper: bool) -> Result<Tools> {
    let program = std::env::current_exe()?;
    let mut logs = home.join(".local/state/zosima");
    if task.sandbox {
        // It may read its own logs, but no others.
        logs.push(format!("sandbox-{}", task.id));
        std::fs::create_dir_all(&logs)?;
        return Ok(Tools::new(task.folder.clone().into(), logs)
            .for_task(task.id)
            .in_sandbox(program));
    }
    let value = if is_helper {
        NO_HELPERS.to_string()
    } else {
        task.id.to_string()
    };
    let mut tools = Tools::new(task.folder.clone().into(), logs)
        .for_task(task.id)
        .with_env(PARENT, value);
    if is_helper {
        // Shorter than the time its own parent gives it.
        tools = tools.with_grace(Duration::from_secs(2));
    }
    // So that the model can use `zosima`, in this version and not another one.
    if let Some(folder) = program.parent() {
        let mut path = folder.as_os_str().to_owned();
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap_or_default());
        tools = tools.with_env("PATH", path.to_string_lossy().into_owned());
    }
    Ok(tools)
}

async fn instructions(task: &Task, gateway: &Gateway, is_helper: bool) -> String {
    let mut text = if task.sandbox {
        include_str!("prompts/sandbox.md").to_string()
    } else {
        include_str!("prompts/system.md").to_string()
    };
    if is_helper {
        text += include_str!("prompts/helper.md");
    }
    // Without an answer, the first request to the model reports the problem.
    let models = gateway.models().await.unwrap_or_default().join(", ");
    text.replace("{folder}", &task.folder)
        .replace("{task}", &task.id.to_string())
        .replace("{models}", &models)
}

/// Runs one tool here. This is how `read` and `edit` work in the sandbox.
async fn tool(mut args: impl Iterator<Item = String>) -> Result<()> {
    let name = args.next().context("which tool?")?;
    let arguments = std::io::read_to_string(std::io::stdin())?;
    let folder = std::env::current_dir()?;
    let output = Tools::new(folder, "/tmp".into())
        .run(&name, &arguments)
        .await;
    let output = json!({ "ok": output.ok, "text": output.text, "image": output.image });
    println!("{output}");
    Ok(())
}

/// Names with commas or spaces between them, as the history saves them.
fn model_list(names: &str) -> Result<String> {
    let names = names.split(|c: char| c == ',' || c.is_whitespace());
    let names: Vec<_> = names.filter(|name| !name.is_empty()).collect();
    if names.is_empty() {
        bail!("which model?");
    }
    Ok(names.join(","))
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
        Event::Switch { reason, from, to } => {
            eprintln!("\n[{from} does not work: {reason}. {to} goes on.]")
        }
    }
}
