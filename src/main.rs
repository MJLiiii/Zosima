//! The command line of Zosima.

mod platforms;
mod serve;
mod switch;

use anyhow::{Context, Result, bail};
use serde_json::json;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use zosima::Event;
use zosima::agent::{Agent, ContextLimits, MODEL_PLACEHOLDER, Stopped};
use zosima::gateway::{Gateway, read_key};
use zosima::history::{AlreadyRunning, Delivery, History, Report, Task, is_database_down};
use zosima::tools::{self, Tools};

/// The variable that tells a run which task started it as a helper.
const PARENT: &str = "ZOSIMA_PARENT";
/// Its value inside a helper.
const NO_HELPERS: &str = "none";
/// Every request sends the index of the notes again, so it must be short.
const MAX_NOTES: usize = 10_000;

const HELP: &str = "\
Usage:
  zosima run [--model NAMES] [--sandbox] TASK  Do a task and print the answer; - reads from stdin
  zosima run --continue ID [MESSAGE]           Continue a task; - reads MESSAGE from stdin
  zosima tasks                                 Show running and recent tasks, wake-ups and tokens
  zosima send [--file PATH] [TEXT]             Send the user a message; - reads from stdin
  zosima wake TIME TEXT                        Start a task later; - reads TEXT from stdin
  zosima wake [--cancel ID]                    Show or cancel what is planned
  zosima serve                                 The service: the chats and their tasks
  zosima switch SYSTEM                         Try a built NixOS system
  zosima switch --keep | --back                Then keep it, or go back
  zosima switch --previous                     Go to the system before this one

With --sandbox, the task sees only the current folder and the internet.

Settings, as environment variables:
  ZOSIMA_MODEL      The model for new tasks. Default: deepseek-flash
                    With several (one,two), the next one goes on with the
                    task when one does not work
  ZOSIMA_DAILY      When Zosima looks at the machine by itself. Default: 09:00
                    With no, it does not
  ZOSIMA_CONTEXT    The longest conversation, in tokens. Default: 1000000
                    With prefix=limit (1000000,deepseek=128000), models that
                    start with that prefix get their own limit
  ZOSIMA_GATEWAY    Default: http://127.0.0.1:8317/v1
  ZOSIMA_DATABASE   Default: host=/run/postgresql user=zosima dbname=zosima
";

/// The platforms add their own part.
fn help() -> String {
    format!("{HELP}  {}", platforms::help())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("serve") => serve::serve(Setup::read()?).await,
        Some("run") => run(args).await,
        Some("tasks") => tasks(args).await,
        Some("send") => send(args).await,
        Some("wake") => wake(args).await,
        Some("switch") => {
            println!("{}", switch::command(args).await?);
            Ok(())
        }
        Some("guard") => switch::guard(Setup::read()?, args).await,
        Some("tool") => tool(args).await,
        Some("help" | "--help" | "-h") => {
            println!("{}", help());
            Ok(())
        }
        _ => bail!("{}", help()),
    }
}

async fn run(args: impl Iterator<Item = String>) -> Result<()> {
    let mut args = args.peekable();
    let setup = Setup::read()?;
    let mut model = None;
    let mut old_task = None;
    let mut sandbox = false;
    let mut literal = false;
    while let Some(option) = args.next_if(|arg| arg.starts_with('-') && arg != "-") {
        match option.as_str() {
            "--" => {
                literal = true;
                break;
            }
            "--help" | "-h" => {
                println!("{}", help());
                return Ok(());
            }
            "--sandbox" => sandbox = true,
            "--model" => {
                let value = args
                    .next()
                    .with_context(|| format!("{option} needs a value"))?;
                model = Some(model_list(&value)?);
            }
            "--continue" => {
                let value = args
                    .next()
                    .with_context(|| format!("{option} needs a value"))?;
                old_task = Some(value.parse().context("the task ID is a number")?);
            }
            other => bail!("unknown option {other}\n\n{}", help()),
        }
    }
    let rest: Vec<String> = args.collect();
    let from_stdin = !literal && rest.first().map(String::as_str) == Some("-");
    let message = if from_stdin {
        if rest.len() > 1 {
            bail!(
                "'-' reads the task from standard input; put options before '-' \
                 and do not pass extra text"
            );
        }
        std::io::read_to_string(std::io::stdin())?
    } else {
        rest.join(" ")
    };
    let message = Some(message.trim()).filter(|m| !m.is_empty());
    if from_stdin && message.is_none() {
        bail!("standard input is empty\n\n{}", help());
    }

    if old_task.is_some() && sandbox {
        bail!("--sandbox cannot be used with --continue; the task keeps its own sandbox setting");
    }
    if old_task.is_some() && model.is_some() {
        bail!("--model cannot be used with --continue; the task keeps its own model");
    }

    // Set by the shell tool. Then this is a helper.
    let caller_parent = match std::env::var(PARENT) {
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

    // Validate gateway configuration and install signal handlers before creating
    // or marking a task `running`, so startup failures never leave an orphaned task.
    let gateway = setup.gateway()?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = if sighup_ignored() {
        None
    } else {
        Some(signal(SignalKind::hangup())?)
    };

    let mut history = setup.history().await?;
    let task = match (old_task, message) {
        (Some(id), _) => {
            let task = history.open_task(id).await?;
            if let Some(parent) = caller_parent
                && task.parent == Some(parent)
            {
                history.take_helper_place(parent).await?;
            }
            if task.sandbox {
                check_sandbox_folder(Path::new(&task.folder), &setup.home)?;
            }
            task
        }
        (None, Some(text)) => {
            if let Some(parent) = caller_parent {
                history.take_helper_place(parent).await?;
            }
            let model = match (model, caller_parent) {
                (Some(model), _) => model,
                (None, Some(parent)) => history.models_of(parent).await?,
                (None, None) => setup.model.clone(),
            };
            let title: String = text.chars().take(100).collect();
            let folder = std::env::current_dir()?;
            if sandbox {
                check_sandbox_folder(&folder, &setup.home)?;
            }
            let folder = folder.display().to_string();
            history
                .new_task(&title, &folder, &model, caller_parent, sandbox)
                .await?
        }
        (None, None) => bail!("what is the task?\n\n{}", help()),
    };

    let is_helper = task.parent.is_some();
    let tools = match make_tools(&task, &setup.home, is_helper) {
        Ok(tools) => tools,
        Err(err) => {
            if old_task.is_none() {
                let _ = history.set_state(&task, "waiting").await;
            }
            return Err(err).with_context(|| format!("task {}", task.id));
        }
    };
    let expected_running = if old_task.is_none() {
        true
    } else if message.is_some() {
        history.set_state(&task, "running").await?;
        true
    } else {
        history.is_running(&task).await?
    };
    let mut stopped = false;
    let instructions = tokio::select! {
        text = instructions(&task, &history, &gateway, &setup.home, is_helper) => Some(text),
        _ = interrupt.recv() => { stopped = true; None }
        _ = terminate.recv() => { stopped = true; None }
        _ = async {
            match hangup.as_mut() {
                Some(sig) => { sig.recv().await; }
                None => std::future::pending::<()>().await,
            }
        } => { stopped = true; None }
    };
    let (instructions, startup_err) = match instructions {
        Some(Ok(text)) => (text, None),
        Some(Err(err)) => (String::new(), Some(err)),
        None => (String::new(), None),
    };
    let mut agent = Agent {
        gateway,
        history,
        tools,
        instructions,
        max_context: setup.max_context.clone(),
        report: None,
    };
    // Progress is for people. Another program only gets the answer.
    let watched = std::io::stderr().is_terminal();
    let show = move |event: Event<'_>| {
        if watched {
            show(event);
        }
    };
    let result = if stopped {
        Err(anyhow::Error::new(Stopped))
    } else if let Some(err) = startup_err {
        Err(err)
    } else {
        // The agent uses its own connection all the time.
        match setup.history().await {
            Err(err) => Err(err),
            Ok(mut watcher) => match agent.history.is_running(&task).await {
                Err(err) => Err(err),
                Ok(false) if expected_running => {
                    stopped = true;
                    Err(anyhow::Error::new(Stopped))
                }
                Ok(_) => {
                    let run_future = async {
                        if expected_running {
                            agent.run_while_running(&task, message, &show).await
                        } else {
                            agent.run(&task, message, &show).await
                        }
                    };
                    tokio::select! {
                        result = run_future => result,
                        _ = interrupt.recv() => { stopped = true; Err(anyhow::Error::new(Stopped)) }
                        _ = terminate.recv() => { stopped = true; Err(anyhow::Error::new(Stopped)) }
                        _ = async {
                            match hangup.as_mut() {
                                Some(sig) => { sig.recv().await; }
                                None => std::future::pending::<()>().await,
                            }
                        } => { stopped = true; Err(anyhow::Error::new(Stopped)) }
                        _ = watcher.stop_requested(task.id, expected_running) => {
                            stopped = true;
                            Err(anyhow::Error::new(Stopped))
                        }
                    }
                }
            },
        }
    };
    let is_stopped = stopped || result.as_ref().is_err_and(|e| e.is::<Stopped>());
    match &result {
        Ok(answer) => {
            if is_helper {
                // Helpers return only their final answer; clean up anything they left running.
                tools::stop_all(task.id);
            }
            println!("{answer}");
        }
        Err(error) if error.chain().any(|c| c.is::<AlreadyRunning>()) => {
            // Another process (for example, `zosima serve` after a PostgreSQL restart)
            // now holds this task's advisory lock. Exit without disturbing it.
        }
        Err(error) => {
            let mut lost = false;
            if agent.history.is_closed() {
                lost = agent
                    .history
                    .reconnect_once(Some(task.id))
                    .await
                    .is_err_and(|e| e.chain().any(|c| c.is::<AlreadyRunning>()));
            }
            let still_running = if lost {
                false
            } else {
                match agent.history.is_running(&task).await {
                    Ok(running) => running,
                    Err(_) if agent.history.is_closed() => {
                        lost = agent
                            .history
                            .reconnect_once(Some(task.id))
                            .await
                            .is_err_and(|e| e.chain().any(|c| c.is::<AlreadyRunning>()));
                        if lost {
                            false
                        } else {
                            agent.history.is_running(&task).await.unwrap_or(true)
                        }
                    }
                    Err(_) => true,
                }
            };
            if !lost && (is_stopped || still_running) {
                tools::stop_all(task.id);
                if still_running && let Err(err) = agent.history.set_state(&task, "waiting").await {
                    eprintln!("task {}: {err:#}", task.id);
                }
                if let Err(err) = agent.history.stop_helpers(task.id).await {
                    eprintln!("task {}: {err:#}", task.id);
                }
            }
            if !lost
                && !is_stopped
                && (agent.history.took_message()
                    || agent
                        .history
                        .has_unread_messages(&task)
                        .await
                        .unwrap_or(false))
            {
                let text = format!(
                    "Task {} stopped because of a problem: {error:#}\n\n\
                     Send a message to continue it.",
                    task.id
                );
                if let Err(err) = agent.history.send(Some(task.id), &text, None).await {
                    eprintln!("task {}: {err:#}", task.id);
                }
            }
        }
    }
    if watched && let Ok(u) = agent.history.usage(&task).await {
        eprintln!(
            "\n[task {}; tokens: {} in, {} of them cached, {} out]\n\
             [continue with: zosima run --continue {} \"...\"]",
            task.id, u.input, u.cached, u.output, task.id
        );
    }
    if is_stopped {
        // Wait for any in-flight process-group kill threads before exiting right away
        // so a TERM-ignoring child is not orphaned when user systemd is unavailable,
        // while a stuck blocking read (such as a pipe) still cannot hang shutdown.
        tools::wait_for_stops();
        eprintln!("Error: task {}: stopped", task.id);
        std::process::exit(1);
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
    max_context: ContextLimits,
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
            max_context: ContextLimits::parse(&setting("ZOSIMA_CONTEXT", "1000000"))?,
        })
    }

    async fn open_history() -> Result<History> {
        let database = setting(
            "ZOSIMA_DATABASE",
            "host=/run/postgresql user=zosima dbname=zosima",
        );
        History::open(&database, &setting("USER", "")).await
    }

    async fn history(&self) -> Result<History> {
        History::open(&self.database, &setting("USER", "")).await
    }

    fn gateway(&self) -> Result<Gateway> {
        let key = read_key(&self.home.join(".config/zosima/gateway-key"))?;
        Gateway::new(&self.gateway, &key)
    }

    fn prepare_tools(&self, task: &Task, is_helper: bool) -> Result<(Gateway, Tools)> {
        Ok((self.gateway()?, make_tools(task, &self.home, is_helper)?))
    }

    /// With `report`, the user gets the answer in a chat. Its text tells the model
    /// how to write there.
    async fn agent(
        &self,
        history: History,
        task: &Task,
        is_helper: bool,
        report: Option<(Report, &str)>,
    ) -> Result<Agent> {
        let (gateway, tools) = self.prepare_tools(task, is_helper)?;
        let mut instructions =
            instructions(task, &history, &gateway, &self.home, is_helper).await?;
        if let Some((_, advice)) = &report {
            instructions += include_str!("prompts/chat.md");
            instructions += advice;
        }
        Ok(Agent {
            gateway,
            history,
            tools,
            instructions,
            max_context: self.max_context.clone(),
            report: report.map(|(report, _)| report),
        })
    }
}

/// Prints the overview of tasks, planned wake-ups and today's tokens.
async fn tasks(mut args: impl Iterator<Item = String>) -> Result<()> {
    match args.next().as_deref() {
        None => {
            let history = Setup::open_history().await?;
            println!("{}", history.overview(&|_, _| None).await?);
            Ok(())
        }
        Some("--help" | "-h") => {
            println!("{}", help());
            Ok(())
        }
        Some(other) => bail!("unknown option {other}\n\n{}", help()),
    }
}

/// Leaves a message for the user. The service sends it.
async fn send(args: impl Iterator<Item = String>) -> Result<()> {
    let mut args = args.peekable();
    let mut file = None;
    let mut literal = false;
    while let Some(option) = args.next_if(|arg| arg.starts_with('-') && arg != "-") {
        match option.as_str() {
            "--" => {
                literal = true;
                break;
            }
            "--help" | "-h" => {
                println!("{}", help());
                return Ok(());
            }
            "--file" => {
                if file.is_some() {
                    bail!("only one --file can be sent at a time");
                }
                let path = args.next().context("--file needs a path")?;
                let path =
                    std::fs::canonicalize(&path).with_context(|| format!("cannot read {path}"))?;
                if !path.is_file() {
                    bail!("{} is not a file", path.display());
                }
                file = Some(path.display().to_string());
            }
            other => bail!("unknown option {other}\n\n{}", help()),
        }
    }
    let rest: Vec<String> = args.collect();
    let text = if !literal && rest.first().map(String::as_str) == Some("-") {
        if rest.len() > 1 {
            bail!(
                "'-' reads the message from standard input; put options like --file before '-' \
                 and do not pass extra text"
            );
        }
        std::io::read_to_string(std::io::stdin())?
    } else {
        rest.join(" ")
    };
    if text.trim().is_empty() && file.is_none() {
        bail!("what is the message?\n\n{}", help());
    }
    let task = match std::env::var(PARENT) {
        Err(_) => None,
        Ok(value) if value == NO_HELPERS => {
            bail!("only the main agent writes to the user; put it in your answer")
        }
        Ok(value) => Some(value.parse().with_context(|| format!("wrong {PARENT}"))?),
    };
    let mut history = Setup::open_history().await?;
    let id = history.send(task, &text, file.as_deref()).await?;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        if history.is_closed()
            && let Err(error) = history.reconnect_once(None).await
        {
            if is_database_down(&error) {
                continue;
            }
            return Err(error);
        }
        match history.was_sent(id).await {
            Ok(Delivery::Sent) => {
                println!("sent");
                return Ok(());
            }
            Ok(Delivery::TextOnly(err)) => bail!("sent text only: {err}"),
            Ok(Delivery::Pending) => {}
            Err(error) if is_database_down(&error) => continue,
            Err(error) => return Err(error),
        }
    }
    println!("not sent yet; the service sends it as soon as it can");
    Ok(())
}

/// Plans a wake-up, or shows and cancels them.
async fn wake(mut args: impl Iterator<Item = String>) -> Result<()> {
    let first = args.next();
    if matches!(first.as_deref(), Some("--help" | "-h")) {
        println!("{}", help());
        return Ok(());
    }
    let task = match std::env::var(PARENT) {
        Err(_) => None,
        Ok(value) if value == NO_HELPERS => {
            bail!("only the main agent plans wake-ups; put it in your answer")
        }
        Ok(value) => Some(value.parse().with_context(|| format!("wrong {PARENT}"))?),
    };
    let rest: Vec<String> = args.collect();
    match first.as_deref() {
        None => {
            let history = Setup::open_history().await?;
            for wake in history.planned().await? {
                println!("{} at {}: {}", wake.id, wake.time, wake.text);
            }
        }
        Some("--cancel") => {
            let id = rest
                .join(" ")
                .trim()
                .parse()
                .context("the ID is a number")?;
            let history = Setup::open_history().await?;
            if !history.cancel(id).await? {
                bail!("there is no wake-up {id}. The daily look is the setting ZOSIMA_DAILY");
            }
            println!("canceled");
        }
        Some(flag) if flag.starts_with('-') => bail!("unknown option {flag}\n\n{}", help()),
        Some(time) => {
            let text = match rest.as_slice() {
                [first, tail @ ..] if first == "--" => tail.join(" "),
                [only] if only == "-" => std::io::read_to_string(std::io::stdin())?,
                [first, ..] if first == "-" => {
                    bail!("'-' reads the task from standard input; do not pass extra text")
                }
                _ => rest.join(" "),
            };
            let text = text.trim();
            if text.is_empty() {
                bail!("what is the task?\n\n{}", help());
            }
            let history = Setup::open_history().await?;
            let wake = history.plan(time, text, task).await?;
            println!("planned as {} at {}", wake.id, wake.time);
        }
    }
    Ok(())
}

/// Reads the index of the notes, which is a part of the instructions.
/// Returns `Err` with fallback text when the file exists but cannot be read,
/// so transient read errors are not snapshotted permanently into `tasks.notes`.
fn notes(home: &Path) -> std::result::Result<String, String> {
    let text = match std::fs::read_to_string(home.join("Notes/index.md")) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok("There is no index yet.".into());
        }
        Err(error) => return Err(format!("[The index cannot be read: {error}]")),
    };
    Ok(match text.char_indices().nth(MAX_NOTES) {
        Some((end, _)) => format!(
            "{}\n[The rest is missing. The index is longer than {MAX_NOTES} letters: shorten it.]",
            &text[..end]
        ),
        None => text,
    })
}

/// True when the parent process ignored SIGHUP (for example via `nohup`), so we
/// should not override `SIG_IGN` with a handler that stops the task.
fn sighup_ignored() -> bool {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return false;
    };
    status
        .lines()
        .find_map(|line| line.strip_prefix("SigIgn:"))
        .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
        .is_some_and(|mask| (mask & 1) != 0)
}

fn check_sandbox_folder(folder: &Path, home: &Path) -> Result<()> {
    let real_folder = folder
        .canonicalize()
        .unwrap_or_else(|_| folder.to_path_buf());
    let real_home = home.canonicalize().unwrap_or_else(|_| home.to_path_buf());
    if real_home.starts_with(&real_folder) || is_protected_dir(&real_folder, &real_home) {
        bail!(
            "the sandbox can write in this folder; start it in a dedicated folder \
             below your home (not home, /tmp, a system directory, or Zosima/credential config)"
        );
    }
    Ok(())
}

fn is_protected_dir(path: &Path, home: &Path) -> bool {
    if matches!(path.to_str(), Some("/" | "/tmp" | "/home")) {
        return true;
    }
    const SYSTEM_DIRS: &[&str] = &[
        "/etc", "/var", "/run", "/nix", "/usr", "/bin", "/sbin", "/lib", "/lib64", "/dev", "/proc",
        "/sys", "/boot", "/root",
    ];
    if SYSTEM_DIRS.iter().any(|dir| path.starts_with(dir)) {
        return true;
    }
    const HOME_PROTECTED: &[&str] = &[
        ".ssh",
        ".gnupg",
        ".config/zosima",
        ".local/state/zosima",
        "Notes",
    ];
    HOME_PROTECTED.iter().any(|sub| {
        let dir = home.join(sub);
        path.starts_with(&dir) || dir.starts_with(path)
    })
}

fn make_tools(task: &Task, home: &Path, is_helper: bool) -> Result<Tools> {
    let program = std::env::current_exe()?;
    let mut logs = home.join(".local/state/zosima");
    let mut tools = if task.sandbox {
        // It may read its own logs, but no others.
        logs.push(format!("sandbox-{}", task.id));
        std::fs::create_dir_all(&logs)?;
        Tools::new(task.folder.clone().into(), logs)
            .for_task(task.id)
            .in_sandbox(program)
    } else {
        let value = if is_helper {
            NO_HELPERS.to_string()
        } else {
            task.id.to_string()
        };
        let mut tools = Tools::new(task.folder.clone().into(), logs)
            .for_task(task.id)
            .with_env(PARENT, value);
        // So that the model can use `zosima`, in this version and not another one.
        if let Some(folder) = program.parent() {
            let mut path = folder.as_os_str().to_owned();
            path.push(":");
            path.push(std::env::var_os("PATH").unwrap_or_default());
            tools = tools.with_env("PATH", path.to_string_lossy().into_owned());
        }
        tools
    };
    if is_helper {
        // Shorter than the time its own parent gives it.
        tools = tools.with_grace(Duration::from_secs(2));
    }
    Ok(tools)
}

async fn instructions(
    task: &Task,
    history: &History,
    gateway: &Gateway,
    home: &Path,
    is_helper: bool,
) -> Result<String> {
    let mut text = if task.sandbox {
        include_str!("prompts/sandbox.md").to_string()
    } else {
        let base = include_str!("prompts/system.md");
        if is_helper {
            strip_helper_section(base)
        } else {
            base.to_string()
        }
    };
    if is_helper {
        text += include_str!("prompts/helper.md");
    }
    let notes_text = if !task.sandbox && text.contains("{notes}") {
        match notes(home) {
            Ok(current) => history
                .task_notes(task, Some(&current))
                .await?
                .unwrap_or(current),
            Err(fallback) => history.task_notes(task, None).await?.unwrap_or(fallback),
        }
    } else {
        String::new()
    };
    // Without an answer, the first request to the model reports the problem.
    let models = if !task.sandbox && !is_helper && text.contains("{models}") {
        gateway.models().await.unwrap_or_default().join(", ")
    } else {
        String::new()
    };
    let task_id = task.id.to_string();
    Ok(expand_template(&text, |key| match key {
        "folder" => Some(task.folder.clone()),
        "task" => Some(task_id.clone()),
        "model" => Some(MODEL_PLACEHOLDER.to_string()),
        "models" => Some(models.clone()),
        "notes" => Some(notes_text.clone()),
        _ => None,
    }))
}

/// Removes the `Helpers:` section from `system.md` for helper agents (which cannot
/// start helpers and do not fetch `{models}`), keeping only the active model line.
fn strip_helper_section(template: &str) -> String {
    let Some(start) = template.find("\nHelpers:\n") else {
        return template.to_string();
    };
    let rest = &template[start + 1..];
    let Some(end) = rest.find("\n\n") else {
        return template.to_string();
    };
    let mut out = String::with_capacity(template.len());
    out.push_str(&template[..start]);
    out.push_str("\nYou are {model}.");
    out.push_str(&rest[end..]);
    out
}

/// Replaces `{key}` placeholders in a single pass so substituted values
/// (such as a folder path containing `{notes}`) are never expanded again.
fn expand_template(template: &str, mut lookup: impl FnMut(&str) -> Option<String>) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        if let Some(end) = after.find('}') {
            let key = &after[..end];
            if let Some(value) = lookup(key) {
                out.push_str(&value);
                rest = &after[end + 1..];
                continue;
            }
        }
        out.push('{');
        rest = after;
    }
    out.push_str(rest);
    out
}

/// Runs one tool here. This is how `read` and `edit` work in the sandbox.
async fn tool(mut args: impl Iterator<Item = String>) -> Result<()> {
    let name = args.next().context("which tool?")?;
    let arguments = std::io::read_to_string(std::io::stdin())?;
    let folder = std::env::current_dir()?;
    let output = Tools::new(folder, "/tmp".into())
        .run(&name, &arguments)
        .await;
    let output = json!({ "ok": output.ok, "text": output.text, "media": output.media });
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_helper_section_removes_helpers_and_keeps_model_line() {
        let stripped = strip_helper_section(include_str!("prompts/system.md"));
        assert!(!stripped.contains("Helpers:\n"), "{stripped}");
        assert!(!stripped.contains("{models}"), "{stripped}");
        assert!(stripped.contains("\nYou are {model}.\n"), "{stripped}");
        assert!(stripped.contains("All tasks are recorded in PostgreSQL."));
    }
}
