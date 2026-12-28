//! The service: messages from Telegram, and up to three tasks at once. What must
//! not get lost is in PostgreSQL, so after a restart it simply goes on.

use crate::telegram::{Message, Refused, Telegram};
use crate::{Setup, setting};
use anyhow::{Context, Result, bail};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, mpsc};
use tokio::time::sleep;
use zosima::Event;
use zosima::history::{History, Ready, Received, Report, StopOutcome, duration, is_database_down};
use zosima::tools;

const MAX_TASKS: usize = 3;
/// A restart of PostgreSQL that takes less is not worth a message.
const DATABASE_PATIENCE: Duration = Duration::from_secs(5);
/// Tell the user when the model cannot be used for longer than this.
const LONG_WAIT: Duration = Duration::from_secs(120);
/// After this many consecutive send failures while Telegram is reachable,
/// mark the message failed so later messages are not blocked forever.
const MAX_SEND_FAILURES: u32 = 4;

const COMMANDS: [(&str, &str); 5] = [
    ("new", "Start a new task"),
    ("tasks", "List the tasks, and the tokens used today"),
    ("stop", "Stop a task and its commands"),
    ("model", "Show or choose the model"),
    ("wake", "Show or cancel planned wake-ups"),
];

const HELLO: &str = "\
I am Zosima. Write what you want done.

A message goes to the newest task, also while I work on it or when it is finished. To reach \
another task, reply to one of its messages.

/new starts a new task. The old one goes on.
/tasks lists the tasks.
/stop stops a task and its commands. With several tasks: /stop NUMBER, or reply to a message of \
the task.
/model shows the models, and /model NAME chooses one.
/wake lists planned wake-ups, and /wake cancel NUMBER cancels one.
/rollback goes back to the system before the last change.";

struct Service {
    setup: Setup,
    telegram: Telegram,
    running: Mutex<BTreeMap<i64, Running>>,
    /// Update numbers currently queued for background processing, before entering `inbox`.
    pending: Mutex<VecDeque<i64>>,
    /// Sequential channel for downloading files and resolving `/model` without blocking `receive`.
    downloads: mpsc::UnboundedSender<IncomingWork>,
    /// Messages of the user that are not in PostgreSQL yet, with their updates.
    inbox: Mutex<VecDeque<(i64, Received)>>,
    /// Messages that were sent directly: the task, and Telegram's number.
    shown: Mutex<VecDeque<(i64, i64)>>,
    /// `/stop NUMBER` requests received while PostgreSQL was down, applied once it returns.
    pending_stops: Mutex<BTreeMap<i64, Instant>>,
    /// Wakes `receive` when `inbox` or `pending` drains so long-polling resumes immediately.
    saved: Notify,
    /// Wakes `manage` immediately when `inbox`, `shown`, or `pending_stops` has new work.
    inbox_ready: Notify,
    /// The time of the daily look, like "09:00".
    daily: Option<String>,
    /// Whether Telegram and PostgreSQL work.
    works: Mutex<(bool, bool)>,
}

enum IncomingWork {
    Message {
        update: i64,
        telegram_id: i64,
        reply_to: Option<i64>,
        quote: Option<String>,
        new: bool,
        text: String,
        file: Option<(String, String)>,
    },
    Model {
        update: i64,
        telegram_id: i64,
        reply_to: Option<i64>,
        rest: String,
    },
}

#[derive(Clone)]
struct Running {
    title: String,
    silent: bool,
    stop: Arc<Notify>,
}

pub async fn serve(setup: Setup) -> Result<()> {
    let address = setting("ZOSIMA_TELEGRAM", "https://api.telegram.org");
    let telegram = Telegram::open(&address, &setup.home.join(".config/zosima"))?;
    let (downloads, incoming) = mpsc::unbounded_channel();
    let service = Arc::new(Service {
        setup,
        telegram,
        running: Mutex::default(),
        pending: Mutex::default(),
        downloads,
        inbox: Mutex::default(),
        shown: Mutex::default(),
        pending_stops: Mutex::default(),
        saved: Notify::new(),
        inbox_ready: Notify::new(),
        daily: parse_daily(&setting("ZOSIMA_DAILY", "09:00")),
        works: Mutex::default(),
    });
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = service.receive() => {}
        _ = service.download_worker(incoming) => {}
        _ = service.manage() => {}
        _ = service.send() => {}
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    // Ends here without stopping the commands. They have their own systemd units,
    // and the tasks go on after the next start.
    std::process::exit(0);
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|broken| broken.into_inner())
}

/// Longer waits after each failure, so that a problem does not fill the log.
fn wait_after(failures: u32) -> Duration {
    Duration::from_secs(2u64.pow(failures.min(6)))
}

impl Service {
    /// Shows systemd what works. `zosima switch` relies on the word "Ready".
    fn report(&self, change: impl Fn(&mut (bool, bool))) {
        let mut works = lock(&self.works);
        let before = *works;
        change(&mut works);
        if *works != before {
            zosima::notify(match *works {
                (true, true) => "STATUS=Ready",
                (false, _) => "STATUS=Telegram does not work",
                (_, false) => "STATUS=PostgreSQL does not work",
            });
        }
    }

    /// Earliest Telegram update that is not yet saved in PostgreSQL.
    fn earliest_unsaved(&self) -> Option<i64> {
        let in_inbox = lock(&self.inbox).front().map(|(update, _)| *update);
        let in_pending = lock(&self.pending).front().copied();
        match (in_inbox, in_pending) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Gets the messages. The commands work here at once, without PostgreSQL
    /// and without the model.
    async fn receive(self: &Arc<Self>) {
        let mut commands_ok = match self.telegram.set_commands(&COMMANDS).await {
            Ok(()) => {
                self.report(|works| works.0 = true);
                true
            }
            Err(error) => {
                eprintln!("Telegram: {error:#}");
                false
            }
        };
        let mut next = 0;
        let mut failures = 0;
        loop {
            // Telegram keeps the messages that are not in PostgreSQL yet.
            let unsaved = self.earliest_unsaved();
            let first = unsaved.unwrap_or(next);
            let wait = unsaved.is_none() && failures == 0 && commands_ok;
            match self.telegram.updates(first, wait).await {
                Ok(updates) => {
                    failures = 0;
                    self.report(|works| works.0 = true);
                    if !commands_ok {
                        commands_ok = true;
                        if let Err(error) = self.telegram.set_commands(&COMMANDS).await {
                            eprintln!("Telegram: {error:#}");
                        }
                    }
                    for incoming in updates {
                        if incoming.update < next {
                            continue;
                        }
                        next = incoming.update + 1;
                        if let Some(message) = incoming.message {
                            self.handle(incoming.update, message).await;
                        }
                    }
                }
                Err(error) => {
                    eprintln!("Telegram: {error:#}");
                    self.report(|works| works.0 = false);
                    failures += 1;
                    sleep(wait_after(failures)).await;
                }
            }
            if self.earliest_unsaved().is_some() {
                tokio::select! {
                    _ = sleep(Duration::from_secs(2)) => {}
                    _ = self.saved.notified() => {}
                }
            }
        }
    }

    async fn handle(self: &Arc<Self>, update: i64, message: Message) {
        let text = message.text.trim();
        let command = text.strip_prefix(['/', '／']).unwrap_or_default();
        let (name, rest) = command
            .split_once(char::is_whitespace)
            .unwrap_or((command, ""));
        // Telegram may add the name of the bot: /stop@name.
        let name = name.split('@').next().unwrap_or_default().to_lowercase();
        let rest = rest.trim().to_string();
        let service = self.clone();
        match name.as_str() {
            "start" | "help" => self.tell(HELLO.into()),
            "rollback" => {
                // Not in the menu of the bot, where a wrong touch would send it.
                if !self.is_new_rollback(update) {
                    return;
                }
                tokio::spawn(async move {
                    let text = match crate::switch::rollback().await {
                        Ok(text) => text,
                        Err(error) => format!("Going back did not start: {error:#}"),
                    };
                    service.say(&text).await;
                });
            }
            "stop" => {
                tokio::spawn(async move { service.stop(&rest, message.reply_to).await });
            }
            "tasks" => {
                tokio::spawn(async move { service.list().await });
            }
            "wake" => {
                tokio::spawn(async move { service.wake(&rest).await });
            }
            "model" if rest.is_empty() => {
                tokio::spawn(async move { service.show_models().await });
            }
            // Processed in order in the background so slow downloads or gateway lookups
            // do not block /stop or /rollback, and updates stay strictly ordered.
            "model" => {
                lock(&self.pending).push_back(update);
                let _ = self.downloads.send(IncomingWork::Model {
                    update,
                    telegram_id: message.id,
                    reply_to: message.reply_to,
                    rest,
                });
            }
            _ => {
                let new = name == "new";
                let text = if new { rest } else { text.to_string() };
                if text.is_empty() && message.file.is_none() && !new {
                    return self.tell("I can read only text and files.".into());
                }
                lock(&self.pending).push_back(update);
                let _ = self.downloads.send(IncomingWork::Message {
                    update,
                    telegram_id: message.id,
                    reply_to: message.reply_to,
                    quote: message.quote,
                    new,
                    text,
                    file: message.file,
                });
            }
        }
    }

    /// Processes user messages and `/model` changes in arrival order without stalling
    /// the Telegram update loop.
    async fn download_worker(
        self: &Arc<Self>,
        mut incoming: mpsc::UnboundedReceiver<IncomingWork>,
    ) {
        while let Some(item) = incoming.recv().await {
            let (update, received) = match item {
                IncomingWork::Message {
                    update,
                    telegram_id,
                    reply_to,
                    quote,
                    new,
                    mut text,
                    file,
                } => {
                    if let Some((file, name)) = &file {
                        let note = self.save_file(telegram_id, file, name).await;
                        text = format!("{text}\n\n{note}").trim().to_string();
                    }
                    if !text.is_empty()
                        && let Some(quote) = &quote
                    {
                        let note = format!("[In reply to: {quote}]");
                        text = format!("{text}\n\n{note}").trim().to_string();
                    }
                    let received = Received {
                        telegram_id,
                        reply_to,
                        new,
                        models: None,
                        text,
                    };
                    (update, Some(received))
                }
                IncomingWork::Model {
                    update,
                    telegram_id,
                    reply_to,
                    rest,
                } => {
                    let auto = rest.eq_ignore_ascii_case("auto");
                    let models = if auto {
                        Ok(self.setup.model.clone())
                    } else {
                        self.find_models(&rest).await
                    };
                    match models {
                        Ok(models) => {
                            let received = Received {
                                telegram_id,
                                reply_to,
                                new: false,
                                text: format!("/model {}", if auto { "auto" } else { &models }),
                                models: Some(models),
                            };
                            (update, Some(received))
                        }
                        Err(error) => {
                            self.tell(format!("{error:#}"));
                            (update, None)
                        }
                    }
                }
            };
            // Push to inbox before popping from pending so earliest_unsaved never advances early.
            if let Some(received) = received {
                lock(&self.inbox).push_back((update, received));
                self.inbox_ready.notify_one();
            }
            lock(&self.pending).pop_front();
            if self.earliest_unsaved().is_none() {
                self.saved.notify_one();
            }
        }
    }

    /// Going back restarts this service. Then Telegram can send the same message
    /// again, and a second time would go back too far.
    fn is_new_rollback(&self, update: i64) -> bool {
        let folder = self.setup.home.join(".local/state/zosima");
        let file = folder.join("last-rollback");
        let update = update.to_string();
        if std::fs::read_to_string(&file).is_ok_and(|last| last == update) {
            return false;
        }
        let saved = std::fs::create_dir_all(folder).and_then(|()| std::fs::write(file, update));
        if let Err(error) = saved {
            eprintln!("cannot remember the last /rollback: {error}");
        }
        true
    }

    async fn save_file(&self, message: i64, file: &str, name: &str) -> String {
        let mut last_error = None;
        for attempt in 1..=3 {
            match self.download_and_save(message, file, name).await {
                Ok(path) => return format!("[The user sent this file: {}]", path.display()),
                Err(error) if error.is::<Refused>() => {
                    return format!(
                        "[The user sent the file \"{name}\", but it could not be downloaded: \
                         {error:#}. The limit is 20 MB.]"
                    );
                }
                Err(error) => {
                    eprintln!("download {name} (attempt {attempt}): {error:#}");
                    last_error = Some(error);
                    if attempt < 3 {
                        sleep(wait_after(attempt)).await;
                    }
                }
            }
        }
        let error = last_error.unwrap();
        format!("[The user sent the file \"{name}\", but it could not be downloaded: {error:#}.]")
    }

    async fn download_and_save(
        &self,
        message: i64,
        file: &str,
        name: &str,
    ) -> Result<std::path::PathBuf> {
        let bytes = self.telegram.download(file).await?;
        let folder = self.setup.home.join(".local/state/zosima/received");
        std::fs::create_dir_all(&folder)?;
        let name = name.replace(['/', '\0'], "_");
        let path = folder.join(format!("{message}-{name}"));
        std::fs::write(&path, bytes)?;
        Ok(path)
    }

    /// Like `say`, but without waiting for Telegram.
    fn tell(self: &Arc<Self>, text: String) {
        let service = self.clone();
        tokio::spawn(async move {
            service.say(&text).await;
        });
    }

    /// Like `say_for`, but without waiting for Telegram.
    fn tell_for(self: &Arc<Self>, task: i64, text: String) {
        let service = self.clone();
        tokio::spawn(async move { service.say_for(task, &text).await });
    }

    /// Tells the user something directly, without PostgreSQL, and remembers the
    /// sent message numbers for `task` so replies to it reach that task.
    async fn say_for(&self, task: i64, text: &str) {
        let sent = self.say(text).await;
        if !sent.is_empty() {
            lock(&self.shown).extend(sent.into_iter().map(|number| (task, number)));
            self.inbox_ready.notify_one();
        }
    }

    /// Tells the user something directly, without PostgreSQL.
    async fn say(&self, text: &str) -> Vec<i64> {
        for attempt in 1..=3 {
            match self.telegram.send(text, false).await {
                Ok(sent) => return sent,
                Err(error) if error.is::<Refused>() => {
                    eprintln!("Telegram: {error:#}");
                    return Vec::new();
                }
                Err(error) => eprintln!("Telegram: {error:#}"),
            }
            if attempt < 3 {
                sleep(wait_after(attempt)).await;
            }
        }
        Vec::new()
    }

    async fn stop(&self, number: &str, reply_to: Option<i64>) {
        let running = lock(&self.running).clone();
        let mut task = None;
        if !number.is_empty() {
            match number.trim_start_matches('#').parse::<i64>() {
                Ok(id) => task = Some(id),
                Err(_) => {
                    self.say("Write it like this: /stop 12").await;
                    return;
                }
            }
        } else if let Some(message) = reply_to {
            let search = async { self.setup.history().await?.task_of_message(message).await };
            let found = tokio::time::timeout(Duration::from_secs(3), search).await;
            task = found.ok().and_then(Result::ok).flatten();
            if task.is_none() {
                let text = format!(
                    "I cannot find the task of that message. Use /stop NUMBER.\n{}",
                    names(&running)
                );
                self.say(text.trim()).await;
                return;
            }
        }
        // Without a choice, the task that a plain message would reach.
        let default = running
            .iter()
            .rev()
            .find(|(_, task)| !task.silent)
            .or_else(|| running.iter().next_back())
            .map(|(&id, _)| id);
        let Some(id) = task.or(default) else {
            let db_ok = lock(&self.works).1
                || matches!(
                    tokio::time::timeout(Duration::from_secs(1), self.setup.history()).await,
                    Ok(Ok(_))
                );
            let text = if db_ok {
                "No task is running."
            } else {
                "PostgreSQL does not answer, so I do not know which tasks are paused. \
                 Use /stop NUMBER."
            };
            self.say(text).await;
            return;
        };
        let Some(this) = running.get(&id) else {
            // Mark the task waiting in PostgreSQL before stopping its commands, so
            // an external `zosima run` does not treat the killed command as a tool
            // error and keep going.
            let outcome = if lock(&self.works).1 {
                let stop_in_db = async { self.setup.history().await?.stop_task(id).await };
                tokio::time::timeout(Duration::from_secs(3), stop_in_db)
                    .await
                    .ok()
                    .and_then(Result::ok)
            } else {
                None
            };
            stop_commands(id).await;
            match outcome {
                Some(StopOutcome::Running) => {
                    self.say_for(id, &format!("Stopping task {id}.")).await;
                }
                Some(StopOutcome::Queued) => {
                    self.say_for(
                        id,
                        &format!("Task {id} is stopped. It had not started yet."),
                    )
                    .await;
                }
                Some(StopOutcome::Idle) => {
                    let text = format!("Task {id} is not running. {}", names(&running));
                    self.say(text.trim()).await;
                }
                None => {
                    lock(&self.pending_stops)
                        .entry(id)
                        .or_insert_with(Instant::now);
                    self.inbox_ready.notify_one();
                    let text = format!(
                        "PostgreSQL does not answer. Commands of task {id} are stopped, \
                         and it will stay stopped when PostgreSQL is back."
                    );
                    self.say(&text).await;
                }
            }
            return;
        };
        this.stop.notify_one();
        let mut others = running.clone();
        others.remove(&id);
        let text = format!("Stopping task {id}: {}\n{}", this.title, names(&others));
        self.say_for(id, text.trim()).await;
    }

    async fn all_models(&self) -> Result<Vec<String>> {
        let search = async { self.setup.gateway()?.models().await };
        let found = tokio::time::timeout(Duration::from_secs(5), search).await;
        found
            .context("it is too slow")
            .flatten()
            .context("The model gateway does not answer")
    }

    /// The models for words like "neon" or "helium flash", as the history saves
    /// them.
    async fn find_models(&self, words: &str) -> Result<String> {
        let all = self.all_models().await?;
        let mut found: Vec<&str> = Vec::new();
        for word in words.split(|c: char| c == ',' || c.is_whitespace()) {
            let word = word.to_lowercase();
            if word.is_empty() {
                continue;
            }
            // "neon" is in "x-neon" and in "x-neon-low", and means the first.
            let names = all
                .iter()
                .filter(|name| name.to_lowercase().contains(&word));
            let Some(name) = names.min_by_key(|name| name.len()) else {
                bail!(
                    "There is no model \"{word}\". These are: {}",
                    all.join(", ")
                );
            };
            if !found.contains(&name.as_str()) {
                found.push(name);
            }
        }
        if found.is_empty() {
            bail!("Write it like this: /model NAME");
        }
        Ok(found.join(","))
    }

    async fn show_models(&self) {
        let search = async { self.setup.history().await?.chosen_models().await };
        let now = match tokio::time::timeout(Duration::from_secs(5), search).await {
            Ok(Ok((chosen, task))) => {
                let new = order(chosen.as_deref().unwrap_or(&self.setup.model));
                let task = task.map(|(id, models)| format!("Task {id}: {}\n", order(&models)));
                format!("{}New tasks: {new}", task.unwrap_or_default())
            }
            _ => "PostgreSQL does not answer.".into(),
        };
        let all = match self.all_models().await {
            Ok(all) => format!("All models: {}", all.join(", ")),
            Err(error) => format!("{error:#}"),
        };
        let text = format!(
            "{now}\n\n\
             /model NAME chooses a model for this task and for new ones. A part of the name is \
             enough.\n\
             /model NAME NAME sets an order. The next one goes on when one does not work.\n\
             /model auto is the normal order: {}\n\n{all}",
            order(&self.setup.model)
        );
        self.say(&text).await;
    }

    async fn list(&self) {
        let search = async { self.setup.history().await?.overview().await };
        let text = match tokio::time::timeout(Duration::from_secs(5), search).await {
            Ok(Ok(text)) => text,
            _ => format!(
                "PostgreSQL does not answer. {}",
                names(&lock(&self.running))
            ),
        };
        self.say(&text).await;
    }

    async fn wake(&self, rest: &str) {
        let parts: Vec<&str> = rest.split_whitespace().collect();
        let text = match parts.as_slice() {
            [] => {
                let search = async { self.setup.history().await?.planned().await };
                match tokio::time::timeout(Duration::from_secs(5), search).await {
                    Ok(Ok(wakes)) if wakes.is_empty() => "No wake-ups are planned.".into(),
                    Ok(Ok(wakes)) => {
                        let mut text = String::from("Planned wake-ups:\n");
                        for wake in wakes {
                            let body: String = wake.text.chars().take(120).collect();
                            let body = body.split_whitespace().collect::<Vec<_>>().join(" ");
                            text += &format!("{} ({}): {body}\n", wake.id, wake.time);
                        }
                        text += "\nCancel one with /wake cancel NUMBER.";
                        text
                    }
                    _ => "PostgreSQL does not answer.".into(),
                }
            }
            [action, number] if action.eq_ignore_ascii_case("cancel") => {
                let Ok(id) = number.trim_start_matches('#').parse::<i64>() else {
                    self.say("Write it like this: /wake cancel 12").await;
                    return;
                };
                let cancel = async { self.setup.history().await?.cancel(id).await };
                match tokio::time::timeout(Duration::from_secs(5), cancel).await {
                    Ok(Ok(true)) => format!("Canceled wake-up {id}."),
                    Ok(Ok(false)) => format!(
                        "There is no wake-up {id}. The daily look is the setting ZOSIMA_DAILY."
                    ),
                    _ => "PostgreSQL does not answer.".into(),
                }
            }
            _ => "Write it like this: /wake or /wake cancel 12".into(),
        };
        self.say(&text).await;
    }

    /// Once a second: saves messages, starts tasks and stops them.
    async fn manage(self: &Arc<Self>) {
        let mut history = None;
        let mut broken: Option<Instant> = None;
        let mut told = false;
        let mut waiting = Vec::new();
        loop {
            let work = self.manage_once(&mut history, &mut waiting);
            let result = tokio::time::timeout(Duration::from_secs(10), work).await;
            match result.unwrap_or_else(|_| Err(anyhow::anyhow!("PostgreSQL does not answer"))) {
                Ok(()) => {
                    self.report(|works| works.1 = true);
                    if told {
                        self.tell("PostgreSQL is back. The tasks go on.".into());
                    }
                    (broken, told) = (None, false);
                }
                Err(error) => {
                    history = None;
                    self.report(|works| works.1 = false);
                    let since = *broken.get_or_insert_with(|| {
                        eprintln!("PostgreSQL: {error:#}");
                        Instant::now()
                    });
                    if !told && since.elapsed() >= DATABASE_PATIENCE {
                        told = true;
                        let text = format!(
                            "PostgreSQL does not work, so all tasks pause: {error:#}\n\
                             They go on by themselves when it is back. /stop still works."
                        );
                        self.tell(text);
                    }
                }
            }
            if broken.is_none() {
                tokio::select! {
                    _ = sleep(Duration::from_secs(1)) => {}
                    _ = self.inbox_ready.notified() => {}
                }
            } else {
                sleep(Duration::from_secs(1)).await;
            }
        }
    }

    async fn manage_once(
        self: &Arc<Self>,
        history: &mut Option<History>,
        waiting: &mut Vec<i64>,
    ) -> Result<()> {
        if history.is_none() {
            *history = Some(self.setup.history().await?);
        }
        let Some(history) = history else {
            return Ok(());
        };
        let mut drained_inbox = false;
        loop {
            // It leaves the inbox only when it is saved.
            let Some((_, message)) = lock(&self.inbox).front().cloned() else {
                break;
            };
            let folder = self.setup.home.display().to_string();
            let task = history
                .receive(&message, &folder, &self.setup.model)
                .await?;
            lock(&self.inbox).pop_front();
            drained_inbox = true;
            if message.new && message.text.is_empty() {
                self.tell("What is the new task?".into());
            }
            if let Some(models) = &message.models {
                let text = match task {
                    Some(id) => format!("Task {id} and new tasks: {}", order(models)),
                    None => format!("new tasks: {}", order(models)),
                };
                match task {
                    Some(id) => self.tell_for(id, text),
                    None => self.tell(text),
                }
            }
        }
        if drained_inbox {
            self.saved.notify_one();
        }
        loop {
            let Some((task, message)) = lock(&self.shown).front().copied() else {
                break;
            };
            history.add_sent(task, message).await?;
            lock(&self.shown).pop_front();
        }
        loop {
            let Some((id, since)) = lock(&self.pending_stops)
                .iter()
                .next()
                .map(|(&id, &since)| (id, since))
            else {
                break;
            };
            history.mark(id, "waiting", since.elapsed()).await?;
            history.stop_helpers(id).await?;
            lock(&self.pending_stops).remove(&id);
        }

        let running: Vec<i64> = lock(&self.running).keys().copied().collect();
        for id in history.waiting(&running).await? {
            if let Some(task) = lock(&self.running).get(&id) {
                task.stop.notify_one();
            }
        }

        let folder = self.setup.home.display().to_string();
        history.start_due(&folder, &self.setup.model).await?;
        if let Err(error) = history.plan_daily(self.daily.as_deref()).await {
            if is_database_down(&error) {
                return Err(error);
            }
            eprintln!("daily look: {error:#}");
        }
        // The tasks of the user come first.
        let ready = history.ready_tasks().await?;
        waiting.retain(|id| ready.iter().any(|task| task.id == *id));
        for task in ready {
            if lock(&self.running).contains_key(&task.id) {
                continue;
            }
            let is_silent = lock(&self.running).values().any(|running| running.silent);
            if task.silent && (is_silent || lock(&self.running).len() >= MAX_TASKS) {
                continue; // Its turn comes, and the user need not know.
            }
            if lock(&self.running).len() < MAX_TASKS {
                history.mark(task.id, "running", Duration::ZERO).await?;
                self.start(task);
            } else if !waiting.contains(&task.id) {
                waiting.push(task.id);
                let text = format!(
                    "Task {} waits, because {MAX_TASKS} tasks are running already.",
                    task.id
                );
                self.tell_for(task.id, text);
            }
        }
        Ok(())
    }

    fn start(self: &Arc<Self>, task: Ready) {
        let id = task.id;
        let stop = Arc::new(Notify::new());
        let running = Running {
            title: task.title.clone(),
            silent: task.silent,
            stop: stop.clone(),
        };
        lock(&self.running).insert(id, running);
        let service = self.clone();
        tokio::spawn(async move {
            let worker = service.clone();
            // In its own tokio task, so that a crash in one task stops only that one.
            let work = tokio::spawn(async move { worker.work(&task, &stop).await });
            if let Err(crash) = work.await {
                service
                    .pause(id, Some(&format!("{crash}")), Instant::now())
                    .await;
            }
            lock(&service.running).remove(&id);
        });
    }

    async fn work(self: &Arc<Self>, task: &Ready, stop: &Notify) {
        let id = task.id;
        let progress = Arc::new(Mutex::new(Progress::default()));
        let started = Instant::now();
        let ended = Arc::new(Notify::new());
        let final_line = Arc::new(Mutex::new(None::<String>));
        let mut finish_progress = FinishProgress {
            id,
            started,
            progress: progress.clone(),
            ended: ended.clone(),
            final_line: final_line.clone(),
            done: false,
        };
        if !task.silent {
            let service = self.clone();
            let progress = progress.clone();
            let ended = ended.clone();
            let final_line = final_line.clone();
            tokio::spawn(async move {
                service.show(id, &progress, &ended, &final_line).await;
            });
        }
        // Capture the stop timestamp inside the future so it is recorded before
        // `select!` drops `self.run` (which may wait up to 5 s for a command ignoring TERM).
        let (result, stopped_at) = tokio::select! {
            result = self.run(task, &progress) => (Some(result), None),
            at = async {
                stop.notified().await;
                Instant::now()
            } => (None, Some(at)),
        };
        let end = match result {
            Some(Ok(())) => "Done",
            Some(Err(error)) if is_database_down(&error) => {
                eprintln!("task {id} pauses: {error:#}");
                "Paused"
            }
            Some(Err(error)) => {
                eprintln!("task {id}: {error:#}");
                self.pause(id, Some(&format!("{error:#}")), Instant::now())
                    .await;
                "Stopped by a problem"
            }
            None => {
                let at = stopped_at.unwrap_or_else(Instant::now);
                stop_commands(id).await;
                self.tell_for(id, format!("Task {id} is stopped."));
                self.pause(id, None, at).await;
                "Stopped"
            }
        };
        finish_progress.finish(end);
    }

    async fn run(&self, ready: &Ready, progress: &Mutex<Progress>) -> Result<()> {
        let history = self.setup.history().await?;
        let task = history.open_task(ready.id).await?;
        let report = Report {
            start: if ready.old {
                format!("(This continues task {}: {})\n\n", task.id, ready.title)
            } else {
                String::new()
            },
            started: Instant::now(),
        };
        let mut agent = self
            .setup
            .agent(history, &task, false, Some(report))
            .await?;
        let (news, mut unsaid) = mpsc::unbounded_channel();
        let show = |event: Event<'_>| {
            let start = match event {
                Event::Retry { wait, .. } if wait >= LONG_WAIT => Some(" pauses"),
                Event::Switch { .. } => Some(""),
                _ => None,
            };
            let mut progress = lock(progress);
            progress.add(event);
            if let (Some(start), Some(line), false) = (start, progress.lines.back(), ready.silent) {
                let _ = news.send(format!("Task {}{start}: {line}", task.id));
            }
        };
        let tell = async {
            while let Some(text) = unsaid.recv().await {
                self.say_for(task.id, &text).await;
            }
        };
        tokio::select! {
            result = agent.run(&task, None, &show) => result.map(|_| ()),
            () = tell => Ok(()),
        }
    }

    /// Saves that the task does not run, however long PostgreSQL needs. Until
    /// then it counts as running, so that it does not start again.
    async fn pause(&self, id: i64, problem: Option<&str>, since: Instant) {
        let save = async || {
            let history = self.setup.history().await?;
            history.mark(id, "waiting", since.elapsed()).await?;
            history.stop_helpers(id).await?;
            if let Some(problem) = problem {
                let text = format!(
                    "Task {id} stopped because of a problem: {problem}\n\n\
                     Send a message to continue it."
                );
                history.send(Some(id), &text, None).await?;
            }
            anyhow::Ok(())
        };
        while let Err(error) = save().await {
            eprintln!("task {id}: {error:#}");
            sleep(Duration::from_secs(3)).await;
        }
    }

    /// Keeps one message per task up to date until the work has ended, then writes
    /// the final line into it.
    async fn show(
        &self,
        id: i64,
        progress: &Mutex<Progress>,
        ended: &Notify,
        final_line: &Mutex<Option<String>>,
    ) {
        let mut shown = String::new();
        loop {
            let done = lock(final_line).clone();
            if let Some(text) = done {
                let message = lock(progress).message;
                if let Some(message) = message {
                    self.edit_final(message, &text).await;
                }
                return;
            }
            let (message, text) = {
                let progress = lock(progress);
                (progress.message, progress.text(id))
            };
            let result = match (message, text) {
                (None, None) => self.telegram.typing().await,
                (_, Some(text)) if text == shown => Ok(()),
                (None, Some(text)) => self.telegram.send(&text, true).await.map(|sent| {
                    let number = sent.first().copied();
                    lock(progress).message = number;
                    if let Some(number) = number {
                        lock(&self.shown).push_back((id, number));
                        self.inbox_ready.notify_one();
                    }
                    shown = text;
                }),
                (Some(message), Some(text)) => {
                    let result = self.telegram.edit(message, &text).await;
                    if result.is_ok() || result.as_ref().is_err_and(|e| e.is::<Refused>()) {
                        shown = text;
                    }
                    result
                }
                (Some(_), None) => Ok(()),
            };
            if let Err(error) = result {
                eprintln!("Telegram: {error:#}");
            }
            if lock(final_line).is_some() {
                continue;
            }
            tokio::select! {
                _ = sleep(Duration::from_secs(3)) => {}
                _ = ended.notified() => {}
            }
        }
    }

    async fn edit_final(&self, message: i64, text: &str) {
        for attempt in 1..=3 {
            match self.telegram.edit(message, text).await {
                Ok(()) => return,
                Err(error) if error.is::<Refused>() => {
                    eprintln!("Telegram: {error:#}");
                    return;
                }
                Err(error) => eprintln!("Telegram: {error:#}"),
            }
            if attempt < 3 {
                sleep(wait_after(attempt)).await;
            }
        }
    }

    /// Sends what waits in PostgreSQL, in order.
    async fn send(&self) {
        let mut history = None;
        let mut failures = 0;
        let mut stuck = None;
        loop {
            match self.send_once(&mut history, &mut stuck).await {
                Ok(()) => failures = 0,
                Err(error) => {
                    history = None;
                    failures += 1;
                    if !is_database_down(&error) {
                        eprintln!("sending: {error:#}");
                    }
                    sleep(wait_after(failures)).await;
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    async fn send_once(
        &self,
        history: &mut Option<History>,
        stuck: &mut Option<(i64, u32)>,
    ) -> Result<()> {
        if history.is_none() {
            *history = Some(self.setup.history().await?);
        }
        let Some(history) = history else {
            return Ok(());
        };
        for mut message in history.unsent().await? {
            if let Some(file) = message.file.clone() {
                match self.telegram.send_file(Path::new(&file)).await {
                    Ok(number) if message.text.trim().is_empty() => {
                        history.sent(message.id, Ok(number)).await?;
                        if stuck.is_some_and(|(id, _)| id == message.id) {
                            *stuck = None;
                        }
                        continue;
                    }
                    // Save the sent file before sending the text so a retry does not upload it twice.
                    Ok(number) => {
                        history.file_sent(message.id, message.task, number).await?;
                        if stuck.is_some_and(|(id, _)| id == message.id) {
                            *stuck = None;
                        }
                    }
                    Err(error) => {
                        let give_up = error.is::<Refused>()
                            || self.should_skip_stuck(message.id, stuck).await;
                        if !give_up {
                            bail!(error);
                        }
                        let reason = format!("{error:#}");
                        eprintln!("message {}: {reason}", message.id);
                        if stuck.is_some_and(|(id, _)| id == message.id) {
                            *stuck = None;
                        }
                        if message.text.trim().is_empty() {
                            history.sent(message.id, Err(reason)).await?;
                            continue;
                        }
                        let name = Path::new(&file)
                            .file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or(file);
                        let note = format!("[The file \"{name}\" could not be sent: {reason}]");
                        message.text = format!("{}\n\n{note}", message.text.trim());
                        let partial_error = format!("file not sent (sent text only): {reason}");
                        history
                            .file_refused(message.id, &message.text, &partial_error)
                            .await?;
                    }
                }
            }
            match self.telegram.send_markdown(&message.text).await {
                Ok(numbers) => {
                    let (last, others) = numbers.split_last().context("nothing was sent")?;
                    history.sent(message.id, Ok(*last)).await?;
                    if let Some(task) = message.task {
                        for number in others {
                            history.add_sent(task, *number).await?;
                        }
                    }
                    if stuck.is_some_and(|(id, _)| id == message.id) {
                        *stuck = None;
                    }
                }
                Err(error) => {
                    let give_up =
                        error.is::<Refused>() || self.should_skip_stuck(message.id, stuck).await;
                    if !give_up {
                        bail!(error);
                    }
                    let reason = format!("{error:#}");
                    eprintln!("message {}: {reason}", message.id);
                    if stuck.is_some_and(|(id, _)| id == message.id) {
                        *stuck = None;
                    }
                    history.sent(message.id, Err(reason)).await?;
                }
            }
        }
        Ok(())
    }

    /// Counts consecutive transient failures for the first unsent message.
    /// Once it reaches `MAX_SEND_FAILURES`, checks whether Telegram itself is up:
    /// if so, returns true so this message is skipped instead of blocking all others.
    async fn should_skip_stuck(&self, id: i64, stuck: &mut Option<(i64, u32)>) -> bool {
        let count = match *stuck {
            Some((prev, n)) if prev == id => n + 1,
            _ => 1,
        };
        *stuck = Some((id, count));
        if count < MAX_SEND_FAILURES {
            return false;
        }
        if self.telegram.check().await.is_ok() {
            true
        } else {
            // Telegram itself is down: give this message fresh retries once it returns.
            *stuck = None;
            false
        }
    }
}

/// Stops all commands of a task, also those from before a restart.
async fn stop_commands(id: i64) {
    // It waits until they have ended.
    let _ = tokio::task::spawn_blocking(move || tools::stop_all(id)).await;
}

/// Validates `ZOSIMA_DAILY` (like "09:00", "09:00:00", or "no").
/// Invalid values are logged and disable the daily look instead of halting tasks.
fn parse_daily(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.eq_ignore_ascii_case("no") || raw.is_empty() {
        return None;
    }
    let valid = || -> Option<()> {
        let mut parts = raw.split(':');
        let hour: u8 = parts.next()?.parse().ok()?;
        let minute: u8 = parts.next()?.parse().ok()?;
        let second: u8 = match parts.next() {
            Some(s) => s.parse().ok()?,
            None => 0,
        };
        if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
            return None;
        }
        Some(())
    };
    if valid().is_some() {
        Some(raw.to_string())
    } else {
        eprintln!("ZOSIMA_DAILY={raw:?} is not a time like 09:00; daily look is off");
        None
    }
}

/// "one,two" for people.
fn order(models: &str) -> String {
    models.replace(',', ", then ")
}

fn names(running: &BTreeMap<i64, Running>) -> String {
    if running.is_empty() {
        return String::new();
    }
    let list: Vec<String> = running
        .iter()
        .map(|(id, task)| format!("{id} ({})", task.title))
        .collect();
    format!("Running: {}", list.join(", "))
}

/// Ensures `show` always receives a final line and exits, even if `work` panics.
struct FinishProgress {
    id: i64,
    started: Instant,
    progress: Arc<Mutex<Progress>>,
    ended: Arc<Notify>,
    final_line: Arc<Mutex<Option<String>>>,
    done: bool,
}

impl FinishProgress {
    fn finish(&mut self, end: &str) {
        if !self.done {
            self.done = true;
            let steps = lock(&self.progress).steps;
            let time = duration(self.started.elapsed());
            *lock(&self.final_line) =
                Some(format!("{end}. Task {}: {steps} steps, {time}", self.id));
            self.ended.notify_one();
        }
    }
}

impl Drop for FinishProgress {
    fn drop(&mut self) {
        self.finish("Stopped by a problem");
    }
}

/// What a task is doing, for the user.
#[derive(Default)]
struct Progress {
    message: Option<i64>,
    steps: u32,
    note: String,
    lines: VecDeque<String>,
}

impl Progress {
    fn add(&mut self, event: Event<'_>) {
        let short = |text: &str, length: usize| {
            let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
            match text.char_indices().nth(length) {
                Some((end, _)) => format!("{}…", &text[..end]),
                None => text,
            }
        };
        match event {
            Event::Note(text) => self.note = short(text, 500),
            Event::ToolStart { name, detail } => {
                self.steps += 1;
                self.lines
                    .push_back(format!("{name}: {}", short(detail, 100)));
            }
            Event::ToolEnd { ok: true, .. } => {}
            Event::ToolEnd { ok: false, .. } => {
                if let Some(line) = self.lines.back_mut() {
                    *line += " (failed)";
                }
            }
            Event::Retry { reason, wait } => self.lines.push_back(format!(
                "{}; trying again in {}",
                short(reason, 200),
                duration(wait)
            )),
            Event::Switch { reason, from, to } => self.lines.push_back(format!(
                "{from} does not work: {}. {to} goes on.",
                short(reason, 200)
            )),
        }
        while self.lines.len() > 4 {
            self.lines.pop_front();
        }
    }

    /// Nothing, while there is nothing to show yet.
    fn text(&self, id: i64) -> Option<String> {
        if self.lines.is_empty() {
            return None;
        }
        let lines: Vec<&str> = self.lines.iter().map(String::as_str).collect();
        let text = format!("Task {id}, step {}\n{}\n\n", self.steps, self.note);
        Some(format!("{}\n{}", text.trim(), lines.join("\n")))
    }
}
