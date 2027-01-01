//! The service: messages from the chats, and up to three tasks at once. What must
//! not get lost is in PostgreSQL, so after a restart it simply goes on.

use crate::platforms::{
    self, Command, Core, HOME, Incoming, PlaceGone, Platform, RateLimited, Refused, ServerError,
    Style, Ticket,
};
use crate::{Setup, setting};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::future::join_all;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout};
use zosima::Event;
use zosima::agent::Stopped;
use zosima::history::{
    AlreadyRunning, EventTime, History, Ready, ReceiveOutcome, Received, Report, StopOutcome,
    Target, duration, is_database_down,
};
use zosima::tools;

const MAX_TASKS: usize = 3;
/// A restart of PostgreSQL that takes less is not worth a message.
const DATABASE_PATIENCE: Duration = Duration::from_secs(5);
/// Tell the user when the model cannot be used for longer than this.
const LONG_WAIT: Duration = Duration::from_secs(120);
/// After this many consecutive 5xx send failures (~6 min of backoff) while the platform
/// itself is reachable, abandon the message and tell the user so it does not retry forever.
const MAX_SEND_FAILURES: u32 = 10;
/// Wait briefly after startup before running background storage maintenance.
const MAINTENANCE_DELAY: Duration = Duration::from_secs(60);
/// How often background storage maintenance runs.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(6 * 3600);
/// Keep inline media payloads in finished/waiting tasks for this long before stripping them.
const MEDIA_MAX_AGE: Duration = Duration::from_secs(3 * 86_400);
/// Keep old command logs and sandbox folders for this long.
const STATE_MAX_AGE: Duration = Duration::from_secs(14 * 86_400);
/// Keep received attachments for this long.
const RECEIVED_MAX_AGE: Duration = Duration::from_secs(30 * 86_400);
/// How often the service re-checks the daily look schedule when idle.
const DAILY_PLAN_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// How often the service checks background command logs for runaway disk growth.
const LOG_WATCH_INTERVAL: Duration = Duration::from_secs(30);
/// How long a per-task `/stop` cancels messages that were still downloading.
const RECENT_STOP_WINDOW: Duration = Duration::from_secs(3600);
/// How long an idle `/stop` cancels messages that were still downloading.
const IDLE_STOP_WINDOW: Duration = Duration::from_secs(600);

const fn command(
    name: &'static str,
    about: &'static str,
    words: Option<(&'static str, &'static str)>,
) -> Command {
    Command {
        name,
        about,
        words,
        careful: false,
    }
}

const COMMANDS: [Command; 7] = [
    command("new", "Start a new task", Some(("text", "What to do"))),
    command("tasks", "List the tasks, and the tokens used today", None),
    command(
        "stop",
        "Stop a task and its commands",
        Some(("number", "Another task than the one you would stop here")),
    ),
    command(
        "model",
        "Show or choose the model",
        Some(("name", "A model, several in order, or auto")),
    ),
    command(
        "wake",
        "Show or cancel planned wake-ups",
        Some(("action", "cancel NUMBER")),
    ),
    command("help", "Show how to reach a task, and the commands", None),
    Command {
        careful: true,
        ..command(
            "rollback",
            "Go back to the system before the last change",
            None,
        )
    },
];

/// The platform explains in between how to reach a task.
const HELLO: [&str; 2] = [
    "I am Zosima. Write what you want done.",
    "\
/tasks lists the tasks.
/stop stops a task and its commands. With several tasks: /stop NUMBER.
/model shows the models, and /model NAME chooses one.
/wake lists planned wake-ups, and /wake cancel NUMBER cancels one.
/rollback goes back to the system before the last change.",
];

/// A place on a platform.
#[derive(Clone)]
struct Chat {
    platform: Arc<dyn Platform>,
    place: String,
}

impl Chat {
    fn name(&self) -> &'static str {
        self.platform.plugin().name
    }

    fn title(&self) -> &'static str {
        self.platform.plugin().title
    }

    fn is(&self, other: &Chat) -> bool {
        (self.name(), &self.place) == (other.name(), &other.place)
    }
}

struct Service {
    setup: Setup,
    platforms: Vec<Arc<dyn Platform>>,
    running: Mutex<BTreeMap<i64, Running>>,
    /// Sequential channel for downloading files and resolving `/model` without blocking
    /// the platforms.
    downloads: mpsc::UnboundedSender<Work>,
    /// How many messages of the user are not in PostgreSQL yet.
    arriving: AtomicUsize,
    /// Those of them that wait only for PostgreSQL.
    inbox: Mutex<VecDeque<Arrived>>,
    /// Messages that were sent directly: the task, the platform and the number there.
    shown: Mutex<VecDeque<(i64, &'static str, String)>>,
    /// Where the tasks are, as far as it was needed yet.
    chats: Mutex<BTreeMap<i64, Chat>>,
    /// Held while a place is made, so that a task does not get two.
    opening: tokio::sync::Mutex<()>,
    /// `/stop NUMBER` requests received while PostgreSQL was down, applied once it returns.
    pending_stops: Mutex<BTreeMap<i64, EventTime>>,
    /// Superseded-message cancellations awaiting retry if PostgreSQL blipped right after `receive`.
    pending_cancellations: Mutex<BTreeMap<i64, EventTime>>,
    /// Recent `/stop` times per task so messages still downloading when `/stop` arrived
    /// are cancelled once saved.
    recent_stops: Mutex<BTreeMap<i64, EventTime>>,
    /// Latest `/stop` received when no task was running, to cancel in-flight downloads.
    last_idle_stop: Mutex<Option<EventTime>>,
    /// Wakes `manage` immediately when `inbox`, `shown`, or `pending_stops` has new work.
    inbox_ready: Notify,
    /// Wall-clock time when this service process started, used to recognize pre-startup
    /// replayed messages via their `date` field.
    started_at: SystemTime,
    /// The time of the daily look, like "09:00".
    daily: Option<String>,
    works: Mutex<Works>,
}

#[derive(Clone, Default, PartialEq)]
struct Works {
    /// All that are on, by their titles.
    platforms: BTreeMap<&'static str, bool>,
    database: bool,
}

impl Works {
    fn status(&self) -> String {
        let platforms = self.platforms.iter().filter(|(_, works)| !**works);
        let mut broken: Vec<&str> = platforms.map(|(title, _)| *title).collect();
        if !self.database {
            broken.push("PostgreSQL");
        }
        if broken.is_empty() {
            return "Ready".into();
        }
        format!("{}{}", crate::switch::BROKEN, broken.join(", "))
    }
}

/// A message on its way to `inbox`.
struct Work {
    chat: Chat,
    message: Incoming,
    /// The words after /model. Then it is this command.
    models: Option<String>,
    received_at: EventTime,
}

struct Arrived {
    /// Goes away only when the message is saved.
    _ticket: Ticket,
    chat: Chat,
    received: Received,
}

/// The service, as one platform sees it.
struct Listener {
    service: Arc<Service>,
    platform: Arc<dyn Platform>,
}

#[async_trait]
impl Core for Listener {
    async fn handle(&self, message: Incoming) {
        let chat = Chat {
            platform: self.platform.clone(),
            place: message.place.clone(),
        };
        self.service.handle(chat, message).await;
    }

    fn works(&self, works: bool) {
        let title = self.platform.plugin().title;
        self.service.report(|all| {
            all.platforms.insert(title, works);
        });
    }

    fn commands(&self) -> &'static [Command] {
        &COMMANDS
    }

    fn state(&self) -> PathBuf {
        self.service.setup.home.join(".local/state/zosima")
    }
}

#[derive(Default)]
struct StopState {
    /// False while `start_ready` is still in flight; true once `start()` spawns the worker.
    started: bool,
    /// True once `work()` exits `select!` (or panics) and enters shutdown cleanup.
    stopping: bool,
    stop_at: Option<EventTime>,
}

#[derive(Clone)]
struct Running {
    title: String,
    silent: bool,
    platform: Option<String>,
    stop: Arc<Notify>,
    state: Arc<Mutex<StopState>>,
}

/// Removes a provisionally inserted `running` entry if `manage_once` fails or times out
/// before spawning the worker.
struct StartingGuard<'a> {
    running: &'a Mutex<BTreeMap<i64, Running>>,
    id: Option<i64>,
}

impl<'a> StartingGuard<'a> {
    fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for StartingGuard<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            lock(self.running).remove(&id);
        }
    }
}

pub async fn serve(setup: Setup) -> Result<()> {
    let folder = setup.home.join(".config/zosima");
    let mut platforms = Vec::new();
    let mut works = Works::default();
    let mut problem = None;
    for plugin in platforms::enabled()? {
        works.platforms.insert(plugin.title, false);
        match (plugin.open)(&folder) {
            Ok(platform) => platforms.push(platform),
            Err(error) => {
                eprintln!("{}: {error:#}", plugin.title);
                problem = Some(error);
            }
        }
    }
    // One that is not set up does not stop the others.
    if let Some(problem) = problem.filter(|_| platforms.is_empty()) {
        return Err(problem);
    }
    let pending_stops = load_pending_stops(&setup.home);
    let recent_stops: BTreeMap<i64, EventTime> = pending_stops
        .iter()
        .filter(|(_, at)| at.elapsed() < RECENT_STOP_WINDOW)
        .map(|(&id, &at)| (id, at))
        .collect();
    let (downloads, incoming) = mpsc::unbounded_channel();
    let service = Arc::new(Service {
        setup,
        platforms,
        running: Mutex::default(),
        downloads,
        arriving: AtomicUsize::new(0),
        inbox: Mutex::default(),
        shown: Mutex::default(),
        chats: Mutex::default(),
        opening: tokio::sync::Mutex::default(),
        pending_stops: Mutex::new(pending_stops),
        pending_cancellations: Mutex::default(),
        recent_stops: Mutex::new(recent_stops),
        last_idle_stop: Mutex::default(),
        inbox_ready: Notify::new(),
        started_at: SystemTime::now(),
        daily: parse_daily(&setting("ZOSIMA_DAILY", "09:00")),
        works: Mutex::new(works),
    });
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = service.listen() => {}
        _ = service.download_worker(incoming) => {}
        _ = service.manage() => {}
        _ = join_all(service.platforms.iter().map(|platform| service.send(platform))) => {}
        _ = service.maintain() => {}
        _ = service.watch_logs() => {}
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
pub fn wait_after(failures: u32) -> Duration {
    Duration::from_secs(2u64.pow(failures.min(6)))
}

/// The same after a failed request, but as long as the platform wants.
fn wait_for(error: &anyhow::Error, failures: u32) -> Duration {
    error.downcast_ref::<RateLimited>().map_or_else(
        || wait_after(failures),
        |rate| rate.after.min(Duration::from_secs(60)),
    )
}

impl Service {
    /// Shows systemd what works. `zosima switch` relies on the word "Ready".
    fn report(&self, change: impl FnOnce(&mut Works)) {
        let mut works = lock(&self.works);
        let before = works.clone();
        change(&mut works);
        if *works != before {
            zosima::notify(&format!("STATUS={}", works.status()));
        }
    }

    fn platform_names(&self) -> Vec<&'static str> {
        let all = self.platforms.iter();
        all.map(|platform| platform.plugin().name).collect()
    }

    /// Gets the messages of all platforms at the same time.
    async fn listen(self: &Arc<Self>) {
        join_all(self.platforms.iter().map(|platform| async {
            let listener = Listener {
                service: self.clone(),
                platform: platform.clone(),
            };
            platform.listen(&listener).await;
        }))
        .await;
    }

    /// The commands work here at once, without PostgreSQL and without the model.
    async fn handle(self: &Arc<Self>, chat: Chat, mut message: Incoming) {
        let text = message.text.trim().to_string();
        let command = text.strip_prefix(['/', '／']).unwrap_or_default();
        let (name, rest) = command
            .split_once(char::is_whitespace)
            .unwrap_or((command, ""));
        let name = name.to_lowercase();
        let rest = rest.trim().to_string();
        let service = self.clone();
        let received_at = EventTime::from_date(message.date, self.started_at);
        let number = message.ticket.number();
        match name.as_str() {
            "start" | "help" => {
                let text = format!("{}\n\n{}\n\n{}", HELLO[0], chat.platform.usage(), HELLO[1]);
                self.tell(&chat, text);
            }
            "rollback" => {
                let saved = match self.is_new_update("last-rollback", number) {
                    SeenUpdate::Duplicate => return,
                    SeenUpdate::New { saved } => saved,
                };
                if !saved {
                    // So that a storage failure cannot replay `/rollback`.
                    chat.platform.confirm(number).await;
                }
                tokio::spawn(async move {
                    let text = match crate::switch::rollback().await {
                        Ok(text) => text,
                        Err(error) => format!("Going back did not start: {error:#}"),
                    };
                    service.say(&chat, &text).await;
                });
            }
            "stop" => {
                if matches!(
                    self.is_new_update("last-stop", number),
                    SeenUpdate::Duplicate
                ) {
                    return;
                }
                let target = message.target;
                tokio::spawn(async move { service.stop(&rest, &chat, target, received_at).await });
            }
            "tasks" => {
                tokio::spawn(async move { service.list(&chat).await });
            }
            "wake" => {
                tokio::spawn(async move { service.wake(&chat, &rest).await });
            }
            "model" if rest.is_empty() => {
                let target = message.target;
                tokio::spawn(async move { service.show_models(&chat, target).await });
            }
            // Processed in order in the background so slow downloads or gateway lookups
            // do not block /stop or /rollback, and messages stay strictly ordered.
            "model" => self.queue(Work {
                chat,
                message,
                models: Some(rest),
                received_at,
            }),
            _ => {
                let new = name == "new";
                message.text = if new { rest } else { text };
                if message.text.is_empty() && message.files.is_empty() && !new {
                    return self.tell(&chat, "I can read only text and files.".into());
                }
                if new {
                    message.target = Target::New;
                }
                self.queue(Work {
                    chat,
                    message,
                    models: None,
                    received_at,
                });
            }
        }
    }

    fn queue(&self, work: Work) {
        self.arriving.fetch_add(1, Ordering::SeqCst);
        let _ = self.downloads.send(work);
    }

    /// Processes user messages and `/model` changes in arrival order without stalling
    /// the platforms.
    async fn download_worker(self: &Arc<Self>, mut incoming: mpsc::UnboundedReceiver<Work>) {
        while let Some(work) = incoming.recv().await {
            let (chat, message) = (work.chat, work.message);
            let (text, models) = match work.models {
                None => {
                    let mut text = message.text;
                    for (n, (file, name)) in message.files.iter().enumerate() {
                        let platform = &*chat.platform;
                        // Several files of one message can have the same name.
                        let id = match n {
                            0 => message.id.clone(),
                            _ => format!("{}-{}", message.id, n + 1),
                        };
                        let note = self.save_file(platform, &id, file, name).await;
                        text = format!("{text}\n\n{note}").trim().to_string();
                    }
                    if !text.is_empty()
                        && let Some(quote) = &message.quote
                    {
                        let note = format!("[In reply to: {quote}]");
                        text = format!("{text}\n\n{note}").trim().to_string();
                    }
                    (text, None)
                }
                Some(words) => {
                    let auto = words.eq_ignore_ascii_case("auto");
                    let models = if auto {
                        Ok(self.setup.model.clone())
                    } else {
                        self.find_models(&words).await
                    };
                    match models {
                        Ok(models) => {
                            let text = format!("/model {}", if auto { "auto" } else { &models });
                            (text, Some(models))
                        }
                        Err(error) => {
                            self.tell(&chat, format!("{error:#}"));
                            self.arriving.fetch_sub(1, Ordering::SeqCst);
                            continue;
                        }
                    }
                }
            };
            let received = Received {
                platform: chat.name().into(),
                id: message.id,
                place: chat.place.clone(),
                target: message.target,
                models,
                text,
                received_at: Some(work.received_at),
            };
            lock(&self.inbox).push_back(Arrived {
                _ticket: message.ticket,
                chat,
                received,
            });
            self.inbox_ready.notify_one();
        }
    }

    /// Guards immediate commands (`/rollback`, `/stop`) against a platform replaying
    /// them after a restart while an older message was unsaved.
    fn is_new_update(&self, name: &str, update: i64) -> SeenUpdate {
        let state_dir = self.setup.home.join(".local/state/zosima");
        let primary = state_dir.join(name);
        let fallback = std::env::var_os("XDG_RUNTIME_DIR")
            .map(|dir| std::path::PathBuf::from(dir).join(format!("zosima-{name}")));
        record_seen_update(&primary, fallback.as_deref(), name, update)
    }

    async fn save_file(
        &self,
        platform: &dyn Platform,
        message: &str,
        file: &str,
        name: &str,
    ) -> String {
        let mut attempt = 1;
        let error = loop {
            match self.download_and_save(platform, message, file, name).await {
                Ok(path) => return format!("[The user sent this file: {}]", path.display()),
                Err(error) if error.is::<Refused>() => break error,
                Err(error) => {
                    eprintln!("download {name} (attempt {attempt}): {error:#}");
                    if attempt == 3 {
                        break error;
                    }
                    sleep(wait_for(&error, attempt)).await;
                    attempt += 1;
                }
            }
        };
        format!("[The user sent the file \"{name}\", but it could not be downloaded: {error:#}.]")
    }

    async fn download_and_save(
        &self,
        platform: &dyn Platform,
        message: &str,
        file: &str,
        name: &str,
    ) -> Result<std::path::PathBuf> {
        let bytes = platform.download(file).await?;
        let folder = self.setup.home.join(".local/state/zosima/received");
        let filename = safe_filename(message, name);
        tokio::task::spawn_blocking(move || -> Result<std::path::PathBuf> {
            std::fs::create_dir_all(&folder)?;
            let path = folder.join(filename);
            std::fs::write(&path, bytes)?;
            Ok(path)
        })
        .await
        .context("saving file failed")?
    }

    /// The chat of a task. Makes its place there if it has none yet.
    async fn chat_of(&self, task: i64) -> Result<Chat> {
        let known = || lock(&self.chats).get(&task).cloned();
        if let Some(chat) = known() {
            return Ok(chat);
        }
        let _one = self.opening.lock().await;
        if let Some(chat) = known() {
            return Ok(chat);
        }
        let enabled = self.platform_names();
        let (history, found) = timeout(Duration::from_secs(5), async {
            let history = self.setup.history().await?;
            let found = history.task_place(task, &enabled).await?;
            anyhow::Ok((history, found))
        })
        .await
        .context("PostgreSQL does not answer")??;
        let platform = self.platform(&found.platform)?;
        let place = match found.place {
            Some(place) => place,
            None => {
                let message = found.message.as_deref();
                match platform.open(&found.title, message).await {
                    Ok(place) => {
                        history.set_place(task, &place).await?;
                        place
                    }
                    // The user must still get what the task writes.
                    Err(error) if error.is::<Refused>() => {
                        eprintln!("the chat of task {task}: {error:#}");
                        let place = HOME.into();
                        return Ok(Chat { platform, place });
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        let chat = Chat { platform, place };
        lock(&self.chats).insert(task, chat.clone());
        Ok(chat)
    }

    /// Whether the user deleted this place. Then the task gets another one.
    async fn is_gone(&self, chat: &Chat, error: &anyhow::Error) -> bool {
        if !error.is::<PlaceGone>() || chat.place == HOME {
            return false;
        }
        let forget = async {
            let history = self.setup.history().await?;
            history.forget_place(chat.name(), &chat.place).await
        };
        match timeout(Duration::from_secs(5), forget).await {
            // Otherwise it is found again, and this happens once more.
            Ok(Ok(())) => lock(&self.chats).retain(|_, known| !known.is(chat)),
            Ok(Err(error)) => eprintln!("PostgreSQL: {error:#}"),
            Err(_) => eprintln!("PostgreSQL does not answer"),
        }
        true
    }

    fn platform(&self, name: &str) -> Result<Arc<dyn Platform>> {
        let found = self.platforms.iter().find(|p| p.plugin().name == name);
        found
            .cloned()
            .with_context(|| format!("the platform {name} is off"))
    }

    /// On every platform, outside the tasks.
    fn homes(&self) -> Vec<Chat> {
        let chat = |platform: &Arc<dyn Platform>| Chat {
            platform: platform.clone(),
            place: HOME.into(),
        };
        self.platforms.iter().map(chat).collect()
    }

    /// Like `say`, but without waiting for the platform.
    fn tell(self: &Arc<Self>, chat: &Chat, text: String) {
        let (service, chat) = (self.clone(), chat.clone());
        tokio::spawn(async move { service.say(&chat, &text).await });
    }

    /// For what matters to all tasks. One of the platforms may not work either.
    fn tell_everywhere(self: &Arc<Self>, text: &str) {
        for chat in self.homes() {
            self.tell(&chat, text.into());
        }
    }

    /// Like `say_for`, but in the chat of the task, and without waiting for it.
    fn tell_for(self: &Arc<Self>, task: i64, text: String) {
        let service = self.clone();
        tokio::spawn(async move { service.say_in_task(task, &text).await });
    }

    async fn say_in_task(&self, task: i64, text: &str) {
        let chats = match self.chat_of(task).await {
            Ok(chat) => vec![chat],
            Err(error) => {
                eprintln!("the chat of task {task}: {error:#}");
                self.homes()
            }
        };
        let all = chats.iter().map(|chat| self.say_for(task, chat, text));
        let arrived = join_all(all).await.contains(&true);
        if !arrived
            && !lock(&self.chats).contains_key(&task)
            && let Ok(chat) = self.chat_of(task).await
        {
            self.say_for(task, &chat, text).await;
        }
    }

    /// Tells the user something directly, without PostgreSQL, and remembers the
    /// sent message numbers for `task` so replies to it reach that task. Returns
    /// whether something arrived.
    async fn say_for(&self, task: i64, chat: &Chat, text: &str) -> bool {
        let sent = self.say(chat, text).await;
        let arrived = !sent.is_empty();
        if arrived {
            let sent = sent.into_iter().map(|number| (task, chat.name(), number));
            lock(&self.shown).extend(sent);
            self.inbox_ready.notify_one();
        }
        arrived
    }

    /// Tells the user something directly, without PostgreSQL. Goes on after what
    /// arrived, so retries never duplicate earlier parts.
    async fn say(&self, chat: &Chat, text: &str) -> Vec<String> {
        let mut sent = Vec::new();
        for attempt in 1..=3 {
            let send = chat
                .platform
                .send(&chat.place, text, Style::Plain, sent.len());
            let (more, error) = send.await;
            sent.extend(more);
            let Some(error) = error else { break };
            eprintln!("{}: {error:#}", chat.title());
            if error.is::<Refused>() || self.is_gone(chat, &error).await {
                break;
            }
            if attempt < 3 {
                sleep(wait_for(&error, attempt)).await;
            }
        }
        sent
    }

    fn record_pending_stop(&self, id: i64, at: EventTime) {
        let mut stops = lock(&self.pending_stops);
        if stops.get(&id).is_none_or(|prev| prev.is_at_or_before(&at)) {
            stops.insert(id, at);
            self.save_pending_stops(&stops);
        }
        drop(stops);
        self.inbox_ready.notify_one();
    }

    fn record_pending_cancellation(&self, id: i64, at: EventTime) {
        let mut stops = lock(&self.pending_cancellations);
        if stops.get(&id).is_none_or(|prev| prev.is_at_or_before(&at)) {
            stops.insert(id, at);
        }
        drop(stops);
        self.inbox_ready.notify_one();
    }

    fn clear_pending_cancellation(&self, id: i64, at: EventTime) {
        let mut stops = lock(&self.pending_cancellations);
        if stops.get(&id) == Some(&at) {
            stops.remove(&id);
        }
    }

    fn clear_pending_stop(&self, id: i64, at: EventTime) {
        let mut stops = lock(&self.pending_stops);
        if stops.get(&id) == Some(&at) {
            stops.remove(&id);
            self.save_pending_stops(&stops);
        }
    }

    fn save_pending_stops(&self, stops: &BTreeMap<i64, EventTime>) {
        let map: BTreeMap<String, f64> = stops
            .iter()
            .map(|(id, at)| (id.to_string(), at.unix_secs()))
            .collect();
        let folder = self.setup.home.join(".local/state/zosima");
        let path = folder.join("pending-stops.json");
        if map.is_empty() {
            let _ = std::fs::remove_file(&path);
            return;
        }
        let tmp = folder.join("pending-stops.json.tmp");
        let saved = std::fs::create_dir_all(&folder)
            .and_then(|()| {
                let data = serde_json::to_string(&map).unwrap_or_else(|_| "{}".into());
                std::fs::write(&tmp, data)
            })
            .and_then(|()| std::fs::rename(&tmp, &path));
        if let Err(error) = saved {
            eprintln!("cannot save pending stops: {error}");
        }
    }

    fn record_recent_stop(&self, id: i64, at: EventTime) {
        let mut stops = lock(&self.recent_stops);
        if stops.get(&id).is_none_or(|prev| prev.is_at_or_before(&at)) {
            stops.insert(id, at);
        }
        stops.retain(|_, t| t.elapsed() < RECENT_STOP_WINDOW);
    }

    fn record_idle_stop(&self, at: EventTime) {
        let mut idle = lock(&self.last_idle_stop);
        if idle.is_none_or(|prev| prev.is_at_or_before(&at)) {
            *idle = Some(at);
        }
    }

    fn active_idle_stop(&self) -> Option<EventTime> {
        let mut idle = lock(&self.last_idle_stop);
        if let Some(at) = *idle
            && at.elapsed() >= IDLE_STOP_WINDOW
        {
            *idle = None;
        }
        *idle
    }

    fn superseded_for(&self, received_at: EventTime) -> (bool, Vec<i64>) {
        let idle_superseded = self
            .active_idle_stop()
            .is_some_and(|stop_at| received_at.is_at_or_before(&stop_at));
        let mut stops = lock(&self.recent_stops);
        stops.retain(|_, t| t.elapsed() < RECENT_STOP_WINDOW);
        let tasks = if idle_superseded {
            Vec::new()
        } else {
            stops
                .iter()
                .filter(|(_, stop_at)| received_at.is_at_or_before(stop_at))
                .map(|(&id, _)| id)
                .collect()
        };
        (idle_superseded, tasks)
    }

    fn superseded_stop(&self, id: i64, received_at: EventTime) -> Option<EventTime> {
        let task_stop = {
            let mut stops = lock(&self.recent_stops);
            stops.retain(|_, t| t.elapsed() < RECENT_STOP_WINDOW);
            stops.get(&id).copied()
        };
        let idle_stop = self.active_idle_stop();
        let latest = match (task_stop, idle_stop) {
            (Some(a), Some(b)) => Some(if a.is_at_or_before(&b) { b } else { a }),
            (a, b) => a.or(b),
        };
        latest.filter(|stop_at| received_at.is_at_or_before(stop_at))
    }

    async fn stop(&self, number: &str, chat: &Chat, target: Target, stop_at: EventTime) {
        let mut task = None;
        if !number.is_empty() {
            match number.trim_start_matches('#').parse::<i64>() {
                Ok(id) => task = Some(id),
                Err(_) => {
                    self.say(chat, "Write it like this: /stop 12").await;
                    return;
                }
            }
        } else if target.is_one_task() {
            // Check in memory first, so replies to freshly sent direct messages resolve
            // immediately (even while PostgreSQL is down or before `shown` flushes).
            task = self.known_task(chat, &target);
            if task.is_none() {
                let search = async {
                    let history = self.setup.history().await?;
                    history.find_task(chat.name(), &chat.place, &target).await
                };
                let found = timeout(Duration::from_secs(3), search).await;
                task = found.ok().and_then(Result::ok).flatten();
            }
            if task.is_none() {
                let running = lock(&self.running).clone();
                let text = format!(
                    "I cannot find the task of that message. Use /stop NUMBER.\n{}",
                    names(&running)
                );
                self.say(chat, text.trim()).await;
                return;
            }
        }
        let default_running = |running: &BTreeMap<i64, Running>| {
            // Without a choice, the task that a plain message would reach.
            let of_user = || running.iter().rev().filter(|(_, task)| !task.silent);
            of_user()
                .find(|(_, task)| task.platform.as_deref() == Some(chat.name()))
                .or_else(|| of_user().next())
                .or_else(|| running.iter().next_back())
                .map(|(&id, _)| id)
        };
        // Snapshot after any DB lookup above so newly started or finished tasks are seen.
        let mut running = lock(&self.running).clone();
        let mut id = task.or_else(|| default_running(&running));
        if id.is_none() {
            let has_arriving = self.arriving.load(Ordering::SeqCst) > 0;
            if has_arriving {
                self.record_idle_stop(stop_at);
            }
            let ready_lookup = tokio::time::timeout(Duration::from_secs(2), async {
                self.setup.history().await?.ready_tasks().await
            })
            .await;
            // Re-snapshot after the async DB lookup so tasks started in the meantime are seen.
            running = lock(&self.running).clone();
            match ready_lookup {
                Ok(Ok(ready)) => {
                    id = default_running(&running).or_else(|| {
                        let of_user = || ready.iter().rev().filter(|t| !t.silent);
                        of_user()
                            .find(|t| t.platform.as_deref() == Some(chat.name()))
                            .or_else(|| of_user().next())
                            .or_else(|| ready.last())
                            .map(|t| t.id)
                    });
                    if id.is_none() {
                        let text = if has_arriving {
                            "No task is running. Any message still arriving will be stopped."
                        } else {
                            "No task is running."
                        };
                        self.say(chat, text).await;
                        return;
                    }
                }
                _ => {
                    id = default_running(&running);
                    if id.is_none() {
                        let text = if has_arriving {
                            "PostgreSQL does not answer, so I do not know which tasks are paused. \
                             Any message still arriving will be stopped. Use /stop NUMBER for an \
                             existing task."
                        } else {
                            "PostgreSQL does not answer, so I do not know which tasks are paused. \
                             Use /stop NUMBER."
                        };
                        self.say(chat, text).await;
                        return;
                    }
                }
            }
        }
        let id = id.expect("task ID resolved above");
        self.record_recent_stop(id, stop_at);
        let Some(this) = running.get(&id) else {
            // Mark the task waiting in PostgreSQL before stopping its commands, so
            // an external `zosima run` does not treat the killed command as a tool
            // error and keep going. Use a shorter timeout if PG was recently down.
            let db_timeout = if lock(&self.works).database {
                Duration::from_secs(3)
            } else {
                Duration::from_secs(1)
            };
            let stop_in_db = async {
                self.setup
                    .history()
                    .await?
                    .stop_task(id, stop_at.elapsed())
                    .await
            };
            let outcome = tokio::time::timeout(db_timeout, stop_in_db)
                .await
                .ok()
                .and_then(Result::ok);
            stop_commands(id).await;
            match outcome {
                Some(StopOutcome::Running) => {
                    self.say_for(id, chat, &format!("Stopping task {id}."))
                        .await;
                }
                Some(StopOutcome::Queued) => {
                    self.say_for(
                        id,
                        chat,
                        &format!("Task {id} is stopped. It had not started yet."),
                    )
                    .await;
                }
                Some(StopOutcome::Idle) => {
                    let text = format!("Task {id} is not running. {}", names(&running));
                    self.say(chat, text.trim()).await;
                }
                None => {
                    self.record_pending_stop(id, stop_at);
                    let text = format!(
                        "PostgreSQL does not answer. Commands of task {id} are stopped, \
                         and it will stay stopped when PostgreSQL is back."
                    );
                    self.say(chat, &text).await;
                }
            }
            return;
        };
        let should_persist = {
            let mut state = lock(&this.state);
            if state
                .stop_at
                .is_none_or(|prev| prev.is_at_or_before(&stop_at))
            {
                state.stop_at = Some(stop_at);
            }
            !state.started || state.stopping
        };
        // If `start_ready` is still in flight or `work()` is already shutting down,
        // persist this stop so a timed-out `start_ready` or a second `/stop` during
        // shutdown cannot lose the newer stop timestamp.
        if should_persist {
            self.record_pending_stop(id, stop_at);
        }
        this.stop.notify_one();
        let mut others = running.clone();
        others.remove(&id);
        let text = format!("Stopping task {id}: {}\n{}", this.title, names(&others));
        self.say_for(id, chat, text.trim()).await;
    }

    /// The task that a message was for, as far as it is known without PostgreSQL.
    fn known_task(&self, chat: &Chat, target: &Target) -> Option<i64> {
        match target {
            Target::Reply(number) => lock(&self.shown)
                .iter()
                .rev()
                .find(|(_, platform, known)| *platform == chat.name() && known == number)
                .map(|(task, ..)| *task),
            Target::Place => lock(&self.chats)
                .iter()
                .rev()
                .find(|(_, known)| known.is(chat))
                .map(|(&task, _)| task),
            Target::Newest | Target::New => None,
        }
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

    async fn show_models(&self, chat: &Chat, target: Target) {
        // A reply has no meaning here.
        let (target, scope) = match target {
            Target::Reply(_) | Target::Newest => (Target::Newest, "this task and for new ones"),
            Target::Place => (target, "this task"),
            Target::New => (target, "new tasks"),
        };
        let search = async {
            let history = self.setup.history().await?;
            history
                .chosen_models(chat.name(), &chat.place, &target)
                .await
        };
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
             /model NAME chooses a model for {scope}. A part of the name is enough.\n\
             /model NAME NAME sets an order. The next one goes on when one does not work.\n\
             /model auto is the normal order: {}\n\n{all}",
            order(&self.setup.model)
        );
        self.say(chat, &text).await;
    }

    async fn list(&self, chat: &Chat) {
        let link = |platform: &str, place: &str| {
            let here = platform == chat.name();
            here.then(|| chat.platform.link(place)).flatten()
        };
        let search = async { self.setup.history().await?.overview(&link).await };
        let text = match tokio::time::timeout(Duration::from_secs(5), search).await {
            Ok(Ok(text)) => text,
            _ => format!(
                "PostgreSQL does not answer. {}",
                names(&lock(&self.running))
            ),
        };
        self.say(chat, &text).await;
    }

    async fn wake(&self, chat: &Chat, rest: &str) {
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
                    self.say(chat, "Write it like this: /wake cancel 12").await;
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
        self.say(chat, &text).await;
    }

    /// Once a second: saves messages, starts tasks and stops them.
    async fn manage(self: &Arc<Self>) {
        let mut history = None;
        let mut broken: Option<Instant> = None;
        let mut told = false;
        let mut waiting = Vec::new();
        let mut last_daily_plan: Option<Instant> = None;
        loop {
            let work = self.manage_once(&mut history, &mut waiting, &mut last_daily_plan);
            let result = tokio::time::timeout(Duration::from_secs(10), work).await;
            match result.unwrap_or_else(|_| Err(anyhow::anyhow!("PostgreSQL does not answer"))) {
                Ok(()) => {
                    self.report(|works| works.database = true);
                    if told {
                        self.tell_everywhere("PostgreSQL is back. The tasks go on.");
                    }
                    (broken, told) = (None, false);
                }
                Err(error) => {
                    history = None;
                    self.report(|works| works.database = false);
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
                        self.tell_everywhere(&text);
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
        last_daily_plan: &mut Option<Instant>,
    ) -> Result<()> {
        let just_connected = history.is_none();
        if just_connected {
            *history = Some(self.setup.history().await?);
        }
        let Some(history) = history else {
            return Ok(());
        };
        // Flush direct-sent message IDs before draining `inbox` so replies (including
        // reply-scoped `/model`) to freshly sent progress/status messages find their task.
        loop {
            let Some((task, platform, message)) = lock(&self.shown).front().cloned() else {
                break;
            };
            history.add_sent(task, platform, &message).await?;
            lock(&self.shown).pop_front();
        }
        loop {
            // It leaves the inbox only when it is saved.
            let first = lock(&self.inbox)
                .front()
                .map(|arrived| (arrived.chat.clone(), arrived.received.clone()));
            let Some((chat, message)) = first else { break };
            let folder = self.setup.home.display().to_string();
            let (superseded_all, superseded_tasks) = match message.received_at {
                Some(received_at) if message.models.is_none() => self.superseded_for(received_at),
                _ => (false, Vec::new()),
            };
            let (outcome, was_superseded) = history
                .receive_with_stops(
                    &message,
                    &folder,
                    &self.setup.model,
                    superseded_all,
                    &superseded_tasks,
                )
                .await?;
            lock(&self.inbox).pop_front();
            self.arriving.fetch_sub(1, Ordering::SeqCst);
            match outcome {
                ReceiveOutcome::Duplicate => {}
                ReceiveOutcome::UnknownReply => {
                    let text = "I do not know which task that message belongs to.";
                    self.tell(&chat, text.into());
                }
                ReceiveOutcome::Saved(task) => {
                    if !was_superseded
                        && let Some(id) = task
                        && message.models.is_none()
                        && let Some(received_at) = message.received_at
                        && let Some(stop_at) = self.superseded_stop(id, received_at)
                    {
                        self.record_pending_cancellation(id, stop_at);
                    }
                    if message.target == Target::New && message.text.is_empty() {
                        self.tell(&chat, "What is the new task?".into());
                    }
                    if let Some(models) = &message.models {
                        let text = match task {
                            Some(id) if message.target.is_one_task() => {
                                format!("Task {id}: {}", order(models))
                            }
                            Some(id) => format!("Task {id} and new tasks: {}", order(models)),
                            None => format!("new tasks: {}", order(models)),
                        };
                        match task {
                            Some(id) => self.tell_for(id, text),
                            None => self.tell(&chat, text),
                        }
                    }
                }
            }
        }
        loop {
            let Some((id, since)) = lock(&self.pending_cancellations)
                .iter()
                .next()
                .map(|(&id, &since)| (id, since))
            else {
                break;
            };
            history
                .cancel_superseded_message(id, since.elapsed())
                .await?;
            self.clear_pending_cancellation(id, since);
        }
        loop {
            let Some((id, since)) = lock(&self.pending_stops)
                .iter()
                .next()
                .map(|(&id, &since)| (id, since))
            else {
                break;
            };
            history.stop_pending(id, since.elapsed()).await?;
            self.clear_pending_stop(id, since);
        }

        let running: Vec<i64> = lock(&self.running).keys().copied().collect();
        for (id, ago) in history.waiting(&running).await? {
            if let Some(task) = lock(&self.running).get(&id) {
                let mut state = lock(&task.state);
                if state.stop_at.is_none() {
                    state.stop_at = Some(EventTime::from_ago(ago));
                }
                drop(state);
                task.stop.notify_one();
            }
        }

        let folder = self.setup.home.display().to_string();
        let started_due = history.start_due(&folder, &self.setup.model).await?;
        let due_for_daily_plan = just_connected
            || started_due > 0
            || last_daily_plan.is_none_or(|t| t.elapsed() >= DAILY_PLAN_INTERVAL);
        if due_for_daily_plan {
            match history.plan_daily(self.daily.as_deref()).await {
                Ok(()) => *last_daily_plan = Some(Instant::now()),
                Err(error) if is_database_down(&error) => return Err(error),
                Err(error) => {
                    *last_daily_plan = Some(Instant::now());
                    eprintln!("daily look: {error:#}");
                }
            }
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
                let stop = Arc::new(Notify::new());
                let state = Arc::new(Mutex::new(StopState::default()));
                let running = Running {
                    title: task.title.clone(),
                    silent: task.silent,
                    platform: task.platform.clone(),
                    stop: stop.clone(),
                    state: state.clone(),
                };
                // Register before marking `running` in PostgreSQL so a concurrent
                // `/stop ID` always hits `stop` instead of racing with startup.
                lock(&self.running).insert(task.id, running);
                let mut guard = StartingGuard {
                    running: &self.running,
                    id: Some(task.id),
                };
                if history.start_ready(task.id).await? {
                    lock(&state).started = true;
                    guard.disarm();
                    self.start(task, stop, state);
                }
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

    fn start(self: &Arc<Self>, task: Ready, stop: Arc<Notify>, state: Arc<Mutex<StopState>>) {
        let id = task.id;
        let service = self.clone();
        tokio::spawn(async move {
            let worker = service.clone();
            let worker_state = state.clone();
            // In its own tokio task, so that a crash in one task stops only that one.
            let work = tokio::spawn(async move { worker.work(&task, &stop, &worker_state).await });
            if let Err(crash) = work.await {
                let stop_time = {
                    let mut s = lock(&state);
                    s.stopping = true;
                    s.stop_at
                };
                if let Some(at) = stop_time {
                    service.record_pending_stop(id, at);
                }
                stop_commands(id).await;
                service
                    .pause(
                        id,
                        Some(&format!("{crash}")),
                        stop_time.unwrap_or_else(EventTime::now),
                    )
                    .await;
            }
            lock(&service.running).remove(&id);
        });
    }

    async fn work(self: &Arc<Self>, task: &Ready, stop: &Notify, state: &Mutex<StopState>) {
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
            result = self.run(task, &progress) => {
                let mut s = lock(state);
                s.stopping = true;
                (Some(result), s.stop_at)
            }
            at = async {
                stop.notified().await;
                let mut s = lock(state);
                s.stopping = true;
                s.stop_at.unwrap_or_else(EventTime::now)
            } => (None, Some(at)),
        };
        let finish_stop = async |mut stop_time: EventTime, finish_progress: &mut FinishProgress| {
            self.record_pending_stop(id, stop_time);
            stop_commands(id).await;
            finish_progress.finish("Stopped");
            self.tell_for(id, format!("Task {id} is stopped."));
            loop {
                self.pause(id, None, stop_time).await;
                self.clear_pending_stop(id, stop_time);
                let latest = lock(state).stop_at;
                if let Some(newer) = latest
                    && newer != stop_time
                    && stop_time.is_at_or_before(&newer)
                {
                    stop_time = newer;
                    self.record_pending_stop(id, stop_time);
                    stop_commands(id).await;
                    continue;
                }
                break;
            }
        };
        match result {
            Some(Ok(())) => {
                if let Some(at) = stopped_at {
                    // A `/stop` raced right as the task finished: persist the stop
                    // first, then kill any background commands so pre-stop unread
                    // messages stay cancelled even across a restart.
                    self.record_pending_stop(id, at);
                    stop_commands(id).await;
                }
                finish_progress.finish("Done");
            }
            Some(Err(error)) if error.chain().any(|c| c.is::<AlreadyRunning>()) => {
                // Another process (such as `zosima run --continue`) grabbed the
                // advisory lock first. Exit quietly without pausing or killing it.
                eprintln!("task {id}: {error:#}");
                finish_progress.finish("Already running");
            }
            Some(Err(error)) if error.is::<Stopped>() => {
                if let Some(at) = stopped_at {
                    self.record_pending_stop(id, at);
                }
                stop_commands(id).await;
                finish_progress.finish("Stopped");
                if let Ok(history) = self.setup.history().await {
                    let _ = history.stop_helpers(id).await;
                }
                self.tell_for(id, format!("Task {id} is stopped."));
            }
            Some(Err(error)) if is_database_down(&error) => {
                if let Some(at) = stopped_at {
                    finish_stop(at, &mut finish_progress).await;
                } else {
                    eprintln!("task {id} pauses: {error:#}");
                    finish_progress.finish("Paused");
                }
            }
            Some(Err(error)) => {
                eprintln!("task {id}: {error:#}");
                if let Some(at) = stopped_at {
                    self.record_pending_stop(id, at);
                }
                stop_commands(id).await;
                finish_progress.finish("Stopped by a problem");
                self.pause(
                    id,
                    Some(&format!("{error:#}")),
                    stopped_at.unwrap_or_else(EventTime::now),
                )
                .await;
            }
            None => {
                finish_stop(
                    stopped_at.unwrap_or_else(EventTime::now),
                    &mut finish_progress,
                )
                .await;
            }
        }
    }

    async fn run(self: &Arc<Self>, ready: &Ready, progress: &Mutex<Progress>) -> Result<()> {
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
        let place = history.task_place(task.id, &self.platform_names()).await?;
        let advice = self.platform(&place.platform)?.advice();
        let mut agent = self
            .setup
            .agent(history, &task, false, Some((report, advice)))
            .await?;
        if !agent.history.is_running(&task).await? {
            bail!(Stopped);
        }
        let (news, mut unsaid) = mpsc::unbounded_channel();
        let show = |event: Event<'_>| {
            match event {
                Event::Retry { reason, wait } => {
                    eprintln!("task {}: retry in {}: {reason}", task.id, duration(wait));
                }
                Event::Switch { reason, from, to } => {
                    eprintln!("task {}: switching from {from} to {to}: {reason}", task.id);
                }
                _ => {}
            }
            let mut progress = lock(progress);
            let alert = progress.add(event);
            if let (Some(start), Some(line), false) = (alert, progress.lines.back(), ready.silent) {
                let _ = news.send(format!("Task {}{start}: {line}", task.id));
            }
        };
        // Spawned separately so in-flight switch/retry notices are not cancelled
        // when `agent.run` exits quickly on a fallback model.
        let service = self.clone();
        let task_id = task.id;
        tokio::spawn(async move {
            while let Some(text) = unsaid.recv().await {
                service.say_in_task(task_id, &text).await;
            }
        });
        agent
            .run_while_running(&task, None, &show)
            .await
            .map(|_| ())
    }

    /// Saves that the task does not run, however long PostgreSQL needs. Until
    /// then it counts as running, so that it does not start again.
    async fn pause(&self, id: i64, problem: Option<&str>, since: EventTime) {
        let save = async || {
            let history = self.setup.history().await?;
            if problem.is_none() {
                history.mark_stopped(id, since.elapsed()).await?;
            } else {
                history.mark(id, "waiting", since.elapsed()).await?;
            }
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
        let mut message: Option<(Chat, String)> = None;
        loop {
            let done = lock(final_line).clone();
            if let Some(text) = done {
                if let Some((chat, message)) = &message {
                    self.edit_final(chat, message, &text).await;
                }
                return;
            }
            let text = lock(progress).text(id);
            let mut used = message.as_ref().map(|(chat, _)| chat.clone());
            let work = async {
                match (&message, text) {
                    (None, None) => {
                        let chat = self.chat_of(id).await?;
                        used = Some(chat.clone());
                        chat.platform.typing(&chat.place).await?;
                    }
                    (_, Some(text)) if text == shown => {}
                    (None, Some(text)) => {
                        let chat = self.chat_of(id).await?;
                        used = Some(chat.clone());
                        let send = chat.platform.send(&chat.place, &text, Style::Silent, 0);
                        let (sent, error) = send.await;
                        if let Some(error) = error {
                            return Err(error);
                        }
                        shown = text;
                        if let Some(number) = sent.into_iter().next() {
                            lock(&self.shown).push_back((id, chat.name(), number.clone()));
                            self.inbox_ready.notify_one();
                            message = Some((chat, number));
                        }
                    }
                    (Some((chat, number)), Some(text)) => {
                        let result = chat.platform.edit(&chat.place, number, &text).await;
                        if result.is_ok() || result.as_ref().is_err_and(|e| e.is::<Refused>()) {
                            shown = text;
                        }
                        result?;
                    }
                    (Some(_), None) => {}
                }
                anyhow::Ok(())
            };
            let result = work.await;
            let mut wait = Duration::from_secs(3);
            if let Err(error) = result {
                eprintln!("the progress of task {id}: {error:#}");
                if let Some(chat) = &used
                    && self.is_gone(chat, &error).await
                {
                    (shown, message) = (String::new(), None);
                }
                if let Some(rate) = error.downcast_ref::<RateLimited>() {
                    wait = rate.after.max(wait);
                }
            }
            if lock(final_line).is_some() {
                continue;
            }
            tokio::select! {
                _ = sleep(wait) => {}
                _ = ended.notified() => {}
            }
        }
    }

    async fn edit_final(&self, chat: &Chat, message: &str, text: &str) {
        for attempt in 1..=3 {
            let edit = chat.platform.edit(&chat.place, message, text);
            let Err(error) = edit.await else { return };
            eprintln!("{}: {error:#}", chat.title());
            if error.is::<Refused>() {
                return;
            }
            if attempt < 3 {
                sleep(wait_for(&error, attempt)).await;
            }
        }
    }

    /// Sends what waits in PostgreSQL for one platform, in order. Each platform has its
    /// own, so that one with a problem does not hold up the others.
    async fn send(self: &Arc<Self>, platform: &Arc<dyn Platform>) {
        let mut history = None;
        let mut failures = 0;
        let mut deferred: BTreeMap<i64, (u32, Instant)> = BTreeMap::new();
        let mut partial_sent: BTreeMap<i64, (usize, String)> = BTreeMap::new();
        let mut pending_acks: BTreeMap<i64, PendingSendAck> = BTreeMap::new();
        loop {
            match self
                .send_once(
                    platform,
                    &mut history,
                    &mut deferred,
                    &mut partial_sent,
                    &mut pending_acks,
                )
                .await
            {
                Ok(()) => failures = 0,
                Err(error) => {
                    if is_database_down(&error) {
                        history = None;
                    }
                    if let Some(rate) = error.downcast_ref::<RateLimited>() {
                        eprintln!("sending: {error:#}");
                        sleep(rate.after).await;
                        continue;
                    }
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
        self: &Arc<Self>,
        platform: &Arc<dyn Platform>,
        history: &mut Option<History>,
        deferred: &mut BTreeMap<i64, (u32, Instant)>,
        partial_sent: &mut BTreeMap<i64, (usize, String)>,
        pending_acks: &mut BTreeMap<i64, PendingSendAck>,
    ) -> Result<()> {
        if history.is_none() {
            *history = Some(self.setup.history().await?);
        }
        let Some(history) = history else {
            return Ok(());
        };
        let name = platform.plugin().name;
        let messages = history.unsent(name, &self.platform_names()).await?;
        deferred.retain(|id, _| messages.iter().any(|m| m.id == *id));
        partial_sent.retain(|id, _| messages.iter().any(|m| m.id == *id));
        pending_acks.retain(|id, _| messages.iter().any(|m| m.id == *id));
        let now = Instant::now();
        for mut message in messages {
            // Replay any DB ack whose delivery already succeeded before a
            // PostgreSQL blip, so files and messages are never delivered twice.
            if let Some(ack) = pending_acks.get(&message.id).cloned() {
                match ack {
                    PendingSendAck::FileOnly(number) => {
                        history.sent(message.id, Ok(number)).await?;
                        pending_acks.remove(&message.id);
                        deferred.remove(&message.id);
                        partial_sent.remove(&message.id);
                        continue;
                    }
                    PendingSendAck::FileWithText(number) => {
                        if message.file.is_some() {
                            history.file_sent(message.id, message.task, &number).await?;
                            message.file = None;
                        }
                        pending_acks.remove(&message.id);
                        deferred.remove(&message.id);
                    }
                    PendingSendAck::Text(numbers) => {
                        history
                            .sent_many(message.id, message.task, &numbers)
                            .await?;
                        pending_acks.remove(&message.id);
                        deferred.remove(&message.id);
                        partial_sent.remove(&message.id);
                        continue;
                    }
                }
            }
            if let Some((_, retry_at)) = deferred.get(&message.id)
                && *retry_at > now
            {
                continue;
            }
            let chat = match message.task {
                Some(task) => self.chat_of(task).await?,
                None => Chat {
                    platform: platform.clone(),
                    place: HOME.into(),
                },
            };
            if let Some(file) = message.file.clone() {
                match platform.send_file(&chat.place, Path::new(&file)).await {
                    Ok(number) if message.text.trim().is_empty() => {
                        pending_acks.insert(message.id, PendingSendAck::FileOnly(number.clone()));
                        history.sent(message.id, Ok(number)).await?;
                        pending_acks.remove(&message.id);
                        deferred.remove(&message.id);
                        partial_sent.remove(&message.id);
                        continue;
                    }
                    // Save the sent file before sending the text so a retry does not upload it twice.
                    Ok(number) => {
                        pending_acks
                            .insert(message.id, PendingSendAck::FileWithText(number.clone()));
                        history.file_sent(message.id, message.task, &number).await?;
                        pending_acks.remove(&message.id);
                        deferred.remove(&message.id);
                    }
                    Err(error) => {
                        if self.is_gone(&chat, &error).await {
                            bail!(error); // The next attempt makes a new place.
                        }
                        match classify_send_error(&**platform, message.id, &error, deferred).await {
                            SendAction::RetryNow => bail!(error),
                            SendAction::Defer { stop_batch } => {
                                eprintln!("message {} (retrying later): {error:#}", message.id);
                                if stop_batch {
                                    break;
                                }
                                continue;
                            }
                            SendAction::Abandon { notify_user } => {
                                let reason = format!("{error:#}");
                                eprintln!("message {}: {reason}", message.id);
                                deferred.remove(&message.id);
                                let name = Path::new(&file)
                                    .file_name()
                                    .map(|n| n.to_string_lossy().into_owned())
                                    .unwrap_or(file);
                                let note =
                                    format!("[The file \"{name}\" could not be sent: {reason}]");
                                if message.text.trim().is_empty() {
                                    history.sent(message.id, Err(reason)).await?;
                                    partial_sent.remove(&message.id);
                                    if notify_user {
                                        self.notify_abandoned(&chat, message.task, note);
                                    }
                                    continue;
                                }
                                message.text = format!("{}\n\n{note}", message.text.trim());
                                let partial_error =
                                    format!("file not sent (sent text only): {reason}");
                                history
                                    .file_refused(message.id, &message.text, &partial_error)
                                    .await?;
                            }
                        }
                    }
                }
            }
            // After repeated server errors, perhaps because of the format, send plain text.
            let (skip, prev_last) = partial_sent.get(&message.id).cloned().unwrap_or_default();
            let use_plain = deferred.get(&message.id).is_some_and(|(n, _)| *n >= 2);
            let style = if use_plain {
                Style::Plain
            } else {
                Style::Markdown
            };
            let (numbers, error) = platform.send(&chat.place, &message.text, style, skip).await;
            match error {
                None => {
                    let delivered = if !numbers.is_empty() {
                        numbers
                    } else if skip > 0 {
                        vec![prev_last]
                    } else {
                        bail!("nothing was sent");
                    };
                    pending_acks.insert(message.id, PendingSendAck::Text(delivered.clone()));
                    history
                        .sent_many(message.id, message.task, &delivered)
                        .await?;
                    pending_acks.remove(&message.id);
                    deferred.remove(&message.id);
                    partial_sent.remove(&message.id);
                }
                Some(error) => {
                    if self.is_gone(&chat, &error).await {
                        partial_sent.remove(&message.id);
                        bail!(error);
                    }
                    if !numbers.is_empty() {
                        let last = numbers.last().unwrap().clone();
                        partial_sent.insert(message.id, (skip + numbers.len(), last));
                        // Reset consecutive failure count since delivery made forward progress.
                        deferred.remove(&message.id);
                        if let Some(task) = message.task {
                            for number in numbers {
                                if history.add_sent(task, name, &number).await.is_err() {
                                    lock(&self.shown).push_back((task, name, number));
                                    self.inbox_ready.notify_one();
                                }
                            }
                        }
                    }
                    match classify_send_error(&**platform, message.id, &error, deferred).await {
                        SendAction::RetryNow => bail!(error),
                        SendAction::Defer { stop_batch } => {
                            eprintln!("message {} (retrying later): {error:#}", message.id);
                            if stop_batch {
                                break;
                            }
                            continue;
                        }
                        SendAction::Abandon { notify_user } => {
                            let reason = format!("{error:#}");
                            eprintln!("message {}: {reason}", message.id);
                            deferred.remove(&message.id);
                            partial_sent.remove(&message.id);
                            history.sent(message.id, Err(reason.clone())).await?;
                            if notify_user {
                                let note = format!(
                                    "A message could not be sent to {} ({reason}). \
                                     It is still saved in PostgreSQL (message {}).",
                                    chat.title(),
                                    message.id
                                );
                                self.notify_abandoned(&chat, message.task, note);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn notify_abandoned(self: &Arc<Self>, chat: &Chat, task: Option<i64>, note: String) {
        match task {
            Some(id) => self.tell_for(id, note),
            None => self.tell(chat, note),
        }
    }

    /// Periodically strips old inline media payloads from PostgreSQL and removes
    /// expired logs, sandbox folders, and received attachments.
    async fn maintain(self: &Arc<Self>) {
        sleep(MAINTENANCE_DELAY).await;
        loop {
            if let Err(error) = self.maintain_once().await
                && !is_database_down(&error)
            {
                eprintln!("maintenance: {error:#}");
            }
            sleep(MAINTENANCE_INTERVAL).await;
        }
    }

    async fn maintain_once(self: &Arc<Self>) -> Result<()> {
        let history = self.setup.history().await?;
        let pruned = history.prune_old_media(MEDIA_MAX_AGE).await?;
        let mut active: HashSet<i64> = history.active_task_ids().await?.into_iter().collect();
        active.extend(lock(&self.running).keys().copied());
        let state_dir = self.setup.home.join(".local/state/zosima");
        let removed = tokio::task::spawn_blocking(move || {
            cleanup_state_dir(&state_dir, STATE_MAX_AGE, RECEIVED_MAX_AGE, &active)
        })
        .await
        .unwrap_or(0);
        if pruned > 0 || removed > 0 {
            eprintln!(
                "maintenance: pruned {pruned} media step(s), removed {removed} old state item(s)"
            );
        }
        Ok(())
    }

    /// Periodically stops background commands whose log files exceed `MAX_LIVE_LOG`.
    async fn watch_logs(self: &Arc<Self>) {
        loop {
            sleep(LOG_WATCH_INTERVAL).await;
            let state_dir = self.setup.home.join(".local/state/zosima");
            let stopped = tokio::task::spawn_blocking(move || {
                tools::stop_oversized_logs(&state_dir, tools::MAX_LIVE_LOG)
            })
            .await
            .unwrap_or_default();
            for (scope, size) in stopped {
                eprintln!(
                    "stopped {scope}: background output log exceeded {} MB ({} MB)",
                    tools::MAX_LIVE_LOG / (1024 * 1024),
                    size / (1024 * 1024),
                );
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SeenUpdate {
    Duplicate,
    New { saved: bool },
}

fn record_seen_update(
    primary: &Path,
    fallback: Option<&Path>,
    name: &str,
    update: i64,
) -> SeenUpdate {
    let mut sources: Vec<&Path> = std::iter::once(primary).chain(fallback).collect();
    // Load oldest file first so newer IDs stay at the tail when trimming to 16.
    sources.sort_by_key(|p| {
        std::fs::metadata(p)
            .and_then(|m| m.modified())
            .unwrap_or(UNIX_EPOCH)
    });
    let mut seen: Vec<i64> = Vec::new();
    for path in sources {
        for id in std::fs::read_to_string(path)
            .unwrap_or_default()
            .split_whitespace()
            .filter_map(|s| s.parse::<i64>().ok())
        {
            if !seen.contains(&id) {
                seen.push(id);
            }
        }
    }
    if seen.contains(&update) {
        return SeenUpdate::Duplicate;
    }
    seen.push(update);
    if seen.len() > 16 {
        seen.drain(..seen.len() - 16);
    }
    let content = seen
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let write_atomic_file = |path: &Path| -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("tmp");
        let res = std::fs::write(&tmp, &content).and_then(|()| std::fs::rename(&tmp, path));
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        res
    };
    let mut saved = match write_atomic_file(primary) {
        Ok(()) => {
            if let Some(path) = fallback {
                let _ = std::fs::remove_file(path);
            }
            true
        }
        Err(error) => {
            eprintln!("cannot remember {name}: {error}");
            false
        }
    };
    if !saved && let Some(path) = fallback {
        match write_atomic_file(path) {
            Ok(()) => saved = true,
            Err(error) => eprintln!("cannot remember {name} in runtime dir: {error}"),
        }
    }
    SeenUpdate::New { saved }
}

#[derive(Clone)]
enum PendingSendAck {
    FileOnly(String),
    FileWithText(String),
    Text(Vec<String>),
}

enum SendAction {
    RetryNow,
    Defer { stop_batch: bool },
    Abandon { notify_user: bool },
}

/// Decides what to do when sending a message fails:
/// - `Refused`: permanently rejected by the platform (or unreadable file); abandon immediately
///   and notify the user unless it accepts nothing from Zosima.
/// - `RateLimited`: never blame the message; retry after waiting.
/// - `ServerError` (5xx) or a `reqwest::Error` while `check` still succeeds (for example a
///   stuck upload timeout): defer this message with backoff so later messages are not blocked,
///   and only abandon after `MAX_SEND_FAILURES` consecutive failures while the platform is reachable.
async fn classify_send_error(
    platform: &dyn Platform,
    id: i64,
    error: &anyhow::Error,
    deferred: &mut BTreeMap<i64, (u32, Instant)>,
) -> SendAction {
    if let Some(refused) = error.downcast_ref::<Refused>() {
        return SendAction::Abandon {
            notify_user: !refused.forbidden,
        };
    }
    if error.is::<RateLimited>() {
        return SendAction::RetryNow;
    }
    let per_message = error.is::<ServerError>()
        || (error.downcast_ref::<reqwest::Error>().is_some() && platform.check().await.is_ok());
    if !per_message {
        return SendAction::RetryNow;
    }
    let count = deferred.get(&id).map_or(1, |(n, _)| n + 1);
    if count >= MAX_SEND_FAILURES {
        if platform.check().await.is_ok() {
            return SendAction::Abandon { notify_user: true };
        }
        deferred.remove(&id);
        return SendAction::RetryNow;
    }
    deferred.insert(id, (count, Instant::now() + wait_after(count)));
    SendAction::Defer {
        stop_batch: count == 1,
    }
}

fn load_pending_stops(home: &Path) -> BTreeMap<i64, EventTime> {
    let path = home.join(".local/state/zosima/pending-stops.json");
    let Ok(text) = std::fs::read_to_string(&path) else {
        return BTreeMap::new();
    };
    let Ok(map) = serde_json::from_str::<BTreeMap<String, f64>>(&text) else {
        return BTreeMap::new();
    };
    map.into_iter()
        .filter_map(|(k, secs)| {
            let id = k.parse::<i64>().ok()?;
            let dur = Duration::try_from_secs_f64(secs).unwrap_or(Duration::ZERO);
            let wall = UNIX_EPOCH.checked_add(dur).unwrap_or(UNIX_EPOCH);
            Some((id, EventTime::Wall(wall)))
        })
        .collect()
}

/// Sanitizes a downloaded attachment filename and keeps `{message}-{name}`
/// within Linux's 255-byte filename limit on a UTF-8 boundary, preserving a short extension.
fn safe_filename(message: &str, name: &str) -> String {
    let prefix = format!("{message}-");
    let max_name = 255usize.saturating_sub(prefix.len());
    let clean: String = name
        .chars()
        .map(|c| {
            if c == '/' || c == '\\' || c == '\0' || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .collect();
    let clean = clean.trim();
    let clean = if clean.is_empty() { "file" } else { clean };
    if clean.len() <= max_name {
        return format!("{prefix}{clean}");
    }
    let (stem, ext) = match clean.rfind('.') {
        Some(dot) if dot > 0 && clean.len() - dot <= 20 => (&clean[..dot], &clean[dot..]),
        _ => (clean, ""),
    };
    let stem_limit = max_name.saturating_sub(ext.len());
    let cut = stem
        .char_indices()
        .take_while(|(i, c)| i + c.len_utf8() <= stem_limit)
        .last()
        .map_or(0, |(i, c)| i + c.len_utf8());
    format!("{prefix}{}{ext}", &stem[..cut])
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
    steps: u32,
    note: String,
    lines: VecDeque<String>,
    /// True once a long-wait pause alert has been sent, until work resumes or switches models.
    paused: bool,
    /// When the currently running tool started, if any.
    since: Option<Instant>,
}

impl Progress {
    /// Records an event and returns the alert prefix (`" pauses"` or `""`)
    /// when the user should be notified immediately.
    fn add(&mut self, event: Event<'_>) -> Option<&'static str> {
        let short = |text: &str, length: usize| {
            let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
            match text.char_indices().nth(length) {
                Some((end, _)) => format!("{}…", &text[..end]),
                None => text,
            }
        };
        let mut alert = None;
        match event {
            Event::Note(text) => {
                self.paused = false;
                self.note = short(text, 500);
            }
            Event::ToolStart { name, detail } => {
                self.paused = false;
                self.since = Some(Instant::now());
                self.steps += 1;
                self.lines
                    .push_back(format!("{name}: {}", short(detail, 100)));
            }
            Event::ToolEnd { ok: true, .. } => {
                self.since = None;
            }
            Event::ToolEnd { ok: false, .. } => {
                self.since = None;
                if let Some(line) = self.lines.back_mut() {
                    *line += " (failed)";
                }
            }
            Event::Retry { reason, wait } => {
                self.since = None;
                self.lines.push_back(format!(
                    "{}; trying again in {}",
                    short(reason, 200),
                    duration(wait)
                ));
                if wait >= LONG_WAIT && !self.paused {
                    self.paused = true;
                    alert = Some(" pauses");
                }
            }
            Event::Switch { reason, from, to } => {
                self.paused = false;
                self.since = None;
                self.lines.push_back(format!(
                    "{from} does not work: {}. {to} goes on.",
                    short(reason, 200)
                ));
                alert = Some("");
            }
        }
        while self.lines.len() > 4 {
            self.lines.pop_front();
        }
        alert
    }

    /// Nothing, while there is nothing to show yet.
    fn text(&self, id: i64) -> Option<String> {
        self.text_at(id, Instant::now())
    }

    fn text_at(&self, id: i64, now: Instant) -> Option<String> {
        if self.lines.is_empty() {
            return None;
        }
        let mut lines: Vec<String> = self.lines.iter().cloned().collect();
        if let Some(since) = self.since {
            let elapsed = now.saturating_duration_since(since);
            if elapsed >= Duration::from_secs(100)
                && let Some(last) = lines.last_mut()
            {
                *last = format!("{last} ({})", duration(elapsed));
            }
        }
        let text = format!("Task {id}, step {}\n{}\n\n", self.steps, self.note);
        Some(format!("{}\n{}", text.trim(), lines.join("\n")))
    }
}

/// Removes expired command logs, sandbox directories, and received
/// attachments from `state_dir`. Only touches known transient artifacts, never
/// follows symlinks, and never deletes files belonging to `active_tasks`.
fn cleanup_state_dir(
    state_dir: &Path,
    max_age: Duration,
    received_max_age: Duration,
    active_tasks: &HashSet<i64>,
) -> u64 {
    let now = SystemTime::now();
    let Some(cutoff) = now.checked_sub(max_age) else {
        return 0;
    };
    let received_cutoff = now.checked_sub(received_max_age);
    let mut removed = 0u64;
    if let Ok(entries) = std::fs::read_dir(state_dir) {
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let path = entry.path();
            if ft.is_file() && name.ends_with(".log") {
                if log_task_id(name).is_some_and(|id| active_tasks.contains(&id)) {
                    continue;
                }
                if entry
                    .metadata()
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .is_some_and(|mtime| mtime < cutoff)
                    && std::fs::remove_file(&path).is_ok()
                {
                    removed += 1;
                }
            } else if ft.is_dir()
                && let Some(id) = name
                    .strip_prefix("sandbox-")
                    .and_then(|s| s.parse::<i64>().ok())
            {
                if active_tasks.contains(&id) {
                    continue;
                }
                if dir_older_than(&path, cutoff) && std::fs::remove_dir_all(&path).is_ok() {
                    removed += 1;
                }
            }
        }
    }
    let received = state_dir.join("received");
    if let Some(received_cutoff) = received_cutoff
        && let Ok(entries) = std::fs::read_dir(&received)
    {
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_file()
                && entry
                    .metadata()
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .is_some_and(|mtime| mtime < received_cutoff)
                && std::fs::remove_file(entry.path()).is_ok()
            {
                removed += 1;
            }
        }
    }
    removed
}

/// Extracts the task ID from a log file named `{prefix}-{task}-{pid}-{seq}.log`.
fn log_task_id(name: &str) -> Option<i64> {
    let stem = name.strip_suffix(".log")?;
    let mut parts = stem.rsplit('-');
    let _seq: u64 = parts.next()?.parse().ok()?;
    let _pid: u64 = parts.next()?.parse().ok()?;
    let task: i64 = parts.next()?.parse().ok()?;
    // Must have a non-empty prefix before the task ID (not an old `{pid}-{seq}.log`).
    parts.next().filter(|p| !p.is_empty())?;
    Some(task)
}

/// True when `dir` and every entry inside it (without following symlinks) were
/// last modified strictly before `cutoff`. Fails closed (returns false) on I/O errors.
fn dir_older_than(dir: &Path, cutoff: SystemTime) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(dir) else {
        return false;
    };
    if !meta.modified().ok().is_some_and(|mtime| mtime < cutoff) {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let Ok(ft) = entry.file_type() else {
            return false;
        };
        let path = entry.path();
        if ft.is_dir() {
            if !dir_older_than(&path, cutoff) {
                return false;
            }
        } else {
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                return false;
            };
            if !meta.modified().ok().is_some_and(|mtime| mtime < cutoff) {
                return false;
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::platforms::Plugin;
    use anyhow::anyhow;

    #[test]
    fn sanitizes_and_truncates_filenames() {
        assert_eq!(safe_filename("42", "notes.txt"), "42-notes.txt");
        assert_eq!(safe_filename("42", ""), "42-file");
        assert_eq!(safe_filename("42", "   "), "42-file");
        assert_eq!(safe_filename("42", "../a/b\0c\nd.txt"), "42-.._a_b_c_d.txt");

        let long_ascii = format!("{}.pdf", "a".repeat(300));
        let out = safe_filename("12345", &long_ascii);
        assert!(out.len() <= 255, "len={}", out.len());
        assert!(out.starts_with("12345-"));
        assert!(out.ends_with(".pdf"), "{out}");

        let long_utf8 = format!("{}.png", "🦀".repeat(100));
        let out = safe_filename("99", &long_utf8);
        assert!(out.len() <= 255, "len={}", out.len());
        assert!(out.ends_with(".png"), "{out}");
    }

    #[test]
    fn loads_pending_stops_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load_pending_stops(dir.path()).is_empty());

        let state = dir.path().join(".local/state/zosima");
        std::fs::create_dir_all(&state).unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        std::fs::write(
            state.join("pending-stops.json"),
            format!(
                r#"{{"7": {}, "8": 1e300, "9": -5.0, "bad": 1.0}}"#,
                now - 5.0
            ),
        )
        .unwrap();
        let stops = load_pending_stops(dir.path());
        assert_eq!(stops.len(), 3);
        let elapsed = stops[&7].elapsed();
        assert!(elapsed >= Duration::from_secs(4) && elapsed < Duration::from_secs(30));
        // Overflowing and negative floats fall back cleanly to UNIX_EPOCH without panicking.
        assert_eq!(stops[&8], EventTime::Wall(UNIX_EPOCH));
        assert_eq!(stops[&9], EventTime::Wall(UNIX_EPOCH));
    }

    #[test]
    fn parses_log_task_ids() {
        assert_eq!(log_task_id("zosima-73-144148-226.log"), Some(73));
        assert_eq!(log_task_id("my-test-12-99-0.log"), Some(12));
        assert_eq!(log_task_id("685749-3.log"), None);
        assert_eq!(log_task_id("last-rollback"), None);
        assert_eq!(log_task_id("-73-144148-226.log"), None);
    }

    #[test]
    fn cleanup_state_dir_prunes_only_old_inactive_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        let old_time = SystemTime::now() - Duration::from_secs(30 * 86_400);
        let touch_old = |path: &Path| {
            std::fs::File::open(path)
                .unwrap()
                .set_modified(old_time)
                .unwrap();
        };

        // Old log for inactive task -> removed.
        let old_log = state.join("zosima-10-1234-1.log");
        std::fs::write(&old_log, "old").unwrap();
        touch_old(&old_log);

        // Old log for active task 73 -> kept.
        let active_log = state.join("zosima-73-1234-1.log");
        std::fs::write(&active_log, "active").unwrap();
        touch_old(&active_log);

        // Fresh log -> kept.
        let fresh_log = state.join("zosima-11-1234-2.log");
        std::fs::write(&fresh_log, "fresh").unwrap();

        // Guard state and worktree -> never touched even if old.
        let guard = state.join("last-rollback");
        std::fs::write(&guard, "99").unwrap();
        touch_old(&guard);
        let worktree = state.join("zosima-10");
        std::fs::create_dir(&worktree).unwrap();
        touch_old(&worktree);

        // Symlink ending in .log -> never followed or removed.
        let target = state.join("keep.txt");
        std::fs::write(&target, "keep").unwrap();
        touch_old(&target);
        let link = state.join("zosima-10-1234-9.log");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        // Old sandbox dir for inactive task -> removed.
        let old_sandbox = state.join("sandbox-10");
        std::fs::create_dir(&old_sandbox).unwrap();
        let old_resolv = old_sandbox.join("resolv.conf");
        std::fs::write(&old_resolv, "nameserver 169.254.1.1\n").unwrap();
        touch_old(&old_resolv);
        touch_old(&old_sandbox);

        // Old sandbox dir for active task 73 -> kept.
        let active_sandbox = state.join("sandbox-73");
        std::fs::create_dir(&active_sandbox).unwrap();
        let active_resolv = active_sandbox.join("resolv.conf");
        std::fs::write(&active_resolv, "nameserver 169.254.1.1\n").unwrap();
        touch_old(&active_resolv);
        touch_old(&active_sandbox);

        // Received attachments use their own longer retention (30d vs 14d for logs).
        let received = state.join("received");
        std::fs::create_dir(&received).unwrap();
        let very_old_file = received.join("1-old.jpg");
        std::fs::write(&very_old_file, "img").unwrap();
        std::fs::File::open(&very_old_file)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(35 * 86_400))
            .unwrap();
        let mid_age_file = received.join("2-mid.jpg");
        std::fs::write(&mid_age_file, "img").unwrap();
        std::fs::File::open(&mid_age_file)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(20 * 86_400))
            .unwrap();
        let fresh_file = received.join("3-new.jpg");
        std::fs::write(&fresh_file, "img").unwrap();

        let active = HashSet::from([73]);
        let removed = cleanup_state_dir(
            state,
            Duration::from_secs(14 * 86_400),
            Duration::from_secs(30 * 86_400),
            &active,
        );
        assert_eq!(removed, 3);
        assert!(!old_log.exists());
        assert!(!old_sandbox.exists());
        assert!(!very_old_file.exists());
        assert!(mid_age_file.exists());
        assert!(active_log.exists());
        assert!(fresh_log.exists());
        assert!(guard.exists());
        assert!(worktree.exists());
        assert!(target.exists());
        assert!(link.symlink_metadata().is_ok());
        assert!(active_sandbox.exists());
        assert!(fresh_file.exists());
    }

    #[test]
    fn progress_pause_alert_fires_once_per_pause_episode() {
        let mut p = Progress::default();
        // Short retries never send a pause alert.
        assert_eq!(
            p.add(Event::Retry {
                reason: "timeout",
                wait: Duration::from_secs(30),
            }),
            None
        );
        // First long retry triggers the pause alert.
        assert_eq!(
            p.add(Event::Retry {
                reason: "usage limit",
                wait: Duration::from_secs(900),
            }),
            Some(" pauses")
        );
        // Repeated long retries during the same pause stay quiet.
        assert_eq!(
            p.add(Event::Retry {
                reason: "usage limit",
                wait: Duration::from_secs(900),
            }),
            None
        );
        // Resuming work (ToolStart) clears the pause flag.
        assert_eq!(
            p.add(Event::ToolStart {
                name: "shell",
                detail: "echo ok",
            }),
            None
        );
        assert_eq!(
            p.add(Event::Retry {
                reason: "usage limit again",
                wait: Duration::from_secs(900),
            }),
            Some(" pauses")
        );
        // Switching models alerts and also clears the pause flag for the next model.
        assert_eq!(
            p.add(Event::Switch {
                reason: "limit",
                from: "m1",
                to: "m2",
            }),
            Some("")
        );
        assert_eq!(
            p.add(Event::Retry {
                reason: "m2 limit",
                wait: Duration::from_secs(600),
            }),
            Some(" pauses")
        );
    }

    #[test]
    fn progress_appends_elapsed_time_for_long_running_tool() {
        let mut p = Progress::default();
        p.add(Event::ToolStart {
            name: "shell",
            detail: "cargo build",
        });
        let start = p.since.expect("since set on ToolStart");

        // Below 100s: no elapsed suffix yet.
        let short = p.text_at(7, start + Duration::from_secs(99)).unwrap();
        assert!(short.ends_with("shell: cargo build"), "{short}");

        // At 100s and 4 min: elapsed duration appended to the active tool line.
        let at_100 = p.text_at(7, start + Duration::from_secs(100)).unwrap();
        assert!(at_100.ends_with("shell: cargo build (2 min)"), "{at_100}");
        let at_4m = p.text_at(7, start + Duration::from_secs(240)).unwrap();
        assert!(at_4m.ends_with("shell: cargo build (4 min)"), "{at_4m}");

        // ToolEnd clears the timer.
        p.add(Event::ToolEnd {
            ok: true,
            output: "ok",
        });
        assert!(p.since.is_none());
        let done = p.text_at(7, start + Duration::from_secs(300)).unwrap();
        assert!(done.ends_with("shell: cargo build"), "{done}");

        // Retry also clears the timer.
        p.add(Event::ToolStart {
            name: "shell",
            detail: "step2",
        });
        assert!(p.since.is_some());
        p.add(Event::Retry {
            reason: "timeout",
            wait: Duration::from_secs(5),
        });
        assert!(p.since.is_none());
    }

    #[test]
    fn record_seen_update_removes_stale_fallback_and_preserves_recent_ids() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("last-stop");
        let fallback = dir.path().join("fallback-stop");

        // Stale fallback from an earlier primary write failure.
        std::fs::write(&fallback, "100\n").unwrap();
        let old = SystemTime::now() - Duration::from_secs(60);
        std::fs::File::open(&fallback)
            .unwrap()
            .set_modified(old)
            .unwrap();

        // Primary has 16 newer IDs (101..=116).
        let newer = (101..=116)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&primary, newer).unwrap();

        // Recording 117 must evict stale 100 (NOT recent 101) and remove fallback.
        assert_eq!(
            record_seen_update(&primary, Some(&fallback), "last-stop", 117),
            SeenUpdate::New { saved: true }
        );
        assert!(!fallback.exists(), "stale fallback file should be deleted");
        let kept: Vec<i64> = std::fs::read_to_string(&primary)
            .unwrap()
            .split_whitespace()
            .map(|s| s.parse().unwrap())
            .collect();
        assert_eq!(kept, (102..=117).collect::<Vec<i64>>());
        assert_eq!(
            record_seen_update(&primary, Some(&fallback), "last-stop", 117),
            SeenUpdate::Duplicate
        );
    }

    #[test]
    fn record_seen_update_uses_fallback_and_reports_unsaved_when_both_fail() {
        let dir = tempfile::tempdir().unwrap();
        // A regular file where a directory is expected makes `create_dir_all` fail reliably
        // (even if tests ever run as root, where chmod 0500 would still allow writes).
        let blocker = dir.path().join("not-a-dir");
        std::fs::write(&blocker, "x").unwrap();
        let bad_primary = blocker.join("last-rollback");
        let good_fallback = dir.path().join("runtime-last-rollback");

        // Primary fails -> fallback succeeds (`saved: true`) and deduplicates next call.
        assert_eq!(
            record_seen_update(&bad_primary, Some(&good_fallback), "last-rollback", 500),
            SeenUpdate::New { saved: true }
        );
        assert_eq!(
            record_seen_update(&bad_primary, Some(&good_fallback), "last-rollback", 500),
            SeenUpdate::Duplicate
        );

        // Both fail -> reports `saved: false` so `/rollback` knows to confirm it.
        let bad_fallback = blocker.join("fallback-rollback");
        assert_eq!(
            record_seen_update(&bad_primary, Some(&bad_fallback), "last-rollback", 501),
            SeenUpdate::New { saved: false }
        );
    }

    /// A platform in memory, where each task has its own place.
    struct Fake {
        plugin: &'static Plugin,
        /// The place, the text and how much of it is skipped.
        sent: Mutex<Vec<(String, String, usize)>>,
        /// What the next calls of `send` return, before all others work.
        results: Mutex<VecDeque<(Vec<String>, Option<anyhow::Error>)>>,
    }

    const fn plugin(name: &'static str) -> Plugin {
        Plugin {
            name,
            title: name,
            settings: &[],
            help: "",
            open: |_| bail!("only for tests"),
        }
    }
    static ONE: Plugin = plugin("one");
    static TWO: Plugin = plugin("two");

    impl Fake {
        fn new(plugin: &'static Plugin) -> Arc<Self> {
            Arc::new(Self {
                plugin,
                sent: Mutex::default(),
                results: Mutex::default(),
            })
        }

        fn texts(&self) -> Vec<String> {
            let sent = lock(&self.sent);
            sent.iter().map(|(_, text, _)| text.clone()).collect()
        }
    }

    #[async_trait]
    impl Platform for Fake {
        fn plugin(&self) -> &'static Plugin {
            self.plugin
        }
        fn advice(&self) -> &'static str {
            ""
        }
        fn usage(&self) -> &'static str {
            "Write."
        }
        async fn listen(&self, _core: &dyn Core) {}
        async fn confirm(&self, _number: i64) {}
        async fn open(&self, title: &str, _message: Option<&str>) -> Result<String> {
            Ok(format!("place of {title}"))
        }
        fn link(&self, _place: &str) -> Option<String> {
            None
        }
        async fn send(
            &self,
            place: &str,
            text: &str,
            _style: Style,
            skip: usize,
        ) -> (Vec<String>, Option<anyhow::Error>) {
            lock(&self.sent).push((place.into(), text.into(), skip));
            let next = lock(&self.results).pop_front();
            next.unwrap_or_else(|| (vec!["1".into()], None))
        }
        async fn send_file(&self, _place: &str, _path: &Path) -> Result<String> {
            Ok("1".into())
        }
        async fn edit(&self, _place: &str, _message: &str, _text: &str) -> Result<()> {
            Ok(())
        }
        async fn typing(&self, _place: &str) -> Result<()> {
            Ok(())
        }
        async fn download(&self, _file: &str) -> Result<Vec<u8>> {
            Ok(Vec::new())
        }
        async fn check(&self) -> Result<()> {
            Ok(())
        }
    }

    fn service(home: &Path, database: String, platforms: &[&Arc<Fake>]) -> Arc<Service> {
        let (downloads, _incoming) = mpsc::unbounded_channel();
        let platform = |fake: &&Arc<Fake>| -> Arc<dyn Platform> { (*fake).clone() };
        Arc::new(Service {
            setup: Setup {
                home: home.to_path_buf(),
                model: "m".into(),
                gateway: "http://127.0.0.1:1".into(),
                database,
                max_context: zosima::agent::ContextLimits::parse("100000").unwrap(),
            },
            platforms: platforms.iter().map(platform).collect(),
            running: Mutex::default(),
            downloads,
            arriving: AtomicUsize::new(0),
            inbox: Mutex::default(),
            shown: Mutex::default(),
            chats: Mutex::default(),
            opening: tokio::sync::Mutex::default(),
            pending_stops: Mutex::default(),
            pending_cancellations: Mutex::default(),
            recent_stops: Mutex::default(),
            last_idle_stop: Mutex::default(),
            inbox_ready: Notify::new(),
            started_at: SystemTime::now(),
            daily: None,
            works: Mutex::default(),
        })
    }

    fn running(title: &str, platform: &Plugin) -> Running {
        Running {
            title: title.into(),
            silent: false,
            platform: Some(platform.name.into()),
            stop: Arc::new(Notify::new()),
            state: Arc::new(Mutex::new(StopState {
                started: true,
                stopping: false,
                stop_at: None,
            })),
        }
    }

    #[tokio::test]
    async fn say_goes_on_after_what_arrived() {
        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::new(&ONE);
        let broken = || Some(anyhow!(ServerError("temporary error".into())));
        lock(&fake.results).extend([
            (vec!["101".into()], broken()),
            (vec![], broken()),
            (vec!["102".into()], None),
        ]);
        let service = service(dir.path(), String::new(), &[&fake]);
        let sent = service.say(&service.homes()[0], "long").await;
        assert_eq!(sent, ["101", "102"]);
        let skipped: Vec<usize> = lock(&fake.sent).iter().map(|(.., skip)| *skip).collect();
        assert_eq!(skipped, [0, 1, 1]);
    }

    #[tokio::test]
    async fn platforms_are_equal() {
        let dir = tempfile::tempdir().unwrap();
        let (one, two) = (Fake::new(&ONE), Fake::new(&TWO));
        // Nothing listens there, so PostgreSQL is down.
        let database = "host=127.0.0.1 port=1 user=zosima".to_string();
        let service = service(dir.path(), database, &[&one, &two]);
        let [chat_one, chat_two] = service.homes().try_into().ok().unwrap();

        // What matters to all tasks goes to both, also when one of them fails.
        let refused = Refused {
            reason: "no".into(),
            forbidden: true,
        };
        lock(&one.results).push_back((vec![], Some(anyhow!(refused))));
        service.tell_everywhere("PostgreSQL is back.");
        timeout(Duration::from_secs(5), async {
            while one.texts().is_empty() || two.texts().is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        // Without a number, /stop means a task of the platform where it was written.
        lock(&service.running).insert(1, running("First", &ONE));
        lock(&service.running).insert(2, running("Second", &TWO));
        let now = EventTime::now();
        service.stop("", &chat_one, Target::Newest, now).await;
        assert!(one.texts()[1].contains("Stopping task 1: First"));
        service.stop("", &chat_two, Target::Newest, now).await;
        assert!(two.texts()[1].contains("Stopping task 2: Second"));

        // The same number of a message is another one on each platform.
        lock(&service.shown).push_back((1, "one", "77".into()));
        let reply = Target::Reply("77".into());
        assert_eq!(service.known_task(&chat_one, &reply), Some(1));
        assert_eq!(service.known_task(&chat_two, &reply), None);

        // In the place of a task, a message means that task.
        let place = Chat {
            platform: two.clone(),
            place: "thread".into(),
        };
        lock(&service.chats).insert(2, place.clone());
        assert_eq!(service.known_task(&place, &Target::Place), Some(2));
        assert_eq!(service.known_task(&chat_two, &Target::Place), None);
        service.say_in_task(2, "hello").await;
        let last = lock(&two.sent).last().cloned().unwrap();
        assert_eq!(last, ("thread".into(), "hello".into(), 0));
    }

    #[test]
    fn ready_only_when_all_platforms_work() {
        let dir = tempfile::tempdir().unwrap();
        let (one, two) = (Fake::new(&ONE), Fake::new(&TWO));
        let service = service(dir.path(), String::new(), &[&one, &two]);
        *lock(&service.works) = Works {
            platforms: [("one", false), ("two", false)].into(),
            database: false,
        };
        let status = || lock(&service.works).status();
        let works = |platform: &Arc<Fake>, works| {
            let listener = Listener {
                service: service.clone(),
                platform: platform.clone(),
            };
            listener.works(works);
        };
        service.report(|works| works.database = true);
        assert_eq!(status(), "Not working: one, two");
        works(&one, true);
        assert_eq!(status(), "Not working: two");
        works(&two, true);
        assert_eq!(status(), "Ready");
        works(&one, false);
        assert_eq!(status(), "Not working: one");
        works(&one, true);
        service.report(|works| works.database = false);
        assert_eq!(status(), "Not working: PostgreSQL");
    }

    #[tokio::test]
    async fn stop_resnapshots_running_after_ready_lookup() {
        // Mock PostgreSQL port: accepts connection, pauses briefly so a task can
        // enter `service.running`, then closes so `ready_lookup` fails cleanly.
        let pg_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pg_addr = pg_listener.local_addr().unwrap();
        let pg_connected = Arc::new(Notify::new());
        let pg_connected_srv = pg_connected.clone();
        let pg_release = Arc::new(Notify::new());
        let pg_release_srv = pg_release.clone();
        let pg_server = tokio::spawn(async move {
            let (sock, _) = pg_listener.accept().await.unwrap();
            pg_connected_srv.notify_one();
            pg_release_srv.notified().await;
            drop(sock);
        });

        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::new(&ONE);
        let port = pg_addr.port();
        let database = format!("host=127.0.0.1 port={port} user=zosima dbname=zosima");
        let service = service(dir.path(), database, &[&fake]);
        let (svc_stop, chat) = (service.clone(), service.homes().remove(0));
        let stop_handle = tokio::spawn(async move {
            svc_stop
                .stop("", &chat, Target::Newest, EventTime::now())
                .await;
        });

        // Wait until `ready_lookup` is actively connected to our mock PG, then insert task 42.
        pg_connected.notified().await;
        let task = running("Just started", &ONE);
        lock(&service.running).insert(42, task.clone());
        pg_release.notify_one();

        stop_handle.await.unwrap();
        pg_server.await.unwrap();

        assert!(
            lock(&task.state).stop_at.is_some(),
            "re-snapshotted running task must receive stop_at"
        );
        let reply = fake.texts().remove(0);
        assert!(
            reply.contains("Stopping task 42: Just started"),
            "expected Stopping task 42 reply, got: {reply}"
        );
    }
}
