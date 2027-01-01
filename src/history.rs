//! The history in PostgreSQL: the only place where Zosima keeps its state.

use crate::agent::first;
use crate::gateway::{self, Usage, item_text};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio_postgres::{Client, GenericClient, NoTls};

/// How many helpers of one task may run at once.
const MAX_HELPERS: i32 = 3;
/// The text of the wake-up that the service plans by itself.
const DAILY: &str = "Daily look";

pub struct History {
    db: Client,
    address: String,
    helper_place: Option<(i32, i32)>,
    took_message: bool,
}

pub struct Task {
    pub id: i64,
    pub folder: String,
    /// Its tools see only its folder.
    pub sandbox: bool,
    /// Set when this task is a helper of another task.
    pub parent: Option<i64>,
}

/// One item of a conversation, and the model that made it (empty for others).
#[derive(Clone)]
pub struct Item {
    pub value: Value,
    pub model: String,
}

impl Item {
    pub fn plain(value: Value) -> Self {
        Self {
            value,
            model: String::new(),
        }
    }
}

/// How the user gets the answer of a task in the chat.
pub struct Report {
    /// Comes before the answer. Can be empty.
    pub start: String,
    pub started: Instant,
}

/// A timestamp that keeps sub-second monotonic precision for live events
/// and falls back to wall-clock time for persisted or pre-startup events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventTime {
    Monotonic(Instant),
    Wall(SystemTime),
}

impl EventTime {
    pub fn now() -> Self {
        Self::Monotonic(Instant::now())
    }

    pub fn from_ago(ago: Duration) -> Self {
        match Instant::now().checked_sub(ago) {
            Some(at) => Self::Monotonic(at),
            None => Self::Wall(SystemTime::now().checked_sub(ago).unwrap_or(UNIX_EPOCH)),
        }
    }

    /// Uses the date of the message, in seconds since 1970, for messages created before `started_at`
    /// (replayed on startup), and monotonic `Instant::now()` for live messages.
    pub fn from_date(date: Option<i64>, started_at: SystemTime) -> Self {
        if let Some(secs) = date
            && secs > 0
            && let Some(wall) = UNIX_EPOCH.checked_add(Duration::from_secs(secs as u64))
            && wall < started_at
        {
            return Self::Wall(wall);
        }
        Self::Monotonic(Instant::now())
    }

    pub fn elapsed(&self) -> Duration {
        match self {
            Self::Monotonic(at) => at.elapsed(),
            Self::Wall(at) => SystemTime::now()
                .duration_since(*at)
                .unwrap_or(Duration::ZERO),
        }
    }

    pub fn unix_secs(&self) -> f64 {
        let wall = match self {
            Self::Monotonic(at) => SystemTime::now()
                .checked_sub(at.elapsed())
                .unwrap_or(UNIX_EPOCH),
            Self::Wall(at) => *at,
        };
        wall.duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_secs_f64()
    }

    /// True when `self` happened at or before `other` (strictly before when both
    /// are 1-second-granularity wall-clock timestamps, so a replayed message sent
    /// in the same second after `/stop` is not wrongly cancelled).
    pub fn is_at_or_before(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Monotonic(a), Self::Monotonic(b)) => a <= b,
            (Self::Wall(a), Self::Wall(b)) => a < b,
            _ => self.unix_secs() < other.unix_secs(),
        }
    }
}

/// Another process already holds the advisory lock of this task.
#[derive(Debug)]
pub struct AlreadyRunning(pub i64);

impl std::fmt::Display for AlreadyRunning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task {} is already running", self.0)
    }
}

impl std::error::Error for AlreadyRunning {}

/// What the user wrote a message to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    /// The newest task on this platform.
    Newest,
    New,
    /// The task of the message with this number.
    Reply(String),
    /// The task of the place where the message is.
    Place,
}

impl Target {
    /// Whether the user chose one existing task.
    pub fn is_one_task(&self) -> bool {
        matches!(self, Self::Reply(_) | Self::Place)
    }
}

/// A message from the user in a chat.
#[derive(Clone)]
pub struct Received {
    pub platform: String,
    /// Its number there.
    pub id: String,
    /// Where it was written.
    pub place: String,
    pub target: Target,
    /// Chooses these models. Then the text is "/model NAMES" or "/model auto".
    pub models: Option<String>,
    pub text: String,
    /// When the message arrived, so messages queued during a PostgreSQL outage
    /// or replayed after a restart keep their true order relative to `/stop`.
    pub received_at: Option<EventTime>,
}

/// The result of saving a message from the user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiveOutcome {
    /// Already saved earlier (the platform delivered it again).
    Duplicate,
    /// A reply-scoped command (such as `/model`) replied to an unknown message.
    UnknownReply,
    /// Saved; contains the task it went to, if any.
    Saved(Option<i64>),
}

/// A task that the service must start.
pub struct Ready {
    pub id: i64,
    pub title: String,
    /// Nothing happened in it for a long time.
    pub old: bool,
    /// Zosima started it with a wake-up, and the user has not written in it.
    pub silent: bool,
    /// Where it is. Missing when Zosima started it, and it has not run yet.
    pub platform: Option<String>,
}

/// Where a task writes to the user.
pub struct TaskPlace {
    pub platform: String,
    /// Missing until it is made.
    pub place: Option<String>,
    pub title: String,
    /// The number of the message that started the task, if it came from there.
    pub message: Option<String>,
}

/// What `/stop NUMBER` found in PostgreSQL when the task was not running in the service.
#[derive(Debug, PartialEq, Eq)]
pub enum StopOutcome {
    /// Running in another process (such as `zosima run`), now marked waiting.
    Running,
    /// Queued for a free slot in the service, now marked waiting before starting.
    Queued,
    /// Neither running nor queued.
    Idle,
}

/// A planned wake-up.
#[derive(Debug)]
pub struct Wake {
    pub id: i64,
    pub time: String,
    pub text: String,
}

/// Delivery status of a message queued via `History::send`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    /// Still queued (or text fallback still pending after a refused file).
    Pending,
    /// Delivered completely.
    Sent,
    /// Accompanying text was delivered, but the attached file was refused.
    TextOnly(String),
}

/// A message that waits to be sent to the user.
pub struct Unsent {
    pub id: i64,
    pub task: Option<i64>,
    pub text: String,
    pub file: Option<String>,
}

/// True when the work failed only because PostgreSQL is not there.
pub fn is_database_down(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
        .any(|e| {
            e.code()
                .is_none_or(|code| code.code().starts_with("57P") || code.code().starts_with("08"))
        })
}

/// True when a PostgreSQL statement failed because `lock_timeout` expired (`55P03`).
fn is_lock_timeout(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
        .any(|e| e.code().is_some_and(|code| code.code() == "55P03"))
}

const LOCK_TIMEOUT_DELAYS: [Duration; 5] = [
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(500),
    Duration::from_millis(500),
];

impl History {
    /// `address` is a PostgreSQL connection string. `reader` is the database
    /// user that may read the history, if it exists.
    pub async fn open(address: &str, reader: &str) -> Result<Self> {
        let (db, connection) = tokio_postgres::connect(address, NoTls)
            .await
            .context("cannot open the PostgreSQL database")?;
        // Ends by itself when the client is dropped. Errors also reach the client.
        tokio::spawn(connection);

        let schema = include_str!("schema.sql");
        // The setup locks the tables, which can stop the work of other tasks. So
        // it runs only when the schema itself is new. The comment of a table has its hash.
        let mark = "select format('comment on table tasks is %L', md5($1)),
                    obj_description(to_regclass('tasks'), 'pg_class') is not distinct from md5($1)";
        if !db.query_one(mark, &[&schema]).await?.get::<_, bool>(1) {
            for next_delay in LOCK_TIMEOUT_DELAYS
                .into_iter()
                .map(Some)
                .chain(std::iter::once(None))
            {
                let res: Result<()> = async {
                    // Two programs that start together must not create the tables together.
                    db.batch_execute("begin; select pg_advisory_xact_lock(0)")
                        .await?;
                    let mark = db.query_one(mark, &[&schema]).await?;
                    if !mark.get::<_, bool>(1) {
                        // Shorter than `deadlock_timeout`, so that a working task never fails.
                        db.batch_execute("set local lock_timeout = '500ms'")
                            .await
                            .context("setting schema lock_timeout")?;
                        db.batch_execute(schema)
                            .await
                            .context("applying history schema")?;
                        db.batch_execute(mark.get(0))
                            .await
                            .context("marking history schema")?;
                    }
                    db.batch_execute("commit").await?;
                    Ok(())
                }
                .await;
                match res {
                    Ok(()) => break,
                    Err(error) if is_lock_timeout(&error) && next_delay.is_some() => {
                        let _ = db.batch_execute("rollback").await;
                        tokio::time::sleep(next_delay.unwrap()).await;
                    }
                    Err(error) => {
                        let _ = db.batch_execute("rollback").await;
                        return Err(error);
                    }
                }
            }
        }
        // Grant read-only access separately only when the role is missing privileges,
        // so alternating callers with different USER values never re-run DDL.
        if !reader.is_empty() {
            let grant_sql =
                "select format('grant select on tasks, steps, usage, messages to %I;', rolname)
                 from pg_roles
                 where rolname = $1 and rolname <> current_user
                     and not (
                         has_table_privilege(rolname, 'tasks', 'SELECT')
                         and has_table_privilege(rolname, 'steps', 'SELECT')
                         and has_table_privilege(rolname, 'usage', 'SELECT')
                         and has_table_privilege(rolname, 'messages', 'SELECT')
                     )";
            if db.query_opt(grant_sql, &[&reader]).await?.is_some() {
                for next_delay in LOCK_TIMEOUT_DELAYS
                    .into_iter()
                    .map(Some)
                    .chain(std::iter::once(None))
                {
                    let res: Result<()> = async {
                        db.batch_execute(
                            "begin; select pg_advisory_xact_lock(0); set local lock_timeout = '500ms'",
                        )
                        .await
                        .context("locking for history grant")?;
                        if let Some(row) = db.query_opt(grant_sql, &[&reader]).await? {
                            db.batch_execute(row.get(0))
                                .await
                                .context("granting history read access")?;
                        }
                        db.batch_execute("commit").await?;
                        Ok(())
                    }
                    .await;
                    match res {
                        Ok(()) => break,
                        Err(error) if is_lock_timeout(&error) && next_delay.is_some() => {
                            let _ = db.batch_execute("rollback").await;
                            tokio::time::sleep(next_delay.unwrap()).await;
                        }
                        Err(error) => {
                            let _ = db.batch_execute("rollback").await;
                            return Err(error);
                        }
                    }
                }
            }
        }
        let history = Self {
            db,
            address: address.to_string(),
            helper_place: None,
            took_message: false,
        };
        history.use_time_zone().await;
        Ok(history)
    }

    /// True when this run consumed at least one unread message from a chat.
    pub fn took_message(&self) -> bool {
        self.took_message
    }

    /// True when the underlying PostgreSQL connection has closed (for example,
    /// after a brief PostgreSQL restart).
    pub fn is_closed(&self) -> bool {
        self.db.is_closed()
    }

    /// Opens a fresh PostgreSQL connection once, restoring the time zone,
    /// re-acquiring the task's advisory lock (when `task` is set), and
    /// best-effort re-acquiring any helper concurrency slot held by this run.
    pub async fn reconnect_once(&mut self, task: Option<i64>) -> Result<()> {
        let (db, connection) = tokio_postgres::connect(&self.address, NoTls)
            .await
            .context("cannot reconnect to the PostgreSQL database")?;
        tokio::spawn(connection);
        self.db = db;
        self.use_time_zone().await;
        if let Some(id) = task {
            let lock = self
                .db
                .query_one("select pg_try_advisory_lock($1)", &[&id])
                .await?;
            if !lock.get::<_, bool>(0) {
                bail!(AlreadyRunning(id));
            }
        }
        if let Some((parent, preferred)) = self.helper_place {
            let mut order = Vec::with_capacity(MAX_HELPERS as usize);
            order.push(preferred);
            for place in 1..=MAX_HELPERS {
                if place != preferred {
                    order.push(place);
                }
            }
            for place in order {
                if let Ok(row) = self
                    .db
                    .query_one("select pg_try_advisory_lock($1, $2)", &[&parent, &place])
                    .await
                    && row.get::<_, bool>(0)
                {
                    self.helper_place = Some((parent, place));
                    break;
                }
            }
        }
        Ok(())
    }

    /// Ensures the PostgreSQL connection is open, retrying briefly if PostgreSQL
    /// restarted mid-task so completed model replies and tool outputs are not lost.
    pub async fn ensure_connected(&mut self, task: Option<i64>) -> Result<()> {
        if !self.db.is_closed() && self.db.simple_query("").await.is_ok() {
            return Ok(());
        }
        let delays = [
            Duration::from_millis(100),
            Duration::from_millis(250),
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(1),
        ];
        let mut last = None;
        for (i, delay) in std::iter::once(Duration::ZERO).chain(delays).enumerate() {
            if i > 0 {
                tokio::time::sleep(delay).await;
            }
            match self.reconnect_once(task).await {
                Ok(()) => return Ok(()),
                Err(error) if is_database_down(&error) => last = Some(error),
                Err(error) => return Err(error),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("cannot reconnect to the PostgreSQL database")))
    }

    /// PostgreSQL has its own time zone, but "09:00" means the time of this machine.
    async fn use_time_zone(&self) {
        let zone = std::env::var("TZ")
            .ok()
            .map(|z| z.trim().trim_start_matches(':').to_string())
            .filter(|z| !z.is_empty())
            .or_else(|| {
                let file = std::fs::read_link("/etc/localtime").ok()?;
                let (_, zone) = file.to_str()?.split_once("zoneinfo/")?;
                let zone = zone.trim();
                (!zone.is_empty()).then(|| zone.to_string())
            });
        // One that PostgreSQL does not know changes nothing. Planned times show their zone.
        if let Some(zone) = zone {
            let sql = "select set_config('TimeZone', $1, false)";
            self.db.execute(sql, &[&zone]).await.ok();
        }
    }

    /// `parent` is the task that starts this one as a helper.
    pub async fn new_task(
        &self,
        title: &str,
        folder: &str,
        model: &str,
        parent: Option<i64>,
        sandbox: bool,
    ) -> Result<Task> {
        let row = self
            .db
            .query_one(
                "insert into tasks (title, folder, model, parent, sandbox)
                 values ($1, $2, $3, $4, $5) returning id",
                &[&clean(title), &folder, &model, &parent, &sandbox],
            )
            .await?;
        self.open_task(row.get(0)).await
    }

    /// Fails when another program is working on the task.
    pub async fn open_task(&self, id: i64) -> Result<Task> {
        let row = self
            .db
            .query_opt(
                "select folder, sandbox, parent from tasks where id = $1",
                &[&id],
            )
            .await?
            .with_context(|| format!("there is no task {id}"))?;
        // Held until this program ends, also when it crashes.
        let lock = self
            .db
            .query_one("select pg_try_advisory_lock($1)", &[&id])
            .await?;
        if !lock.get::<_, bool>(0) {
            bail!(AlreadyRunning(id));
        }
        Ok(Task {
            id,
            folder: row.get(0),
            sandbox: row.get(1),
            parent: row.get(2),
        })
    }

    /// Returns the task's snapshotted notes index. When `current` is `Some`, saves
    /// it on first run so later turns keep the same prompt prefix and preserve
    /// prompt caching. When `current` is `None` (for example, a transient read error),
    /// returns any existing snapshot without persisting the error.
    pub async fn task_notes(&self, task: &Task, current: Option<&str>) -> Result<Option<String>> {
        let row = match current {
            Some(text) => self
                .db
                .query_one(
                    "update tasks set notes = coalesce(notes, $2) where id = $1 returning notes",
                    &[&task.id, &clean(text)],
                )
                .await?,
            None => {
                self.db
                    .query_one("select notes from tasks where id = $1", &[&task.id])
                    .await?
            }
        };
        Ok(row.get(0))
    }

    /// The models of the task, like "one,two". The first one works on it, and the
    /// others follow when it cannot.
    pub async fn models(&self, task: &Task) -> Result<String> {
        self.models_of(task.id).await
    }

    pub async fn models_of(&self, task: i64) -> Result<String> {
        let sql = "select model from tasks where id = $1";
        Ok(self.db.query_one(sql, &[&task]).await?.get(0))
    }

    /// Returns when they are no longer `old`. If PostgreSQL restarts while a
    /// request is in flight, opens a read-only observer connection so `/model`
    /// still interrupts waits without touching the main advisory-locked session.
    pub async fn models_changed(&self, task: &Task, old: &str) {
        let mut observer: Option<Client> = None;
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let current = if !self.db.is_closed() {
                self.models(task).await.ok()
            } else {
                if observer.as_ref().is_none_or(Client::is_closed) {
                    observer = match tokio_postgres::connect(&self.address, NoTls).await {
                        Ok((client, connection)) => {
                            tokio::spawn(connection);
                            Some(client)
                        }
                        Err(_) => None,
                    };
                }
                match observer.as_ref() {
                    Some(client) => client
                        .query_one("select model from tasks where id = $1", &[&task.id])
                        .await
                        .ok()
                        .map(|row| row.get::<_, String>(0)),
                    None => None,
                }
            };
            if current.is_some_and(|now| now != old) {
                return;
            }
        }
    }

    /// The user's choice for new tasks, if there is one, and the task that a message
    /// to `target` would reach, with its models.
    pub async fn chosen_models(
        &self,
        platform: &str,
        place: &str,
        target: &Target,
    ) -> Result<(Option<String>, Option<(i64, String)>)> {
        let chosen = self.db.query_opt(CHOSEN_MODELS, &[]).await?;
        let task = match find_task(&self.db, platform, place, target).await? {
            Some(id) => Some((id, self.models_of(id).await?)),
            None => None,
        };
        Ok((chosen.and_then(|row| row.get(0)), task))
    }

    /// Does nothing when the user has chosen others meanwhile.
    pub async fn change_models(&self, task: &Task, old: &str, new: &str) -> Result<bool> {
        let sql = "update tasks set model = $3 where id = $1 and model = $2";
        Ok(self.db.execute(sql, &[&task.id, &old, &new]).await? == 1)
    }

    pub async fn is_running(&self, task: &Task) -> Result<bool> {
        let row = self
            .db
            .query_one(
                "select state = 'running' from tasks where id = $1",
                &[&task.id],
            )
            .await?;
        Ok(row.get(0))
    }

    pub async fn set_state(&self, task: &Task, state: &str) -> Result<()> {
        self.db
            .execute(
                "update tasks set state = $2, updated_at = now() where id = $1",
                &[&task.id, &state],
            )
            .await?;
        Ok(())
    }

    /// The task is finished with this answer. Returns false when the task was
    /// stopped or the user has sent another message, so that the work stops or
    /// goes on without sending a premature report. The user does not get the
    /// answer to a wake-up.
    pub async fn finish(
        &mut self,
        task: &Task,
        answer: &str,
        report: Option<&Report>,
    ) -> Result<bool> {
        let usage = self.usage(task).await?;
        let models = self.models(task).await?;
        let change = self.db.transaction().await?;
        let finished = change
            .execute(
                "update tasks set state = 'finished', updated_at = now()
                 where id = $1 and state = 'running' and not exists (
                     select 1 from messages where task_id = $1 and from_user and not done)",
                &[&task.id],
            )
            .await?
            == 1;
        if finished {
            if let Some(report) = report {
                let text = format!(
                    "{}{answer}\n\n[task {} · {} · {} · {}k tokens in total]",
                    report.start,
                    task.id,
                    first(&models),
                    duration(report.started.elapsed()),
                    (usage.input + usage.output + 500) / 1000
                );
                change
                    .execute(
                        "insert into messages (task_id, from_user, text, is_answer)
                         select $1, false, $2, true where exists (
                             select 1 from messages where task_id = $1 and from_user and done
                                 and due_at is null)",
                        &[&task.id, &clean(&text)],
                    )
                    .await?;
            } else if self.took_message {
                let text = format!("{answer}\n\n[task {} · {}]", task.id, first(&models));
                change
                    .execute(
                        "insert into messages (task_id, from_user, text, is_answer)
                         values ($1, false, $2, true)",
                        &[&task.id, &clean(&text)],
                    )
                    .await?;
            } else {
                // Record terminal-printed answers of tasks from a chat as already delivered so
                // `has_undelivered_answer` does not mistake them for a crashed run.
                change
                    .execute(
                        "insert into messages (task_id, from_user, text, done, is_answer)
                         select $1, false, $2, true, true where exists (
                             select 1 from messages where task_id = $1 and from_user
                                 and due_at is null)",
                        &[&task.id, &clean(answer)],
                    )
                    .await?;
            }
        }
        change.commit().await?;
        if finished {
            self.took_message = false;
        }
        Ok(finished)
    }

    /// True when the task has at least one unread user message waiting in PostgreSQL.
    pub async fn has_unread_messages(&self, task: &Task) -> Result<bool> {
        let row = self
            .db
            .query_one(
                "select exists (
                     select 1 from messages
                     where task_id = $1 and from_user and not done
                 )",
                &[&task.id],
            )
            .await?;
        Ok(row.get(0))
    }

    /// True when the latest assistant message step was never delivered to the user
    /// (for example, a crash between `add` and `finish`), and the task already had
    /// a user message before that step (not a silent wake-up).
    pub async fn has_undelivered_answer(&self, task: &Task) -> Result<bool> {
        let row = self
            .db
            .query_one(
                "with last_reply as (
                     select created_at from steps
                     where task_id = $1 and kind = 'message' and item->>'role' = 'assistant'
                     order by id desc limit 1
                 )
                 select exists (
                     select 1 from last_reply r
                     where exists (
                         select 1 from messages m
                         where m.task_id = $1 and m.from_user and m.due_at is null
                             and m.created_at <= r.created_at
                     )
                     and not exists (
                         select 1 from messages m
                         where m.task_id = $1 and not m.from_user and m.text <> ''
                             and coalesce(m.is_answer, true)
                             and m.created_at >= r.created_at
                     )
                 )",
                &[&task.id],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Moves the new messages of the user into the conversation.
    pub async fn take_messages(&mut self, task: &Task) -> Result<Vec<Value>> {
        let change = self.db.transaction().await?;
        let new = change
            .query(
                "select id, text, due_at is not null, platform_id is not null from messages
                 where task_id = $1 and from_user and not done order by id for update",
                &[&task.id],
            )
            .await?;
        if new.is_empty() {
            return Ok(Vec::new());
        }
        let saw_message = new.iter().any(|row| row.get::<_, bool>(3));
        let others_sql = format!(
            "select t.id, t.title, t.folder from tasks t
             where t.state = 'running' and t.parent is null and t.id <> $1
                 and {}
             order by t.id",
            is_locked("t")
        );
        let others = change.query(&others_sql, &[&task.id]).await?;
        let others: Vec<String> = others
            .iter()
            .map(|row| {
                let (id, title, folder): (i64, &str, &str) = (row.get(0), row.get(1), row.get(2));
                format!("{id} in {folder}: {title}")
            })
            .collect();
        let mut items = Vec::new();
        for (n, row) in new.iter().enumerate() {
            let mut text: String = row.get(1);
            if row.get(2) {
                text = if text == DAILY {
                    include_str!("prompts/daily.md").into()
                } else {
                    format!("{}{text}", include_str!("prompts/wake.md"))
                };
            }
            if n + 1 == new.len() && !others.is_empty() {
                text += &format!("\n\n[Other running tasks: {}]", others.join("; "));
            }
            let next = "select nextval(pg_get_serial_sequence('steps', 'id')), \
                        to_char(now(), 'YYYY-MM-DD HH24:MI TZ')";
            let step_row = change.query_one(next, &[]).await?;
            let (step, when): (i64, String) = (step_row.get(0), step_row.get(1));
            let item = gateway::message(&text, step, &when);
            change
                .execute(
                    "insert into steps (id, task_id, kind, text, item) overriding system value
                     values ($1, $2, 'message', $3, $4)",
                    &[&step, &task.id, &item_text(&item), &item],
                )
                .await?;
            change
                .execute(
                    "update messages set done = true where id = $1",
                    &[&row.get::<_, i64>(0)],
                )
                .await?;
            items.push(item);
        }
        change.commit().await?;
        if saw_message {
            self.took_message = true;
        }
        Ok(items)
    }

    /// Saves a message of the user, and creates a task when it starts one.
    /// `models` are for a new task when the user has chosen none.
    pub async fn receive(
        &mut self,
        message: &Received,
        folder: &str,
        models: &str,
    ) -> Result<ReceiveOutcome> {
        self.receive_with_stops(message, folder, models, false, &[])
            .await
            .map(|(outcome, _)| outcome)
    }

    /// Like `receive`, and atomically marks the message `done = true` (and any
    /// newly created task `waiting`) when `superseded_all` is true or the target
    /// task is listed in `superseded_tasks`. Returns `(outcome, was_superseded)`.
    pub async fn receive_with_stops(
        &mut self,
        message: &Received,
        folder: &str,
        models: &str,
        superseded_all: bool,
        superseded_tasks: &[i64],
    ) -> Result<(ReceiveOutcome, bool)> {
        let text = clean(message.text.trim());
        let only_new = message.target == Target::New && text.is_empty();
        let change = self.db.transaction().await?;
        // Compute elapsed age right as the transaction starts so
        // `now() - make_interval(secs => secs)` matches PostgreSQL's transaction timestamp.
        let secs = message
            .received_at
            .map_or(0.0, |at| at.elapsed().as_secs_f64());
        // A platform gives a message again when we stopped before we saved it.
        // The number alone is not enough: another bot can start again at 1.
        let dedup_text = if only_new { "/new" } else { text.as_str() };
        let known = change
            .query_opt(
                "select 1 from messages where platform = $3 and platform_id = $1 and from_user
                     and (text = $2 or (starts_with(text, 'reply:') and strpos(text, ' ') > 0
                         and substr(text, strpos(text, ' ') + 1) = $2))
                     and created_at > now() - interval '2 days' limit 1",
                &[&message.id, &dedup_text, &message.platform],
            )
            .await?;
        if known.is_some() {
            return Ok((ReceiveOutcome::Duplicate, false));
        }
        if only_new {
            change
                .execute(
                    "insert into messages (from_user, text, platform, platform_id, done, created_at)
                     values (true, '/new', $1, $2, true, now() - make_interval(secs => $3))",
                    &[&message.platform, &message.id, &secs],
                )
                .await?;
            change.commit().await?;
            return Ok((ReceiveOutcome::Saved(None), false));
        }
        let (platform, target) = (&message.platform, &message.target);
        let mut task = find_task(&change, platform, &message.place, target).await?;
        if task.is_none() && matches!(target, Target::Reply(_)) && message.models.is_none() {
            task = find_task(&change, platform, &message.place, &Target::Newest).await?;
        }
        if let Some(models) = &message.models {
            let reply_scoped = target.is_one_task();
            if reply_scoped && task.is_none() {
                return Ok((ReceiveOutcome::UnknownReply, false));
            }
            let sql = "update tasks set model = $2 where id = $1";
            change.execute(sql, &[&task, models]).await?;
            // A reply-scoped `/model` changes only that task, not CHOSEN_MODELS for new tasks.
            let stored = match task {
                Some(id) if reply_scoped => format!("reply:{id} {text}"),
                _ => text,
            };
            let sql =
                "insert into messages (from_user, text, platform, platform_id, done, created_at)
                       values (true, $1, $2, $3, true, now() - make_interval(secs => $4))";
            change
                .execute(sql, &[&stored, platform, &message.id, &secs])
                .await?;
            change.commit().await?;
            return Ok((ReceiveOutcome::Saved(task), false));
        }
        let (task, superseded): (i64, bool) = match task {
            Some(id) => (id, superseded_all || superseded_tasks.contains(&id)),
            None => {
                let title: String = text.chars().take(100).collect();
                let chosen = change.query_opt(CHOSEN_MODELS, &[]).await?;
                let chosen: Option<String> = chosen.and_then(|row| row.get(0));
                let models = chosen.as_deref().unwrap_or(models);
                let state = if superseded_all { "waiting" } else { "running" };
                // For other targets, the platform makes the place later.
                let place = (*target == Target::Place).then_some(&message.place);
                let id = change
                    .query_one(
                        "insert into tasks (title, folder, model, state, platform, place,
                             created_at, updated_at)
                         values ($1, $2, $3, $4, $6, $7, now() - make_interval(secs => $5),
                             now() - make_interval(secs => $5)) returning id",
                        &[&title, &folder, &models, &state, &secs, platform, &place],
                    )
                    .await?
                    .get(0);
                (id, superseded_all)
            }
        };
        change
            .execute(
                "insert into messages
                     (task_id, from_user, text, platform, platform_id, done, created_at)
                 values ($1, true, $2, $3, $4, $5, now() - make_interval(secs => $6))",
                &[&task, &text, platform, &message.id, &superseded, &secs],
            )
            .await?;
        change.commit().await?;
        Ok((ReceiveOutcome::Saved(Some(task)), superseded))
    }

    /// The task that a message to `target` would reach, if there is one.
    pub async fn find_task(
        &self,
        platform: &str,
        place: &str,
        target: &Target,
    ) -> Result<Option<i64>> {
        find_task(&self.db, platform, place, target).await
    }

    /// Where a task writes to the user. Without a platform, or when that one is off,
    /// it is the one of `enabled` where the user wrote last.
    pub async fn task_place(&self, id: i64, enabled: &[&str]) -> Result<TaskPlace> {
        let sql = format!(
            "update tasks set platform = {LAST_PLATFORM}, place = null
             where id = $2 and (platform is null or platform <> all($1))"
        );
        self.db.execute(&sql, &[&enabled, &id]).await?;
        let row = self
            .db
            .query_opt(
                "select platform, place, title, (
                     select platform_id from messages m
                     where m.task_id = t.id and m.from_user and m.platform = t.platform
                         and m.platform_id is not null
                     order by m.id limit 1)
                 from tasks t where id = $1",
                &[&id],
            )
            .await?
            .with_context(|| format!("there is no task {id}"))?;
        Ok(TaskPlace {
            platform: row.get(0),
            place: row.get(1),
            title: row.get(2),
            message: row.get(3),
        })
    }

    pub async fn set_place(&self, id: i64, place: &str) -> Result<()> {
        let sql = "update tasks set place = $2 where id = $1";
        self.db.execute(sql, &[&id, &place]).await?;
        Ok(())
    }

    /// Tasks from a chat with work to do, that no program is working on: they
    /// were interrupted, or have a new message. A message from before a task
    /// was stopped does not start it again.
    pub async fn ready_tasks(&self) -> Result<Vec<Ready>> {
        let sql = format!(
            "select t.id, t.title, t.updated_at < now() - interval '6 hours', not exists (
                 select 1 from messages m
                 where m.task_id = t.id and m.from_user and m.due_at is null) as silent,
                 t.platform
             from tasks t
             where t.parent is null
                 and exists (select 1 from messages m where m.task_id = t.id and m.from_user)
                 and (t.state = 'running' or exists (
                     select 1 from messages m
                     where m.task_id = t.id and m.from_user and not m.done
                         and (t.state = 'finished' or m.created_at > t.updated_at)))
                 and not {}
             order by silent, t.id",
            is_locked("t")
        );
        let rows = self.db.query(&sql, &[]).await?;
        Ok(rows
            .iter()
            .map(|row| Ready {
                id: row.get(0),
                title: row.get(1),
                old: row.get(2),
                silent: row.get(3),
                platform: row.get(4),
            })
            .collect())
    }

    /// Marks a ready task as `running` only if it is still ready and unlocked.
    /// Returns false if another process started or stopped it in the meantime.
    pub async fn start_ready(&self, id: i64) -> Result<bool> {
        let sql = format!(
            "update tasks t set state = 'running', updated_at = now()
             where t.id = $1
                 and t.parent is null
                 and exists (select 1 from messages m where m.task_id = t.id and m.from_user)
                 and (t.state = 'running' or exists (
                     select 1 from messages m
                     where m.task_id = t.id and m.from_user and not m.done
                         and (t.state = 'finished' or m.created_at > t.updated_at)))
                 and not {}",
            is_locked("t")
        );
        Ok(self.db.execute(&sql, &[&id]).await? == 1)
    }

    /// Plans a wake-up. PostgreSQL reads the time, like "2 hours" or "tomorrow
    /// 09:00".
    pub async fn plan(&self, time: &str, text: &str, task: Option<i64>) -> Result<Wake> {
        let help = "write the time like \"2 hours\", \"tomorrow 09:00\" or \"2027-01-31 09:00\"";
        let trimmed = time.trim();
        // PostgreSQL would read a bare time like "09:00" as an interval ("in nine hours").
        if trimmed.contains(':') && trimmed.chars().all(|c| c.is_ascii_digit() || c == ':') {
            bail!("{help}");
        }
        // Reject non-finite timestamps like "infinity" before PostgreSQL accepts them.
        if trimmed
            .trim_start_matches(['+', '-'])
            .to_ascii_lowercase()
            .starts_with("inf")
        {
            bail!("{help}");
        }
        let mut text = clean(text);
        if task.is_none() && text.trim() == DAILY {
            bail!("\"{DAILY}\" is reserved for ZOSIMA_DAILY; use a different text");
        }
        if let Some(task) = task {
            text += &format!("\n\n[Planned in task {task}]");
        }
        let insert = |expr: &str| {
            format!(
                "insert into messages (from_user, text, due_at)
                 select true, $2, due from ({expr} as due) as time
                 where isfinite(due) and due > now()
                 returning id, {TIME}, text"
            )
        };
        let as_ts = insert("select $1::text::timestamptz");
        let row = match self.db.query_opt(&as_ts, &[&time, &text]).await {
            Ok(row) => row,
            Err(error)
                if error
                    .code()
                    .is_some_and(|c| c.code() == "22007" || c.code() == "22008") =>
            {
                let as_interval = insert("select now() + $1::text::interval");
                self.db
                    .query_opt(&as_interval, &[&time, &text])
                    .await
                    .context(help)?
            }
            Err(error) => return Err(error).context(help),
        };
        let row = row.with_context(|| format!("{time} is in the past"))?;
        Ok(wake(&row))
    }

    /// The planned wake-ups, the next one first.
    pub async fn planned(&self) -> Result<Vec<Wake>> {
        let sql = format!(
            "select id, {TIME}, text from messages
             where due_at is not null and task_id is null order by due_at"
        );
        Ok(self.db.query(&sql, &[]).await?.iter().map(wake).collect())
    }

    /// Returns false when there is no such wake-up.
    pub async fn cancel(&self, id: i64) -> Result<bool> {
        let sql = "delete from messages
                   where id = $1 and due_at is not null and task_id is null and text <> $2";
        Ok(self.db.execute(sql, &[&id, &DAILY]).await? == 1)
    }

    /// Plans the next daily look at this time, like "09:00". Moves it when the time or the
    /// time zone has changed.
    pub async fn plan_daily(&self, time: Option<&str>) -> Result<()> {
        let Some(time) = time else {
            let sql =
                "delete from messages where due_at is not null and task_id is null and text = $1";
            self.db.execute(sql, &[&DAILY]).await?;
            return Ok(());
        };
        self.use_time_zone().await;
        let next = "select min(due)::timestamptz as due from (
                        select current_date + days + $2::text::time as due
                        from generate_series(0, 1) days
                    ) as times where due > now()";
        let remove = format!(
            "delete from messages using ({next}) as next
             where due_at > now() and due_at <> due and task_id is null and text = $1"
        );
        let add = format!(
            "insert into messages (from_user, text, due_at)
             select true, $1, due from ({next}) as next
             where due is not null and not exists (
                 select 1 from messages
                 where due_at is not null and task_id is null and text = $1)"
        );
        for sql in [remove, add] {
            self.db
                .execute(&sql, &[&DAILY, &time])
                .await
                .context("ZOSIMA_DAILY is not a time like 09:00")?;
        }
        Ok(())
    }

    /// Makes a task of each wake-up whose time has come. Returns how many started.
    pub async fn start_due(&self, folder: &str, models: &str) -> Result<u64> {
        let sql = format!(
            "with due as (
                 select id, text, nextval(pg_get_serial_sequence('tasks', 'id')) as task
                 from messages where due_at <= now() and task_id is null
             ), made as (
                 insert into tasks (id, title, folder, model) overriding system value
                 select task, left(text, 100), $1, coalesce(({CHOSEN_MODELS}), $2) from due
             )
             update messages m set task_id = due.task from due where m.id = due.id"
        );
        Ok(self.db.execute(&sql, &[&folder, &models]).await?)
    }

    /// Which of these tasks another program changed to waiting, to stop them,
    /// together with how long ago `updated_at` was set.
    pub async fn waiting(&self, tasks: &[i64]) -> Result<Vec<(i64, Duration)>> {
        let rows = self
            .db
            .query(
                "select id, extract(epoch from greatest(now() - updated_at, interval '0'))::float8
                 from tasks where id = any($1) and state = 'waiting'",
                &[&tasks],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| {
                let secs: f64 = row.get(1);
                let ago = Duration::try_from_secs_f64(secs).unwrap_or(Duration::ZERO);
                (row.get(0), ago)
            })
            .collect())
    }

    /// Changes the state of a task that this program may not have open. It
    /// happened `ago`: messages that came later start a stopped task again.
    pub async fn mark(&self, id: i64, state: &str, ago: Duration) -> Result<()> {
        self.db
            .execute(
                "update tasks set state = $2, updated_at = now() - make_interval(secs => $3)
                 where id = $1",
                &[&id, &state, &ago.as_secs_f64()],
            )
            .await?;
        Ok(())
    }

    /// Marks a task as stopped (`waiting`) at `now() - ago` and atomically marks
    /// any unread user messages from before that stop as `done`, so cancelled
    /// prompts never resurrect on a later message.
    pub async fn mark_stopped(&self, id: i64, ago: Duration) -> Result<()> {
        self.db
            .execute(
                "with stop_time as (
                     select now() - make_interval(secs => $2) as at
                 ),
                 stopped as (
                     update tasks
                     set state = 'waiting', updated_at = (select at from stop_time)
                     where id = $1
                     returning id
                 )
                 update messages m
                 set done = true
                 from stopped, stop_time
                 where m.task_id = stopped.id
                     and m.from_user
                     and not m.done
                     and m.created_at <= stop_time.at",
                &[&id, &ago.as_secs_f64()],
            )
            .await?;
        Ok(())
    }

    /// Applies a stop that arrived while PostgreSQL was down. Does not turn an
    /// already-finished task into `waiting` unless it has an unread user message
    /// from before the stop, marks pre-stop unread messages `done`, and stops
    /// helpers only when the task itself transitions.
    pub async fn stop_pending(&self, id: i64, ago: Duration) -> Result<()> {
        self.db
            .execute(
                "with stop_time as (
                     select now() - make_interval(secs => $2) as at
                 ),
                 stopped as (
                     update tasks
                     set state = 'waiting', updated_at = (select at from stop_time)
                     where id = $1 and (state = 'running' or exists (
                         select 1 from messages m
                         where m.task_id = tasks.id and m.from_user and not m.done
                             and m.created_at <= (select at from stop_time)))
                     returning id
                 ),
                 stopped_helpers as (
                     update tasks h
                     set state = 'waiting', updated_at = now()
                     from stopped
                     where h.parent = stopped.id and h.state = 'running'
                 )
                 update messages m
                 set done = true
                 from stopped, stop_time
                 where m.task_id = stopped.id
                     and m.from_user
                     and not m.done
                     and m.created_at <= stop_time.at",
                &[&id, &ago.as_secs_f64()],
            )
            .await?;
        Ok(())
    }

    /// Cancels unread user messages on task `id` that arrived at or before `now() - ago`
    /// (for example, a file that was still downloading when `/stop` arrived). Only sets
    /// the task itself to `waiting` when it is an unlocked, brand-new task with no steps
    /// and no newer unread messages, so concurrent or newer work is never disturbed.
    pub async fn cancel_superseded_message(&self, id: i64, ago: Duration) -> Result<()> {
        let sql = format!(
            "with stop_time as (
                 select now() - make_interval(secs => $2) as at
             ),
             cancelled as (
                 update messages m
                 set done = true
                 from stop_time
                 where m.task_id = $1
                     and m.from_user
                     and not m.done
                     and m.created_at <= stop_time.at
                 returning m.id
             )
             update tasks t
             set state = 'waiting', updated_at = (select at from stop_time)
             where t.id = $1
                 and t.state = 'running'
                 and not {}
                 and exists (select 1 from cancelled)
                 and not exists (select 1 from steps s where s.task_id = t.id)
                 and not exists (
                     select 1 from messages m
                     where m.task_id = t.id and m.from_user and not m.done
                         and m.id not in (select id from cancelled)
                 )",
            is_locked("t")
        );
        self.db.execute(&sql, &[&id, &ago.as_secs_f64()]).await?;
        Ok(())
    }

    /// Stops a task that is not currently tracked by the service: either running
    /// in another process (`zosima run`), queued for a free slot, or idle. Runs
    /// atomically in one statement so delayed stops older than a newer message do
    /// not falsely cancel or misreport queued work, and stops helpers only when
    /// the task itself transitions out of running/queued.
    pub async fn stop_task(&self, id: i64, ago: Duration) -> Result<StopOutcome> {
        let locked = is_locked("t");
        let sql = format!(
            "with stop_time as (
                 select now() - make_interval(secs => $2) as at
             ),
             target as (
                 select t.id, t.state, {locked} as locked, t.parent is null as is_root,
                     exists (
                         select 1 from messages m
                         where m.task_id = t.id and m.from_user
                     ) as has_user_msg,
                     exists (
                         select 1 from messages m
                         where m.task_id = t.id and m.from_user and not m.done
                             and (t.state = 'finished' or m.created_at > t.updated_at)
                             and m.created_at <= (select at from stop_time)
                     ) as has_pre_stop_unread
                 from tasks t
                 where t.id = $1
                 for update
             ),
             should_stop as (
                 select id, state, locked, is_root, has_user_msg
                 from target
                 where state = 'running' or has_pre_stop_unread
             ),
             stopped_task as (
                 update tasks t
                 set state = 'waiting', updated_at = (select at from stop_time)
                 from should_stop s
                 where t.id = s.id
                 returning t.id
             ),
             cancelled_msgs as (
                 update messages m
                 set done = true
                 from stopped_task st, stop_time
                 where m.task_id = st.id
                     and m.from_user
                     and not m.done
                     and m.created_at <= stop_time.at
                 returning m.id
             ),
             stopped_helpers as (
                 update tasks h
                 set state = 'waiting', updated_at = now()
                 from should_stop s
                 where h.parent = s.id and h.state = 'running'
                 returning h.id
             )
             select s.state, s.locked, s.is_root, s.has_user_msg,
                 exists (select 1 from cancelled_msgs) as cancelled,
                 (select count(*) from stopped_helpers) as helpers_stopped
             from should_stop s"
        );
        let Some(row) = self.db.query_opt(&sql, &[&id, &ago.as_secs_f64()]).await? else {
            return Ok(StopOutcome::Idle);
        };
        let state: String = row.get(0);
        let locked: bool = row.get(1);
        let is_root: bool = row.get(2);
        let has_user_msg: bool = row.get(3);
        let cancelled: bool = row.get(4);
        if state == "running" {
            if !locked && is_root && has_user_msg {
                Ok(StopOutcome::Queued)
            } else {
                Ok(StopOutcome::Running)
            }
        } else if cancelled {
            Ok(StopOutcome::Queued)
        } else {
            Ok(StopOutcome::Idle)
        }
    }

    /// Leaves a message or file for the user. The service sends it. A plain answer
    /// would not reach a task that Zosima started, so the message says how.
    pub async fn send(&self, task: Option<i64>, text: &str, file: Option<&str>) -> Result<i64> {
        let row = self
            .db
            .query_one(
                "insert into messages (task_id, from_user, text, file, is_answer)
                 select $1, false, $2 || case when count(*) > 0 and count(*) = count(due_at)
                     then E'\\n\\n[To answer, reply to this message. Task ' || $1::bigint || ']'
                     else '' end, $3, false
                 from messages where task_id = $1 and from_user returning id",
                &[&task, &clean(text), &file],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Queues a recovered assistant answer for the user and marks it `is_answer = true`
    /// so `has_undelivered_answer` treats it as delivered.
    pub async fn send_answer(&self, task: i64, text: &str) -> Result<i64> {
        let row = self
            .db
            .query_one(
                "insert into messages (task_id, from_user, text, is_answer)
                 values ($1, false, $2, true) returning id",
                &[&task, &clean(text)],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Delivery status of a queued outgoing message. Waits until `done = true` so
    /// a refused-file fallback (`file_refused`) finishes sending its text before
    /// reporting `Delivery::TextOnly`, and bails only on total delivery failure.
    pub async fn was_sent(&self, id: i64) -> Result<Delivery> {
        let row = self
            .db
            .query_one(
                "select done, platform_id, error from messages where id = $1",
                &[&id],
            )
            .await?;
        let done: bool = row.get(0);
        if !done {
            return Ok(Delivery::Pending);
        }
        let number: Option<String> = row.get(1);
        let error: Option<String> = row.get(2);
        match (number, error) {
            (Some(_), None) => Ok(Delivery::Sent),
            (Some(_), Some(err)) => Ok(Delivery::TextOnly(err)),
            (None, Some(err)) => bail!("not sent: {err}"),
            (None, None) => Ok(Delivery::Sent),
        }
    }

    /// Its tasks get another place when they need one.
    pub async fn forget_place(&self, platform: &str, place: &str) -> Result<()> {
        let sql = "update tasks set place = null where platform = $1 and place = $2";
        self.db.execute(sql, &[&platform, &place]).await?;
        Ok(())
    }

    /// The messages that `platform` must send. Each one goes where its task is, and
    /// those of no task to the one of `enabled` where the user wrote last.
    pub async fn unsent(&self, platform: &str, enabled: &[&str]) -> Result<Vec<Unsent>> {
        let of_task = format!(
            "update tasks set platform = {LAST_PLATFORM}, place = null
             where (platform is null or platform <> all($1)) and id in (
                 select task_id from messages where not from_user and not done)"
        );
        let of_message = format!(
            "update messages m
             set platform = coalesce(
                 (select t.platform from tasks t where t.id = m.task_id), {LAST_PLATFORM})
             where not from_user and not done and (platform is null or platform <> all($1))"
        );
        for sql in [of_task, of_message] {
            self.db.execute(&sql, &[&enabled]).await?;
        }
        let rows = self
            .db
            .query(
                "select id, task_id, text, file from messages
                 where not from_user and not done and platform = $1 order by id limit 20",
                &[&platform],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| Unsent {
                id: row.get(0),
                task: row.get(1),
                text: row.get(2),
                file: row.get(3),
            })
            .collect())
    }

    /// Marks the file part of an unsent message as already delivered so retries only send its text.
    pub async fn file_sent(&mut self, id: i64, task: Option<i64>, number: &str) -> Result<()> {
        let change = self.db.transaction().await?;
        change
            .execute("update messages set file = null where id = $1", &[&id])
            .await?;
        if let Some(task) = task {
            change
                .execute(
                    "insert into messages (task_id, from_user, text, platform, platform_id, done)
                     select $1, false, '', platform, $2, true from messages where id = $3",
                    &[&task, &number, &id],
                )
                .await?;
        }
        change.commit().await?;
        Ok(())
    }

    /// Clears a file that could not be sent, updates the text with the reason,
    /// and records the error so the accompanying text can still be delivered.
    pub async fn file_refused(&self, id: i64, text: &str, error: &str) -> Result<()> {
        self.db
            .execute(
                "update messages set file = null, text = $2, error = $3 where id = $1",
                &[&id, &clean(text), &error],
            )
            .await?;
        Ok(())
    }

    pub async fn sent(&self, id: i64, result: Result<String, String>) -> Result<()> {
        let (number, error) = match result {
            Ok(number) => (Some(number), None),
            Err(error) => (None, Some(error)),
        };
        self.db
            .execute(
                "update messages set done = true, platform_id = $2, error = coalesce($3, error)
                 where id = $1",
                &[&id, &number, &error],
            )
            .await?;
        Ok(())
    }

    /// Marks an outgoing message as sent with its final message number and
    /// records any earlier split-chunk numbers for reply routing in one transaction.
    pub async fn sent_many(
        &mut self,
        id: i64,
        task: Option<i64>,
        numbers: &[String],
    ) -> Result<()> {
        let (last, others) = numbers.split_last().context("nothing was sent")?;
        let change = self.db.transaction().await?;
        if let Some(task) = task {
            for number in others {
                change
                    .execute(
                        "insert into messages (task_id, from_user, text, platform, platform_id, done)
                         select $1, false, '', platform, $2, true from messages
                         where id = $3 and exists (select 1 from tasks where id = $1)",
                        &[&task, number, &id],
                    )
                    .await?;
            }
        }
        change
            .execute(
                "update messages set done = true, platform_id = $2 where id = $1",
                &[&id, last],
            )
            .await?;
        change.commit().await?;
        Ok(())
    }

    /// Remembers a message that was sent directly, so that the user can reply to it.
    pub async fn add_sent(&self, task: i64, platform: &str, number: &str) -> Result<()> {
        self.db
            .execute(
                "insert into messages (task_id, from_user, text, platform, platform_id, done)
                 select $1, false, '', $2, $3, true
                 where exists (select 1 from tasks where id = $1)",
                &[&task, &platform, &number],
            )
            .await?;
        Ok(())
    }

    /// The overview for the user: running tasks, and the last ones that are not.
    /// `link` gets the platform and the place of a task.
    pub async fn overview(
        &self,
        link: &(dyn Fn(&str, &str) -> Option<String> + Sync),
    ) -> Result<String> {
        let locked_t = is_locked("t");
        let locked_h = is_locked("h");
        let sql = format!(
            "with shown as (
                 select t.id,
                     case when t.state = 'running' and not {locked_t}
                         then 'waiting' else t.state end as state,
                     t.title,
                     (select count(*) from tasks h
                         where h.parent = t.id and h.state = 'running' and {locked_h}) as helpers,
                     extract(epoch from now() - t.updated_at)::bigint as age,
                     t.updated_at, t.platform, t.place
                 from tasks t where t.parent is null
             ), picked as (
                 select * from shown
                 where state = 'running' or id in (
                     select id from shown where state <> 'running'
                     order by updated_at desc limit 8)
             )
             select p.id, p.state, p.title, p.helpers, p.age,
                 u.tokens,
                 st.step_text,
                 st.step_age,
                 p.platform, p.place
             from picked p
             left join lateral (
                 select (input_tokens + output_tokens)::bigint as tokens
                 from usage
                 where p.state = 'running' and task_id = p.id
                 order by id desc limit 1
             ) u on true
             left join lateral (
                 select left(text, 200) as step_text,
                     extract(epoch from now() - created_at)::bigint as step_age
                 from steps
                 where p.state = 'running' and task_id = p.id and kind = 'function_call'
                 order by id desc limit 1
             ) st on true
             order by p.state = 'running' desc, p.updated_at desc"
        );
        let rows = self.db.query(&sql, &[]).await?;
        let mut text = String::new();
        for row in &rows {
            let (id, state, title): (i64, &str, &str) = (row.get(0), row.get(1), row.get(2));
            let title: String = title.chars().take(60).collect();
            let title = title.split_whitespace().collect::<Vec<_>>().join(" ");
            let more = match row.get::<_, i64>(3) {
                _ if state != "running" => {
                    let ago = Duration::from_secs(row.get::<_, i64>(4).max(0) as u64);
                    format!(", {} ago", duration(ago))
                }
                0 => String::new(),
                helpers => format!(", helpers: {helpers}"),
            };
            let mut detail = String::new();
            if let (Some(platform), Some(place)) = (row.get(8), row.get(9))
                && let Some(link) = link(platform, place)
            {
                detail += &format!(" {link}");
            }
            if state == "running" {
                if let Some(tokens) = row.get::<_, Option<i64>>(5) {
                    detail += &format!(" · {}k", (tokens + 500) / 1000);
                }
                if let (Some(step_text), Some(step_age)) =
                    (row.get::<_, Option<&str>>(6), row.get::<_, Option<i64>>(7))
                {
                    let step = step_text.split_whitespace().collect::<Vec<_>>().join(" ");
                    if !step.is_empty() {
                        let step = match step.char_indices().nth(80) {
                            Some((end, _)) => format!("{}…", &step[..end]),
                            None => step,
                        };
                        let ago = Duration::from_secs(step_age.max(0) as u64);
                        detail += &format!(" · {step}, {} ago", duration(ago));
                    }
                }
            }
            text += &format!("{id} ({state}{more}): {title}{detail}\n");
        }
        if rows.is_empty() {
            text += "There are no tasks.\n";
        }
        let mut planned = String::new();
        for wake in self.planned().await?.iter().take(5) {
            let text: String = wake.text.chars().take(60).collect();
            let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
            planned += &format!("{} ({}): {text}\n", wake.id, wake.time);
        }
        if !planned.is_empty() {
            text += &format!("\nPlanned wake-ups:\n{planned}");
        }
        // The total has no model and comes first, also when there is nothing to add up.
        let today = self
            .db
            .query(
                "select model, coalesce(sum(input_tokens), 0)::bigint,
                     coalesce(sum(cached_tokens), 0)::bigint, coalesce(sum(output_tokens), 0)::bigint
                 from usage where created_at >= current_date group by rollup (model)
                 order by grouping(model) desc, sum(input_tokens + output_tokens) desc, model",
                &[],
            )
            .await?;
        for row in &today {
            let name = match row.get(0) {
                None => "Tokens today",
                Some("") => "unknown model",
                Some(model) => model,
            };
            let thousands = |n: usize| (row.get::<_, i64>(n) + 500) / 1000;
            text += &format!(
                "\n{name}: {}k in ({}k cached), {}k out",
                thousands(1),
                thousands(2),
                thousands(3)
            );
        }
        Ok(text)
    }

    /// Fails when the task already has the most helpers it may have. The place is
    /// held until this program ends.
    pub async fn take_helper_place(&mut self, parent: i64) -> Result<()> {
        let parent = i32::try_from(parent)?;
        for place in 1..=MAX_HELPERS {
            let taken = self
                .db
                .query_one("select pg_try_advisory_lock($1, $2)", &[&parent, &place])
                .await?;
            if taken.get(0) {
                self.helper_place = Some((parent, place));
                return Ok(());
            }
        }
        bail!("{MAX_HELPERS} helpers are already running; wait until one is done")
    }

    /// Asks the running helpers of a task to stop. See `stop_requested`.
    pub async fn stop_helpers(&self, task: i64) -> Result<()> {
        self.db
            .execute(
                "update tasks set state = 'waiting', updated_at = now()
                 where parent = $1 and state = 'running'",
                &[&task],
            )
            .await?;
        Ok(())
    }

    /// Returns when another program changed the running task to waiting.
    /// `already_running` is true when the caller has already marked the task `running`
    /// before starting this watcher, preventing a first-second stop race.
    pub async fn stop_requested(&mut self, id: i64, already_running: bool) {
        let mut was_running = already_running;
        loop {
            if self.db.is_closed() {
                let _ = self.reconnect_once(None).await;
            }
            let state = self
                .db
                .query_one("select state from tasks where id = $1", &[&id])
                .await;
            // Without a database the task itself fails, with a clear message.
            if let Ok(row) = state {
                match row.get(0) {
                    "running" => was_running = true,
                    "waiting" if was_running => return,
                    _ => {}
                }
            }
            let wait = if was_running {
                Duration::from_secs(1)
            } else {
                Duration::from_millis(100)
            };
            tokio::time::sleep(wait).await;
        }
    }

    /// The conversation as the model gets it, with the model that made each item.
    pub async fn items(&self, task: &Task) -> Result<Vec<Item>> {
        let rows = self
            .db
            .query(
                "select item, model from steps where task_id = $1 and id >= coalesce(
                     (select max(id) from steps where task_id = $1 and kind = 'context'), 0)
                 order by id",
                &[&task.id],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|row| Item {
                value: row.get(0),
                model: row.get(1),
            })
            .collect())
    }

    /// Saves all items or none. Returns them as they were saved. `usage` comes with
    /// the model that made the items.
    pub async fn add(
        &mut self,
        task: &Task,
        items: Vec<Value>,
        usage: Option<(&str, &Usage)>,
    ) -> Result<Vec<Item>> {
        let model = usage.map_or("", |(model, _)| model);
        let items: Vec<Item> = items
            .into_iter()
            .map(|value| Item {
                value: clean_json(value),
                model: model.to_string(),
            })
            .collect();
        let change = self.db.transaction().await?;
        for item in &items {
            let kind = item.value["type"].as_str().unwrap_or("message");
            change
                .execute(
                    "insert into steps (task_id, kind, text, item, model)
                     values ($1, $2, $3, $4, $5)",
                    &[
                        &task.id,
                        &kind,
                        &item_text(&item.value),
                        &item.value,
                        &model,
                    ],
                )
                .await?;
        }
        if let Some((model, u)) = usage {
            change
                .execute(
                    "insert into usage (task_id, model, input_tokens, cached_tokens, output_tokens)
                     values ($1, $2, $3, $4, $5)",
                    &[&task.id, &model, &u.input, &u.cached, &u.output],
                )
                .await?;
        }
        change.commit().await?;
        Ok(items)
    }

    /// Saves one user message with its step number and local timestamp.
    pub async fn add_message(&self, task: &Task, text: &str) -> Result<Value> {
        let next = "select nextval(pg_get_serial_sequence('steps', 'id')), \
                    to_char(now(), 'YYYY-MM-DD HH24:MI TZ')";
        let row = self.db.query_one(next, &[]).await?;
        let (id, when): (i64, String) = (row.get(0), row.get(1));
        let item = clean_json(gateway::message(text, id, &when));
        self.db
            .execute(
                "insert into steps (id, task_id, kind, text, item) overriding system value
                 values ($1, $2, 'message', $3, $4)",
                &[&id, &task.id, &item_text(&item), &item],
            )
            .await?;
        Ok(item)
    }

    /// Tasks that are currently locked by any process, or resumable by the service.
    /// Killed `zosima run` / helper tasks (unlocked, without user messages or with a parent)
    /// are excluded so their expired logs and sandbox folders can be cleaned up.
    pub async fn active_task_ids(&self) -> Result<Vec<i64>> {
        let sql = format!(
            "select id from tasks t
             where {}
                 or (t.state = 'running' and t.parent is null
                     and exists (select 1 from messages m where m.task_id = t.id and m.from_user))",
            is_locked("t")
        );
        let rows = self.db.query(&sql, &[]).await?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    /// Strips inline base64 media payloads from earlier steps of `task_id` that
    /// have left the active conversation.
    async fn prune_media_before(&self, task_id: i64, before_step_id: i64) -> Result<u64> {
        let sql = format!(
            "select s.id from steps s
             where s.task_id = $1 and s.id < $2
                 and s.kind in ('function_call_output', 'context')
                 and {HAS_MEDIA}
             order by s.id"
        );
        let ids: Vec<i64> = self
            .db
            .query(&sql, &[&task_id, &before_step_id])
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        self.prune_steps_media(&ids, false).await
    }

    /// Strips inline base64 media payloads from steps of unlocked tasks that have
    /// either left the active conversation or stayed inactive for longer than `older_than`.
    pub async fn prune_old_media(&self, older_than: Duration) -> Result<u64> {
        let secs = older_than.as_secs_f64();
        let sql = format!(
            "select s.id from steps s
             join tasks t on t.id = s.task_id
             where s.kind in ('function_call_output', 'context')
                 and not {}
                 and (
                     (
                         (t.state <> 'running' or t.parent is not null or not exists (
                             select 1 from messages m
                             where m.task_id = t.id and m.from_user
                         ))
                         and t.updated_at < now() - make_interval(secs => $1)
                     )
                     or s.id < coalesce((
                         select max(c.id) from steps c
                         where c.task_id = s.task_id and c.kind = 'context'
                     ), 0)
                 )
                 and {HAS_MEDIA}
             order by s.id",
            is_locked("t")
        );
        let ids: Vec<i64> = self
            .db
            .query(&sql, &[&secs])
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        self.prune_steps_media(&ids, true).await
    }

    /// Strips inline media one step at a time so peak memory stays bounded even if
    /// many large files accumulated.
    async fn prune_steps_media(&self, ids: &[i64], only_unlocked: bool) -> Result<u64> {
        let mut pruned = 0u64;
        let lock_guard = if only_unlocked {
            format!(" and not {}", is_locked("t"))
        } else {
            String::new()
        };
        let select_sql = format!(
            "select s.item from steps s join tasks t on t.id = s.task_id
             where s.id = $1{lock_guard}"
        );
        let update_sql = format!(
            "update steps s set item = $2 from tasks t
             where s.id = $1 and t.id = s.task_id{lock_guard}"
        );
        for &id in ids {
            let Some(row) = self.db.query_opt(&select_sql, &[&id]).await? else {
                continue;
            };
            let mut item: Value = row.get(0);
            if strip_media(&mut item) {
                pruned += self.db.execute(&update_sql, &[&id, &item]).await?;
            }
        }
        Ok(pruned)
    }

    /// Saves one item that contains its own step number.
    pub async fn add_numbered(
        &self,
        task: &Task,
        kind: &str,
        item: impl FnOnce(i64) -> Value,
    ) -> Result<Value> {
        self.insert_numbered(task, kind, item)
            .await
            .map(|(_, item)| item)
    }

    async fn insert_numbered(
        &self,
        task: &Task,
        kind: &str,
        item: impl FnOnce(i64) -> Value,
    ) -> Result<(i64, Value)> {
        let next = "select nextval(pg_get_serial_sequence('steps', 'id'))";
        let id: i64 = self.db.query_one(next, &[]).await?.get(0);
        let item = clean_json(item(id));
        self.db
            .execute(
                "insert into steps (id, task_id, kind, text, item) overriding system value
                 values ($1, $2, $3, $4, $5)",
                &[&id, &task.id, &kind, &item_text(&item), &item],
            )
            .await?;
        Ok((id, item))
    }

    /// Replaces the conversation with `summary` and the steps in `keep`. Returns
    /// the item that the new conversation starts with.
    pub async fn shorten(&self, task: &Task, summary: &str, keep: &[i64]) -> Result<Value> {
        let kept = self
            .db
            .query(
                "select s.id, s.kind, s.item, (
                     select c.text from steps c
                     where c.task_id = s.task_id and c.kind = 'function_call' and c.id < s.id
                         and c.item->'call_id' = s.item->'call_id'
                     order by c.id desc limit 1)
                 from steps s where s.task_id = $1 and s.id = any($2) order by s.id",
                &[&task.id, &keep],
            )
            .await?;
        if let Some(id) = keep
            .iter()
            .find(|id| !kept.iter().any(|row| row.get::<_, i64>(0) == **id))
        {
            bail!("this task has no step {id}");
        }
        let dropped = self
            .db
            .query(
                "select id from steps where task_id = $1 and kind = 'message'
                     and item->>'role' = 'user' and id <> all($2) order by id",
                &[&task.id, &keep],
            )
            .await?;
        let dropped: Vec<String> = dropped
            .iter()
            .map(|r| r.get::<_, i64>(0).to_string())
            .collect();

        let prev_context: Option<Value> = self
            .db
            .query_opt(
                "select item from steps
                 where task_id = $1 and kind = 'context' order by id desc limit 1",
                &[&task.id],
            )
            .await?
            .map(|row| row.get(0));

        let text = |text: String| json!({ "type": "input_text", "text": text });
        let mut intro = format!(
            "[You shortened the conversation of task {} with the context tool. This is the new \
             start. The full text is still in the history.]\n",
            task.id
        );
        if !dropped.is_empty() {
            intro += &format!("[User messages not kept: steps {}.]\n", dropped.join(", "));
        }
        let mut content = vec![text(format!("{intro}\nYour summary:\n{summary}"))];
        for row in &kept {
            let (id, kind, item): (i64, &str, Value) = (row.get(0), row.get(1), row.get(2));
            let parts = item["output"].as_array().or(item["content"].as_array());
            let media: Vec<Value> = parts
                .into_iter()
                .flatten()
                .filter(|p| p["type"] == "input_image" || p["type"] == "input_file")
                .cloned()
                .collect();
            // When an earlier `shorten` already pruned media from the original step,
            // carry the kept text and media forward from the newest `context` step.
            if media.is_empty()
                && let Some(prev) = prev_context.as_ref()
                && let Some(carried) = kept_from_context(prev, id)
            {
                content.extend(carried);
                continue;
            }
            let what = match row.get::<_, Option<&str>>(3) {
                Some(call) => format!("result of {call}"),
                None if item["role"] == "user" => "message from the user".into(),
                None => kind.replace('_', " "),
            };
            content.push(text(format!(
                "[Kept: step {id}, {what}]\n{}",
                item_text(&item)
            )));
            content.extend(media);
        }
        let (id, item) = self
            .insert_numbered(
                task,
                "context",
                |_| json!({ "type": "message", "role": "user", "content": content }),
            )
            .await?;
        if let Err(error) = self.prune_media_before(task.id, id).await {
            eprintln!("task {}: pruning old media failed: {error:#}", task.id);
        }
        Ok(item)
    }

    /// Emergency compaction when a request exceeds the model's context limit.
    /// Keeps the start of the conversation (e.g. first user message or previous summary),
    /// the latest user messages, and short text excerpts of recent steps, without media
    /// blobs. Dropped user messages are named by step number, and everything stays in
    /// PostgreSQL.
    pub async fn compact_overflow(&self, task: &Task, items: &[Item]) -> Result<Value> {
        let text_part = |text: String| json!({ "type": "input_text", "text": text });
        let user_rows = self
            .db
            .query(
                "select id, item from steps
                 where task_id = $1 and id >= coalesce(
                     (select max(id) from steps where task_id = $1 and kind = 'context'), 0)
                     and (kind = 'context' or (kind = 'message' and item->>'role' = 'user'))
                 order by id",
                &[&task.id],
            )
            .await?;
        let selected: Vec<(i64, Value)> = if user_rows.len() <= 5 {
            user_rows
                .into_iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect()
        } else {
            let mut kept = vec![(user_rows[0].get(0), user_rows[0].get(1))];
            for row in &user_rows[user_rows.len() - 4..] {
                kept.push((row.get(0), row.get(1)));
            }
            kept
        };
        let kept_ids: Vec<i64> = selected.iter().map(|(id, _)| *id).collect();
        let dropped = self
            .db
            .query(
                "select id from steps where task_id = $1 and kind = 'message'
                     and item->>'role' = 'user' and id <> all($2) order by id",
                &[&task.id, &kept_ids],
            )
            .await?;
        let dropped: Vec<String> = dropped
            .iter()
            .map(|r| r.get::<_, i64>(0).to_string())
            .collect();

        let mut intro = format!(
            "[The conversation of task {} exceeded the model's context limit, so Zosima \
             shortened it automatically to continue. Everything before this is still in \
             PostgreSQL (table steps, task_id = {}). Check anything you need there, and use \
             the context tool sooner.]",
            task.id, task.id
        );
        if !dropped.is_empty() {
            intro += &format!("\n[User messages not kept: steps {}.]", dropped.join(", "));
        }
        let mut content = vec![text_part(intro)];

        for (index, (_, msg)) in selected.iter().enumerate() {
            // The first item may be a previous `context` summary with kept instructions,
            // unless it is the only item and must itself shrink below the compaction trigger.
            let limit = if index == 0 && items.len() > 1 {
                16_000
            } else if index == 0 {
                8_000
            } else {
                4_000
            };
            let text = truncate_chars(&item_text(msg), limit);
            if !text.is_empty() {
                content.push(text_part(format!("[User message]\n{text}")));
            }
        }

        let recent: Vec<&Value> = items
            .iter()
            .map(|i| &i.value)
            .filter(|v| v["type"] != "reasoning" && v["role"] != "user")
            .collect();
        let tail = &recent[recent.len().saturating_sub(6)..];
        for item in tail {
            let text = truncate_chars(&item_text(item), 1_500);
            if !text.is_empty() {
                let kind = item["type"].as_str().unwrap_or("step").replace('_', " ");
                content.push(text_part(format!("[Recent {kind}]\n{text}")));
            }
        }

        let (id, item) = self
            .insert_numbered(
                task,
                "context",
                |_| json!({ "type": "message", "role": "user", "content": content }),
            )
            .await?;
        if let Err(error) = self.prune_media_before(task.id, id).await {
            eprintln!("task {}: pruning old media failed: {error:#}", task.id);
        }
        Ok(item)
    }

    pub async fn usage(&self, task: &Task) -> Result<Usage> {
        let row = self
            .db
            .query_one(
                "select coalesce(sum(input_tokens), 0)::bigint, coalesce(sum(cached_tokens), 0)::bigint,
                 coalesce(sum(output_tokens), 0)::bigint from usage
                 where task_id = $1 or task_id in (select id from tasks where parent = $1)",
                &[&task.id],
            )
            .await?;
        Ok(Usage {
            input: row.get(0),
            cached: row.get(1),
            output: row.get(2),
        })
    }
}

/// SQL predicate: a program currently holds the advisory lock of `alias.id`.
fn is_locked(alias: &str) -> String {
    format!(
        "exists (
             select 1 from pg_locks l
             where l.locktype = 'advisory' and l.objsubid = 1 and l.granted
                 and (l.classid::bigint << 32) | l.objid::bigint = {alias}.id
                 and l.database = (select oid from pg_database
                     where datname = current_database()))"
    )
}

/// The task that a message to `target` would reach, if there is one.
async fn find_task(
    db: &impl GenericClient,
    platform: &str,
    place: &str,
    target: &Target,
) -> Result<Option<i64>> {
    let row = match target {
        Target::New => None,
        Target::Newest => db.query_opt(CURRENT_TASK, &[&platform]).await?,
        Target::Reply(id) => db.query_opt(TASK_OF_MESSAGE, &[&platform, id]).await?,
        Target::Place => {
            let sql = "select id from tasks where platform = $1 and place = $2
                       order by id desc limit 1";
            db.query_opt(sql, &[&platform, &place]).await?
        }
    };
    Ok(row.and_then(|row| row.get(0)))
}

/// SQL: the platform where the user wrote last. All are equal, so when the user has
/// written on none of them yet, any will do.
const LAST_PLATFORM: &str = "coalesce((
    select platform from messages where from_user and platform = any($1)
    order by id desc limit 1), ($1::text[])[1])";

/// The newest task of the user on a platform, unless "/new" came after it.
/// Not one that Zosima started, unless the user has replied in it.
/// Ordered by the monotonic message ID of each task's first user message so
/// silent wake-ups replied to after `/new` become current and clock steps
/// cannot break task routing.
const CURRENT_TASK: &str = "select (
    select u.task_id from (
        select task_id, min(id) as first_msg
        from messages
        where from_user and due_at is null and task_id is not null and platform = $1
        group by task_id
    ) u
    where u.first_msg > coalesce((
        select max(id) from messages
        where from_user and task_id is null and due_at is null and text = '/new'
            and platform = $1
    ), 0)
    order by u.first_msg desc, u.task_id desc
    limit 1
)";

/// What the user chose last with /model. Null after "/model auto".
const CHOSEN_MODELS: &str = "select nullif(substr(text, 8), 'auto') from messages
    where from_user and task_id is null and due_at is null and text like '/model %' order by id desc limit 1";

/// The time of a wake-up, for people.
const TIME: &str = "coalesce(to_char(due_at, 'YYYY-MM-DD HH24:MI TZ'), due_at::text)";

fn wake(row: &tokio_postgres::Row) -> Wake {
    Wake {
        id: row.get(0),
        time: row.get(1),
        text: row.get(2),
    }
}

const TASK_OF_MESSAGE: &str = "select task_id from messages
    where platform = $1 and platform_id = $2 and task_id is not null order by id desc limit 1";

/// SQL predicate: `s.item` contains an inline `input_image` or `input_file` payload.
const HAS_MEDIA: &str = "(
    s.item->'output' @> '[{\"type\": \"input_image\"}]'::jsonb
    or s.item->'output' @> '[{\"type\": \"input_file\"}]'::jsonb
    or s.item->'content' @> '[{\"type\": \"input_image\"}]'::jsonb
    or s.item->'content' @> '[{\"type\": \"input_file\"}]'::jsonb
)";

/// Replaces inline `input_image` and `input_file` payloads in a step item with
/// compact `input_text` placeholders so old base64 blobs do not bloat PostgreSQL
/// while keeping the JSON valid for older Zosima versions and resumed tasks.
fn strip_media(item: &mut Value) -> bool {
    let mut changed = false;
    for key in ["output", "content"] {
        let Some(parts) = item.get_mut(key).and_then(Value::as_array_mut) else {
            continue;
        };
        for part in parts {
            let replacement = match part["type"].as_str() {
                Some("input_image") => Some("[image omitted from history]".to_string()),
                Some("input_file") => match part["filename"].as_str().filter(|s| !s.is_empty()) {
                    Some(name) => Some(format!("[file omitted from history: {name}]")),
                    None => Some("[file omitted from history]".to_string()),
                },
                _ => None,
            };
            if let Some(text) = replacement {
                *part = json!({ "type": "input_text", "text": text });
                changed = true;
            }
        }
    }
    changed
}

/// Finds a previously kept step inside an existing `context` item and returns
/// its `[Kept: step {id}, ...]` text part together with any immediately following
/// media parts (`input_image` / `input_file`), if at least one media part is present.
fn kept_from_context(context_item: &Value, step_id: i64) -> Option<Vec<Value>> {
    let parts = context_item["content"].as_array()?;
    let prefix = format!("[Kept: step {step_id}, ");
    let start = parts.iter().position(|part| {
        part["type"] == "input_text"
            && part["text"]
                .as_str()
                .is_some_and(|text| text.starts_with(&prefix))
    })?;
    let mut end = start + 1;
    while end < parts.len()
        && (parts[end]["type"] == "input_image" || parts[end]["type"] == "input_file")
    {
        end += 1;
    }
    (end > start + 1).then(|| parts[start..end].to_vec())
}

pub fn duration(time: Duration) -> String {
    match time.as_secs() {
        seconds @ 0..100 => format!("{seconds} s"),
        seconds @ 100..6000 => format!("{} min", (seconds + 30) / 60),
        seconds @ 6000..172_800 => format!("{} h {} min", seconds / 3600, seconds % 3600 / 60),
        seconds => format!("{} days", seconds / 86400),
    }
}

fn truncate_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}… [truncated]", &text[..end]),
        None => text.to_string(),
    }
}

/// PostgreSQL cannot store the zero character, which programs do print.
fn clean(text: &str) -> String {
    text.replace('\0', "\u{fffd}")
}

fn clean_json(value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(clean(&text)),
        Value::Array(list) => list.into_iter().map(clean_json).collect(),
        Value::Object(map) => map
            .into_iter()
            .map(|(k, v)| (clean(&k), clean_json(v)))
            .collect(),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_media_replaces_blobs_and_is_idempotent() {
        let mut output_item = json!({
            "type": "function_call_output",
            "call_id": "1",
            "output": [
                { "type": "input_text", "text": "File /tmp/video.mp4" },
                { "type": "input_file", "filename": "video.mp4", "file_data": "data:video/mp4;base64,AAAA" }
            ]
        });
        assert!(strip_media(&mut output_item));
        assert_eq!(
            output_item["output"][1],
            json!({ "type": "input_text", "text": "[file omitted from history: video.mp4]" })
        );
        assert!(!strip_media(&mut output_item));

        let mut context_item = json!({
            "type": "message",
            "role": "user",
            "content": [
                { "type": "input_text", "text": "Summary" },
                { "type": "input_image", "image_url": "data:image/png;base64,BBBB" },
                { "type": "input_file", "file_data": "data:application/pdf;base64,CCCC" }
            ]
        });
        assert!(strip_media(&mut context_item));
        assert_eq!(
            context_item["content"][1],
            json!({ "type": "input_text", "text": "[image omitted from history]" })
        );
        assert_eq!(
            context_item["content"][2],
            json!({ "type": "input_text", "text": "[file omitted from history]" })
        );

        let mut plain = json!({ "type": "function_call_output", "call_id": "2", "output": "ok" });
        assert!(!strip_media(&mut plain));
    }

    #[test]
    fn kept_from_context_carries_forward_media_only() {
        let context = json!({
            "type": "message",
            "role": "user",
            "content": [
                { "type": "input_text", "text": "Summary" },
                { "type": "input_text", "text": "[Kept: step 10, result of read]\nFile /tmp/a.png" },
                { "type": "input_image", "image_url": "data:image/png;base64,AAAA" },
                { "type": "input_text", "text": "[Kept: step 11, message from the user]\nhello" },
                { "type": "input_text", "text": "[Kept: step 12, result of read]\nFile /tmp/b.pdf" },
                { "type": "input_file", "filename": "b.pdf", "file_data": "data:application/pdf;base64,BBBB" }
            ]
        });
        let kept10 = kept_from_context(&context, 10).unwrap();
        assert_eq!(kept10.len(), 2);
        assert_eq!(kept10[1]["type"], "input_image");

        // Step 11 has no media parts -> returns None so normal formatting runs.
        assert!(kept_from_context(&context, 11).is_none());

        let kept12 = kept_from_context(&context, 12).unwrap();
        assert_eq!(kept12.len(), 2);
        assert_eq!(kept12[1]["filename"], "b.pdf");

        // Prefix check does not collide step 1 with step 10.
        assert!(kept_from_context(&context, 1).is_none());
    }

    #[test]
    fn event_time_uses_the_date_only_for_pre_startup_messages() {
        let started = UNIX_EPOCH + Duration::from_secs(1_700_000_100);
        // Earlier than startup -> Wall timestamp.
        let earlier = EventTime::from_date(Some(1_700_000_050), started);
        assert_eq!(
            earlier,
            EventTime::Wall(UNIX_EPOCH + Duration::from_secs(1_700_000_050))
        );
        // At or after startup -> Monotonic.
        assert!(matches!(
            EventTime::from_date(Some(1_700_000_100), started),
            EventTime::Monotonic(_)
        ));
        assert!(matches!(
            EventTime::from_date(Some(1_700_000_200), started),
            EventTime::Monotonic(_)
        ));
        assert!(matches!(
            EventTime::from_date(None, started),
            EventTime::Monotonic(_)
        ));
    }
}
