//! The history in PostgreSQL: the only place where Zosima keeps its state.

use crate::gateway::{Usage, item_text};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::time::Duration;
use tokio_postgres::{Client, NoTls};

/// How many helpers of one task may run at once.
const MAX_HELPERS: i32 = 3;

pub struct History {
    db: Client,
}

pub struct Task {
    pub id: i64,
    pub folder: String,
    pub model: String,
    /// Its tools see only its folder.
    pub sandbox: bool,
}

impl History {
    /// `address` is a PostgreSQL connection string. `reader` is the database
    /// user that may read the history, if it exists.
    pub async fn open(address: &str, reader: &str) -> Result<Self> {
        let (db, connection) = tokio_postgres::connect(address, NoTls)
            .await
            .context("cannot open the PostgreSQL database")?;
        // Ends by itself when the client is dropped. Errors also reach the client.
        tokio::spawn(connection);

        // Two programs that start together must not create the tables together.
        db.batch_execute("begin; select pg_advisory_xact_lock(0)")
            .await?;
        db.batch_execute(include_str!("schema.sql")).await?;
        let grant = db
            .query_opt(
                "select format('grant select on tasks, steps, usage to %I', rolname)
                 from pg_roles where rolname = $1 and rolname <> current_user",
                &[&reader],
            )
            .await?;
        if let Some(row) = grant {
            db.batch_execute(row.get(0)).await?;
        }
        db.batch_execute("commit").await?;
        Ok(Self { db })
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
                "select folder, model, sandbox from tasks where id = $1",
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
            bail!("task {id} is already running");
        }
        Ok(Task {
            id,
            folder: row.get(0),
            model: row.get(1),
            sandbox: row.get(2),
        })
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

    /// Fails when the task already has the most helpers it may have. The place is
    /// held until this program ends.
    pub async fn take_helper_place(&self, parent: i64) -> Result<()> {
        for place in 1..=MAX_HELPERS {
            let taken = self
                .db
                .query_one(
                    "select pg_try_advisory_lock($1, $2)",
                    &[&i32::try_from(parent)?, &place],
                )
                .await?;
            if taken.get(0) {
                return Ok(());
            }
        }
        bail!("{MAX_HELPERS} helpers are already running; wait until one is done")
    }

    /// Asks the running helpers of a task to stop. See `stop_requested`.
    pub async fn stop_helpers(&self, task: &Task) -> Result<()> {
        self.db
            .execute(
                "update tasks set state = 'waiting', updated_at = now()
                 where parent = $1 and state = 'running'",
                &[&task.id],
            )
            .await?;
        Ok(())
    }

    /// Returns when another program changed the running task to waiting.
    pub async fn stop_requested(&self, id: i64) {
        let mut was_running = false;
        loop {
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
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// The conversation as the model gets it.
    pub async fn items(&self, task: &Task) -> Result<Vec<Value>> {
        let rows = self
            .db
            .query(
                "select item from steps where task_id = $1 and id >= coalesce(
                     (select max(id) from steps where task_id = $1 and kind = 'context'), 0)
                 order by id",
                &[&task.id],
            )
            .await?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    /// Saves all items or none. Returns them as they were saved.
    pub async fn add(
        &mut self,
        task: &Task,
        items: Vec<Value>,
        usage: Option<&Usage>,
    ) -> Result<Vec<Value>> {
        let items: Vec<Value> = items.into_iter().map(clean_json).collect();
        let change = self.db.transaction().await?;
        for item in &items {
            let kind = item["type"].as_str().unwrap_or("message");
            change
                .execute(
                    "insert into steps (task_id, kind, text, item) values ($1, $2, $3, $4)",
                    &[&task.id, &kind, &item_text(item), item],
                )
                .await?;
        }
        if let Some(u) = usage {
            change
                .execute(
                    "insert into usage (task_id, input_tokens, cached_tokens, output_tokens)
                     values ($1, $2, $3, $4)",
                    &[&task.id, &u.input, &u.cached, &u.output],
                )
                .await?;
        }
        change.commit().await?;
        Ok(items)
    }

    /// Saves one item that contains its own step number.
    pub async fn add_numbered(
        &self,
        task: &Task,
        kind: &str,
        item: impl FnOnce(i64) -> Value,
    ) -> Result<Value> {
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
        Ok(item)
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
            let what = match row.get::<_, Option<&str>>(3) {
                Some(call) => format!("result of {call}"),
                None if item["role"] == "user" => "message from the user".into(),
                None => kind.replace('_', " "),
            };
            content.push(text(format!(
                "[Kept: step {id}, {what}]\n{}",
                item_text(&item)
            )));
            let parts = item["output"].as_array().or(item["content"].as_array());
            let images = parts
                .into_iter()
                .flatten()
                .filter(|p| p["type"] == "input_image");
            content.extend(images.cloned());
        }
        self.add_numbered(
            task,
            "context",
            |_| json!({ "type": "message", "role": "user", "content": content }),
        )
        .await
    }

    pub async fn usage(&self, task: &Task) -> Result<Usage> {
        let row = self
            .db
            .query_one(
                "select coalesce(sum(input_tokens), 0)::bigint, coalesce(sum(cached_tokens), 0)::bigint,
                 coalesce(sum(output_tokens), 0)::bigint from usage where task_id = $1",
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
