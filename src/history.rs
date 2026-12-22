//! The history in PostgreSQL: the only place where Zosima keeps its state.

use crate::gateway::{Usage, item_text};
use anyhow::{Context, Result, bail};
use serde_json::Value;
use tokio_postgres::{Client, NoTls};

pub struct History {
    db: Client,
}

pub struct Task {
    pub id: i64,
    pub folder: String,
    pub model: String,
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

    pub async fn new_task(&self, title: &str, folder: &str, model: &str) -> Result<Task> {
        let row = self
            .db
            .query_one(
                "insert into tasks (title, folder, model) values ($1, $2, $3) returning id",
                &[&clean(title), &folder, &model],
            )
            .await?;
        self.open_task(row.get(0)).await
    }

    /// Fails when another program is working on the task.
    pub async fn open_task(&self, id: i64) -> Result<Task> {
        let row = self
            .db
            .query_opt("select folder, model from tasks where id = $1", &[&id])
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

    pub async fn items(&self, task: &Task) -> Result<Vec<Value>> {
        let rows = self
            .db
            .query(
                "select item from steps where task_id = $1 order by id",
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
