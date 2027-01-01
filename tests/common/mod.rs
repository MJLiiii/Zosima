//! A real PostgreSQL and a fake model gateway for the tests.
#![allow(dead_code)] // Not every test file uses everything.

use serde_json::{Value, json};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zosima::agent::{Agent, ContextLimits};
use zosima::gateway::Gateway;
use zosima::history::{History, Task};
use zosima::tools::Tools;

/// A folder with its own PostgreSQL server.
pub struct Place {
    pub folder: tempfile::TempDir,
    server: Child,
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

impl Place {
    pub async fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let data = folder.path().join("db");
        let made = Command::new("initdb")
            .args(["--no-sync", "-A", "trust", "-U", "zosima", "-D"])
            .arg(&data)
            .output()
            .unwrap();
        assert!(made.status.success(), "{made:?}");
        let server = start_postgres(folder.path());
        let place = Self { folder, server };
        for _ in 0..200 {
            if tokio_postgres::connect(&place.database("zosima"), tokio_postgres::NoTls)
                .await
                .is_ok()
            {
                return place;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("PostgreSQL did not start");
    }

    /// Ends PostgreSQL at once, also its open connections.
    pub fn stop_postgres(&mut self) {
        let pid = self.server.id().to_string();
        Command::new("kill").args(["-INT", &pid]).status().unwrap();
        self.server.wait().unwrap();
    }

    pub fn start_postgres(&mut self) {
        self.server = start_postgres(self.folder.path());
    }

    /// Names for systemd units that no other test and no real task has.
    pub fn units(&self) -> String {
        let name = self.folder.path().file_name().unwrap();
        name.to_string_lossy().replace('.', "zosima-test-")
    }

    pub fn database(&self, user: &str) -> String {
        format!(
            "host={} user={user} dbname=postgres",
            self.folder.path().display()
        )
    }

    pub async fn sql(&self, user: &str, sql: &str) -> Result<Vec<String>, tokio_postgres::Error> {
        let (db, connection) =
            tokio_postgres::connect(&self.database(user), tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        let rows = db.simple_query(sql).await?;
        Ok(rows
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(row.get(0)?.to_string()),
                _ => None,
            })
            .collect())
    }

    /// The real program, with this folder as its home.
    pub fn program(&self, fake: &Fake, args: &[&str]) -> Command {
        let home = self.folder.path();
        std::fs::create_dir_all(home.join(".config/zosima")).unwrap();
        let key = home.join(".config/zosima/gateway-key");
        if !key.exists() {
            std::fs::write(&key, "test-key\n").unwrap();
        }
        let mut command = Command::new(env!("CARGO_BIN_EXE_zosima"));
        command
            .args(args)
            .current_dir(home)
            .env("HOME", home)
            .env("ZOSIMA_GATEWAY", &fake.url)
            .env("ZOSIMA_DATABASE", self.database("zosima"))
            .env("ZOSIMA_UNITS", self.units())
            // Zosima runs these tests too, and has settings of its own.
            .env_remove("ZOSIMA_MODEL")
            .env_remove("ZOSIMA_CONTEXT")
            .env_remove("ZOSIMA_PLATFORMS")
            .env_remove("ZOSIMA_PARENT")
            // Otherwise a test at 09:00 has one more task.
            .env("ZOSIMA_DAILY", "no")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    pub async fn agent(&self, fake: &Fake) -> (Agent, Task) {
        let history = History::open(&self.database("zosima"), "reader")
            .await
            .unwrap();
        let task = history
            .new_task("test", "/", "gpt-test", None, false)
            .await
            .unwrap();
        let gateway = Gateway::new(&fake.url, "test-key")
            .unwrap()
            .with_first_wait(Duration::from_millis(5));
        let tools = Tools::new(self.folder.path().into(), self.folder.path().join("logs"));
        (
            Agent {
                gateway,
                history,
                tools,
                instructions: "Be good.".into(),
                max_context: ContextLimits::fixed(1000),
                report: None,
            },
            task,
        )
    }
}

pub struct Fake {
    pub url: String,
    pub requests: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Fake {
    pub fn body(&self, n: usize) -> Value {
        self.requests.lock().unwrap()[n].1.clone()
    }
    pub fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

/// Gives one prepared response for each request.
pub async fn serve(responses: Vec<String>) -> Fake {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    tokio::spawn(async move {
        let mut responses = responses.into_iter();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, body) = receive(&mut socket).await;
            if head.is_empty() {
                continue;
            }
            let response = if head.starts_with("GET") {
                error(
                    "200 OK",
                    "",
                    json!({"data": [{"id": "gpt-test"}, {"id": "gpt-mini"}]}),
                )
            } else {
                seen.lock()
                    .unwrap()
                    .push((head, serde_json::from_str(&body).unwrap()));
                let Some(response) = responses.next() else {
                    return;
                };
                response
            };
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        }
    });
    Fake { url, requests }
}

pub async fn receive(socket: &mut tokio::net::TcpStream) -> (String, String) {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0; 4096];
        let n = match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => return (String::new(), String::new()),
            Ok(n) => n,
        };
        bytes.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&bytes);
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let lower = head.to_lowercase();
        let length = lower
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "));
        let length: usize = length.map_or(0, |length| length.parse().unwrap());
        // Not the length of the text, which differs when a file is not text.
        if bytes.len() >= head.len() + 4 + length {
            return (head.to_string(), body.to_string());
        }
    }
}

pub fn stream(events: &[Value]) -> String {
    let mut text =
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
            .to_string();
    for event in events {
        text += &format!(
            "event: {}\ndata: {event}\n\n",
            event["type"].as_str().unwrap()
        );
    }
    text
}

/// A complete reply. As from ChatGPT, the last event does not repeat the items.
pub fn reply(items: &[Value]) -> Vec<Value> {
    let mut events = vec![json!({"type": "response.created", "response": {}})];
    events.extend(
        items
            .iter()
            .map(|i| json!({"type": "response.output_item.done", "item": i})),
    );
    events.push(
        json!({"type": "response.completed", "response": {"output": [], "usage": {
        "input_tokens": 100, "input_tokens_details": {"cached_tokens": 80}, "output_tokens": 5}}}),
    );
    events
}

pub fn answer(text: &str) -> String {
    stream(&reply(&[says(text)]))
}

pub fn says(text: &str) -> Value {
    json!({"type": "message", "id": "m1", "role": "assistant", "status": "completed",
        "content": [{"type": "output_text", "text": text, "annotations": []}]})
}

pub fn call(id: &str, name: &str, arguments: Value) -> Value {
    json!({"type": "function_call", "id": format!("f{id}"), "status": "completed", "call_id": id,
        "name": name, "arguments": arguments.to_string()})
}

pub fn error(status: &str, headers: &str, body: Value) -> String {
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

pub fn outputs(request: &Value) -> Vec<String> {
    let items = request["input"].as_array().unwrap().iter();
    items
        .filter(|i| i["type"] == "function_call_output")
        .map(|i| {
            i["output"]
                .as_str()
                .map_or(i["output"].to_string(), str::to_string)
        })
        .collect()
}

pub async fn wait_for(what: impl Fn() -> bool) {
    for _ in 0..600 {
        if what() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("it did not happen");
}

pub fn shell(id: &str, command: &str) -> String {
    stream(&reply(&[call(id, "shell", json!({"command": command}))]))
}

fn start_postgres(folder: &std::path::Path) -> Child {
    Command::new("postgres")
        .arg("-D")
        .arg(folder.join("db"))
        .args(["-c", "listen_addresses=", "-c", "fsync=off", "-k"])
        .arg(folder)
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

/// A fake model that decides with a function, and can answer many at once.
pub async fn think(model: impl Fn(&Value) -> String + Send + Sync + 'static) -> Fake {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let (seen, model) = (requests.clone(), Arc::new(model));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (seen, model) = (seen.clone(), model.clone());
            tokio::spawn(async move {
                let (head, body) = receive(&mut socket).await;
                if head.is_empty() {
                    return;
                }
                let response = if head.starts_with("GET") {
                    let names = ["x-mini-low", "x-mini", "x-bad", "x-big"];
                    let names = names.map(|name| json!({ "id": name }));
                    error("200 OK", "", json!({ "data": names }))
                } else {
                    let body: Value = serde_json::from_str(&body).unwrap();
                    let response = model(&body);
                    seen.lock().unwrap().push((head, body));
                    response
                };
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    Fake { url, requests }
}
