//! The service, with a real PostgreSQL, a fake Telegram and a fake model.

mod common;

use common::*;
use serde_json::{Value, json};
use std::process::Child;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;

const USER: i64 = 4242;

#[derive(Default)]
struct Chat {
    updates: Vec<Value>,
    /// The number, the newest text and the file of each message from Zosima.
    sent: Vec<(i64, String, String)>,
    broken: bool,
    fail_commands: bool,
    fail_rich: u32,
    rate_limit_send: u32,
    delay_send_message: Duration,
    flaky_502_upload: u32,
    fail_plain_after: Option<u32>,
    fail_plain_count: u32,
    plain_sent: u32,
    fail_edit: u32,
    delay_edit: Duration,
    editing: bool,
    flaky_downloads: u32,
    slow_downloading: bool,
    last: i64,
}

struct Telegram {
    url: String,
    chat: Arc<Mutex<Chat>>,
}

impl Telegram {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let chat = Arc::new(Mutex::new(Chat::default()));
        let shared = chat.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let chat = shared.clone();
                tokio::spawn(async move {
                    let (head, body) = receive(&mut socket).await;
                    if head.is_empty() {
                        return;
                    }
                    let path = head.split(' ').nth(1).unwrap().to_string();
                    let answer = if path == "/file/botTEST:TOKEN/docs/notes.txt" {
                        "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nNOTES"
                            .into()
                    } else if path == "/file/botTEST:TOKEN/docs/slow.txt" {
                        chat.lock().unwrap().slow_downloading = true;
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        chat.lock().unwrap().slow_downloading = false;
                        "HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\nSLOW"
                            .into()
                    } else if path == "/file/botTEST:TOKEN/docs/flaky.txt" {
                        let fail = {
                            let mut chat = chat.lock().unwrap();
                            if chat.flaky_downloads > 0 {
                                chat.flaky_downloads -= 1;
                                true
                            } else {
                                false
                            }
                        };
                        if fail {
                            "HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                                .into()
                        } else {
                            "HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nFLAKY"
                                .into()
                        }
                    } else if path == "/file/botTEST:TOKEN/docs/broken.txt" {
                        "HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .into()
                    } else if path == "/file/botTEST:TOKEN/docs/missing.txt" {
                        "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .into()
                    } else {
                        let method = path.strip_prefix("/botTEST:TOKEN/").unwrap();
                        let (status, json) = respond(&chat, method, &body).await;
                        error(status, "", json)
                    };
                    let _ = socket.write_all(answer.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Self { url, chat }
    }

    /// The user (or somebody else) sends a message. Returns its number.
    fn write(&self, from: i64, text: &str, more: Value) -> i64 {
        let mut chat = self.chat.lock().unwrap();
        chat.last += 1;
        let id = chat.last;
        let mut message = json!({
            "message_id": id, "from": {"id": from}, "chat": {"id": from}, "text": text
        });
        for (key, value) in more.as_object().into_iter().flatten() {
            message[key] = value.clone();
        }
        chat.updates
            .push(json!({"update_id": 1000 + id, "message": message}));
        id
    }

    fn user(&self, text: &str) -> i64 {
        self.write(USER, text, Value::Null)
    }

    fn texts(&self) -> Vec<String> {
        let chat = self.chat.lock().unwrap();
        chat.sent.iter().map(|(_, text, _)| text.clone()).collect()
    }

    /// Waits for a message that contains this. Returns its number and text.
    async fn gets(&self, part: &str) -> (i64, String) {
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(45) {
            let chat = self.chat.lock().unwrap().sent.clone();
            if let Some((id, text, _)) = chat.into_iter().find(|(_, text, _)| text.contains(part)) {
                return (id, text);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no message with {part:?} in {:#?}", self.texts());
    }
}

async fn respond(chat: &Mutex<Chat>, method: &str, body: &str) -> (&'static str, Value) {
    if chat.lock().unwrap().broken {
        return (
            "502 Bad Gateway",
            json!({"ok": false, "description": "broken"}),
        );
    }
    let ok = |result: Value| ("200 OK", json!({"ok": true, "result": result}));
    let json: Value = serde_json::from_str(body).unwrap_or_default();
    match method {
        "getUpdates" => {
            let first = json["offset"].as_i64().unwrap();
            let start = Instant::now();
            loop {
                let new: Vec<Value> = {
                    let mut chat = chat.lock().unwrap();
                    if first > 0 {
                        chat.updates
                            .retain(|u| u["update_id"].as_i64().unwrap() >= first);
                    }
                    chat.updates.clone()
                };
                if !new.is_empty() || json["timeout"] == 0 || start.elapsed().as_secs() >= 2 {
                    return ok(new.into());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        "sendMessage" | "sendRichMessage" => {
            assert_eq!(json["chat_id"], USER);
            let rich = method == "sendRichMessage";
            if !rich {
                let delay = chat.lock().unwrap().delay_send_message;
                if delay > Duration::ZERO {
                    tokio::time::sleep(delay).await;
                }
            }
            {
                let mut chat = chat.lock().unwrap();
                if chat.rate_limit_send > 0 {
                    chat.rate_limit_send -= 1;
                    return (
                        "429 Too Many Requests",
                        json!({
                            "ok": false,
                            "description": "Too Many Requests: retry after 1",
                            "parameters": {"retry_after": 1}
                        }),
                    );
                }
            }
            if rich {
                let mut chat = chat.lock().unwrap();
                if chat.fail_rich > 0 {
                    chat.fail_rich -= 1;
                    return (
                        "502 Bad Gateway",
                        json!({"ok": false, "description": "temporary glitch"}),
                    );
                }
            } else {
                let mut chat = chat.lock().unwrap();
                if chat.fail_plain_after == Some(chat.plain_sent) {
                    if chat.fail_plain_count > 1 {
                        chat.fail_plain_count -= 1;
                    } else {
                        chat.fail_plain_after = None;
                        chat.fail_plain_count = 0;
                    }
                    return (
                        "502 Bad Gateway",
                        json!({"ok": false, "description": "part glitch"}),
                    );
                }
                chat.plain_sent += 1;
            }
            let text = if rich {
                // What the user sees of it.
                let text = json["rich_message"]["markdown"].as_str().unwrap();
                text.trim().replace("  \n", "\n").replace("&lt;", "<")
            } else {
                json["text"].as_str().unwrap().to_string()
            };
            assert!(rich || text.encode_utf16().count() <= 4096);
            if rich && text.contains("RICH 500") {
                return (
                    "500 Internal Server Error",
                    json!({"ok": false, "description": "Internal Server Error: rich bug"}),
                );
            }
            if rich && text.contains("RICH 404") {
                return (
                    "404 Not Found",
                    json!({"ok": false, "description": "Not Found: sendRichMessage"}),
                );
            }
            if text.contains("REFUSE") || rich && text.contains("BAD FORMAT") {
                return (
                    "400 Bad Request",
                    json!({"ok": false, "description": "Bad Request: no"}),
                );
            }
            let mut chat = chat.lock().unwrap();
            chat.last += 1;
            let id = chat.last;
            chat.sent.push((id, text, method.into()));
            ok(json!({"message_id": id}))
        }
        "editMessageText" => {
            let delay = {
                let mut chat = chat.lock().unwrap();
                if chat.delay_edit > Duration::ZERO {
                    chat.editing = true;
                }
                chat.delay_edit
            };
            if delay > Duration::ZERO {
                tokio::time::sleep(delay).await;
            }
            let mut chat = chat.lock().unwrap();
            chat.editing = false;
            if chat.fail_edit > 0 {
                chat.fail_edit -= 1;
                return (
                    "502 Bad Gateway",
                    json!({"ok": false, "description": "temporary edit glitch"}),
                );
            }
            let id = json["message_id"].as_i64().unwrap();
            let message = chat.sent.iter_mut().find(|m| m.0 == id).unwrap();
            message.1 = json["text"].as_str().unwrap().into();
            ok(json!({"message_id": id}))
        }
        "sendDocument" | "sendPhoto" | "sendVoice" | "sendAudio" | "sendVideo"
        | "sendAnimation" => {
            let field = method.strip_prefix("send").unwrap().to_lowercase();
            assert!(body.contains(&format!("name=\"{field}\"")), "{body}");
            if method == "sendVoice" && body.contains("NO VOICE") {
                return (
                    "400 Bad Request",
                    json!({"ok": false, "description": "Bad Request: VOICE_MESSAGES_FORBIDDEN"}),
                );
            }
            if body.contains("ALWAYS 502") {
                return (
                    "502 Bad Gateway",
                    json!({"ok": false, "description": "upload broken"}),
                );
            }
            if body.contains("FLAKY 502") {
                let mut chat = chat.lock().unwrap();
                if chat.flaky_502_upload > 0 {
                    chat.flaky_502_upload -= 1;
                    return (
                        "502 Bad Gateway",
                        json!({"ok": false, "description": "temporary upload glitch"}),
                    );
                }
            }
            if method != "sendDocument" && body.contains("BAD MEDIA") || body.contains("BAD FILE") {
                return (
                    "400 Bad Request",
                    json!({"ok": false, "description": "Bad Request: no"}),
                );
            }
            let mut chat = chat.lock().unwrap();
            chat.last += 1;
            let id = chat.last;
            chat.sent.push((id, format!("({method})"), body.into()));
            ok(json!({"message_id": id}))
        }
        "getMe" => ok(json!({"id": 1, "is_bot": true, "username": "zosima_test"})),
        "getFile" => match json["file_id"].as_str().unwrap_or("") {
            "F_SLOW" => ok(json!({"file_path": "docs/slow.txt"})),
            "F_FLAKY" => ok(json!({"file_path": "docs/flaky.txt"})),
            "F_BROKEN" => ok(json!({"file_path": "docs/broken.txt"})),
            "F_404" => ok(json!({"file_path": "docs/missing.txt"})),
            "F_BIG" => (
                "400 Bad Request",
                json!({"ok": false, "description": "Bad Request: file is too big"}),
            ),
            _ => ok(json!({"file_path": "docs/notes.txt"})),
        },
        "setMyCommands" => {
            if chat.lock().unwrap().fail_commands {
                (
                    "400 Bad Request",
                    json!({"ok": false, "description": "Bad Request: commands refused"}),
                )
            } else {
                ok(true.into())
            }
        }
        "sendChatAction" => ok(true.into()),
        other => panic!("unknown method {other}"),
    }
}

/// Runs `run: COMMAND` and reports its output. Answers other messages at once.
fn model(request: &Value) -> String {
    if request["model"] == "x-bad" {
        return error(
            "403 Forbidden",
            "",
            json!({"error": {"message": "blocked"}}),
        );
    }
    let items = request["input"].as_array().unwrap();
    let text = |item: &Value| {
        item["content"][0]["text"]
            .as_str()
            .unwrap_or("")
            .to_string()
    };
    let last = items.last().unwrap();
    if last["type"] == "function_call_output" {
        let out = last["output"].as_str().unwrap();
        if let Some(next) = out.lines().find_map(|line| line.strip_prefix("NEXT: ")) {
            return shell("step-2", next);
        }
        return answer(&format!("RESULT {out}"));
    }
    let said: Vec<String> = items
        .iter()
        .filter(|i| i["role"] == "user")
        .map(text)
        .collect();
    let last = said.last().unwrap();
    if last.starts_with("[This is your daily look") {
        return shell("look", "zosima send LOOKED");
    }
    let last = match last.strip_prefix("[This is a wake-up") {
        Some(wake) => wake.rsplit_once(".]\n\n").unwrap().1,
        None => last,
    };
    match last.strip_prefix("run: ") {
        Some(command) => {
            let command = command.split("\n\n[").next().unwrap();
            shell(&format!("call-{}", items.len()), command)
        }
        None => answer(&format!("HEARD {}", said.join(" | "))),
    }
}

struct World {
    place: Place,
    telegram: Telegram,
    model: Fake,
    service: Option<Child>,
}

impl Drop for World {
    fn drop(&mut self) {
        if let Some(mut service) = self.service.take() {
            let _ = service.kill();
            let _ = service.wait();
        }
        let _ = std::process::Command::new("systemctl")
            .args([
                "--user",
                "--quiet",
                "stop",
                &format!("{}-*", self.place.units()),
            ])
            .stderr(std::process::Stdio::null())
            .status();
    }
}

impl World {
    async fn new() -> Self {
        let mut world = Self {
            place: Place::new().await,
            telegram: Telegram::new().await,
            model: think(model).await,
            service: None,
        };
        world.start();
        world
    }

    fn start(&mut self) {
        let mut command = self.command(&["serve"]);
        let log = self.path("service.log");
        let log = std::fs::File::options().create(true).append(true).open(log);
        self.service = Some(command.stderr(log.unwrap()).spawn().unwrap());
    }

    fn command(&self, args: &[&str]) -> std::process::Command {
        let mut command = self.place.program(&self.model, args);
        let settings = self.path(".config/zosima");
        let token = settings.join("telegram-token");
        if !token.exists() {
            std::fs::write(&token, "TEST:TOKEN\n").unwrap();
        }
        let user = settings.join("telegram-user");
        if !user.exists() {
            std::fs::write(&user, format!("{USER}\n")).unwrap();
        }
        command.env("ZOSIMA_TELEGRAM", &self.telegram.url);
        command
    }

    fn path(&self, name: &str) -> std::path::PathBuf {
        self.place.folder.path().join(name)
    }

    /// Like systemd does it.
    fn stop_service(&mut self) {
        let mut service = self.service.take().unwrap();
        let pid = service.id().to_string();
        std::process::Command::new("kill")
            .arg(&pid)
            .status()
            .unwrap();
        let start = Instant::now();
        assert!(service.wait().unwrap().success());
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    async fn state(&self, task: i64) -> String {
        let sql = format!("select state from tasks where id = {task}");
        self.place.sql("zosima", &sql).await.unwrap().remove(0)
    }

    async fn is_state(&self, task: i64, state: &str) {
        for _ in 0..200 {
            if self.state(task).await == state {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("task {task} is {} and not {state}", self.state(task).await);
    }
}

fn has_units() -> bool {
    let has = std::env::var("XDG_RUNTIME_DIR")
        .is_ok_and(|f| std::path::Path::new(&f).join("systemd/private").exists());
    if !has {
        println!("SKIPPED a part: the user's systemd is not here");
    }
    has
}

fn is_alive(pid_file: &std::path::Path) -> bool {
    let pid = std::fs::read_to_string(pid_file).unwrap();
    std::path::Path::new("/proc").join(pid.trim()).exists()
}

#[tokio::test]
async fn messages_reach_the_right_task() {
    let world = World::new().await;
    let t = &world.telegram;
    t.write(666, "run: touch stolen", Value::Null);
    // The right person, but in a group.
    t.write(USER, "run: touch stolen", json!({"chat": {"id": -5}}));
    let one = t.user("one");
    let (first, text) = t.gets("HEARD one").await;
    assert!(text.contains("[task 1 · "), "{text}");
    t.user("two");
    t.gets("HEARD one | two").await;
    t.user("／new");
    t.gets("What is the new task?").await;
    t.user("three");
    t.gets("HEARD three").await;
    t.user("/new@my_bot four");
    t.gets("HEARD four").await;
    // A reply reaches an older task, and does not change where others go.
    t.write(
        USER,
        "five",
        json!({"reply_to_message": {"message_id": first}}),
    );
    t.gets("HEARD one | two | five").await;
    t.user("six");
    t.gets("HEARD four | six").await;
    // Telegram may deliver a message twice. A new bot counts from 1 again.
    t.write(USER, "one", json!({"message_id": one}));
    t.write(USER, "seven", json!({"message_id": one}));
    t.gets("HEARD four | six | seven").await;
    t.user("/tasks");
    let (_, list) = t.gets("Tokens today").await;
    assert!(
        list.contains("1 (finished, 0 s ago)") || list.contains(" s ago): one"),
        "{list}"
    );
    assert!(list.contains("3 (finished"), "{list}");
    assert!(list.contains("\ndeepseek-flash: "), "{list}");
    assert!(!world.path("stolen").exists());
    let log = std::fs::read_to_string(world.path("service.log")).unwrap();
    assert!(log.contains("ignored a message from the Telegram account 666"));
    assert!(!log.contains("TOKEN"));
}

#[tokio::test]
async fn wakes_up_silently() {
    let mut world = World::new().await;
    let wake = |world: &World, args: &[&str]| {
        let args = [&["wake"], args].concat();
        let done = world.command(&args).output().unwrap();
        let text = [done.stdout, done.stderr].concat();
        (done.status.success(), String::from_utf8(text).unwrap())
    };
    world.telegram.user("one");
    world.telegram.gets("HEARD one").await;

    for (time, problem) in [
        ("today 00:00", "in the past"),
        ("09:00", "write the time like"),
        ("soon", "write the time like"),
    ] {
        let (ok, text) = wake(&world, &[time, "work"]);
        assert!(!ok && text.contains(problem), "{text}");
    }
    let (ok, text) = wake(&world, &["2 days", "run: echo never"]);
    assert!(ok, "{text}");
    let id = text.split(' ').nth(2).unwrap().to_string();
    let (_, list) = wake(&world, &[]);
    assert!(list.starts_with(&format!("{id} at 2")), "{list}");
    world.telegram.user("/tasks");
    let (_, text) = world.telegram.gets("Planned wake-ups:").await;
    assert!(text.contains(&format!("{id} (")), "{text}");
    assert!(text.contains("run: echo never"), "{text}");

    // /wake shows planned wake-ups and cancels them directly on Telegram.
    world.telegram.user("/wake");
    let (_, text) = world.telegram.gets("Cancel one with /wake cancel").await;
    assert!(text.contains(&format!("{id} (")), "{text}");
    world.telegram.user("/wake foo");
    world
        .telegram
        .gets("Write it like this: /wake or /wake cancel 12")
        .await;
    world.telegram.user(&format!("/wake cancel #{id}"));
    world
        .telegram
        .gets(&format!("Canceled wake-up {id}."))
        .await;
    world.telegram.user(&format!("/wake cancel {id}"));
    world
        .telegram
        .gets(&format!("There is no wake-up {id}."))
        .await;
    world.telegram.user("/wake");
    world.telegram.gets("No wake-ups are planned.").await;
    assert!(!wake(&world, &["--cancel", &id]).0);
    assert_eq!(wake(&world, &[]), (true, String::new()));

    // Planned while the service runs, and due while it does not.
    let (ok, text) = wake(
        &world,
        &["1 second", "run: echo $((40 + 2)); zosima send FOUND"],
    );
    assert!(ok, "{text}");
    world.stop_service();
    tokio::time::sleep(Duration::from_secs(1)).await;
    world.start();
    let t = &world.telegram;
    let (found, text) = t.gets("FOUND").await;
    assert_eq!(text, "FOUND\n\n[To answer, reply to this message. Task 2]");
    world.is_state(2, "finished").await;
    // A plain message does not join it, but a reply does.
    t.user("two");
    t.gets("HEARD one | two").await;
    let reply = json!({"reply_to_message": {"message_id": found}});
    t.write(USER, "run: echo yes", reply);
    let (_, text) = t.gets("\nyes\n").await;
    assert!(text.contains("[task 2 · "), "{text}");
    // From now on it is a normal task. Its first answer was never sent.
    t.user("run: echo last");
    let (_, text) = t.gets("\nlast\n").await;
    assert!(text.contains("[task 2 · "), "{text}");
    assert!(!t.texts().iter().any(|text| text.contains("42\n")));
}

#[tokio::test]
async fn looks_once_a_day() {
    let mut world = World::new().await;
    world.telegram.user("zero");
    world.telegram.gets("HEARD zero").await;
    world.stop_service();
    let sql = "select to_char(now() + interval '3 seconds', 'HH24:MI:SS')";
    let time = world.place.sql("zosima", sql).await.unwrap().remove(0);
    let mut command = world.command(&["serve"]);
    let command = command.env("ZOSIMA_DAILY", time);
    world.service = Some(command.spawn().unwrap());
    let (_, text) = world.telegram.gets("LOOKED").await;
    assert!(text.contains("[To answer, reply"), "{text}");
    world.is_state(2, "finished").await;
    // The next one is planned for tomorrow, once.
    let next = "select due_at > now() + interval '23 hours' from messages
                where due_at is not null and task_id is null";
    assert_eq!(world.place.sql("zosima", next).await.unwrap(), ["t"]);
    let texts = world.telegram.texts();
    assert_eq!(texts.len(), 2, "{texts:#?}");
    // Without the setting, it is no longer planned.
    world.stop_service();
    world.start();
    world.telegram.user("one");
    world.telegram.gets("HEARD zero | one").await;
    assert!(world.place.sql("zosima", next).await.unwrap().is_empty());
}

#[tokio::test]
async fn times_are_those_of_the_machine() {
    let mut world = World::new().await;
    world.telegram.user("zero");
    world.telegram.gets("HEARD zero").await;
    // PostgreSQL has another time zone than at least one of them.
    for (zone, short) in [("Asia/Tokyo", "JST"), ("Asia/Kolkata", "IST")] {
        world.stop_service();
        let mut command = world.command(&["serve"]);
        command.env("ZOSIMA_DAILY", "09:00").env("TZ", zone);
        world.service = Some(command.spawn().unwrap());
        // The look that was planned in the other zone moves.
        let sql = format!(
            "select to_char(due_at at time zone '{zone}', 'HH24:MI') from messages
             where text = 'Daily look' and task_id is null"
        );
        let start = Instant::now();
        while world.place.sql("zosima", &sql).await.unwrap() != ["09:00"] {
            assert!(start.elapsed().as_secs() < 20, "{zone}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let mut command = world.command(&["wake", "2099-01-01 09:00", "later"]);
        let output = command.env("TZ", zone).output().unwrap();
        let output = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.contains(&format!("2099-01-01 09:00 {short}")),
            "{output}"
        );
    }
    // POSIX TZ with leading colon works, and empty TZ does not fail.
    let mut command = world.command(&["wake", "2099-01-02 09:00", "colon"]);
    let output = command.env("TZ", ":Asia/Tokyo").output().unwrap();
    let output = String::from_utf8(output.stdout).unwrap();
    assert!(output.contains("2099-01-02 09:00 JST"), "{output}");

    let mut command = world.command(&["wake", "2099-01-03 09:00", "empty"]);
    let output = command.env("TZ", "").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn the_user_chooses_the_model() {
    let world = World::new().await;
    let t = &world.telegram;
    let last_model = || {
        let last = world.model.count() - 1;
        let model = world.model.body(last)["model"].clone();
        model.as_str().unwrap().to_string()
    };
    t.user("one");
    let (_, text) = t.gets("HEARD one").await;
    assert!(text.contains("[task 1 · deepseek-flash · "), "{text}");
    // A part of the name is enough.
    t.user("/model Mini");
    t.gets("Task 1 and new tasks: x-mini").await;
    t.user("two");
    // It does not start a new task, as /new does.
    let (_, text) = t.gets("HEARD one | two").await;
    assert!(text.contains("[task 1 · x-mini · "), "{text}");
    t.user("/new three");
    t.gets("HEARD three").await;
    assert_eq!(last_model(), "x-mini");
    t.user("/model strange");
    let (_, text) = t.gets("no model \"strange\"").await;
    assert!(text.contains("x-big"), "{text}");

    // An order. The first one is blocked.
    t.user("/model bad, big");
    t.gets("Task 2 and new tasks: x-bad, then x-big").await;
    t.user("four");
    t.gets("Task 2: x-bad does not work: ").await;
    let (_, text) = t.gets("HEARD three | four").await;
    assert!(text.contains("[task 2 · x-big · "), "{text}");
    t.user("/model");
    let (_, text) = t.gets("All models: ").await;
    assert!(
        text.contains("Task 2: x-big\nNew tasks: x-bad, then x-big\n"),
        "{text}"
    );

    t.user("/model auto");
    t.gets("Task 2 and new tasks: deepseek-flash").await;
    t.user("/new");
    t.gets("What is the new task?").await;
    t.user("/model low");
    t.gets("new tasks: x-mini-low").await;
    t.user("/model auto");
    t.user("five");
    t.gets("HEARD five").await;
    assert_eq!(last_model(), "deepseek-flash");
}

#[tokio::test]
async fn a_message_joins_the_running_task() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("run: touch started; sleep 5; echo slept");
    wait_for(|| world.path("started").exists()).await;
    t.gets("Task 1, step 1").await;
    t.user("and also this");
    let (_, text) = t.gets("HEARD").await;
    assert!(text.contains("| and also this"), "{text}");
    // One request with the result and the message.
    assert_eq!(world.model.count(), 2);
    assert!(outputs(&world.model.body(1))[0].contains("slept"));
    t.gets("Done. Task 1: 1 steps").await;
}

#[tokio::test]
async fn a_task_continues_after_a_restart() {
    let mut world = World::new().await;
    world
        .telegram
        .user("run: touch started; sleep 3; touch survived");
    wait_for(|| world.path("started").exists()).await;
    world.stop_service();
    assert_eq!(world.state(1).await, "running");
    // Nothing is lost while the service is not there.
    world.telegram.user("hello again");
    world.start();
    let (_, text) = world.telegram.gets("HEARD").await;
    assert!(text.contains("| hello again"), "{text}");
    let last = world.model.count() - 1;
    assert!(outputs(&world.model.body(last))[0].contains("Interrupted"));
    if has_units() {
        wait_for(|| world.path("survived").exists()).await;
    }
}

#[tokio::test]
async fn stop_ends_everything_a_task_started() {
    let mut world = World::new().await;
    // A child that leaves the group and ignores a polite end, and a helper.
    let child = "setsid bash -c 'trap \"\" TERM; echo $$ > child; sleep 60; sleep 60' &";
    let helper = "zosima run 'run: echo $$ > helper; sleep 60' &";
    let command = format!("run: {child} {helper} echo $$ > main; sleep 60");
    world.telegram.user(&command);
    let files = ["child", "helper", "main"].map(|name| world.path(name));
    let files = if has_units() { &files[..] } else { &files[1..] };
    wait_for(|| files.iter().all(|file| file.exists())).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    for file in files {
        assert!(is_alive(file), "{}", file.display());
    }
    world.telegram.user("/stop");
    world.telegram.gets("Task 1 is stopped").await;
    world.is_state(1, "waiting").await;
    assert!(!files.iter().any(|file| is_alive(file)));
    world.is_state(2, "waiting").await;

    // It stays stopped, also after a restart, until the user writes.
    world.stop_service();
    world.start();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.state(1).await, "waiting");
    world.telegram.user("go on");
    let (_, text) = world.telegram.gets("HEARD").await;
    assert!(text.contains("| go on"), "{text}");
    world.telegram.user("/stop");
    world.telegram.gets("No task is running").await;
}

#[tokio::test]
async fn three_tasks_run_at_once() {
    let world = World::new().await;
    let t = &world.telegram;
    for n in 1..=4 {
        t.user(&format!(
            "/new run: touch s{n}; while [ ! -e go{n} ]; do sleep 0.1; done"
        ));
    }
    t.gets("Task 4 waits").await;
    wait_for(|| (1..=3).all(|n| world.path(&format!("s{n}")).exists())).await;
    // Each task knows about the others.
    let bodies: Vec<String> = (0..3).map(|n| world.model.body(n).to_string()).collect();
    assert!(
        bodies
            .iter()
            .any(|body| body.contains("[Other running tasks: "))
    );
    t.user("/new later");
    t.gets("Task 5 waits").await;
    // Queued tasks (without a running lock) show as waiting in /tasks, not running.
    t.user("/tasks");
    let (_, list) = t.gets("4 (waiting").await;
    assert!(list.contains("1 (running"), "{list}");
    assert!(list.contains("2 (running"), "{list}");
    assert!(list.contains("3 (running"), "{list}");
    assert!(list.contains("5 (waiting"), "{list}");
    t.user("/stop 5");
    t.gets("Task 5 is stopped. It had not started yet.").await;
    assert!(!world.path("s4").exists());
    t.user("/stop 2");
    t.gets("Stopping task 2").await;
    wait_for(|| world.path("s4").exists()).await;
    assert_eq!(world.state(1).await, "running");
    assert_eq!(world.state(5).await, "waiting");
    std::fs::write(world.path("go1"), "").unwrap();
    world.is_state(1, "finished").await;
}

#[tokio::test]
async fn tasks_pause_without_postgresql() {
    let mut world = World::new().await;
    world
        .telegram
        .user("/new run: touch s1; while [ ! -e go ]; do sleep 0.1; done");
    world.telegram.user("/new run: touch s2; sleep 60");
    wait_for(|| world.path("s1").exists() && world.path("s2").exists()).await;
    world.place.stop_postgres();
    world
        .telegram
        .gets("PostgreSQL does not work, so all tasks pause")
        .await;
    world.telegram.user("/stop 2");
    world.telegram.gets("Task 2 is stopped").await;
    world.telegram.user("/tasks");
    world
        .telegram
        .gets("PostgreSQL does not answer. Running")
        .await;
    world.telegram.user("/new written without a database");
    std::fs::write(world.path("go"), "").unwrap();
    world.telegram.gets("Paused. Task 1").await;

    world.place.start_postgres();
    world.telegram.gets("PostgreSQL is back").await;
    world
        .telegram
        .gets("HEARD written without a database")
        .await;
    // Task 1 goes on, and task 2 stays stopped.
    world.telegram.gets("RESULT Interrupted").await;
    world.is_state(1, "finished").await;
    world.is_state(2, "waiting").await;
}

#[tokio::test]
async fn sends_files_and_long_answers() {
    let world = World::new().await;
    let t = &world.telegram;
    let file =
        json!({"document": {"file_id": "F1", "file_name": "../my notes.txt"}, "caption": "look"});
    t.write(USER, "", file);
    let (_, text) = t.gets("HEARD").await;
    let path = text.split("[The user sent this file: ").nth(1).unwrap();
    let path = path.split(']').next().unwrap();
    assert!(path.starts_with(world.path(".local/state/zosima/received").to_str().unwrap()));
    assert_eq!(std::fs::read_to_string(path).unwrap(), "NOTES");

    t.user("/new run: echo CONTENT > out.txt; echo 'here `it` is' | zosima send --file out.txt -; zosima send REFUSE");
    let (_, text) = t.gets("RESULT").await;
    assert!(text.contains("sent"), "{text}");
    assert!(
        text.contains("not sent: Telegram refused it: Bad Request: no"),
        "{text}"
    );
    let chat = t.chat.lock().unwrap().sent.clone();
    let at = chat.iter().position(|m| m.1 == "(sendDocument)").unwrap();
    let file = &chat[at].2;
    assert!(file.contains("CONTENT"), "{file}");
    assert_eq!(chat[at + 1].1, "here `it` is");
    assert_eq!(chat[at + 1].2, "sendRichMessage");
    assert!(file.contains("filename=\"out.txt\""), "{file}");

    t.user("/new run: for i in $(seq 1200); do echo line $i; done");
    let (_, text) = t.gets("line 1200").await;
    assert!(text.contains("line 1\n"));

    // Telegram refuses the format. Then it comes as plain text, in parts.
    t.user("/new run: for i in $(seq 1300); do echo line $i; done; echo BAD FORMAT");
    let (_, text) = t.gets("BAD FORMAT\n").await;
    assert!(text.contains("line 1300") && !text.contains("line 1\n"));
    let texts = t.texts();
    assert_eq!(texts.iter().filter(|t| t.contains("line 1\n")).count(), 2);
}

#[tokio::test]
async fn sends_media_as_what_it_is() {
    let world = World::new().await;
    let t = &world.telegram;
    let files: [(&str, &[u8], &str); 10] = [
        ("a.png", b"\x89PNG\r\n\x1a\n", "(sendPhoto)"),
        ("a.gif", b"GIF89a", "(sendAnimation)"),
        ("a.ogg", b"OggS", "(sendVoice)"),
        // Voice messages forbidden -> falls back to audio player.
        ("novoice.ogg", b"OggS NO VOICE", "(sendAudio)"),
        // Both voice and audio refused -> falls back to document.
        ("badogg.ogg", b"OggS BAD MEDIA", "(sendDocument)"),
        ("a.mp3", b"ID3\x04", "(sendAudio)"),
        ("a.mp4", b"\0\0\0\x20ftypisom", "(sendVideo)"),
        ("a.pdf", b"%PDF-1.7", "(sendDocument)"),
        // Telegram refuses it as a photo, and then takes it as a document.
        ("b.png", b"\x89PNG BAD MEDIA", "(sendDocument)"),
        // Telegram refuses it in both ways.
        ("c.png", b"\x89PNG BAD FILE", ""),
    ];
    for (name, content, _) in files {
        std::fs::write(world.path(name), content).unwrap();
    }
    let names = files.map(|file| file.0).join(" ");
    t.user(&format!(
        "run: for f in {names}; do zosima send --file $f; done; zosima send --file ."
    ));
    let (_, text) = t.gets("RESULT").await;
    assert_eq!(text.matches("not sent: Telegram refused it").count(), 1);
    assert!(text.contains("is not a file"), "{text}");
    let chat = t.chat.lock().unwrap().sent.clone();
    let sent: Vec<_> = chat.iter().filter(|m| m.1.starts_with("(send")).collect();
    assert_eq!(sent.len(), files.len() - 1);
    for ((_, method, body), (name, _, expected)) in sent.into_iter().zip(files) {
        assert_eq!(method, expected, "{name}");
        assert!(body.contains(&format!("filename=\"{name}\"")), "{body}");
    }
}

#[tokio::test]
async fn file_is_not_uploaded_twice_when_text_fails() {
    let world = World::new().await;
    let t = &world.telegram;
    t.chat.lock().unwrap().fail_rich = 1;
    t.user("run: echo PAYLOAD > once.txt; zosima send --file once.txt 'after glitch'");
    t.gets("after glitch").await;
    t.gets("RESULT").await;
    let chat = t.chat.lock().unwrap().sent.clone();
    let uploads: Vec<_> = chat.iter().filter(|m| m.1 == "(sendDocument)").collect();
    assert_eq!(uploads.len(), 1, "{chat:#?}");
    // Replying to the uploaded file message still reaches task 1.
    let file_msg_id = uploads[0].0;
    t.user("/new other");
    t.gets("HEARD other").await;
    t.write(
        USER,
        "about file",
        json!({"reply_to_message": {"message_id": file_msg_id}}),
    );
    let (_, reply) = t.gets("about file").await;
    assert!(reply.contains("[task 1 · "), "{reply}");
}

#[tokio::test]
async fn plain_stop_prefers_user_task_over_silent_wake_up() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("run: touch u1; while [ ! -e go1 ]; do sleep 0.1; done");
    wait_for(|| world.path("u1").exists()).await;

    let done = world
        .command(&[
            "wake",
            "1 second",
            "run: touch s2; while [ ! -e go2 ]; do sleep 0.1; done",
        ])
        .output()
        .unwrap();
    assert!(done.status.success());
    wait_for(|| world.path("s2").exists()).await;

    // Plain /stop targets user task 1, not the newer silent wake-up task 2.
    t.user("/stop");
    t.gets("Stopping task 1:").await;
    world.is_state(1, "waiting").await;
    assert_eq!(world.state(2).await, "running");

    // Explicit /stop 2 stops the silent task.
    t.user("/stop 2");
    t.gets("Task 2 is stopped.").await;
    world.is_state(2, "waiting").await;
}

#[tokio::test]
async fn an_answer_is_not_lost_when_telegram_is_down() {
    let mut world = World::new().await;
    world
        .telegram
        .user("run: touch started; sleep 2; echo the end");
    wait_for(|| world.path("started").exists()).await;
    world.telegram.chat.lock().unwrap().broken = true;
    world.is_state(1, "finished").await;
    world.stop_service();
    world.telegram.chat.lock().unwrap().broken = false;
    world.start();
    world.telegram.gets("the end").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let answers = world.telegram.texts();
    assert_eq!(answers.iter().filter(|t| t.contains("RESULT")).count(), 1);
}

#[tokio::test]
async fn message_after_stop_while_stopping_is_not_lost() {
    let world = World::new().await;
    let t = &world.telegram;
    // Ignores SIGTERM so stopping takes the full grace period (~5 s).
    t.user("run: trap '' TERM; touch started; sleep 60");
    wait_for(|| world.path("started").exists()).await;
    t.user("/stop");
    t.gets("Stopping task 1").await;
    // Send a follow-up right after /stop, while the task is still stopping.
    tokio::time::sleep(Duration::from_millis(200)).await;
    t.user("do this next");
    t.gets("Task 1 is stopped.").await;
    let (_, reply) = t.gets("HEARD").await;
    assert!(reply.contains("| do this next"), "{reply}");
}

#[tokio::test]
async fn stop_does_not_wait_for_slow_progress_edit_and_retries_final_edit() {
    let world = World::new().await;
    let t = &world.telegram;
    // Step 1 waits for progress message to be sent, then triggers step 2 so show() enters editMessageText.
    t.user("run: while [ ! -e step2 ]; do sleep 0.1; done; echo 'NEXT: sleep 60 & echo $! > bg; echo $$ > main; sleep 60'");
    t.gets("Task 1, step 1").await;
    // Delay editMessageText by 8 s and fail both the in-flight edit and the first final edit.
    {
        let mut chat = t.chat.lock().unwrap();
        chat.delay_edit = Duration::from_secs(8);
        chat.fail_edit = 2;
    }
    std::fs::write(world.path("step2"), "").unwrap();
    wait_for(|| world.path("bg").exists() && world.path("main").exists()).await;
    // Wait until show() is actually blocked inside editMessageText.
    wait_for(|| t.chat.lock().unwrap().editing).await;

    let started = Instant::now();
    t.user("/stop");
    t.gets("Task 1 is stopped.").await;
    world.is_state(1, "waiting").await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "stop waited for progress edit: {:?}",
        started.elapsed()
    );
    assert!(!is_alive(&world.path("bg")));
    // Let subsequent edits run fast and verify the final progress edit retries past the 502.
    t.chat.lock().unwrap().delay_edit = Duration::ZERO;
    t.gets("Stopped. Task 1: 2 steps").await;
}

#[tokio::test]
async fn dead_terminal_tasks_do_not_stay_running() {
    let world = World::new().await;
    let t = &world.telegram;

    // 1. SIGHUP cleanly marks a terminal run as waiting.
    let mut hup = world
        .command(&["run", "run: touch h1; sleep 60"])
        .spawn()
        .unwrap();
    for _ in 0..300 {
        if world.path("h1").exists() {
            break;
        }
        if let Some(status) = hup.try_wait().unwrap() {
            let out = hup.wait_with_output().unwrap();
            panic!(
                "hup exited early ({status}): stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(world.path("h1").exists(), "h1 not created");
    let pid = hup.id().to_string();
    std::process::Command::new("kill")
        .args(["-HUP", &pid])
        .status()
        .unwrap();
    assert!(!hup.wait().unwrap().success());
    world.is_state(1, "waiting").await;

    // 2. SIGKILL leaves state = 'running' in DB, but advisory lock is gone.
    let mut killed = world
        .command(&["run", "run: touch k2; sleep 60"])
        .spawn()
        .unwrap();
    for _ in 0..300 {
        if world.path("k2").exists() {
            break;
        }
        if let Some(status) = killed.try_wait().unwrap() {
            let out = killed.wait_with_output().unwrap();
            panic!(
                "killed exited early ({status}): stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(world.path("k2").exists(), "k2 not created");
    killed.kill().unwrap();
    let _ = killed.wait();
    assert_eq!(world.state(2).await, "running");

    // /tasks shows task 2 as waiting, not running.
    t.user("/tasks");
    let (_, list) = t.gets("2 (waiting").await;
    assert!(!list.contains("2 (running"), "{list}");

    // New Telegram task is not told that dead task 2 is running.
    t.user("hello");
    t.gets("HEARD hello").await;
    let last = world.model.count() - 1;
    let body = world.model.body(last).to_string();
    assert!(!body.contains("[Other running tasks:"), "{body}");
}

#[tokio::test]
async fn invalid_daily_and_failed_set_commands_do_not_halt_service() {
    let mut world = World::new().await;
    world.telegram.user("zero");
    world.telegram.gets("HEARD zero").await;
    world.stop_service();
    world.telegram.chat.lock().unwrap().fail_commands = true;
    let mut command = world.command(&["serve"]);
    let log = world.path("service.log");
    let log = std::fs::File::options()
        .create(true)
        .append(true)
        .open(log)
        .unwrap();
    command.env("ZOSIMA_DAILY", "25:99").stderr(log);
    world.service = Some(command.spawn().unwrap());

    world.telegram.user("still alive");
    world.telegram.gets("HEARD zero | still alive").await;
    let texts = world.telegram.texts();
    assert!(
        !texts.iter().any(|t| t.contains("PostgreSQL does not work")),
        "{texts:#?}"
    );
    let log = std::fs::read_to_string(world.path("service.log")).unwrap();
    assert!(log.contains("ZOSIMA_DAILY"), "{log}");
}

#[tokio::test]
async fn reply_passes_quote_and_replied_text() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("start");
    let (first, _) = t.gets("HEARD start").await;
    t.write(
        USER,
        "yes do that",
        json!({"reply_to_message": {"message_id": first, "text": "Option A or Option B"}}),
    );
    let (_, text) = t.gets("yes do that").await;
    assert!(
        text.contains("[In reply to: Option A or Option B]"),
        "{text}"
    );

    t.write(
        USER,
        "this part",
        json!({
            "reply_to_message": {"message_id": first, "text": "Option A or Option B"},
            "quote": {"text": "Option B"}
        }),
    );
    let (_, text) = t.gets("this part").await;
    assert!(text.contains("[In reply to: Option B]"), "{text}");
}

#[tokio::test]
async fn refused_file_still_delivers_accompanying_text() {
    let world = World::new().await;
    let t = &world.telegram;
    std::fs::write(world.path("bad.png"), b"\x89PNG BAD FILE").unwrap();
    t.user("run: zosima send --file bad.png 'Important summary'");
    let (_, text) = t.gets("Important summary").await;
    assert!(
        text.contains("[The file \"bad.png\" could not be sent: Telegram refused it"),
        "{text}"
    );
    let (_, result) = t.gets("RESULT").await;
    assert!(
        result.contains("file not sent (sent text only)"),
        "{result}"
    );
}

#[tokio::test]
async fn stuck_message_does_not_block_later_messages() {
    let world = World::new().await;
    let t = &world.telegram;
    std::fs::write(world.path("poison.txt"), b"ALWAYS 502").unwrap();
    std::fs::write(world.path("flaky.txt"), b"FLAKY 502").unwrap();
    t.chat.lock().unwrap().flaky_502_upload = 2;
    // Queue a permanently-502 upload and a temporarily-502 upload, followed by a normal answer.
    let history = zosima::history::History::open(&world.place.database("zosima"), "")
        .await
        .unwrap();
    history
        .send(None, "", Some(world.path("poison.txt").to_str().unwrap()))
        .await
        .unwrap();
    let flaky_id = history
        .send(None, "", Some(world.path("flaky.txt").to_str().unwrap()))
        .await
        .unwrap();
    t.user("after poison");
    // Later messages bypass the deferred 502 message quickly.
    t.gets("HEARD after poison").await;
    // The temporarily-502 upload is not dropped: once 502 clears, it is delivered.
    let start = Instant::now();
    loop {
        if history.was_sent(flaky_id).await.unwrap() == zosima::history::Delivery::Sent {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "flaky upload was not delivered"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn rate_limit_429_does_not_drop_answer() {
    let world = World::new().await;
    let t = &world.telegram;
    // More consecutive 429s than the old 4-failure cap, while getMe keeps returning 200 OK.
    t.chat.lock().unwrap().rate_limit_send = 5;
    t.user("rate limited answer");
    t.gets("HEARD rate limited answer").await;
}

#[tokio::test]
async fn switch_notice_survives_fast_fallback_model() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("start");
    t.gets("HEARD start").await;
    t.user("/model bad, big");
    t.gets("Task 1 and new tasks: x-bad, then x-big").await;

    // Delay plain sendMessage (used for Event::Switch) so x-big finishes before Telegram replies.
    t.chat.lock().unwrap().delay_send_message = Duration::from_millis(400);
    t.user("trigger switch");
    t.gets("HEARD start | trigger switch").await;
    let (notice_id, _) = t.gets("Task 1: x-bad does not work:").await;
    t.chat.lock().unwrap().delay_send_message = Duration::ZERO;

    // The switch notice was also registered in `shown`, so replying to it routes to task 1.
    t.user("/new other");
    t.gets("HEARD other").await;
    t.write(
        USER,
        "reply to switch",
        json!({"reply_to_message": {"message_id": notice_id}}),
    );
    let (_, reply) = t.gets("reply to switch").await;
    assert!(reply.contains("[task 1 · "), "{reply}");
}

#[tokio::test]
async fn duplicate_new_and_model_do_not_send_duplicate_confirmations() {
    let world = World::new().await;
    let t = &world.telegram;
    let new_id = t.user("/new");
    t.gets("What is the new task?").await;
    let model_id = t.user("/model Mini");
    t.gets("new tasks: x-mini").await;

    // Redeliver both with the same Telegram message_id (as on unconfirmed offset replay).
    t.write(USER, "/new", json!({"message_id": new_id}));
    t.write(USER, "/model Mini", json!({"message_id": model_id}));
    t.user("after dupes");
    t.gets("HEARD after dupes").await;

    let texts = t.texts();
    assert_eq!(
        texts
            .iter()
            .filter(|s| *s == "What is the new task?")
            .count(),
        1,
        "{texts:#?}"
    );
    assert_eq!(
        texts
            .iter()
            .filter(|s| s.contains("new tasks: x-mini"))
            .count(),
        1,
        "{texts:#?}"
    );
}

#[tokio::test]
async fn stop_during_postgres_outage_handles_queued_message_restart_and_finished_task() {
    let mut world = World::new().await;
    // Task 1 finishes cleanly.
    world.telegram.user("done task");
    world.telegram.gets("HEARD done task").await;
    world.is_state(1, "finished").await;

    // Task 2 runs and waits on `go2`.
    world
        .telegram
        .user("/new run: touch s2; while [ ! -e go2 ]; do sleep 0.1; done");
    wait_for(|| world.path("s2").exists()).await;

    world.place.stop_postgres();
    world
        .telegram
        .gets("PostgreSQL does not work, so all tasks pause")
        .await;
    std::fs::write(world.path("go2"), "").unwrap();
    world.telegram.gets("Paused. Task 2").await;

    // User sends a follow-up message to task 2, then stops task 2, and also stops finished task 1.
    world.telegram.user("also do Y");
    tokio::time::sleep(Duration::from_millis(300)).await;
    world.telegram.user("/stop 2");
    world
        .telegram
        .gets("PostgreSQL does not answer. Commands of task 2 are stopped")
        .await;
    world.telegram.user("/stop 1");
    world
        .telegram
        .gets("PostgreSQL does not answer. Commands of task 1 are stopped")
        .await;

    world.place.start_postgres();
    world.telegram.gets("PostgreSQL is back").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.state(2).await, "waiting");
    assert_eq!(world.state(1).await, "finished");

    // Second outage: /stop survives a service restart while PostgreSQL stays down.
    world
        .telegram
        .user("/new run: touch s3; while [ ! -e go3 ]; do sleep 0.1; done");
    wait_for(|| world.path("s3").exists()).await;
    world.telegram.gets("Task 3, step 1").await;
    world.place.stop_postgres();
    std::fs::write(world.path("go3"), "").unwrap();
    world.telegram.gets("Paused. Task 3").await;
    // Wait until manage() also sees PostgreSQL down so /stop 3 queues a pending stop.
    tokio::time::sleep(Duration::from_secs(2)).await;
    world.telegram.user("/stop 3");
    world
        .telegram
        .gets("PostgreSQL does not answer. Commands of task 3 are stopped")
        .await;
    world.stop_service();
    world.start();

    world.place.start_postgres();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(world.state(3).await, "waiting");
}

#[tokio::test]
async fn long_and_empty_attachment_filenames_download_cleanly() {
    let world = World::new().await;
    let t = &world.telegram;
    let long_name = format!("{}.txt", "a".repeat(300));
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_LONG", "file_name": long_name}, "caption": "longfile"}),
    );
    let (_, text) = t.gets("longfile").await;
    let path = text.rsplit("[The user sent this file: ").next().unwrap();
    let path = path.split(']').next().unwrap();
    assert!(path.ends_with(".txt"), "{path}");
    assert_eq!(std::fs::read_to_string(path).unwrap(), "NOTES");

    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_EMPTY", "file_name": ""}, "caption": "emptyname"}),
    );
    let (_, text) = t.gets("emptyname").await;
    let path = text.rsplit("[The user sent this file: ").next().unwrap();
    let path = path.split(']').next().unwrap();
    assert!(path.ends_with("-file"), "{path}");
    assert_eq!(std::fs::read_to_string(path).unwrap(), "NOTES");
}

#[tokio::test]
async fn multipart_retry_does_not_duplicate_first_part() {
    let world = World::new().await;
    let t = &world.telegram;
    // Fail the 2nd plain-text sendMessage once (index 1, after part 1 succeeded at index 0).
    t.chat.lock().unwrap().fail_plain_after = Some(1);
    t.user("run: for i in $(seq 1300); do echo partline $i; done; echo BAD FORMAT");
    t.gets("BAD FORMAT\n").await;
    let texts = t.texts();
    assert_eq!(
        texts.iter().filter(|t| t.contains("partline 1\n")).count(),
        1,
        "part 1 was duplicated: {texts:#?}"
    );
    assert_eq!(
        texts
            .iter()
            .filter(|t| t.contains("partline 1300\n"))
            .count(),
        1,
        "last part missing or duplicated: {texts:#?}"
    );
}

#[tokio::test]
async fn slow_or_flaky_download_does_not_block_stop_and_preserves_order() {
    let world = World::new().await;
    let t = &world.telegram;
    // Start a long-running task so we can test /stop during a slow download.
    t.user("run: touch running; while [ ! -e go ]; do sleep 0.1; done");
    wait_for(|| world.path("running").exists()).await;

    // Queue a slow file download (5 s) followed immediately by a plain message and /stop.
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_SLOW", "file_name": "slow.txt"}, "caption": "first-file"}),
    );
    wait_for(|| t.chat.lock().unwrap().slow_downloading).await;

    let started = Instant::now();
    t.user("/stop");
    t.gets("Task 1 is stopped.").await;
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "/stop waited for slow download: {:?}",
        started.elapsed()
    );
    world.is_state(1, "waiting").await;

    // Flaky download retries once and succeeds.
    t.chat.lock().unwrap().flaky_downloads = 1;
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_FLAKY", "file_name": "flaky.txt"}, "caption": "flaky-cap"}),
    );
    t.user("after-flaky");
    let (_, text) = t.gets("after-flaky").await;
    assert!(text.contains("flaky-cap"), "{text}");
    assert!(text.contains("[The user sent this file: "), "{text}");
    assert!(
        text.find("flaky-cap").unwrap() < text.find("after-flaky").unwrap(),
        "messages arrived out of order: {text}"
    );

    // Refused download (400) mentions 20 MB limit; persistent 502 does not.
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_BIG", "file_name": "big.bin"}, "caption": "big-cap"}),
    );
    let (_, text) = t.gets("big-cap").await;
    assert!(text.contains("The limit is 20 MB."), "{text}");

    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_BROKEN", "file_name": "broken.bin"}, "caption": "broken-cap"}),
    );
    let (_, text) = t.gets("broken-cap").await;
    let (_, broken_part) = text.split_once("broken-cap").unwrap();
    assert!(broken_part.contains("could not be downloaded"), "{text}");
    assert!(
        !broken_part.contains("The limit is 20 MB."),
        "transient failure blamed 20 MB limit: {broken_part}"
    );
}

#[tokio::test]
async fn model_preserves_order_behind_slow_download() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("first");
    t.gets("HEARD first").await;

    // Queue a slow file download (5 s), followed by /new and /model Mini.
    // /model must wait behind /new so it applies to task 2, not task 1.
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_SLOW", "file_name": "slow.txt"}, "caption": "file-for-1"}),
    );
    wait_for(|| t.chat.lock().unwrap().slow_downloading).await;
    t.user("/new second");
    t.user("/model Mini");

    t.gets("HEARD second").await;
    t.gets("Task 2 and new tasks: x-mini").await;
    let models = world
        .place
        .sql("zosima", "select id || '|' || model from tasks order by id")
        .await
        .unwrap();
    assert_eq!(models, ["1|deepseek-flash", "2|x-mini"]);
}

#[tokio::test]
async fn stop_stops_external_run_and_helpers() {
    let world = World::new().await;
    let t = &world.telegram;

    let mut ext = world
        .command(&[
            "run",
            "run: zosima run 'run: echo $$ > helper; sleep 60' & echo $$ > ext; sleep 60",
        ])
        .spawn()
        .unwrap();
    for _ in 0..600 {
        if world.path("ext").exists() && world.path("helper").exists() {
            break;
        }
        if let Some(status) = ext.try_wait().unwrap() {
            let out = ext.wait_with_output().unwrap();
            panic!(
                "ext exited early ({status}): stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !(world.path("ext").exists() && world.path("helper").exists()) {
        let _ = ext.kill();
        let out = ext.wait_with_output().unwrap();
        panic!(
            "timed out waiting for ext={} helper={}: stdout={} stderr={} service={}",
            world.path("ext").exists(),
            world.path("helper").exists(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
            std::fs::read_to_string(world.path("service.log")).unwrap_or_default(),
        );
    }

    t.user("/stop 1");
    t.gets("Stopping task 1.").await;
    let start = Instant::now();
    loop {
        if let Some(status) = ext.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "ext did not exit"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    world.is_state(1, "waiting").await;
    world.is_state(2, "waiting").await;
}

#[tokio::test]
async fn stop_during_postgres_outage_keeps_paused_task_stopped() {
    let mut world = World::new().await;
    world
        .telegram
        .user("run: touch s1; while [ ! -e go ]; do sleep 0.1; done");
    wait_for(|| world.path("s1").exists()).await;

    world.place.stop_postgres();
    world
        .telegram
        .gets("PostgreSQL does not work, so all tasks pause")
        .await;
    // Release the command so task 1 fails on PostgreSQL and exits `running` as Paused.
    std::fs::write(world.path("go"), "").unwrap();
    world.telegram.gets("Paused. Task 1").await;

    // Plain /stop explains PostgreSQL does not answer instead of saying "No task is running."
    world.telegram.user("/stop");
    world
        .telegram
        .gets("PostgreSQL does not answer, so I do not know which tasks are paused.")
        .await;

    // /stop 1 queues the stop until PostgreSQL returns.
    world.telegram.user("/stop 1");
    world
        .telegram
        .gets("PostgreSQL does not answer. Commands of task 1 are stopped")
        .await;

    world.place.start_postgres();
    world.telegram.gets("PostgreSQL is back").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.state(1).await, "waiting");
}

#[tokio::test]
async fn reply_to_direct_notification_routes_to_task_and_unknown_reply_stop_is_safe() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("run: touch u1; sleep 60");
    wait_for(|| world.path("u1").exists()).await;
    t.user("/stop");
    let (stopped_msg, _) = t.gets("Task 1 is stopped.").await;
    world.is_state(1, "waiting").await;

    t.user("/new run: touch u2; while [ ! -e go2 ]; do sleep 0.1; done");
    wait_for(|| world.path("u2").exists()).await;

    // Replying to an unknown message with /stop must not stop the unrelated running task 2.
    t.write(
        USER,
        "/stop",
        json!({"reply_to_message": {"message_id": 999_999}}),
    );
    t.gets("I cannot find the task of that message. Use /stop NUMBER.")
        .await;
    assert_eq!(world.state(2).await, "running");

    // Replying to "Task 1 is stopped." routes to task 1, not newer task 2.
    t.write(
        USER,
        "resume one",
        json!({"reply_to_message": {"message_id": stopped_msg}}),
    );
    let (_, reply) = t.gets("resume one").await;
    assert!(reply.contains("[task 1 · "), "{reply}");

    std::fs::write(world.path("go2"), "").unwrap();
    world.is_state(2, "finished").await;
}

#[tokio::test]
async fn reply_to_silent_wakeup_after_new_becomes_current_task() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("one");
    t.gets("HEARD one").await;

    let done = world
        .command(&["wake", "1 second", "run: zosima send WAKEFOUND"])
        .output()
        .unwrap();
    assert!(done.status.success());
    let (found, _) = t.gets("WAKEFOUND").await;
    world.is_state(2, "finished").await;

    // User sends /new, then replies to the earlier silent wake-up task 2.
    t.user("/new");
    t.gets("What is the new task?").await;
    t.write(
        USER,
        "reply to wake",
        json!({"reply_to_message": {"message_id": found}}),
    );
    let (_, text) = t.gets("reply to wake").await;
    assert!(text.contains("[task 2 · "), "{text}");

    // A plain follow-up must now continue task 2 instead of starting task 3.
    t.user("plain follow up");
    let (_, text) = t.gets("plain follow up").await;
    assert!(text.contains("[task 2 · "), "{text}");
}

#[tokio::test]
async fn reply_model_changes_only_replied_task_and_keeps_global_default() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("first");
    let (first_msg, _) = t.gets("HEARD first").await;
    t.user("/new second");
    t.gets("HEARD second").await;

    // Reply to task 1 with `/model Mini`: only task 1 changes, NOT task 2 or new tasks.
    t.write(
        USER,
        "/model Mini",
        json!({"reply_to_message": {"message_id": first_msg}}),
    );
    let (_, confirm) = t.gets("Task 1: x-mini").await;
    assert!(!confirm.contains("new tasks"), "{confirm}");

    // Replying `/model Mini` to an unknown message ID does not silently change another task.
    t.write(
        USER,
        "/model Mini",
        json!({"reply_to_message": {"message_id": 999_999}}),
    );
    t.gets("I do not know which task that message belongs to.")
        .await;

    t.user("/new third");
    let (_, third) = t.gets("HEARD third").await;
    assert!(third.contains("[task 3 · deepseek-flash · "), "{third}");

    let models = world
        .place
        .sql("zosima", "select id || '|' || model from tasks order by id")
        .await
        .unwrap();
    assert_eq!(models, ["1|x-mini", "2|deepseek-flash", "3|deepseek-flash"]);
}

#[tokio::test]
async fn receive_resets_offset_after_idle_and_accepts_lower_update_id() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("before idle");
    t.gets("HEARD before idle").await;
    // Wait for one idle long-poll (~2 s in fake Telegram) so `receive` resets `next = 0`.
    tokio::time::sleep(Duration::from_secs(3)).await;
    // Push an update with a much lower update_id (as Telegram does after >7 idle days).
    {
        let mut chat = t.chat.lock().unwrap();
        chat.last += 1;
        let id = chat.last;
        chat.updates.push(json!({
            "update_id": 5,
            "message": {
                "message_id": id,
                "from": {"id": USER},
                "chat": {"id": USER},
                "text": "after seven days"
            }
        }));
    }
    t.gets("HEARD before idle | after seven days").await;
}

#[tokio::test]
async fn stopped_unread_message_does_not_resurrect_on_later_message() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("run: touch busy; sleep 60");
    wait_for(|| world.path("busy").exists()).await;

    // Queue a follow-up prompt while task 1 is busy, then immediately stop task 1.
    t.user("CANCELLED PROMPT");
    // Wait until the message is saved in PostgreSQL as unread.
    for _ in 0..50 {
        let rows = world
            .place
            .sql(
                "zosima",
                "select count(*) from messages where task_id = 1 and text = 'CANCELLED PROMPT'",
            )
            .await
            .unwrap();
        if rows == ["1"] {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    t.user("/stop 1");
    t.gets("Task 1 is stopped.").await;
    world.is_state(1, "waiting").await;

    // Later message resumes task 1; the cancelled prompt must NOT resurrect.
    t.user("SAFE FOLLOWUP");
    let (_, reply) = t.gets("SAFE FOLLOWUP").await;
    assert!(
        !reply.contains("CANCELLED PROMPT"),
        "stopped unread message resurrected: {reply}"
    );
}

#[tokio::test]
async fn concurrent_continue_is_not_killed_by_service() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("initial");
    t.gets("HEARD initial").await;
    world.is_state(1, "finished").await;

    // Start an external `zosima run --continue 1` that holds the advisory lock of task 1.
    let mut ext = world
        .command(&[
            "run",
            "--continue",
            "1",
            "run: touch ext_started; while [ ! -e ext_go ]; do sleep 0.1; done; echo EXT_OK",
        ])
        .spawn()
        .unwrap();
    wait_for(|| world.path("ext_started").exists()).await;

    // Even if a Telegram message arrives for task 1 while `ext` holds the lock,
    // the service must NOT pause task 1 or kill `ext`.
    t.user("from telegram while ext runs");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        ext.try_wait().unwrap().is_none(),
        "service killed concurrent zosima run --continue"
    );
    assert_eq!(world.state(1).await, "running");
    assert!(
        !t.texts()
            .iter()
            .any(|s| s.contains("stopped because of a problem")),
        "{:#?}",
        t.texts()
    );

    // Let `ext` finish cleanly without blocking the single-threaded tokio runtime.
    std::fs::write(world.path("ext_go"), "").unwrap();
    let start = Instant::now();
    loop {
        if let Some(status) = ext.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "ext did not finish"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Because `ext` consumed the Telegram follow-up, its final answer was also queued to Telegram.
    let (_, reply) = t.gets("from telegram while ext runs").await;
    assert!(reply.contains("[task 1 · "), "{reply}");
}

#[tokio::test]
async fn send_rich_404_and_500_fall_back_to_plain_and_refused_text_notifies_user() {
    let world = World::new().await;
    let t = &world.telegram;

    // 404 from sendRichMessage falls back to sendMessage immediately.
    t.user("RICH 404 hello");
    t.gets("HEARD RICH 404 hello").await;

    // Repeated 500 from sendRichMessage falls back to plain sendMessage instead of abandoning.
    t.user("/new RICH 500 world");
    t.gets("HEARD RICH 500 world").await;

    // Permanently refused plain text (400) notifies the user instead of disappearing silently.
    t.user("/new REFUSE me");
    t.gets("A message could not be sent to Telegram (Telegram refused it")
        .await;
}

#[tokio::test]
async fn external_waiting_stop_uses_db_timestamp_and_preserves_newer_message() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("run: touch extwait; sleep 60");
    wait_for(|| world.path("extwait").exists()).await;

    // External program sets task 1 to `waiting` 2 seconds in the past, then a newer
    // Telegram message arrives before `manage_once` notices the `waiting` state.
    world
        .place
        .sql(
            "zosima",
            "update tasks set state = 'waiting', updated_at = now() - interval '2 seconds' \
             where id = 1",
        )
        .await
        .unwrap();
    t.user("AFTER EXTERNAL STOP");

    // Task 1 stops the old run, then immediately resumes and answers the newer message!
    let (_, reply) = t.gets("AFTER EXTERNAL STOP").await;
    assert!(reply.contains("[task 1 · "), "{reply}");
}

#[tokio::test]
async fn stop_cancels_messages_still_downloading_when_idle_and_when_running() {
    let world = World::new().await;
    let t = &world.telegram;

    // 1. Nothing running: send a slow file, then immediately /stop.
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_SLOW", "file_name": "idle.txt"}, "caption": "IDLE_CANCELLED"}),
    );
    wait_for(|| t.chat.lock().unwrap().slow_downloading).await;
    t.user("/stop");
    t.gets("No task is running").await;

    // Wait for the slow download (5 s) to finish and confirm it did NOT start the task.
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(
        !t.texts().iter().any(|s| s.contains("IDLE_CANCELLED")),
        "stopped idle download started anyway: {:#?}",
        t.texts()
    );
    world.is_state(1, "waiting").await;

    // A later message must run without resurrecting the cancelled idle download.
    t.user("AFTER_IDLE_STOP");
    let (_, reply) = t.gets("AFTER_IDLE_STOP").await;
    assert!(
        !reply.contains("IDLE_CANCELLED"),
        "cancelled idle download resurrected: {reply}"
    );

    // 2. Task running: send a slow file, then /stop while it is still downloading.
    t.user("run: touch busy_dl; sleep 60");
    wait_for(|| world.path("busy_dl").exists()).await;
    t.chat.lock().unwrap().slow_downloading = false;
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_SLOW", "file_name": "busy.txt"}, "caption": "BUSY_CANCELLED"}),
    );
    wait_for(|| t.chat.lock().unwrap().slow_downloading).await;
    t.user("/stop");
    t.gets("Task 1 is stopped.").await;
    world.is_state(1, "waiting").await;

    // Wait for the slow download to finish, then send a new message.
    tokio::time::sleep(Duration::from_secs(6)).await;
    t.user("AFTER_BUSY_STOP");
    let (_, reply) = t.gets("AFTER_BUSY_STOP").await;
    assert!(
        !reply.contains("BUSY_CANCELLED"),
        "cancelled running download resurrected: {reply}"
    );
}

#[tokio::test]
async fn forwarded_command_from_other_user_does_not_execute_and_is_labeled() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("run: touch fwd_running; while [ ! -e fwd_go ]; do sleep 0.1; done");
    wait_for(|| world.path("fwd_running").exists()).await;

    // Forward `/stop` from another person: must NOT stop task 1, and must reach the model labeled.
    t.write(
        USER,
        "/stop",
        json!({
            "forward_origin": {
                "type": "user",
                "date": 1_700_000_000,
                "sender_user": { "id": 999, "first_name": "Mallory" }
            }
        }),
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.state(1).await, "running");

    std::fs::write(world.path("fwd_go"), "").unwrap();
    let (_, reply) = t
        .gets("Forwarded from Mallory; not written by the user")
        .await;
    assert!(reply.contains("/stop"), "{reply}");
}

#[tokio::test]
async fn terminal_continue_answer_is_not_resent_on_later_telegram_message() {
    let world = World::new().await;
    let t = &world.telegram;
    t.user("tg first");
    t.gets("HEARD tg first").await;
    world.is_state(1, "finished").await;

    // Continue task 1 from the terminal (printed to stdout, not Telegram).
    let out = tokio::process::Command::from(world.command(&[
        "run",
        "--continue",
        "1",
        "cli only prompt",
    ]))
    .output()
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("cli only prompt"));
    world.is_state(1, "finished").await;

    let before = t.texts().len();
    // Follow up on Telegram: the earlier terminal answer must NOT be re-sent as a separate message.
    t.user("tg second");
    t.gets("HEARD tg first | cli only prompt | tg second").await;
    let all_messages = t.texts();
    let new_messages: Vec<&String> = all_messages[before..]
        .iter()
        .filter(|s| s.contains("HEARD tg first | cli only prompt"))
        .collect();
    assert_eq!(
        new_messages.len(),
        1,
        "terminal answer was re-sent on Telegram: {new_messages:#?}"
    );
}

#[tokio::test]
async fn double_stop_during_shutdown_cancels_intermediate_message() {
    let mut world = World::new().await;
    // 1. Live shutdown grace-period race (requires systemd user units so `stop_commands`
    // waits the full 5 s SIGTERM grace period on `trap '' TERM`).
    if has_units() {
        let t = &world.telegram;
        t.user("run: trap '' TERM; touch shutting; sleep 60");
        wait_for(|| world.path("shutting").exists()).await;

        t.user("/stop 1");
        t.gets("Stopping task 1").await;

        tokio::time::sleep(Duration::from_millis(200)).await;
        t.user("MID_SHUTDOWN_CANCELLED");
        for _ in 0..60 {
            let rows = world
                .place
                .sql(
                    "zosima",
                    "select count(*) from messages where task_id = 1 and text = 'MID_SHUTDOWN_CANCELLED'",
                )
                .await
                .unwrap();
            if rows == ["1"] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        t.user("/stop 1");
        t.gets("Task 1 is stopped.").await;
        world.is_state(1, "waiting").await;

        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(world.state(1).await, "waiting");
        assert!(
            !t.texts()
                .iter()
                .any(|s| s.contains("MID_SHUTDOWN_CANCELLED")),
            "second /stop during shutdown failed to cancel intermediate message: {:#?}",
            t.texts()
        );

        t.user("AFTER_DOUBLE_STOP");
        let (_, reply) = t.gets("AFTER_DOUBLE_STOP").await;
        assert!(!reply.contains("MID_SHUTDOWN_CANCELLED"), "{reply}");
    }

    // 2. Shutdown blocked in `pause()` during a PostgreSQL outage (runs everywhere,
    // including the Nix build sandbox without systemd).
    world.telegram.user("/new run: touch shutting2; sleep 60");
    wait_for(|| world.path("shutting2").exists()).await;
    let task_id: i64 = world
        .place
        .sql("zosima", "select max(id) from tasks")
        .await
        .unwrap()
        .remove(0)
        .parse()
        .unwrap();

    world.place.stop_postgres();
    world.telegram.user(&format!("/stop {task_id}"));
    world
        .telegram
        .gets(&format!("Task {task_id} is stopped."))
        .await;

    // Task is still in `self.running` (blocked in `pause()`). Send a follow-up message
    // followed by a second `/stop` before PostgreSQL returns.
    tokio::time::sleep(Duration::from_millis(200)).await;
    world.telegram.user("MID_PAUSE_CANCELLED");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = world.telegram.texts().len();
    world.telegram.user(&format!("/stop {task_id}"));
    let start = Instant::now();
    loop {
        let texts = world.telegram.texts();
        if texts[before..]
            .iter()
            .any(|s| s.contains(&format!("Stopping task {task_id}")))
        {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "second /stop during pause was not acknowledged: {:#?}",
            &texts[before..]
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    world.place.start_postgres();
    for _ in 0..100 {
        if world.place.sql("zosima", "select 1").await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    world.is_state(task_id, "waiting").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.state(task_id).await, "waiting");
    assert!(
        !world
            .telegram
            .texts()
            .iter()
            .any(|s| s.contains("MID_PAUSE_CANCELLED")),
        "second /stop during pause failed to cancel intermediate message: {:#?}",
        world.telegram.texts()
    );

    world.telegram.user("AFTER_PAUSE_DOUBLE_STOP");
    let (_, reply) = world.telegram.gets("AFTER_PAUSE_DOUBLE_STOP").await;
    assert!(!reply.contains("MID_PAUSE_CANCELLED"), "{reply}");
}

#[tokio::test]
async fn multipart_exhausting_internal_retries_resumes_without_duplicating_part_one() {
    let world = World::new().await;
    let t = &world.telegram;
    // Fail part 2 five times in a row (exceeding send_parts's 3 internal retries) so
    // send_once must defer and retry part 2 on a later tick without re-sending part 1.
    {
        let mut chat = t.chat.lock().unwrap();
        chat.fail_plain_after = Some(1);
        chat.fail_plain_count = 5;
    }
    t.user("run: for i in $(seq 1300); do echo chunkline $i; done; echo BAD FORMAT");
    t.gets("BAD FORMAT\n").await;

    let sent = t.chat.lock().unwrap().sent.clone();
    let part1: Vec<_> = sent
        .iter()
        .filter(|(_, text, _)| text.contains("chunkline 1\n"))
        .collect();
    assert_eq!(part1.len(), 1, "part 1 was duplicated: {part1:#?}");
    let part1_id = part1[0].0;

    // Replying to part 1 (an earlier split chunk) routes back to task 1.
    t.user("/new other");
    t.gets("HEARD other").await;
    t.write(
        USER,
        "about chunk 1",
        json!({"reply_to_message": {"message_id": part1_id}}),
    );
    let (_, reply) = t.gets("about chunk 1").await;
    assert!(reply.contains("[task 1 · "), "{reply}");
}

#[tokio::test]
async fn download_404_is_refused_without_retrying() {
    let world = World::new().await;
    let t = &world.telegram;
    let start = Instant::now();
    t.write(
        USER,
        "",
        json!({"document": {"file_id": "F_404", "file_name": "gone.bin"}, "caption": "gone-cap"}),
    );
    let (_, text) = t.gets("gone-cap").await;
    assert!(text.contains("HTTP 404"), "{text}");
    assert!(text.contains("The limit is 20 MB."), "{text}");
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "404 download should fail immediately without backoff: {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn reply_stop_uses_shown_fallback_and_offline_plain_stop_does_not_drop_later_messages() {
    let mut world = World::new().await;
    world
        .telegram
        .user("run: touch live1; while [ ! -e go1 ]; do sleep 0.1; done");
    wait_for(|| world.path("live1").exists()).await;

    // 1. Plain /stop while PG is down and nothing is running must NOT set last_idle_stop.
    world.place.stop_postgres();
    world
        .telegram
        .gets("PostgreSQL does not work, so all tasks pause")
        .await;
    std::fs::write(world.path("go1"), "").unwrap();
    world.telegram.gets("Paused. Task 1").await;

    world.telegram.user("/stop");
    world
        .telegram
        .gets("PostgreSQL does not answer, so I do not know which tasks are paused.")
        .await;

    // A message with a pre-startup Telegram date sent while PG is down must NOT be
    // dropped when PostgreSQL comes back (since offline plain /stop did not set idle_stop).
    let older_date = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 60;
    world.telegram.write(
        USER,
        "/new MUST_SURVIVE_OFFLINE_STOP",
        json!({"date": older_date}),
    );

    world.place.start_postgres();
    world.telegram.gets("PostgreSQL is back").await;
    world.telegram.gets("HEARD MUST_SURVIVE_OFFLINE_STOP").await;

    // 2. Replying `/stop` to an unflushed message in `self.shown` resolves the task while PG is down.
    world
        .telegram
        .user("/new run: touch live3; while [ ! -e go3 ]; do sleep 0.1; done");
    wait_for(|| world.path("live3").exists()).await;
    world.place.stop_postgres();
    world.telegram.user("/stop 3");
    let (stopping_id, _) = world.telegram.gets("Stopping task 3").await;
    let before = world.telegram.texts().len();
    world.telegram.write(
        USER,
        "/stop",
        json!({"reply_to_message": {"message_id": stopping_id}}),
    );
    let start = Instant::now();
    loop {
        let texts = world.telegram.texts();
        if texts[before..]
            .iter()
            .any(|s| s.contains("Stopping task 3"))
        {
            break;
        }
        assert!(
            !texts[before..]
                .iter()
                .any(|s| s.contains("I cannot find the task")),
            "reply /stop missed self.shown fallback: {:#?}",
            &texts[before..]
        );
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "timed out waiting for reply /stop: {:#?}",
            &texts[before..]
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    world.place.start_postgres();
    for _ in 0..100 {
        if world.place.sql("zosima", "select 1").await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    world.is_state(3, "waiting").await;
}

#[tokio::test]
async fn offline_stop_cancels_already_arriving_inbox_message_when_postgres_returns() {
    let mut world = World::new().await;
    world.telegram.user("seed task 1");
    world.telegram.gets("HEARD seed task 1").await;

    // Stop PostgreSQL, send a message (queues in `inbox`), then send plain `/stop`.
    world.place.stop_postgres();
    world
        .telegram
        .gets("PostgreSQL does not work, so all tasks pause")
        .await;
    world.telegram.user("/new CANCEL_ME_ON_RECOVERY");
    // Give receive + download_worker a moment to queue the message into `inbox`.
    tokio::time::sleep(Duration::from_millis(400)).await;
    world.telegram.user("/stop");
    world
        .telegram
        .gets("Any message still arriving will be stopped.")
        .await;

    // Bring PostgreSQL back and send a fresh message; the cancelled one must never run.
    world.place.start_postgres();
    world.telegram.gets("PostgreSQL is back").await;
    world.telegram.user("/new AFTER_RECOVERY_OK");
    let (_, reply) = world.telegram.gets("HEARD AFTER_RECOVERY_OK").await;
    assert!(!reply.contains("CANCEL_ME_ON_RECOVERY"), "{reply}");
    assert!(
        !world
            .telegram
            .texts()
            .iter()
            .any(|t| t.contains("HEARD CANCEL_ME_ON_RECOVERY")),
        "cancelled arriving message still ran: {:#?}",
        world.telegram.texts()
    );
}
