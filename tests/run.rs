//! Whole runs, with a real PostgreSQL and a fake model gateway.

use serde_json::{Value, json};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use zosima::Event;
use zosima::agent::Agent;
use zosima::gateway::{Gateway, Usage};
use zosima::history::{History, Task};
use zosima::tools::Tools;

/// A folder with its own PostgreSQL server.
struct Place {
    folder: tempfile::TempDir,
    server: Child,
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

impl Place {
    async fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let data = folder.path().join("db");
        let made = Command::new("initdb")
            .args(["--no-sync", "-A", "trust", "-U", "zosima", "-D"])
            .arg(&data)
            .output()
            .unwrap();
        assert!(made.status.success(), "{made:?}");
        let server = Command::new("postgres")
            .arg("-D")
            .arg(&data)
            .args(["-c", "listen_addresses=", "-c", "fsync=off", "-k"])
            .arg(folder.path())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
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

    fn database(&self, user: &str) -> String {
        format!(
            "host={} user={user} dbname=postgres",
            self.folder.path().display()
        )
    }

    async fn sql(&self, user: &str, sql: &str) -> Result<Vec<String>, tokio_postgres::Error> {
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
    fn program(&self, fake: &Fake, args: &[&str]) -> Command {
        let home = self.folder.path();
        std::fs::create_dir_all(home.join(".config/zosima")).unwrap();
        std::fs::write(home.join(".config/zosima/gateway-key"), "test-key\n").unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_zosima"));
        command
            .args(args)
            .current_dir(home)
            .env("HOME", home)
            .env("ZOSIMA_GATEWAY", &fake.url)
            .env("ZOSIMA_DATABASE", self.database("zosima"))
            .env_remove("ZOSIMA_PARENT")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    async fn agent(&self, fake: &Fake) -> (Agent, Task) {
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
                max_context: 1000,
            },
            task,
        )
    }
}

struct Fake {
    url: String,
    requests: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Fake {
    fn body(&self, n: usize) -> Value {
        self.requests.lock().unwrap()[n].1.clone()
    }
    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

/// Gives one prepared response for each request.
async fn serve(responses: Vec<String>) -> Fake {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    tokio::spawn(async move {
        let mut responses = responses.into_iter();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, body) = receive(&mut socket).await;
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

async fn receive(socket: &mut tokio::net::TcpStream) -> (String, String) {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0; 4096];
        let n = socket.read(&mut chunk).await.unwrap();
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
        if body.len() >= length {
            return (head.to_string(), body.to_string());
        }
    }
}

fn stream(events: &[Value]) -> String {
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
fn reply(items: &[Value]) -> Vec<Value> {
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

fn answer(text: &str) -> String {
    stream(&reply(&[says(text)]))
}

fn says(text: &str) -> Value {
    json!({"type": "message", "id": "m1", "role": "assistant", "status": "completed",
        "content": [{"type": "output_text", "text": text, "annotations": []}]})
}

fn call(id: &str, name: &str, arguments: Value) -> Value {
    json!({"type": "function_call", "id": format!("f{id}"), "status": "completed", "call_id": id,
        "name": name, "arguments": arguments.to_string()})
}

fn error(status: &str, headers: &str, body: Value) -> String {
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn outputs(request: &Value) -> Vec<String> {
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

#[tokio::test]
async fn does_a_task_and_records_it() {
    let place = Place::new().await;
    place
        .sql("zosima", "create role reader login")
        .await
        .unwrap();
    let reasoning =
        json!({"type": "reasoning", "id": "r1", "summary": [], "encrypted_content": "BLOB"});
    let fake = serve(vec![
        stream(&reply(&[
            reasoning,
            says("I write a file."),
            call(
                "1",
                "edit",
                json!({"path": "a.txt", "old_text": "", "new_text": "one two"}),
            ),
            call(
                "2",
                "edit",
                json!({"path": "a.txt", "old_text": "two", "new_text": "three"}),
            ),
        ])),
        // Prints a zero character, which PostgreSQL cannot store.
        stream(&reply(&[call(
            "3",
            "shell",
            json!({"command": "cat a.txt; printf '\\0'"}),
        )])),
        answer("Done."),
        answer("You are welcome."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    assert_eq!(
        agent.run(&task, Some("write"), &|_| {}).await.unwrap(),
        "Done."
    );
    assert_eq!(
        agent.history.usage(&task).await.unwrap(),
        Usage {
            input: 300,
            cached: 240,
            output: 15
        }
    );

    let (head, first) = fake.requests.lock().unwrap()[0].clone();
    assert!(
        head.to_lowercase()
            .contains("authorization: bearer test-key")
    );
    assert_eq!(
        (&first["store"], &first["model"]),
        (&json!(false), &json!("gpt-test"))
    );
    let last = fake.body(2);
    let kinds: Vec<_> = last["input"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        [
            "message",
            "reasoning",
            "message",
            "function_call",
            "function_call",
            "function_call_output",
            "function_call_output",
            "function_call",
            "function_call_output"
        ]
    );
    assert_eq!(last["input"][1]["encrypted_content"], "BLOB");
    assert!(last["input"][1].get("id").is_none());
    assert!(outputs(&last)[2].contains("one three"));
    // The start of the conversation stays the same, or the cache is useless.
    for n in 0..2 {
        let (old, new) = (fake.body(n), fake.body(n + 1));
        let length = old["input"].as_array().unwrap().len();
        assert_eq!(
            old["input"].as_array().unwrap()[..],
            new["input"].as_array().unwrap()[..length]
        );
        for same in ["tools", "instructions", "prompt_cache_key"] {
            assert_eq!(old[same], new[same]);
        }
    }

    // Finished, so there is nothing to continue without a message.
    let nothing = agent
        .run(&task, None, &|_| {})
        .await
        .unwrap_err()
        .to_string();
    assert!(nothing.contains("is finished"), "{nothing}");
    // The model gets the saved conversation again, exactly as before.
    drop(agent);
    let (mut agent, _) = place.agent(&fake).await;
    agent.run(&task, Some("thanks"), &|_| {}).await.unwrap();
    let continued = fake.body(3);
    assert_eq!(
        continued["input"].as_array().unwrap()[..9],
        last["input"].as_array().unwrap()[..]
    );

    // Another database user can search the history but not change it.
    let found = "select text from steps where text like '%one three%'";
    assert_eq!(place.sql("reader", found).await.unwrap().len(), 1);
    assert!(place.sql("reader", "delete from steps").await.is_err());
    assert_eq!(
        place
            .sql("reader", "select state from tasks where id = 1")
            .await
            .unwrap(),
        ["finished"]
    );
}

#[tokio::test]
async fn repeats_failed_requests_and_never_uses_half_a_reply() {
    let place = Place::new().await;
    let mut cut = reply(&[call("1", "shell", json!({"command": "touch ran"}))]);
    cut.pop();
    let fake = serve(vec![
        error("503 Service Unavailable", "", json!({"error": {"message": "busy"}})),
        error("429 Too Many Requests", "retry-after: 1\r\n", json!({"error": {"message": "slow down"}})),
        stream(&cut),
        stream(&[json!({"type": "response.failed", "response": {"error": {"code": "server_is_overloaded"}}})]),
        stream(&reply(&[])),
        answer("ok"),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    let reasons = Mutex::new(Vec::new());
    let start = Instant::now();
    let watch = |event: Event<'_>| {
        if let Event::Retry { reason, .. } = event {
            reasons.lock().unwrap().push(reason.to_string());
        }
    };
    assert_eq!(agent.run(&task, Some("go"), &watch).await.unwrap(), "ok");
    assert_eq!(reasons.lock().unwrap().len(), 5, "{reasons:?}");
    assert!(
        start.elapsed() >= Duration::from_secs(1),
        "ignored retry-after"
    );
    assert!(!place.folder.path().join("ran").exists());
    assert_eq!(fake.body(0), fake.body(5));
}

#[tokio::test]
async fn waits_when_the_plan_is_used_up() {
    let place = Place::new().await;
    let limit = |error: Value| self::error("429 Too Many Requests", "", json!({"error": error}));
    // More often than a request is repeated after other failures.
    let mut responses =
        vec![limit(json!({"type": "usage_limit_reached", "resets_in_seconds": 0})); 4];
    responses.extend(vec![
        limit(
            json!({"code": "model_cooldown", "reset_seconds": 0})
        );
        3
    ]);
    responses.push(answer("ok"));
    let fake = serve(responses).await;
    let (mut agent, task) = place.agent(&fake).await;
    assert_eq!(agent.run(&task, Some("go"), &|_| {}).await.unwrap(), "ok");
    assert_eq!(fake.count(), 8);
}

#[tokio::test]
async fn does_not_repeat_hopeless_requests() {
    let place = Place::new().await;
    for (response, expected) in [
        (
            error(
                "401 Unauthorized",
                "",
                json!({"error": {"message": "no key"}}),
            ),
            "401 no key",
        ),
        (
            error("400 Bad Request", "", json!({"error": "strange"})),
            "400",
        ),
        (
            error(
                "429 Too Many Requests",
                "",
                json!({"error": {"code": "insufficient_quota"}}),
            ),
            "429",
        ),
        (
            stream(&[json!({"type": "response.incomplete", "response":
                {"incomplete_details": {"reason": "max_output_tokens"}}})]),
            "max_output_tokens",
        ),
        (
            stream(&[json!({"type": "error", "error":
                {"code": "context_length_exceeded", "message": "too long"}})]),
            "too long",
        ),
    ] {
        let fake = serve(vec![response]).await;
        let (mut agent, task) = place.agent(&fake).await;
        let error = agent
            .run(&task, Some("go"), &|_| {})
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{error}");
        assert_eq!(fake.count(), 1);
    }
}

#[tokio::test]
async fn tells_the_model_about_mistakes_and_repeated_failures() {
    let place = Place::new().await;
    let mut wrong = call("2", "read", json!({}));
    wrong["arguments"] = "{\"path\": \"a".into();
    let mut responses = vec![stream(&reply(&[call("1", "fly", json!({})), wrong]))];
    responses.extend((3..8).map(|n| {
        stream(&reply(&[call(
            &n.to_string(),
            "shell",
            json!({"command": "exit 3"}),
        )]))
    }));
    responses.push(answer("I stop."));
    let fake = serve(responses).await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.run(&task, Some("go"), &|_| {}).await.unwrap();
    let outputs = outputs(&fake.body(6));
    assert!(outputs[0].contains("no tool named 'fly'"));
    assert!(outputs[1].contains("not a JSON object"));
    assert!(!outputs[5].contains("in a row"));
    assert!(outputs[6].contains("failed 5 times in a row"));
}

#[tokio::test]
async fn shows_images_to_the_model() {
    let place = Place::new().await;
    std::fs::write(place.folder.path().join("p"), b"\x89PNG\r\n\x1a\n1234567").unwrap();
    let fake = serve(vec![
        stream(&reply(&[call("1", "read", json!({"path": "p"}))])),
        answer("Nice."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.run(&task, Some("look"), &|_| {}).await.unwrap();
    let output = &fake.body(1)["input"][2]["output"];
    assert!(
        output[1]["image_url"]
            .as_str()
            .unwrap()
            .starts_with("data:image/png;base64,iVBOR")
    );
}

/// The real program, killed without warning in the middle of a command.
#[tokio::test]
async fn continues_after_a_crash() {
    let place = Place::new().await;
    let home = place.folder.path();
    let fake = serve(vec![
        stream(&reply(&[
            call("1", "shell", json!({"command": "echo first"})),
            call("2", "shell", json!({"command": "touch started; sleep 3"})),
            call("3", "shell", json!({"command": "touch never"})),
        ])),
        answer("Recovered."),
    ])
    .await;
    let zosima = |args: &[&str]| place.program(&fake, args);
    let mut first = zosima(&["run", "do", "it"]).spawn().unwrap();
    for _ in 0..200 {
        if home.join("started").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(home.join("started").exists());

    // Two programs must not work on the same task.
    let second = zosima(&["run", "--continue", "1"]).output().unwrap();
    assert!(String::from_utf8_lossy(&second.stderr).contains("already running"));

    first.kill().unwrap();
    first.wait().unwrap();
    assert_eq!(
        place
            .sql("zosima", "select state from tasks")
            .await
            .unwrap(),
        ["running"]
    );

    // PostgreSQL needs a moment to notice that the program is gone.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let again = tokio::process::Command::from(zosima(&["run", "--continue", "1"]));
    let again = { again }.output().await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&again.stdout),
        "Recovered.\n",
        "{again:?}"
    );
    assert_eq!(String::from_utf8_lossy(&again.stderr), "");
    let outputs = outputs(&fake.body(1));
    assert!(outputs[0].contains("first"));
    assert!(outputs[1].contains("may even still be running"));
    assert!(outputs[2].contains("Not started"));
    assert!(!home.join("never").exists());
}

async fn wait_for(what: impl Fn() -> bool) {
    for _ in 0..200 {
        if what() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("it did not happen");
}

fn shell(id: &str, command: &str) -> String {
    stream(&reply(&[call(id, "shell", json!({"command": command}))]))
}

#[tokio::test]
async fn shortens_the_conversation() {
    let place = Place::new().await;
    let context = |id: &str, arguments: Value| stream(&reply(&[call(id, "context", arguments)]));
    let fake = serve(vec![
        shell("1", "echo KEEP-ME"),
        shell("2", "echo DROP-ME"),
        stream(&reply(&[
            call("3", "context", json!({"summary": "too early"})),
            call("4", "shell", json!({"command": "echo together"})),
        ])),
        context("5", json!({"summary": "S", "keep": [1, 999]})),
        context("6", json!({"keep": [1]})),
        // The message is step 1, the first call 2, and its result 3.
        context("7", json!({"summary": "SUMMARY", "keep": [3]})),
        answer("Done."),
        context("8", json!({"summary": "SECOND", "keep": [1]})),
        answer("Again."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    assert_eq!(
        agent.run(&task, Some("THE-RULE"), &|_| {}).await.unwrap(),
        "Done."
    );

    // The model sees the numbers and the size.
    let first = fake.body(1);
    assert_eq!(first["input"][0]["content"][1]["text"], "[step 1]");
    assert!(
        outputs(&first)[0].ends_with("[step 3; conversation: 105 tokens]"),
        "{first}"
    );
    let failed = outputs(&fake.body(5));
    assert!(
        failed[2].contains("alone") && failed[3].contains("together"),
        "{failed:?}"
    );
    assert!(failed[4].contains("no step 999"), "{failed:?}");
    assert!(failed[5].contains("summary is missing"), "{failed:?}");

    let new = fake.body(6);
    assert_eq!(new["input"].as_array().unwrap().len(), 1);
    let text = new["input"].to_string();
    assert!(
        text.contains("SUMMARY") && text.contains("KEEP-ME") && text.contains("result of shell")
    );
    assert!(!text.contains("DROP-ME") && !text.contains("THE-RULE"));
    assert!(text.contains("User messages not kept: steps 1."), "{text}");

    // It continues from the short conversation, and can bring back what it dropped.
    drop(agent);
    let (mut agent, _) = place.agent(&fake).await;
    assert_eq!(
        agent.run(&task, Some("more"), &|_| {}).await.unwrap(),
        "Again."
    );
    let length = |n: usize| fake.body(n)["input"].as_array().unwrap().len();
    assert_eq!((length(7), length(8)), (3, 1));
    let text = fake.body(8)["input"].to_string();
    assert!(
        text.contains("SECOND")
            && text.contains("message from the user")
            && text.contains("THE-RULE")
    );

    // Nothing is lost in the history.
    let found = "select count(*) from steps where text like '%DROP-ME%' and kind like '%output'";
    assert_eq!(place.sql("zosima", found).await.unwrap(), ["1"]);
}

#[tokio::test]
async fn warns_before_the_conversation_is_too_long() {
    let place = Place::new().await;
    let fake = serve(vec![shell("1", "true"), shell("2", "true"), answer("ok")]).await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.max_context = 120; // The fake model always reports 105.
    agent.run(&task, Some("go"), &|_| {}).await.unwrap();
    assert!(outputs(&fake.body(1))[0].contains("Use the context tool now"));
}

#[tokio::test]
async fn starts_a_helper_that_returns_its_answer() {
    let place = Place::new().await;
    let fake = serve(vec![
        shell(
            "1",
            "zosima run --model gpt-mini 'the part'; echo status $?",
        ),
        // The helper.
        shell("2", "zosima run 'too deep'; echo status $?"),
        answer("PART-DONE"),
        // The main agent again.
        answer("All done."),
    ])
    .await;
    let run = tokio::process::Command::from(place.program(&fake, &["run", "the", "whole"]));
    let run = { run }.output().await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&run.stdout),
        "All done.\n",
        "{run:?}"
    );

    let (main, helper) = (fake.body(0), fake.body(1));
    assert_eq!(helper["model"], "gpt-mini");
    assert_eq!(
        helper["input"].as_array().unwrap().len(),
        1,
        "it knows only its part"
    );
    assert!(
        helper["instructions"]
            .as_str()
            .unwrap()
            .contains("You are a helper")
    );
    let main = main["instructions"].as_str().unwrap();
    assert!(
        !main.contains("You are a helper") && main.contains("gpt-mini, gpt-test"),
        "{main}"
    );
    assert!(outputs(&fake.body(2))[0].contains("cannot start helpers"));
    let result = &outputs(&fake.body(3))[0];
    assert!(result.contains("PART-DONE\nstatus 0"), "{result}");
    let tasks = "select concat(id, ' ', parent, ' ', state) from tasks order by id";
    assert_eq!(
        place.sql("zosima", tasks).await.unwrap(),
        ["1  finished", "2 1 finished"]
    );
}

#[tokio::test]
async fn limits_the_number_of_helpers() {
    let place = Place::new().await;
    let database = place.database("zosima");
    let mut helpers = Vec::new();
    for _ in 0..3 {
        let helper = History::open(&database, "").await.unwrap();
        helper.take_helper_place(7).await.unwrap();
        helpers.push(helper);
    }
    let fourth = History::open(&database, "").await.unwrap();
    assert!(fourth.take_helper_place(7).await.is_err());
    fourth.take_helper_place(8).await.unwrap(); // Another task has its own places.
    helpers.pop();
    tokio::time::sleep(Duration::from_millis(300)).await;
    fourth.take_helper_place(7).await.unwrap();
}

/// Stops the main agent. Its helper must stop, and also the helper's command.
async fn stops_helper(start: &str) {
    let place = Place::new().await;
    let home = place.folder.path();
    let mut replies = vec![shell("1", start)];
    if start.ends_with('&') {
        // The order of these two does not matter: both run a long command.
        replies.push(shell(
            "2",
            "touch a-$ZOSIMA_PARENT; sleep 6; touch late-$ZOSIMA_PARENT",
        ));
    }
    replies.push(shell(
        "3",
        "touch a-$ZOSIMA_PARENT; sleep 6; touch late-$ZOSIMA_PARENT",
    ));
    let fake = serve(replies).await;
    let mut main = place.program(&fake, &["run", "whole"]).spawn().unwrap();
    wait_for(|| home.join("a-none").exists()).await;
    let start = Instant::now();
    let pid = rustix::process::Pid::from_child(&main);
    rustix::process::kill_process(pid, rustix::process::Signal::TERM).unwrap();
    let states = "select state from tasks order by id";
    loop {
        let states = place.sql("zosima", states).await.unwrap();
        if states == ["waiting", "waiting"] && main.try_wait().unwrap().is_some() {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(5), "{states:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(7).saturating_sub(start.elapsed())).await;
    assert!(
        !home.join("late-none").exists(),
        "the helper's command still ran"
    );
    assert!(!home.join("late-1").exists(), "the main command still ran");
}

#[tokio::test]
async fn stopping_also_stops_a_helper() {
    stops_helper("zosima run part").await;
}

#[tokio::test]
async fn stopping_also_stops_a_helper_in_the_background() {
    stops_helper("zosima run part &").await;
}

#[tokio::test]
async fn a_sandboxed_helper_sees_only_its_folder() {
    // The sandbox needs it for the internet. The Nix build does not have it.
    if !std::path::Path::new("/dev/net/tun").exists() {
        return println!("SKIPPED: no /dev/net/tun");
    }
    let place = Place::new().await;
    std::fs::write(place.folder.path().join("private"), "SECRET").unwrap();
    let fake = serve(vec![
        shell(
            "1",
            "zosima run --sandbox x; mkdir box; cd box; echo inside > f; zosima run --sandbox part",
        ),
        shell("2", "ls -A ..; cat ../private; env; echo new >> f"),
        stream(&reply(&[call("3", "read", json!({"path": "../private"}))])),
        stream(&reply(&[call("4", "read", json!({"path": "f"}))])),
        answer("BOX-DONE"),
        answer("Done."),
    ])
    .await;
    let run = tokio::process::Command::from(place.program(&fake, &["run", "whole"]));
    let run = { run }.output().await.unwrap();
    assert_eq!(String::from_utf8_lossy(&run.stdout), "Done.\n", "{run:?}");
    let seen = outputs(&fake.body(4));
    assert!(
        !seen.concat().contains("SECRET") && !seen.concat().contains("ZOSIMA_DATABASE"),
        "{seen:?}"
    );
    assert!(seen[1].contains("cannot read"), "{seen:?}");
    assert!(seen[2].starts_with("inside\nnew\n"), "{seen:?}");
    assert!(
        fake.body(1)["instructions"]
            .as_str()
            .unwrap()
            .contains("in a sandbox")
    );
    let main = &outputs(&fake.body(5))[0];
    assert!(
        main.contains("below your home") && main.contains("BOX-DONE"),
        "{main}"
    );
}
