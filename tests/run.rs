//! Whole runs, with a real PostgreSQL and a fake model gateway.

mod common;

use common::*;
use serde_json::{Value, json};
use std::fs::File;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use zosima::Event;
use zosima::agent::ContextLimits;
use zosima::gateway::Usage;
use zosima::history::History;
use zosima::tools::Tools;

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
async fn another_model_goes_on() {
    let place = Place::new().await;
    let limit = json!({"error": {"type": "usage_limit_reached", "resets_in_seconds": 3600}});
    let blocked = json!({"error": {"message": "blocked"}});
    let fake = serve(vec![
        shell("1", "echo ran"),
        error("429 Too Many Requests", "", limit.clone()),
        error("403 Forbidden", "", blocked),
        error("429 Too Many Requests", "retry-after: 3600\r\n", json!({})),
        answer("ok"),
        // Only one is left, and it waits.
        error("429 Too Many Requests", "", limit),
        answer("chosen"),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.instructions = "You are {model}.".into();
    let history = &agent.history;
    let list = "one,two,three,four";
    assert!(
        history
            .change_models(&task, "gpt-test", list)
            .await
            .unwrap()
    );
    let switches = Mutex::new(Vec::new());
    let on = |event: Event<'_>| {
        if let Event::Switch { from, to, .. } = event {
            switches.lock().unwrap().push(format!("{from}>{to}"));
        }
    };
    assert_eq!(agent.run(&task, Some("go"), &on).await.unwrap(), "ok");
    let models: Vec<Value> = (0..5).map(|n| fake.body(n)["model"].clone()).collect();
    assert_eq!(models, ["one", "one", "two", "three", "four"]);
    assert_eq!(
        *switches.lock().unwrap(),
        ["one>two", "two>three", "three>four"]
    );
    // The new model gets the whole conversation.
    assert_eq!(fake.body(4)["input"], fake.body(1)["input"]);
    assert_eq!(fake.body(4)["instructions"], "You are four.");

    // The user chooses another one while the last one waits.
    let user = History::open(&place.database("zosima"), "").await.unwrap();
    let choose = async {
        wait_for(|| fake.count() == 6).await;
        assert!(!user.change_models(&task, "old", "new").await.unwrap());
        assert!(user.change_models(&task, "four", "five").await.unwrap());
    };
    let (answer, ()) = tokio::join!(agent.run(&task, Some("more"), &on), choose);
    assert_eq!(answer.unwrap(), "chosen");
    assert_eq!(fake.body(5)["model"], "four");
    assert_eq!(fake.body(6)["model"], "five");
    // Only the models that answered used tokens.
    let models = "select model from usage order by id";
    let models = place.sql("zosima", models).await.unwrap();
    assert_eq!(models, ["one", "four", "five"]);
}

#[tokio::test]
async fn shows_the_tokens_of_each_model() {
    let place = Place::new().await;
    let fake = serve(vec![]).await;
    let (mut agent, task) = place.agent(&fake).await;
    let overview = agent.history.overview(&|_, _| None).await.unwrap();
    assert!(
        overview.ends_with("\n\nTokens today: 0k in (0k cached), 0k out"),
        "{overview}"
    );

    // A database from before the column, with a row.
    let old = "insert into usage (task_id, input_tokens, cached_tokens, output_tokens)
               values (1, 3000, 2000, 1000)";
    let before = "alter table usage drop column model; comment on table tasks is null";
    place.sql("zosima", before).await.unwrap();
    place.sql("zosima", old).await.unwrap();
    History::open(&place.database("zosima"), "").await.unwrap();
    // The old version still works after going back.
    place.sql("zosima", old).await.unwrap();
    for (model, input) in [("small", 1000), ("big", 50_000), ("small", 1000)] {
        let usage = Usage {
            input,
            cached: 1000,
            output: 2000,
        };
        let items = vec![says("one")];
        let add = agent.history.add(&task, items, Some((model, &usage)));
        add.await.unwrap();
    }
    let yesterday = "insert into usage
        (task_id, model, input_tokens, cached_tokens, output_tokens, created_at)
        values (1, 'gone', 9000, 0, 0, now() - interval '1 day')";
    place.sql("zosima", yesterday).await.unwrap();

    let overview = agent.history.overview(&|_, _| None).await.unwrap();
    let (_, tokens) = overview.split_once("\n\n").unwrap();
    assert_eq!(
        tokens,
        "Tokens today: 58k in (7k cached), 8k out\n\
         big: 50k in (1k cached), 2k out\n\
         unknown model: 6k in (4k cached), 2k out\n\
         small: 2k in (2k cached), 4k out"
    );
    // The numbers of a task include all models and all days.
    assert_eq!(
        agent.history.usage(&task).await.unwrap(),
        Usage {
            input: 67_000,
            cached: 7000,
            output: 8000
        }
    );
}

/// Opens a pipe for writing. Works only while somebody has it open for reading.
fn open_pipe(path: &Path) -> Option<File> {
    const O_NONBLOCK: i32 = 0o4000;
    let mut options = File::options();
    let options = options.write(true).custom_flags(O_NONBLOCK);
    options.open(path).ok()
}

async fn reads_run_together(sandbox: bool) {
    let place = Place::new().await;
    let folder = place.folder.path().join("work");
    std::fs::create_dir_all(folder.join("logs")).unwrap();
    let (a, b) = (folder.join("a"), folder.join("b"));
    // Reading a pipe waits until its other side is closed.
    let made = Command::new("mkfifo").args([&a, &b]).status().unwrap();
    assert!(made.success());
    let read = |id: &str, path: &str| call(id, "read", json!({"path": path}));
    let edit = json!({"path": "a", "old_text": "text", "new_text": "changed"});
    let fake = serve(vec![
        stream(&reply(&[
            read("1", "a"),
            read("2", "b"),
            call("3", "edit", edit),
            read("4", "a"),
            call("5", "context", json!({"summary": "S"})),
            read("6", "missing"),
        ])),
        answer("ok"),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.tools = Tools::new(folder.clone(), folder.join("logs"));
    if sandbox {
        agent.tools = agent.tools.in_sandbox(env!("CARGO_BIN_EXE_zosima").into());
    }

    let events = Mutex::new(Vec::new());
    let on = |event: Event<'_>| match event {
        Event::ToolStart { name, detail } => {
            events.lock().unwrap().push(format!("{name} {detail}"));
        }
        Event::ToolEnd { ok, .. } => events.lock().unwrap().push(ok.to_string()),
        _ => {}
    };
    let answer = async {
        let mut pipes = (None, None);
        for _ in 0..200 {
            pipes.0 = pipes.0.or_else(|| open_pipe(&a));
            pipes.1 = pipes.1.or_else(|| open_pipe(&b));
            if pipes.0.is_some() && pipes.1.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let together = pipes.0.is_some() && pipes.1.is_some();
        // Replace `a` with a regular file for the `edit` call that follows `read`.
        std::fs::write(folder.join("new"), "text of a").unwrap();
        std::fs::rename(folder.join("new"), &a).unwrap();
        // The second one ends first.
        use std::io::Write;
        if let Some(mut pipe) = pipes.1.take() {
            let _ = pipe.write_all(b"text of b");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        if let Some(mut pipe) = pipes.0.take() {
            let _ = pipe.write_all(b"text of a");
        }
        together
    };
    let (done, together) = tokio::join!(agent.run(&task, Some("go"), &on), answer);
    assert_eq!(done.unwrap(), "ok");
    assert!(together, "the reads did not run at the same time");

    let seen = outputs(&fake.body(1));
    let starts = [
        "text of a\n",
        "text of b\n",
        "Changed ",
        "changed of a\n",
        "Error: use context alone",
        "Error: cannot read",
    ];
    assert_eq!(seen.len(), starts.len());
    for (output, start) in seen.iter().zip(starts) {
        assert!(output.starts_with(start), "{start:?} in {seen:#?}");
    }
    let saved =
        "select item->>'call_id' from steps where kind = 'function_call_output' order by id";
    let saved = place.sql("zosima", saved).await.unwrap();
    assert_eq!(saved, ["1", "2", "3", "4", "5", "6"]);
    // The progress on Telegram marks the last call as failed, so each one ends before the next.
    assert_eq!(
        *events.lock().unwrap(),
        [
            "read a",
            "true",
            "read b",
            "true",
            "edit a",
            "true",
            "read a",
            "true",
            "context S",
            "false",
            "read missing",
            "false"
        ]
    );
}

#[tokio::test]
async fn reads_run_at_the_same_time() {
    reads_run_together(false).await;
}

#[tokio::test]
async fn reads_in_the_sandbox_run_at_the_same_time() {
    reads_run_together(true).await;
}

#[tokio::test]
async fn reads_and_commands_keep_their_order() {
    let place = Place::new().await;
    let write = |id: &str, text: &str| {
        let command = format!("sleep 0.2; echo {text} > f");
        call(id, "shell", json!({"command": command}))
    };
    let read = |id: &str, path: &str| call(id, "read", json!({"path": path}));
    let mut calls = vec![write("1", "one"), read("2", "f"), write("3", "two")];
    calls.push(read("4", "f"));
    // Failures of reads that run together count like others.
    calls.extend((5..10).map(|n| read(&n.to_string(), "missing")));
    let fake = serve(vec![stream(&reply(&calls)), answer("ok")]).await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.run(&task, Some("go"), &|_| {}).await.unwrap();
    let seen = outputs(&fake.body(1));
    assert!(seen[1].starts_with("one\n"), "{seen:#?}");
    assert!(seen[3].starts_with("two\n"), "{seen:#?}");
    assert!(!seen[7].contains("in a row"), "{seen:#?}");
    assert!(seen[8].contains("failed 5 times in a row"), "{seen:#?}");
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

#[tokio::test]
async fn keeps_files_in_a_shorter_conversation() {
    let place = Place::new().await;
    std::fs::write(place.folder.path().join("a.ogg"), "OggS1234").unwrap();
    std::fs::write(place.folder.path().join("p"), b"\x89PNG\r\n\x1a\n").unwrap();
    let fake = serve(vec![
        stream(&reply(&[call("1", "read", json!({"path": "a.ogg"}))])),
        stream(&reply(&[call("2", "read", json!({"path": "p"}))])),
        // The message is step 1, and the results are steps 3 and 5.
        stream(&reply(&[call(
            "3",
            "context",
            json!({"summary": "S", "keep": [3, 5]}),
        )])),
        answer("Nice."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.run(&task, Some("listen"), &|_| {}).await.unwrap();
    let file = &fake.body(1)["input"][2]["output"][1];
    assert_eq!(
        *file,
        json!({"type": "input_file", "filename": "a.ogg",
            "file_data": "data:audio/ogg;base64,T2dnUzEyMzQ="})
    );
    let short = fake.body(3);
    let content = short["input"][0]["content"].as_array().unwrap();
    let text = content[1]["text"].as_str().unwrap();
    assert!(text.contains("[Kept: step 3, result of read"), "{text}");
    assert!(text.contains("[file: a.ogg]"), "{text}");
    assert_eq!(content[2], *file);
    assert!(content[3]["text"].as_str().unwrap().contains("[image]"));
    assert_eq!(content[4]["type"], "input_image");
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

    // The model sees the numbers, timestamp and the size.
    let first = fake.body(1);
    let step_tag = first["input"][0]["content"][1]["text"].as_str().unwrap();
    assert!(
        step_tag.starts_with("[step 1; ") && step_tag.ends_with(']'),
        "{step_tag}"
    );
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
    agent.max_context = ContextLimits::fixed(120); // The fake model always reports 105.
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

/// A start once locked the tables, so that PostgreSQL stopped a working task.
#[tokio::test]
async fn a_start_does_not_disturb_other_tasks() {
    let place = Place::new().await;
    let database = place.database("zosima");
    History::open(&database, "").await.unwrap();
    let mut work = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let database = database.clone();
        work.spawn(async move {
            for _ in 0..25 {
                let mut history = History::open(&database, "").await.unwrap();
                let task = history.new_task("test", "/", "gpt-test", None, false);
                let task = task.await.unwrap();
                for _ in 0..5 {
                    let items = vec![says("one"), says("two")];
                    history.add(&task, items, None).await.unwrap();
                }
            }
        });
    }
    work.join_all().await;

    // Even while another program holds a table, a start does not wait.
    let hold = "begin; lock table steps; select pg_sleep(3); commit";
    let holder = place.sql("zosima", hold);
    let start = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let open = History::open(&database, "");
        let open = tokio::time::timeout(Duration::from_secs(1), open).await;
        assert!(open.expect("the start waits for the table").is_ok());
    };
    let (held, ()) = tokio::join!(holder, start);
    held.unwrap();
}

#[tokio::test]
async fn a_helper_uses_the_models_of_its_task() {
    let place = Place::new().await;
    let start = shell("1", "zosima run 'the part'");
    let fake = serve(vec![start, answer("part"), answer("done")]).await;
    let run = place.program(&fake, &["run", "--model", "one, two", "whole"]);
    let run = tokio::process::Command::from(run).output().await.unwrap();
    assert!(run.status.success(), "{run:?}");
    assert_eq!(fake.body(1)["model"], "one");
    let models = "select model from tasks order by id";
    let models = place.sql("zosima", models).await.unwrap();
    assert_eq!(models, ["one,two", "one,two"]);
}

#[tokio::test]
async fn knows_the_index_of_its_notes() {
    let place = Place::new().await;
    let fake = serve(vec![answer("1"), answer("2"), answer("3")]).await;
    let run = async || {
        let run = place.program(&fake, &["run", "hello"]);
        let run = tokio::process::Command::from(run).output().await.unwrap();
        assert!(run.status.success(), "{run:?}");
        let body = fake.body(fake.count() - 1);
        body["instructions"].as_str().unwrap().to_string()
    };
    assert!(run().await.contains("There is no index yet."));
    let notes = place.folder.path().join("Notes");
    std::fs::create_dir(&notes).unwrap();
    std::fs::write(notes.join("index.md"), "The user likes tea.").unwrap();
    let text = run().await;
    assert!(text.trim_end().ends_with("The user likes tea."), "{text}");
    std::fs::write(notes.join("index.md"), "é".repeat(10_001)).unwrap();
    let text = run().await;
    assert!(text.contains(&"é".repeat(10_000)) && !text.contains(&"é".repeat(10_001)));
    assert!(text.contains("longer than 10000 letters"));
}

#[tokio::test]
async fn limits_the_number_of_helpers() {
    let place = Place::new().await;
    let database = place.database("zosima");
    let mut helpers = Vec::new();
    for _ in 0..3 {
        let mut helper = History::open(&database, "").await.unwrap();
        helper.take_helper_place(7).await.unwrap();
        helpers.push(helper);
    }
    let mut fourth = History::open(&database, "").await.unwrap();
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

#[test]
fn parses_per_model_context_limits() {
    let limits = ContextLimits::parse("1000000,deepseek=128000,deepseek-v4=256000").unwrap();
    assert_eq!(limits.for_model("gemini-4-neon"), 1_000_000);
    assert_eq!(limits.for_model("deepseek-flash"), 128_000);
    assert_eq!(limits.for_model("deepseek-v4-pro"), 256_000);

    let only_prefix = ContextLimits::parse("small=50000").unwrap();
    assert_eq!(only_prefix.for_model("other"), 1_000_000);
    assert_eq!(only_prefix.for_model("small-1"), 50_000);

    for bad in ["", "0", "-5", "abc", "=100", "a=0", "100,"] {
        assert!(ContextLimits::parse(bad).is_err(), "accepted {bad:?}");
    }
}

#[tokio::test]
async fn drops_foreign_reasoning_when_switching_models() {
    let place = Place::new().await;
    let reasoning_a =
        json!({"type": "reasoning", "id": "ra", "summary": [], "encrypted_content": "BLOB-A"});
    let reasoning_b =
        json!({"type": "reasoning", "id": "rb", "summary": [], "encrypted_content": "BLOB-B"});
    let fake = serve(vec![
        stream(&reply(&[
            reasoning_a,
            call("1", "shell", json!({"command": "echo first"})),
        ])),
        error(
            "429 Too Many Requests",
            "",
            json!({"error": {"type": "usage_limit_reached", "resets_in_seconds": 3600}}),
        ),
        stream(&reply(&[
            reasoning_b,
            call("2", "shell", json!({"command": "echo second"})),
        ])),
        answer("from-b"),
        answer("back-to-a"),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    assert!(
        agent
            .history
            .change_models(&task, "gpt-test", "model-a,model-b")
            .await
            .unwrap()
    );
    assert_eq!(
        agent.run(&task, Some("go"), &|_| {}).await.unwrap(),
        "from-b"
    );

    // model-a gets its own reasoning on request 1 (before rate limit).
    let req1 = fake.body(1).to_string();
    assert!(req1.contains("BLOB-A"), "{req1}");
    // model-b does NOT get model-a's reasoning on request 2 or 3, only its own on request 3.
    let req2 = fake.body(2).to_string();
    assert!(!req2.contains("BLOB-A"), "{req2}");
    let req3 = fake.body(3).to_string();
    assert!(
        !req3.contains("BLOB-A") && req3.contains("BLOB-B"),
        "{req3}"
    );

    // Switching back to model-a after reopening from PostgreSQL restores model-a's reasoning
    // and omits model-b's.
    drop(agent);
    let (mut agent, _) = place.agent(&fake).await;
    assert!(
        agent
            .history
            .change_models(&task, "model-b", "model-a")
            .await
            .unwrap()
    );
    assert_eq!(
        agent.run(&task, Some("again"), &|_| {}).await.unwrap(),
        "back-to-a"
    );
    let req4 = fake.body(4).to_string();
    assert!(
        req4.contains("BLOB-A") && !req4.contains("BLOB-B"),
        "{req4}"
    );

    // Backwards compatibility: an older database without steps.model upgrades cleanly.
    let old_insert = "insert into steps (task_id, kind, text, item)
                      values (1, 'message', 'old', '{\"type\":\"message\"}'::jsonb)";
    let before = "alter table steps drop column model; comment on table tasks is null";
    place.sql("zosima", before).await.unwrap();
    place.sql("zosima", old_insert).await.unwrap();
    History::open(&place.database("zosima"), "").await.unwrap();
    // The old version still works after going back.
    place.sql("zosima", old_insert).await.unwrap();
}

#[tokio::test]
async fn recovers_when_context_length_is_exceeded() {
    let place = Place::new().await;
    let overflow = error(
        "400 Bad Request",
        "",
        json!({"error": {"message": "The input token count exceeds the maximum number of tokens allowed"}}),
    );
    let fake = serve(vec![
        shell("1", "echo IMPORTANT-OUTPUT"),
        overflow.clone(),
        answer("Recovered cleanly."),
        // Even after automatic compaction, if the next request also overflows, it does not loop.
        shell("2", "echo step-two"),
        overflow.clone(),
        overflow,
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    assert_eq!(
        agent
            .run(&task, Some("USER-RULE-123"), &|_| {})
            .await
            .unwrap(),
        "Recovered cleanly."
    );
    // Request 0: initial -> shell; Request 1: overflow; Request 2: compacted -> answer.
    let compacted = fake.body(2);
    assert_eq!(compacted["input"].as_array().unwrap().len(), 1);
    let text = compacted["input"].to_string();
    assert!(
        text.contains("exceeded the model's context limit"),
        "{text}"
    );
    assert!(text.contains("USER-RULE-123"), "{text}");
    assert!(text.contains("IMPORTANT-OUTPUT"), "{text}");

    // Does not loop endlessly when the compacted request also fails with context overflow.
    let err = agent
        .run(&task, Some("more"), &|_| {})
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("token count exceeds"), "{err}");
    assert_eq!(fake.count(), 6);
}

#[tokio::test]
async fn prefers_larger_model_over_compacting_on_context_overflow() {
    let place = Place::new().await;
    let fake = serve(vec![
        shell("1", "echo FULL-DETAIL"),
        error(
            "400 Bad Request",
            "",
            json!({"error": {"code": "context_length_exceeded", "message": "too long"}}),
        ),
        answer("Handled by big."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.max_context = ContextLimits::parse("1000000,small=120").unwrap();
    assert!(
        agent
            .history
            .change_models(&task, "gpt-test", "small-1,big-1")
            .await
            .unwrap()
    );
    assert_eq!(
        agent.run(&task, Some("go"), &|_| {}).await.unwrap(),
        "Handled by big."
    );
    // Per-model warning fired for small-1 (limit 120, usage 105 > 85%).
    assert!(outputs(&fake.body(1))[0].contains("limit of 120 tokens"));
    // Switched to big-1 with the full uncompacted conversation intact.
    assert_eq!(fake.body(2)["model"], "big-1");
    assert_eq!(fake.body(2)["input"], fake.body(1)["input"]);
}

#[tokio::test]
async fn handles_sse_completed_without_trailing_newline() {
    let place = Place::new().await;
    let mut response = answer("No newline.");
    while response.ends_with('\n') {
        response.pop();
    }
    let fake = serve(vec![response]).await;
    let (mut agent, task) = place.agent(&fake).await;
    assert_eq!(
        agent.run(&task, Some("go"), &|_| {}).await.unwrap(),
        "No newline."
    );
    assert_eq!(fake.count(), 1);
}

#[tokio::test]
async fn continue_rejects_sandbox_and_model() {
    let place = Place::new().await;
    let fake = serve(vec![answer("ok")]).await;
    let first = tokio::process::Command::from(place.program(&fake, &["run", "first"]))
        .output()
        .await
        .unwrap();
    assert!(first.status.success());

    let out = tokio::process::Command::from(
        place.program(&fake, &["run", "--continue", "1", "--sandbox", "next"]),
    )
    .output()
    .await
    .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--sandbox cannot be used with --continue")
    );

    let out = tokio::process::Command::from(place.program(
        &fake,
        &["run", "--continue", "1", "--model", "gpt-mini", "next"],
    ))
    .output()
    .await
    .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--model cannot be used with --continue")
    );
}

#[tokio::test]
async fn stops_commands_when_postgres_dies_mid_run() {
    let mut place = Place::new().await;
    let fake = serve(vec![shell(
        "1",
        "sleep 60 & echo $! > bg; echo $$ > main; sleep 60",
    )])
    .await;
    let mut run = place.program(&fake, &["run", "work"]).spawn().unwrap();
    let bg = place.folder.path().join("bg");
    let main = place.folder.path().join("main");
    wait_for(|| bg.exists() && main.exists()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let bg_pid = std::fs::read_to_string(&bg).unwrap();
    assert!(std::path::Path::new("/proc").join(bg_pid.trim()).exists());

    // Kill PostgreSQL, then send SIGTERM to zosima run.
    // Cleanup must still stop background commands even when DB updates fail.
    place.stop_postgres();
    let pid = run.id().to_string();
    std::process::Command::new("kill")
        .arg(&pid)
        .status()
        .unwrap();
    let status = run.wait().unwrap();
    assert!(!status.success());
    assert!(
        !std::path::Path::new("/proc").join(bg_pid.trim()).exists(),
        "background process {bg_pid} survived"
    );
}

#[tokio::test]
async fn hanging_models_endpoint_does_not_stall_task() {
    use tokio::io::AsyncWriteExt;
    let place = Place::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (head, _) = receive(&mut socket).await;
                if head.starts_with("GET") {
                    // Accept /models and never answer.
                    tokio::time::sleep(Duration::from_secs(60)).await;
                } else {
                    let response = answer("Fast enough.");
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                }
            });
        }
    });
    let fake = Fake {
        url,
        requests: Default::default(),
    };
    let start = std::time::Instant::now();
    let out = tokio::process::Command::from(place.program(&fake, &["run", "hi"]))
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "Fast enough.\n");
    assert!(
        start.elapsed() < Duration::from_secs(15),
        "took {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn helper_tokens_count_in_parent_usage() {
    let place = Place::new().await;
    let fake = serve(vec![
        shell("1", "zosima run 'subtask'"),
        answer("Helper done."),
        answer("Parent done."),
    ])
    .await;
    let out = tokio::process::Command::from(place.program(&fake, &["run", "main"]))
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let history = History::open(&place.database("zosima"), "").await.unwrap();
    let parent = history.open_task(1).await.unwrap();
    let usage = history.usage(&parent).await.unwrap();
    // 2 parent replies + 1 helper reply = 3 * (100 in, 80 cached, 5 out).
    assert_eq!(usage.input, 300);
    assert_eq!(usage.cached, 240);
    assert_eq!(usage.output, 15);
}

#[tokio::test]
async fn overflow_compaction_names_dropped_messages_and_keeps_long_context() {
    let place = Place::new().await;
    let overflow = error(
        "400 Bad Request",
        "",
        json!({"error": {"message": "The input token count exceeds the maximum number of tokens allowed"}}),
    );
    let long_summary = format!("SUMMARY-START {} SUMMARY-END", "x".repeat(6_000));
    let fake = serve(vec![
        answer("ok0"),
        stream(&reply(&[call(
            "ctx",
            "context",
            json!({"summary": long_summary, "keep": []}),
        )])),
        answer("ok1"),
        answer("ok2"),
        answer("ok3"),
        answer("ok4"),
        answer("ok5"),
        overflow,
        answer("Recovered with summary."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.run(&task, Some("msg-0"), &|_| {}).await.unwrap();
    agent.run(&task, Some("msg-1"), &|_| {}).await.unwrap();
    agent.run(&task, Some("msg-2"), &|_| {}).await.unwrap();
    agent.run(&task, Some("msg-3"), &|_| {}).await.unwrap();
    agent.run(&task, Some("msg-4"), &|_| {}).await.unwrap();
    agent.run(&task, Some("msg-5"), &|_| {}).await.unwrap();
    assert_eq!(
        agent.run(&task, Some("msg-6"), &|_| {}).await.unwrap(),
        "Recovered with summary."
    );
    let compacted = fake.body(fake.count() - 1)["input"].to_string();
    // First message (the context summary > 6000 chars) survived past the 4000-char mark.
    assert!(compacted.contains("SUMMARY-START"), "{compacted}");
    assert!(compacted.contains("SUMMARY-END"), "{compacted}");
    // Latest 4 user messages survived; dropped earlier ones are named by step number.
    assert!(compacted.contains("msg-3"), "{compacted}");
    assert!(compacted.contains("msg-6"), "{compacted}");
    assert!(
        compacted.contains("[User messages not kept: steps "),
        "{compacted}"
    );
}

#[tokio::test]
async fn continue_finished_without_message_keeps_finished_state() {
    let place = Place::new().await;
    let fake = serve(vec![answer("Done.")]).await;
    let first = tokio::process::Command::from(place.program(&fake, &["run", "first"]))
        .output()
        .await
        .unwrap();
    assert!(first.status.success());

    let out = tokio::process::Command::from(place.program(&fake, &["run", "--continue", "1"]))
        .output()
        .await
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("is finished"));
    let state = place
        .sql("zosima", "select state from tasks where id = 1")
        .await
        .unwrap();
    assert_eq!(state, ["finished"]);
}

#[tokio::test]
async fn notes_with_model_placeholder_are_not_corrupted() {
    let place = Place::new().await;
    let notes = place.folder.path().join("Notes");
    std::fs::create_dir(&notes).unwrap();
    std::fs::write(notes.join("index.md"), "Literal placeholder: {model}").unwrap();
    let fake = serve(vec![answer("ok")]).await;
    let out = tokio::process::Command::from(place.program(&fake, &["run", "hi"]))
        .output()
        .await
        .unwrap();
    assert!(out.status.success());
    let instructions = fake.body(0)["instructions"].as_str().unwrap().to_string();
    assert!(
        instructions.contains("You are deepseek-flash.")
            && instructions.contains("Literal placeholder: {model}"),
        "{instructions}"
    );
}

#[tokio::test]
async fn run_cli_options_and_sandbox_tmp_rejection() {
    let place = Place::new().await;
    let fake = serve(vec![answer("ok")]).await;

    // --help prints usage and exits 0 without consuming a value.
    let help = tokio::process::Command::from(place.program(&fake, &["run", "--help"]))
        .output()
        .await
        .unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("Usage:"));

    // Unknown option fails immediately without requiring a following value.
    let bogus = tokio::process::Command::from(place.program(&fake, &["run", "--bogus"]))
        .output()
        .await
        .unwrap();
    assert!(!bogus.status.success());
    assert!(String::from_utf8_lossy(&bogus.stderr).contains("unknown option --bogus"));

    // `--` lets a task start with `-`.
    let dash = tokio::process::Command::from(place.program(&fake, &["run", "--", "--flag-task"]))
        .output()
        .await
        .unwrap();
    assert!(
        dash.status.success(),
        "{}",
        String::from_utf8_lossy(&dash.stderr)
    );
    assert_eq!(
        fake.body(0)["input"][0]["content"][0]["text"],
        "--flag-task"
    );

    // `--sandbox` rejects /tmp so host /tmp is never bind-mounted into the sandbox.
    let mut cmd = place.program(&fake, &["run", "--sandbox", "test"]);
    cmd.current_dir("/tmp");
    let tmp = tokio::process::Command::from(cmd).output().await.unwrap();
    assert!(!tmp.status.success());
    assert!(
        String::from_utf8_lossy(&tmp.stderr).contains("/tmp"),
        "{}",
        String::from_utf8_lossy(&tmp.stderr)
    );
}

#[tokio::test]
async fn single_item_overflow_compaction_strictly_shrinks() {
    let place = Place::new().await;
    let overflow = error(
        "400 Bad Request",
        "",
        json!({"error": {"message": "prompt is too long"}}),
    );
    let fake = serve(vec![overflow, answer("shrunk")]).await;
    let (mut agent, task) = place.agent(&fake).await;
    let huge = "a".repeat(12_000);
    assert_eq!(
        agent.run(&task, Some(&huge), &|_| {}).await.unwrap(),
        "shrunk"
    );
    let after = fake.body(1)["input"].to_string();
    assert!(
        after.len() < 10_000 && after.contains("[truncated]"),
        "len={}",
        after.len()
    );
}

#[tokio::test]
async fn crash_recovery_joins_multiple_assistant_messages() {
    let place = Place::new().await;
    let fake = serve(vec![]).await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.history.set_state(&task, "running").await.unwrap();
    agent
        .history
        .add(&task, vec![says("Part one."), says("Part two.")], None)
        .await
        .unwrap();
    let answer = agent.run(&task, None, &|_| {}).await.unwrap();
    assert_eq!(answer, "Part one.\n\nPart two.");
}

#[tokio::test]
async fn send_and_wake_cli_help_and_unknown_options() {
    let place = Place::new().await;
    let fake = serve(vec![]).await;

    for args in [
        &["send", "--help"][..],
        &["send", "-h"][..],
        &["wake", "--help"][..],
        &["wake", "-h"][..],
    ] {
        let out = tokio::process::Command::from(place.program(&fake, args))
            .output()
            .await
            .unwrap();
        assert!(out.status.success(), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("Usage:"),
            "{args:?}"
        );
    }

    for args in [&["send", "--bogus"][..], &["wake", "--bogus", "hi"][..]] {
        let out = tokio::process::Command::from(place.program(&fake, args))
            .output()
            .await
            .unwrap();
        assert!(!out.status.success(), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("unknown option --bogus"),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[tokio::test]
async fn sandbox_rejects_system_subdirs_and_sensitive_home_dirs() {
    let place = Place::new().await;
    let fake = serve(vec![]).await;
    let ssh = place.folder.path().join(".ssh");
    let config = place.folder.path().join(".config/zosima");
    let notes = place.folder.path().join("Notes");
    for dir in [&ssh, &config, &notes] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut dirs = vec![ssh, config, notes];
    if std::path::Path::new("/etc/ssl").is_dir() {
        dirs.push("/etc/ssl".into());
    }
    for dir in dirs {
        let mut cmd = place.program(&fake, &["run", "--sandbox", "test"]);
        cmd.current_dir(&dir);
        let out = tokio::process::Command::from(cmd).output().await.unwrap();
        assert!(!out.status.success(), "sandbox allowed {}", dir.display());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("below your home"),
            "{}: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[tokio::test]
async fn instructions_single_pass_prevents_placeholder_injection_from_folder() {
    let place = Place::new().await;
    std::fs::create_dir_all(place.folder.path().join("Notes")).unwrap();
    std::fs::write(
        place.folder.path().join("Notes/index.md"),
        "TOP_SECRET_NOTE_CONTENT",
    )
    .unwrap();
    let tricky = place.folder.path().join("dir-{notes}");
    std::fs::create_dir_all(&tricky).unwrap();
    let fake = serve(vec![answer("ok")]).await;

    let mut cmd = place.program(&fake, &["run", "--sandbox", "hi"]);
    cmd.current_dir(&tricky);
    let out = tokio::process::Command::from(cmd).output().await.unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body = fake.body(0);
    let instructions = body["instructions"].as_str().unwrap();
    assert!(instructions.contains("dir-{notes}"), "{instructions}");
    assert!(
        !instructions.contains("TOP_SECRET_NOTE_CONTENT"),
        "notes leaked into sandbox instructions: {instructions}"
    );
}

#[tokio::test]
async fn continue_preserves_non_helper_mode_when_parent_env_is_set() {
    let place = Place::new().await;
    let fake = serve(vec![answer("first"), answer("second")]).await;

    let first = tokio::process::Command::from(place.program(&fake, &["run", "start"]))
        .output()
        .await
        .unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );

    // Continuing a top-level task while ZOSIMA_PARENT is set must NOT turn it into a helper.
    let mut cmd = place.program(&fake, &["run", "--continue", "1", "follow up"]);
    cmd.env("ZOSIMA_PARENT", "999");
    let second = tokio::process::Command::from(cmd).output().await.unwrap();
    assert!(
        second.status.success(),
        "{}",
        String::from_utf8_lossy(&second.stderr)
    );
    let body = fake.body(1);
    let instructions = body["instructions"].as_str().unwrap();
    assert!(
        !instructions.contains("You are a helper"),
        "top-level task turned into helper: {instructions}"
    );
}

#[tokio::test]
async fn finish_requires_running_and_does_not_send_report_when_unfinished() {
    let place = Place::new().await;
    let fake = serve(vec![]).await;
    let (mut agent, task) = place.agent(&fake).await;
    let report = zosima::history::Report {
        start: "(This continues task 1)\n\n".into(),
        started: Instant::now(),
    };

    // Give the task a done user message so `finish()` would normally enqueue a Telegram report.
    place
        .sql(
            "zosima",
            "insert into messages (task_id, from_user, text, done) values (1, true, 'hi', true)",
        )
        .await
        .unwrap();

    // 1. Concurrent unread user message: finish() returns false, stays running, sends NO report.
    agent.history.set_state(&task, "running").await.unwrap();
    place
        .sql(
            "zosima",
            "insert into messages (task_id, from_user, text, done) values (1, true, 'more', false)",
        )
        .await
        .unwrap();
    assert!(
        !agent
            .history
            .finish(&task, "premature", Some(&report))
            .await
            .unwrap()
    );
    assert_eq!(
        place
            .sql("zosima", "select state from tasks where id = 1")
            .await
            .unwrap(),
        ["running"]
    );
    assert!(
        place
            .sql(
                "zosima",
                "select text from messages where task_id = 1 and not from_user"
            )
            .await
            .unwrap()
            .is_empty()
    );

    // 2. Concurrent /stop set state = 'waiting': finish() must NOT overwrite it to 'finished' or send report.
    place
        .sql(
            "zosima",
            "update messages set done = true where task_id = 1; update tasks set state = 'waiting' where id = 1",
        )
        .await
        .unwrap();
    assert!(
        !agent
            .history
            .finish(&task, "after stop", Some(&report))
            .await
            .unwrap()
    );
    assert_eq!(
        place
            .sql("zosima", "select state from tasks where id = 1")
            .await
            .unwrap(),
        ["waiting"]
    );
    assert!(
        place
            .sql(
                "zosima",
                "select text from messages where task_id = 1 and not from_user"
            )
            .await
            .unwrap()
            .is_empty()
    );

    // 3. When running with no unread messages, finish() succeeds and inserts exactly one report.
    agent.history.set_state(&task, "running").await.unwrap();
    assert!(
        agent
            .history
            .finish(&task, "final answer", Some(&report))
            .await
            .unwrap()
    );
    let sent = place
        .sql(
            "zosima",
            "select text from messages where task_id = 1 and not from_user",
        )
        .await
        .unwrap();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].contains("(This continues task 1)"));
    assert!(sent[0].contains("final answer"));
}

#[tokio::test]
async fn history_open_with_different_readers_does_not_lock_tables() {
    let place = Place::new().await;
    let database = place.database("zosima");
    place
        .sql("zosima", "create role reader_test login")
        .await
        .unwrap();
    // Initial open creates tables and grants SELECT to reader_test once.
    History::open(&database, "reader_test").await.unwrap();
    History::open(&database, "").await.unwrap();

    // While another connection holds a lock on `steps`, alternating readers must NOT run DDL.
    let hold = "begin; lock table steps; select pg_sleep(3); commit";
    let holder = place.sql("zosima", hold);
    let opens = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        for reader in ["", "reader_test", "", "reader_test"] {
            let open =
                tokio::time::timeout(Duration::from_secs(1), History::open(&database, reader))
                    .await;
            assert!(
                open.expect("History::open waited on table lock").is_ok(),
                "reader={reader:?}"
            );
        }
    };
    let (held, ()) = tokio::join!(holder, opens);
    held.unwrap();
}

#[tokio::test]
async fn stop_requested_catches_immediate_stop_on_continue() {
    let place = Place::new().await;
    let fake = serve(vec![
        answer("first done"),
        shell("1", "touch started2; sleep 60"),
    ])
    .await;
    let first = tokio::process::Command::from(place.program(&fake, &["run", "first"]))
        .output()
        .await
        .unwrap();
    assert!(first.status.success());

    let mut cont = place
        .program(&fake, &["run", "--continue", "1", "second"])
        .spawn()
        .unwrap();
    wait_for(|| place.folder.path().join("started2").exists()).await;
    // Stop immediately (well within the first second of --continue).
    let history = History::open(&place.database("zosima"), "").await.unwrap();
    history.mark(1, "waiting", Duration::ZERO).await.unwrap();

    let started = Instant::now();
    loop {
        if let Some(status) = cont.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "--continue missed immediate stop"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn crash_recovery_handles_reused_call_id_trailing_reasoning_and_undelivered_answer() {
    let place = Place::new().await;

    // 1. Reused call_id across turns: turn 1 completed, turn 2 interrupted.
    let fake = serve(vec![answer("Recovered reused call_id.")]).await;
    let (mut agent, task) = place.agent(&fake).await;
    agent.history.set_state(&task, "running").await.unwrap();
    agent
        .history
        .add(
            &task,
            vec![
                call("dup_1", "shell", json!({"command": "echo one"})),
                json!({"type": "function_call_output", "call_id": "dup_1", "output": "one"}),
                call("dup_1", "shell", json!({"command": "echo two"})),
            ],
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        agent.run(&task, None, &|_| {}).await.unwrap(),
        "Recovered reused call_id."
    );
    let body = fake.body(0).to_string();
    assert!(body.contains("Interrupted."), "{body}");

    // 2. Trailing reasoning item after assistant message still recovers without re-asking.
    let fake2 = serve(vec![]).await;
    let (mut agent2, task2) = place.agent(&fake2).await;
    agent2.history.set_state(&task2, "running").await.unwrap();
    agent2
        .history
        .add(
            &task2,
            vec![
                says("Completed answer."),
                json!({"type": "reasoning", "summary": [], "encrypted_content": "BLOB"}),
            ],
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        agent2.run(&task2, None, &|_| {}).await.unwrap(),
        "Completed answer."
    );
    assert_eq!(fake2.count(), 0);

    // 3. Crash between add(answer) and finish() with a follow-up user message already queued.
    let fake3 = serve(vec![answer("Follow-up answer.")]).await;
    let (mut agent3, task3) = place.agent(&fake3).await;
    agent3.report = Some(zosima::history::Report {
        start: String::new(),
        started: Instant::now(),
    });
    agent3.history.set_state(&task3, "running").await.unwrap();
    // Initial user message existed before the assistant step.
    place
        .sql(
            "zosima",
            &format!(
                "insert into messages (task_id, from_user, text, done, created_at)
                 values ({}, true, 'first question', true, now() - interval '10 seconds')",
                task3.id
            ),
        )
        .await
        .unwrap();
    agent3
        .history
        .add(&task3, vec![says("Undelivered first answer.")], None)
        .await
        .unwrap();
    // Follow-up user message arrived before restart.
    place
        .sql(
            "zosima",
            &format!(
                "insert into messages (task_id, from_user, text, done)
                 values ({}, true, 'second question', false)",
                task3.id
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        agent3.run(&task3, None, &|_| {}).await.unwrap(),
        "Follow-up answer."
    );
    let sent = place
        .sql(
            "zosima",
            &format!(
                "select text from messages where task_id = {} and not from_user order by id",
                task3.id
            ),
        )
        .await
        .unwrap();
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0], "Undelivered first answer.");
    assert!(sent[1].contains("Follow-up answer."), "{sent:?}");
}

#[tokio::test]
async fn context_tool_success_emits_tool_end_resets_failures_and_large_limit_no_overflow() {
    let place = Place::new().await;
    let mut responses: Vec<String> = (1..=4)
        .map(|n| {
            stream(&reply(&[call(
                &n.to_string(),
                "shell",
                json!({"command": "exit 2"}),
            )]))
        })
        .collect();
    responses.push(stream(&reply(&[call(
        "5",
        "context",
        json!({"summary": "Reset failures."}),
    )])));
    responses.push(stream(&reply(&[call(
        "6",
        "shell",
        json!({"command": "exit 2"}),
    )])));
    responses.push(answer("All good."));

    let fake = serve(responses).await;
    let (mut agent, task) = place.agent(&fake).await;
    // Extremely large limit must not overflow `limit * 85` or trigger false near-limit warnings.
    agent.max_context = ContextLimits::fixed(i64::MAX);
    let events = Mutex::new(Vec::new());
    let on = |event: Event<'_>| match event {
        Event::ToolStart { name, .. } => events.lock().unwrap().push(format!("start:{name}")),
        Event::ToolEnd { ok, .. } => events.lock().unwrap().push(format!("end:{ok}")),
        _ => {}
    };
    assert_eq!(
        agent.run(&task, Some("go"), &on).await.unwrap(),
        "All good."
    );
    // context emitted ToolEnd { ok: true }.
    let ev = events.lock().unwrap().clone();
    let ctx_pos = ev.iter().position(|e| e == "start:context").unwrap();
    assert_eq!(
        ev.get(ctx_pos + 1).map(String::as_str),
        Some("end:true"),
        "{ev:?}"
    );
    // The 5th `exit 2` (after context) did not count as 5 failures in a row, and no near-limit warning.
    let last_out = outputs(&fake.body(6));
    assert!(!last_out[0].contains("5 times in a row"), "{last_out:?}");
    assert!(!last_out[0].contains("close to your limit"), "{last_out:?}");
}

#[tokio::test]
async fn gateway_edge_cases_sse_json_error_fallback_and_fatal_codes() {
    let place = Place::new().await;

    // 1. Trailing `/` in gateway URL works for both `models()` and `ask()`.
    let fake_slash = serve(vec![answer("Slash ok.")]).await;
    let gw = zosima::gateway::Gateway::new(&format!("{}/", fake_slash.url), "key")
        .unwrap()
        .with_first_wait(Duration::from_millis(10));
    assert_eq!(gw.models().await.unwrap(), ["gpt-mini", "gpt-test"]);

    // 2. `output_item.done` only emits `reasoning`, while `response.completed.response.output` has the message.
    let reasoning_only_then_completed = stream(&[
        json!({
            "type": "response.output_item.done",
            "item": {"type": "reasoning", "summary": [], "encrypted_content": "R1"}
        }),
        json!({
            "type": "response.completed",
            "response": {
                "output": [
                    {"type": "reasoning", "summary": [], "encrypted_content": "R1"},
                    says("From completed output.")
                ],
                "usage": {"input_tokens": 10, "input_tokens_details": {"cached_tokens": 0}, "output_tokens": 5}
            }
        }),
    ]);
    let fake_fallback = serve(vec![reasoning_only_then_completed]).await;
    let (mut agent, task) = place.agent(&fake_fallback).await;
    assert_eq!(
        agent.run(&task, Some("hi"), &|_| {}).await.unwrap(),
        "From completed output."
    );

    // 3. HTTP 200 plain JSON error body fails immediately (no 6 retries).
    let http200_json_err = error(
        "200 OK",
        "",
        json!({"error": {"type": "invalid_request_error", "message": "plain json error"}}),
    );
    let fake_json = serve(vec![http200_json_err]).await;
    let (mut agent, task) = place.agent(&fake_json).await;
    let err = agent
        .run(&task, Some("hi"), &|_| {})
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("plain json error"), "{err}");
    assert_eq!(fake_json.count(), 1);

    // 4. Fatal SSE error code fails immediately (no retries).
    let fatal_sse = stream(&[json!({
        "type": "error",
        "error": {"type": "authentication_error", "message": "bad token"}
    })]);
    let fake_fatal = serve(vec![fatal_sse]).await;
    let (mut agent, task) = place.agent(&fake_fatal).await;
    let err = agent
        .run(&task, Some("hi"), &|_| {})
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("bad token"), "{err}");
    assert_eq!(fake_fatal.count(), 1);

    // 5. "exceeds the context window" triggers automatic compaction.
    let window_overflow = error(
        "400 Bad Request",
        "",
        json!({"error": {"message": "Your input exceeds the context window of this model."}}),
    );
    let fake_window = serve(vec![
        shell("1", "echo ok"),
        window_overflow,
        answer("Compacted."),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake_window).await;
    assert_eq!(
        agent.run(&task, Some("go"), &|_| {}).await.unwrap(),
        "Compacted."
    );
}

#[tokio::test]
async fn plan_parses_tomorrow_and_colon_intervals_and_guards_daily_sentinel() {
    let place = Place::new().await;
    let history = History::open(&place.database("zosima"), "").await.unwrap();

    let w1 = history
        .plan("tomorrow", "check morning", None)
        .await
        .unwrap();
    assert_eq!(w1.text, "check morning");

    let w2 = history
        .plan("1 day 02:00:00", "check interval", None)
        .await
        .unwrap();
    assert_eq!(w2.text, "check interval");

    let bare_time = history.plan("09:00", "ambiguous", None).await.unwrap_err();
    assert!(
        bare_time.to_string().contains("write the time like"),
        "{bare_time:#}"
    );

    let daily_err = history
        .plan("2 hours", "Daily look", None)
        .await
        .unwrap_err();
    assert!(
        daily_err.to_string().contains("reserved for ZOSIMA_DAILY"),
        "{daily_err:#}"
    );
}

#[tokio::test]
async fn media_payloads_are_pruned_on_shorten_and_maintenance() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();

    // 1. Task with an inline image and file; keeping the image across shorten() copies it
    // into the new context step and strips the duplicate blob from the older step.
    let task1 = history
        .new_task("media shorten", "/tmp", "test", None, false)
        .await
        .unwrap();
    let img_step = history
        .add_numbered(&task1, "function_call_output", |id| {
            json!({
                "type": "function_call_output",
                "call_id": "c1",
                "output": [
                    { "type": "input_text", "text": format!("Image /tmp/a.png\n[step {id}]") },
                    { "type": "input_image", "image_url": "data:image/png;base64,AAAA" }
                ]
            })
        })
        .await
        .unwrap();
    let _ = img_step;
    let _file_step = history
        .add_numbered(&task1, "function_call_output", |id| {
            json!({
                "type": "function_call_output",
                "call_id": "c2",
                "output": [
                    { "type": "input_text", "text": format!("File /tmp/b.mp4\n[step {id}]") },
                    { "type": "input_file", "filename": "b.mp4", "file_data": "data:video/mp4;base64,BBBB" }
                ]
            })
        })
        .await
        .unwrap();

    let (pg, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    let rows = pg
        .query(
            "select id from steps where task_id = $1 order by id",
            &[&task1.id],
        )
        .await
        .unwrap();
    let (img_id, file_id): (i64, i64) = (rows[0].get(0), rows[1].get(0));

    // Shorten keeping img_id but dropping file_id.
    let ctx1 = history.shorten(&task1, "sum1", &[img_id]).await.unwrap();
    // Active context kept the image blob!
    assert!(ctx1.to_string().contains("data:image/png;base64,AAAA"));
    // Both earlier steps were stripped in PostgreSQL.
    let old_img: serde_json::Value = pg
        .query_one("select item from steps where id = $1", &[&img_id])
        .await
        .unwrap()
        .get(0);
    assert!(!old_img.to_string().contains("base64"));
    assert!(old_img.to_string().contains("[image omitted from history]"));
    let old_file: serde_json::Value = pg
        .query_one("select item from steps where id = $1", &[&file_id])
        .await
        .unwrap()
        .get(0);
    assert!(!old_file.to_string().contains("base64"));
    assert!(
        old_file
            .to_string()
            .contains("[file omitted from history: b.mp4]")
    );

    // Second shorten without keeping anything strips the image from ctx1 as well.
    let ctx2 = history.shorten(&task1, "sum2", &[]).await.unwrap();
    assert!(!ctx2.to_string().contains("base64"));
    let remaining: i64 = pg
        .query_one(
            "select count(*) from steps where task_id = $1 and item::text like '%base64%'",
            &[&task1.id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(remaining, 0);

    // 2. Finished task with media: kept while locked or recent, pruned once unlocked & old.
    let task2 = history
        .new_task("old finished", "/tmp", "test", None, false)
        .await
        .unwrap();
    history
        .add_numbered(&task2, "function_call_output", |id| {
            json!({
                "type": "function_call_output",
                "call_id": "c3",
                "output": [
                    { "type": "input_text", "text": format!("File /tmp/c.mp3\n[step {id}]") },
                    { "type": "input_file", "filename": "c.mp3", "file_data": "data:audio/mpeg;base64,CCCC" }
                ]
            })
        })
        .await
        .unwrap();
    history.finish(&task2, "done", None).await.unwrap();
    // Make it look 10 days old, while still holding the advisory lock on `history`.
    pg.execute(
        "update tasks set updated_at = now() - interval '10 days' where id = $1",
        &[&task2.id],
    )
    .await
    .unwrap();
    let other = History::open(&db, "").await.unwrap();
    // Opening a locked task returns typed `AlreadyRunning`.
    let err = other.open_task(task2.id).await.err().unwrap();
    assert!(err.is::<zosima::history::AlreadyRunning>(), "{err:#}");
    // Locked by `history`: listed as active and must NOT be pruned.
    assert!(other.active_task_ids().await.unwrap().contains(&task2.id));
    assert_eq!(
        other
            .prune_old_media(Duration::from_secs(3 * 86_400))
            .await
            .unwrap(),
        0
    );
    // Drop `history` and wait for PostgreSQL to close its session and release the advisory lock.
    drop(history);
    for _ in 0..50 {
        if !other.active_task_ids().await.unwrap().contains(&task2.id) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!other.active_task_ids().await.unwrap().contains(&task2.id));
    // Finished, unlocked, and 10 days old -> pruned!
    assert_eq!(
        other
            .prune_old_media(Duration::from_secs(3 * 86_400))
            .await
            .unwrap(),
        1
    );
    // Re-running is idempotent.
    assert_eq!(
        other
            .prune_old_media(Duration::from_secs(3 * 86_400))
            .await
            .unwrap(),
        0
    );
    let pruned_item: serde_json::Value = pg
        .query_one(
            "select item from steps where task_id = $1 order by id desc limit 1",
            &[&task2.id],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        pruned_item
            .to_string()
            .contains("[file omitted from history: c.mp3]")
    );
}

#[tokio::test]
async fn repeated_shorten_preserves_kept_media_and_cleans_killed_cli_tasks() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();

    let task = history
        .new_task("repeat keep", "/tmp", "test", None, false)
        .await
        .unwrap();
    history
        .add_numbered(&task, "function_call_output", |id| {
            json!({
                "type": "function_call_output",
                "call_id": "c1",
                "output": [
                    { "type": "input_text", "text": format!("Image /tmp/keep.png\n[step {id}]") },
                    { "type": "input_image", "image_url": "data:image/png;base64,KEEPME" }
                ]
            })
        })
        .await
        .unwrap();

    let (pg, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    let img_id: i64 = pg
        .query_one(
            "select id from steps where task_id = $1 order by id limit 1",
            &[&task.id],
        )
        .await
        .unwrap()
        .get(0);

    // First shorten keeps img_id (original step is pruned, ctx1 gets the image).
    let ctx1 = history.shorten(&task, "sum1", &[img_id]).await.unwrap();
    assert!(ctx1.to_string().contains("data:image/png;base64,KEEPME"));

    // Second shorten ALSO keeps img_id: must carry the image forward from ctx1!
    let ctx2 = history.shorten(&task, "sum2", &[img_id]).await.unwrap();
    assert!(
        ctx2.to_string().contains("data:image/png;base64,KEEPME"),
        "repeated shorten lost kept media: {ctx2}"
    );
    assert!(
        !ctx2.to_string().contains("[image omitted from history]"),
        "repeated shorten copied pruned placeholder: {ctx2}"
    );
    // Only ctx2 still holds the base64 payload; earlier steps (img_id and ctx1) were pruned.
    let blob_steps: i64 = pg
        .query_one(
            "select count(*) from steps where task_id = $1 and item::text like '%KEEPME%'",
            &[&task.id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(blob_steps, 1);

    // Third shorten drops img_id -> ctx2 is pruned too.
    let ctx3 = history.shorten(&task, "sum3", &[]).await.unwrap();
    assert!(!ctx3.to_string().contains("KEEPME"));
    let blob_steps: i64 = pg
        .query_one(
            "select count(*) from steps where task_id = $1 and item::text like '%KEEPME%'",
            &[&task.id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(blob_steps, 0);

    // Killed CLI task (state = running, unlocked, no from_user messages) vs
    // interrupted Telegram task (state = running, unlocked, has from_user message).
    let cli_task = history
        .new_task("killed cli", "/tmp", "test", None, false)
        .await
        .unwrap();
    history.set_state(&cli_task, "running").await.unwrap();
    history
        .add_numbered(&cli_task, "function_call_output", |id| {
            json!({
                "type": "function_call_output",
                "call_id": "c_cli",
                "output": [
                    { "type": "input_text", "text": format!("File /tmp/cli.pdf\n[step {id}]") },
                    { "type": "input_file", "filename": "cli.pdf", "file_data": "data:application/pdf;base64,CLIBLOB" }
                ]
            })
        })
        .await
        .unwrap();

    let tg_task = history
        .new_task("interrupted tg", "/tmp", "test", None, false)
        .await
        .unwrap();
    history.set_state(&tg_task, "running").await.unwrap();
    pg.execute(
        "insert into messages (task_id, from_user, text, done) values ($1, true, 'hi', true)",
        &[&tg_task.id],
    )
    .await
    .unwrap();
    history
        .add_numbered(&tg_task, "function_call_output", |id| {
            json!({
                "type": "function_call_output",
                "call_id": "c_tg",
                "output": [
                    { "type": "input_text", "text": format!("File /tmp/tg.pdf\n[step {id}]") },
                    { "type": "input_file", "filename": "tg.pdf", "file_data": "data:application/pdf;base64,TGBLOB" }
                ]
            })
        })
        .await
        .unwrap();

    pg.execute(
        "update tasks set updated_at = now() - interval '10 days' where id = any($1)",
        &[&vec![cli_task.id, tg_task.id]],
    )
    .await
    .unwrap();

    drop(history);
    let other = History::open(&db, "").await.unwrap();
    for _ in 0..50 {
        if !other
            .active_task_ids()
            .await
            .unwrap()
            .contains(&cli_task.id)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let active = other.active_task_ids().await.unwrap();
    assert!(
        !active.contains(&cli_task.id),
        "killed CLI task stayed active: {active:?}"
    );
    assert!(
        active.contains(&tg_task.id),
        "interrupted Telegram task missing: {active:?}"
    );

    assert_eq!(
        other
            .prune_old_media(Duration::from_secs(3 * 86_400))
            .await
            .unwrap(),
        1
    );
    let cli_has_blob: bool = pg
        .query_one(
            "select item::text like '%CLIBLOB%' from steps where task_id = $1",
            &[&cli_task.id],
        )
        .await
        .unwrap()
        .get(0);
    let tg_has_blob: bool = pg
        .query_one(
            "select item::text like '%TGBLOB%' from steps where task_id = $1",
            &[&tg_task.id],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!cli_has_blob);
    assert!(tg_has_blob);
}

#[tokio::test]
async fn unsent_reply_note_is_persisted_in_steps() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let (pg, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    let task_id_slot = std::sync::Arc::new(Mutex::new(0i64));
    let slot_for_fake = task_id_slot.clone();
    let db_for_fake = db.clone();
    let calls = std::sync::Arc::new(Mutex::new(0u32));
    let calls_for_fake = calls.clone();
    // Insert a concurrent unread message while the model is generating turn 1 so
    // `finish()` returns false and persists the unsent-reply note into `steps`.
    let fake_concurrent = think(move |_| {
        let mut n = calls_for_fake.lock().unwrap();
        *n += 1;
        if *n == 1 {
            let tid = *slot_for_fake.lock().unwrap();
            let status = std::process::Command::new("psql")
                .args([
                    &db_for_fake,
                    "-c",
                    &format!(
                        "insert into messages (task_id, from_user, text) \
                         values ({tid}, true, 'concurrent follow-up')"
                    ),
                ])
                .status()
                .unwrap();
            assert!(status.success());
            answer("Suppressed draft.")
        } else {
            answer("Combined final.")
        }
    })
    .await;

    let (mut agent, task) = place.agent(&fake_concurrent).await;
    *task_id_slot.lock().unwrap() = task.id;
    agent.report = Some(zosima::history::Report {
        start: String::new(),
        started: Instant::now(),
    });
    pg.execute(
        "insert into messages (task_id, from_user, text, done) values ($1, true, 'initial', true)",
        &[&task.id],
    )
    .await
    .unwrap();

    assert_eq!(
        agent.run(&task, Some("initial"), &|_| {}).await.unwrap(),
        "Combined final."
    );
    // The unsent-reply note was persisted into `steps` so it would survive a crash/restart.
    let note_count: i64 = pg
        .query_one(
            "select count(*) from steps where task_id = $1 and text like '%previous reply was not sent%'",
            &[&task.id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(note_count, 1);
    // And the model received both the note and the concurrent follow-up in turn 2.
    let turn2 = fake_concurrent.body(1).to_string();
    assert!(turn2.contains("previous reply was not sent"), "{turn2}");
    assert!(turn2.contains("concurrent follow-up"), "{turn2}");
}

#[tokio::test]
async fn multi_model_fallback_compat_flattens_foreign_tools_and_media() {
    let place = Place::new().await;
    std::fs::write(place.folder.path().join("clip.ogg"), "OggS1234").unwrap();
    std::fs::write(
        place.folder.path().join("pic.png"),
        b"\x89PNG\r\n\x1a\n1234567",
    )
    .unwrap();
    let reasoning_a =
        json!({"type": "reasoning", "id": "ra", "summary": [], "encrypted_content": "BLOB-A"});
    let bad_req = error(
        "400 Bad Request",
        "",
        json!({"error": {"type": "invalid_request_error", "message": "unsupported item"}}),
    );
    let fake = serve(vec![
        // model-a reads an audio file and an image.
        stream(&reply(&[
            reasoning_a,
            call("1", "read", json!({"path": "clip.ogg"})),
            call("2", "read", json!({"path": "pic.png"})),
        ])),
        // model-a hits usage limit -> switches to model-b.
        error(
            "429 Too Many Requests",
            "",
            json!({"error": {"type": "usage_limit_reached", "resets_in_seconds": 3600}}),
        ),
        // model-b rejects level 0 (foreign tool calls) -> retries at level 1 (keeps media).
        bad_req.clone(),
        // model-b rejects level 1 (input_file unsupported) -> retries at level 2 (keeps image).
        bad_req.clone(),
        // model-b rejects level 2 (text-only model rejecting input_image) -> level 3.
        bad_req.clone(),
        // model-b runs a tool; level 3 stays remembered and keeps model-b's OWN tool call!
        shell("3", "echo ok"),
        // If model-b STILL rejects its own tool call on the next turn, level 4 flattens all calls.
        bad_req,
        answer("compat-done"),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    assert!(
        agent
            .history
            .change_models(&task, "gpt-test", "model-a,model-b")
            .await
            .unwrap()
    );
    let notes = Mutex::new(Vec::new());
    assert_eq!(
        agent
            .run(&task, Some("check media"), &|event| {
                if let zosima::Event::Note(text) = event {
                    notes.lock().unwrap().push(text.to_string());
                }
            })
            .await
            .unwrap(),
        "compat-done"
    );
    assert_eq!(fake.count(), 8);

    let notes = notes.into_inner().unwrap();
    assert!(
        notes.iter().any(|n| n.contains("foreign tool history"))
            && notes.iter().any(|n| n.contains("file attachments omitted"))
            && notes
                .iter()
                .any(|n| n.contains("image and file attachments"))
            && notes.iter().any(|n| n.contains("tool history flattened")),
        "{notes:?}"
    );

    // Request 2 (model-b level 0) had foreign function_call + input_file + input_image.
    let req2 = fake.body(2).to_string();
    assert!(!req2.contains("BLOB-A"), "{req2}");
    assert!(
        req2.contains("function_call") && req2.contains("input_file"),
        "{req2}"
    );

    // Request 3 (model-b level 1) flattened foreign calls while preserving both input_file and input_image.
    let req3 = fake.body(3).to_string();
    assert!(!req3.contains("function_call"), "{req3}");
    assert!(req3.contains("[tool call: read"), "{req3}");
    assert!(
        req3.contains("input_file") && req3.contains("input_image"),
        "{req3}"
    );

    // Request 4 (model-b level 2) replaced input_file while keeping input_image.
    let req4 = fake.body(4).to_string();
    assert!(!req4.contains("input_file"), "{req4}");
    assert!(
        req4.contains("[file omitted: not accepted by this model: clip.ogg]"),
        "{req4}"
    );
    assert!(req4.contains("input_image"), "{req4}");

    // Request 5 (model-b level 3) also replaced input_image with honest placeholder.
    let req5 = fake.body(5).to_string();
    assert!(!req5.contains("input_image"), "{req5}");
    assert!(
        req5.contains("[image omitted: not accepted by this model]"),
        "{req5}"
    );

    // Request 6 remembered level 3: strips media, but PRESERVES model-b's own function_call!
    let req6 = fake.body(6).to_string();
    assert!(
        !req6.contains("input_image") && !req6.contains("input_file"),
        "{req6}"
    );
    assert!(
        req6.contains("function_call") && req6.contains("echo ok"),
        "{req6}"
    );

    // Request 7 escalated to level 4: flattened model-b's own tool call too.
    let req7 = fake.body(7).to_string();
    assert!(!req7.contains("function_call"), "{req7}");
    assert!(req7.contains("[tool call: shell"), "{req7}");
}

#[tokio::test]
async fn gateway_hardening_blank_reply_sse_error_refusal_and_backoffs() {
    let place = Place::new().await;

    // 1. Blank assistant message is rejected as empty and retried; refusal text is rendered.
    let blank_msg = json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "   "}]});
    let refusal_msg = json!({"type": "message", "role": "assistant", "content": [{"type": "refusal", "refusal": "Cannot comply."}]});
    let fake = serve(vec![
        stream(&reply(&[blank_msg])),
        stream(&reply(&[refusal_msg])),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    assert_eq!(
        agent.run(&task, Some("ask"), &|_| {}).await.unwrap(),
        "Cannot comply."
    );
    assert_eq!(fake.count(), 2);

    // 2. SSE `data: {"error": {...}}` without top-level `type` fails immediately on fatal error.
    let sse_error = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
                     data: {\"error\":{\"type\":\"authentication_error\",\"message\":\"bad key\"}}\n\n"
        .to_string();
    let fake_err = serve(vec![sse_error]).await;
    let (mut agent2, task2) = place.agent(&fake_err).await;
    let err = agent2
        .run(&task2, Some("ask"), &|_| {})
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("bad key"), "{err}");
    assert_eq!(fake_err.count(), 1);

    // 3. Retry-After: 0 is floored by exponential backoff, and consecutive expired Limit waits grow.
    let retry_zero = error(
        "429 Too Many Requests",
        "Retry-After: 0\r\n",
        json!({"error": {"message": "slow"}}),
    );
    let expired_limit = error(
        "429 Too Many Requests",
        "",
        json!({"error": {"type": "usage_limit_reached", "resets_at": 1}}),
    );
    let fake_waits = serve(vec![
        retry_zero.clone(),
        retry_zero,
        expired_limit.clone(),
        expired_limit,
        answer("finally"),
    ])
    .await;
    let (mut agent3, task3) = place.agent(&fake_waits).await;
    agent3.gateway = agent3.gateway.with_first_wait(Duration::from_millis(20));
    let waits = Mutex::new(Vec::new());
    let answer = agent3
        .run(&task3, Some("go"), &|event| {
            if let zosima::Event::Retry { wait, .. } = event {
                waits.lock().unwrap().push(wait);
            }
        })
        .await
        .unwrap();
    assert_eq!(answer, "finally");
    let waits = waits.into_inner().unwrap();
    assert_eq!(waits.len(), 4, "{waits:?}");
    assert!(waits[0] >= Duration::from_millis(20), "{waits:?}");
    assert!(waits[1] >= Duration::from_millis(40), "{waits:?}");
    assert!(waits[2] >= Duration::from_secs(1), "{waits:?}");
    // With first_wait=20ms, limit wait floor is 40ms vs resets_at+1s (1s); check both succeeded.
    assert!(waits[3] >= Duration::from_secs(1), "{waits:?}");
}

#[tokio::test]
async fn agent_reconnects_after_postgres_disconnect_mid_task() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let task_id_slot = std::sync::Arc::new(Mutex::new(0i64));
    let slot_for_fake = task_id_slot.clone();
    let db_for_fake = db.clone();
    let calls = std::sync::Arc::new(Mutex::new(0u32));
    let calls_for_fake = calls.clone();
    // Terminate the agent's PostgreSQL backend during the model call so the connection
    // drops while waiting for the reply; Agent::run must reconnect and save the reply.
    let fake = think(move |_| {
        let mut n = calls_for_fake.lock().unwrap();
        *n += 1;
        if *n == 1 {
            let tid = *slot_for_fake.lock().unwrap();
            let status = std::process::Command::new("psql")
                .args([
                    &db_for_fake,
                    "-c",
                    &format!(
                        "select pg_terminate_backend(pid) from pg_locks \
                         where locktype = 'advisory' and objid = {tid}"
                    ),
                ])
                .status()
                .unwrap();
            assert!(status.success());
            shell("1", "echo RECONNECTED-OK")
        } else {
            answer("Survived PG blip.")
        }
    })
    .await;

    let (mut agent, task) = place.agent(&fake).await;
    *task_id_slot.lock().unwrap() = task.id;
    assert_eq!(
        agent.run(&task, Some("start"), &|_| {}).await.unwrap(),
        "Survived PG blip."
    );
    assert!(outputs(&fake.body(1))[0].contains("RECONNECTED-OK"));

    // Safety check: if another session takes the advisory lock while disconnected,
    // reconnect refuses to continue without the lock (`AlreadyRunning`).
    let mut history = History::open(&db, "").await.unwrap();
    let task2 = history
        .new_task("lock-test", "/", "gpt-test", None, false)
        .await
        .unwrap();
    let status = std::process::Command::new("psql")
        .args([
            &db,
            "-c",
            &format!(
                "select pg_terminate_backend(pid) from pg_locks \
                 where locktype = 'advisory' and objid = {}",
                task2.id
            ),
        ])
        .status()
        .unwrap();
    assert!(status.success());
    // Wait briefly for client to observe closed socket, then grab lock from another client.
    for _ in 0..50 {
        if history.is_closed() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(history.is_closed());
    let rival = History::open(&db, "").await.unwrap();
    let _rival_task = rival.open_task(task2.id).await.unwrap();
    let err = history.ensure_connected(Some(task2.id)).await.unwrap_err();
    assert!(
        err.is::<zosima::history::AlreadyRunning>(),
        "expected AlreadyRunning, got {err:#}"
    );
}

#[tokio::test]
async fn sandbox_rejects_protected_ancestors_send_validates_dash_and_nohup_ignores_sighup() {
    let place = Place::new().await;
    let fake = serve(vec![answer("ok")]).await;

    // Ancestors of protected home dirs (~/.config, ~/.local, ~/.local/state) are rejected.
    for rel in [".config", ".local", ".local/state"] {
        let dir = place.folder.path().join(rel);
        std::fs::create_dir_all(&dir).unwrap();
        let mut cmd = place.program(&fake, &["run", "--sandbox", "test"]);
        cmd.current_dir(&dir);
        let out = tokio::process::Command::from(cmd).output().await.unwrap();
        assert!(!out.status.success(), "sandbox allowed {}", dir.display());
    }

    // `zosima send - --file f` and `zosima send - extra` are rejected cleanly.
    let f = place.folder.path().join("attach.txt");
    std::fs::write(&f, "hi").unwrap();
    for args in [
        vec!["send", "-", "--file", f.to_str().unwrap()],
        vec!["send", "-", "extra"],
    ] {
        let out = tokio::process::Command::from(place.program(&fake, &args))
            .output()
            .await
            .unwrap();
        assert!(!out.status.success(), "accepted {args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("put options like --file before '-'"),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // `zosima run` started with SIGHUP ignored (`trap '' HUP`) survives SIGHUP.
    let flag = place.folder.path().join("started");
    let fake_hup = serve(vec![
        shell(
            "1",
            &format!("touch {}; sleep 1; echo survived", flag.display()),
        ),
        answer("hup-ok"),
    ])
    .await;
    let mut cmd = tokio::process::Command::new("bash");
    cmd.args([
        "-c",
        &format!(
            "trap '' HUP; exec {} run hup-test",
            env!("CARGO_BIN_EXE_zosima")
        ),
    ]);
    cmd.current_dir(place.folder.path())
        .env("HOME", place.folder.path())
        .env("ZOSIMA_GATEWAY", &fake_hup.url)
        .env("ZOSIMA_DATABASE", place.database("zosima"))
        .env("ZOSIMA_MODEL", "gpt-test")
        .env("ZOSIMA_DAILY", "no")
        .env_remove("ZOSIMA_CONTEXT")
        .env_remove("ZOSIMA_PARENT")
        .env_remove("XDG_RUNTIME_DIR")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let child = cmd.spawn().unwrap();
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    eprintln!("STEP1 waiting flag");
    wait_for(|| flag.exists()).await;
    eprintln!("STEP2 got flag");
    rustix::process::kill_process(pid, rustix::process::Signal::HUP).unwrap();
    let out = child.wait_with_output().await.unwrap();
    assert!(
        out.status.success(),
        "stopped on ignored SIGHUP: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "hup-ok\n");
}

#[tokio::test]
async fn plan_rejects_infinity_and_history_handles_continue_telegram_waiting_and_start_ready() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();

    // 1. `plan` rejects non-finite timestamps ("infinity", "+inf"), and `planned` survives
    // a manually injected non-finite due_at via coalesce(to_char(...), due_at::text).
    for bad in ["infinity", "+infinity", "-infinity", "inf"] {
        assert!(
            history.plan(bad, "never", None).await.is_err(),
            "plan accepted {bad}"
        );
    }
    place
        .sql(
            "zosima",
            "insert into messages (from_user, text, due_at) values (true, 'legacy-inf', 'infinity')",
        )
        .await
        .unwrap();
    let wakes = history.planned().await.unwrap();
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].time, "infinity");
    place
        .sql("zosima", "delete from messages where text = 'legacy-inf'")
        .await
        .unwrap();

    // 2. Helper advisory lock is re-acquired across reconnect_once.
    let mut helper = History::open(&db, "").await.unwrap();
    helper.take_helper_place(42).await.unwrap();
    let status = std::process::Command::new("psql")
        .args([
            &db,
            "-c",
            "select pg_terminate_backend(pid) from pg_locks \
             where locktype = 'advisory' and classid = 42",
        ])
        .status()
        .unwrap();
    assert!(status.success());
    for _ in 0..50 {
        if helper.is_closed() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(helper.is_closed());
    helper.ensure_connected(None).await.unwrap();
    // Two more helpers fill the remaining 2 slots; a 4th must fail because `helper` re-acquired its slot.
    let mut h2 = History::open(&db, "").await.unwrap();
    let mut h3 = History::open(&db, "").await.unwrap();
    let mut h4 = History::open(&db, "").await.unwrap();
    h2.take_helper_place(42).await.unwrap();
    h3.take_helper_place(42).await.unwrap();
    assert!(
        h4.take_helper_place(42).await.is_err(),
        "helper slot was not re-acquired on reconnect"
    );
    drop((helper, h2, h3, h4));

    // 3. `finish` with `report: None` queues a Telegram reply when `take_messages` consumed
    // a Telegram message, and stays silent when no Telegram message was consumed.
    let task = history
        .new_task("cli-continue", "/", "gpt-test", None, false)
        .await
        .unwrap();
    history.set_state(&task, "running").await.unwrap();
    // Plain CLI run (no Telegram message): no outgoing row.
    assert!(history.finish(&task, "cli only", None).await.unwrap());
    assert!(
        place
            .sql(
                "zosima",
                &format!(
                    "select text from messages where task_id = {} and not from_user",
                    task.id
                ),
            )
            .await
            .unwrap()
            .is_empty()
    );
    // Telegram message arrives while CLI continues the task: outgoing row IS queued.
    place
        .sql(
            "zosima",
            &format!(
                "insert into messages (task_id, from_user, text, telegram_id) \
                 values ({}, true, 'hello from tg', 12345)",
                task.id
            ),
        )
        .await
        .unwrap();
    history.set_state(&task, "running").await.unwrap();
    let taken = history.take_messages(&task).await.unwrap();
    assert_eq!(taken.len(), 1);
    assert!(history.took_message());
    assert!(
        history
            .finish(&task, "answered cli+tg", None)
            .await
            .unwrap()
    );
    assert!(!history.took_message());
    let outgoing = place
        .sql(
            "zosima",
            &format!(
                "select text from messages where task_id = {} and not from_user",
                task.id
            ),
        )
        .await
        .unwrap();
    assert_eq!(outgoing.len(), 1);
    assert!(outgoing[0].contains("answered cli+tg"), "{outgoing:?}");

    // 4. `waiting` returns the DB updated_at age, and `start_ready` refuses stopped tasks.
    let t2 = history
        .new_task("race-test", "/", "gpt-test", None, false)
        .await
        .unwrap();
    place
        .sql(
            "zosima",
            &format!(
                "insert into messages (task_id, from_user, text) values ({}, true, 'go')",
                t2.id
            ),
        )
        .await
        .unwrap();
    // Unlock t2 by dropping `history`, then open a separate check handle.
    let t2_id = t2.id;
    drop(history);
    let check = History::open(&db, "").await.unwrap();
    // Ready while finished with unread message, or stopped after updated_at.
    check
        .mark_stopped(t2_id, Duration::from_secs(0))
        .await
        .unwrap();
    assert!(
        !check.start_ready(t2_id).await.unwrap(),
        "start_ready must not overwrite a stopped task"
    );
    place
        .sql(
            "zosima",
            &format!(
                "update tasks set state = 'waiting', updated_at = now() - interval '3 seconds' \
                 where id = {t2_id}"
            ),
        )
        .await
        .unwrap();
    let waited = check.waiting(&[t2_id]).await.unwrap();
    assert_eq!(waited.len(), 1);
    assert_eq!(waited[0].0, t2_id);
    assert!(
        waited[0].1 >= Duration::from_secs(2),
        "expected >= 2s age, got {:?}",
        waited[0].1
    );
}

#[tokio::test]
async fn already_running_on_cli_reconnect_does_not_kill_new_owner() {
    use tokio::io::AsyncWriteExt;
    let place = Place::new().await;
    let db = place.database("zosima");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let in_model = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let in_model_srv = in_model.clone();
    let release_srv = release.clone();
    let db_srv = db.clone();
    tokio::spawn(async move {
        let mut post_count = 0u32;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let (head, _) = receive(&mut socket).await;
            if head.starts_with("GET") {
                let names = error("200 OK", "", json!({ "data": [{"id": "gpt-test"}] }));
                let _ = socket.write_all(names.as_bytes()).await;
                let _ = socket.shutdown().await;
                continue;
            }
            post_count += 1;
            let response = if post_count == 1 {
                answer("initial")
            } else {
                let db_kill = db_srv.clone();
                tokio::task::spawn_blocking(move || {
                    let status = std::process::Command::new("psql")
                        .args([
                            &db_kill,
                            "-c",
                            "select pg_terminate_backend(pid) from pg_locks \
                             where locktype = 'advisory' and objid = 1",
                        ])
                        .status()
                        .unwrap();
                    assert!(status.success());
                })
                .await
                .unwrap();
                in_model_srv.notify_one();
                release_srv.notified().await;
                answer("stale reply")
            };
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });
    let fake = Fake {
        url,
        requests: Default::default(),
    };

    let first = tokio::process::Command::from(place.program(&fake, &["run", "hello"]))
        .output()
        .await
        .unwrap();
    assert!(first.status.success());

    let mut cont = place
        .program(&fake, &["run", "--continue", "1", "follow up"])
        .spawn()
        .unwrap();
    in_model.notified().await;

    // Rival process takes ownership of task 1 and sets it running.
    let rival = History::open(&db, "").await.unwrap();
    let rival_task = rival.open_task(1).await.unwrap();
    rival.set_state(&rival_task, "running").await.unwrap();

    // Release the stale CLI run; it must fail with AlreadyRunning WITHOUT marking task 1 waiting.
    release.notify_one();
    let status = tokio::task::spawn_blocking(move || cont.wait().unwrap())
        .await
        .unwrap();
    assert!(!status.success());
    assert!(
        rival.is_running(&rival_task).await.unwrap(),
        "stale CLI run overwrote new owner's running state"
    );
}

#[tokio::test]
async fn failing_cli_run_after_pg_disconnect_does_not_kill_new_owner() {
    use tokio::io::AsyncWriteExt;
    let place = Place::new().await;
    let db = place.database("zosima");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let in_model = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let in_model_srv = in_model.clone();
    let release_srv = release.clone();
    let db_srv = db.clone();
    tokio::spawn(async move {
        let mut post_count = 0u32;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let (head, _) = receive(&mut socket).await;
            if head.starts_with("GET") {
                let names = error("200 OK", "", json!({ "data": [{"id": "gpt-test"}] }));
                let _ = socket.write_all(names.as_bytes()).await;
                let _ = socket.shutdown().await;
                continue;
            }
            post_count += 1;
            let response = if post_count == 1 {
                answer("initial")
            } else {
                let db_kill = db_srv.clone();
                tokio::task::spawn_blocking(move || {
                    let status = std::process::Command::new("psql")
                        .args([
                            &db_kill,
                            "-c",
                            "select pg_terminate_backend(pid) from pg_locks \
                             where locktype = 'advisory' and objid = 1",
                        ])
                        .status()
                        .unwrap();
                    assert!(status.success());
                })
                .await
                .unwrap();
                in_model_srv.notify_one();
                release_srv.notified().await;
                // Fatal model error so Agent::run returns Err without calling ensure_connected.
                error(
                    "401 Unauthorized",
                    "",
                    json!({"error": {"type": "authentication_error", "message": "bad key"}}),
                )
            };
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });
    let fake = Fake {
        url,
        requests: Default::default(),
    };

    let first = tokio::process::Command::from(place.program(&fake, &["run", "hello"]))
        .output()
        .await
        .unwrap();
    assert!(first.status.success());

    let mut cont = place
        .program(&fake, &["run", "--continue", "1", "follow up"])
        .spawn()
        .unwrap();
    in_model.notified().await;

    // Rival process takes ownership of task 1 and sets it running.
    let rival = History::open(&db, "").await.unwrap();
    let rival_task = rival.open_task(1).await.unwrap();
    rival.set_state(&rival_task, "running").await.unwrap();

    // Release the failing model response; the CLI must see AlreadyRunning on reconnect
    // and leave the rival's running state intact.
    release.notify_one();
    let status = tokio::task::spawn_blocking(move || cont.wait().unwrap())
        .await
        .unwrap();
    assert!(!status.success());
    assert!(
        rival.is_running(&rival_task).await.unwrap(),
        "failing CLI run overwrote new owner's running state"
    );
}

#[tokio::test]
async fn cli_failure_notifies_telegram_when_telegram_message_involved() {
    let place = Place::new().await;
    let fake = serve(vec![
        answer("first"),
        error(
            "401 Unauthorized",
            "",
            json!({"error": {"type": "authentication_error", "message": "boom"}}),
        ),
    ])
    .await;

    let first = tokio::process::Command::from(place.program(&fake, &["run", "start"]))
        .output()
        .await
        .unwrap();
    assert!(first.status.success());

    // Queue an unread Telegram message for task 1, then run `zosima run --continue 1` which fails.
    place
        .sql(
            "zosima",
            "insert into messages (task_id, from_user, text, telegram_id, done) \
             values (1, true, 'from telegram', 55, false)",
        )
        .await
        .unwrap();
    let second = tokio::process::Command::from(place.program(&fake, &["run", "--continue", "1"]))
        .output()
        .await
        .unwrap();
    assert!(!second.status.success());

    let notices = place
        .sql(
            "zosima",
            "select text from messages where task_id = 1 and not from_user and not done",
        )
        .await
        .unwrap();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(
        notices[0].contains("Task 1 stopped because of a problem"),
        "{notices:?}"
    );
    assert!(notices[0].contains("boom"), "{notices:?}");
}

#[tokio::test]
async fn stop_during_slow_cli_startup_is_not_overwritten() {
    use tokio::io::AsyncWriteExt;
    let place = Place::new().await;
    let db = place.database("zosima");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let in_models = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let in_models_srv = in_models.clone();
    let release_srv = release.clone();
    let post_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let post_seen_srv = post_seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let (head, _) = receive(&mut socket).await;
            if head.starts_with("GET") {
                in_models_srv.notify_one();
                release_srv.notified().await;
                let names = error("200 OK", "", json!({ "data": [{"id": "gpt-test"}] }));
                let _ = socket.write_all(names.as_bytes()).await;
            } else {
                post_seen_srv.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = socket.write_all(answer("should not run").as_bytes()).await;
            }
            let _ = socket.shutdown().await;
        }
    });
    let fake = Fake {
        url,
        requests: Default::default(),
    };

    let mut child = place.program(&fake, &["run", "hello"]).spawn().unwrap();
    in_models.notified().await;

    // `/stop 1` arrives while CLI is waiting on `/v1/models`.
    let stopper = History::open(&db, "").await.unwrap();
    stopper.mark_stopped(1, Duration::ZERO).await.unwrap();
    release.notify_one();

    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    assert!(!status.success(), "CLI ignored /stop during startup");
    assert!(
        !post_seen.load(std::sync::atomic::Ordering::SeqCst),
        "CLI called the model despite /stop during startup"
    );
    assert_eq!(
        place
            .sql("zosima", "select state from tasks where id = 1")
            .await
            .unwrap(),
        ["waiting"]
    );
}

#[tokio::test]
async fn terminal_continue_on_telegram_task_does_not_mark_answer_undelivered() {
    let place = Place::new().await;
    let fake = serve(vec![answer("terminal answer")]).await;
    let (mut agent, task) = place.agent(&fake).await;

    // Task 1 originated from Telegram.
    place
        .sql(
            "zosima",
            "insert into messages (task_id, from_user, text, telegram_id, done) \
             values (1, true, 'from tg', 10, true)",
        )
        .await
        .unwrap();
    assert_eq!(
        agent.run(&task, Some("from cli"), &|_| {}).await.unwrap(),
        "terminal answer"
    );
    // Must not queue an unsent Telegram message, AND must not report an undelivered answer.
    assert!(
        place
            .sql(
                "zosima",
                "select id from messages where task_id = 1 and not from_user and not done"
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !agent.history.has_undelivered_answer(&task).await.unwrap(),
        "terminal answer was mistaken for an undelivered Telegram answer"
    );
}

#[tokio::test]
async fn run_and_wake_support_stdin_dash_and_literal_separator() {
    use tokio::io::AsyncWriteExt;
    let place = Place::new().await;
    let fake = serve(vec![answer("one"), answer("two"), answer("three")]).await;

    // 1. `zosima run -` reads task from stdin verbatim (backticks / $(...) untouched).
    let mut cmd = tokio::process::Command::from(place.program(&fake, &["run", "-"]));
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"check `uname` and $(id)\n")
        .await
        .unwrap();
    let out = child.wait_with_output().await.unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "one\n");

    // 2. `zosima run --continue 1 -` reads follow-up from stdin.
    let mut cmd =
        tokio::process::Command::from(place.program(&fake, &["run", "--continue", "1", "-"]));
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"follow up from stdin")
        .await
        .unwrap();
    let out = child.wait_with_output().await.unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "two\n");

    // 3. `zosima run -- -` treats `-` as literal task text.
    let out = tokio::process::Command::from(place.program(&fake, &["run", "--", "-"]))
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "three\n");

    // 4. `zosima run - extra` and empty stdin with `--continue 1 -` fail cleanly.
    let out = tokio::process::Command::from(place.program(&fake, &["run", "-", "extra"]))
        .output()
        .await
        .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("put options before '-'"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let mut cmd =
        tokio::process::Command::from(place.program(&fake, &["run", "--continue", "1", "-"]));
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let out = cmd.output().await.unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("standard input is empty"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Verify captured user inputs from the model requests.
    let reqs = fake.requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3);
    assert!(zosima::gateway::item_text(&reqs[0].1["input"][0]).contains("check `uname` and $(id)"));
    assert!(zosima::gateway::item_text(&reqs[1].1["input"][2]).contains("follow up from stdin"));
    assert!(zosima::gateway::item_text(&reqs[2].1["input"][0]).starts_with('-'));

    // 5. `zosima wake "2 hours" -` reads wake text from stdin.
    let mut cmd = tokio::process::Command::from(place.program(&fake, &["wake", "2 hours", "-"]));
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"run `check` later\n")
        .await
        .unwrap();
    let out = child.wait_with_output().await.unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 6. `zosima wake "2 hours" -- -` plans literal "-".
    let out = tokio::process::Command::from(place.program(&fake, &["wake", "3 hours", "--", "-"]))
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 7. `zosima wake "2 hours" - extra` fails cleanly.
    let out =
        tokio::process::Command::from(place.program(&fake, &["wake", "2 hours", "-", "extra"]))
            .output()
            .await
            .unwrap();
    assert!(!out.status.success());

    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let wakes = history.planned().await.unwrap();
    assert_eq!(wakes.len(), 2);
    assert_eq!(wakes[0].text, "run `check` later");
    assert_eq!(wakes[1].text, "-");
}

#[tokio::test]
async fn overview_and_tasks_cli_show_running_context_and_last_tool_call() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task("fix backup", "/", "gpt-test", None, false)
        .await
        .unwrap();
    let usage = zosima::gateway::Usage {
        input: 120_000,
        cached: 50_000,
        output: 20_000,
    };
    history
        .add(
            &task,
            vec![json!({
                "type": "function_call",
                "call_id": "c1",
                "name": "shell",
                "arguments": "{\"command\":\"cargo test\"}"
            })],
            Some(("gpt-test", &usage)),
        )
        .await
        .unwrap();

    let overview = history.overview(&|_, _| None).await.unwrap();
    assert!(
        overview.contains("1 (running): fix backup · 140k · shell {\"command\":\"cargo test\"}, "),
        "{overview}"
    );

    let fake = serve(vec![]).await;
    let out = tokio::process::Command::from(place.program(&fake, &["tasks"]))
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("1 (running): fix backup · 140k · shell {\"command\":\"cargo test\"}, "),
        "{stdout}"
    );
    assert!(stdout.contains("Tokens today:"), "{stdout}");

    let help = tokio::process::Command::from(place.program(&fake, &["tasks", "--help"]))
        .output()
        .await
        .unwrap();
    assert!(help.status.success());
    let bad = tokio::process::Command::from(place.program(&fake, &["tasks", "--unknown"]))
        .output()
        .await
        .unwrap();
    assert!(!bad.status.success());
}

#[tokio::test]
async fn notes_index_is_snapshotted_per_task_across_continuations() {
    let place = Place::new().await;
    let fake = serve(vec![
        answer("a1"),
        answer("a2"),
        answer("a3"),
        answer("a4"),
        answer("a5"),
    ])
    .await;
    let notes_dir = place.folder.path().join("Notes");
    std::fs::create_dir_all(&notes_dir).unwrap();
    let index = notes_dir.join("index.md");
    std::fs::write(&index, "# Notes\n- Version 1 fact\n").unwrap();

    let r1 = tokio::process::Command::from(place.program(&fake, &["run", "first task"]))
        .output()
        .await
        .unwrap();
    assert!(
        r1.status.success(),
        "{}",
        String::from_utf8_lossy(&r1.stderr)
    );

    // Change Notes/index.md before continuing task 1.
    std::fs::write(&index, "# Notes\n- Version 2 fact\n").unwrap();

    let r2 = tokio::process::Command::from(
        place.program(&fake, &["run", "--continue", "1", "second turn"]),
    )
    .output()
    .await
    .unwrap();
    assert!(
        r2.status.success(),
        "{}",
        String::from_utf8_lossy(&r2.stderr)
    );

    // A brand-new task 2 sees the updated index.
    let r3 = tokio::process::Command::from(place.program(&fake, &["run", "new task"]))
        .output()
        .await
        .unwrap();
    assert!(
        r3.status.success(),
        "{}",
        String::from_utf8_lossy(&r3.stderr)
    );

    // A transient read error (invalid UTF-8) on task 3's first run is NOT snapshotted,
    // so fixing index.md lets task 3 recover on continuation.
    std::fs::write(&index, [0xff, 0xfe]).unwrap();
    let r4 = tokio::process::Command::from(place.program(&fake, &["run", "broken index task"]))
        .output()
        .await
        .unwrap();
    assert!(
        r4.status.success(),
        "{}",
        String::from_utf8_lossy(&r4.stderr)
    );
    std::fs::write(&index, "# Notes\n- Recovered fact\n").unwrap();
    let r5 = tokio::process::Command::from(
        place.program(&fake, &["run", "--continue", "3", "after fix"]),
    )
    .output()
    .await
    .unwrap();
    assert!(
        r5.status.success(),
        "{}",
        String::from_utf8_lossy(&r5.stderr)
    );

    let reqs = fake.requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 5);
    let inst1 = reqs[0].1["instructions"].as_str().unwrap();
    let inst2 = reqs[1].1["instructions"].as_str().unwrap();
    let inst3 = reqs[2].1["instructions"].as_str().unwrap();
    let inst4 = reqs[3].1["instructions"].as_str().unwrap();
    let inst5 = reqs[4].1["instructions"].as_str().unwrap();
    assert!(inst1.contains("Version 1 fact"), "{inst1}");
    assert!(
        inst2.contains("Version 1 fact") && !inst2.contains("Version 2 fact"),
        "continuation busted prompt cache by reloading index.md: {inst2}"
    );
    assert!(
        inst3.contains("Version 2 fact") && !inst3.contains("Version 1 fact"),
        "new task did not see updated index.md: {inst3}"
    );
    assert!(inst4.contains("The index cannot be read"), "{inst4}");
    assert!(
        inst5.contains("Recovered fact") && !inst5.contains("The index cannot be read"),
        "transient read error was permanently snapshotted: {inst5}"
    );
}

#[tokio::test]
async fn history_open_retries_transient_schema_lock_timeout() {
    let place = Place::new().await;
    let db = place.database("zosima");
    // Ensure schema is initialized, then clear the table comment so the next History::open
    // enters the schema-migration transaction.
    let _init = History::open(&db, "").await.unwrap();
    place
        .sql("zosima", "comment on table tasks is null")
        .await
        .unwrap();

    // Hold an ACCESS EXCLUSIVE lock on `tasks` for 750ms (> 500ms lock_timeout), then commit.
    let (locker, conn) = tokio_postgres::connect(&db, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    locker
        .batch_execute("begin; lock table tasks in access exclusive mode;")
        .await
        .unwrap();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(750)).await;
        locker.batch_execute("commit").await.unwrap();
    });

    // History::open must hit 55P03 on attempt 1, roll back, retry, and succeed once released.
    let opened = History::open(&db, "").await;
    release.await.unwrap();
    assert!(
        opened.is_ok(),
        "History::open failed on transient lock timeout: {:?}",
        opened.err()
    );
}

#[tokio::test]
async fn status_notice_does_not_swallow_undelivered_answer() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task("tg task", "/", "gpt-test", None, false)
        .await
        .unwrap();
    // Simulate a Telegram user prompt followed by a saved assistant answer (crash before finish).
    place
        .sql(
            "zosima",
            "insert into messages (task_id, from_user, text, telegram_id, done, created_at) \
             values (1, true, 'question', 1, true, now() - interval '5 seconds')",
        )
        .await
        .unwrap();
    history
        .add(&task, vec![says("final answer")], None)
        .await
        .unwrap();
    assert!(history.has_undelivered_answer(&task).await.unwrap());

    // A non-answer notice (e.g. error/stop alert via `send`) must NOT mark the answer delivered.
    history
        .send(Some(task.id), "Task 1 stopped because of a problem", None)
        .await
        .unwrap();
    assert!(
        history.has_undelivered_answer(&task).await.unwrap(),
        "non-answer notice swallowed undelivered answer"
    );

    // Delivering the answer via `send_answer` marks it delivered (`is_answer = true`).
    history.send_answer(task.id, "final answer").await.unwrap();
    assert!(!history.has_undelivered_answer(&task).await.unwrap());
}

#[tokio::test]
async fn receive_dedup_escapes_sql_like_metacharacters() {
    use zosima::history::{ReceiveOutcome, Received, Target};
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task("task", "/", "gpt-test", None, false)
        .await
        .unwrap();
    // Seed a reply-scoped stored message with `_` in text.
    place
        .sql(
            "zosima",
            &format!(
                "insert into messages (task_id, from_user, text, telegram_id, done) \
                 values ({}, true, 'reply:1 foo_bar', 42, true)",
                task.id
            ),
        )
        .await
        .unwrap();

    // A different message with the same telegram_id matching LIKE wildcard (`fooxbar`) must NOT dedup.
    let diff = Received {
        platform: "telegram".into(),
        id: "42".into(),
        place: String::new(),
        target: Target::Newest,
        models: None,
        text: "fooxbar".into(),
        received_at: None,
    };
    assert!(matches!(
        history.receive(&diff, "/", "gpt-test").await.unwrap(),
        ReceiveOutcome::Saved(Some(_))
    ));

    // Exact match (`foo_bar`) still deduplicates.
    let same = Received {
        platform: "telegram".into(),
        id: "42".into(),
        place: String::new(),
        target: Target::Newest,
        models: None,
        text: "foo_bar".into(),
        received_at: None,
    };
    assert_eq!(
        history.receive(&same, "/", "gpt-test").await.unwrap(),
        ReceiveOutcome::Duplicate
    );
}

#[tokio::test]
async fn stop_task_ignores_delayed_stop_older_than_newer_message() {
    use zosima::history::StopOutcome;
    let place = Place::new().await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task("done", "/", "gpt-test", None, false)
        .await
        .unwrap();
    history.set_state(&task, "finished").await.unwrap();
    // A brand-new unread message arrives right now.
    place
        .sql(
            "zosima",
            "insert into messages (task_id, from_user, text, telegram_id, done) \
             values (1, true, 'fresh', 99, false)",
        )
        .await
        .unwrap();

    // A delayed stop from 10 seconds ago must NOT falsely report Queued or cancel the newer message.
    let outcome = history
        .stop_task(task.id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(outcome, StopOutcome::Idle);
    assert!(history.has_unread_messages(&task).await.unwrap());
}

#[tokio::test]
async fn was_sent_waits_for_file_refused_text_fallback_and_reports_text_only() {
    use zosima::history::Delivery;
    let place = Place::new().await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let id = history
        .send(None, "summary", Some("/tmp/huge.bin"))
        .await
        .unwrap();

    // Telegram refuses the file; service records file_refused while text is still pending.
    history
        .file_refused(id, "summary\n\n[file refused]", "file not sent: too big")
        .await
        .unwrap();
    assert_eq!(history.was_sent(id).await.unwrap(), Delivery::Pending);

    // Service delivers the fallback text.
    history.sent(id, Ok("1234".into())).await.unwrap();
    assert_eq!(
        history.was_sent(id).await.unwrap(),
        Delivery::TextOnly("file not sent: too big".into())
    );
}

#[tokio::test]
async fn models_changed_reconnects_after_postgres_restart() {
    let mut place = Place::new().await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task("wait", "/", "model-a", None, false)
        .await
        .unwrap();

    // Restart PostgreSQL so `history`'s underlying connection closes.
    place.stop_postgres();
    place.start_postgres();

    let watch = history.models_changed(&task, "model-a");
    let update = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let fresh = History::open(&db, "").await.unwrap();
        assert!(
            fresh
                .change_models(&task, "model-a", "model-b")
                .await
                .unwrap()
        );
    };
    let (watched, ()) = tokio::join!(tokio::time::timeout(Duration::from_secs(6), watch), update);
    assert!(
        watched.is_ok(),
        "models_changed did not reconnect after PostgreSQL restart"
    );
}

#[tokio::test]
async fn payload_too_large_413_strips_media_before_compacting_text() {
    let place = Place::new().await;
    std::fs::write(place.folder.path().join("doc.pdf"), "%PDF-1.4\nhello").unwrap();
    let fake = serve(vec![
        stream(&reply(&[call("1", "read", json!({"path": "doc.pdf"}))])),
        error(
            "413 Payload Too Large",
            "",
            json!({"error": {"message": "too large"}}),
        ),
        answer("ok without pdf"),
    ])
    .await;
    let (mut agent, task) = place.agent(&fake).await;
    let notes = Mutex::new(Vec::new());
    let on = |event: Event<'_>| {
        if let Event::Note(text) = event {
            notes.lock().unwrap().push(text.to_string());
        }
    };
    assert_eq!(
        agent.run(&task, Some("KEEP THIS TEXT"), &on).await.unwrap(),
        "ok without pdf"
    );
    // Request 2 stripped input_file without compacting away the conversation.
    let retry_body = fake.body(2);
    let text = retry_body["input"].to_string();
    assert!(text.contains("KEEP THIS TEXT"), "{text}");
    assert!(!text.contains("input_file"), "{text}");
    assert!(
        !text.contains("exceeded the model's context limit"),
        "413 compacted text instead of stripping media: {text}"
    );
}

#[tokio::test]
async fn startup_gateway_error_does_not_leave_orphaned_running_task() {
    let place = Place::new().await;
    let fake = serve(vec![]).await;
    let cmd = place.program(&fake, &["run", "should not orphan"]);
    // Remove gateway-key after `place.program()` writes it so `setup.gateway()` fails at startup.
    std::fs::remove_file(place.folder.path().join(".config/zosima/gateway-key")).unwrap();
    let out = tokio::process::Command::from(cmd).output().await.unwrap();
    assert!(!out.status.success());
    let db = place.database("zosima");
    let _init = History::open(&db, "").await.unwrap();
    assert!(
        place
            .sql("zosima", "select id from tasks where state = 'running'")
            .await
            .unwrap()
            .is_empty(),
        "startup error left an orphaned running task"
    );
}

#[tokio::test]
async fn payload_too_large_413_strips_images_compacts_and_switches_model() {
    let place = Place::new().await;
    // Valid 1x1 PNG header so `read` attaches an `input_image` (no `input_file`).
    std::fs::write(
        place.folder.path().join("pic.png"),
        b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR",
    )
    .unwrap();
    let fake = serve(vec![
        // 1. Model A reads pic.png -> attaches input_image.
        stream(&reply(&[call("1", "read", json!({"path": "pic.png"}))])),
        // 2. Request with input_image hits 413 -> should strip input_image (level 3).
        error(
            "413 Payload Too Large",
            "",
            json!({"error": {"message": "too large"}}),
        ),
        // 3. Even without input_image, hits 413 -> should compact_overflow.
        error(
            "413 Payload Too Large",
            "",
            json!({"error": {"message": "still too large"}}),
        ),
        // 4. Even after compaction, hits 413 -> should switch to model B.
        error(
            "413 Payload Too Large",
            "",
            json!({"error": {"message": "compacted still too large"}}),
        ),
        // 5. Model B succeeds.
        answer("handled by model-b"),
    ])
    .await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task(
            "413 full chain",
            &place.folder.path().display().to_string(),
            "model-a,model-b",
            None,
            false,
        )
        .await
        .unwrap();
    let mut agent = zosima::agent::Agent {
        gateway: zosima::gateway::Gateway::new(&fake.url, "secret").unwrap(),
        history,
        tools: Tools::new(place.folder.path().into(), place.folder.path().join("logs")),
        instructions: "Test".into(),
        max_context: ContextLimits::parse("100000").unwrap(),
        report: None,
    };
    let notes = Mutex::new(Vec::new());
    let switched = Mutex::new(Vec::new());
    let on = |event: Event<'_>| match event {
        Event::Note(text) => notes.lock().unwrap().push(text.to_string()),
        Event::Switch { from, to, .. } => switched
            .lock()
            .unwrap()
            .push((from.to_string(), to.to_string())),
        _ => {}
    };
    assert_eq!(
        agent
            .run(&task, Some("check the picture"), &on)
            .await
            .unwrap(),
        "handled by model-b"
    );

    // Request 2 (0-indexed) stripped input_image without compacting text yet.
    let req2 = fake.body(2)["input"].to_string();
    assert!(!req2.contains("input_image"), "{req2}");
    assert!(req2.contains("image omitted"), "{req2}");
    assert!(req2.contains("check the picture"), "{req2}");

    // Request 3 compacted the conversation.
    let req3 = fake.body(3)["input"].to_string();
    assert!(
        req3.contains("exceeded the model's context limit"),
        "{req3}"
    );

    // Request 4 switched to model-b.
    assert_eq!(fake.body(4)["model"], "model-b");
    assert_eq!(
        *switched.lock().unwrap(),
        vec![("model-a".to_string(), "model-b".to_string())]
    );
}

#[tokio::test]
async fn payload_too_large_413_with_foreign_tools_only_does_not_claim_media_omitted() {
    let place = Place::new().await;
    let fake = serve(vec![
        // Model A makes a tool call, then fails on next request so task switches to model B.
        stream(&reply(&[call("1", "shell", json!({"command": "echo hi"}))])),
        error(
            "503 Service Unavailable",
            "",
            json!({"error": {"message": "down"}}),
        ),
        // Model B gets 413 with foreign tool history and NO media -> must go straight to compact.
        error(
            "413 Payload Too Large",
            "",
            json!({"error": {"message": "too large"}}),
        ),
        answer("compacted directly"),
    ])
    .await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let task = history
        .new_task(
            "413 foreign tools",
            &place.folder.path().display().to_string(),
            "model-a,model-b",
            None,
            false,
        )
        .await
        .unwrap();
    let mut agent = zosima::agent::Agent {
        gateway: zosima::gateway::Gateway::new(&fake.url, "secret").unwrap(),
        history,
        tools: Tools::new(place.folder.path().into(), place.folder.path().join("logs")),
        instructions: "Test".into(),
        max_context: ContextLimits::parse("100000").unwrap(),
        report: None,
    };
    let notes = Mutex::new(Vec::new());
    let on = |event: Event<'_>| {
        if let Event::Note(text) = event {
            notes.lock().unwrap().push(text.to_string());
        }
    };
    assert_eq!(
        agent.run(&task, Some("run shell"), &on).await.unwrap(),
        "compacted directly"
    );
    let notes = notes.lock().unwrap();
    assert!(
        !notes.iter().any(|n| n.contains("attachments omitted")),
        "should not falsely claim media omission when no media exists: {notes:?}"
    );
    assert!(
        notes
            .iter()
            .any(|n| n.contains("shortened the conversation")),
        "should compact directly: {notes:?}"
    );
}

#[tokio::test]
async fn stop_pending_does_not_stop_helpers_when_task_is_already_finished() {
    let place = Place::new().await;
    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let parent = history
        .new_task(
            "parent",
            &place.folder.path().display().to_string(),
            "model-a",
            None,
            false,
        )
        .await
        .unwrap();
    let helper = history
        .new_task(
            "helper",
            &place.folder.path().display().to_string(),
            "model-a",
            Some(parent.id),
            false,
        )
        .await
        .unwrap();
    history.set_state(&parent, "finished").await.unwrap();

    // Delayed stop_pending on an already-finished parent with no pre-stop unread messages
    // must be a no-op and leave its helper untouched.
    history
        .stop_pending(parent.id, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(history.is_running(&helper).await.unwrap());

    // When the parent IS running, stop_pending stops both parent and helper atomically.
    history.set_state(&parent, "running").await.unwrap();
    history
        .stop_pending(parent.id, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(!history.is_running(&parent).await.unwrap());
    assert!(!history.is_running(&helper).await.unwrap());
}

/// A message from the user, on a platform that exists only here.
fn written(platform: &str, id: &str, target: zosima::history::Target) -> zosima::history::Received {
    zosima::history::Received {
        platform: platform.into(),
        id: id.into(),
        place: format!("place {id}"),
        target,
        models: None,
        text: format!("text {id}"),
        received_at: None,
    }
}

#[tokio::test]
async fn each_platform_has_its_own_tasks_and_messages() {
    use zosima::history::{ReceiveOutcome, Target};
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();
    let saved = async |history: &mut History, message| match history
        .receive(&message, "/", "gpt-test")
        .await
        .unwrap()
    {
        ReceiveOutcome::Saved(task) => task.unwrap(),
        other => panic!("{other:?}"),
    };
    let reply = |id: &str| Target::Reply(id.into());

    let one = saved(&mut history, written("one", "5", Target::Newest)).await;
    let two = saved(&mut history, written("two", "5", Target::Newest)).await;
    assert_ne!(one, two);
    // The newest task is that of the same platform, and so is a number.
    assert_eq!(
        saved(&mut history, written("one", "6", Target::Newest)).await,
        one
    );
    assert_eq!(
        saved(&mut history, written("one", "7", reply("5"))).await,
        one
    );
    assert_eq!(
        saved(&mut history, written("two", "6", reply("5"))).await,
        two
    );
    // So is "/new".
    let mut new = written("one", "8", Target::New);
    new.text = String::new();
    history.receive(&new, "/", "gpt-test").await.unwrap();
    assert_eq!(
        saved(&mut history, written("two", "9", Target::Newest)).await,
        two
    );
    let next = saved(&mut history, written("one", "9", Target::Newest)).await;
    assert_ne!(next, one);

    // A place that nobody knows starts a task, and then belongs to it.
    let first = written("two", "20", Target::Place);
    let thread = saved(&mut history, first.clone()).await;
    assert!(![one, two, next].contains(&thread));
    let mut second = written("two", "21", Target::Place);
    second.place = first.place.clone();
    assert_eq!(saved(&mut history, second.clone()).await, thread);
    let found = history
        .find_task("one", &first.place, &Target::Place)
        .await
        .unwrap();
    assert_eq!(found, None, "the same place on another platform");

    // There, /model changes only this task. Where there is no task, it says so.
    second.id = "22".into();
    second.models = Some("gpt-other".into());
    second.text = "/model gpt-other".into();
    assert_eq!(saved(&mut history, second.clone()).await, thread);
    assert_eq!(history.models_of(thread).await.unwrap(), "gpt-other");
    let (chosen, task) = history
        .chosen_models("two", "", &Target::New)
        .await
        .unwrap();
    assert_eq!((chosen, task), (None, None));
    second.id = "23".into();
    second.place = "nowhere".into();
    let outcome = history.receive(&second, "/", "gpt-test").await.unwrap();
    assert_eq!(outcome, ReceiveOutcome::UnknownReply);
}

#[tokio::test]
async fn messages_go_where_the_task_is_or_the_user_was_last() {
    use zosima::history::{ReceiveOutcome, Target};
    let place = Place::new().await;
    let db = place.database("zosima");
    let mut history = History::open(&db, "").await.unwrap();
    let both = ["one", "two"];
    for platform in both {
        let message = written(platform, "5", Target::Newest);
        let outcome = history.receive(&message, "/", "gpt-test").await.unwrap();
        assert!(matches!(outcome, ReceiveOutcome::Saved(Some(_))));
    }
    // Task 3 is of Zosima itself, and the user wrote last on "two".
    history
        .new_task("Daily look", "/", "gpt-test", None, false)
        .await
        .unwrap();
    for (task, text) in [(Some(1), "a"), (Some(2), "b"), (Some(3), "c"), (None, "d")] {
        history.send(task, text, None).await.unwrap();
    }
    let texts = async |history: &History, platform: &str, enabled: &[&str]| {
        let unsent = history.unsent(platform, enabled).await.unwrap();
        unsent.into_iter().map(|m| m.text).collect::<Vec<_>>()
    };
    assert_eq!(texts(&history, "one", &both).await, ["a"]);
    assert_eq!(texts(&history, "two", &both).await, ["b", "c", "d"]);

    // The first message of the task is where a thread can start.
    let found = history.task_place(1, &both).await.unwrap();
    assert_eq!((&*found.platform, found.place), ("one", None));
    assert_eq!(found.message.as_deref(), Some("5"));
    history.set_place(1, "thread").await.unwrap();
    let found = history.task_place(1, &both).await.unwrap();
    assert_eq!(found.place.as_deref(), Some("thread"));
    // It stays there when the user writes somewhere else.
    let message = written("two", "6", Target::Newest);
    history.receive(&message, "/", "gpt-test").await.unwrap();
    assert_eq!(history.task_place(1, &both).await.unwrap().platform, "one");

    // When "one" is turned off, nothing waits for it.
    assert_eq!(texts(&history, "two", &["two"]).await, ["a", "b", "c", "d"]);
    let found = history.task_place(1, &["two"]).await.unwrap();
    assert_eq!((&*found.platform, found.place), ("two", None));
    assert_eq!(found.message, None);

    // What was sent there can be answered there.
    history.add_sent(3, "two", "30").await.unwrap();
    let reply = Target::Reply("30".into());
    assert_eq!(history.find_task("two", "", &reply).await.unwrap(), Some(3));
    assert_eq!(history.find_task("one", "", &reply).await.unwrap(), None);
}

/// After /rollback, the version before the platforms runs with the new tables.
#[tokio::test]
async fn works_with_rows_of_the_version_before_the_platforms() {
    use zosima::history::Target;
    let place = Place::new().await;
    let schema = include_str!("../src/schema.sql");
    let (old, _) = schema
        .split_once("-- Added later. Where a task is")
        .unwrap();
    let sql = async |text: &str| place.sql("zosima", text).await.unwrap();
    sql(old).await;
    sql("insert into tasks (title, folder, model) values ('old', '/', 'm'), ('silent', '/', 'm')")
        .await;
    sql(
        "insert into messages (task_id, from_user, text, telegram_id) values (1, true, 'hi', 41);
         insert into messages (task_id, from_user, text, due_at) values (2, true, 'wake', now())",
    )
    .await;

    let db = place.database("zosima");
    let history = History::open(&db, "").await.unwrap();
    let reply = |id: &str| Target::Reply(id.into());
    let find = async |history: &History, id: &str| {
        history.find_task("telegram", "", &reply(id)).await.unwrap()
    };
    assert_eq!(find(&history, "41").await, Some(1));
    let tasks = sql("select concat(id, '|', platform, '|', place is null) from tasks order by id");
    assert_eq!(tasks.await, ["1|telegram|f", "2||t"]);

    // The new version writes what the old one needs.
    history.add_sent(1, "telegram", "42").await.unwrap();
    history.add_sent(1, "pigeon", "a7").await.unwrap();
    let id = history.send(Some(1), "answer", None).await.unwrap();
    assert_eq!(
        history
            .unsent("telegram", &["telegram"])
            .await
            .unwrap()
            .len(),
        1
    );
    history.sent(id, Ok("43".into())).await.unwrap();
    let numbers = sql("select coalesce(telegram_id::text, platform) from messages order by id");
    assert_eq!(numbers.await, ["41", "42", "pigeon", "43"]);

    // The new version reads what the old one writes: a message of the user, and
    // the number of one that the new version had already prepared for sending.
    let id = history.send(Some(1), "more", None).await.unwrap();
    history.unsent("telegram", &["telegram"]).await.unwrap();
    sql(&format!(
        "update messages set done = true, telegram_id = 44 where id = {id};
         insert into messages (task_id, from_user, text, telegram_id) values (1, true, 'x', 45)"
    ))
    .await;
    assert_eq!(find(&history, "44").await, Some(1));
    assert_eq!(find(&history, "45").await, Some(1));
}
