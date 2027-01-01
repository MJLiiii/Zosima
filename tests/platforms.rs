//! The chat platforms, with a real PostgreSQL, and a fake for each platform and the
//! model. The first tests are the same for every platform.

mod common;
mod fakes;

use common::*;
use fakes::discord::{self, CHANNEL, Discord};
use fakes::telegram::{self, Telegram};
use serde_json::{Value, json};
use std::process::Child;
use std::time::{Duration, Instant};

struct World {
    place: Place,
    telegram: Telegram,
    discord: Discord,
    model: Fake,
    platforms: &'static str,
    service: Option<Child>,
}

impl Drop for World {
    fn drop(&mut self) {
        self.stop();
        let units = format!("{}-*", self.place.units());
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "--quiet", "stop", &units])
            .stderr(std::process::Stdio::null())
            .status();
    }
}

impl World {
    async fn new(platforms: &'static str) -> Self {
        let mut world = Self {
            place: Place::new().await,
            telegram: Telegram::new().await,
            discord: Discord::new().await,
            model: think(fakes::model).await,
            platforms,
            service: None,
        };
        let folder = world.place.folder.path().join(".config/zosima");
        std::fs::create_dir_all(&folder).unwrap();
        for (name, text) in [
            ("telegram-token", "TEST:TOKEN"),
            ("telegram-user", &telegram::USER.to_string()),
            ("discord-token", "TOKEN"),
            ("discord-user", discord::USER),
            ("discord-channel", CHANNEL),
        ] {
            std::fs::write(folder.join(name), format!("{text}\n")).unwrap();
        }
        world.start();
        // What is written before the first connection is not for Zosima.
        world.is_ready().await;
        world
    }

    fn start(&mut self) {
        let mut log = std::fs::File::options();
        let log = log.create(true).append(true).open(self.log_file());
        let mut command = self.place.program(&self.model, &["serve"]);
        command
            .env("ZOSIMA_PLATFORMS", self.platforms)
            .env("ZOSIMA_TELEGRAM", &self.telegram.url)
            .env("ZOSIMA_DISCORD", &self.discord.url)
            .stderr(log.unwrap());
        self.service = Some(command.spawn().unwrap());
    }

    fn stop(&mut self) {
        if let Some(mut service) = self.service.take() {
            let _ = service.kill();
            let _ = service.wait();
        }
    }

    async fn is_ready(&self) {
        if self.platforms.contains("discord") {
            wait_for(|| self.discord.chat.lock().unwrap().menu.is_array()).await;
        }
    }

    fn log_file(&self) -> std::path::PathBuf {
        self.place.folder.path().join("service.log")
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.log_file()).unwrap()
    }

    /// What the tests for every platform need of it.
    fn write(&self, text: &str) {
        match self.platforms {
            "discord" => drop(self.discord.user(text)),
            _ => drop(self.telegram.user(text)),
        }
    }

    fn write_as_stranger(&self, text: &str) {
        match self.platforms {
            "discord" => drop(self.discord.write(CHANNEL, "666", text, Value::Null)),
            _ => drop(self.telegram.write(666, text, Value::Null)),
        }
    }

    fn texts(&self) -> Vec<String> {
        match self.platforms {
            "discord" => self
                .discord
                .sent()
                .into_iter()
                .map(|(_, text)| text)
                .collect(),
            _ => self.telegram.texts(),
        }
    }

    fn set_broken(&self, broken: bool) {
        self.discord.chat.lock().unwrap().broken = broken;
        self.telegram.chat.lock().unwrap().broken = broken;
    }

    async fn gets(&self, part: &str) {
        for _ in 0..900 {
            if self.texts().iter().any(|text| text.contains(part)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "no message with {part:?} in {:#?}\n{}",
            self.texts(),
            self.log()
        );
    }

    fn count(&self, part: &str) -> usize {
        self.texts()
            .iter()
            .filter(|text| text.contains(part))
            .count()
    }
}

async fn every_platform(name: &'static str) {
    let mut world = World::new(name).await;
    world.write_as_stranger("run: touch stolen");
    world.write("one");
    world.gets("HEARD one").await;

    // A long text arrives completely and in order.
    world.write("run: for i in $(seq 1000 1900); do echo \"line $i\"; done; echo BAD FORMAT");
    world.gets("line 1900").await;
    let all = world.texts().join("\n");
    let lines = all.lines().filter_map(|line| line.strip_prefix("line "));
    let lines: Vec<u32> = lines.map(|n| n.trim().parse().unwrap()).collect();
    assert_eq!(lines, (1000..=1900).collect::<Vec<_>>());

    // What cannot be sent now is sent later, and once.
    world.set_broken(true);
    let send = ["send", "LATER"];
    let mut command = world.place.program(&world.model, &send);
    assert!(command.status().unwrap().success());
    tokio::time::sleep(Duration::from_secs(2)).await;
    world.set_broken(false);
    world.gets("LATER").await;

    // What comes while Zosima is off is found, and nothing is done twice.
    world.stop();
    world.write("while off");
    world.start();
    world.gets("while off").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(world.count("LATER"), 1);
    assert_eq!(world.count("while off"), 1, "{:#?}", world.texts());
    assert!(!world.place.folder.path().join("stolen").exists());
    let log = world.log();
    assert!(log.contains("ignored a message from the"), "{log}");
    assert!(!log.contains("TOKEN"), "{log}");
}

#[tokio::test]
async fn telegram_does_what_every_platform_must_do() {
    every_platform("telegram").await;
}

#[tokio::test]
async fn discord_does_what_every_platform_must_do() {
    every_platform("discord").await;
}

#[tokio::test]
async fn a_thread_belongs_to_one_task() {
    let world = World::new("discord").await;
    let d = &world.discord;
    let one = d.user("one");
    let (place, text) = d.gets("HEARD one").await;
    // A thread has the number of the message under which it opens.
    assert_eq!(place, one);
    assert!(text.contains("[task 1 · "), "{text}");
    let two = d.user("two");
    assert_eq!(d.gets("HEARD two").await.0, two);
    // The older task goes on in its thread.
    let reply = json!({"type": 19, "referenced_message": {"content": "HEARD  one"}});
    d.write(&one, discord::USER, "three", reply);
    let (place, text) = d.gets("HEARD one | three").await;
    assert_eq!(place, one);
    assert!(text.contains("[In reply to: HEARD one]"), "{text}");
    // A thread of the user also starts a task.
    let own = d.user_thread("mine");
    d.write(&own, discord::USER, "four", Value::Null);
    assert_eq!(d.gets("HEARD four").await.0, own);

    // Nobody and nothing else is heard.
    d.elsewhere("run: touch stolen");
    d.write(&one, "666", "run: touch stolen", Value::Null);
    let hook = json!({"webhook_id": "5"});
    d.write(CHANNEL, discord::USER, "run: touch stolen", hook);
    d.write(
        CHANNEL,
        discord::USER,
        "run: touch stolen",
        json!({"type": 6}),
    );

    d.user("/tasks");
    let (place, text) = d.gets("Tokens today").await;
    assert_eq!(place, CHANNEL);
    assert!(text.contains(&format!("): one <#{one}>\n")), "{text}");
    d.user("／help");
    d.gets("Each message in the channel starts a task").await;
    assert_eq!(world.count("HEARD"), 4);
    assert!(!world.place.folder.path().join("stolen").exists());
    let chat = d.chat.lock().unwrap();
    let names: Vec<&Value> = chat.threads.iter().map(|t| &t["name"]).collect();
    assert_eq!(names, ["one", "two", "mine"]);
}

#[tokio::test]
async fn a_deleted_thread_is_replaced() {
    let world = World::new("discord").await;
    let d = &world.discord;
    let one = d.user("run: sleep 3; echo FOUND");
    wait_for(|| !d.chat.lock().unwrap().threads.is_empty()).await;
    d.delete_thread(&one);
    let (place, _) = d.gets("\nFOUND\n").await;
    assert_ne!(place, one);
    assert_ne!(place, CHANNEL);
    // Otherwise the phone stays silent.
    assert!(d.chat.lock().unwrap().added.contains(&place));
    d.write(&place, discord::USER, "more", Value::Null);
    let (again, text) = d.gets("| more").await;
    assert_eq!(again, place);
    assert!(text.contains("[task 1 · "), "{text}");

    // Without a thread, the answer still arrives.
    d.chat.lock().unwrap().refuses_threads = true;
    d.user("two");
    assert_eq!(d.gets("HEARD two").await.0, CHANNEL);
}

#[tokio::test]
async fn the_menu_has_the_same_commands() {
    let world = World::new("discord").await;
    let d = &world.discord;
    let menu = d.chat.lock().unwrap().menu.clone();
    let names: Vec<&str> = menu
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["tasks", "stop", "model", "wake", "help", "rollback"]
    );
    assert_eq!(menu[1]["options"][0]["required"], false);
    // One wrong touch does not send this one.
    assert_eq!(menu[5]["options"][0]["required"], true);

    let one = d.user("run: sleep 60");
    let two = d.user("run: sleep 61");
    wait_for(|| d.chat.lock().unwrap().threads.len() == 2).await;
    // In a thread, it is for the task of this thread, and not for the newest.
    d.choose(&one, "666", "stop", None);
    d.choose(&one, discord::USER, "stop", None);
    assert_eq!(d.gets("Stopping task 1").await.0, one);
    assert_eq!(d.gets("Task 1 is stopped").await.0, one);
    d.choose(CHANNEL, discord::USER, "stop", Some("2"));
    assert_eq!(d.gets("Stopping task 2").await.0, CHANNEL);
    assert_eq!(d.gets("Task 2 is stopped").await.0, two);
    d.choose(CHANNEL, discord::USER, "model", Some("auto"));
    assert_eq!(d.gets("new tasks: ").await.0, CHANNEL);
    d.choose(&one, discord::USER, "model", Some("auto"));
    assert_eq!(d.gets("Task 1: ").await.0, one);
    d.choose("1001", discord::USER, "tasks", None);
    wait_for(|| d.chat.lock().unwrap().confirmed.len() == 5).await;
    let shown = d.chat.lock().unwrap().confirmed.clone();
    let only = format!("Only in <#{CHANNEL}> and its threads.");
    assert_eq!(
        shown,
        ["/stop", "/stop 2", "/model auto", "/model auto", &only]
    );
}

#[tokio::test]
async fn nothing_is_lost_when_the_gateway_fails() {
    let world = World::new("discord").await;
    let d = &world.discord;
    let one = d.user("one");
    d.gets("HEARD one").await;
    // The Gateway does not bring these. After the next connection they are found.
    d.chat.lock().unwrap().forgets = true;
    d.write(&one, discord::USER, "two", Value::Null);
    d.user("three");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(world.count("HEARD"), 1);
    d.chat.lock().unwrap().silent = true;
    d.disconnect();
    assert_eq!(d.gets("HEARD one | two").await.0, one);
    d.gets("HEARD three").await;
    // A connection without answers is given up.
    wait_for(|| d.chat.lock().unwrap().connections >= 3).await;
    d.chat.lock().unwrap().silent = false;
    d.chat.lock().unwrap().forgets = false;
    d.user("four");
    d.gets("HEARD four").await;
    assert!(world.log().contains("Discord does not answer any more"));

    // Discord got these, but its answer was lost. They are not shown twice.
    d.chat.lock().unwrap().lost_answers = 2;
    let send = ["send", "ONCE"];
    let mut command = world.place.program(&world.model, &send);
    assert!(command.status().unwrap().success());
    wait_for(|| d.chat.lock().unwrap().lost_answers == 0).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(world.count("ONCE"), 1);
}

#[tokio::test]
async fn files_go_both_ways() {
    let world = World::new("discord").await;
    let d = &world.discord;
    // Pictures that are pasted all have the same name.
    let file = |n: u32| json!({"url": format!("{}/files/{n}", d.url), "filename": "image.png"});
    let files = json!({"attachments": [file(1), file(2)]});
    d.write(CHANNEL, discord::USER, "look", files);
    let (_, text) = d.gets("HEARD look").await;
    let paths = text.split("[The user sent this file: ").skip(1);
    let content: Vec<String> = paths
        .map(|path| std::fs::read_to_string(path.split(']').next().unwrap()).unwrap())
        .collect();
    assert_eq!(content, ["CONTENT OF 1", "CONTENT OF 2"]);

    d.user("run: echo INSIDE > out.txt; echo 'here `it` is' | zosima send --file out.txt -");
    let (place, text) = d.gets("INSIDE\n").await;
    assert!(text.contains("filename=\"out.txt\""), "{text}");
    assert_eq!(d.gets("here `it` is").await.0, place);
}

#[tokio::test]
async fn a_wrong_setup_does_not_cost_the_token() {
    let world = World::new("discord").await;
    let d = &world.discord;
    d.chat.lock().unwrap().closes = Some(4014);
    let before = d.chat.lock().unwrap().connections;
    d.disconnect();
    wait_for(|| world.log().contains("Message Content Intent")).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    // Discord cancels the token after 1000 connections a day.
    assert_eq!(d.chat.lock().unwrap().connections, before + 1);
}

#[tokio::test]
async fn platforms_work_side_by_side() {
    let world = World::new("discord,telegram").await;
    let (d, t) = (&world.discord, &world.telegram);
    t.user("one");
    t.gets("HEARD one").await;
    let two = d.user("two");
    assert_eq!(d.gets("HEARD two").await.0, two);
    // Each goes on with its own task.
    t.user("three");
    t.gets("HEARD one | three").await;
    // Messages of no task go where the user wrote last.
    let send = |text: &str| {
        let mut command = world.place.program(&world.model, &["send", text]);
        assert!(command.status().unwrap().success());
    };
    send("FIRST");
    t.gets("FIRST").await;
    // One with a problem does not stop the other.
    d.chat.lock().unwrap().broken = true;
    d.disconnect();
    let start = Instant::now();
    t.user("four");
    t.gets("HEARD one | three | four").await;
    assert!(start.elapsed() < Duration::from_secs(10));
    assert!(d.sent().iter().all(|(_, text)| !text.contains("one")));
    assert!(t.texts().iter().all(|text| !text.contains("two")));
}
