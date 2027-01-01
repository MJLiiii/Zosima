//! Discord: only what Zosima needs. A message in the channel starts a task, and a
//! thread belongs to one task. Messages arrive over the Gateway, a connection that
//! stays open. Discord does not promise that each one arrives there, so Zosima also
//! looks for missed ones.

use super::{
    Command, Core, HOME, Incoming, PlaceGone, Platform, Plugin, Refused, ServerError, Style,
    Ticket, Unsaved, shorten, split,
};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{Instant, interval_at, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use zosima::history::Target;

/// Discord's limit is 2000. The rest is for the marks of a code block that is cut.
const MAX_TEXT: usize = 1900;
const MAX_FILE: u64 = 20 * 1024 * 1024;
const MAX_DOWNLOAD: u64 = 100_000_000;
/// How often to look for missed messages.
const LOOK: Duration = Duration::from_secs(300);
/// The same after a problem.
const LOOK_AGAIN: Duration = Duration::from_secs(15);
/// Each look starts this much earlier, in milliseconds, because Discord can show a
/// message late.
const OVERLAP: i64 = 60_000;
/// Discord allows 1000 connections a day, and cancels the token after that.
const MAX_WAIT: Duration = Duration::from_secs(120);
/// Servers, their messages, and the content of these.
const INTENTS: u64 = 1 | 1 << 9 | 1 << 15;
/// The start of Discord's time, in milliseconds since 1970.
const EPOCH: i64 = 1_420_070_400_000;
const NO_PREVIEW: u64 = 1 << 2;
const SILENT: u64 = 1 << 12;

pub const PLUGIN: Plugin = Plugin {
    name: "discord",
    title: "Discord",
    settings: &[ADDRESS],
    help: "  discord-token    of the bot, from the Discord Developer Portal
  discord-user     the number of the only account that may use the bot
  discord-channel  the number of the channel where a message starts a task",
    open: |folder| {
        let address = crate::setting(ADDRESS, "https://discord.com/api/v10");
        Ok(Arc::new(Discord::open(&address, folder)?))
    },
};

/// The tests have their own Discord.
const ADDRESS: &str = "ZOSIMA_DISCORD";

struct Discord {
    http: reqwest::Client,
    address: String,
    token: String,
    /// The only account that may use the bot.
    user: String,
    channel: String,
    unsaved: Unsaved,
    known: Mutex<Known>,
    /// Other channels, and whether they are threads of ours.
    threads: Mutex<BTreeMap<String, bool>>,
    /// The place and text of messages that perhaps arrived, and the number that
    /// keeps Discord from showing them twice.
    unsure: Mutex<BTreeMap<(String, String), String>>,
}

/// What does not need to be looked at again. The numbers of Discord grow with time.
#[derive(Debug, Default, PartialEq)]
struct Known {
    /// All before this number.
    mark: i64,
    /// And these after it.
    handled: BTreeSet<i64>,
}

/// Something that only the user can correct.
#[derive(Debug)]
struct Setup(String);

impl std::fmt::Display for Setup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for Setup {}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|broken| broken.into_inner())
}

#[async_trait]
impl Platform for Discord {
    fn plugin(&self) -> &'static Plugin {
        &PLUGIN
    }

    fn advice(&self) -> &'static str {
        include_str!("discord.md")
    }

    fn usage(&self) -> &'static str {
        "Each message in the channel starts a task, and opens a thread for it. In the thread you \
         talk to this task, also while I work on it or when it is finished. There, /stop and \
         /model are only for this task."
    }

    async fn listen(&self, core: &dyn Core) {
        let file = core.state().join("discord-messages");
        self.load(&file);
        let mut menu = false;
        let mut failures = 0u32;
        loop {
            let start = Instant::now();
            let result = self.connect(core, &file, &mut menu).await;
            if start.elapsed() > 2 * LOOK {
                failures = 0;
            }
            let mut wait = Duration::from_secs(1 << failures.min(7)).min(MAX_WAIT);
            failures += 1;
            if let Err(error) = result {
                eprintln!("Discord: {error:#}");
                core.works(false);
                if error.is::<Setup>() {
                    wait = MAX_WAIT;
                }
            }
            sleep(wait).await;
        }
    }

    /// A command from the menu never comes again. A written one could, but only if
    /// its number cannot be saved, and then `load` starts with what is new.
    async fn confirm(&self, _number: i64) {}

    async fn open(&self, title: &str, message: Option<&str>) -> Result<String> {
        let title = match shorten(title, 90) {
            title if title.is_empty() => "Task".into(),
            title => title,
        };
        // After three quiet days, it leaves the list.
        let mut thread = json!({ "name": title, "auto_archive_duration": 4320 });
        if let Some(message) = message {
            let path = format!("/channels/{}/messages/{message}/threads", self.channel);
            match self.post(&path, &thread).await {
                Ok(made) => return id(&made),
                // It was made already, or the message is not in the channel.
                Err(error) if error.is::<Refused>() => {
                    lock(&self.threads).remove(message); // It may be deleted.
                    if matches!(self.is_thread(message).await, Ok(true)) {
                        return Ok(message.into());
                    }
                }
                Err(error) => return Err(error),
            }
        }
        thread["type"] = 11.into(); // Public.
        let path = format!("/channels/{}/threads", self.channel);
        let place = id(&self.post(&path, &thread).await?)?;
        // Otherwise the phone stays silent.
        let path = format!("/channels/{place}/thread-members/{}", self.user);
        if let Err(error) = self.call(Method::PUT, &path, None).await {
            eprintln!("Discord: you are not in the thread {place}: {error:#}");
        }
        Ok(place)
    }

    fn link(&self, place: &str) -> Option<String> {
        (place != HOME).then(|| format!("<#{place}>"))
    }

    async fn send(
        &self,
        place: &str,
        text: &str,
        style: Style,
        skip: usize,
    ) -> (Vec<String>, Option<anyhow::Error>) {
        // Cut in the same way for each style, because `skip` counts these parts.
        let mut parts = split(text, MAX_TEXT);
        match style {
            Style::Markdown => close_code(&mut parts),
            Style::Plain | Style::Silent => parts.iter_mut().for_each(|part| *part = plain(part)),
        }
        let rest = &parts[skip.min(parts.len())..];
        let silent = style == Style::Silent;
        let send = |part| self.send_part(place, part, silent);
        PLUGIN.send_parts(rest, send).await
    }

    async fn send_file(&self, place: &str, path: &Path) -> Result<String> {
        let content = PLUGIN.read(path, MAX_FILE).await?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let key = (place.to_string(), path.display().to_string());
        let about = json!({ "nonce": self.nonce(&key), "enforce_nonce": true });
        let form = Form::new().text("payload_json", about.to_string()).part(
            "files[0]",
            Part::bytes(content).file_name(name.into_owned()),
        );
        let request = self
            .request(
                Method::POST,
                &format!("/channels/{}/messages", self.at(place)),
            )
            .multipart(form)
            .timeout(Duration::from_secs(600));
        self.sent(key, answer(request).await)
    }

    async fn edit(&self, place: &str, message: &str, text: &str) -> Result<()> {
        let path = format!("/channels/{}/messages/{message}", self.at(place));
        let text = plain(&split(text, MAX_TEXT)[0]);
        self.call(Method::PATCH, &path, Some(&json!({ "content": text })))
            .await?;
        Ok(())
    }

    async fn typing(&self, place: &str) -> Result<()> {
        let path = format!("/channels/{}/typing", self.at(place));
        self.call(Method::POST, &path, None).await?;
        Ok(())
    }

    async fn download(&self, file: &str) -> Result<Vec<u8>> {
        // Another server, which must not get the token.
        let request = self.http.get(file).timeout(Duration::from_secs(300));
        PLUGIN.fetch(request, MAX_DOWNLOAD).await
    }

    async fn check(&self) -> Result<()> {
        let request = self
            .request(Method::GET, &format!("/channels/{}", self.channel))
            .timeout(Duration::from_secs(10));
        answer(request).await?;
        Ok(())
    }
}

impl Discord {
    fn open(address: &str, folder: &Path) -> Result<Self> {
        let read = |name: &str| -> Result<String> {
            let path = folder.join(name);
            let text = std::fs::read_to_string(&path)
                .with_context(|| format!("cannot read {}", path.display()))?;
            Ok(text.trim().to_string())
        };
        let number = |name: &str| -> Result<String> {
            let text = read(name)?;
            if text.parse::<i64>().is_err() {
                bail!("{name} must contain only a number");
            }
            Ok(text)
        };
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent("DiscordBot (zosima, 0.1)")
                .connect_timeout(Duration::from_secs(10))
                .build()?,
            address: address.to_string(),
            token: read("discord-token")?,
            user: number("discord-user")?,
            channel: number("discord-channel")?,
            unsaved: Unsaved::default(),
            known: Mutex::default(),
            threads: Mutex::default(),
            unsure: Mutex::default(),
        })
    }

    /// Returns when Discord wants a new connection.
    async fn connect(&self, core: &dyn Core, file: &Path, menu: &mut bool) -> Result<()> {
        const PATIENCE: Duration = Duration::from_secs(30);
        let gateway = self.get("/gateway/bot").await?;
        let url = gateway["url"].as_str().context("no address")?;
        let url = format!("{url}/?v=10&encoding=json");
        let socket = timeout(PATIENCE, tokio_tungstenite::connect_async(url));
        let (mut socket, _) = socket.await.context("the Gateway does not answer")??;
        let mut beat = interval_at(Instant::now() + PATIENCE, PATIENCE);
        // Discord answers each beat.
        let mut answered = true;
        let mut sequence = Value::Null;
        let mut application = None;
        let mut look = Instant::now() + 2 * PATIENCE;
        loop {
            let mut beat_now = false;
            tokio::select! {
                // In this order, so that an answer that is already here counts.
                biased;
                message = socket.next() => {
                    let text = match message.context("the connection ended")?? {
                        Message::Text(text) => text,
                        Message::Close(reason) => {
                            let code = reason.as_ref().map_or(0, |reason| reason.code.into());
                            let reason = reason.map(|reason| reason.reason.to_string());
                            return Err(closed(code, &reason.unwrap_or_default()));
                        }
                        _ => continue,
                    };
                    let event: Value = serde_json::from_str(&text)?;
                    if event["s"].is_number() {
                        sequence = event["s"].clone();
                    }
                    let data = &event["d"];
                    match event["op"].as_u64() {
                        Some(0) => match event["t"].as_str() {
                            Some("READY") => {
                                application = Some(id(&data["application"])?);
                                core.works(true);
                                look = Instant::now();
                            }
                            Some("MESSAGE_CREATE") => {
                                if let Err(error) = self.message(core, data).await {
                                    eprintln!("Discord: {error:#}");
                                    look = look.min(Instant::now() + LOOK_AGAIN);
                                }
                            }
                            Some("INTERACTION_CREATE") => self.command(core, data).await,
                            _ => {}
                        },
                        Some(1) => beat_now = true,
                        Some(7) => return Ok(()),
                        Some(9) => bail!("Discord did not accept the connection"),
                        Some(10) => {
                            let every = data["heartbeat_interval"].as_u64().context("no interval")?;
                            let every = Duration::from_millis(every.max(1));
                            beat = interval_at(Instant::now() + every.mul_f64(chance()), every);
                            beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                            let hello = json!({ "op": 2, "d": {
                                "token": self.token,
                                "intents": INTENTS,
                                "properties": { "os": "linux", "browser": "zosima", "device": "zosima" },
                            }});
                            socket.send(Message::text(hello.to_string())).await?;
                        }
                        Some(11) => answered = true,
                        _ => {}
                    }
                }
                _ = beat.tick() => {
                    if !answered {
                        bail!("Discord does not answer any more");
                    }
                    answered = false;
                    beat_now = true;
                }
                _ = sleep_until(look) => {
                    let Some(application) = &application else {
                        bail!("Discord did not complete the connection");
                    };
                    look = Instant::now() + LOOK;
                    if !*menu {
                        match self.set_menu(application, core.commands()).await {
                            Ok(()) => *menu = true,
                            Err(error) => eprintln!("Discord: no menu of commands: {error:#}"),
                        }
                    }
                    let missed = timeout(PATIENCE, self.catch_up(core)).await;
                    if let Err(error) = missed.context("it is too slow").flatten() {
                        eprintln!("Discord: cannot look for missed messages: {error:#}");
                        look = Instant::now() + LOOK_AGAIN;
                    }
                    self.save(file);
                }
                _ = self.unsaved.changed() => { self.save(file); }
            }
            if beat_now {
                let beat = json!({ "op": 1, "d": sequence });
                timeout(PATIENCE, socket.send(Message::text(beat.to_string()))).await??;
            }
        }
    }

    /// Finds what the Gateway did not bring, for example while Zosima was off.
    async fn catch_up(&self, core: &dyn Core) -> Result<()> {
        let mark = lock(&self.known).mark;
        let from = mark - (OVERLAP << 22);
        let channel = self.get(&format!("/channels/{}", self.channel)).await?;
        let server = channel["guild_id"].as_str().context("no server")?;
        let threads = self
            .get(&format!("/guilds/{server}/threads/active"))
            .await?;
        let mut places = vec![self.channel.clone()];
        for thread in threads["threads"].as_array().into_iter().flatten() {
            let newest = number(&thread["last_message_id"]);
            if thread["parent_id"] == *self.channel && newest.is_none_or(|newest| newest > from) {
                places.push(id(thread)?);
            }
        }
        let mut found: BTreeMap<i64, Value> = BTreeMap::new();
        for place in places {
            let mut after = from;
            loop {
                let path = format!("/channels/{place}/messages?after={after}&limit=100");
                let page = match self.get(&path).await {
                    Err(error) if error.is::<PlaceGone>() && place != self.channel => break,
                    page => page?,
                };
                let page = page.as_array().context("no list of messages")?;
                for message in page {
                    let number = number(&message["id"]).context("no number")?;
                    after = after.max(number);
                    found.insert(number, message.clone());
                }
                if page.len() < 100 {
                    break;
                }
            }
        }
        let newest = found.keys().next_back().copied();
        for message in found.values() {
            self.message(core, message).await?;
        }
        let mut known = lock(&self.known);
        // What is not saved yet must be found again after a restart.
        let first = self.unsaved.first().map_or(i64::MAX, |first| first - 1);
        known.mark = mark.max(newest.unwrap_or(mark).min(first));
        let from = known.mark - (OVERLAP << 22);
        known.handled.retain(|number| *number > from);
        Ok(())
    }

    /// Gives a message to the core, if it is new and from the user.
    async fn message(&self, core: &dyn Core, message: &Value) -> Result<()> {
        let author = &message["author"];
        // Others are for example "pinned a message".
        let normal = matches!(message["type"].as_u64(), Some(0 | 19));
        if author["bot"] == true || !message["webhook_id"].is_null() || !normal {
            return Ok(());
        }
        let place = message["channel_id"].as_str().context("no channel")?;
        if author["id"] != *self.user {
            eprintln!(
                "ignored a message from the Discord account {}",
                author["id"]
            );
            return Ok(());
        }
        let Some((place, target)) = self.place(place).await? else {
            eprintln!("ignored a message in another channel of Discord");
            return Ok(());
        };
        let number = number(&message["id"]).context("no number")?;
        let Some(ticket) = self.take(number) else {
            return Ok(());
        };
        core.handle(incoming(ticket, place, target, message)).await;
        Ok(())
    }

    /// A command from the menu becomes the same text as a written one.
    async fn command(&self, core: &dyn Core, event: &Value) {
        let user = event["member"]["user"]["id"].as_str();
        let (Some(number), Some(token), Some(place), Some(name)) = (
            number(&event["id"]),
            event["token"].as_str(),
            event["channel_id"].as_str(),
            event["data"]["name"].as_str(),
        ) else {
            return;
        };
        if user != Some(&self.user) {
            eprintln!("ignored a command from the Discord account {user:?}");
            return;
        }
        let mut text = format!("/{name}");
        for option in event["data"]["options"].as_array().into_iter().flatten() {
            if let Some(words) = option["value"].as_str() {
                text = format!("{text} {words}");
            }
        }
        let place = self.place(place).await;
        // Discord wants an answer within three seconds. This one shows the command in
        // the chat, and the answer of the core follows as a normal message.
        let shown = match &place {
            Ok(None) => format!("Only in <#{}> and its threads.", self.channel),
            _ => plain(&shorten(&text, 500)),
        };
        let answer = json!({ "type": 4, "data": {
            "content": shown,
            "flags": SILENT | NO_PREVIEW,
            "allowed_mentions": { "parse": [] },
        }});
        let path = format!("/interactions/{number}/{token}/callback");
        let confirm = timeout(Duration::from_secs(3), self.post(&path, &answer));
        match confirm.await.context("no answer").flatten() {
            Ok(_) => {}
            // Then Discord tells the user that it failed.
            Err(error) if error.is::<Refused>() => {
                eprintln!("Discord: {text}: {error:#}");
                return;
            }
            Err(error) => eprintln!("Discord: {text}: {error:#}"),
        }
        match place {
            Ok(None) => {}
            Ok(Some((place, target))) => {
                let message = json!({ "id": number.to_string(), "content": text });
                let ticket = self.unsaved.ticket(number);
                core.handle(incoming(ticket, place, target, &message)).await;
            }
            Err(error) => {
                eprintln!("Discord: {text}: {error:#}");
                let text = format!("{text} did not work: {error:#}");
                self.send(HOME, &text, Style::Plain, 0).await;
            }
        }
    }

    /// Nothing, if this channel is not ours.
    async fn place(&self, channel: &str) -> Result<Option<(String, Target)>> {
        Ok(if channel == self.channel {
            Some((HOME.into(), Target::New))
        } else if self.is_thread(channel).await? {
            Some((channel.into(), Target::Place))
        } else {
            None
        })
    }

    async fn is_thread(&self, channel: &str) -> Result<bool> {
        if let Some(ours) = lock(&self.threads).get(channel) {
            return Ok(*ours);
        }
        let ours = match self.get(&format!("/channels/{channel}")).await {
            Ok(found) => found["parent_id"] == *self.channel,
            // Deleted, or not for us.
            Err(error) if error.is::<PlaceGone>() || error.is::<Refused>() => return Ok(false),
            Err(error) => return Err(error),
        };
        lock(&self.threads).insert(channel.into(), ours);
        Ok(ours)
    }

    fn at<'a>(&'a self, place: &'a str) -> &'a str {
        if place == HOME { &self.channel } else { place }
    }

    /// Nothing, if the message is known.
    fn take(&self, number: i64) -> Option<Ticket> {
        let new = lock(&self.known).handled.insert(number);
        new.then(|| self.unsaved.ticket(number))
    }

    fn load(&self, file: &Path) {
        let text = std::fs::read_to_string(file).unwrap_or_default();
        let mut numbers = text.split_whitespace().filter_map(|n| n.parse().ok());
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.map_or(EPOCH, |now| now.as_millis() as i64);
        // The first start has nothing to catch up with.
        let now = (now - EPOCH + OVERLAP) << 22;
        *lock(&self.known) = Known {
            mark: numbers.next().unwrap_or(now),
            handled: numbers.collect(),
        };
        // Without this, each start would handle the same messages again.
        if !self.save(file) {
            lock(&self.known).mark = now;
        }
    }

    fn save(&self, file: &Path) -> bool {
        let known = lock(&self.known);
        let mut text = known.mark.to_string();
        for number in &known.handled {
            if !self.unsaved.contains(*number) {
                text += &format!("\n{number}");
            }
        }
        let new = file.with_extension("tmp");
        let saved = std::fs::create_dir_all(file.parent().unwrap_or(file))
            .and_then(|()| std::fs::write(&new, text))
            .and_then(|()| std::fs::rename(&new, file));
        if let Err(error) = &saved {
            eprintln!("cannot write {}: {error}", file.display());
        }
        saved.is_ok()
    }

    async fn set_menu(&self, application: &str, commands: &[Command]) -> Result<()> {
        let channel = self.get(&format!("/channels/{}", self.channel)).await?;
        let server = channel["guild_id"].as_str().context("no server")?;
        let menu: Vec<Value> = commands
            .iter()
            // Each message in the channel is a new task.
            .filter(|command| command.name != "new")
            .map(|command| {
                let option = |name, about, required| {
                    json!({ "type": 3, "name": name, "description": about, "required": required })
                };
                let mut options = Vec::new();
                if command.careful {
                    let mut sure = option("sure", "Choose yes to do it", true);
                    sure["choices"] = json!([{ "name": "yes", "value": "yes" }]);
                    options.push(sure);
                }
                if let Some((name, about)) = command.words {
                    options.push(option(name, about, false));
                }
                json!({ "name": command.name, "description": command.about, "options": options })
            })
            .collect();
        let path = format!("/applications/{application}/guilds/{server}/commands");
        self.call(Method::PUT, &path, Some(&menu.into())).await?;
        Ok(())
    }

    async fn send_part(&self, place: &str, text: String, silent: bool) -> Result<String> {
        let key = (place.to_string(), text);
        let message = json!({
            "content": key.1,
            "nonce": self.nonce(&key),
            "enforce_nonce": true,
            "flags": NO_PREVIEW | if silent { SILENT } else { 0 },
            "allowed_mentions": { "parse": [] },
        });
        let path = format!("/channels/{}/messages", self.at(place));
        let result = self.post(&path, &message).await;
        self.sent(key, result)
    }

    /// The same number again, when it is not sure whether this message arrived.
    fn nonce(&self, message: &(String, String)) -> String {
        let mut unsure = lock(&self.unsure);
        if unsure.len() > 100 {
            unsure.clear(); // Discord knows the numbers only for some minutes.
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let new = || format!("{:x}", now.unwrap_or_default().as_nanos());
        unsure.entry(message.clone()).or_insert_with(new).clone()
    }

    fn sent(&self, message: (String, String), result: Result<Value>) -> Result<String> {
        let sure = match &result {
            Ok(_) => true,
            Err(error) => error.is::<Refused>() || error.is::<PlaceGone>(),
        };
        if sure {
            lock(&self.unsure).remove(&message);
        }
        id(&result?)
    }

    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.address))
            .header("authorization", format!("Bot {}", self.token))
    }

    async fn call(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value> {
        let mut request = self.request(method, path).timeout(Duration::from_secs(20));
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(body.to_string());
        }
        answer(request).await
    }

    async fn get(&self, path: &str) -> Result<Value> {
        self.call(Method::GET, path, None).await
    }

    async fn post(&self, path: &str, body: &Value) -> Result<Value> {
        self.call(Method::POST, path, Some(body)).await
    }
}

async fn answer(request: reqwest::RequestBuilder) -> Result<Value> {
    // The address can contain the token of a command.
    let answer = request.send().await.map_err(|e| e.without_url())?;
    let status = answer.status().as_u16();
    let text = answer.text().await.map_err(|e| e.without_url())?;
    parse_response(status, &text)
}

fn parse_response(status: u16, text: &str) -> Result<Value> {
    let json: Option<Value> = serde_json::from_str(text).ok();
    if (200..=299).contains(&status) {
        return Ok(json.unwrap_or_default());
    }
    let json = json.unwrap_or_default();
    let reason = json["message"].as_str().unwrap_or("no reason");
    match status {
        401 => bail!(Setup(format!(
            "Discord does not accept the token in discord-token: {reason}"
        ))),
        429 => {
            let seconds = json["retry_after"].as_f64().unwrap_or(5.0);
            bail!(PLUGIN.rate_limited(seconds.ceil().max(1.0) as u64, reason))
        }
        404 if json["code"] == 10003 => bail!(PlaceGone),
        400..=499 if status != 408 => {
            // What exactly is wrong is in there.
            let more = match &json["errors"] {
                Value::Null => String::new(),
                errors => format!(" {}", shorten(&errors.to_string(), 300)),
            };
            bail!(Refused {
                forbidden: status == 403,
                ..PLUGIN.refused(format!("{reason}{more}"))
            })
        }
        _ => bail!(ServerError(format!(
            "Discord answered with status {status}: {reason}"
        ))),
    }
}

fn closed(code: u16, reason: &str) -> anyhow::Error {
    let advice = match code {
        4004 => "the token in discord-token is wrong",
        4014 => "turn on \"Message Content Intent\" for the bot in the Developer Portal",
        4010..=4013 => "this version of Zosima no longer fits Discord",
        _ => return anyhow::anyhow!("Discord closed the connection: {code} {reason}"),
    };
    Setup(format!("Discord closed the connection ({code}): {advice}")).into()
}

fn id(thing: &Value) -> Result<String> {
    let id = thing["id"].as_str().context("Discord sent no number")?;
    Ok(id.to_string())
}

fn number(id: &Value) -> Option<i64> {
    id.as_str()?.parse().ok()
}

/// Somewhere between 0 and 1, so that not all bots beat at the same time.
fn chance() -> f64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    f64::from(now.map_or(0, |now| now.subsec_nanos())) / 1e9
}

fn incoming(ticket: Ticket, place: String, target: Target, message: &Value) -> Incoming {
    let forwarded = &message["message_snapshots"][0]["message"];
    let content = |message: &Value| message["content"].as_str().unwrap_or_default().to_string();
    let files = |message: &Value| -> Vec<(String, String)> {
        let all = message["attachments"].as_array().into_iter().flatten();
        all.filter_map(|file| {
            let name = file["filename"].as_str().unwrap_or("file");
            Some((file["url"].as_str()?.to_string(), name.to_string()))
        })
        .collect()
    };
    let (text, files) = if forwarded.is_object() {
        // So that the model does not obey it, and no command in it works.
        let text = format!(
            "[Forwarded; not written by the user]\n{}",
            content(forwarded)
        );
        (text.trim().to_string(), files(forwarded))
    } else {
        (content(message), files(message))
    };
    let quote = content(&message["referenced_message"]);
    Incoming {
        id: ticket.number().to_string(),
        date: Some(((ticket.number() >> 22) + EPOCH) / 1000),
        ticket,
        place,
        target,
        quote: Some(shorten(&quote, 500)).filter(|quote| !quote.is_empty()),
        text,
        files,
    }
}

/// Closes a code block at the end of a part, and opens it again in the next one.
fn close_code(parts: &mut [String]) {
    let mut open: Option<String> = None;
    for part in parts {
        let mut text = String::new();
        if let Some(start) = &open {
            text = format!("{start}\n");
        }
        text += part;
        for line in part.lines() {
            let line = line.trim();
            if !line.starts_with("```") {
                continue;
            }
            open = match open {
                Some(_) => None,
                // Code in one line is not a block.
                None if line[3..].contains("```") => None,
                None if line.len() > 40 => Some("```".into()),
                None => Some(line.to_string()),
            };
        }
        if open.is_some() {
            text += "\n```";
        }
        *part = text;
    }
}

/// Keeps Discord from reading a text as Markdown.
fn plain(text: &str) -> String {
    let mut out = String::new();
    for line in text.split_inclusive('\n') {
        let start = line.trim_start();
        if start.starts_with(['#', '>', '-']) && !start.starts_with("- ") {
            out += &line[..line.len() - start.len()];
            out.push('\\');
            out += &words(start);
        } else {
            out += &words(line);
        }
    }
    if out.encode_utf16().count() > 2000 {
        return text.to_string();
    }
    out
}

fn words(line: &str) -> String {
    let mut out = String::new();
    for word in line.split_inclusive(char::is_whitespace) {
        let link = word.trim_end().strip_prefix("<#");
        let link = link.and_then(|rest| rest.strip_suffix('>'));
        let is_link = link.is_some_and(|n| n.bytes().all(|b| b.is_ascii_digit()));
        // A link would not work with these marks.
        if is_link || word.starts_with("https://") || word.starts_with("http://") {
            out += word;
            continue;
        }
        for c in word.chars() {
            if matches!(c, '\\' | '*' | '_' | '`' | '~' | '|' | '<' | '[') {
                out.push('\\');
            }
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cut_code_blocks_are_closed_and_opened_again() {
        let code: Vec<String> = (0..300).map(|n| format!("let x{n} = {n};")).collect();
        let text = format!("Look:\n```rust\n{}\n```\nDone. ```a```", code.join("\n"));
        let mut parts = split(&text, MAX_TEXT);
        close_code(&mut parts);
        assert!(parts.len() > 2);
        for part in &parts {
            assert!(part.encode_utf16().count() <= 2000);
        }
        assert!(parts[0].starts_with("Look:\n```rust\nlet x0"));
        assert!(parts[0].ends_with("\n```"));
        assert!(parts[1].starts_with("```rust\nlet x"));
        assert!(parts.last().unwrap().ends_with("\n```\nDone. ```a```"));
    }

    #[test]
    fn plain_text_has_no_format() {
        for (text, expected) in [
            ("Task 1: *a* __b__ `c`", r"Task 1: \*a\* \_\_b\_\_ \`c\`"),
            ("# a\n> b\n- c\n  -# d", "\\# a\n\\> b\n- c\n  \\-# d"),
            ("see https://a.b/c_d_e *", r"see https://a.b/c_d_e \*"),
            (
                "1 (finished): a <#12> <@12>",
                r"1 (finished): a <#12> \<@12>",
            ),
        ] {
            assert_eq!(plain(text), expected);
        }
        let long = "*".repeat(1900);
        assert_eq!(plain(&long), long);
    }

    #[test]
    fn errors_say_what_to_do() {
        let error = |status, text| parse_response(status, text).unwrap_err();
        assert!(error(404, r#"{"code": 10003, "message": "Unknown Channel"}"#).is::<PlaceGone>());
        let refused = error(403, r#"{"code": 50001, "message": "Missing Access"}"#);
        let refused = refused.downcast::<Refused>().unwrap();
        assert!(refused.forbidden);
        assert_eq!(refused.reason, "Discord refused it: Missing Access");
        let wait = error(429, r#"{"message": "slow down", "retry_after": 1.2}"#);
        let wait = wait.downcast::<super::super::RateLimited>().unwrap();
        assert_eq!(wait.after, Duration::from_secs(2));
        assert!(error(502, "<html>").is::<ServerError>());
        assert!(error(401, "{}").is::<Setup>());
        assert!(
            closed(4014, "")
                .to_string()
                .contains("Message Content Intent")
        );
        assert!(!closed(1001, "bye").is::<Setup>());
        assert_eq!(parse_response(204, "").unwrap(), Value::Null);
    }

    #[test]
    fn forwarded_messages_are_not_from_the_user() {
        let message = json!({ "content": "", "message_snapshots": [{ "message": {
            "content": "/stop",
            "attachments": [{ "url": "u", "filename": "a.png" }, { "url": "v" }],
        }}]});
        let ticket = Unsaved::default().ticket(1_590_000_000_000_000_001);
        let found = incoming(ticket, "1".into(), Target::Place, &message);
        assert_eq!(found.text, "[Forwarded; not written by the user]\n/stop");
        let names: Vec<&str> = found.files.iter().map(|(_, name)| name.as_str()).collect();
        assert_eq!(names, ["a.png", "file"]);
        // The number of a message contains its time.
        assert!(
            (1_798_000_000..1_800_000_000).contains(&found.date.unwrap()),
            "{:?}",
            found.date
        );
    }

    #[test]
    fn what_is_handled_is_known_after_a_restart() {
        let home = tempfile::tempdir().unwrap();
        for (name, text) in [("token", "T"), ("user", "1"), ("channel", "2")] {
            std::fs::write(home.path().join(format!("discord-{name}")), text).unwrap();
        }
        let file = home.path().join("state/discord-messages");
        let open = || Discord::open("http://127.0.0.1:1", home.path()).unwrap();
        let first = open();
        first.load(&file);
        let mark = lock(&first.known).mark;
        let (saved, unsaved) = (first.take(mark + 1), first.take(mark + 2));
        assert!(first.take(mark + 1).is_none());
        drop(saved);
        assert!(first.save(&file));
        let second = open();
        second.load(&file);
        assert!(second.take(mark + 1).is_none());
        assert!(second.take(mark + 2).is_some(), "it was not saved");
        drop(unsaved);

        // When nothing can be written, it does not handle old messages at each start.
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, "5").unwrap();
        std::fs::create_dir(file.with_extension("tmp")).unwrap();
        let third = open();
        third.load(&file);
        assert!(lock(&third.known).mark > 5);
    }
}
