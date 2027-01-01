//! Telegram: only what Zosima needs of its Bot API. The chat with the user is one
//! place, so a message goes to the newest task or is a reply.

use super::{
    Core, HOME, Incoming, Platform, Plugin, RateLimited, Refused, ServerError, Style, Unsaved,
};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use reqwest::multipart::{Form, Part};
use rustix::fs::OFlags;
use serde_json::{Value, json};
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use zosima::history::Target;
use zosima::tools::media_type_bytes;

/// Telegram's limit is 4096. Counted in UTF-16, as Telegram does.
const MAX_TEXT: usize = 4000;
/// Telegram's limit for a text with Markdown is 32768.
const MAX_MARKDOWN: usize = 30_000;
const MAX_PHOTO: u64 = 10_000_000;
const MAX_FILE: u64 = 50_000_000;
/// Telegram Bot API file download limit (20 MiB).
const MAX_DOWNLOAD: u64 = 20 * 1024 * 1024;
/// How long Telegram waits for a new message before it answers with nothing.
const LONG_POLL: u64 = 50;

pub const PLUGIN: Plugin = Plugin {
    name: "telegram",
    title: "Telegram",
    settings: &[ADDRESS],
    help: "  telegram-token  from @BotFather
  telegram-user   the number of the only account that may use the bot",
    open: |folder| {
        let address = crate::setting(ADDRESS, "https://api.telegram.org");
        Ok(Arc::new(Telegram::open(&address, folder)?))
    },
};

/// The tests have their own Telegram.
const ADDRESS: &str = "ZOSIMA_TELEGRAM";

struct Telegram {
    http: reqwest::Client,
    address: String,
    token: String,
    /// The only account that may use the bot.
    user: Option<i64>,
    /// The updates with messages that are not saved yet.
    unsaved: Unsaved,
}

/// Something that happened in the chat.
struct Update {
    number: i64,
    /// Missing when the update is not a message from the user.
    message: Option<Message>,
}

struct Message {
    id: i64,
    /// Unix timestamp in seconds from Telegram, when present.
    date: Option<i64>,
    reply_to: Option<i64>,
    /// Quoted excerpt or shortened text of the message being replied to.
    quote: Option<String>,
    text: String,
    /// Telegram's number for a file, and a name for it.
    file: Option<(String, String)>,
}

/// Telegram refused a request, and would refuse it again.
fn refused(reason: impl std::fmt::Display) -> Refused {
    Refused {
        reason: format!("Telegram refused it: {reason}"),
        forbidden: false,
    }
}

fn rate_limited(seconds: u64, reason: &str) -> RateLimited {
    RateLimited {
        after: Duration::from_secs(seconds),
        reason: format!("Telegram asked us to wait {seconds} s: {reason}"),
    }
}

#[async_trait]
impl Platform for Telegram {
    fn plugin(&self) -> &'static Plugin {
        &PLUGIN
    }

    fn advice(&self) -> &'static str {
        include_str!("telegram.md")
    }

    fn usage(&self) -> &'static str {
        "A message goes to the newest task, also while I work on it or when it is finished. To \
         reach another task, reply to one of its messages."
    }

    async fn listen(&self, core: &dyn Core) {
        let mut commands_ok = match self.set_commands(core.commands()).await {
            Ok(()) => {
                core.works(true);
                true
            }
            Err(error) => {
                eprintln!("Telegram: {error:#}");
                false
            }
        };
        let mut next = 0;
        let mut failures = 0;
        loop {
            // Telegram keeps the messages that are not saved yet.
            let unsaved = self.unsaved.first();
            let first = unsaved.unwrap_or(next);
            let wait = unsaved.is_none() && failures == 0 && commands_ok;
            match self.updates(first, wait).await {
                Ok(updates) => {
                    failures = 0;
                    core.works(true);
                    if !commands_ok {
                        commands_ok = true;
                        if let Err(error) = self.set_commands(core.commands()).await {
                            eprintln!("Telegram: {error:#}");
                        }
                    }
                    if updates.is_empty() && unsaved.is_none() {
                        // Telegram confirmed everything before `next` and had nothing new.
                        // Reset to 0 so a new random lower `update_id` after >7 idle days
                        // is still received.
                        next = 0;
                    }
                    for update in updates {
                        if update.number < next {
                            continue;
                        }
                        next = update.number + 1;
                        if let Some(message) = update.message {
                            core.handle(self.incoming(update.number, message)).await;
                        }
                    }
                }
                Err(error) => {
                    eprintln!("Telegram: {error:#}");
                    if let Some(rate) = error.downcast_ref::<RateLimited>() {
                        tokio::time::sleep(rate.after).await;
                        continue;
                    }
                    core.works(false);
                    failures += 1;
                    tokio::time::sleep(crate::serve::wait_after(failures)).await;
                }
            }
            if self.unsaved.first().is_some() {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                    _ = self.unsaved.changed() => {}
                }
            }
        }
    }

    async fn confirm(&self, number: i64) {
        // Telegram confirms all updates before one, so an earlier one would be lost.
        if self.unsaved.first().is_some_and(|first| first < number) {
            return;
        }
        let confirm = self.call_with_timeout(
            "getUpdates",
            json!({
                "offset": number + 1,
                "limit": 1,
                "timeout": 0,
                "allowed_updates": ["message"],
            }),
            Duration::from_secs(3),
        );
        if let Err(error) = confirm.await {
            eprintln!("Telegram: {error:#}");
        }
    }

    /// There is only one chat.
    async fn open(&self, _title: &str, _message: Option<&str>) -> Result<String> {
        Ok(HOME.into())
    }

    /// Sends Markdown, or plain text in parts if Telegram refuses the format.
    async fn send(
        &self,
        _place: &str,
        text: &str,
        style: Style,
        skip: usize,
    ) -> (Vec<String>, Option<anyhow::Error>) {
        let (sent, error) = match style {
            Style::Markdown => self.send_text(text, skip).await,
            Style::Plain | Style::Silent => {
                let parts = split(text);
                let rest = &parts[skip.min(parts.len())..];
                self.send_parts(rest, style == Style::Silent).await
            }
        };
        (sent.iter().map(i64::to_string).collect(), error)
    }

    /// Sends a file in the way that Telegram shows best. If Telegram refuses that,
    /// tries simpler ways down to a normal document. Reads the file once up front.
    async fn send_file(&self, _place: &str, path: &Path) -> Result<String> {
        let owned = path.to_path_buf();
        let (content, kind) =
            tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, Option<&'static str>)> {
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(OFlags::NONBLOCK.bits() as i32)
                    .open(&owned)
                    .map_err(|error| unreadable(&owned, error))?;
                let meta = file.metadata().map_err(|error| unreadable(&owned, error))?;
                if !meta.is_file() {
                    bail!(refused(format!("{}: not a regular file", owned.display())));
                }
                if meta.len() > MAX_FILE {
                    bail!(refused("the file is larger than 50 MB"));
                }
                let mut content = Vec::with_capacity(meta.len() as usize);
                file.take(MAX_FILE + 1)
                    .read_to_end(&mut content)
                    .map_err(|error| unreadable(&owned, error))?;
                if content.len() as u64 > MAX_FILE {
                    bail!(refused("the file is larger than 50 MB"));
                }
                let kind = media_type_bytes(&content, &owned);
                Ok((content, kind))
            })
            .await
            .context("reading file failed")??;
        let methods = upload_methods(kind, content.len() as u64);
        let name = path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let mut iter = methods.iter().peekable();
        while let Some(&(method, field)) = iter.next() {
            if iter.peek().is_none() {
                return Ok(self
                    .upload(&name, content, method, field)
                    .await?
                    .to_string());
            }
            match self.upload(&name, content.clone(), method, field).await {
                Ok(id) => return Ok(id.to_string()),
                Err(error)
                    if error
                        .downcast_ref::<Refused>()
                        .is_some_and(|r| !r.forbidden) =>
                {
                    let next = iter.peek().map_or("sendDocument", |(m, _)| *m);
                    eprintln!("{method} refused, trying {next}: {error:#}");
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("upload_methods is never empty")
    }

    async fn edit(&self, _place: &str, message: &str, text: &str) -> Result<()> {
        let message: i64 = message.parse().context("no number of Telegram")?;
        let text = split(text).swap_remove(0);
        let arguments = json!({
            "chat_id": self.user()?,
            "message_id": message,
            "text": text,
            "link_preview_options": { "is_disabled": true },
        });
        self.call("editMessageText", arguments).await?;
        Ok(())
    }

    async fn typing(&self, _place: &str) -> Result<()> {
        let arguments = json!({ "chat_id": self.user()?, "action": "typing" });
        self.call("sendChatAction", arguments).await?;
        Ok(())
    }

    async fn download(&self, file: &str) -> Result<Vec<u8>> {
        let result = self.fetch(file).await;
        result.map_err(|error| match error.downcast::<Refused>() {
            Ok(refused) => anyhow!(Refused {
                reason: format!("{}. The limit is 20 MB", refused.reason),
                ..refused
            }),
            Err(error) => error,
        })
    }

    async fn check(&self) -> Result<()> {
        self.call_with_timeout("getMe", json!({}), Duration::from_secs(10))
            .await?;
        Ok(())
    }
}

impl Telegram {
    /// Reads `telegram-token` and `telegram-user` in `folder`.
    fn open(address: &str, folder: &Path) -> Result<Self> {
        let token = folder.join("telegram-token");
        let token = std::fs::read_to_string(&token)
            .with_context(|| format!("cannot read the bot's token in {}", token.display()))?;
        let user_path = folder.join("telegram-user");
        let user = match std::fs::read_to_string(&user_path) {
            Ok(text) => Some(
                text.trim()
                    .parse()
                    .context("telegram-user must contain only the number of your account")?,
            ),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(error).with_context(|| format!("cannot read {}", user_path.display()));
            }
        };
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent("zosima")
                .connect_timeout(Duration::from_secs(10))
                .build()?,
            address: address.to_string(),
            token: token.trim().to_string(),
            user,
            unsaved: Unsaved::default(),
        })
    }

    async fn call(&self, method: &str, arguments: Value) -> Result<Value> {
        self.call_with_timeout(method, arguments, Duration::from_secs(30))
            .await
    }

    async fn call_with_timeout(
        &self,
        method: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<Value> {
        let request = self
            .http
            .post(format!("{}/bot{}/{method}", self.address, self.token))
            .header("content-type", "application/json")
            .body(arguments.to_string())
            .timeout(timeout);
        answer(request).await
    }

    /// Everything new from `first` on. Telegram forgets what comes before it.
    async fn updates(&self, first: i64, wait: bool) -> Result<Vec<Update>> {
        let timeout = if wait {
            Duration::from_secs(LONG_POLL + 20)
        } else {
            Duration::from_secs(15)
        };
        let updates = self
            .call_with_timeout(
                "getUpdates",
                json!({
                    "offset": first,
                    "timeout": if wait { LONG_POLL } else { 0 },
                    "allowed_updates": ["message"],
                }),
                timeout,
            )
            .await?;
        let updates = updates.as_array().context("no list of updates")?;
        updates
            .iter()
            .map(|update| {
                Ok(Update {
                    number: update["update_id"].as_i64().context("no update number")?,
                    message: self.message(&update["message"]),
                })
            })
            .collect()
    }

    fn incoming(&self, number: i64, message: Message) -> Incoming {
        Incoming {
            ticket: self.unsaved.ticket(number),
            id: message.id.to_string(),
            place: HOME.into(),
            target: match message.reply_to {
                Some(id) => Target::Reply(id.to_string()),
                None => Target::Newest,
            },
            date: message.date,
            quote: message.quote,
            text: without_bot(&message.text),
            file: message.file,
        }
    }

    /// Nothing, if it is not from the user in their private chat.
    fn message(&self, message: &Value) -> Option<Message> {
        let from = message["from"]["id"].as_i64()?;
        if self.user != Some(from) || message["chat"]["id"].as_i64() != Some(from) {
            eprintln!("ignored a message from the Telegram account {from}");
            return None;
        }
        let text = message["text"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or(message["caption"].as_str());
        let sticker = match &message["sticker"] {
            sticker if sticker["is_video"] == true => "sticker.webm",
            sticker if sticker["is_animated"] == true => "sticker.tgs",
            _ => "sticker.webp",
        };
        let kinds = [
            // Before the document, because Telegram sends an animation as both.
            ("animation", "animation.mp4"),
            ("document", "file"),
            ("video", "video.mp4"),
            ("audio", "audio.mp3"),
            ("voice", "voice.ogg"),
            ("video_note", "video.mp4"),
            ("sticker", sticker),
        ];
        let mut file = kinds
            .into_iter()
            .map(|(kind, name)| (&message[kind], name))
            .find(|(file, _)| file.is_object());
        // The last one of the sizes is the largest.
        if let Some(photo) = message["photo"].as_array().and_then(|sizes| sizes.last()) {
            file = Some((photo, "photo.jpg"));
        }
        let quote = message["quote"]["text"]
            .as_str()
            .or_else(|| message["reply_to_message"]["text"].as_str())
            .or_else(|| message["reply_to_message"]["caption"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| shorten_quote(s, 500));
        let mut text = text.unwrap_or_default().to_string();
        if (!text.is_empty() || file.is_some())
            && let Some(who) = self.forwarded_from(message)
        {
            text = if text.is_empty() {
                format!("[Forwarded from {who}; not written by the user]")
            } else {
                format!("[Forwarded from {who}; not written by the user]\n{text}")
            };
        }
        Some(Message {
            id: message["message_id"].as_i64()?,
            date: message["date"].as_i64(),
            reply_to: message["reply_to_message"]["message_id"].as_i64(),
            quote,
            text,
            file: file.and_then(|(file, name)| {
                let name = file["file_name"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(name);
                Some((file["file_id"].as_str()?.to_string(), name.to_string()))
            }),
        })
    }

    /// Returns a display name when `message` was forwarded from someone other than
    /// the user themselves, so the model does not treat forwarded text as user
    /// instructions and forwarded `/commands` do not execute.
    fn forwarded_from(&self, message: &Value) -> Option<String> {
        let origin = message["forward_origin"].as_object()?;
        if self.user.is_some()
            && origin.get("sender_user").and_then(|u| u["id"].as_i64()) == self.user
        {
            return None;
        }
        let name = origin
            .get("sender_user")
            .and_then(|u| {
                let first = u["first_name"].as_str().unwrap_or_default().trim();
                let last = u["last_name"].as_str().unwrap_or_default().trim();
                match (first.is_empty(), last.is_empty()) {
                    (false, false) => Some(format!("{first} {last}")),
                    (false, true) => Some(first.to_string()),
                    (true, false) => Some(last.to_string()),
                    (true, true) => u["username"].as_str().map(str::to_string),
                }
            })
            .or_else(|| {
                origin
                    .get("sender_user_name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .or_else(|| {
                origin
                    .get("sender_chat")
                    .and_then(|c| c["title"].as_str())
                    .map(str::to_string)
            })
            .or_else(|| {
                origin
                    .get("chat")
                    .and_then(|c| c["title"].as_str())
                    .map(str::to_string)
            })
            .map(|s| shorten_quote(&s.replace(['[', ']'], ""), 100))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "someone else".into());
        Some(name)
    }

    fn user(&self) -> Result<i64> {
        self.user
            .ok_or_else(|| anyhow!("the file telegram-user does not exist yet"))
    }

    /// Sends plain-text chunks sequentially and returns every message ID delivered
    /// so far alongside any error, so callers can resume at the failed chunk without
    /// duplicating earlier parts.
    async fn send_parts(
        &self,
        parts: &[String],
        silent: bool,
    ) -> (Vec<i64>, Option<anyhow::Error>) {
        let mut sent = Vec::new();
        for part in parts {
            let mut attempt = 0u32;
            let mut rate_limits = 0u32;
            let message = loop {
                let chat_id = match self.user() {
                    Ok(id) => id,
                    Err(error) => return (sent, Some(error)),
                };
                match self
                    .call(
                        "sendMessage",
                        json!({
                            "chat_id": chat_id,
                            "text": part,
                            "disable_notification": silent,
                            "link_preview_options": { "is_disabled": true },
                        }),
                    )
                    .await
                {
                    Ok(message) => break message,
                    // Short internal retries after an earlier chunk succeeded avoid
                    // churning the caller on brief glitches while bounding loop stalls.
                    Err(error)
                        if !sent.is_empty()
                            && rate_limits < 3
                            && error
                                .downcast_ref::<RateLimited>()
                                .is_some_and(|r| r.after <= Duration::from_secs(15)) =>
                    {
                        rate_limits += 1;
                        let wait = error.downcast_ref::<RateLimited>().unwrap().after;
                        eprintln!("Telegram (part {}): {error:#}", sent.len() + 1);
                        tokio::time::sleep(wait).await;
                    }
                    Err(error)
                        if !sent.is_empty()
                            && !error.is::<Refused>()
                            && !error.is::<RateLimited>()
                            && attempt < 3 =>
                    {
                        attempt += 1;
                        eprintln!("Telegram (part {}): {error:#}", sent.len() + 1);
                        let secs = 1u64 << (attempt - 1);
                        tokio::time::sleep(Duration::from_secs(secs)).await;
                    }
                    Err(error) => return (sent, Some(error)),
                }
            };
            match message["message_id"].as_i64().context("no number") {
                Ok(id) => sent.push(id),
                Err(error) => return (sent, Some(error)),
            }
        }
        (sent, None)
    }

    /// Sends Markdown (when `skip_parts == 0`), falling back to plain text chunks if
    /// Telegram refuses the formatting. Returns every delivered message ID alongside
    /// any error so callers can resume at `skip_parts + delivered`.
    async fn send_text(&self, text: &str, skip_parts: usize) -> (Vec<i64>, Option<anyhow::Error>) {
        if skip_parts == 0 {
            let markdown = markdown(text);
            if !markdown.is_empty() && markdown.encode_utf16().count() <= MAX_MARKDOWN {
                let chat_id = match self.user() {
                    Ok(id) => id,
                    Err(error) => return (Vec::new(), Some(error)),
                };
                let arguments = json!({
                    "chat_id": chat_id,
                    "rich_message": { "markdown": markdown },
                });
                match self.call("sendRichMessage", arguments).await {
                    Ok(message) => {
                        return match message["message_id"].as_i64().context("no number") {
                            Ok(id) => (vec![id], None),
                            Err(error) => (Vec::new(), Some(error)),
                        };
                    }
                    Err(error)
                        if error
                            .downcast_ref::<Refused>()
                            .is_some_and(|r| !r.forbidden) =>
                    {
                        eprintln!("sent without format: {error:#}");
                    }
                    Err(error) => return (Vec::new(), Some(error)),
                }
            }
        }
        let parts = split(text);
        let rest = &parts[skip_parts.min(parts.len())..];
        self.send_parts(rest, false).await
    }

    async fn set_commands(&self, commands: &[(&str, &str)]) -> Result<()> {
        let commands: Vec<Value> = commands
            .iter()
            .map(|(name, text)| json!({ "command": name, "description": text }))
            .collect();
        self.call("setMyCommands", json!({ "commands": commands }))
            .await?;
        Ok(())
    }

    async fn fetch(&self, file: &str) -> Result<Vec<u8>> {
        let file = self.call("getFile", json!({ "file_id": file })).await?;
        if let Some(size) = file["file_size"].as_u64()
            && size > MAX_DOWNLOAD
        {
            bail!(refused("the file is larger than 20 MB"));
        }
        let path = file["file_path"].as_str().context("no path")?;
        let request = self
            .http
            .get(format!("{}/file/bot{}/{path}", self.address, self.token))
            .timeout(Duration::from_secs(60));
        // The address contains the token.
        let mut answer = request.send().await.map_err(|e| e.without_url())?;
        let status = answer.status().as_u16();
        if status == 429 {
            let seconds = answer
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(5)
                .max(1);
            bail!(rate_limited(seconds, "Too Many Requests"));
        }
        if (400..=499).contains(&status) && !matches!(status, 401 | 408 | 409 | 429) {
            bail!(Refused {
                forbidden: status == 403,
                ..refused(format!("HTTP {status}"))
            });
        }
        if !(200..=299).contains(&status) {
            bail!(ServerError(format!(
                "Telegram file download answered with status {status}"
            )));
        }
        if let Some(length) = answer.content_length()
            && length > MAX_DOWNLOAD
        {
            bail!(refused("the file is larger than 20 MB"));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = answer.chunk().await.map_err(|e| e.without_url())? {
            if bytes.len() as u64 + chunk.len() as u64 > MAX_DOWNLOAD {
                bail!(refused("the file is larger than 20 MB"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    async fn upload(
        &self,
        name: &str,
        content: Vec<u8>,
        method: &str,
        field: &'static str,
    ) -> Result<i64> {
        let part = Part::bytes(content).file_name(name.to_string());
        let form = Form::new()
            .text("chat_id", self.user()?.to_string())
            .part(field, part);
        let request = self
            .http
            .post(format!("{}/bot{}/{method}", self.address, self.token))
            .multipart(form)
            .timeout(Duration::from_secs(600));
        let message = answer(request).await?;
        message["message_id"].as_i64().context("no number")
    }
}

fn unreadable(path: &Path, error: std::io::Error) -> Refused {
    refused(format!("{}: {error}", path.display()))
}

/// The methods to try for this type of file, from richest to plain document.
fn upload_methods(kind: Option<&str>, size: u64) -> &'static [(&'static str, &'static str)] {
    match kind.unwrap_or_default() {
        "image/gif" => &[("sendAnimation", "animation"), ("sendDocument", "document")],
        kind if kind.starts_with("image/") && size <= MAX_PHOTO => {
            &[("sendPhoto", "photo"), ("sendDocument", "document")]
        }
        "audio/ogg" => &[
            ("sendVoice", "voice"),
            ("sendAudio", "audio"),
            ("sendDocument", "document"),
        ],
        kind if kind.starts_with("audio/") => {
            &[("sendAudio", "audio"), ("sendDocument", "document")]
        }
        kind if kind.starts_with("video/") => {
            &[("sendVideo", "video"), ("sendDocument", "document")]
        }
        _ => &[("sendDocument", "document")],
    }
}

async fn answer(request: reqwest::RequestBuilder) -> Result<Value> {
    // The address contains the token, so it must not be in an error.
    let answer = request.send().await.map_err(|e| e.without_url())?;
    let status = answer.status().as_u16();
    let text = answer.text().await.map_err(|e| e.without_url())?;
    parse_response(status, &text)
}

fn parse_response(status: u16, text: &str) -> Result<Value> {
    let mut json: Value = serde_json::from_str(text).map_err(|_| {
        ServerError(format!(
            "Telegram answered with status {status} and no JSON"
        ))
    })?;
    if json["ok"] == true {
        return Ok(json["result"].take());
    }
    let reason = json["description"].as_str().unwrap_or("no reason");
    if status == 429 || json["parameters"]["retry_after"].is_u64() {
        let seconds = json["parameters"]["retry_after"]
            .as_u64()
            .unwrap_or(5)
            .max(1);
        bail!(rate_limited(seconds, reason));
    }
    match status {
        400..=499 if !matches!(status, 401 | 408 | 409 | 429) => bail!(Refused {
            forbidden: status == 403,
            ..refused(reason)
        }),
        _ => bail!(ServerError(format!(
            "Telegram answered with status {status}: {reason}"
        ))),
    }
}

/// Telegram's Markdown differs from what models write: it drops `<String>` as an unknown tag, reads
/// `$5 and $6` as a formula, and joins lines. It also refuses pictures from the web.
fn markdown(text: &str) -> String {
    let mut out = String::new();
    let mut fence: Option<(u8, usize)> = None;
    for line in text.trim().lines() {
        let start = line.trim();
        let mark = fence_mark(start);
        if let Some((ch, len)) = fence {
            out.push_str(line);
            if let Some((mch, mlen)) = mark
                && mch == ch
                && mlen >= len
                && start.len() == mlen
            {
                fence = None;
            }
        } else if let Some((ch, len)) = mark
            && len >= 3
            && (ch == b'~' || !start[len..].contains('`'))
        {
            out.push_str(line);
            fence = Some((ch, len));
        } else if !start.is_empty() {
            escape(line, &mut out);
            // Keeps the end of the line.
            out.push_str("  ");
        }
        out.push('\n');
    }
    out
}

/// A leading run of `` ` `` or `~` characters of a single kind.
fn fence_mark(start: &str) -> Option<(u8, usize)> {
    let first = *start.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let len = start.bytes().take_while(|&b| b == first).count();
    Some((first, len))
}

/// Escapes one line, but not the code in it.
fn escape(line: &str, out: &mut String) {
    let mut rest = line;
    while let Some(at) = rest.find(['`', '<', '$', '!']) {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let mut length = 1;
        let escaped = out.bytes().rev().take_while(|&b| b == b'\\').count() % 2 == 1;
        match rest.as_bytes()[0] {
            b'`' if !escaped => {
                length = rest.len() - rest.trim_start_matches('`').len();
                let (ticks, code) = rest.split_at(length);
                let end = code.match_indices(ticks).find(|(at, _)| {
                    !code[..*at].ends_with('`') && !code[at + length..].starts_with('`')
                });
                if let Some((at, _)) = end {
                    length = at + 2 * length;
                }
                out.push_str(&rest[..length]);
            }
            b'<' if !escaped && rest.starts_with("<br>") => out.push('<'),
            b'<' => {
                if escaped {
                    out.pop();
                }
                out.push_str("&lt;");
            }
            b'$' if !escaped => out.push_str("\\$"),
            // A picture becomes a link.
            b'!' if !escaped && rest.starts_with("![") => {}
            _ => out.push_str(&rest[..1]),
        }
        rest = &rest[length..];
    }
    out.push_str(rest);
}

/// Telegram may add the name of the bot to a command: /stop@name_bot.
fn without_bot(text: &str) -> String {
    let text = text.trim();
    let end = text.find(char::is_whitespace).unwrap_or(text.len());
    let (first, rest) = text.split_at(end);
    match first.split_once('@') {
        Some((name, bot))
            if name.starts_with(['/', '／']) && bot.to_lowercase().ends_with("bot") =>
        {
            format!("{name}{rest}")
        }
        _ => text.to_string(),
    }
}

fn shorten_quote(text: &str, max: usize) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text,
    }
}

/// Cuts a text into parts that Telegram accepts, at the end of a line if possible.
fn split(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut rest = text.trim();
    loop {
        let mut length = 0;
        let end = rest.char_indices().find(|(_, c)| {
            length += c.len_utf16();
            length > MAX_TEXT
        });
        let Some((end, _)) = end else { break };
        let line = rest[..end].rfind('\n').filter(|n| *n > end / 2);
        let (part, more) = rest.split_at(line.unwrap_or(end));
        if !part.trim().is_empty() {
            parts.push(part.to_string());
        }
        rest = more.trim_start_matches('\n');
    }
    if !rest.trim().is_empty() {
        parts.push(rest.to_string());
    }
    if parts.is_empty() {
        parts.push("(empty)".into());
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepares_markdown() {
        for (text, expected) in [
            ("a **b**\nc\n\n- d", "a **b**  \nc  \n\n- d  \n"),
            (
                "Vec<String> $5 `Vec<T> $x`",
                "Vec&lt;String> \\$5 `Vec<T> $x`  \n",
            ),
            (r"\<a> \$5 \`<b>", "&lt;a> \\$5 \\`&lt;b>  \n"),
            ("``a`<b>`` ` <c>", "``a`<b>`` ` &lt;c>  \n"),
            ("a<br>b! ![c](d)", "a<br>b! [c](d)  \n"),
            (
                "```rust\n<a>\n\n  $5\n```\n<b>",
                "```rust\n<a>\n\n  $5\n```\n&lt;b>  \n",
            ),
            (
                "````\n```\n<a>\n````\n<b>",
                "````\n```\n<a>\n````\n&lt;b>  \n",
            ),
            ("```inline``` <é>", "```inline``` &lt;é>  \n"),
            // Mixed backticks and tildes are not a fence.
            ("``~ <a>\n<b>", "``~ &lt;a>  \n&lt;b>  \n"),
            // Tilde fences allow backticks in the info string and ignore backtick closers.
            (
                "~~~ `tag`\n```\n<a>\n~~~~\n<b>",
                "~~~ `tag`\n```\n<a>\n~~~~\n&lt;b>  \n",
            ),
            // Even backslashes escape the backslash itself, not what follows.
            (
                r"\\$5 \\<a> \![c](d) \<br>",
                concat!(r"\\\$5 \\&lt;a> \![c](d) &lt;br>  ", "\n"),
            ),
        ] {
            assert_eq!(markdown(text), expected);
        }
    }

    #[test]
    fn removes_the_name_of_the_bot() {
        for (text, expected) in [
            ("/stop@my_bot 12", "/stop 12"),
            (" ／new@MyBot\na b", "／new\na b"),
            ("/home/me@host is full", "/home/me@host is full"),
            ("ask @my_bot", "ask @my_bot"),
            ("", ""),
        ] {
            assert_eq!(without_bot(text), expected);
        }
    }

    #[test]
    fn recognizes_files_from_the_user() {
        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: String::new(),
            token: String::new(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };
        let file = json!({ "file_id": "F" });
        for (content, expected) in [
            (
                json!({ "animation": file, "document": file }),
                "animation.mp4",
            ),
            (
                json!({ "animation": { "file_id": "F", "file_name": "cat.mp4" }, "document": file }),
                "cat.mp4",
            ),
            (json!({ "sticker": file }), "sticker.webp"),
            (
                json!({ "sticker": { "file_id": "F", "is_video": true, "is_animated": false } }),
                "sticker.webm",
            ),
            (
                json!({ "sticker": { "file_id": "F", "is_video": false, "is_animated": true } }),
                "sticker.tgs",
            ),
            (
                json!({ "document": { "file_id": "F", "file_name": "" } }),
                "file",
            ),
            (
                json!({ "document": { "file_id": "F", "file_name": "   " } }),
                "file",
            ),
            (json!({ "document": file }), "file"),
            (json!({ "voice": file }), "voice.ogg"),
            (
                json!({ "photo": [{ "file_id": "small" }, file] }),
                "photo.jpg",
            ),
        ] {
            let mut message = content;
            message["message_id"] = 7.into();
            message["from"] = json!({ "id": 1 });
            message["chat"] = json!({ "id": 1 });
            let found = telegram.message(&message).unwrap().file;
            assert_eq!(found, Some(("F".into(), expected.into())), "{message}");
        }
    }

    #[test]
    fn extracts_reply_and_quote_text() {
        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: String::new(),
            token: String::new(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };
        let mut msg = json!({
            "message_id": 2,
            "from": { "id": 1 },
            "chat": { "id": 1 },
            "text": "yes",
            "reply_to_message": { "message_id": 1, "text": "option A\noption B" },
            "quote": { "text": "option B" }
        });
        assert_eq!(
            telegram.message(&msg).unwrap().quote.as_deref(),
            Some("option B")
        );

        msg.as_object_mut().unwrap().remove("quote");
        assert_eq!(
            telegram.message(&msg).unwrap().quote.as_deref(),
            Some("option A option B")
        );

        let long = "x".repeat(600);
        msg["reply_to_message"] = json!({ "message_id": 1, "caption": long });
        let quote = telegram.message(&msg).unwrap().quote.unwrap();
        assert_eq!(quote.chars().count(), 501);
        assert!(quote.ends_with('…'));
    }

    #[test]
    fn chooses_how_to_send_a_file() {
        for (kind, size, expected) in [
            ("image/png", MAX_PHOTO, &["sendPhoto", "sendDocument"][..]),
            ("image/jpeg", 1, &["sendPhoto", "sendDocument"]),
            ("image/webp", 1, &["sendPhoto", "sendDocument"]),
            ("image/png", MAX_PHOTO + 1, &["sendDocument"]),
            (
                "image/gif",
                MAX_PHOTO + 1,
                &["sendAnimation", "sendDocument"],
            ),
            ("audio/ogg", 1, &["sendVoice", "sendAudio", "sendDocument"]),
            ("audio/mpeg", 1, &["sendAudio", "sendDocument"]),
            ("audio/mp4", 1, &["sendAudio", "sendDocument"]),
            ("video/mp4", MAX_FILE, &["sendVideo", "sendDocument"]),
            ("video/webm", 1, &["sendVideo", "sendDocument"]),
            ("application/pdf", 1, &["sendDocument"]),
        ] {
            let names: Vec<&str> = upload_methods(Some(kind), size)
                .iter()
                .map(|(m, _)| *m)
                .collect();
            assert_eq!(names, expected, "{kind}");
        }
        assert_eq!(upload_methods(None, 1)[0].0, "sendDocument");
    }

    #[test]
    fn splits_long_texts() {
        assert_eq!(split(" hello\n"), ["hello"]);
        assert_eq!(split(""), ["(empty)"]);
        assert_eq!(split("   \n\t  "), ["(empty)"]);
        let line = "🦀".repeat(100);
        let text = vec![line.as_str(); 45].join("\n");
        let parts = split(&text);
        assert!(parts.len() > 2);
        assert!(parts.iter().all(|p| p.encode_utf16().count() <= MAX_TEXT));
        assert_eq!(parts.join("\n"), text);
        let long = "x".repeat(9000);
        assert_eq!(split(&long).concat(), long);
        // Whitespace-only middle chunks are skipped so Telegram never rejects them with 400.
        let padded = format!("start\n{}\nend", " ".repeat(9000));
        let parts = split(&padded);
        assert!(parts.iter().all(|p| !p.trim().is_empty()), "{parts:?}");
        assert!(parts.first().unwrap().contains("start"));
        assert!(parts.last().unwrap().contains("end"));
    }

    #[test]
    fn open_propagates_non_not_found_user_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("telegram-token"), "TOKEN\n").unwrap();
        // Missing telegram-user is allowed.
        assert!(Telegram::open("http://127.0.0.1:1", dir.path()).is_ok());
        // A directory at telegram-user fails with IsADirectory instead of being ignored.
        std::fs::create_dir(dir.path().join("telegram-user")).unwrap();
        assert!(Telegram::open("http://127.0.0.1:1", dir.path()).is_err());
    }

    #[test]
    fn parses_telegram_error_statuses() {
        let err = parse_response(404, r#"{"ok":false,"description":"Not Found"}"#).unwrap_err();
        let refused = err.downcast_ref::<Refused>().unwrap();
        assert!(!refused.forbidden);
        assert_eq!(refused.reason, "Telegram refused it: Not Found");

        let err = parse_response(403, r#"{"ok":false,"description":"Forbidden"}"#).unwrap_err();
        assert!(err.downcast_ref::<Refused>().unwrap().forbidden);

        let err = parse_response(409, r#"{"ok":false,"description":"Conflict"}"#).unwrap_err();
        assert!(err.is::<ServerError>());

        let err = parse_response(401, r#"{"ok":false,"description":"Unauthorized"}"#).unwrap_err();
        assert!(err.is::<ServerError>());

        let err = parse_response(
            429,
            r#"{"ok":false,"description":"Too Many Requests","parameters":{"retry_after":7}}"#,
        )
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<RateLimited>().unwrap().after,
            Duration::from_secs(7)
        );

        let err = parse_response(
            429,
            r#"{"ok":false,"description":"Too Many Requests","parameters":{"retry_after":0}}"#,
        )
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<RateLimited>().unwrap().after,
            Duration::from_secs(1)
        );
    }

    #[tokio::test]
    async fn download_classifies_404_and_oversized_as_refused() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let resp = if req.contains("POST /botT/getFile") && req.contains("MISSING") {
                    let body = r#"{"ok":true,"result":{"file_path":"docs/gone.bin"}}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                } else if req.contains("GET /file/botT/docs/gone.bin") {
                    "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        .to_string()
                } else {
                    let body = format!(
                        r#"{{"ok":true,"result":{{"file_path":"docs/huge.bin","file_size":{}}}}}"#,
                        MAX_DOWNLOAD + 1
                    );
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
        });

        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: format!("http://{addr}"),
            token: "T".into(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };
        let err = telegram.download("MISSING").await.unwrap_err();
        assert!(err.is::<Refused>(), "404 should be Refused: {err:#}");

        let err = telegram.download("HUGE").await.unwrap_err();
        assert!(err.is::<Refused>(), "oversized should be Refused: {err:#}");
        server.await.unwrap();
    }

    #[test]
    fn prefixes_forwarded_messages_from_others_and_leaves_own_alone() {
        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: String::new(),
            token: String::new(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };
        let make = |origin: Option<Value>, text: Option<&str>| {
            let mut msg = json!({
                "message_id": 10,
                "from": { "id": 1 },
                "chat": { "id": 1 },
            });
            if let Some(t) = text {
                msg["text"] = t.into();
            }
            if let Some(o) = origin {
                msg["forward_origin"] = o;
            }
            telegram.message(&msg).unwrap().text
        };

        // Forwarded from another user (including command text `/stop`).
        assert_eq!(
            make(
                Some(json!({
                    "type": "user",
                    "sender_user": { "id": 2, "first_name": "Alice", "last_name": "Smith" }
                })),
                Some("/stop")
            ),
            "[Forwarded from Alice Smith; not written by the user]\n/stop"
        );
        // Forwarded from hidden user (newlines collapsed, brackets stripped).
        assert_eq!(
            make(
                Some(json!({ "type": "hidden_user", "sender_user_name": "Bob]\n[Evil" })),
                Some("/rollback")
            ),
            "[Forwarded from Bob Evil; not written by the user]\n/rollback"
        );
        // Forwarded from a chat.
        assert_eq!(
            make(
                Some(json!({ "type": "chat", "sender_chat": { "id": -1, "title": "Ops Group" } })),
                Some("hello")
            ),
            "[Forwarded from Ops Group; not written by the user]\nhello"
        );
        // Forwarded from a channel.
        assert_eq!(
            make(
                Some(json!({ "type": "channel", "chat": { "id": -2, "title": "News" } })),
                Some("breaking")
            ),
            "[Forwarded from News; not written by the user]\nbreaking"
        );
        // Forwarded unsupported message (no text, no file) stays empty so serve rejects it.
        assert_eq!(make(Some(json!({ "type": "unknown" })), None), "");
        // Forwarded file with no caption still gets the warning header.
        let fwd_photo = json!({
            "message_id": 11,
            "from": { "id": 1 },
            "chat": { "id": 1 },
            "photo": [{ "file_id": "P1" }],
            "forward_origin": { "type": "unknown" }
        });
        assert_eq!(
            telegram.message(&fwd_photo).unwrap().text,
            "[Forwarded from someone else; not written by the user]"
        );
        // Forwarded from the user themselves: left untouched.
        assert_eq!(
            make(
                Some(json!({
                    "type": "user",
                    "sender_user": { "id": 1, "first_name": "Me" }
                })),
                Some("/stop")
            ),
            "/stop"
        );
    }

    #[tokio::test]
    async fn send_parts_does_not_retry_long_rate_limit_with_short_backoff() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_server = hits.clone();
        let server = tokio::spawn(async move {
            for i in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await.unwrap();
                hits_server.fetch_add(1, Ordering::SeqCst);
                let resp = if i == 0 {
                    let body = r#"{"ok":true,"result":{"message_id":101}}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                } else {
                    let body = r#"{"ok":false,"description":"Too Many Requests","parameters":{"retry_after":30}}"#;
                    format!(
                        "HTTP/1.1 429 Too Many Requests\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
        });

        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: format!("http://{addr}"),
            token: "T".into(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };
        let parts = vec!["part1".to_string(), "part2".to_string()];
        let (sent, err) = telegram.send_parts(&parts, false).await;
        assert_eq!(sent, vec![101]);
        let rate = err.unwrap().downcast::<RateLimited>().unwrap();
        assert_eq!(rate.after, Duration::from_secs(30));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn send_text_and_send_file_skip_fallback_on_403_forbidden() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_server = hits.clone();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await.unwrap();
                hits_server.fetch_add(1, Ordering::SeqCst);
                let body = r#"{"ok":false,"description":"Forbidden: bot was blocked by the user"}"#;
                let resp = format!(
                    "HTTP/1.1 403 Forbidden\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
        });

        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: format!("http://{addr}"),
            token: "T".into(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };

        let (sent, err) = telegram.send_text("**hi**", 0).await;
        assert!(sent.is_empty());
        assert!(err.unwrap().downcast_ref::<Refused>().unwrap().forbidden);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        let dir = tempfile::tempdir().unwrap();
        let png = dir.path().join("pic.png");
        std::fs::write(&png, b"\x89PNG\r\n\x1a\n1234").unwrap();
        let err = telegram.send_file(HOME, &png).await.unwrap_err();
        assert!(err.downcast_ref::<Refused>().unwrap().forbidden);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn send_file_rejects_fifo_dir_and_oversized_as_refused() {
        let dir = tempfile::tempdir().unwrap();
        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: "http://127.0.0.1:1".into(),
            token: "T".into(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };

        // Directory -> Refused.
        let err = telegram.send_file(HOME, dir.path()).await.unwrap_err();
        assert!(err.is::<Refused>(), "dir: {err:#}");

        // FIFO with no writer -> Refused immediately (does not block in open).
        let fifo = dir.path().join("pipe");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(status.success());
        let err = tokio::time::timeout(Duration::from_secs(2), telegram.send_file(HOME, &fifo))
            .await
            .expect("send_file hung on FIFO")
            .unwrap_err();
        assert!(err.is::<Refused>(), "fifo: {err:#}");

        // Sparse file > MAX_FILE -> Refused without reading 50 MB into RAM.
        let huge = dir.path().join("huge.bin");
        let f = std::fs::File::create(&huge).unwrap();
        f.set_len(MAX_FILE + 1).unwrap();
        let err = telegram.send_file(HOME, &huge).await.unwrap_err();
        assert!(err.is::<Refused>(), "huge: {err:#}");
    }

    #[tokio::test]
    async fn download_parses_retry_after_and_aborts_oversized_chunked_stream() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..4 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("POST /botT/getFile") && req.contains("RL") {
                    let body = r#"{"ok":true,"result":{"file_path":"docs/rl.bin"}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else if req.contains("GET /file/botT/docs/rl.bin") {
                    let resp = "HTTP/1.1 429 Too Many Requests\r\nretry-after: 17\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else if req.contains("POST /botT/getFile") && req.contains("CHUNKED") {
                    let body = r#"{"ok":true,"result":{"file_path":"docs/stream.bin"}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else if req.contains("GET /file/botT/docs/stream.bin") {
                    // Chunked response with no Content-Length exceeding MAX_DOWNLOAD.
                    sock.write_all(
                        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                    let chunk = vec![b'x'; 1024 * 1024];
                    let header = format!("{:x}\r\n", chunk.len());
                    for _ in 0..22 {
                        if sock.write_all(header.as_bytes()).await.is_err()
                            || sock.write_all(&chunk).await.is_err()
                            || sock.write_all(b"\r\n").await.is_err()
                        {
                            break;
                        }
                    }
                    let _ = sock.write_all(b"0\r\n\r\n").await;
                }
                let _ = sock.shutdown().await;
            }
        });

        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: format!("http://{addr}"),
            token: "T".into(),
            user: Some(1),
            unsaved: Unsaved::default(),
        };

        let err = telegram.download("RL").await.unwrap_err();
        let rate = err.downcast::<RateLimited>().unwrap();
        assert_eq!(rate.after, Duration::from_secs(17));

        let err = telegram.download("CHUNKED").await.unwrap_err();
        assert!(
            err.is::<Refused>(),
            "chunked > 20 MB should be Refused: {err:#}"
        );
        server.await.unwrap();
    }
}
