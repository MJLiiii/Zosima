//! The Telegram Bot API: only what Zosima needs.

use anyhow::{Context, Result, anyhow, bail};
use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;
use zosima::tools::media_type;

/// Telegram's limit is 4096. Counted in UTF-16, as Telegram does.
const MAX_TEXT: usize = 4000;
/// Telegram's limit for a text with Markdown is 32768.
const MAX_MARKDOWN: usize = 30_000;
const MAX_PHOTO: u64 = 10_000_000;
const MAX_FILE: u64 = 50_000_000;
/// How long Telegram waits for a new message before it answers with nothing.
const LONG_POLL: u64 = 50;

pub struct Telegram {
    http: reqwest::Client,
    address: String,
    token: String,
    /// The only account that may use the bot.
    user: Option<i64>,
}

/// Something the user sent.
pub struct Incoming {
    pub update: i64,
    /// Missing when the update is not a message from the user.
    pub message: Option<Message>,
}

pub struct Message {
    pub id: i64,
    /// Unix timestamp in seconds from Telegram, when present.
    pub date: Option<i64>,
    pub reply_to: Option<i64>,
    /// Quoted excerpt or shortened text of the message being replied to.
    pub quote: Option<String>,
    pub text: String,
    /// Telegram's number for a file, and a name for it.
    pub file: Option<(String, String)>,
}

/// Telegram refused a request, and would refuse it again.
#[derive(Debug)]
pub struct Refused {
    pub reason: String,
    /// True for HTTP 403 (bot blocked / forbidden), where notifying the user would also fail.
    pub forbidden: bool,
}

impl Refused {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            forbidden: false,
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Telegram refused it: {}", self.reason)
    }
}

impl std::error::Error for Refused {}

/// Telegram asked us to wait before sending again (HTTP 429).
#[derive(Debug)]
pub struct RateLimited {
    pub after: Duration,
    pub reason: String,
}

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Telegram asked us to wait {} s: {}",
            self.after.as_secs(),
            self.reason
        )
    }
}

impl std::error::Error for RateLimited {}

/// Telegram answered with a server error (HTTP 5xx) or non-JSON body.
#[derive(Debug)]
pub struct ServerError(pub String);

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ServerError {}

impl Telegram {
    /// Reads `telegram-token` and `telegram-user` in `folder`.
    pub fn open(address: &str, folder: &Path) -> Result<Self> {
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
        })
    }

    async fn call(&self, method: &str, arguments: Value) -> Result<Value> {
        let request = self
            .http
            .post(format!("{}/bot{}/{method}", self.address, self.token))
            .header("content-type", "application/json")
            .body(arguments.to_string())
            .timeout(Duration::from_secs(LONG_POLL + 20));
        answer(request).await
    }

    /// Whether Telegram can be reached, and accepts the token.
    pub async fn check(&self) -> Result<()> {
        self.call("getMe", json!({})).await?;
        Ok(())
    }

    /// Confirms all updates before `first` without waiting.
    pub async fn confirm(&self, first: i64) -> Result<()> {
        self.call(
            "getUpdates",
            json!({
                "offset": first,
                "limit": 1,
                "timeout": 0,
                "allowed_updates": ["message"],
            }),
        )
        .await?;
        Ok(())
    }

    /// Everything new from `first` on. Telegram forgets what comes before it.
    pub async fn updates(&self, first: i64, wait: bool) -> Result<Vec<Incoming>> {
        let updates = self
            .call(
                "getUpdates",
                json!({
                    "offset": first,
                    "timeout": if wait { LONG_POLL } else { 0 },
                    "allowed_updates": ["message"],
                }),
            )
            .await?;
        let updates = updates.as_array().context("no list of updates")?;
        updates
            .iter()
            .map(|update| {
                Ok(Incoming {
                    update: update["update_id"].as_i64().context("no update number")?,
                    message: self.message(&update["message"]),
                })
            })
            .collect()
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

    /// Sends a text, in several messages if it is long. Returns their numbers.
    pub async fn send(&self, text: &str, silent: bool) -> Result<Vec<i64>> {
        let mut sent = Vec::new();
        for part in split(text) {
            let mut attempt = 0u32;
            let mut rate_limits = 0u32;
            let message = loop {
                match self
                    .call(
                        "sendMessage",
                        json!({
                            "chat_id": self.user()?,
                            "text": part,
                            "disable_notification": silent,
                            "link_preview_options": { "is_disabled": true },
                        }),
                    )
                    .await
                {
                    Ok(message) => break message,
                    // Once an earlier part has been sent, retry here so the caller
                    // does not resend parts that already arrived.
                    Err(error)
                        if !sent.is_empty() && error.is::<RateLimited>() && rate_limits < 20 =>
                    {
                        rate_limits += 1;
                        let wait = error.downcast_ref::<RateLimited>().unwrap().after;
                        eprintln!("Telegram (part {}): {error:#}", sent.len() + 1);
                        tokio::time::sleep(wait).await;
                    }
                    Err(error) if !sent.is_empty() && !error.is::<Refused>() && attempt < 8 => {
                        attempt += 1;
                        eprintln!("Telegram (part {}): {error:#}", sent.len() + 1);
                        let secs = 1u64 << (attempt - 1).min(5);
                        tokio::time::sleep(Duration::from_secs(secs)).await;
                    }
                    Err(error) => return Err(error),
                }
            };
            sent.push(message["message_id"].as_i64().context("no number")?);
        }
        Ok(sent)
    }

    /// Sends Markdown. If Telegram refuses it, the user gets it as it is written.
    pub async fn send_markdown(&self, text: &str) -> Result<Vec<i64>> {
        let markdown = markdown(text);
        if !markdown.is_empty() && markdown.encode_utf16().count() <= MAX_MARKDOWN {
            let arguments = json!({
                "chat_id": self.user()?,
                "rich_message": { "markdown": markdown },
            });
            match self.call("sendRichMessage", arguments).await {
                Ok(message) => {
                    return Ok(vec![message["message_id"].as_i64().context("no number")?]);
                }
                Err(error) if error.is::<Refused>() => eprintln!("sent without format: {error:#}"),
                Err(error) => return Err(error),
            }
        }
        self.send(text, false).await
    }

    pub async fn edit(&self, message: i64, text: &str) -> Result<()> {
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

    pub async fn typing(&self) -> Result<()> {
        let arguments = json!({ "chat_id": self.user()?, "action": "typing" });
        self.call("sendChatAction", arguments).await?;
        Ok(())
    }

    pub async fn set_commands(&self, commands: &[(&str, &str)]) -> Result<()> {
        let commands: Vec<Value> = commands
            .iter()
            .map(|(name, text)| json!({ "command": name, "description": text }))
            .collect();
        self.call("setMyCommands", json!({ "commands": commands }))
            .await?;
        Ok(())
    }

    /// Sends a file in the way that Telegram shows best. If Telegram refuses that,
    /// tries simpler ways down to a normal document.
    pub async fn send_file(&self, path: &Path) -> Result<i64> {
        let owned = path.to_path_buf();
        let (size, kind) =
            tokio::task::spawn_blocking(move || -> Result<(u64, Option<&'static str>)> {
                let meta = std::fs::metadata(&owned).map_err(|error| unreadable(&owned, error))?;
                if !meta.is_file() {
                    bail!(Refused::new(format!(
                        "{}: not a regular file",
                        owned.display()
                    )));
                }
                let size = meta.len();
                if size > MAX_FILE {
                    bail!(Refused::new("the file is larger than 50 MB"));
                }
                let kind = media_type(&owned).unwrap_or_default();
                Ok((size, kind))
            })
            .await
            .context("reading file metadata failed")??;
        let methods = upload_methods(kind, size);
        let name = path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let mut iter = methods.iter().peekable();
        while let Some(&(method, field)) = iter.next() {
            let read_path = path.to_path_buf();
            let content = tokio::task::spawn_blocking(move || {
                std::fs::read(&read_path).map_err(|error| unreadable(&read_path, error))
            })
            .await
            .context("reading file failed")??;
            if content.len() as u64 > MAX_FILE {
                bail!(Refused::new("the file is larger than 50 MB"));
            }
            if iter.peek().is_none() {
                return self.upload(&name, content, method, field).await;
            }
            match self.upload(&name, content, method, field).await {
                Ok(id) => return Ok(id),
                Err(error) if error.is::<Refused>() => {
                    let next = iter.peek().map_or("sendDocument", |(m, _)| *m);
                    eprintln!("{method} refused, trying {next}: {error:#}");
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("upload_methods is never empty")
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

    pub async fn download(&self, file: &str) -> Result<Vec<u8>> {
        let file = self.call("getFile", json!({ "file_id": file })).await?;
        let path = file["file_path"].as_str().context("no path")?;
        let request = self
            .http
            .get(format!("{}/file/bot{}/{path}", self.address, self.token))
            .timeout(Duration::from_secs(60));
        // The address contains the token.
        let answer = request.send().await.map_err(|e| e.without_url())?;
        let answer = answer.error_for_status().map_err(|e| e.without_url())?;
        Ok(answer.bytes().await.map_err(|e| e.without_url())?.to_vec())
    }
}

fn unreadable(path: &Path, error: std::io::Error) -> Refused {
    Refused::new(format!("{}: {error}", path.display()))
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
        let seconds = json["parameters"]["retry_after"].as_u64().unwrap_or(5);
        bail!(RateLimited {
            after: Duration::from_secs(seconds),
            reason: reason.into(),
        });
    }
    match status {
        400..=499 if !matches!(status, 401 | 408 | 409 | 429) => bail!(Refused {
            reason: reason.into(),
            forbidden: status == 403,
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
    fn recognizes_files_from_the_user() {
        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: String::new(),
            token: String::new(),
            user: Some(1),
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
        assert_eq!(refused.reason, "Not Found");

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
    }

    #[test]
    fn prefixes_forwarded_messages_from_others_and_leaves_own_alone() {
        let telegram = Telegram {
            http: reqwest::Client::new(),
            address: String::new(),
            token: String::new(),
            user: Some(1),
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
}
