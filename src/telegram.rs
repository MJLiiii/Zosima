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
    pub reply_to: Option<i64>,
    pub text: String,
    /// Telegram's number for a file, and a name for it.
    pub file: Option<(String, String)>,
}

/// Telegram refused a request, and would refuse it again.
#[derive(Debug)]
pub struct Refused(pub String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Telegram refused it: {}", self.0)
    }
}

impl std::error::Error for Refused {}

impl Telegram {
    /// Reads `telegram-token` and `telegram-user` in `folder`.
    pub fn open(address: &str, folder: &Path) -> Result<Self> {
        let token = folder.join("telegram-token");
        let token = std::fs::read_to_string(&token)
            .with_context(|| format!("cannot read the bot's token in {}", token.display()))?;
        let user = match std::fs::read_to_string(folder.join("telegram-user")) {
            Ok(text) => Some(
                text.trim()
                    .parse()
                    .context("telegram-user must contain only the number of your account")?,
            ),
            Err(_) => None,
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
        let text = message["text"].as_str().or(message["caption"].as_str());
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
        Some(Message {
            id: message["message_id"].as_i64()?,
            reply_to: message["reply_to_message"]["message_id"].as_i64(),
            text: text.unwrap_or_default().to_string(),
            file: file.and_then(|(file, name)| {
                let name = file["file_name"].as_str().unwrap_or(name);
                Some((file["file_id"].as_str()?.to_string(), name.to_string()))
            }),
        })
    }

    fn user(&self) -> Result<i64> {
        self.user
            .ok_or_else(|| anyhow!("the file telegram-user does not exist yet"))
    }

    /// Sends a text, in several messages if it is long. Returns their numbers.
    pub async fn send(&self, text: &str, silent: bool) -> Result<Vec<i64>> {
        let mut sent = Vec::new();
        for part in split(text) {
            let message = self
                .call(
                    "sendMessage",
                    json!({
                        "chat_id": self.user()?,
                        "text": part,
                        "disable_notification": silent,
                        "link_preview_options": { "is_disabled": true },
                    }),
                )
                .await?;
            sent.push(message["message_id"].as_i64().context("no number")?);
        }
        Ok(sent)
    }

    /// Sends Markdown. If Telegram refuses it, the user gets it as it is written.
    pub async fn send_markdown(&self, text: &str) -> Result<Vec<i64>> {
        let markdown = markdown(text);
        if markdown.chars().count() <= MAX_MARKDOWN {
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
        let arguments = json!({ "chat_id": self.user()?, "message_id": message, "text": text });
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
    /// the user gets it as a document.
    pub async fn send_file(&self, path: &Path) -> Result<i64> {
        let size = std::fs::metadata(path)
            .map_err(|error| unreadable(path, error))?
            .len();
        if size > MAX_FILE {
            bail!(Refused("the file is larger than 50 MB".into()));
        }
        // The upload reports a file that cannot be read.
        let (method, field) = upload_method(media_type(path).unwrap_or_default(), size);
        match self.upload(path, method, field).await {
            Err(error) if method != "sendDocument" && error.is::<Refused>() => {
                eprintln!("sent as a document: {error:#}");
                self.upload(path, "sendDocument", "document").await
            }
            result => result,
        }
    }

    async fn upload(&self, path: &Path, method: &str, field: &'static str) -> Result<i64> {
        let content = std::fs::read(path).map_err(|error| unreadable(path, error))?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let part = Part::bytes(content).file_name(name.into_owned());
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
    Refused(format!("{}: {error}", path.display()))
}

/// The method that sends this type of file, and its field for the file.
fn upload_method(kind: Option<&str>, size: u64) -> (&'static str, &'static str) {
    match kind.unwrap_or_default() {
        "image/gif" => ("sendAnimation", "animation"),
        kind if kind.starts_with("image/") && size <= MAX_PHOTO => ("sendPhoto", "photo"),
        "audio/ogg" => ("sendVoice", "voice"),
        kind if kind.starts_with("audio/") => ("sendAudio", "audio"),
        kind if kind.starts_with("video/") => ("sendVideo", "video"),
        _ => ("sendDocument", "document"),
    }
}

async fn answer(request: reqwest::RequestBuilder) -> Result<Value> {
    // The address contains the token, so it must not be in an error.
    let answer = request.send().await.map_err(|e| e.without_url())?;
    let status = answer.status().as_u16();
    let text = answer.text().await.map_err(|e| e.without_url())?;
    let mut json: Value = serde_json::from_str(&text)
        .map_err(|_| anyhow!("Telegram answered with status {status} and no JSON"))?;
    if json["ok"] == true {
        return Ok(json["result"].take());
    }
    let reason = json["description"].as_str().unwrap_or("no reason");
    if let Some(seconds) = json["parameters"]["retry_after"].as_u64() {
        tokio::time::sleep(Duration::from_secs(seconds.min(60))).await;
        bail!("Telegram asked us to wait: {reason}");
    }
    match status {
        400 | 403 | 413 => bail!(Refused(reason.into())),
        _ => bail!("Telegram answered with status {status}: {reason}"),
    }
}

/// Telegram's Markdown differs from what models write: it drops `<String>` as an unknown tag, reads
/// `$5 and $6` as a formula, and joins lines. It also refuses pictures from the web.
fn markdown(text: &str) -> String {
    let mut out = String::new();
    let mut fence: Option<&str> = None;
    for line in text.trim().lines() {
        let start = line.trim();
        let mark = &start[..start.len() - start.trim_start_matches(['`', '~']).len()];
        if let Some(open) = fence {
            out.push_str(line);
            if start == mark && mark.starts_with(open) {
                fence = None;
            }
        } else if mark.len() >= 3 && !start[mark.len()..].contains('`') {
            out.push_str(line);
            fence = Some(mark);
        } else if !start.is_empty() {
            escape(line, &mut out);
            // Keeps the end of the line.
            out.push_str("  ");
        }
        out.push('\n');
    }
    out
}

/// Escapes one line, but not the code in it.
fn escape(line: &str, out: &mut String) {
    let mut rest = line;
    while let Some(at) = rest.find(['`', '<', '$', '!']) {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let mut length = 1;
        let escaped = out.ends_with('\\');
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
            b'<' if rest.starts_with("<br>") => out.push('<'),
            b'<' => {
                if escaped {
                    out.pop();
                }
                out.push_str("&lt;");
            }
            b'$' if !escaped => out.push_str("\\$"),
            // A picture becomes a link.
            b'!' if rest.starts_with("![") => {}
            _ => out.push_str(&rest[..1]),
        }
        rest = &rest[length..];
    }
    out.push_str(rest);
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
        parts.push(part.to_string());
        rest = more.trim_start_matches('\n');
    }
    if rest.is_empty() && parts.is_empty() {
        rest = "(empty)";
    }
    if !rest.is_empty() {
        parts.push(rest.to_string());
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
    fn chooses_how_to_send_a_file() {
        for (kind, size, expected) in [
            ("image/png", MAX_PHOTO, "sendPhoto"),
            ("image/jpeg", 1, "sendPhoto"),
            ("image/webp", 1, "sendPhoto"),
            ("image/png", MAX_PHOTO + 1, "sendDocument"),
            ("image/gif", MAX_PHOTO + 1, "sendAnimation"),
            ("audio/ogg", 1, "sendVoice"),
            ("audio/mpeg", 1, "sendAudio"),
            ("audio/mp4", 1, "sendAudio"),
            ("video/mp4", MAX_FILE, "sendVideo"),
            ("video/webm", 1, "sendVideo"),
            ("application/pdf", 1, "sendDocument"),
        ] {
            assert_eq!(upload_method(Some(kind), size).0, expected, "{kind}");
        }
        assert_eq!(upload_method(None, 1).0, "sendDocument");
    }

    #[test]
    fn splits_long_texts() {
        assert_eq!(split(" hello\n"), ["hello"]);
        assert_eq!(split(""), ["(empty)"]);
        let line = "🦀".repeat(100);
        let text = vec![line.as_str(); 45].join("\n");
        let parts = split(&text);
        assert!(parts.len() > 2);
        assert!(parts.iter().all(|p| p.encode_utf16().count() <= MAX_TEXT));
        assert_eq!(parts.join("\n"), text);
        let long = "x".repeat(9000);
        assert_eq!(split(&long).concat(), long);
    }
}
