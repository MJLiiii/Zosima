//! The Telegram Bot API: only what Zosima needs.

use anyhow::{Context, Result, anyhow, bail};
use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;

/// Telegram's limit is 4096. Counted in UTF-16, as Telegram does.
const MAX_TEXT: usize = 4000;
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
        let kinds = [
            ("document", "file"),
            ("video", "video.mp4"),
            ("audio", "audio.mp3"),
            ("voice", "voice.ogg"),
            ("video_note", "video.mp4"),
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

    /// `text` is at most 1024 characters long.
    pub async fn send_file(&self, path: &Path, text: &str) -> Result<i64> {
        let refused = |error: std::io::Error| Refused(format!("{}: {error}", path.display()));
        if std::fs::metadata(path).map_err(refused)?.len() > 50_000_000 {
            bail!(Refused("the file is larger than 50 MB".into()));
        }
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let part = Part::bytes(std::fs::read(path).map_err(refused)?).file_name(name.into_owned());
        let form = Form::new()
            .text("chat_id", self.user()?.to_string())
            .text("caption", text.to_string())
            .part("document", part);
        let request = self
            .http
            .post(format!("{}/bot{}/sendDocument", self.address, self.token))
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
