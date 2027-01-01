use crate::common::{error, receive};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;

pub const USER: i64 = 4242;

#[derive(Default)]
pub struct Chat {
    pub updates: Vec<Value>,
    /// The number, the newest text and the file of each message from Zosima.
    pub sent: Vec<(i64, String, String)>,
    pub broken: bool,
    pub fail_commands: bool,
    pub fail_rich: u32,
    pub rate_limit_send: u32,
    pub delay_send_message: Duration,
    pub flaky_502_upload: u32,
    pub fail_plain_after: Option<u32>,
    pub fail_plain_count: u32,
    pub plain_sent: u32,
    pub fail_edit: u32,
    pub delay_edit: Duration,
    pub editing: bool,
    pub flaky_downloads: u32,
    pub slow_downloading: bool,
    pub last: i64,
}

pub struct Telegram {
    pub url: String,
    pub chat: Arc<Mutex<Chat>>,
}

impl Telegram {
    pub async fn new() -> Self {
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
    pub fn write(&self, from: i64, text: &str, more: Value) -> i64 {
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

    pub fn user(&self, text: &str) -> i64 {
        self.write(USER, text, Value::Null)
    }

    pub fn texts(&self) -> Vec<String> {
        let chat = self.chat.lock().unwrap();
        chat.sent.iter().map(|(_, text, _)| text.clone()).collect()
    }

    /// Waits for a message that contains this. Returns its number and text.
    pub async fn gets(&self, part: &str) -> (i64, String) {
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
