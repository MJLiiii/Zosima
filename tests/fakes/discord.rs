use crate::common::{error, receive};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

pub const USER: &str = "4242";
pub const CHANNEL: &str = "1000";
const OTHER_CHANNEL: &str = "1001";
const SERVER: &str = "900";
const BOT: &str = "77";

#[derive(Default)]
pub struct Chat {
    last: i64,
    pub messages: Vec<Value>,
    pub threads: Vec<Value>,
    /// The threads to which the user was added.
    pub added: Vec<String>,
    pub menu: Value,
    /// What the bot showed for commands from the menu.
    pub confirmed: Vec<String>,
    /// How often the bot connected to the Gateway.
    pub connections: usize,
    pub broken: bool,
    /// The Gateway forgets what happens.
    pub forgets: bool,
    /// The Gateway is there, but answers nothing.
    pub silent: bool,
    /// The Gateway closes each connection with this code.
    pub closes: Option<u16>,
    /// So many messages arrive, but the bot gets an error.
    pub lost_answers: u32,
    pub refuses_threads: bool,
}

pub struct Discord {
    pub url: String,
    pub chat: Arc<Mutex<Chat>>,
    events: broadcast::Sender<Value>,
}

impl Chat {
    /// Like Discord's numbers, with the time in them.
    fn number(&mut self) -> String {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let now = (now.as_millis() as i64 - 1_420_070_400_000) << 22;
        self.last = now.max(self.last + 1);
        self.last.to_string()
    }

    fn add(&mut self, channel: &str, author: &str, more: Value) -> Value {
        let mut message = json!({
            "id": self.number(), "type": 0, "channel_id": channel, "content": "",
            "author": {"id": author, "bot": author == BOT}, "attachments": []
        });
        for (key, value) in more.as_object().into_iter().flatten() {
            message[key] = value.clone();
        }
        let id = message["id"].clone();
        for thread in &mut self.threads {
            if thread["id"] == channel {
                thread["last_message_id"] = id.clone();
            }
        }
        self.messages.push(message.clone());
        message
    }

    fn add_thread(&mut self, id: &str, name: &str) -> Value {
        let thread = json!({
            "id": id, "type": 11, "parent_id": CHANNEL, "guild_id": SERVER, "name": name,
            "last_message_id": null
        });
        self.threads.push(thread.clone());
        thread
    }
}

impl Discord {
    pub async fn new() -> Self {
        let gateway = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway_url = format!("ws://{}", gateway.local_addr().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let chat = Arc::new(Mutex::new(Chat::default()));
        let (events, _) = broadcast::channel(100);
        let (shared, sender) = (chat.clone(), events.clone());
        tokio::spawn(async move {
            loop {
                let (socket, _) = gateway.accept().await.unwrap();
                tokio::spawn(connection(socket, shared.clone(), sender.subscribe()));
            }
        });
        let (shared, sender) = (chat.clone(), events.clone());
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (chat, events) = (shared.clone(), sender.clone());
                let gateway_url = gateway_url.clone();
                tokio::spawn(async move {
                    let (head, body) = receive(&mut socket).await;
                    if head.is_empty() {
                        return;
                    }
                    let mut words = head.split(' ');
                    let (method, path) = (words.next().unwrap(), words.next().unwrap());
                    let answer = if let Some(name) = path.strip_prefix("/files/") {
                        assert!(!head.contains("TOKEN"), "the token is not for this server");
                        let text = format!("CONTENT OF {name}");
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
                            text.len()
                        )
                    } else if !head.contains("Bot TOKEN") {
                        error(
                            "401 Unauthorized",
                            "",
                            json!({"message": "401: Unauthorized"}),
                        )
                    } else if path == "/gateway/bot" {
                        error("200 OK", "", json!({"url": gateway_url}))
                    } else {
                        let (status, json) = respond(&chat, &events, method, path, &body);
                        error(status, "", json)
                    };
                    let _ = socket.write_all(answer.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Self { url, chat, events }
    }

    fn event(&self, name: &str, data: Value) {
        if !self.chat.lock().unwrap().forgets {
            let _ = self.events.send(json!({"op": 0, "t": name, "d": data}));
        }
    }

    /// Somebody writes in a channel or a thread. Returns the number.
    pub fn write(&self, place: &str, from: &str, text: &str, more: Value) -> String {
        let mut content = json!({ "content": text });
        for (key, value) in more.as_object().into_iter().flatten() {
            content[key] = value.clone();
        }
        let message = self.chat.lock().unwrap().add(place, from, content);
        self.event("MESSAGE_CREATE", message.clone());
        message["id"].as_str().unwrap().into()
    }

    /// The user writes in the channel.
    pub fn user(&self, text: &str) -> String {
        self.write(CHANNEL, USER, text, Value::Null)
    }

    pub fn elsewhere(&self, text: &str) {
        self.write(OTHER_CHANNEL, USER, text, Value::Null);
    }

    /// The user opens a thread in the channel.
    pub fn user_thread(&self, name: &str) -> String {
        let mut chat = self.chat.lock().unwrap();
        let id = chat.number();
        chat.add_thread(&id, name);
        id
    }

    pub fn delete_thread(&self, id: &str) {
        let mut chat = self.chat.lock().unwrap();
        chat.threads.retain(|thread| thread["id"] != id);
    }

    /// Somebody chooses a command in the menu.
    pub fn choose(&self, place: &str, from: &str, name: &str, words: Option<&str>) {
        let id = self.chat.lock().unwrap().number();
        let options = words.map(|words| json!([{"name": "x", "type": 3, "value": words}]));
        self.event(
            "INTERACTION_CREATE",
            json!({
                "id": id, "token": "SECRET", "type": 2, "channel_id": place,
                "member": {"user": {"id": from}}, "data": {"name": name, "options": options}
            }),
        );
    }

    /// Ends the connection to the Gateway.
    pub fn disconnect(&self) {
        let _ = self.events.send(json!({"close": true}));
    }

    /// What Zosima wrote: the place and the text.
    pub fn sent(&self) -> Vec<(String, String)> {
        let chat = self.chat.lock().unwrap();
        let of_bot = chat.messages.iter().filter(|m| m["author"]["id"] == BOT);
        let text = |value: &Value| value.as_str().unwrap().to_string();
        of_bot
            .map(|m| (text(&m["channel_id"]), text(&m["content"])))
            .collect()
    }

    /// Waits for a message of Zosima that contains this. Returns its place and text.
    pub async fn gets(&self, part: &str) -> (String, String) {
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(45) {
            if let Some(found) = self.sent().into_iter().find(|(_, t)| t.contains(part)) {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no message with {part:?} in {:#?}", self.sent());
    }
}

async fn connection(
    socket: TcpStream,
    chat: Arc<Mutex<Chat>>,
    mut events: broadcast::Receiver<Value>,
) {
    let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
    let (closes, silent) = {
        let mut chat = chat.lock().unwrap();
        chat.connections += 1;
        (chat.closes, chat.silent)
    };
    let hello = json!({"op": 10, "d": {"heartbeat_interval": 1000}});
    socket.send(Message::text(hello.to_string())).await.unwrap();
    let mut ready = false;
    loop {
        tokio::select! {
            message = socket.next() => {
                let Some(Ok(Message::Text(text))) = message else { return };
                let event: Value = serde_json::from_str(&text).unwrap();
                let answer = match event["op"].as_u64().unwrap() {
                    1 if silent => continue,
                    1 => json!({"op": 11}),
                    2 => {
                        assert_eq!(event["d"]["token"], "TOKEN");
                        assert_eq!(event["d"]["intents"], 33281);
                        if let Some(code) = closes {
                            let reason = CloseFrame { code: code.into(), reason: "no".into() };
                            let _ = socket.close(Some(reason)).await;
                            return;
                        }
                        ready = true;
                        json!({"op": 0, "s": 1, "t": "READY", "d": {"application": {"id": BOT}}})
                    }
                    other => panic!("unknown operation {other}"),
                };
                if socket.send(Message::text(answer.to_string())).await.is_err() {
                    return;
                }
            }
            event = events.recv(), if ready => {
                let event = event.unwrap();
                if event["close"] == true {
                    return;
                }
                if socket.send(Message::text(event.to_string())).await.is_err() {
                    return;
                }
            }
        }
    }
}

fn respond(
    chat: &Mutex<Chat>,
    events: &broadcast::Sender<Value>,
    method: &str,
    path: &str,
    body: &str,
) -> (&'static str, Value) {
    let mut chat = chat.lock().unwrap();
    if chat.broken {
        return ("502 Bad Gateway", json!({"message": "broken"}));
    }
    let bad = |code: u64, why: &str| ("400 Bad Request", json!({"code": code, "message": why}));
    let gone = || {
        (
            "404 Not Found",
            json!({"code": 10003, "message": "Unknown Channel"}),
        )
    };
    let ok = |value: Value| ("200 OK", value);
    let (path, query) = path.split_once('?').unwrap_or((path, ""));
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let json: Value = serde_json::from_str(body).unwrap_or_default();
    let is_thread = |chat: &Chat, id: &str| chat.threads.iter().any(|t| t["id"] == id);
    if let ["channels", id, ..] = parts.as_slice()
        && ![CHANNEL, OTHER_CHANNEL].contains(id)
        && !is_thread(&chat, id)
    {
        return gone();
    }
    match (method, parts.as_slice()) {
        ("GET", ["channels", id]) => match chat.threads.iter().find(|t| t["id"] == *id) {
            Some(thread) => ok(thread.clone()),
            None => ok(json!({"id": id, "type": 0, "guild_id": SERVER, "parent_id": "800"})),
        },
        ("GET", ["guilds", SERVER, "threads", "active"]) => ok(json!({"threads": chat.threads})),
        ("GET", ["channels", id, "messages"]) => {
            let after = query.split('&').find_map(|p| p.strip_prefix("after="));
            let after: i64 = after.unwrap().parse().unwrap();
            let number = |m: &Value| m["id"].as_str().unwrap().parse::<i64>().unwrap();
            let all = chat.messages.iter();
            let found = all.filter(|m| m["channel_id"] == *id && number(m) > after);
            let mut page: Vec<Value> = found.take(100).cloned().collect();
            page.reverse(); // Discord shows the newest first.
            ok(page.into())
        }
        ("POST", ["channels", id, "messages"]) => {
            let is_file = body.contains("name=\"files[0]\"");
            let json = if is_file {
                let about = body.split("name=\"payload_json\"\r\n\r\n").nth(1).unwrap();
                serde_json::from_str(about.split("\r\n").next().unwrap()).unwrap()
            } else {
                json
            };
            let text = json["content"].as_str().unwrap_or_default().to_string();
            if text.contains("REFUSE") || text.trim().is_empty() && !is_file {
                return bad(50006, "Cannot send an empty message");
            }
            assert!(text.encode_utf16().count() <= 2000, "too long");
            assert_eq!(json["enforce_nonce"], true);
            let known = chat.messages.iter().find(|m| m["nonce"] == json["nonce"]);
            let message = match known.cloned() {
                Some(message) => message,
                None => {
                    let text = if is_file { body.to_string() } else { text };
                    let more = json!({
                        "content": text, "nonce": json["nonce"], "flags": json["flags"]
                    });
                    chat.add(id, BOT, more)
                }
            };
            // The bot also hears itself.
            let _ = events.send(json!({"op": 0, "t": "MESSAGE_CREATE", "d": message}));
            if chat.lost_answers > 0 {
                chat.lost_answers -= 1;
                return ("502 Bad Gateway", json!({"message": "lost"}));
            }
            ok(message)
        }
        ("PATCH", ["channels", _, "messages", id]) => {
            let message = chat.messages.iter_mut().find(|m| m["id"] == *id).unwrap();
            message["content"] = json["content"].clone();
            ok(message.clone())
        }
        ("POST", ["channels", CHANNEL, rest @ .., "threads"]) => {
            if chat.refuses_threads {
                return (
                    "403 Forbidden",
                    json!({"code": 50013, "message": "Missing Permissions"}),
                );
            }
            let name = json["name"].as_str().unwrap();
            assert!((1..=100).contains(&name.chars().count()), "{name}");
            let id = match rest {
                ["messages", id] => {
                    let mut all = chat.messages.iter_mut();
                    let found = all.find(|m| m["id"] == *id && m["channel_id"] == CHANNEL);
                    let Some(message) = found else {
                        return bad(10008, "Unknown Message");
                    };
                    // Also when the thread was deleted.
                    if message["has_thread"] == true {
                        return bad(160004, "A thread has already been created for this message");
                    }
                    message["has_thread"] = true.into();
                    id.to_string()
                }
                _ => {
                    assert_eq!(json["type"], 11);
                    chat.number()
                }
            };
            ok(chat.add_thread(&id, name))
        }
        ("PUT", ["channels", thread, "thread-members", USER]) => {
            chat.added.push(thread.to_string());
            ok(Value::Null)
        }
        ("POST", ["channels", _, "typing"]) => ok(Value::Null),
        ("PUT", ["applications", BOT, "guilds", SERVER, "commands"]) => {
            chat.menu = json;
            ok(json!([]))
        }
        ("POST", ["interactions", _, "SECRET", "callback"]) => {
            assert_eq!(json["type"], 4);
            let shown = json["data"]["content"].as_str().unwrap();
            chat.confirmed.push(shown.into());
            ok(Value::Null)
        }
        other => panic!("unknown request {other:?}"),
    }
}
