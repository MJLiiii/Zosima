//! Chat platforms as plugins. The core never names a platform, and a platform
//! knows nothing about tasks, the database or the model. All platforms are equal.
//! To add one: write its file here, and add it to `ALL`.

mod discord;
mod telegram;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use rustix::fs::OFlags;
use std::collections::BTreeSet;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Notify;
use zosima::history::Target;

/// What is known about a platform before it is used.
pub struct Plugin {
    /// For the setting and the database.
    pub name: &'static str,
    /// For people.
    pub title: &'static str,
    /// Environment variables that the guard must also get.
    pub settings: &'static [&'static str],
    /// The part of `zosima help` about its files.
    pub help: &'static str,
    /// Gets the folder with the files of Zosima.
    pub open: fn(&Path) -> Result<Arc<dyn Platform>>,
}

const ALL: [&Plugin; 2] = [&discord::PLUGIN, &telegram::PLUGIN];

/// The platforms that are on, separated by commas. The order means nothing.
pub const SETTING: &str = "ZOSIMA_PLATFORMS";

/// The place on each platform for what belongs to no task.
pub const HOME: &str = "";

#[async_trait]
pub trait Platform: Send + Sync {
    fn plugin(&self) -> &'static Plugin;

    /// Tells the model how to write here.
    fn advice(&self) -> &'static str;

    /// Tells the user how to reach a task here.
    fn usage(&self) -> &'static str;

    /// Gives every message of the user to the core, for as long as the service runs.
    /// A message whose `Ticket` still exists must come again after a restart.
    async fn listen(&self, core: &dyn Core);

    /// Makes sure, if it can, that this message does not come again, although its
    /// `Ticket` still exists. Not when an earlier message is not saved yet.
    async fn confirm(&self, number: i64);

    /// Makes the place for a task, and returns what the other functions need to
    /// find it. `message` started the task, if the user did.
    async fn open(&self, title: &str, message: Option<&str>) -> Result<String>;

    /// What the user can touch in a text to get to a place.
    fn link(&self, place: &str) -> Option<String>;

    /// Sends a text, in several messages if it is long, but not the first `skip` of
    /// them. Returns the numbers of those that arrived, also when there is an error.
    async fn send(
        &self,
        place: &str,
        text: &str,
        style: Style,
        skip: usize,
    ) -> (Vec<String>, Option<anyhow::Error>);

    async fn send_file(&self, place: &str, path: &Path) -> Result<String>;

    async fn edit(&self, place: &str, message: &str, text: &str) -> Result<()>;

    /// Shows that Zosima works on something.
    async fn typing(&self, place: &str) -> Result<()>;

    async fn download(&self, file: &str) -> Result<Vec<u8>>;

    /// Whether the platform can be reached, and accepts Zosima. The guard uses it
    /// without `listen`.
    async fn check(&self) -> Result<()>;
}

/// What a platform can ask of the core.
#[async_trait]
pub trait Core: Send + Sync {
    /// Returns soon. What takes longer goes on in the background.
    async fn handle(&self, message: Incoming);
    /// Whether messages can come in.
    fn works(&self, works: bool);
    /// For a menu.
    fn commands(&self) -> &'static [Command];
    /// The folder for what must be known after a restart.
    fn state(&self) -> PathBuf;
}

pub struct Command {
    pub name: &'static str,
    pub about: &'static str,
    /// A name and an explanation for the words that can follow.
    pub words: Option<(&'static str, &'static str)>,
    /// One wrong touch must not send it.
    pub careful: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    /// Markdown, if the platform accepts it.
    Markdown,
    Plain,
    /// Plain, and the phone stays silent.
    Silent,
}

/// A message from the user. A command starts with `/`, also when it came from a menu.
pub struct Incoming {
    /// Exists until the message is saved or done.
    pub ticket: Ticket,
    /// Only letters and digits.
    pub id: String,
    /// Where to answer.
    pub place: String,
    pub target: Target,
    /// When it was written, in seconds since 1970.
    pub date: Option<i64>,
    /// The start of the message that it answers.
    pub quote: Option<String>,
    pub text: String,
    /// What `download` needs, and a name for each file.
    pub files: Vec<(String, String)>,
}

/// The messages that the core has, but that are not saved yet.
#[derive(Clone, Default)]
pub struct Unsaved(Arc<(Mutex<BTreeSet<i64>>, Notify)>);

impl Unsaved {
    /// Numbers grow with time, and differ from those of other platforms.
    pub fn ticket(&self, number: i64) -> Ticket {
        self.numbers().insert(number);
        Ticket {
            number,
            unsaved: self.clone(),
        }
    }

    pub fn first(&self) -> Option<i64> {
        self.numbers().first().copied()
    }

    pub fn contains(&self, number: i64) -> bool {
        self.numbers().contains(&number)
    }

    /// Waits until a message is saved.
    pub async fn changed(&self) {
        self.0.1.notified().await;
    }

    fn numbers(&self) -> MutexGuard<'_, BTreeSet<i64>> {
        self.0.0.lock().unwrap_or_else(|broken| broken.into_inner())
    }
}

/// Drop it when the message is saved, and not earlier.
pub struct Ticket {
    number: i64,
    unsaved: Unsaved,
}

impl Ticket {
    pub fn number(&self) -> i64 {
        self.number
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.unsaved.numbers().remove(&self.number);
        self.unsaved.0.1.notify_one();
    }
}

/// The platform refused a request, and would refuse it again.
#[derive(Debug)]
pub struct Refused {
    /// For people, with the name of the platform.
    pub reason: String,
    /// It accepts nothing from Zosima, so telling the user there would also fail.
    pub forbidden: bool,
}

/// The platform asked us to wait before sending again.
#[derive(Debug)]
pub struct RateLimited {
    pub after: Duration,
    pub reason: String,
}

/// The platform itself has a problem.
#[derive(Debug)]
pub struct ServerError(pub String);

/// The user deleted the place. The task needs a new one.
#[derive(Debug)]
pub struct PlaceGone;

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.reason)
    }
}

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.reason)
    }
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::fmt::Display for PlaceGone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the place was deleted")
    }
}

impl std::error::Error for PlaceGone {}
impl std::error::Error for Refused {}
impl std::error::Error for RateLimited {}
impl std::error::Error for ServerError {}

impl Plugin {
    fn refused(&self, reason: impl std::fmt::Display) -> Refused {
        Refused {
            reason: format!("{} refused it: {reason}", self.title),
            forbidden: false,
        }
    }

    fn rate_limited(&self, seconds: u64, reason: &str) -> RateLimited {
        RateLimited {
            after: Duration::from_secs(seconds),
            reason: format!("{} asked us to wait {seconds} s: {reason}", self.title),
        }
    }

    /// Reads a file that is sent to the user.
    async fn read(&self, path: &Path, max: u64) -> Result<Vec<u8>> {
        let owned = path.to_path_buf();
        let read = move || -> std::io::Result<Option<Vec<u8>>> {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(OFlags::NONBLOCK.bits() as i32)
                .open(&owned)?;
            let about = file.metadata()?;
            if !about.is_file() {
                return Err(std::io::Error::other("not a regular file"));
            }
            if about.len() > max {
                return Ok(None);
            }
            let mut content = Vec::with_capacity(about.len() as usize);
            file.take(max + 1).read_to_end(&mut content)?;
            Ok(Some(content).filter(|content| content.len() as u64 <= max))
        };
        let content = tokio::task::spawn_blocking(read).await?;
        let content =
            content.map_err(|error| self.refused(format!("{}: {error}", path.display())))?;
        Ok(content.ok_or_else(|| self.too_large(max))?)
    }

    /// Downloads a file from the user.
    async fn fetch(&self, request: reqwest::RequestBuilder, max: u64) -> Result<Vec<u8>> {
        // The address can contain a secret.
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
            bail!(self.rate_limited(seconds, "Too Many Requests"));
        }
        if (400..=499).contains(&status) && !matches!(status, 401 | 408 | 409) {
            bail!(Refused {
                forbidden: status == 403,
                ..self.refused(format!("HTTP {status}"))
            });
        }
        if !(200..=299).contains(&status) {
            bail!(ServerError(format!(
                "{} file download answered with status {status}",
                self.title
            )));
        }
        if answer.content_length().is_some_and(|length| length > max) {
            bail!(self.too_large(max));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = answer.chunk().await.map_err(|e| e.without_url())? {
            if bytes.len() as u64 + chunk.len() as u64 > max {
                bail!(self.too_large(max));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    fn too_large(&self, max: u64) -> Refused {
        self.refused(format!("the file is larger than {} MB", max / 1_000_000))
    }

    /// Sends the parts of a text one after the other. Returns the numbers of those
    /// that arrived, also when there is an error.
    async fn send_parts<F>(
        &self,
        parts: &[String],
        send: impl Fn(String) -> F,
    ) -> (Vec<String>, Option<anyhow::Error>)
    where
        F: Future<Output = Result<String>> + Send,
    {
        let mut sent = Vec::new();
        for part in parts {
            let (mut attempt, mut rate_limits) = (0u32, 0u32);
            loop {
                let error = match send(part.clone()).await {
                    Ok(number) => {
                        sent.push(number);
                        break;
                    }
                    Err(error) => error,
                };
                // After the first part, a short problem is waited out here, so that
                // the text stays together.
                let wait = match error.downcast_ref::<RateLimited>() {
                    Some(rate) if rate_limits < 3 && rate.after <= Duration::from_secs(15) => {
                        rate_limits += 1;
                        Some(rate.after)
                    }
                    None if attempt < 3 && !error.is::<Refused>() && !error.is::<PlaceGone>() => {
                        attempt += 1;
                        Some(Duration::from_secs(1 << (attempt - 1)))
                    }
                    _ => None,
                };
                let Some(wait) = wait.filter(|_| !sent.is_empty()) else {
                    return (sent, Some(error));
                };
                eprintln!("{} (part {}): {error:#}", self.title, sent.len() + 1);
                tokio::time::sleep(wait).await;
            }
        }
        (sent, None)
    }
}

fn shorten(text: &str, max: usize) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text,
    }
}

/// Cuts a text into parts of at most `max`, at the end of a line if possible.
/// Counts in UTF-16.
fn split(text: &str, max: usize) -> Vec<String> {
    let mut parts = Vec::new();
    let mut rest = text.trim();
    loop {
        let mut length = 0;
        let end = rest.char_indices().find(|(_, c)| {
            length += c.len_utf16();
            length > max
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

/// The platforms that are on.
pub fn enabled() -> Result<Vec<&'static Plugin>> {
    find(&crate::setting(SETTING, "telegram"))
}

fn find(names: &str) -> Result<Vec<&'static Plugin>> {
    let mut found: Vec<&'static Plugin> = Vec::new();
    for name in names.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        let plugin = ALL.into_iter().find(|plugin| plugin.name == name);
        let plugin = plugin.with_context(|| {
            let all: Vec<&str> = ALL.iter().map(|plugin| plugin.name).collect();
            format!(
                "{SETTING}: there is no platform \"{name}\", only {}",
                all.join(", ")
            )
        })?;
        if !found.iter().any(|known| known.name == name) {
            found.push(plugin);
        }
    }
    if found.is_empty() {
        bail!("{SETTING} names no platform");
    }
    Ok(found)
}

/// The environment variables of all platforms.
pub fn settings() -> impl Iterator<Item = &'static str> {
    let own = ALL.into_iter().flat_map(|plugin| plugin.settings);
    std::iter::once(SETTING).chain(own.copied())
}

/// The part of `zosima help` about the platforms.
pub fn help() -> String {
    let names: Vec<&str> = ALL.iter().map(|plugin| plugin.name).collect();
    let files: Vec<&str> = ALL.iter().map(|plugin| plugin.help).collect();
    format!(
        "{SETTING}  The chat platforms, separated by commas. Default: telegram\n{:20}There are: {}\n\n\
         In ~/.config/zosima/ are the file gateway-key and those of the platforms:\n{}",
        "",
        names.join(", "),
        files.join("\n")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_platforms_that_are_on() {
        let names = |text| find(text).map(|all| all.iter().map(|p| p.name).collect::<Vec<_>>());
        assert_eq!(names("telegram").unwrap(), ["telegram"]);
        assert_eq!(names(" telegram, telegram,").unwrap(), ["telegram"]);
        let error = names("telegram,pigeon").unwrap_err().to_string();
        assert!(error.contains("pigeon"), "{error}");
        assert!(names(" , ").is_err());
    }

    #[test]
    fn a_message_is_unsaved_until_its_ticket_is_gone() {
        let unsaved = Unsaved::default();
        let (second, first) = (unsaved.ticket(8), unsaved.ticket(7));
        assert_eq!(unsaved.first(), Some(7));
        drop(first);
        assert_eq!(unsaved.first(), Some(second.number()));
        drop(second);
        assert_eq!(unsaved.first(), None);
    }

    /// Otherwise a platform is no longer a plugin.
    #[test]
    fn only_plugins_name_a_platform() {
        fn files(folder: &Path, found: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    files(&path, found);
                } else {
                    found.push(path);
                }
            }
        }
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut all = Vec::new();
        files(&source, &mut all);
        assert!(all.len() > 10, "{all:?}");
        for file in all {
            // The database keeps the column of older versions.
            if file.starts_with(source.join("platforms")) || file.ends_with("schema.sql") {
                continue;
            }
            let text = std::fs::read_to_string(&file).unwrap().to_lowercase();
            for (n, line) in text.lines().enumerate() {
                for plugin in ALL {
                    let place = format!("{}:{}", file.display(), n + 1);
                    assert!(!line.contains(plugin.name), "{place}: {line}");
                }
            }
        }
    }
}
