//! The model's tools. They are few and general on purpose: everything else is a
//! program that the model starts with `shell`.

use anyhow::{Context, Result, bail};
use base64::Engine;
use rustix::process::{Pid, Signal, kill_process_group, test_kill_process_group};
use serde_json::{Value, json};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

/// Longest text result given to the model, in bytes.
const MAX_OUTPUT: usize = 30_000;
const MAX_IMAGE: u64 = 10_000_000;
const DEFAULT_TIMEOUT: u64 = 120;

pub struct Tools {
    folder: PathBuf,
    logs: PathBuf,
    count: AtomicU32,
}

pub struct Output {
    pub ok: bool,
    pub text: String,
    /// As a data URL.
    pub image: Option<String>,
}

impl Output {
    fn text(ok: bool, text: String) -> Self {
        Self {
            ok,
            text,
            image: None,
        }
    }

    /// In the form the model gets it.
    pub fn into_content(self) -> Value {
        match self.image {
            None => self.text.into(),
            Some(url) => json!([
                { "type": "input_text", "text": self.text },
                { "type": "input_image", "image_url": url }
            ]),
        }
    }
}

pub fn definitions() -> Value {
    json!([
        {
            "type": "function",
            "name": "shell",
            "description": "Run a command with bash. Each call is a new shell: `cd` and variables do \
                not carry over. There is no terminal, so the command cannot ask questions. Long \
                output is shortened, and the full output is kept in a file. To leave something \
                running, end the command with `&`.",
            "strict": false,
            "parameters": {
                "type": "object",
                "properties": {
                    "command": { "type": "string" },
                    "timeout_seconds": {
                        "type": "integer",
                        "description": format!("Stop the command after this time. Default {DEFAULT_TIMEOUT}.")
                    }
                },
                "required": ["command"],
                "additionalProperties": false
            }
        },
        {
            "type": "function",
            "name": "read",
            "description": "Read a text file, or look at an image (PNG, JPEG, GIF or WebP).",
            "strict": false,
            "parameters": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "first_line": {
                        "type": "integer",
                        "description": "Start at this line, counted from 1."
                    }
                },
                "required": ["path"],
                "additionalProperties": false
            }
        },
        {
            "type": "function",
            "name": "edit",
            "description": "Change a text file by replacing `old_text` with `new_text`. `old_text` must \
                match exactly one place in the file. To create a file, leave `old_text` empty.",
            "strict": false,
            "parameters": {
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "old_text": { "type": "string" },
                    "new_text": { "type": "string" }
                },
                "required": ["path", "old_text", "new_text"],
                "additionalProperties": false
            }
        }
    ])
}

/// One line that says what a call does, for the user.
pub fn describe(arguments: &str) -> String {
    let json: Value = serde_json::from_str(arguments).unwrap_or_default();
    let main = json["command"].as_str().or(json["path"].as_str());
    main.unwrap_or(arguments).to_string()
}

impl Tools {
    /// Commands start in `folder`, and relative paths begin there. Long command
    /// output is kept in `logs`.
    pub fn new(folder: PathBuf, logs: PathBuf) -> Self {
        Self {
            folder,
            logs,
            count: AtomicU32::new(0),
        }
    }

    /// Problems are reported to the model as a result, so that it can correct
    /// itself.
    pub async fn run(&self, name: &str, arguments: &str) -> Output {
        let result = match serde_json::from_str::<Value>(arguments) {
            Ok(args) if args.is_object() => match name {
                "shell" => self.shell(&args).await,
                "read" => self.read(&args),
                "edit" => self.edit(&args).map(|text| Output::text(true, text)),
                other => Err(anyhow::anyhow!("there is no tool named '{other}'")),
            },
            _ => Err(anyhow::anyhow!("the arguments are not a JSON object")),
        };
        result.unwrap_or_else(|error| Output::text(false, format!("Error: {error:#}")))
    }

    async fn shell(&self, args: &Value) -> Result<Output> {
        let command = text(args, "command")?;
        let timeout = whole_number(args, "timeout_seconds")?.unwrap_or(DEFAULT_TIMEOUT);

        // Output goes to a file and not a pipe. A process that the command leaves
        // running then cannot keep us waiting, and can still write.
        std::fs::create_dir_all(&self.logs)
            .with_context(|| format!("cannot create {}", self.logs.display()))?;
        let number = self.count.fetch_add(1, Ordering::Relaxed);
        let path = self
            .logs
            .join(format!("{}-{number}.log", std::process::id()));
        let log = std::fs::File::create(&path)
            .with_context(|| format!("cannot create {}", path.display()))?;

        let mut child = tokio::process::Command::new("bash")
            .arg("-c")
            .arg(command)
            .current_dir(&self.folder)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            // Its own process group, so that everything it starts can be stopped.
            .process_group(0)
            .envs([
                ("PAGER", "cat"),
                ("GIT_PAGER", "cat"),
                ("SYSTEMD_PAGER", "cat"),
            ])
            .env("GIT_TERMINAL_PROMPT", "0")
            .spawn()
            .context("cannot start bash")?;
        let pid = child.id().and_then(|id| Pid::from_raw(id as i32));
        let pid = pid.context("bash has no process number")?;

        let mut group = Group(Some(pid));
        let status = tokio::time::timeout(Duration::from_secs(timeout), child.wait()).await;
        let (ok, mut head) = match status {
            Ok(status) => {
                let status = status?;
                group.0 = None; // Finished: leave what it started on purpose.
                (status.success(), format!("[{status}]"))
            }
            Err(_) => {
                drop(group);
                (false, format!("[stopped after {timeout} s: time limit]"))
            }
        };
        let (output, shortened) = shorten(&path)?;
        if ok && test_kill_process_group(pid).is_ok() {
            head += &format!(
                "\n[still running in the background; output: {}; stop it with: kill -- -{}]",
                path.display(),
                pid.as_raw_nonzero()
            );
        } else if !shortened {
            let _ = std::fs::remove_file(&path);
        }
        Ok(Output::text(
            ok,
            format!("{head}\n{output}").trim_end().to_string(),
        ))
    }

    fn read(&self, args: &Value) -> Result<Output> {
        let path = self.path(args)?;
        let first = whole_number(args, "first_line")?.unwrap_or(1).max(1);
        if let Some(url) = image(&path)? {
            let text = format!("Image {}", path.display());
            return Ok(Output {
                ok: true,
                text,
                image: Some(url),
            });
        }

        let content = read_text(&path)?;
        let total = content.lines().count() as u64;
        if first > total.max(1) {
            bail!("the file has only {total} lines");
        }
        let mut result = String::new();
        let lines = content.split_inclusive('\n').skip(first as usize - 1);
        for (line_number, line) in (first..).zip(lines) {
            if result.len() + line.len() > MAX_OUTPUT {
                if result.is_empty() {
                    bail!(
                        "line {line_number} is too long to show; use shell, for example `cut -c`"
                    );
                }
                result += &format!(
                    "[shortened: {total} lines in total, continue with first_line {line_number}]"
                );
                break;
            }
            result += line;
        }
        if result.is_empty() {
            result = "[the file is empty]".into();
        }
        Ok(Output::text(true, result))
    }

    fn edit(&self, args: &Value) -> Result<String> {
        let path = self.path(args)?;
        let old = text(args, "old_text")?;
        let new = text(args, "new_text")?;

        if old.is_empty() {
            if let Some(folder) = path.parent() {
                std::fs::create_dir_all(folder)
                    .with_context(|| format!("cannot create {}", folder.display()))?;
            }
            let mut file = std::fs::File::create_new(&path)
                .with_context(|| format!("cannot create {}", path.display()))?;
            file.write_all(new.as_bytes())?;
            return Ok(format!("Created {}", path.display()));
        }

        // Follow links, so that the file changes and not the link.
        let real = path
            .canonicalize()
            .with_context(|| format!("cannot open {}", path.display()))?;
        if real.starts_with("/nix/store") {
            bail!(
                "{} is made by Nix and cannot be changed here. Change its source, usually in \
                 ~/Nixdotfiles, and rebuild.",
                path.display()
            );
        }
        let content = read_text(&real)?;
        match content.matches(old).count() {
            1 => {}
            0 => bail!("old_text is not in the file"),
            n => bail!("old_text is in the file {n} times; include more text around it"),
        }
        std::fs::write(&real, content.replacen(old, new, 1))
            .with_context(|| format!("cannot write {}", real.display()))?;
        Ok(format!("Changed {}", path.display()))
    }

    fn path(&self, args: &Value) -> Result<PathBuf> {
        let path = text(args, "path")?;
        Ok(match (path.strip_prefix("~/"), std::env::var_os("HOME")) {
            (Some(rest), Some(home)) => Path::new(&home).join(rest),
            _ => self.folder.join(path), // An absolute path replaces the folder.
        })
    }
}

/// Kills the process group when dropped, also when the work is cancelled.
struct Group(Option<Pid>);

impl Drop for Group {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            let _ = kill_process_group(pid, Signal::KILL);
        }
    }
}

fn whole_number(args: &Value, name: &str) -> Result<Option<u64>> {
    match &args[name] {
        Value::Null => Ok(None),
        value => {
            Ok(Some(value.as_u64().with_context(|| {
                format!("{name} must be a whole number")
            })?))
        }
    }
}

/// The file as a data URL if it is an image, judged by its first bytes.
fn image(path: &Path) -> Result<Option<String>> {
    let file =
        std::fs::File::open(path).with_context(|| format!("cannot read {}", path.display()))?;
    let mut start = Vec::new();
    if (&file).take(12).read_to_end(&mut start).is_err() {
        return Ok(None); // For example a folder. Reading it as text explains it.
    }
    let kind = match start.as_slice() {
        [0x89, b'P', b'N', b'G', ..] => "png",
        [0xff, 0xd8, 0xff, ..] => "jpeg",
        [b'G', b'I', b'F', b'8', ..] => "gif",
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P'] => "webp",
        _ => return Ok(None),
    };
    if file.metadata()?.len() > MAX_IMAGE {
        bail!("the image is larger than 10 MB; make a smaller copy first");
    }
    let data = base64::engine::general_purpose::STANDARD.encode(std::fs::read(path)?);
    Ok(Some(format!("data:image/{kind};base64,{data}")))
}

fn text<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args.get(name)
        .and_then(Value::as_str)
        .with_context(|| format!("'{name}' is missing or not text"))
}

fn read_text(path: &Path) -> Result<String> {
    let bytes = std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))?;
    String::from_utf8(bytes)
        .ok()
        .with_context(|| format!("{} is not a text file", path.display()))
}

/// The output of a command: all of it, or its start and end. Reads no more than
/// it returns, because a log can be larger than memory.
fn shorten(path: &Path) -> Result<(String, bool)> {
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    let mut start = Vec::new();
    if size <= MAX_OUTPUT as u64 {
        file.take(MAX_OUTPUT as u64).read_to_end(&mut start)?;
        return Ok((String::from_utf8_lossy(&start).into_owned(), false));
    }
    let (first, last) = (MAX_OUTPUT as u64 / 3, MAX_OUTPUT as u64 * 2 / 3);
    (&file).take(first).read_to_end(&mut start)?;
    let mut end = Vec::new();
    file.seek(SeekFrom::Start(size - last))?;
    file.take(last).read_to_end(&mut end)?;
    Ok((
        format!(
            "{}\n[... {} bytes left out; full output: {} ...]\n{}",
            String::from_utf8_lossy(&start),
            size - first - last,
            path.display(),
            String::from_utf8_lossy(&end)
        ),
        true,
    ))
}
