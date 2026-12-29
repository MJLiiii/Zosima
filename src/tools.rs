//! The model's tools. They are few and general on purpose: everything else is a
//! program that the model starts with `shell`.

use anyhow::{Context, Result, bail};
use base64::Engine;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;
use rustix::process::{Pid, Signal, getgid, getuid, kill_process_group, test_kill_process_group};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};

/// Longest text result given to the model, in bytes.
const MAX_OUTPUT: usize = 30_000;
/// Largest finished command log kept untouched on disk before trimming its middle.
const MAX_KEPT_LOG: u64 = 16 * 1024 * 1024;
/// How much of the start and end to keep when trimming an oversized finished log.
const TRIM_LOG_KEEP: u64 = 1024 * 1024;
/// Largest log file a running command may produce before Zosima stops it early.
pub const MAX_LIVE_LOG: u64 = 512 * 1024 * 1024;
const MAX_IMAGE: u64 = 10_000_000;
/// For audio, video and PDF.
const MAX_FILE: u64 = 20_000_000;
/// Largest text file that `edit` loads into memory.
const MAX_EDIT: u64 = 20_000_000;
/// Largest text file for which `read` counts all remaining lines after shortening.
const MAX_LINE_COUNT_BYTES: u64 = 10_000_000;
/// Time limit for `read`, so that a pipe with no writer cannot hang the task.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_TIMEOUT: u64 = 120;
/// Largest `timeout_seconds` accepted by `shell`, so Tokio timers cannot overflow.
const MAX_TIMEOUT: u64 = 86_400;
/// Counts the commands of this process, for their names.
static COMMANDS: AtomicU32 = AtomicU32::new(0);
/// Background threads finishing `Group::drop` process-group kills so `wait_for_stops`
/// can join them before `std::process::exit`.
static STOP_THREADS: Mutex<Vec<JoinHandle<()>>> = Mutex::new(Vec::new());
/// The most memory that one command may use.
const MEMORY: &str = "MemoryMax=50%";

/// Where this program is in the sandbox.
const SANDBOX_PROGRAM: &str = "/run/zosima";
/// Where the sandbox asks for the addresses of internet names.
const NAMES: &str = "169.254.1.1";
/// What the sandbox may read outside its folder. No files of the user, and no
/// sockets of services.
const SANDBOX_READS: [&str; 16] = [
    "/nix/store",
    "/run/current-system",
    "/bin",
    "/usr",
    "/lib64",
    "/etc/static",
    "/etc/profiles",
    "/etc/ssl",
    "/etc/fonts", // Chromium crashes without it.
    "/etc/nsswitch.conf",
    "/etc/hosts",
    "/etc/services",
    "/etc/protocols",
    "/etc/passwd",
    "/etc/group",
    "/etc/localtime",
];

#[derive(Clone)]
pub struct Tools {
    folder: PathBuf,
    logs: PathBuf,
    /// This program, if the tools may see only the folder.
    sandbox: Option<PathBuf>,
    /// Added to the environment of commands.
    env: Vec<(&'static str, String)>,
    grace: Duration,
    read_timeout: Duration,
    max_live_log: u64,
    /// The start of the names of systemd units and output files.
    name: String,
}

pub struct Output {
    pub ok: bool,
    pub text: String,
    /// An image or another file, as the part of the content that the model gets.
    pub media: Option<Value>,
}

impl Output {
    pub fn text(ok: bool, text: String) -> Self {
        Self {
            ok,
            text,
            media: None,
        }
    }

    /// In the form the model gets it.
    pub fn into_content(self) -> Value {
        match self.media {
            None => self.text.into(),
            Some(media) => json!([{ "type": "input_text", "text": self.text }, media]),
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
                output is shortened, and the output is kept in a file (very large finished logs \
                are trimmed to their first and last 1 MB). To leave something running, end the \
                command with `&`.",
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
            "description": "Read a text file, look at an image (PNG, JPEG, GIF or WebP) or a video (MP4, \
                WebM or MOV), listen to audio (OGG, MP3, WAV, FLAC, M4A, AAC or WEBA), or read a PDF. \
                Images can have up to 10 MB, and audio, video and PDF up to 20 MB.",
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
        },
        {
            "type": "function",
            "name": "context",
            "description": "Replace your conversation with a shorter one: your summary, and the steps \
                you want to keep word for word. Everything else leaves your conversation. Use it \
                alone, not together with other tools.",
            "strict": false,
            "parameters": {
                "type": "object",
                "properties": {
                    "summary": {
                        "type": "string",
                        "description": "All you need to continue: what the user wants, their rules \
                            and wishes, what is done, what is left, and facts such as paths."
                    },
                    "keep": {
                        "type": "array",
                        "items": { "type": "integer" },
                        "description": "Step numbers of messages and results to keep unchanged."
                    }
                },
                "required": ["summary"],
                "additionalProperties": false
            }
        }
    ])
}

/// One line that says what a call does, for the user.
pub fn describe(arguments: &str) -> String {
    let json: Value = serde_json::from_str(arguments).unwrap_or_default();
    let main = ["command", "path", "summary"]
        .iter()
        .find_map(|name| json[name].as_str());
    main.unwrap_or(arguments).to_string()
}

impl Tools {
    /// Commands start in `folder`, and relative paths begin there. Long command
    /// output is kept in `logs`.
    pub fn new(folder: PathBuf, logs: PathBuf) -> Self {
        Self {
            folder,
            logs,
            sandbox: None,
            env: Vec::new(),
            grace: Duration::from_secs(5),
            read_timeout: READ_TIMEOUT,
            max_live_log: MAX_LIVE_LOG,
            name: names(),
        }
    }

    /// The tools see only the folder, and commands have no access to the rest of
    /// the machine. `program` is the file of this program.
    pub fn in_sandbox(mut self, program: PathBuf) -> Self {
        self.sandbox = Some(program);
        self
    }

    /// Adds a variable to the environment of commands.
    pub fn with_env(mut self, name: &'static str, value: String) -> Self {
        self.env.push((name, value));
        self
    }

    /// Commands and their output files get names that start with this task.
    pub fn for_task(mut self, id: i64) -> Self {
        self.name = format!("{}-{id}", names());
        self
    }

    /// How long a command that must stop may take to end by itself.
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// How long `read` waits on a pipe before failing.
    pub fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// Largest output file a running command may produce before it is stopped early.
    pub fn with_max_live_log(mut self, bytes: u64) -> Self {
        self.max_live_log = bytes;
        self
    }

    /// Problems are reported to the model as a result, so that it can correct
    /// itself.
    pub async fn run(&self, name: &str, arguments: &str) -> Output {
        let result = match serde_json::from_str::<Value>(arguments) {
            Ok(args) if args.is_object() => match name {
                "shell" => self.shell(&args).await,
                "read" | "edit" if self.sandbox.is_some() => self.inside(name, arguments).await,
                "read" => self.read(&args).await,
                "edit" => self.edit(&args).await.map(|text| Output::text(true, text)),
                other => Err(anyhow::anyhow!("there is no tool named '{other}'")),
            },
            _ => Err(anyhow::anyhow!("the arguments are not a JSON object")),
        };
        result.unwrap_or_else(|error| Output::text(false, format!("Error: {error:#}")))
    }

    async fn shell(&self, args: &Value) -> Result<Output> {
        let command = text(args, "command")?;
        let timeout = whole_number(args, "timeout_seconds")?.unwrap_or(DEFAULT_TIMEOUT);
        if timeout == 0 {
            bail!("timeout_seconds must be at least 1");
        }
        if timeout > MAX_TIMEOUT {
            bail!("timeout_seconds must be at most {MAX_TIMEOUT}");
        }

        // Output goes to a file and not a pipe. A process that the command leaves
        // running then cannot keep us waiting, and can still write.
        std::fs::create_dir_all(&self.logs)
            .with_context(|| format!("cannot create {}", self.logs.display()))?;
        let number = COMMANDS.fetch_add(1, Ordering::Relaxed);
        let name = format!("{}-{}-{number}", self.name, std::process::id());
        let path = self.logs.join(format!("{name}.log"));
        let _ = std::fs::remove_file(&path);
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("cannot create {}", path.display()))?;

        let unit = has_units().then_some(name);
        let child = match self
            .command("bash", true, unit.as_deref())
            .and_then(|mut cmd| {
                cmd.arg("-c")
                    .arg(command)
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
                    .env_remove("NOTIFY_SOCKET")
                    .spawn()
                    .context("cannot start the command")
            }) {
            Ok(child) => child,
            Err(error) => {
                let _ = std::fs::remove_file(&path);
                return Err(error);
            }
        };
        let pid = child.id().and_then(|id| Pid::from_raw(id as i32));
        let pid = pid.context("bash has no process number")?;

        let mut group = Group {
            child: Some(child),
            pid: Some(pid),
            grace: self.grace,
            unit: unit.clone(),
        };
        enum WaitOutcome {
            Finished(std::io::Result<std::process::ExitStatus>),
            TimedOut,
            LogExceeded,
        }
        let deadline = tokio::time::sleep(Duration::from_secs(timeout));
        tokio::pin!(deadline);
        let mut check_log = tokio::time::interval(Duration::from_millis(500));
        check_log.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        check_log.tick().await;
        let outcome = loop {
            tokio::select! {
                status = group.wait() => break WaitOutcome::Finished(status),
                () = &mut deadline => break WaitOutcome::TimedOut,
                _ = check_log.tick() => {
                    if std::fs::metadata(&path).is_ok_and(|m| m.len() > self.max_live_log) {
                        break WaitOutcome::LogExceeded;
                    }
                }
            }
        };
        let finished = matches!(outcome, WaitOutcome::Finished(_));
        let (ok, mut head) = match outcome {
            WaitOutcome::Finished(status) => {
                let status = status?;
                group.disarm(); // Finished: leave what it started on purpose.
                let mut head = format!("[{status}]");
                if unit.is_some() && matches!(status.signal(), Some(9 | 15)) {
                    head += "\n[something stopped it; maybe it needed more memory than its limit]";
                }
                (status.success(), head)
            }
            WaitOutcome::TimedOut => {
                // Stop the process group off the async worker threads, and wait
                // so the log file is complete before reading it.
                let _ = tokio::task::spawn_blocking(move || group.stop()).await;
                (false, format!("[stopped after {timeout} s: time limit]"))
            }
            WaitOutcome::LogExceeded => {
                let _ = tokio::task::spawn_blocking(move || group.stop()).await;
                let limit = if self.max_live_log >= 1024 * 1024 {
                    format!("{} MB", self.max_live_log / (1024 * 1024))
                } else {
                    format!("{} bytes", self.max_live_log)
                };
                (false, format!("[stopped: output exceeded {limit}]"))
            }
        };
        let still_running = finished
            && match &unit {
                Some(unit) => unit_has_processes(&format!("{unit}.scope")),
                None => !matches!(test_kill_process_group(pid), Err(Errno::SRCH)),
            };
        let orig_size = std::fs::metadata(&path).ok().map(|m| m.len());
        let trimmed = !still_running
            && trim_log(&path, MAX_KEPT_LOG, TRIM_LOG_KEEP, TRIM_LOG_KEEP).unwrap_or(false);
        let (output, shortened) = match shorten(&path, trimmed, orig_size) {
            Ok(res) => res,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                ("[the output file was removed]".into(), false)
            }
            Err(error) => return Err(error.into()),
        };
        if still_running {
            let stop = match &unit {
                Some(unit) => format!("systemctl --user stop {unit}.scope"),
                None => format!("kill -- -{}", pid.as_raw_nonzero()),
            };
            head += &format!(
                "\n[still running in the background; output: {}; stop it with: {stop}]",
                path.display()
            );
        } else if !shortened {
            let _ = std::fs::remove_file(&path);
        }
        Ok(Output::text(
            ok,
            format!("{head}\n{output}").trim_end().to_string(),
        ))
    }

    /// A command that starts in the folder, and in the sandbox if there is one.
    /// With `unit`, it runs in its own systemd unit with a memory limit.
    fn command(&self, program: &str, internet: bool, unit: Option<&str>) -> Result<Command> {
        let start = |program: &str| {
            let mut command = match unit {
                None => Command::new(program),
                Some(unit) => {
                    let mut command = Command::new("systemd-run");
                    command.args(["--user", "--scope", "--quiet", "--collect"]);
                    // Otherwise it changes `$$` and `${NAME}` before bash sees them.
                    command.arg("--expand-environment=no");
                    command.args(["--slice=zosima", &format!("--unit={unit}")]);
                    command.args(["-p", MEMORY, "-p", "MemorySwapMax=0"]);
                    // All of it at once. Otherwise the rest of a pipe could still succeed.
                    command.args(["-p", "OOMPolicy=kill"]);
                    command.args(["-p", &format!("TimeoutStopSec={}", self.grace.as_secs())]);
                    command.args(["--", program]);
                    command
                }
            };
            // Do not inherit zosima.service's OOMScoreAdjust=-500 so a runaway command
            // is killed before the service or system daemons.
            // SAFETY: open, write and close are async-signal-safe and do not allocate.
            unsafe {
                command.pre_exec(|| {
                    if let Ok(fd) = rustix::fs::open(
                        c"/proc/self/oom_score_adj",
                        OFlags::WRONLY | OFlags::CLOEXEC,
                        Mode::empty(),
                    ) {
                        let _ = rustix::io::write(&fd, b"0\n");
                    }
                    Ok(())
                });
            }
            command
        };
        let Some(this_program) = &self.sandbox else {
            let mut command = start(program);
            command
                .current_dir(&self.folder)
                .envs(self.env.iter().cloned());
            return Ok(command);
        };
        // Everything is separate from the machine. pasta adds the internet, but not
        // the services that listen only on this machine.
        let mut command = start(if internet { "pasta" } else { "bwrap" });
        if internet {
            std::fs::create_dir_all(&self.logs)
                .with_context(|| format!("cannot create {}", self.logs.display()))?;
            let names = self.logs.join("resolv.conf");
            std::fs::write(&names, format!("nameserver {NAMES}\n"))
                .with_context(|| format!("cannot write {}", names.display()))?;
            command.args([
                "--quiet",
                "--config-net",
                "--no-map-gw",
                // An IPv6 address that is ready late interrupts Chromium.
                "--ipv4-only",
                "--dns-forward",
                NAMES,
            ]);
            command.args(["-t", "none", "-u", "none", "-T", "none", "-U", "none"]);
            command.args(["--", "bwrap"]);
        }
        command.args([
            "--unshare-user",
            "--unshare-pid",
            "--unshare-ipc",
            "--unshare-uts",
        ]);
        command.args(["--unshare-cgroup-try", "--die-with-parent", "--new-session"]);
        if !internet {
            command.arg("--unshare-net");
        }
        let (user, group) = (getuid().as_raw(), getgid().as_raw());
        command.args(["--uid", &user.to_string(), "--gid", &group.to_string()]);
        command.args(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"]);
        // The programs of the system, and what they need for the internet.
        for path in SANDBOX_READS {
            command.args(["--ro-bind-try", path, path]);
        }
        command
            .arg("--ro-bind")
            .arg(this_program)
            .arg(SANDBOX_PROGRAM);
        // An empty home, which is gone after each command.
        let home = std::env::var_os("HOME").unwrap_or("/tmp".into());
        command.arg("--dir").arg(&home);
        command.arg("--ro-bind-try").arg(&self.logs).arg(&self.logs);
        if internet {
            let names = self.logs.join("resolv.conf");
            command.arg("--ro-bind").arg(names).arg("/etc/resolv.conf");
        }
        command.arg("--bind").arg(&self.folder).arg(&self.folder);
        command.arg("--chdir").arg(&self.folder);
        // Variables can contain keys.
        command
            .arg("--clearenv")
            .arg("--setenv")
            .arg("HOME")
            .arg(&home);
        for name in ["PATH", "LANG", "TERM", "USER"] {
            if let Some(value) = std::env::var_os(name) {
                command.args(["--setenv", name]).arg(value);
            }
        }
        for (name, value) in [
            ("PAGER", "cat"),
            ("GIT_PAGER", "cat"),
            ("GIT_TERMINAL_PROMPT", "0"),
        ] {
            command.args(["--setenv", name, value]);
        }
        command.arg("--").arg(program);
        Ok(command)
    }

    /// Runs `read` or `edit` in the sandbox. A check of the path would not be
    /// enough: a program in the sandbox can replace a file with a link.
    async fn inside(&self, name: &str, arguments: &str) -> Result<Output> {
        let mut child = self
            .command(SANDBOX_PROGRAM, false, None)?
            .args(["tool", name])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("cannot start the sandbox")?;
        let mut stdin = child.stdin.take().context("no input")?;
        let send = async move { stdin.write_all(arguments.as_bytes()).await };
        let limit = self.read_timeout + Duration::from_secs(10);
        let (sent, output) = tokio::time::timeout(limit, async {
            tokio::join!(send, child.wait_with_output())
        })
        .await
        .map_err(|_| anyhow::anyhow!("the sandbox timed out after {} s", limit.as_secs()))?;
        let output = output?;
        let Ok(mut result) = serde_json::from_slice::<Value>(&output.stdout) else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stderr = stderr.trim();
            if !stderr.is_empty() {
                bail!("the sandbox failed: {stderr}");
            }
            sent?;
            bail!("the sandbox failed");
        };
        Ok(Output {
            ok: result["ok"] == true,
            text: result["text"].as_str().unwrap_or_default().into(),
            media: Some(result["media"].take()).filter(|media| !media.is_null()),
        })
    }

    async fn read(&self, args: &Value) -> Result<Output> {
        let path = self.path(args)?;
        let first = whole_number(args, "first_line")?.unwrap_or(1).max(1);
        let timeout = self.read_timeout;
        // On its own thread, so that several can read at the same time.
        tokio::task::spawn_blocking(move || read_file(&path, first, timeout)).await?
    }

    async fn edit(&self, args: &Value) -> Result<String> {
        let path = self.path(args)?;
        let old = text(args, "old_text")?.to_string();
        let new = text(args, "new_text")?.to_string();
        tokio::task::spawn_blocking(move || edit_file(&path, &old, &new)).await?
    }

    fn path(&self, args: &Value) -> Result<PathBuf> {
        let path = text(args, "path")?;
        Ok(match std::env::var_os("HOME") {
            Some(home) if path == "~" => PathBuf::from(home),
            Some(home) => match path.strip_prefix("~/") {
                Some(rest) => Path::new(&home).join(rest),
                None => self.folder.join(path), // An absolute path replaces the folder.
            },
            None => self.folder.join(path),
        })
    }
}

/// Edits a text file on a blocking thread. Opens with `O_NONBLOCK` and validates
/// metadata on the opened file descriptor so a FIFO cannot hang the edit tool.
fn edit_file(path: &Path, old: &str, new: &str) -> Result<String> {
    if old.is_empty() {
        if let Some(folder) = path.parent() {
            std::fs::create_dir_all(folder)
                .with_context(|| format!("cannot create {}", folder.display()))?;
        }
        let mut file = std::fs::File::create_new(path)
            .with_context(|| format!("cannot create {}", path.display()))?;
        if let Err(error) = file.write_all(new.as_bytes()).and_then(|()| file.flush()) {
            drop(file);
            let _ = std::fs::remove_file(path);
            return Err(error).with_context(|| format!("cannot write {}", path.display()));
        }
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
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(OFlags::NONBLOCK.bits() as i32)
        .open(&real)
        .with_context(|| format!("cannot read {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("cannot read {}", path.display()))?;
    if !meta.is_file() {
        bail!("{} is not a regular file", path.display());
    }
    if meta.permissions().readonly() {
        bail!("{} is read-only", path.display());
    }
    if meta.len() > MAX_EDIT {
        bail!(
            "{} is larger than {} MB; edit it with shell instead",
            path.display(),
            MAX_EDIT / 1_000_000
        );
    }
    let content = read_text(file, &real)?;
    let Some(first) = content.find(old) else {
        bail!("{}", edit_not_found(&content, old));
    };
    let step = old.chars().next().map_or(1, char::len_utf8);
    if content[first + step..].contains(old) {
        bail!("{}", edit_multiple_matches(&content, old));
    }
    let updated = format!(
        "{}{new}{}",
        &content[..first],
        &content[first + old.len()..]
    );
    if meta.nlink() > 1 || meta.uid() != getuid().as_raw() || meta.gid() != getgid().as_raw() {
        // Preserve hard links and file ownership instead of replacing the inode.
        let mut out = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(OFlags::NONBLOCK.bits() as i32)
            .open(&real)
            .with_context(|| format!("cannot write {}", real.display()))?;
        if !out
            .metadata()
            .with_context(|| format!("cannot write {}", real.display()))?
            .is_file()
        {
            bail!("{} is not a regular file", path.display());
        }
        out.set_len(0)
            .and_then(|()| out.write_all(updated.as_bytes()))
            .and_then(|()| out.flush())
            .with_context(|| format!("cannot write {}", real.display()))?;
    } else {
        write_atomic(&real, updated.as_bytes(), meta.permissions())
            .with_context(|| format!("cannot write {}", real.display()))?;
    }
    Ok(format!("Changed {}", path.display()))
}

/// 1-based line number of `byte_offset` inside `content`.
fn line_of(content: &str, byte_offset: usize) -> usize {
    content[..byte_offset]
        .bytes()
        .filter(|&b| b == b'\n')
        .count()
        + 1
}

/// Formats an actionable error when `old` is not found verbatim in `content`.
fn edit_not_found(content: &str, old: &str) -> String {
    if content.contains("\r\n")
        && !old.contains("\r\n")
        && old.contains('\n')
        && content.contains(&old.replace('\n', "\r\n"))
    {
        return "old_text is not in the file; the file uses CRLF (\\r\\n) line endings".into();
    }
    if let Some(first_line) = old.lines().next().map(str::trim).filter(|l| !l.is_empty()) {
        let lines: Vec<usize> = content
            .lines()
            .enumerate()
            .filter(|(_, line)| line.trim() == first_line)
            .map(|(i, _)| i + 1)
            .take(6)
            .collect();
        match lines.as_slice() {
            [line] => {
                return format!(
                    "old_text is not in the file (its first line is at line {line}; check whitespace or surrounding lines)"
                );
            }
            several if !several.is_empty() => {
                let shown: Vec<String> = several.iter().take(5).map(usize::to_string).collect();
                let list = if several.len() > 5 {
                    format!("{}, ...", shown.join(", "))
                } else {
                    shown.join(", ")
                };
                return format!(
                    "old_text is not in the file (its first line appears at lines {list}; check whitespace or surrounding lines)"
                );
            }
            _ => {}
        }
    }
    "old_text is not in the file".into()
}

/// Formats an actionable error when `old` matches more than one place in `content`.
fn edit_multiple_matches(content: &str, old: &str) -> String {
    let count = content.matches(old).count();
    if count > 1 {
        let shown: Vec<String> = content
            .match_indices(old)
            .take(5)
            .map(|(offset, _)| line_of(content, offset).to_string())
            .collect();
        let list = if count > 5 {
            format!("{}, ...", shown.join(", "))
        } else {
            shown.join(", ")
        };
        return format!(
            "old_text is in the file {count} times (lines {list}); include more text around it"
        );
    }
    let line = line_of(content, content.find(old).unwrap_or(0));
    format!(
        "old_text matches overlapping places in the file (line {line}); include more text around it"
    )
}

/// Writes `content` to a sibling temporary file and renames it into place so a
/// failed write does not truncate the original file.
fn write_atomic(
    path: &Path,
    content: &[u8],
    permissions: std::fs::Permissions,
) -> std::io::Result<()> {
    let Some(parent) = path.parent() else {
        return std::fs::write(path, content);
    };
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id();
    let (tmp, mut file) = {
        let mut attempt = 0;
        loop {
            let n = COMMANDS.fetch_add(1, Ordering::Relaxed);
            let tmp = parent.join(format!(".zosima-edit-{pid}-{stamp:x}-{n}"));
            match std::fs::File::create_new(&tmp) {
                Ok(file) => break (tmp, file),
                // Writable file in a directory we cannot create files in.
                Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                    return std::fs::write(path, content);
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && attempt < 16 => {
                    attempt += 1;
                }
                Err(error) => return Err(error),
            }
        }
    };
    let result = (|| {
        file.set_permissions(permissions)?;
        file.write_all(content)?;
        file.flush()?;
        drop(file);
        std::fs::rename(&tmp, path)
    })();
    if let Err(error) = result {
        let _ = std::fs::remove_file(&tmp);
        if error.kind() == std::io::ErrorKind::PermissionDenied {
            return std::fs::write(path, content);
        }
        return Err(error);
    }
    Ok(())
}

/// Stops the process group when dropped, also when the work is cancelled. First
/// it asks, so that a helper can stop its own commands too.
struct Group {
    child: Option<Child>,
    pid: Option<Pid>,
    grace: Duration,
    unit: Option<String>,
}

impl Group {
    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child
            .as_mut()
            .expect("child present while waiting")
            .wait()
            .await
    }

    fn disarm(&mut self) {
        self.pid = None;
        self.child = None;
    }

    fn stop(mut self) {
        let Some(pid) = self.pid.take() else { return };
        stop_group(self.child.take(), pid, self.grace, self.unit.take());
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        let Some(pid) = self.pid.take() else { return };
        let child = self.child.take();
        let unit = self.unit.take();
        let grace = self.grace;
        // Send SIGTERM synchronously so even an immediate process exit signals the group.
        let _ = kill_process_group(pid, Signal::TERM);
        let stop = move || stop_group(child, pid, grace, unit);
        if tokio::runtime::Handle::try_current().is_ok() {
            match std::thread::Builder::new()
                .name("zosima-stop".into())
                .spawn(stop)
            {
                Ok(handle) => {
                    let mut threads = STOP_THREADS
                        .lock()
                        .unwrap_or_else(|broken| broken.into_inner());
                    threads.retain(|h| !h.is_finished());
                    threads.push(handle);
                }
                Err(_) => {
                    let _ = kill_process_group(pid, Signal::KILL);
                }
            }
        } else {
            stop();
        }
    }
}

/// Waits for any background `Group::drop` stop threads to finish sending `SIGKILL`,
/// so an immediate `std::process::exit` cannot leave a TERM-ignoring child alive.
pub fn wait_for_stops() {
    let handles: Vec<JoinHandle<()>> = {
        let mut threads = STOP_THREADS
            .lock()
            .unwrap_or_else(|broken| broken.into_inner());
        std::mem::take(&mut *threads)
    };
    for handle in handles {
        let _ = handle.join();
    }
}

fn stop_group(mut child: Option<Child>, pid: Pid, grace: Duration, unit: Option<String>) {
    let _ = kill_process_group(pid, Signal::TERM);
    if let Some(unit) = &unit {
        // Also stops processes that left the group.
        stop_units(&format!("{unit}.scope"));
    }
    let start = Instant::now();
    while start.elapsed() < grace {
        // Reap through Child so Tokio does not later reap a reused PID.
        if let Some(child) = child.as_mut() {
            let _ = child.try_wait();
        }
        if matches!(test_kill_process_group(pid), Err(Errno::SRCH)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = kill_process_group(pid, Signal::KILL);
    if let Some(child) = child.as_mut() {
        let _ = child.try_wait();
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

/// The type of an image, audio, video or PDF file, judged by its first bytes.
pub fn media_type(path: &Path) -> Result<Option<&'static str>> {
    let file =
        std::fs::File::open(path).with_context(|| format!("cannot read {}", path.display()))?;
    let mut start = Vec::new();
    if file.take(12).read_to_end(&mut start).is_err() {
        return Ok(None); // For example a folder. Reading it as text explains it.
    }
    Ok(media_type_bytes(&start, path))
}

pub fn media_type_bytes(start: &[u8], path: &Path) -> Option<&'static str> {
    // Magic checks below expect at most 12 bytes so 4-byte kind/brand slices match.
    let start = &start[..start.len().min(12)];
    match start {
        [0x89, b'P', b'N', b'G', ..] => Some("image/png"),
        [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
        [b'G', b'I', b'F', b'8', ..] => Some("image/gif"),
        [b'R', b'I', b'F', b'F', _, _, _, _, kind @ ..] => match kind {
            b"WEBP" => Some("image/webp"),
            b"WAVE" => Some("audio/wav"),
            _ => None,
        },
        [b'O', b'g', b'g', b'S', ..] => Some("audio/ogg"),
        [b'f', b'L', b'a', b'C', ..] => Some("audio/flac"),
        // With its version, because a text can start with "ID3" too.
        [b'I', b'D', b'3', 2..=4, ..] => Some("audio/mpeg"),
        [0xff, 0xf1 | 0xf9, ..] => Some("audio/aac"),
        // Layer 2 or 3. Layer 1 would include the first bytes of UTF-16 text.
        [0xff, second, ..] if matches!(second & 0xe6, 0xe2 | 0xe4) => Some("audio/mpeg"),
        [a, b, c, d, b'f', b't', b'y', b'p', b1, b2, b3, b4]
            if {
                let box_size = u32::from_be_bytes([*a, *b, *c, *d]);
                box_size == 1 || (12..=65_536).contains(&box_size)
            } =>
        {
            match [*b1, *b2, *b3, *b4] {
                [b'M', b'4', b'A', b' '] | [b'M', b'4', b'B', b' '] => Some("audio/mp4"),
                [b'q', b't', b' ', b' '] => Some("video/quicktime"),
                // HEIC and AVIF are images in the same container.
                [b'h', b'e', b'i', b'c']
                | [b'h', b'e', b'i', b'x']
                | [b'm', b'i', b'f', b'1']
                | [b'm', b's', b'f', b'1']
                | [b'a', b'v', b'i', b'f']
                | [b'a', b'v', b'i', b's'] => None,
                _ => Some("video/mp4"),
            }
        }
        [0x1a, 0x45, 0xdf, 0xa3, ..] if path.extension().is_some_and(|e| e == "weba") => {
            Some("audio/webm")
        }
        [0x1a, 0x45, 0xdf, 0xa3, ..] => Some("video/webm"),
        [b'%', b'P', b'D', b'F', b'-', ..] => Some("application/pdf"),
        _ => None,
    }
}

/// Reads a FIFO opened with `O_NONBLOCK` using `poll` so that a pipe with no
/// writer fails at `deadline` instead of leaking a blocking thread.
struct FifoReader {
    file: std::fs::File,
    deadline: Instant,
    timeout: Duration,
    display: String,
}

impl FifoReader {
    fn timed_out(&self) -> std::io::Error {
        let message = if self.timeout.as_secs() > 0 {
            format!(
                "reading {} timed out after {} s",
                self.display,
                self.timeout.as_secs()
            )
        } else {
            format!("reading {} timed out", self.display)
        };
        std::io::Error::new(std::io::ErrorKind::TimedOut, message)
    }
}

impl Read for FifoReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let Some(remaining) = self.deadline.checked_duration_since(Instant::now()) else {
                return Err(self.timed_out());
            };
            let mut fds = [PollFd::new(&self.file, PollFlags::IN)];
            let wait = Timespec {
                tv_sec: remaining.as_secs() as _,
                tv_nsec: remaining.subsec_nanos() as _,
            };
            match poll(&mut fds, Some(&wait)) {
                Ok(0) => return Err(self.timed_out()),
                Ok(_) => match self.file.read(buf) {
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                    other => return other,
                },
                Err(Errno::INTR) => continue,
                Err(error) => return Err(std::io::Error::from(error)),
            }
        }
    }
}

/// A text from line `first`, or the file itself if it is an image or similar.
/// Streams text files so that a large file cannot exhaust the service's memory.
fn read_file(path: &Path, first: u64, timeout: Duration) -> Result<Output> {
    let meta =
        std::fs::metadata(path).with_context(|| format!("cannot read {}", path.display()))?;
    if !meta.is_file() && !meta.file_type().is_fifo() {
        bail!("{} is not a regular file", path.display());
    }

    // Open with O_NONBLOCK so a FIFO with no writer never blocks in open(2),
    // and re-check the opened file's metadata to avoid a TOCTOU swap.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(OFlags::NONBLOCK.bits() as i32)
        .open(path)
        .with_context(|| format!("cannot read {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("cannot read {}", path.display()))?;
    if meta.is_file() {
        let mut file = file;
        let mut head = [0u8; 8192];
        let mut n = 0;
        while n < head.len() {
            match file.read(&mut head[n..]) {
                Ok(0) => break,
                Ok(k) => n += k,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    return Err(error).with_context(|| format!("cannot read {}", path.display()));
                }
            }
        }
        file.seek(SeekFrom::Start(0))
            .with_context(|| format!("cannot read {}", path.display()))?;
        if n > 0
            && let Some(kind) = media_type_bytes(&head[..n], path)
        {
            return read_media(file, path, kind);
        }
        read_stream(BufReader::new(file), path, meta.len(), first)
    } else if meta.file_type().is_fifo() {
        let reader = FifoReader {
            file,
            deadline: Instant::now() + timeout,
            timeout,
            display: path.display().to_string(),
        };
        read_stream(BufReader::new(reader), path, 0, first)
    } else {
        bail!("{} is not a regular file", path.display());
    }
}

fn read_stream<R: Read>(
    mut reader: BufReader<R>,
    path: &Path,
    size: u64,
    first: u64,
) -> Result<Output> {
    let mut line_number: u64 = 1;
    let mut result = Vec::new();
    let mut current_line = Vec::new();
    let mut shortened_at: Option<u64> = None;
    let mut bytes_read: u64 = 0;
    let mut last_byte: Option<u8> = None;
    let mut checked_start = false;
    let mut counted_all = true;

    loop {
        let chunk = match reader.fill_buf() {
            Ok(chunk) => chunk,
            Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                return Err(anyhow::anyhow!("{error}"));
            }
            Err(error) => {
                return Err(error).with_context(|| format!("cannot read {}", path.display()));
            }
        };
        if chunk.is_empty() {
            break;
        }
        if !checked_start {
            checked_start = true;
            // Catch binary files right away, even when skipping to a later line.
            if std::str::from_utf8(trim_utf8_end(chunk)).is_err() {
                bail!("{} is not a text file", path.display());
            }
        }
        let mut pos = 0;
        while pos < chunk.len() {
            if shortened_at.is_some() {
                let rest = &chunk[pos..];
                line_number += rest.iter().filter(|&&b| b == b'\n').count() as u64;
                last_byte = rest.last().copied();
                bytes_read += rest.len() as u64;
                break;
            }
            let rest = &chunk[pos..];
            if line_number < first {
                if let Some(nl) = rest.iter().position(|&b| b == b'\n') {
                    line_number += 1;
                    last_byte = Some(b'\n');
                    bytes_read += (nl + 1) as u64;
                    pos += nl + 1;
                } else {
                    last_byte = rest.last().copied();
                    bytes_read += rest.len() as u64;
                    pos = chunk.len();
                }
                continue;
            }
            let nl = rest.iter().position(|&b| b == b'\n');
            let end = nl.map_or(rest.len(), |i| i + 1);
            let piece = &rest[..end];
            let remaining = MAX_OUTPUT - result.len();
            if current_line.len() + piece.len() > remaining {
                // Take just enough to verify UTF-8 so a huge binary line reports
                // "not a text file" instead of "line too long".
                let take = (remaining - current_line.len() + 1).min(piece.len());
                current_line.extend_from_slice(&piece[..take]);
                if std::str::from_utf8(trim_utf8_end(&current_line)).is_err() {
                    bail!("{} is not a text file", path.display());
                }
                if result.is_empty() {
                    bail!(
                        "line {line_number} is too long to show; use shell, for example `cut -c`"
                    );
                }
                shortened_at = Some(line_number);
                continue;
            }
            current_line.extend_from_slice(piece);
            last_byte = piece.last().copied();
            bytes_read += piece.len() as u64;
            pos += piece.len();
            if nl.is_some() {
                if std::str::from_utf8(&current_line).is_err() {
                    bail!("{} is not a text file", path.display());
                }
                result.extend_from_slice(&current_line);
                current_line.clear();
                line_number += 1;
            }
        }
        let consumed = chunk.len();
        reader.consume(consumed);
        if shortened_at.is_some()
            && (size > MAX_LINE_COUNT_BYTES || bytes_read > MAX_LINE_COUNT_BYTES)
        {
            counted_all = false;
            break;
        }
    }

    if shortened_at.is_none() && !current_line.is_empty() {
        if std::str::from_utf8(&current_line).is_err() {
            bail!("{} is not a text file", path.display());
        }
        result.extend_from_slice(&current_line);
    }

    let total = match last_byte {
        None => 0,
        Some(b'\n') => line_number - 1,
        Some(_) => line_number,
    };
    let mut text = String::from_utf8(result)
        .ok()
        .with_context(|| format!("{} is not a text file", path.display()))?;
    if let Some(next) = shortened_at {
        if counted_all {
            text +=
                &format!("[shortened: {total} lines in total, continue with first_line {next}]");
        } else {
            text += &format!("[shortened: continue with first_line {next}]");
        }
    } else if first > total.max(1) {
        bail!("the file has only {total} lines");
    } else if text.is_empty() {
        text = "[the file is empty]".into();
    }
    Ok(Output::text(true, text))
}

/// The file itself, for the model. Reads from the already-opened regular file
/// descriptor to avoid TOCTOU path swaps between detection and reading.
fn read_media(file: std::fs::File, path: &Path, kind: &str) -> Result<Output> {
    let is_image = kind.starts_with("image/");
    let (what, limit) = if is_image {
        ("Image", MAX_IMAGE)
    } else {
        ("File", MAX_FILE)
    };
    if file.metadata()?.len() > limit {
        bail!(
            "this {kind} file is larger than {} MB; make a smaller copy or a part of it first",
            limit / 1_000_000
        );
    }
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("cannot read {}", path.display()))?;
    if bytes.len() as u64 > limit {
        bail!(
            "this {kind} file is larger than {} MB; make a smaller copy or a part of it first",
            limit / 1_000_000
        );
    }
    let data = base64::engine::general_purpose::STANDARD.encode(bytes);
    let data = format!("data:{kind};base64,{data}");
    let media = if is_image {
        json!({ "type": "input_image", "image_url": data })
    } else {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        json!({ "type": "input_file", "filename": name, "file_data": data })
    };
    Ok(Output {
        ok: true,
        text: format!("{what} {}", path.display()),
        media: Some(media),
    })
}

fn text<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args.get(name)
        .and_then(Value::as_str)
        .with_context(|| format!("'{name}' is missing or not text"))
}

fn read_text(file: std::fs::File, path: &Path) -> Result<String> {
    let mut bytes = Vec::new();
    file.take(MAX_EDIT + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("cannot read {}", path.display()))?;
    if bytes.len() as u64 > MAX_EDIT {
        bail!(
            "{} is larger than {} MB; edit it with shell instead",
            path.display(),
            MAX_EDIT / 1_000_000
        );
    }
    String::from_utf8(bytes)
        .ok()
        .with_context(|| format!("{} is not a text file", path.display()))
}

/// Drops an incomplete multi-byte UTF-8 sequence at the end of a slice.
fn trim_utf8_end(bytes: &[u8]) -> &[u8] {
    let tail = bytes.len().saturating_sub(3);
    for i in (tail..bytes.len()).rev() {
        let b = bytes[i];
        if b & 0xC0 == 0x80 {
            continue;
        }
        let expected = match b {
            0x00..=0x7F => 1,
            0xC2..=0xDF => 2,
            0xE0..=0xEF => 3,
            0xF0..=0xF4 => 4,
            _ => return bytes,
        };
        return if bytes.len() - i < expected {
            &bytes[..i]
        } else {
            bytes
        };
    }
    bytes
}

/// Drops leading UTF-8 continuation bytes after slicing into the middle of text.
fn trim_utf8_start(bytes: &[u8]) -> &[u8] {
    let skip = bytes
        .iter()
        .take(3)
        .take_while(|&&b| b & 0xC0 == 0x80)
        .count();
    &bytes[skip..]
}

/// The output of a command: all of it, or its start and end. Reads no more than
/// it returns, because a log can be larger than memory.
fn shorten(path: &Path, trimmed: bool, orig_size: Option<u64>) -> std::io::Result<(String, bool)> {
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
    let start = trim_utf8_end(&start);
    let end = trim_utf8_start(&end);
    let reported_size = if trimmed {
        orig_size.unwrap_or(size).max(size)
    } else {
        size
    };
    let omitted = reported_size.saturating_sub(start.len() as u64 + end.len() as u64);
    let label = if trimmed {
        "trimmed output (first and last 1 MB)"
    } else {
        "full output"
    };
    Ok((
        format!(
            "{}\n[... {omitted} bytes left out; {label}: {} ...]\n{}",
            String::from_utf8_lossy(start),
            path.display(),
            String::from_utf8_lossy(end)
        ),
        true,
    ))
}

/// The start of all names. The tests use another one, to leave real tasks alone.
fn names() -> String {
    std::env::var("ZOSIMA_UNITS").unwrap_or_else(|_| "zosima".into())
}

/// Stops everything that commands of a task left running.
pub fn stop_all(task: i64) {
    if has_units() {
        stop_units(&format!("{}-{task}-*", names()));
    }
}

/// Scans `state_dir` and its `sandbox-*` subdirectories for command logs larger
/// than `max_bytes`. Stops any still-running systemd scope unit that owns such
/// a log, trims stopped or already-exited oversized logs to reclaim disk space,
/// and returns the stopped scopes with their pre-trim sizes.
pub fn stop_oversized_logs(state_dir: &Path, max_bytes: u64) -> Vec<(String, u64)> {
    if !has_units() {
        return Vec::new();
    }
    let prefix = names();
    stop_oversized_logs_with(
        state_dir,
        max_bytes,
        &prefix,
        MAX_KEPT_LOG,
        TRIM_LOG_KEEP,
        unit_has_processes,
        stop_units,
    )
}

fn stop_oversized_logs_with(
    state_dir: &Path,
    max_bytes: u64,
    prefix: &str,
    kept_max: u64,
    keep_edge: u64,
    has_procs: impl Fn(&str) -> bool,
    stop: impl Fn(&str),
) -> Vec<(String, u64)> {
    let mut stopped = Vec::new();
    let scan_threshold = kept_max.min(max_bytes);
    for (path, unit, size) in find_oversized_logs(state_dir, scan_threshold, prefix) {
        let scope = format!("{unit}.scope");
        if has_procs(&scope) {
            if size > max_bytes {
                stop(&scope);
                if !has_procs(&scope) {
                    let _ = trim_log(&path, kept_max, keep_edge, keep_edge);
                }
                stopped.push((scope, size));
            }
        } else {
            // Reclaim orphaned oversized logs whose scope already exited (for example
            // after a crash or a finished background command exceeding `kept_max`).
            let _ = trim_log(&path, kept_max, keep_edge, keep_edge);
        }
    }
    stopped
}

/// Finds regular `.log` files in `state_dir` and its `sandbox-*` subdirectories
/// whose stem starts with `{prefix}-` and whose size exceeds `max_bytes`.
fn find_oversized_logs(
    state_dir: &Path,
    max_bytes: u64,
    prefix: &str,
) -> Vec<(PathBuf, String, u64)> {
    let mut dirs = vec![state_dir.to_path_buf()];
    if let Ok(entries) = std::fs::read_dir(state_dir) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|ft| ft.is_dir())
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("sandbox-"))
            {
                dirs.push(entry.path());
            }
        }
    }
    let unit_prefix = format!("{prefix}-");
    let mut oversized = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if !entry.file_type().is_ok_and(|ft| ft.is_file()) {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some(stem) = name.strip_suffix(".log") else {
                continue;
            };
            if !stem.starts_with(&unit_prefix) {
                continue;
            }
            if let Ok(meta) = entry.metadata()
                && meta.len() > max_bytes
            {
                oversized.push((entry.path(), stem.to_string(), meta.len()));
            }
        }
    }
    oversized
}

/// Whether the user's systemd is there. It is not while Nix builds this program.
fn has_units() -> bool {
    std::env::var_os("XDG_RUNTIME_DIR")
        .is_some_and(|folder| Path::new(&folder).join("systemd/private").exists())
}

/// Whether any process is still running in the given user scope unit.
fn unit_has_processes(unit: &str) -> bool {
    let uid = getuid().as_raw();
    let slice = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/zosima.slice"
    ));
    if slice.is_dir() {
        let dir = slice.join(unit);
        if let Ok(events) = std::fs::read_to_string(dir.join("cgroup.events")) {
            return events.lines().any(|line| line.trim() == "populated 1");
        }
        return std::fs::read_to_string(dir.join("cgroup.procs"))
            .is_ok_and(|procs| !procs.trim().is_empty());
    }
    std::process::Command::new("systemctl")
        .args(["--user", "show", "-p", "TasksCurrent", "--value", unit])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .and_then(|text| text.trim().parse::<u64>().ok())
        .is_some_and(|tasks| tasks > 0)
}

/// Returns when all processes in the units have ended.
fn stop_units(pattern: &str) {
    let _ = std::process::Command::new("systemctl")
        .args(["--user", "--quiet", "stop", pattern])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// Keeps the first `keep_head` and last `keep_tail` bytes of an oversized finished
/// command log so a runaway command does not consume gigabytes on disk. Aligns both
/// cuts to UTF-8 boundaries so the trimmed log stays readable as text.
fn trim_log(path: &Path, max_bytes: u64, keep_head: u64, keep_tail: u64) -> std::io::Result<bool> {
    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    if size <= max_bytes || size <= keep_head.saturating_add(keep_tail) {
        return Ok(false);
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let seq = COMMANDS.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("cmd.log");
    let tmp_path = path.with_file_name(format!(
        ".{file_name}.{}.{stamp:x}.{seq}.tmp",
        std::process::id()
    ));
    let mut tmp = std::fs::File::create_new(&tmp_path)?;
    let result = (|| -> std::io::Result<()> {
        let head_prefix = keep_head.saturating_sub(4);
        let head_copied = std::io::copy(&mut (&file).take(head_prefix), &mut tmp)?;
        let mut head_edge = [0u8; 4];
        let head_edge_want = (keep_head - head_prefix) as usize;
        let mut head_edge_len = 0;
        while head_edge_len < head_edge_want {
            let n = file.read(&mut head_edge[head_edge_len..head_edge_want])?;
            if n == 0 {
                break;
            }
            head_edge_len += n;
        }
        let head_aligned = trim_utf8_end(&head_edge[..head_edge_len]);
        tmp.write_all(head_aligned)?;
        let actual_head = head_copied + head_aligned.len() as u64;

        file.seek(SeekFrom::Start(size - keep_tail))?;
        let mut tail_edge = [0u8; 4];
        let tail_edge_want = keep_tail.min(4) as usize;
        let mut tail_edge_len = 0;
        while tail_edge_len < tail_edge_want {
            let n = file.read(&mut tail_edge[tail_edge_len..tail_edge_want])?;
            if n == 0 {
                break;
            }
            tail_edge_len += n;
        }
        let tail_aligned = trim_utf8_start(&tail_edge[..tail_edge_len]);
        let tail_skipped = (tail_edge_len - tail_aligned.len()) as u64;
        let actual_tail = keep_tail.saturating_sub(tail_skipped);
        let omitted = size.saturating_sub(actual_head.saturating_add(actual_tail));
        writeln!(tmp, "\n[... {omitted} bytes trimmed from log ...]")?;
        tmp.write_all(tail_aligned)?;
        std::io::copy(
            &mut (&file).take(keep_tail.saturating_sub(tail_edge_len as u64)),
            &mut tmp,
        )?;
        tmp.flush()?;
        drop(tmp);
        std::fs::rename(&tmp_path, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result.map(|()| true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_log_compacts_oversized_finished_logs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cmd.log");
        let content = format!("{}{}{}", "A".repeat(100), "M".repeat(500), "Z".repeat(100));
        std::fs::write(&path, &content).unwrap();

        // Below max_bytes: left untouched.
        assert!(!trim_log(&path, 1000, 50, 50).unwrap());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), content);

        // Above max_bytes: keeps head + marker + tail.
        assert!(trim_log(&path, 200, 50, 60).unwrap());
        let trimmed = std::fs::read_to_string(&path).unwrap();
        assert!(trimmed.starts_with(&"A".repeat(50)), "{trimmed}");
        assert!(trimmed.ends_with(&"Z".repeat(60)), "{trimmed}");
        assert!(trimmed.contains("590 bytes trimmed from log"), "{trimmed}");
        assert!(!path.with_extension("log.tmp").exists());
    }

    #[test]
    fn trim_log_aligns_utf8_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("utf8.log");
        // 4-byte emoji repeated 100 times = 400 bytes; cut offsets 17 and 19 fall mid-codepoint.
        let content = "😀".repeat(100);
        std::fs::write(&path, &content).unwrap();

        assert!(trim_log(&path, 100, 17, 19).unwrap());
        let trimmed = std::fs::read_to_string(&path).expect("trimmed log must be valid UTF-8");
        assert!(trimmed.starts_with(&"😀".repeat(4)), "{trimmed}");
        assert!(trimmed.ends_with(&"😀".repeat(4)), "{trimmed}");
        assert!(trimmed.contains("368 bytes trimmed from log"), "{trimmed}");
    }

    #[test]
    fn shorten_reports_trimmed_log_accurately() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.log");
        let content = format!("{}{}", "A".repeat(20_000), "Z".repeat(25_000));
        std::fs::write(&path, &content).unwrap();

        let (out_full, shortened) = shorten(&path, false, Some(45_000)).unwrap();
        assert!(shortened);
        assert!(
            out_full.contains("15000 bytes left out; full output:"),
            "{out_full}"
        );

        let (out_trimmed, shortened) = shorten(&path, true, Some(20_000_000)).unwrap();
        assert!(shortened);
        assert!(
            out_trimmed.contains("19970000 bytes left out; trimmed output (first and last 1 MB):"),
            "{out_trimmed}"
        );
    }

    #[tokio::test]
    async fn edit_rejects_overlapping_matches_and_write_atomic_avoids_collisions() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("overlap.txt");
        std::fs::write(&file, "aaa\n").unwrap();
        let tools = Tools::new(dir.path().into(), dir.path().join("logs"));
        let res = tools
            .run(
                "edit",
                &json!({"path": "overlap.txt", "old_text": "aa", "new_text": "bb"}).to_string(),
            )
            .await;
        assert!(!res.ok, "overlapping edit should fail: {}", res.text);
        assert!(
            res.text.contains("overlapping"),
            "unexpected error: {}",
            res.text
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "aaa\n");

        // Pre-existing leftover temp file does not block write_atomic.
        let leftover = dir
            .path()
            .join(format!(".zosima-edit-{}-0", std::process::id()));
        std::fs::write(&leftover, "stale").unwrap();
        let meta = std::fs::metadata(&file).unwrap();
        write_atomic(&file, b"updated\n", meta.permissions()).unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "updated\n");
    }

    #[test]
    fn find_oversized_logs_scans_state_and_sandbox_dirs_without_following_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();

        // Top-level oversized log matching prefix -> found.
        let big = state.join("zosima-7-100-1.log");
        std::fs::write(&big, vec![b'x'; 200]).unwrap();
        // Top-level small log -> ignored.
        let small = state.join("zosima-7-100-2.log");
        std::fs::write(&small, vec![b'x'; 50]).unwrap();
        // Other prefix -> ignored.
        let other = state.join("other-7-100-3.log");
        std::fs::write(&other, vec![b'x'; 200]).unwrap();
        // Non-.log file -> ignored.
        let not_log = state.join("zosima-7-100-4.txt");
        std::fs::write(&not_log, vec![b'x'; 200]).unwrap();
        // Symlink to oversized file -> ignored.
        let target = state.join("real.bin");
        std::fs::write(&target, vec![b'x'; 300]).unwrap();
        let link = state.join("zosima-7-100-5.log");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        // Oversized log inside sandbox-9 -> found.
        let sandbox = state.join("sandbox-9");
        std::fs::create_dir(&sandbox).unwrap();
        let sb_big = sandbox.join("zosima-9-200-1.log");
        std::fs::write(&sb_big, vec![b'y'; 250]).unwrap();
        let sb_small = sandbox.join("zosima-9-200-2.log");
        std::fs::write(&sb_small, vec![b'y'; 10]).unwrap();

        // Unrelated subdir -> ignored.
        let unrelated = state.join("received");
        std::fs::create_dir(&unrelated).unwrap();
        std::fs::write(unrelated.join("zosima-9-200-3.log"), vec![b'z'; 300]).unwrap();

        let mut found: Vec<(String, u64)> = find_oversized_logs(state, 100, "zosima")
            .into_iter()
            .map(|(_, unit, size)| (unit, size))
            .collect();
        found.sort();
        assert_eq!(
            found,
            vec![
                ("zosima-7-100-1".to_string(), 200),
                ("zosima-9-200-1".to_string(), 250),
            ]
        );
    }

    #[tokio::test]
    async fn edit_errors_hint_crlf_whitespace_and_multiple_match_lines() {
        let dir = tempfile::tempdir().unwrap();
        let tools = Tools::new(dir.path().into(), dir.path().join("logs"));

        // 1. CRLF file edited with LF old_text -> hints CRLF line endings.
        std::fs::write(dir.path().join("crlf.txt"), "alpha\r\nbeta\r\ngamma\r\n").unwrap();
        let res = tools
            .run(
                "edit",
                &json!({"path": "crlf.txt", "old_text": "alpha\nbeta", "new_text": "x"})
                    .to_string(),
            )
            .await;
        assert!(!res.ok);
        assert!(res.text.contains("CRLF"), "{}", res.text);

        // 2. Whitespace/indentation mismatch -> hints the 1-based line number.
        std::fs::write(
            dir.path().join("ws.txt"),
            "fn main() {\n\tlet x = 1;\n\tlet y = 2;\n}\n",
        )
        .unwrap();
        let res = tools
            .run(
                "edit",
                &json!({"path": "ws.txt", "old_text": "    let x = 1;\n    let y = 2;", "new_text": "z"}).to_string(),
            )
            .await;
        assert!(!res.ok);
        assert!(
            res.text.contains("first line is at line 2") && res.text.contains("whitespace"),
            "{}",
            res.text
        );

        // 3. Multiple matches -> lists 1-based line numbers (capped at 5 with ellipsis).
        std::fs::write(
            dir.path().join("dup.txt"),
            "a\nfoo\nb\nfoo\nc\nfoo\nd\nfoo\ne\nfoo\nf\nfoo\n",
        )
        .unwrap();
        let res = tools
            .run(
                "edit",
                &json!({"path": "dup.txt", "old_text": "foo", "new_text": "bar"}).to_string(),
            )
            .await;
        assert!(!res.ok);
        assert!(
            res.text.contains("6 times (lines 2, 4, 6, 8, 10, ...)"),
            "{}",
            res.text
        );

        // 4. Completely absent text -> plain not-found message.
        let res = tools
            .run(
                "edit",
                &json!({"path": "ws.txt", "old_text": "nope", "new_text": "z"}).to_string(),
            )
            .await;
        assert!(!res.ok);
        assert_eq!(res.text, "Error: old_text is not in the file");
    }

    #[test]
    fn concurrent_trim_log_and_dead_scope_reclaim_work_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zosima-7-100-1.log");
        let content = format!("{}{}{}", "A".repeat(100), "M".repeat(800), "Z".repeat(100));
        std::fs::write(&path, &content).unwrap();

        // 8 threads trim the same log concurrently without temp-file collisions.
        std::thread::scope(|s| {
            for _ in 0..8 {
                let p = path.clone();
                s.spawn(move || {
                    let _ = trim_log(&p, 200, 40, 40);
                });
            }
        });
        let trimmed = std::fs::read_to_string(&path).unwrap();
        assert!(trimmed.starts_with(&"A".repeat(40)), "{trimmed}");
        assert!(trimmed.ends_with(&"Z".repeat(40)), "{trimmed}");
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");

        // Orphaned dead-scope oversized log is trimmed by stop_oversized_logs_with.
        let orphan = dir.path().join("zosima-8-200-1.log");
        std::fs::write(&orphan, &content).unwrap();
        let stopped =
            stop_oversized_logs_with(dir.path(), 500, "zosima", 200, 50, |_| false, |_| {});
        assert!(stopped.is_empty());
        let orphan_trimmed = std::fs::read_to_string(&orphan).unwrap();
        assert!(
            orphan_trimmed.len() < 200 && orphan_trimmed.contains("bytes trimmed from log"),
            "{orphan_trimmed}"
        );
    }

    #[test]
    fn read_media_uses_opened_fd_after_path_swap() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("img.png");
        let png = b"\x89PNG\r\n\x1a\nPAYLOAD";
        std::fs::write(&path, png).unwrap();
        let file = std::fs::File::open(&path).unwrap();
        // Unlink and replace the path with a different inode after opening the fd.
        let replacement = dir.path().join("other.bin");
        std::fs::write(&replacement, b"SWAPPED_INODE_NOT_PNG").unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        let out = read_media(file, &path, "image/png").unwrap();
        let url = out.media.unwrap()["image_url"]
            .as_str()
            .unwrap()
            .to_string();
        let expected = format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(png)
        );
        assert_eq!(url, expected);
    }

    #[test]
    fn stop_oversized_logs_stops_active_over_max_and_trims_dead_between_kept_and_max() {
        use std::collections::HashSet;
        use std::sync::Mutex;

        let dir = tempfile::tempdir().unwrap();
        let active_over_max = dir.path().join("zosima-1-100-1.log");
        let active_mid = dir.path().join("zosima-2-100-2.log");
        let dead_mid = dir.path().join("zosima-3-100-3.log");

        // kept_max = 200, max_bytes = 500
        std::fs::write(&active_over_max, vec![b'A'; 700]).unwrap();
        std::fs::write(&active_mid, vec![b'B'; 350]).unwrap();
        std::fs::write(&dead_mid, vec![b'C'; 350]).unwrap();

        let running = Mutex::new(HashSet::from([
            "zosima-1-100-1.scope".to_string(),
            "zosima-2-100-2.scope".to_string(),
        ]));
        let stopped_units = Mutex::new(Vec::<String>::new());

        let stopped = stop_oversized_logs_with(
            dir.path(),
            500,
            "zosima",
            200,
            40,
            |scope| running.lock().unwrap().contains(scope),
            |scope| {
                stopped_units.lock().unwrap().push(scope.to_string());
                running.lock().unwrap().remove(scope);
            },
        );

        assert_eq!(stopped, vec![("zosima-1-100-1.scope".to_string(), 700)]);
        assert_eq!(*stopped_units.lock().unwrap(), vec!["zosima-1-100-1.scope"]);

        // Active log > max_bytes was stopped and trimmed.
        assert!(std::fs::metadata(&active_over_max).unwrap().len() < 200);
        // Active log between kept_max and max_bytes was NOT stopped or trimmed.
        assert_eq!(std::fs::metadata(&active_mid).unwrap().len(), 350);
        // Dead log between kept_max and max_bytes WAS trimmed.
        assert!(std::fs::metadata(&dead_mid).unwrap().len() < 200);
    }

    #[tokio::test]
    async fn edit_rejects_fifo_without_blocking() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("pipe");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(status.success());

        let tools = Tools::new(dir.path().into(), dir.path().join("logs"));
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            tools.run(
                "edit",
                &json!({"path": "pipe", "old_text": "a", "new_text": "b"}).to_string(),
            ),
        )
        .await
        .expect("edit hung on FIFO");
        assert!(!res.ok);
        assert!(res.text.contains("not a regular file"), "{}", res.text);
    }
}
