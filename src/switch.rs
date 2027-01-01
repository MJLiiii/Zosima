//! `zosima switch`: tries a new NixOS system, checks it, and keeps it or goes back.
//!
//! The change can restart the service and break anything, so the guard is a
//! separate systemd unit of root, with the programs of the old system. Its name
//! is also the lock: only one change at a time. It writes to `STATE` how far it
//! is, and gets the decision as a signal.

use crate::platforms::{self, HOME, Platform, Plugin, Style};
use crate::{Setup, setting};
use anyhow::{Context, Result, bail};
use futures_util::future::join_all;
use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::time::{sleep, timeout};

const UNIT: &str = "zosima-switch";
/// The first line is one word, the rest is for the model.
const STATE: &str = "/run/zosima-switch";
const RUNNING: &str = "/run/current-system";
const PROFILE: &str = "/nix/var/nix/profiles/system";
/// The systems that /rollback left, so that a later one does not go to them. One
/// on each line: its number and its path, because Nix can use a number again.
const UNDONE: &str = "/var/lib/zosima-undone";

const ACTIVATION_LIMIT: Duration = Duration::from_secs(600);
/// A way into the machine. Each platform is another one.
const SSH: &str = "SSH";
/// How the status of the service starts when it is not "Ready". Then come the names
/// of what does not work, separated by commas.
pub const BROKEN: &str = "Not working: ";

// --- What the model and the user call.

/// Returns what to print. It is an error when the system is not kept.
pub async fn command(mut args: impl Iterator<Item = String>) -> Result<String> {
    let what = args
        .next()
        .context("zosima switch SYSTEM, --keep, --back or --previous")?;
    let (state, text) = match what.as_str() {
        "--keep" => decide("USR1").await?,
        "--back" => {
            let (state, text) = decide("USR2").await?;
            if state == "undone" {
                return Ok(text);
            }
            (state, text)
        }
        "--previous" => {
            let (generation, _) = previous()?;
            start(&["--previous", &generation.to_string()]).await?;
            follow(&["waiting", "kept", "undone"]).await?
        }
        path => {
            let system = std::fs::canonicalize(path)
                .with_context(|| format!("cannot find the system {path}"))?;
            if !system.join("bin/switch-to-configuration").is_file() {
                bail!("{} is not a built NixOS system", system.display());
            }
            start(&[&system.to_string_lossy()]).await?;
            follow(&["waiting", "kept", "undone"]).await?
        }
    };
    match state.as_str() {
        "waiting" | "kept" => Ok(text),
        _ => bail!(text),
    }
}

/// For /rollback: ends a trial, or goes to the system before this one. The guard
/// tells the user the result. Works without PostgreSQL and without the model.
pub async fn rollback() -> Result<String> {
    if is_active().await {
        tell_guard("USR2").await?;
        return Ok("Going back to the system from before the change.".into());
    }
    let (generation, link) = previous()?;
    let made = std::fs::symlink_metadata(&link)?.modified()?;
    let made = made.duration_since(std::time::UNIX_EPOCH)?.as_secs();
    let made = output("date", &["-d", &format!("@{made}"), "+%F %R"]).await?;
    start(&["--previous", &generation.to_string()]).await?;
    Ok(format!(
        "Going to system {generation}, made at {}. This takes about a minute.",
        made.trim()
    ))
}

/// The number and the link of the system to go back to. When something else than
/// the boot default runs, that is the boot default.
fn previous() -> Result<(u32, PathBuf)> {
    let running = std::fs::canonicalize(RUNNING)?;
    let newest = default_generation()?;
    let undone = std::fs::read_to_string(UNDONE).unwrap_or_default();
    for generation in (1..=newest).rev() {
        let link = PathBuf::from(format!("{PROFILE}-{generation}-link"));
        if std::fs::canonicalize(&link).is_ok_and(|system| {
            let name = undone_line(generation, &system);
            system != running && !undone.lines().any(|line| line == name)
        }) {
            return Ok((generation, link));
        }
    }
    bail!("There is no earlier system.")
}

fn undone_line(generation: u32, system: &Path) -> String {
    format!("{generation} {}", system.display())
}

/// The generation that starts at the next boot.
fn default_generation() -> Result<u32> {
    let link = std::fs::read_link(PROFILE).with_context(|| format!("cannot read {PROFILE}"))?;
    let name = link.to_string_lossy().into_owned();
    name.strip_suffix("-link")
        .and_then(|name| name.rsplit('-').next())
        .and_then(|number| number.parse().ok())
        .with_context(|| format!("{PROFILE} leads to {name}"))
}

async fn is_active() -> bool {
    // During a change, systemd can restart itself. Then it gives no answer.
    for _ in 0..30 {
        let state = run("systemctl", &["is-active", UNIT]).await;
        match state.as_ref().map_or("", |(_, text)| text.trim()) {
            "inactive" | "failed" | "unknown" => return false,
            "active" | "activating" | "deactivating" | "reloading" => return true,
            _ => sleep(Duration::from_secs(1)).await,
        }
    }
    false
}

async fn start(args: &[&str]) -> Result<()> {
    if is_active().await {
        bail!("Another system change is running. Its state is in {STATE}.");
    }
    let old = std::fs::canonicalize(RUNNING)?;
    let old = old.display();
    let program = std::env::current_exe()?;
    let mut settings = vec![
        format!("--unit={UNIT}"),
        "--collect".into(),
        "--quiet".into(),
        "--description=Zosima tries a new system".into(),
        // It returns when STATE is of this change.
        "--service-type=notify".into(),
        // The last one to be stopped when the memory is full.
        "--property=OOMScoreAdjust=-1000".into(),
        // Also keeps Nix from deleting the old system.
        format!("--working-directory={old}"),
        format!("--setenv=PATH={old}/sw/bin"),
    ];
    let own = [
        "HOME",
        "USER",
        "ZOSIMA_DATABASE",
        "ZOSIMA_DECISION",
        "ZOSIMA_GATEWAY",
        "ZOSIMA_PATIENCE",
    ];
    for name in own.into_iter().chain(platforms::settings()) {
        if let Ok(value) = std::env::var(name) {
            settings.push(format!("--setenv={name}={value}"));
        }
    }
    let mut all = vec!["-n", "systemd-run"];
    all.extend(settings.iter().map(String::as_str));
    let program = program.to_string_lossy();
    all.extend(["--", &program, "guard"]);
    all.extend(args);
    output("sudo", &all).await?;
    Ok(())
}

async fn tell_guard(signal: &str) -> Result<()> {
    let signal = format!("--signal={signal}");
    let args = ["-n", "systemctl", "kill", "--kill-whom=main", &signal, UNIT];
    output("sudo", &args).await?;
    Ok(())
}

async fn decide(signal: &str) -> Result<(String, String)> {
    let state = read_state().map(|(state, _)| state);
    if !is_active().await || state.as_deref() != Some("waiting") {
        bail!("No new system waits for a decision. {STATE} has the state of the last change.");
    }
    tell_guard(signal).await?;
    follow(&["kept", "undone"]).await
}

fn read_state() -> Option<(String, String)> {
    let text = std::fs::read_to_string(STATE).ok()?;
    let (state, text) = text.split_once('\n')?;
    Some((state.into(), text.trim().into()))
}

/// Waits until the guard has reached one of these states.
async fn follow(states: &[&str]) -> Result<(String, String)> {
    loop {
        // In this order, because the guard ends after its last state.
        let active = is_active().await;
        if let Some((state, text)) = read_state()
            && states.contains(&state.as_str())
        {
            return Ok((state, text));
        }
        if !active {
            bail!("The guard of the change has ended unexpectedly. See: journalctl -u {UNIT}");
        }
        sleep(Duration::from_millis(500)).await;
    }
}

// --- The guard.

struct Guard {
    setup: Setup,
    platforms: Vec<&'static Plugin>,
    user: String,
    old: PathBuf,
    /// The generation that was the boot default.
    default: u32,
    /// The SSH keys that opened the old system.
    keys: BTreeSet<String>,
    /// How long the checks may fail, while services still start.
    patience: Duration,
    /// How long the model has to decide.
    decision: Duration,
    /// The checks that failed already before the change. They do not count.
    broken: Vec<&'static str>,
    failed_units: BTreeSet<String>,
}

type Check = (&'static str, Result<String>);

/// Runs as root, in its own unit, for the whole change.
pub async fn guard(setup: Setup, mut args: impl Iterator<Item = String>) -> Result<()> {
    let keep = signal(SignalKind::user_defined1())?;
    let mut back = signal(SignalKind::user_defined2())?;
    write_state("trying", "The new system is not checked yet.");
    zosima::notify("READY=1");

    let mut generation = None;
    let mut system = args.next().context("which system?")?;
    if system == "--previous" {
        let number = args.next().context("which generation?")?;
        system = format!("{PROFILE}-{number}-link");
        generation = Some(number);
    }
    let system = std::fs::canonicalize(system)?;
    let mut guard = Guard {
        setup,
        platforms: platforms::enabled()?,
        user: setting("USER", ""),
        old: std::fs::canonicalize(RUNNING)?,
        default: default_generation()?,
        keys: BTreeSet::new(),
        patience: seconds("ZOSIMA_PATIENCE", 90)?,
        decision: seconds("ZOSIMA_DECISION", 900)?,
        broken: Vec::new(),
        failed_units: failed_units().await?,
    };
    guard.keys = guard.read_keys();
    for (name, result) in guard.checks().await {
        if let Err(error) = result {
            log(&format!("{name} did not work before the change: {error:#}"));
            guard.broken.push(name);
        }
    }

    if !guard.broken.is_empty() {
        // The user must know, because the model could have caused this.
        let text = format!(
            "A system change starts. These did not work before it, so they are not checked: {}",
            guard.broken.join(", ")
        );
        // It must not hold up the change when a platform is what is broken.
        let _ = timeout(Duration::from_secs(5), guard.tell(&text)).await;
    }

    let work = guard.change(&system, generation.as_deref(), keep);
    let result = tokio::select! {
        result = work => result,
        _ = back.recv() => Err(anyhow::anyhow!("This was requested.")),
    };
    match result {
        Ok(text) => {
            write_state("kept", &text);
            if generation.is_some() {
                guard.tell(&text).await;
            }
        }
        Err(reason) => guard.go_back(&format!("{reason:#}")).await?,
    }
    Ok(())
}

/// Whether Zosima works, by the status of its service. What it says about a platform
/// counts for that platform. So when one was broken already before the change, the
/// rest of Zosima is still checked.
fn judge(status: &str, platforms: &mut [Check]) -> Result<()> {
    // An old version checks a new one, so this word must stay.
    if status == "Ready" {
        return Ok(());
    }
    if status.is_empty() {
        bail!("it has not started completely");
    }
    let Some(names) = status.strip_prefix(BROKEN) else {
        bail!("{status}");
    };
    let mut others = Vec::new();
    for name in names.split(", ") {
        match platforms.iter_mut().find(|(title, _)| *title == name) {
            Some((_, result)) if result.is_ok() => {
                *result = Err(anyhow::anyhow!("Zosima is not connected to it"));
            }
            Some(_) => {}
            None => others.push(name),
        }
    }
    if !others.is_empty() {
        bail!("{BROKEN}{}", others.join(", "));
    }
    Ok(())
}

impl Guard {
    /// Everything until the new system is kept. After an error, or when it is
    /// dropped, the old system must come back.
    async fn change(
        &self,
        system: &Path,
        generation: Option<&str>,
        mut keep: Signal,
    ) -> Result<String> {
        let log = activate(system).await?;
        self.healthy().await?;
        // The log is for the model. The user gets only the result.
        let log = if generation.is_none() {
            log
        } else {
            String::new()
        };
        let report = self.report(system, &log).await;
        if generation.is_none() {
            let minutes = self.decision.as_secs() / 60;
            let text = format!(
                "The new system runs, and everything that Zosima needs works. It is not kept yet: \
                 a reboot would start the old one.\n{report}\n\
                 Now check what you changed. Then run `zosima switch --keep` or \
                 `zosima switch --back`. Without a decision in {minutes} minutes, the old system comes \
                 back."
            );
            write_state("waiting", &text);
            if timeout(self.decision, keep.recv()).await.is_err() {
                bail!("Nobody confirmed the new system in {minutes} minutes.");
            }
            write_state("trying", "The new system is checked again.");
            self.healthy().await?;
        }

        make_default(system, generation)
            .await
            .context("The new system could not be made the boot default")?;
        if generation.is_some() {
            self.remember_undone();
        }
        let number = default_generation()?;
        Ok(match generation {
            Some(_) => format!(
                "System {number} runs now, and starts at the next boot. {} and the rest \
                 work.\n{report}\n~/Nixdotfiles still has what you undid. The next task will notice that.",
                self.ways().join(", ")
            ),
            None => format!(
                "The new system is kept. It is system {number}.{}",
                kernel(system)
            ),
        })
    }

    /// The old system was left with /rollback.
    fn remember_undone(&self) {
        let link = format!("{PROFILE}-{}-link", self.default);
        if std::fs::canonicalize(link).ok().as_ref() != Some(&self.old) {
            return; // It was only a trial, and has no number.
        }
        let line = undone_line(self.default, &self.old);
        let file = std::fs::File::options()
            .create(true)
            .append(true)
            .open(UNDONE);
        if let Err(error) = file.and_then(|mut file| writeln!(file, "{line}")) {
            log(&format!("cannot write {UNDONE}: {error}"));
        }
    }

    /// Two good results in a row, with the same start of Zosima.
    async fn healthy(&self) -> Result<()> {
        let start = Instant::now();
        let mut last = None;
        loop {
            let mut problems = Vec::new();
            let mut good = Vec::new();
            for (name, result) in self.checks().await {
                match result {
                    Ok(value) => good.push(value),
                    Err(_) if self.broken.contains(&name) => {}
                    Err(error) => problems.push(format!("- {name}: {error:#}")),
                }
            }
            if !problems.is_empty() {
                last = None;
                if start.elapsed() > self.patience {
                    bail!("These no longer work:\n{}", problems.join("\n"));
                }
                sleep(Duration::from_secs(3)).await;
            } else if last.as_ref() == Some(&good) {
                return Ok(());
            } else if start.elapsed() > 2 * self.patience {
                bail!("Zosima starts again and again.");
            } else {
                last = Some(good);
                sleep(Duration::from_secs(10)).await;
            }
        }
    }

    /// Everything that is needed to control the machine.
    async fn checks(&self) -> Vec<Check> {
        let ssh = async {
            output("bash", &["-c", SSH_CHECK])
                .await
                .map(|_| String::new())
        };
        let keys = async {
            let now = self.read_keys();
            if now.is_empty() || (!self.keys.is_empty() && now.is_disjoint(&self.keys)) {
                bail!("your keys are gone");
            }
            Ok(String::new())
        };
        let sudo = async {
            let test = "/run/wrappers/bin/sudo -n true";
            output("runuser", &["-l", &self.user, "-c", test]).await?;
            Ok(String::new())
        };
        let platforms = join_all(self.platforms.iter().map(|plugin| async {
            let check = async { self.open(plugin)?.check().await.map(|()| String::new()) };
            (plugin.title, limited(check).await)
        }));
        let service = async {
            let show = [
                "show",
                "zosima",
                "-p",
                "ActiveState,InvocationID,StatusText",
            ];
            let state = output("systemctl", &show).await?;
            let value = |name: &str| {
                let line = state.lines().find_map(|line| line.strip_prefix(name));
                line.unwrap_or_default().to_string()
            };
            match &*value("ActiveState=") {
                "active" => Ok((value("InvocationID="), value("StatusText="))),
                state => bail!("the service is {state}"),
            }
        };
        let gateway = async {
            self.setup.gateway()?.models().await?;
            Ok(String::new())
        };
        let (ssh, keys, sudo, mut platforms, service, gateway) = tokio::join!(
            limited(ssh),
            limited(keys),
            limited(sudo),
            platforms,
            limited(service),
            limited(gateway)
        );
        let service = service.and_then(|(start, status)| {
            judge(&status, &mut platforms)?;
            Ok(start)
        });
        let mut all = vec![
            (SSH, ssh),
            ("Your SSH keys", keys),
            ("Login and sudo", sudo),
        ];
        all.extend(platforms);
        all.extend([("Zosima", service), ("The model gateway", gateway)]);
        all
    }

    fn open(&self, plugin: &Plugin) -> Result<Arc<dyn Platform>> {
        (plugin.open)(&self.setup.home.join(".config/zosima"))
    }

    /// The ways into the machine, by the names of their checks.
    fn ways(&self) -> Vec<&'static str> {
        let platforms = self.platforms.iter().map(|plugin| plugin.title);
        std::iter::once(SSH).chain(platforms).collect()
    }

    fn read_keys(&self) -> BTreeSet<String> {
        [
            Path::new("/etc/ssh/authorized_keys.d").join(&self.user),
            self.setup.home.join(".ssh/authorized_keys"),
        ]
        .iter()
        .filter_map(|file| std::fs::read_to_string(file).ok())
        .flat_map(|text| {
            text.lines()
                .map(str::trim)
                .map(String::from)
                .collect::<Vec<_>>()
        })
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect()
    }

    /// What the model must judge.
    async fn report(&self, system: &Path, log: &str) -> String {
        let mut text = match failed_units().await {
            Err(error) => format!("The failed services are not known: {error:#}"),
            Ok(now) => {
                let new = now.difference(&self.failed_units);
                match new.map(String::as_str).collect::<Vec<_>>().join(", ") {
                    none if none.is_empty() => "No other service failed.".into(),
                    new => format!("THESE SERVICES FAILED, and did not before: {new}"),
                }
            }
        };
        if !self.broken.is_empty() {
            text += &format!(
                "\nNot checked, because it did not work before: {}",
                self.broken.join(", ")
            );
        }
        text += &kernel(system);
        if !log.is_empty() {
            text += &format!("\nThe activation printed:\n{log}");
        }
        text
    }

    async fn go_back(&self, reason: &str) -> Result<()> {
        log(&format!("going back: {reason}"));
        write_state("trying", "The old system comes back.");
        if default_generation().ok() != Some(self.default) {
            let system = format!("{PROFILE}-{}-link", self.default);
            let number = self.default.to_string();
            if let Err(error) = make_default(Path::new(&system), Some(&number)).await {
                log(&format!("the boot default is wrong: {error:#}"));
            }
        }
        let mut result = Ok(());
        for _ in 0..2 {
            // What counts is whether everything works again.
            if let Err(error) = activate(&self.old).await {
                log(&format!("{error:#}"));
            }
            result = self.healthy().await;
            if result.is_ok() {
                break;
            }
        }
        let mut text = format!("The system change was undone. {reason}");
        let Err(problem) = result else {
            write_state("undone", &text);
            self.tell(&text).await;
            return Ok(());
        };
        text += &format!("\n\nThe old system runs again, but not everything works. {problem:#}");
        let ways = self.ways();
        let now = self.checks().await;
        let lost = now
            .iter()
            .filter(|(name, result)| ways.contains(name) && result.is_err());
        // Unless it was already like this before the change.
        let restart =
            lost.count() == ways.len() && !ways.iter().all(|way| self.broken.contains(way));
        if restart {
            text += "\n\nNobody can reach the machine, so it restarts.";
        }
        write_state("undone", &text);
        self.tell(&text).await;
        if restart {
            output("systemctl", &["reboot"]).await?;
        }
        Ok(())
    }

    /// Directly, because the service may not work. On every platform, because one of
    /// them may not work either.
    async fn tell(&self, text: &str) {
        let sent = join_all(
            self.platforms
                .iter()
                .map(|plugin| self.tell_on(plugin, text)),
        )
        .await;
        if sent.contains(&true) {
            return;
        }
        // Then the service sends it later.
        let program = std::env::current_exe().unwrap_or_default();
        let program = program.to_string_lossy();
        let home = format!("HOME={}", self.setup.home.display());
        let send = ["-u", &self.user, "--", "env", &home, &program, "send", text];
        if let Err(error) = output("runuser", &send).await {
            log(&format!("the message is lost: {error:#}"));
        }
    }

    async fn tell_on(&self, plugin: &Plugin, text: &str) -> bool {
        let mut sent = 0;
        for attempt in 0..4 {
            let send = async {
                let platform = self.open(plugin)?;
                let (more, error) = platform.send(HOME, text, Style::Plain, sent).await;
                sent += more.len();
                error.map_or(Ok(()), Err)
            };
            match limited(send).await {
                Ok(()) => return true,
                Err(error) => log(&format!("{}: {error:#}", plugin.title)),
            }
            sleep(Duration::from_secs(2 << attempt)).await;
        }
        false
    }
}

/// Connects from outside, through the firewall: from a network of its own that
/// has only a cable to this machine.
const SSH_CHECK: &str = r#"
n=zosima-check
clean() { ip netns del $n || true; ip link del ${n}0 || true; } 2>/dev/null
clean
trap clean EXIT
set -e
ip netns add $n
ip link add ${n}0 type veth peer name ${n}1 netns $n
ip addr add 169.254.77.1/30 dev ${n}0
ip link set ${n}0 up
ip -n $n addr add 169.254.77.2/30 dev ${n}1
ip -n $n link set ${n}1 up
ip netns exec $n timeout 10 bash -c '
  exec 3<>/dev/tcp/169.254.77.1/22 && read -r line <&3 && [[ $line == SSH-* ]]
' || { echo "port 22 does not answer from outside"; exit 1; }
"#;

async fn limited<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    match timeout(Duration::from_secs(20), work).await {
        Ok(result) => result,
        Err(_) => bail!("no answer in 20 seconds"),
    }
}

/// The tests use shorter times.
fn seconds(name: &str, default: u64) -> Result<Duration> {
    let value = setting(name, &default.to_string());
    let value = value
        .parse()
        .with_context(|| format!("{name} is not a number"))?;
    Ok(Duration::from_secs(value))
}

/// Not an error, because the guard must go on.
fn write_state(state: &str, text: &str) {
    log(&format!("{state}: {text}"));
    let new = format!("{STATE}.new");
    let written = std::fs::write(&new, format!("{state}\n{text}\n"));
    if let Err(error) = written.and_then(|()| std::fs::rename(&new, STATE)) {
        log(&format!("cannot write {STATE}: {error}"));
    }
}

/// `println!` would end the guard when the journal does not work.
fn log(text: &str) {
    let _ = writeln!(std::io::stdout(), "{text}");
}

/// Starts using a system, but does not make it the boot default. Returns the end
/// of what this printed. Services that fail are not an error here.
async fn activate(system: &Path) -> Result<String> {
    let program = system.join("bin/switch-to-configuration");
    let (_, printed) = timeout(ACTIVATION_LIMIT, run(&program.to_string_lossy(), &["test"]))
        .await
        .context("The activation took more than 10 minutes")??;
    log(&printed);
    let lines: Vec<&str> = printed.lines().collect();
    let end = lines[lines.len().saturating_sub(30)..].join("\n");
    if std::fs::canonicalize(RUNNING)? != std::fs::canonicalize(system)? {
        bail!("The system could not be activated:\n{end}");
    }
    Ok(end)
}

async fn make_default(system: &Path, generation: Option<&str>) -> Result<()> {
    let program = system.join("bin/switch-to-configuration");
    let system = system.to_string_lossy();
    let set = match generation {
        Some(number) => ["-p", PROFILE, "--switch-generation", number],
        None => ["-p", PROFILE, "--set", &system],
    };
    output("nix-env", &set).await?;
    output(&program.to_string_lossy(), &["boot"]).await?;
    Ok(())
}

async fn failed_units() -> Result<BTreeSet<String>> {
    let list = [
        "list-units",
        "--state=failed",
        "--plain",
        "--no-legend",
        "--full",
    ];
    let text = output("systemctl", &list).await?;
    Ok(text
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .map(String::from)
        .collect())
}

fn kernel(system: &Path) -> String {
    let booted = std::fs::canonicalize("/run/booted-system/kernel").ok();
    if booted == std::fs::canonicalize(system.join("kernel")).ok() {
        return String::new();
    }
    "\nIts kernel is not the one that runs now, and starts only at the next reboot.".into()
}

/// Runs a program that must succeed.
async fn output(program: &str, args: &[&str]) -> Result<String> {
    let (ok, text) = run(program, args).await?;
    if !ok {
        let name = Path::new(program).file_name().unwrap_or_default();
        bail!("{}: {}", name.to_string_lossy(), text.trim());
    }
    Ok(text)
}

/// Returns whether it succeeded, and everything it printed.
async fn run(program: &str, args: &[&str]) -> Result<(bool, String)> {
    let mut command = tokio::process::Command::new(program);
    command.args(args).stdin(Stdio::null()).kill_on_drop(true);
    // Root must not write into the user's home folder.
    if rustix::process::getuid().is_root() {
        command.env("HOME", "/root").env("USER", "root");
    }
    let done = command
        .output()
        .await
        .with_context(|| format!("cannot start {program}"))?;
    let mut text = String::from_utf8_lossy(&done.stdout).into_owned();
    text += &String::from_utf8_lossy(&done.stderr);
    Ok((done.status.success(), text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_broken_platform_does_not_hide_the_rest() {
        let judge = |status: &str, two_works: bool| {
            let two = if two_works {
                Ok(String::new())
            } else {
                Err(anyhow::anyhow!("no network"))
            };
            let mut platforms = [("One", Ok(String::new())), ("Two", two)];
            let zosima = judge(status, &mut platforms).err().map(|e| e.to_string());
            let broken = platforms.iter().filter(|(_, result)| result.is_err());
            (zosima, broken.map(|(name, _)| *name).collect::<Vec<_>>())
        };
        assert_eq!(judge("Ready", true), (None, vec![]));
        assert_eq!(judge("Not working: Two", false), (None, vec!["Two"]));
        // It answers, but brings no messages.
        assert_eq!(judge("Not working: One", true), (None, vec!["One"]));
        let (zosima, broken) = judge("Not working: Two, PostgreSQL", false);
        assert_eq!(zosima.unwrap(), "Not working: PostgreSQL");
        assert_eq!(broken, ["Two"]);
        assert!(judge("", true).0.is_some());
        // From an older version.
        assert!(judge("One does not work", true).0.is_some());
    }
}
