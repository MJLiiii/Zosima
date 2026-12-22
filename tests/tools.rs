//! The tools by themselves.

use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};
use zosima::tools::{Output, Tools};

async fn run(folder: &Path, name: &str, arguments: Value) -> Output {
    Tools::new(folder.into(), folder.join("logs"))
        .run(name, &arguments.to_string())
        .await
}

async fn shell(folder: &Path, command: &str) -> Output {
    run(folder, "shell", json!({"command": command})).await
}

#[tokio::test]
async fn shell_reports_output_and_status() {
    let folder = tempfile::tempdir().unwrap();
    let out = shell(folder.path(), "echo out; echo err >&2; exit 4").await;
    assert!(!out.ok);
    assert!(
        out.text.contains("exit status: 4") && out.text.contains("out\nerr"),
        "{}",
        out.text
    );
    // Short output leaves no log behind.
    assert_eq!(
        std::fs::read_dir(folder.path().join("logs"))
            .unwrap()
            .count(),
        0
    );
}

#[tokio::test]
async fn shell_gets_the_command_unchanged() {
    let folder = tempfile::tempdir().unwrap();
    let command = r#"HOME=changed; X=5; echo "$$|${X}|${HOME}|$X|%h|%%|\\|$(echo in)|a  b""#;
    let direct = std::process::Command::new("bash")
        .args(["-c", &command.replace("$$", "PID")])
        .output()
        .unwrap();
    let direct = String::from_utf8(direct.stdout).unwrap();
    let text = shell(folder.path(), command).await.text;
    let line = text.lines().nth(1).unwrap();
    let (pid, rest) = line.split_once('|').unwrap();
    assert!(pid.parse::<u32>().is_ok(), "{text}");
    assert_eq!(format!("PID|{rest}\n"), direct);
}

/// The Nix build has no systemd, and there a command has no limit.
#[tokio::test]
async fn a_command_with_too_much_memory_ends_alone() {
    let units = std::env::var("XDG_RUNTIME_DIR")
        .is_ok_and(|f| Path::new(&f).join("systemd/private").exists());
    if !units {
        return println!("SKIPPED: the user's systemd is not here");
    }
    let folder = tempfile::tempdir().unwrap();
    let command = "f=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup); cat $f/memory.max; \
        echo 100M > $f/memory.max; head -c 400M /dev/zero | tail | wc -c";
    let output = shell(folder.path(), command).await;
    let limit: Vec<&str> = output.text.lines().collect();
    assert!(
        limit.iter().any(|l| l.parse::<u64>().is_ok()),
        "{}",
        output.text
    );
    assert!(!output.ok);
    assert!(
        output.text.contains("more memory than its limit"),
        "{}",
        output.text
    );
}

#[tokio::test]
async fn shell_time_limit_stops_child_processes() {
    let folder = tempfile::tempdir().unwrap();
    let start = Instant::now();
    let command = "(sleep 2; touch late) & sleep 30";
    let out = run(
        folder.path(),
        "shell",
        json!({"command": command, "timeout_seconds": 1}),
    )
    .await;
    assert!(!out.ok && out.text.contains("time limit"), "{}", out.text);
    assert!(start.elapsed() < Duration::from_secs(5));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!folder.path().join("late").exists());
}

#[tokio::test]
async fn cancelling_stops_the_command() {
    let folder = tempfile::tempdir().unwrap();
    let work = shell(folder.path(), "sleep 1; touch late");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), work)
            .await
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(!folder.path().join("late").exists());
}

#[tokio::test]
async fn shell_leaves_background_work_running() {
    let folder = tempfile::tempdir().unwrap();
    let start = Instant::now();
    let out = shell(folder.path(), "(sleep 1; echo finished) & echo ready").await;
    assert!(out.ok && out.text.contains("ready") && start.elapsed() < Duration::from_millis(900));
    let log = out
        .text
        .split("output: ")
        .nth(1)
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(std::fs::read_to_string(log).unwrap(), "ready\nfinished\n");
}

#[tokio::test]
async fn shell_shortens_long_output_and_keeps_it() {
    let folder = tempfile::tempdir().unwrap();
    let out = shell(folder.path(), "seq 1 50000").await;
    assert!(out.text.len() < 31_000);
    assert!(out.text.contains("\n1\n2\n") && out.text.ends_with("50000"));
    let log = std::fs::read_dir(folder.path().join("logs"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert!(out.text.contains(log.path().to_str().unwrap()));
    assert!(
        std::fs::read_to_string(log.path())
            .unwrap()
            .contains("\n25000\n")
    );
}

#[tokio::test]
async fn read_continues_a_long_file() {
    let folder = tempfile::tempdir().unwrap();
    let lines: String = (1..=20_000).map(|n| format!("line {n}\n")).collect();
    std::fs::write(folder.path().join("long"), lines).unwrap();
    let out = run(folder.path(), "read", json!({"path": "long"})).await;
    let next = out
        .text
        .rsplit("first_line ")
        .next()
        .unwrap()
        .trim_end_matches(']');
    let next: u64 = next.parse().unwrap();
    assert!(out.text.contains(&format!("line {}\n", next - 1)));
    let out = run(
        folder.path(),
        "read",
        json!({"path": "long", "first_line": next}),
    )
    .await;
    assert!(out.text.starts_with(&format!("line {next}\n")));
    assert!(
        !run(
            folder.path(),
            "read",
            json!({"path": "long", "first_line": 20_001})
        )
        .await
        .ok
    );
    assert!(!run(folder.path(), "read", json!({"path": "."})).await.ok);
}

#[tokio::test]
async fn edit_changes_one_exact_place() {
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("deep/er/f");
    let edit = |old: &str, new: &str| {
        let arguments = json!({"path": "deep/er/f", "old_text": old, "new_text": new});
        let folder = folder.path().to_path_buf();
        async move { run(&folder, "edit", arguments).await }
    };
    assert!(edit("", "a b a").await.ok);
    // Never replaces a whole existing file by accident.
    assert!(!edit("", "x").await.ok);
    assert!(edit("a", "x").await.text.contains("2 times"));
    assert!(edit("z", "x").await.text.contains("not in the file"));
    assert!(edit("b a", "c").await.ok);
    assert_eq!(std::fs::read_to_string(file).unwrap(), "a c");
}

#[tokio::test]
async fn edit_follows_links_and_keeps_permissions() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let folder = tempfile::tempdir().unwrap();
    let real = folder.path().join("real.sh");
    std::fs::write(&real, "echo 1").unwrap();
    std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o755)).unwrap();
    symlink(&real, folder.path().join("link")).unwrap();
    let args = json!({"path": "link", "old_text": "1", "new_text": "2"});
    assert!(run(folder.path(), "edit", args).await.ok);
    assert_eq!(std::fs::read_to_string(&real).unwrap(), "echo 2");
    assert_eq!(real.metadata().unwrap().permissions().mode() & 0o777, 0o755);
    assert!(folder.path().join("link").is_symlink());
}

fn sandbox(folder: &Path) -> Tools {
    Tools::new(folder.into(), folder.join("logs")).in_sandbox(env!("CARGO_BIN_EXE_zosima").into())
}

#[tokio::test]
async fn sandbox_tools_cannot_leave_the_folder() {
    let outer = tempfile::tempdir().unwrap();
    let folder = outer.path().join("box");
    std::fs::create_dir_all(folder.join("logs")).unwrap();
    let secret = outer.path().join("secret");
    std::fs::write(&secret, "SECRET").unwrap();
    let tools = sandbox(&folder);
    let run = |name: &'static str, arguments: Value| {
        let (tools, arguments) = (&tools, arguments.to_string());
        async move { tools.run(name, &arguments).await }
    };
    // Also not through a link that a program in the sandbox made.
    std::os::unix::fs::symlink(&secret, folder.join("link")).unwrap();
    for path in ["link", "../secret", secret.to_str().unwrap()] {
        let out = run("read", json!({"path": path})).await;
        assert!(!out.ok && !out.text.contains("SECRET"), "{}", out.text);
        run(
            "edit",
            json!({"path": path, "old_text": "SECRET", "new_text": "x"}),
        )
        .await;
        run(
            "edit",
            json!({"path": path, "old_text": "", "new_text": "x"}),
        )
        .await;
    }
    assert_eq!(std::fs::read_to_string(&secret).unwrap(), "SECRET");

    // Inside the folder everything works as usual.
    let edit = json!({"path": "a", "old_text": "", "new_text": "text"});
    assert!(run("edit", edit).await.ok);
    assert_eq!(std::fs::read_to_string(folder.join("a")).unwrap(), "text");
    assert!(
        run("read", json!({"path": "a"}))
            .await
            .text
            .starts_with("text")
    );
}

/// The sandbox needs it for the internet. The Nix build does not have it.
fn has_network_device() -> bool {
    let has = Path::new("/dev/net/tun").exists();
    if !has {
        println!("SKIPPED: no /dev/net/tun");
    }
    has
}

#[tokio::test]
async fn sandbox_commands_are_separate_from_the_machine() {
    if !has_network_device() {
        return;
    }
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");
    std::fs::create_dir_all(&logs).unwrap();
    let tools = sandbox(folder.path());
    let run = |command: String| {
        let (tools, arguments) = (&tools, json!({"command": command}).to_string());
        async move { tools.run("shell", &arguments).await.text }
    };
    // A service that listens only on this machine.
    let service = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = service.local_addr().unwrap().port();
    let connect = format!("(exec 3<>/dev/tcp/127.0.0.1/{port}) && echo REACHED");
    assert!(
        shell(folder.path(), &connect)
            .await
            .text
            .contains("REACHED")
    );
    assert!(!run(connect).await.contains("REACHED"));

    let user = rustix::process::getuid().as_raw();
    assert!(run("id -u".into()).await.contains(&format!("\n{user}")));
    assert!(run("exit 7".into()).await.contains("exit status: 7"));

    // It can read its own long output.
    let long = run("seq 1 50000".into()).await;
    let log = long
        .split_whitespace()
        .find(|word| word.contains("/logs/"))
        .unwrap();
    let log = log.trim_matches(|c: char| !c.is_alphanumeric() && c != '/');
    let read = tools.run("read", &json!({"path": log}).to_string()).await;
    assert!(read.ok, "{}", read.text);
}

#[tokio::test]
async fn sandbox_time_limit_stops_everything() {
    if !has_network_device() {
        return;
    }
    let folder = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(folder.path().join("logs")).unwrap();
    let command = "(sleep 2; touch late) & sleep 30";
    let arguments = json!({"command": command, "timeout_seconds": 1}).to_string();
    let out = sandbox(folder.path()).run("shell", &arguments).await;
    assert!(out.text.contains("time limit"), "{}", out.text);
    tokio::time::sleep(Duration::from_millis(1800)).await;
    assert!(!folder.path().join("late").exists());
}
