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
