//! The tools by themselves.

use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};
use zosima::tools::{Output, Tools, media_type};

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

#[test]
fn knows_media_by_the_first_bytes() {
    let folder = tempfile::tempdir().unwrap();
    let files: [(&str, &[u8], Option<&str>); 28] = [
        ("a", b"\x89PNG\r\n\x1a\n", Some("image/png")),
        ("a", b"\xff\xd8\xff\xe0", Some("image/jpeg")),
        ("a", b"GIF89a", Some("image/gif")),
        ("a", b"RIFF1234WEBPVP8 ", Some("image/webp")),
        ("a", b"RIFF1234WAVEfmt ", Some("audio/wav")),
        ("a", b"RIFF1234AVI LIST", None),
        ("a", b"OggS", Some("audio/ogg")),
        ("a", b"fLaC", Some("audio/flac")),
        ("a", b"ID3\x03", Some("audio/mpeg")),
        ("a", b"ID3 is a format", None),
        ("a", b"\xff\xfb\x90", Some("audio/mpeg")),
        ("a", b"\xff\xf3\x90", Some("audio/mpeg")),
        ("a", b"\xff\xf1\x50", Some("audio/aac")),
        ("a", b"\xff\xf9\x50", Some("audio/aac")),
        ("a", b"\xff\xfeh\0i\0", None), // UTF-16 text.
        ("a", b"\0\0\0\x20ftypM4A \0", Some("audio/mp4")),
        ("a", b"\0\0\0\x20ftypM4B \0", Some("audio/mp4")),
        ("a", b"\0\0\0\x20ftypisom\0", Some("video/mp4")),
        ("a", b"\0\0\0\x20ftypqt  \0", Some("video/quicktime")),
        ("a", b"\0\0\0\x20ftypheic\0", None),
        ("a", b"    ftypisom", None), // Plain text, not an ISO BMFF box size.
        ("a", b"\0\0\0\x20ftyp", None), // Truncated header without brand.
        ("a.webm", b"\x1a\x45\xdf\xa3", Some("video/webm")),
        ("a.weba", b"\x1a\x45\xdf\xa3", Some("audio/webm")),
        ("a", b"%PDF-1.7", Some("application/pdf")),
        ("a.pdf", b"text", None),
        ("a.png", b"", None),
        ("a", "é".as_bytes(), None),
    ];
    for (name, content, expected) in files {
        let path = folder.path().join(name);
        std::fs::write(&path, content).unwrap();
        assert_eq!(media_type(&path).unwrap(), expected, "{name} {content:?}");
    }
    assert_eq!(media_type(folder.path()).unwrap(), None);
}

#[tokio::test]
async fn read_gives_files_to_the_model() {
    let folder = tempfile::tempdir().unwrap();
    let files: [(&str, &[u8], &str); 3] = [
        ("a.ogg", b"OggS12", "data:audio/ogg;base64,T2dnUzEy"),
        (
            "a.mp4",
            b"\0\0\0\x20ftypisom",
            "data:video/mp4;base64,AAAAIGZ0eXBpc29t",
        ),
        ("a.pdf", b"%PDF-1", "data:application/pdf;base64,JVBERi0x"),
    ];
    for (name, content, data) in files {
        std::fs::write(folder.path().join(name), content).unwrap();
        let out = run(folder.path(), "read", json!({"path": name})).await;
        assert!(out.ok && out.text.ends_with(name), "{}", out.text);
        let content = out.into_content();
        assert_eq!(content[0]["type"], "input_text");
        let file = json!({"type": "input_file", "filename": name, "file_data": data});
        assert_eq!(content[1], file);
    }
}

#[tokio::test]
async fn read_limits_the_size_of_media() {
    let folder = tempfile::tempdir().unwrap();
    for (name, start, limit) in [
        ("image", &b"GIF89a"[..], 10),
        ("audio", &b"OggS"[..], 20),
        ("video", &b"\0\0\0\x20ftypisom"[..], 20),
        ("pdf", &b"%PDF-"[..], 20),
    ] {
        let path = folder.path().join(name);
        std::fs::write(&path, start).unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_len(limit * 1_000_000).unwrap();
        assert!(run(folder.path(), "read", json!({"path": name})).await.ok);
        file.set_len(limit * 1_000_000 + 1).unwrap();
        let out = run(folder.path(), "read", json!({"path": name})).await;
        assert!(!out.ok && out.media.is_none());
        let problem = format!("larger than {limit} MB");
        assert!(out.text.contains(&problem), "{}", out.text);
    }
}

#[tokio::test]
async fn shell_rejects_zero_timeout() {
    let folder = tempfile::tempdir().unwrap();
    let out = run(
        folder.path(),
        "shell",
        json!({"command": "echo hi", "timeout_seconds": 0}),
    )
    .await;
    assert!(!out.ok && out.text.contains("at least 1"), "{}", out.text);
}

#[tokio::test]
async fn shell_shortens_multibyte_utf8_cleanly() {
    let folder = tempfile::tempdir().unwrap();
    // Odd ASCII prefix plus multi-byte characters so byte cuts fall inside characters.
    let out = shell(
        folder.path(),
        "printf 'a'; printf 'é中🦀%.0s' $(seq 1 5000)",
    )
    .await;
    assert!(out.ok, "{}", out.text);
    assert!(out.text.contains("bytes left out"), "{}", out.text);
    assert!(!out.text.contains('\u{FFFD}'), "corrupted UTF-8 in output");
    assert!(out.text.ends_with("é中🦀"));
}

#[tokio::test]
async fn read_handles_edge_cases_and_large_files() {
    let folder = tempfile::tempdir().unwrap();

    // Empty file.
    std::fs::write(folder.path().join("empty"), "").unwrap();
    let out = run(folder.path(), "read", json!({"path": "empty"})).await;
    assert!(out.ok && out.text == "[the file is empty]", "{}", out.text);
    assert!(
        !run(
            folder.path(),
            "read",
            json!({"path": "empty", "first_line": 2})
        )
        .await
        .ok
    );

    // Single line without trailing newline.
    std::fs::write(folder.path().join("one"), "hello").unwrap();
    let out = run(folder.path(), "read", json!({"path": "one"})).await;
    assert!(out.ok && out.text == "hello", "{}", out.text);
    assert!(
        !run(
            folder.path(),
            "read",
            json!({"path": "one", "first_line": 2})
        )
        .await
        .ok
    );

    // Very long single text line vs binary data without newlines.
    std::fs::write(folder.path().join("wide"), "a".repeat(40_000)).unwrap();
    let out = run(folder.path(), "read", json!({"path": "wide"})).await;
    assert!(!out.ok && out.text.contains("too long"), "{}", out.text);

    let mut binary = vec![0xffu8; 40_000];
    binary[0] = b'a';
    std::fs::write(folder.path().join("bin"), &binary).unwrap();
    let out = run(folder.path(), "read", json!({"path": "bin"})).await;
    assert!(
        !out.ok && out.text.contains("not a text file"),
        "{}",
        out.text
    );

    // Large text file (> 10 MB) streams without loading all of it into memory.
    let line = "0123456789abcdef0123456789abcdef\n";
    let huge_path = folder.path().join("huge");
    {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(std::fs::File::create(&huge_path).unwrap());
        for _ in 0..350_000 {
            f.write_all(line.as_bytes()).unwrap();
        }
    }
    let out = run(folder.path(), "read", json!({"path": "huge"})).await;
    assert!(
        out.ok && out.text.contains("continue with first_line "),
        "{}",
        out.text
    );
    assert!(!out.text.contains("lines in total"), "{}", out.text);

    // Non-regular files are rejected immediately instead of reading forever.
    if Path::new("/dev/zero").exists() {
        let out = run(folder.path(), "read", json!({"path": "/dev/zero"})).await;
        assert!(
            !out.ok && out.text.contains("not a regular file"),
            "{}",
            out.text
        );
    }

    // FIFOs are read in a single open without losing bytes or blocking on a second open.
    let fifo = folder.path().join("pipe");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(status.success());
    let writer_path = fifo.clone();
    let writer = std::thread::spawn(move || {
        std::fs::write(writer_path, "first line from fifo\nsecond line\n").unwrap();
    });
    let out = run(folder.path(), "read", json!({"path": "pipe"})).await;
    writer.join().unwrap();
    assert!(
        out.ok && out.text == "first line from fifo\nsecond line\n",
        "{}",
        out.text
    );

    // `edit` refuses oversized files instead of loading them into memory.
    let big_edit = folder.path().join("big_edit");
    std::fs::write(&big_edit, "x").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&big_edit)
        .unwrap()
        .set_len(20_000_001)
        .unwrap();
    let out = run(
        folder.path(),
        "edit",
        json!({"path": "big_edit", "old_text": "x", "new_text": "y"}),
    )
    .await;
    assert!(
        !out.ok && out.text.contains("larger than 20 MB"),
        "{}",
        out.text
    );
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
    for (name, content, kind) in [
        ("a.pdf", "%PDF-1.7", "input_file"),
        ("a.ogg", "OggS", "input_file"),
        ("a.gif", "GIF89a", "input_image"),
    ] {
        std::fs::write(folder.join(name), content).unwrap();
        let inside = run("read", json!({"path": name})).await.into_content();
        assert_eq!(inside[1]["type"], kind);
        let normal = Tools::new(folder.clone(), folder.join("logs"));
        let arguments = json!({"path": name}).to_string();
        assert_eq!(inside, normal.run("read", &arguments).await.into_content());
    }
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
    // Chromium crashes without the fonts.
    if Path::new("/etc/fonts/fonts.conf").exists() {
        let fonts = run("cat /etc/fonts/fonts.conf".into()).await;
        assert!(fonts.contains("<fontconfig>"), "{fonts}");
    }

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
async fn failed_command_reports_background_process_and_keeps_log() {
    let folder = tempfile::tempdir().unwrap();
    let out = shell(folder.path(), "sleep 30 & echo started; exit 7").await;
    assert!(!out.ok, "{}", out.text);
    assert!(
        out.text.contains("still running in the background"),
        "{}",
        out.text
    );
    let log = out
        .text
        .split("output: ")
        .nth(1)
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    assert!(Path::new(log).exists(), "log was deleted: {log}");
    let stop = out
        .text
        .split("stop it with: ")
        .nth(1)
        .unwrap()
        .split(']')
        .next()
        .unwrap();
    let _ = shell(folder.path(), stop).await;
}

#[tokio::test]
async fn read_identifies_media_longer_than_12_bytes() {
    let folder = tempfile::tempdir().unwrap();
    let pad = [0u8; 64];
    for (name, header, expected_type, expected_mime) in [
        (
            "pic.webp",
            &b"RIFF\x24\x00\x00\x00WEBP"[..],
            "input_image",
            "image/webp",
        ),
        (
            "snd.wav",
            &b"RIFF\x24\x00\x00\x00WAVE"[..],
            "input_file",
            "audio/wav",
        ),
        (
            "aud.m4a",
            &b"\x00\x00\x00\x18ftypM4A "[..],
            "input_file",
            "audio/mp4",
        ),
        (
            "vid.mov",
            &b"\x00\x00\x00\x18ftypqt  "[..],
            "input_file",
            "video/quicktime",
        ),
    ] {
        let mut bytes = header.to_vec();
        bytes.extend_from_slice(&pad);
        std::fs::write(folder.path().join(name), &bytes).unwrap();
        let out = run(folder.path(), "read", json!({"path": name})).await;
        assert!(out.ok, "{name}: {}", out.text);
        let media = out.media.expect(name);
        assert_eq!(media["type"], expected_type, "{name}: {media}");
        let url_or_data = media["image_url"]
            .as_str()
            .or_else(|| media["file_data"].as_str())
            .unwrap();
        assert!(
            url_or_data.starts_with(&format!("data:{expected_mime};base64,")),
            "{name}: {url_or_data}"
        );
    }
    // HEIC > 12 bytes must NOT be misclassified as video/mp4.
    let mut heic = b"\x00\x00\x00\x18ftypheic".to_vec();
    heic.extend_from_slice(&[0xffu8; 64]);
    std::fs::write(folder.path().join("pic.heic"), &heic).unwrap();
    let out = run(folder.path(), "read", json!({"path": "pic.heic"})).await;
    assert!(
        !out.ok && out.text.contains("not a text file"),
        "heic: {}",
        out.text
    );
}

#[tokio::test]
async fn setsid_background_process_is_reported() {
    if !std::env::var_os("XDG_RUNTIME_DIR")
        .is_some_and(|dir| Path::new(&dir).join("systemd/private").exists())
    {
        return;
    }
    let folder = tempfile::tempdir().unwrap();
    let out = shell(
        folder.path(),
        "setsid sleep 30 >/dev/null 2>&1 </dev/null & echo started",
    )
    .await;
    assert!(out.ok, "{}", out.text);
    assert!(
        out.text.contains("still running in the background"),
        "{}",
        out.text
    );
    let stop = out
        .text
        .split("stop it with: ")
        .nth(1)
        .unwrap()
        .split(']')
        .next()
        .unwrap();
    let _ = shell(folder.path(), stop).await;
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

#[tokio::test]
async fn read_fifo_times_out_cleanly_without_writer() {
    let folder = tempfile::tempdir().unwrap();
    let fifo = folder.path().join("stuck");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let tools = Tools::new(folder.path().into(), folder.path().join("logs"))
        .with_read_timeout(Duration::from_millis(200));
    let start = Instant::now();
    let out = tools
        .run("read", &json!({"path": "stuck"}).to_string())
        .await;
    assert!(!out.ok && out.text.contains("timed out"), "{}", out.text);
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn shell_rejects_oversized_timeout() {
    let folder = tempfile::tempdir().unwrap();
    let out = run(
        folder.path(),
        "shell",
        json!({"command": "echo hi", "timeout_seconds": u64::MAX}),
    )
    .await;
    assert!(!out.ok && out.text.contains("at most"), "{}", out.text);
}

#[tokio::test]
async fn edit_refuses_readonly_and_preserves_hard_links() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let folder = tempfile::tempdir().unwrap();

    // Read-only files must not be overwritten through atomic rename.
    let ro = folder.path().join("readonly.txt");
    std::fs::write(&ro, "keep me").unwrap();
    std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o444)).unwrap();
    let out = run(
        folder.path(),
        "edit",
        json!({"path": "readonly.txt", "old_text": "keep", "new_text": "change"}),
    )
    .await;
    assert!(!out.ok && out.text.contains("read-only"), "{}", out.text);
    assert_eq!(std::fs::read_to_string(&ro).unwrap(), "keep me");
    std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o644)).unwrap();

    // Hard links must stay linked to the same inode after editing.
    let a = folder.path().join("a.txt");
    let b = folder.path().join("b.txt");
    std::fs::write(&a, "hello world").unwrap();
    std::fs::hard_link(&a, &b).unwrap();
    let out = run(
        folder.path(),
        "edit",
        json!({"path": "a.txt", "old_text": "world", "new_text": "rust"}),
    )
    .await;
    assert!(out.ok, "{}", out.text);
    assert_eq!(std::fs::read_to_string(&a).unwrap(), "hello rust");
    assert_eq!(std::fs::read_to_string(&b).unwrap(), "hello rust");
    assert_eq!(a.metadata().unwrap().ino(), b.metadata().unwrap().ino());
    assert_eq!(a.metadata().unwrap().nlink(), 2);
}

#[tokio::test]
async fn shell_resets_oom_score_caps_live_log_and_handles_deleted_log() {
    let folder = tempfile::tempdir().unwrap();
    let logs = folder.path().join("logs");

    // 1. Child process never inherits a negative oom_score_adj (e.g. -500 from zosima.service).
    let tools = Tools::new(folder.path().into(), logs.clone());
    let out = tools
        .run(
            "shell",
            &json!({"command": "cat /proc/self/oom_score_adj"}).to_string(),
        )
        .await;
    assert!(out.ok, "{}", out.text);
    let score: i32 = out.text.lines().last().unwrap().trim().parse().unwrap();
    assert!(score >= 0, "expected oom_score_adj >= 0, got {score}");

    // 2. Runaway output exceeding max_live_log is stopped early before timeout.
    let capped = Tools::new(folder.path().into(), logs.clone()).with_max_live_log(64 * 1024);
    let start = Instant::now();
    let out = capped
        .run(
            "shell",
            &json!({"command": "yes 0123456789abcdef", "timeout_seconds": 30}).to_string(),
        )
        .await;
    assert!(!out.ok, "{}", out.text);
    assert!(out.text.contains("output exceeded"), "{}", out.text);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "took {:?}",
        start.elapsed()
    );

    // 3. A command that removes its own log file does not fail shell with ENOENT.
    let out = tools
        .run(
            "shell",
            &json!({"command": format!("rm -f {}/*.log", logs.display())}).to_string(),
        )
        .await;
    assert!(out.ok, "{}", out.text);
    assert!(out.text.contains("output file was removed"), "{}", out.text);
}
