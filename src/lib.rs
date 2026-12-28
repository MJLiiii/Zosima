//! Zosima, a general agent for NixOS. See docs/detailed-design.md.

pub mod agent;
pub mod gateway;
pub mod history;
pub mod tools;

use std::time::Duration;

/// What happens during a run, for whoever shows it to the user.
pub enum Event<'a> {
    /// Something the model says while it works.
    Note(&'a str),
    ToolStart {
        name: &'a str,
        detail: &'a str,
    },
    ToolEnd {
        ok: bool,
        output: &'a str,
    },
    /// The model request failed. It is sent again after `wait`.
    Retry {
        reason: &'a str,
        wait: Duration,
    },
    /// The model does not work, so another one goes on with the task.
    Switch {
        reason: &'a str,
        from: &'a str,
        to: &'a str,
    },
}

/// Tells systemd how this service is, if it asks for that.
pub fn notify(state: &str) {
    let Some(socket) = std::env::var_os("NOTIFY_SOCKET") else {
        return;
    };
    let Ok(from) = std::os::unix::net::UnixDatagram::unbound() else {
        return;
    };
    #[cfg(target_os = "linux")]
    {
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::ffi::OsStrExt;
        if let Some(abstract_name) = socket.as_bytes().strip_prefix(b"@") {
            if let Ok(addr) = std::os::unix::net::SocketAddr::from_abstract_name(abstract_name) {
                let _ = from.send_to_addr(state.as_bytes(), &addr);
            }
            return;
        }
    }
    let _ = from.send_to(state.as_bytes(), socket);
}

pub type OnEvent<'a> = &'a (dyn Fn(Event<'_>) + Send + Sync);

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixDatagram};

    #[test]
    fn notify_supports_abstract_unix_socket() {
        let name = format!("zosima-test-notify-{}", std::process::id());
        let addr = SocketAddr::from_abstract_name(&name).unwrap();
        let receiver = UnixDatagram::bind_addr(&addr).unwrap();
        receiver
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        // Safe in this single-threaded unit test module.
        unsafe { std::env::set_var("NOTIFY_SOCKET", format!("@{name}")) };
        notify("READY=1");
        unsafe { std::env::remove_var("NOTIFY_SOCKET") };
        let mut buf = [0u8; 32];
        let n = receiver.recv(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"READY=1");
    }
}
