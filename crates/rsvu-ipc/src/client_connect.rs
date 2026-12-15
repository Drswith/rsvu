//! Deadline-bounded non-blocking Unix domain socket connection helper (`#![forbid(unsafe_code)]`).

use std::ffi::OsStr;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;

use crate::client::IpcClient;
use crate::lock::AdvisoryLock;
use crate::protocol::{IPC_PROTOCOL_VERSION, MIN_COMPAT_PROTOCOL_VERSION};
use crate::runtime_paths::RuntimePaths;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use rustix::io::Errno;
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
};

fn timeout_err() -> RsvuError {
    RsvuError::Storage {
        category: "ipc_timeout",
        detail: "timed_out".to_owned(),
    }
}

fn connect_err(err: Errno) -> RsvuError {
    RsvuError::Storage {
        category: "ipc_connect",
        detail: std::io::Error::from(err).kind().to_string(),
    }
}

fn remaining_or_timeout(deadline: Instant) -> Result<Duration, RsvuError> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        Err(timeout_err())
    } else {
        Ok(rem)
    }
}

fn duration_to_timespec(dur: Duration) -> Timespec {
    let clamped = dur.max(Duration::from_millis(1));
    Timespec {
        tv_sec: i64::try_from(clamped.as_secs()).unwrap_or(i64::MAX),
        tv_nsec: i64::from(clamped.subsec_nanos()),
    }
}

/// Connects to Unix domain socket `socket_path`, enforcing `deadline` even during handshake/backlog waits.
pub(crate) fn connect_unix_until(
    socket_path: &Path,
    deadline: Instant,
) -> Result<UnixStream, RsvuError> {
    let _ = remaining_or_timeout(deadline)?;
    let addr = SocketAddrUnix::new(socket_path).map_err(connect_err)?;
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::empty(),
        None,
    )
    .map_err(connect_err)?;

    let orig_flags = fcntl_getfl(&fd).map_err(connect_err)?;
    fcntl_setfl(&fd, orig_flags | OFlags::NONBLOCK).map_err(connect_err)?;

    loop {
        let _ = remaining_or_timeout(deadline)?;
        match connect(&fd, &addr) {
            Ok(()) => break,
            Err(Errno::INTR) => continue,
            Err(err) if err == Errno::AGAIN || err == Errno::WOULDBLOCK => {
                // On macOS, a full Unix socket listen backlog can surface EAGAIN immediately.
                let rem = remaining_or_timeout(deadline)?;
                std::thread::sleep(rem.min(Duration::from_millis(5)));
            }
            Err(Errno::INPROGRESS) => {
                wait_connect_ready(&fd, deadline)?;
                break;
            }
            Err(err) => return Err(connect_err(err)),
        }
    }

    fcntl_setfl(&fd, orig_flags & !OFlags::NONBLOCK).map_err(connect_err)?;
    Ok(UnixStream::from(fd))
}

fn wait_connect_ready(fd: &rustix::fd::OwnedFd, deadline: Instant) -> Result<(), RsvuError> {
    loop {
        let rem = remaining_or_timeout(deadline)?;
        let ts = duration_to_timespec(rem);
        let mut pfds = [PollFd::new(fd, PollFlags::OUT)];
        match poll(&mut pfds, Some(&ts)) {
            Ok(0) => return Err(timeout_err()),
            Ok(_) => match sockopt::socket_error(fd) {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(err)) => return Err(connect_err(err)),
                Err(err) => return Err(connect_err(err)),
            },
            Err(Errno::INTR) => continue,
            Err(err) => return Err(connect_err(err)),
        }
    }
}

/// Connects to an active daemon or coordinates under `startup.lock` so at most one caller
/// spawns the background daemon process when racing on cold start.
pub fn connect_or_spawn_daemon<S: AsRef<OsStr>>(
    paths: &RuntimePaths,
    daemon_bin: &Path,
    daemon_args: &[S],
    timeout: Duration,
) -> Result<IpcClient, RsvuError> {
    connect_or_spawn_daemon_with_hello(
        paths,
        daemon_bin,
        daemon_args,
        env!("CARGO_PKG_VERSION"),
        MIN_COMPAT_PROTOCOL_VERSION,
        IPC_PROTOCOL_VERSION,
        timeout,
    )
}

/// Connects to an active daemon or coordinates under `startup.lock`, verifying `Hello` compatibility
/// against the caller-supplied version and protocol bounds.
pub fn connect_or_spawn_daemon_with_hello<S: AsRef<OsStr>>(
    paths: &RuntimePaths,
    daemon_bin: &Path,
    daemon_args: &[S],
    client_version: &str,
    min_protocol: u32,
    max_protocol: u32,
    timeout: Duration,
) -> Result<IpcClient, RsvuError> {
    if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout)
        && client
            .hello_with_config(client_version, min_protocol, max_protocol)
            .is_ok()
    {
        return Ok(client);
    }

    paths.ensure_private_dir()?;
    let deadline = Instant::now() + timeout;
    let mut startup_guard: Option<AdvisoryLock> = None;

    loop {
        if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout) {
            match client.hello_with_config(client_version, min_protocol, max_protocol) {
                Ok(_) => return Ok(client),
                Err(err @ RsvuError::ProtocolMismatch { .. }) => return Err(err),
                Err(_) => {}
            }
        }

        if startup_guard.is_none()
            && let Some(guard) = AdvisoryLock::try_acquire_exclusive(&paths.startup_lock_path)?
        {
            if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout) {
                match client.hello_with_config(client_version, min_protocol, max_protocol) {
                    Ok(_) => return Ok(client),
                    Err(err @ RsvuError::ProtocolMismatch { .. }) => return Err(err),
                    Err(_) => {}
                }
            }
            let _child = Command::new(daemon_bin)
                .args(daemon_args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|e| RsvuError::Storage {
                    category: "daemon_spawn",
                    detail: e.kind().to_string(),
                })?;
            // Hold `startup_guard` until socket is ready (or deadline) so concurrent callers never re-spawn.
            startup_guard = Some(guard);
        }

        if Instant::now() >= deadline {
            return Err(RsvuError::Storage {
                category: "daemon_start_timeout",
                detail: format!(
                    "timed out waiting for daemon socket at {}",
                    paths.socket_path.display()
                ),
            });
        }
        std::thread::sleep(Duration::from_millis(15));
    }
}
