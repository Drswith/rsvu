//! Non-blocking file-descriptor guard and `WouldBlock`-safe `stderr` diagnostic writer.

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fd::BorrowedFd;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::io;
use std::time::{Duration, Instant};

const DIAG_POLL_SLICE: Duration = Duration::from_millis(25);

/// RAII guard setting `O_NONBLOCK` on an open file descriptor and restoring original flags on drop.
pub struct NonBlockingFdGuard<'fd> {
    fd: BorrowedFd<'fd>,
    original_flags: OFlags,
}

impl<'fd> NonBlockingFdGuard<'fd> {
    /// Queries current flags on `fd`, enables `OFlags::NONBLOCK`, and saves the prior state.
    pub fn enable(fd: BorrowedFd<'fd>) -> io::Result<Self> {
        let original_flags = fcntl_getfl(fd).map_err(io::Error::from)?;
        if !original_flags.contains(OFlags::NONBLOCK) {
            fcntl_setfl(fd, original_flags | OFlags::NONBLOCK).map_err(io::Error::from)?;
        }
        Ok(Self { fd, original_flags })
    }
}

impl Drop for NonBlockingFdGuard<'_> {
    fn drop(&mut self) {
        if !self.original_flags.contains(OFlags::NONBLOCK) {
            let _ = fcntl_setfl(self.fd, self.original_flags);
        }
    }
}

/// Writes sanitized diagnostic bytes to `fd`, retrying on `EINTR` and `EAGAIN`/`EWOULDBLOCK` via
/// `poll(2)` up to `timeout`.
///
/// Prevents truncated or lost exit diagnostics when a host makes `stdout` and `stderr` share the
/// same kernel Open File Description and `O_NONBLOCK` is enabled on `stdout`.
pub fn write_diag_nonblocking_safe(
    fd: BorrowedFd<'_>,
    msg: &[u8],
    timeout: Duration,
) -> io::Result<()> {
    if msg.is_empty() {
        return Ok(());
    }
    let deadline = Instant::now() + timeout;
    let mut written = 0_usize;
    while written < msg.len() {
        match rustix::io::write(fd, &msg[written..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "diagnostic stream closed before full write",
                ));
            }
            Ok(n) => written += n,
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) if is_would_block(err) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "timed out waiting for non-blocking diagnostic descriptor",
                    ));
                }
                let slice = deadline.saturating_duration_since(now).min(DIAG_POLL_SLICE);
                let ts = duration_to_timespec(slice);
                let mut pfd = [PollFd::new(&fd, PollFlags::OUT)];
                match poll(&mut pfd, Some(&ts)) {
                    Ok(_) | Err(rustix::io::Errno::INTR) => continue,
                    Err(poll_err) => return Err(io::Error::from(poll_err)),
                }
            }
            Err(err) => return Err(io::Error::from(err)),
        }
    }
    Ok(())
}

#[allow(unreachable_patterns)]
fn is_would_block(err: rustix::io::Errno) -> bool {
    err == rustix::io::Errno::AGAIN || err == rustix::io::Errno::WOULDBLOCK
}

pub(crate) fn duration_to_timespec(dur: Duration) -> Timespec {
    Timespec {
        tv_sec: i64::try_from(dur.as_secs()).unwrap_or(1),
        tv_nsec: i64::from(dur.subsec_nanos()),
    }
}
