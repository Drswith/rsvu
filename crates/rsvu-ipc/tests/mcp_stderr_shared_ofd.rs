//! Verifies `write_diag_nonblocking_safe` handles `WouldBlock` cleanly when `stdout` and
//! `stderr` share the same kernel Open File Description (`AGENTS.md` §3.3 / `DRS-201`).
#![forbid(unsafe_code)]

use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use rsvu_ipc::mcp::{NonBlockingFdGuard, write_diag_nonblocking_safe};
use rustix::io::Errno;

#[test]
fn shared_ofd_nonblocking_stderr_writes_completely_without_truncation()
-> Result<(), Box<dyn std::error::Error>> {
    let (stdout_end, mut peer_read) = UnixStream::pair()?;
    let stderr_shared = stdout_end.try_clone()?;

    let _nb_guard = NonBlockingFdGuard::enable(stdout_end.as_fd())?;

    // Saturate the shared socket send buffer via `stdout_end` until `EAGAIN`/`EWOULDBLOCK`.
    let fill_chunk = [b'A'; 4096];
    let mut filled_bytes = 0_usize;
    loop {
        match rustix::io::write(stdout_end.as_fd(), &fill_chunk) {
            Ok(0) => break,
            Ok(n) => filled_bytes += n,
            Err(err) if err == Errno::AGAIN || err == Errno::WOULDBLOCK => break,
            Err(err) => return Err(Box::new(std::io::Error::from(err))),
        }
    }
    assert!(filled_bytes > 0, "expected to pre-fill socket buffer");

    // Verify immediate raw write on `stderr_shared` now hits EAGAIN/EWOULDBLOCK because they
    // share the exact same kernel Open File Description made non-blocking via `stdout_end`.
    let probe = rustix::io::write(stderr_shared.as_fd(), b"probe");
    assert!(
        matches!(probe, Err(e) if e == Errno::AGAIN || e == Errno::WOULDBLOCK),
        "expected shared OFD write to hit WouldBlock, got {probe:?}"
    );

    let diag_payload: Vec<u8> = b"rsvu mcp-stdio: event=core_disconnected count=3\n".repeat(700); // > 32 KiB: requires multiple poll(OUT) wakeups under slow reader.
    let expected_total = filled_bytes + diag_payload.len();

    let reader_handle = std::thread::spawn(move || -> Result<Vec<u8>, std::io::Error> {
        use std::io::Read;
        std::thread::sleep(Duration::from_millis(25));
        let mut received = Vec::with_capacity(expected_total);
        let mut buf = [0_u8; 512];
        while received.len() < expected_total {
            match peer_read.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => received.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(received)
    });

    write_diag_nonblocking_safe(stderr_shared.as_fd(), &diag_payload, Duration::from_secs(5))?;

    let received = reader_handle.join().map_err(|_| "reader join panicked")??;
    assert_eq!(received.len(), expected_total);
    assert!(received[..filled_bytes].iter().all(|&b| b == b'A'));
    assert_eq!(&received[filled_bytes..], diag_payload.as_slice());
    Ok(())
}
