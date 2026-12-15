//! Bounded NDJSON frame reading and writing with optional absolute deadlines.

use std::io::{self, BufRead, Write};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use serde::Serialize;

/// Reads at most `max_bytes` from `reader` up to `\n`, returning `Ok(None)` on clean EOF.
///
/// Rejects oversized lines without buffering unbounded data into RAM.
pub fn read_frame_bounded<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, RsvuError> {
    read_frame_bounded_impl(reader, max_bytes, None, |_| Ok(()))
}

/// Reads at most `max_bytes` from `reader` up to `\n` while enforcing a single absolute `deadline`.
///
/// Before every underlying read chunk, `update_timeout` receives the remaining time clamped to at
/// least `1us` (so `SO_RCVTIMEO` is never reset to `0`, which disables timeouts on macOS).
pub fn read_frame_bounded_until<R, F>(
    reader: &mut R,
    max_bytes: usize,
    deadline: Instant,
    update_timeout: F,
) -> Result<Option<String>, RsvuError>
where
    R: BufRead,
    F: FnMut(Duration) -> Result<(), RsvuError>,
{
    read_frame_bounded_impl(reader, max_bytes, Some(deadline), update_timeout)
}

fn read_frame_bounded_impl<R, F>(
    reader: &mut R,
    max_bytes: usize,
    deadline: Option<Instant>,
    mut update_timeout: F,
) -> Result<Option<String>, RsvuError>
where
    R: BufRead,
    F: FnMut(Duration) -> Result<(), RsvuError>,
{
    let mut buf = Vec::with_capacity(256);
    loop {
        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(RsvuError::Storage {
                    category: "ipc_timeout",
                    detail: "timed_out".to_owned(),
                });
            }
            update_timeout(rem.max(Duration::from_micros(1)))?;
        }
        let available = match reader.fill_buf() {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                return Err(RsvuError::Storage {
                    category: "ipc_timeout",
                    detail: "timed_out".to_owned(),
                });
            }
            Err(e) => {
                return Err(RsvuError::Storage {
                    category: "ipc_read",
                    detail: e.kind().to_string(),
                });
            }
        };
        if available.is_empty() {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(RsvuError::IncompleteLine { bytes: buf.len() })
            };
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let chunk_len = pos + 1;
            if buf.len().saturating_add(chunk_len) > max_bytes {
                reader.consume(chunk_len);
                return Err(RsvuError::InvalidDomainValue {
                    field: "ipc_frame",
                    reason: format!("IPC frame exceeds {max_bytes} byte limit"),
                });
            }
            buf.extend_from_slice(&available[..pos]);
            reader.consume(chunk_len);
            let s = String::from_utf8(buf).map_err(|_| RsvuError::InvalidDomainValue {
                field: "ipc_frame",
                reason: "IPC frame must be valid UTF-8".to_owned(),
            })?;
            return Ok(Some(s));
        }
        if buf.len().saturating_add(available.len()) > max_bytes {
            let avail_len = available.len();
            reader.consume(avail_len);
            return Err(RsvuError::InvalidDomainValue {
                field: "ipc_frame",
                reason: format!("IPC frame exceeds {max_bytes} byte limit"),
            });
        }
        buf.extend_from_slice(available);
        let avail_len = available.len();
        reader.consume(avail_len);
    }
}

/// Serializes `value` as one bounded NDJSON line and flushes `writer`.
pub fn write_frame_bounded<W: Write, T: Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> Result<(), RsvuError> {
    write_frame_bounded_impl(writer, value, max_bytes, None, |_| Ok(()))
}

/// Serializes `value` as one bounded NDJSON line and writes/flushes under an absolute `deadline`.
pub fn write_frame_bounded_until<W, F, T>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
    deadline: Instant,
    update_timeout: F,
) -> Result<(), RsvuError>
where
    W: Write,
    F: FnMut(Duration) -> Result<(), RsvuError>,
    T: Serialize,
{
    write_frame_bounded_impl(writer, value, max_bytes, Some(deadline), update_timeout)
}

fn map_write_io_err(category: &'static str, err: &io::Error) -> RsvuError {
    if err.kind() == io::ErrorKind::WouldBlock || err.kind() == io::ErrorKind::TimedOut {
        RsvuError::Storage {
            category: "ipc_timeout",
            detail: "timed_out".to_owned(),
        }
    } else {
        RsvuError::Storage {
            category,
            detail: err.kind().to_string(),
        }
    }
}

fn write_frame_bounded_impl<W, F, T>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
    deadline: Option<Instant>,
    mut update_timeout: F,
) -> Result<(), RsvuError>
where
    W: Write,
    F: FnMut(Duration) -> Result<(), RsvuError>,
    T: Serialize,
{
    let mut bytes = serde_json::to_vec(value).map_err(|e| RsvuError::Storage {
        category: "ipc_encode",
        detail: e.to_string(),
    })?;
    if bytes.len().saturating_add(1) > max_bytes {
        return Err(RsvuError::InvalidDomainValue {
            field: "ipc_frame",
            reason: format!(
                "serialized IPC frame ({} bytes) exceeds limit ({max_bytes} bytes)",
                bytes.len() + 1
            ),
        });
    }
    bytes.push(b'\n');

    let mut written = 0usize;
    while written < bytes.len() {
        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(RsvuError::Storage {
                    category: "ipc_timeout",
                    detail: "timed_out".to_owned(),
                });
            }
            update_timeout(rem.max(Duration::from_micros(1)))?;
        }
        match writer.write(&bytes[written..]) {
            Ok(0) => {
                return Err(RsvuError::Storage {
                    category: "ipc_write",
                    detail: "WriteZero".to_owned(),
                });
            }
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(map_write_io_err("ipc_write", &e)),
        }
    }
    if let Some(dl) = deadline {
        let rem = dl.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(RsvuError::Storage {
                category: "ipc_timeout",
                detail: "timed_out".to_owned(),
            });
        }
        update_timeout(rem.max(Duration::from_micros(1)))?;
    }
    loop {
        match writer.flush() {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(map_write_io_err("ipc_flush", &e)),
        }
    }
}
