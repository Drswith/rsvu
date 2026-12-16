//! Independent `upgrade.lock` coordination for bounded daemon drain and single-writer takeover.

use std::cmp::Ordering;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;

use crate::client::{IpcClient, connect_or_spawn_daemon_with_hello};
use crate::lock::AdvisoryLock;
use crate::protocol::{
    IPC_PROTOCOL_VERSION, IpcError, IpcErrorCode, IpcRequest, IpcResponse,
    MIN_COMPAT_PROTOCOL_VERSION,
};
use crate::runtime_paths::RuntimePaths;

/// Policy governing version negotiation and bounded rolling daemon upgrade.
#[derive(Debug, Clone)]
pub struct UpgradePolicy {
    /// Client binary semantic version string.
    pub client_version: String,
    /// Minimum internal IPC protocol version supported by caller.
    pub min_protocol: u32,
    /// Maximum internal IPC protocol version supported by caller.
    pub max_protocol: u32,
    /// Connection & handshake timeout for a single connect attempt.
    pub connect_timeout: Duration,
    /// Graceful drain window granted to the older daemon before timing out.
    pub drain_timeout: Duration,
    /// Maximum time the coordinator waits for `daemon.lock` release after `DrainAndStop`.
    pub lock_release_timeout: Duration,
    /// Optional expected SQLite database path verified against an existing or spawned daemon.
    pub expected_db_path: Option<PathBuf>,
    /// When `true`, refuses attaching unless daemon enforces and has migrated privacy rules.
    pub require_migrated_policy: bool,
}

impl Default for UpgradePolicy {
    fn default() -> Self {
        Self {
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            min_protocol: MIN_COMPAT_PROTOCOL_VERSION,
            max_protocol: IPC_PROTOCOL_VERSION,
            connect_timeout: Duration::from_millis(2_000),
            drain_timeout: Duration::from_millis(1_500),
            lock_release_timeout: Duration::from_millis(2_000),
            expected_db_path: None,
            require_migrated_policy: false,
        }
    }
}

/// Verifies daemon DB identity and privacy-migration enforcement against [`IpcRequest::ServerPolicyInfo`].
pub fn verify_server_policy_info(
    client: &mut IpcClient,
    expected_db_path: Option<&Path>,
    require_migrated_policy: bool,
) -> Result<(), RsvuError> {
    if expected_db_path.is_none() && !require_migrated_policy {
        return Ok(());
    }
    match client.call(IpcRequest::ServerPolicyInfo)? {
        IpcResponse::ServerPolicyInfo {
            db_path,
            require_migrated_policy: srv_required,
            policy_migrated,
        } => {
            if let Some(expected) = expected_db_path {
                let exp_canon =
                    std::fs::canonicalize(expected).unwrap_or_else(|_| expected.to_path_buf());
                let raw_got = Path::new(&db_path);
                let got_canon =
                    std::fs::canonicalize(raw_got).unwrap_or_else(|_| raw_got.to_path_buf());
                if exp_canon != got_canon {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "daemon_db",
                        reason: "running daemon is attached to a different database path"
                            .to_owned(),
                    });
                }
            }
            if require_migrated_policy && (!srv_required || !policy_migrated) {
                return Err(RsvuError::InvalidDomainValue {
                    field: "privacy_migration",
                    reason: "daemon does not enforce migrated privacy policy".to_owned(),
                });
            }
            Ok(())
        }
        IpcResponse::Error(err) => Err(RsvuError::Storage {
            category: "server_policy_info",
            detail: err.message,
        }),
        _ => Err(RsvuError::Storage {
            category: "server_policy_info",
            detail: "unexpected IPC response to ServerPolicyInfo".to_owned(),
        }),
    }
}

/// Deterministic `major.minor.patch` comparison used to decide daemon upgrade vs compatible reuse.
#[must_use]
pub fn compare_semver(a: &str, b: &str) -> Ordering {
    match (parse_numeric_triplet(a), parse_numeric_triplet(b)) {
        (Some(ta), Some(tb)) => ta.cmp(&tb),
        _ => a.cmp(b),
    }
}

fn parse_numeric_triplet(raw: &str) -> Option<(u64, u64, u64)> {
    let core = raw.trim().split(['-', '+']).next()?;
    if core.is_empty() {
        return None;
    }
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = match parts.next() {
        Some(s) => s.parse::<u64>().ok()?,
        None => 0,
    };
    let patch = match parts.next() {
        Some(s) => s.parse::<u64>().ok()?,
        None => 0,
    };
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

/// Connects to an existing daemon if version-compatible, spawns on cold start, or coordinates
/// single-holder upgrade via `upgrade.lock` when running daemon version is older than `policy`.
///
/// Guarantees that a new core is NEVER started while the old core still holds `daemon.lock`.
pub fn connect_or_upgrade_daemon<S: AsRef<OsStr>>(
    paths: &RuntimePaths,
    daemon_bin: &Path,
    daemon_args: &[S],
    policy: &UpgradePolicy,
) -> Result<IpcClient, RsvuError> {
    match try_connect_checked(paths, policy) {
        ProbeOutcome::Compatible(client) => return Ok(client),
        ProbeOutcome::ProtocolIncompatible(err) => return Err(err),
        ProbeOutcome::NeedsUpgrade | ProbeOutcome::UnavailableOrDraining => {}
    }

    paths.ensure_private_dir()?;

    match AdvisoryLock::try_acquire_exclusive(&paths.upgrade_lock_path)? {
        None => wait_for_upgraded_daemon(paths, policy),
        Some(_upgrade_guard) => {
            // Double-check under exclusive upgrade lock in case another coordinator just finished.
            match try_connect_checked(paths, policy) {
                ProbeOutcome::Compatible(client) => return Ok(client),
                ProbeOutcome::ProtocolIncompatible(err) => return Err(err),
                ProbeOutcome::NeedsUpgrade => {
                    request_old_daemon_drain(paths, policy);
                }
                ProbeOutcome::UnavailableOrDraining => {}
            }

            wait_until_daemon_lock_released(paths, policy.lock_release_timeout)?;

            let mut client = connect_or_spawn_daemon_with_hello(
                paths,
                daemon_bin,
                daemon_args,
                &policy.client_version,
                policy.min_protocol,
                policy.max_protocol,
                policy.connect_timeout,
            )?;
            let (server_version, _, _) = client.hello_with_config(
                &policy.client_version,
                policy.min_protocol,
                policy.max_protocol,
            )?;
            if compare_semver(&server_version, &policy.client_version) == Ordering::Less {
                return Err(RsvuError::Storage {
                    category: "daemon_upgrade_version_mismatch",
                    detail: format!(
                        "upgraded daemon reported older version '{server_version}' (< '{}')",
                        policy.client_version
                    ),
                });
            }
            verify_server_policy_info(
                &mut client,
                policy.expected_db_path.as_deref(),
                policy.require_migrated_policy,
            )?;
            Ok(client)
        }
    }
}

enum ProbeOutcome {
    Compatible(IpcClient),
    NeedsUpgrade,
    ProtocolIncompatible(RsvuError),
    UnavailableOrDraining,
}

fn try_connect_checked(paths: &RuntimePaths, policy: &UpgradePolicy) -> ProbeOutcome {
    let Ok(mut client) = IpcClient::connect(&paths.socket_path, policy.connect_timeout) else {
        return ProbeOutcome::UnavailableOrDraining;
    };
    match client.hello_with_config(
        &policy.client_version,
        policy.min_protocol,
        policy.max_protocol,
    ) {
        Ok((server_version, _, _)) => {
            if compare_semver(&server_version, &policy.client_version) == Ordering::Less {
                ProbeOutcome::NeedsUpgrade
            } else {
                match verify_server_policy_info(
                    &mut client,
                    policy.expected_db_path.as_deref(),
                    policy.require_migrated_policy,
                ) {
                    Ok(()) => ProbeOutcome::Compatible(client),
                    Err(err @ RsvuError::InvalidDomainValue { .. }) => {
                        ProbeOutcome::ProtocolIncompatible(err)
                    }
                    Err(_) => ProbeOutcome::UnavailableOrDraining,
                }
            }
        }
        Err(err @ RsvuError::ProtocolMismatch { .. }) => ProbeOutcome::ProtocolIncompatible(err),
        Err(_) => ProbeOutcome::UnavailableOrDraining,
    }
}

fn request_old_daemon_drain(paths: &RuntimePaths, policy: &UpgradePolicy) {
    let Ok(mut client) = IpcClient::connect(&paths.socket_path, policy.connect_timeout) else {
        return;
    };
    let timeout_ms = u64::try_from(policy.drain_timeout.as_millis()).unwrap_or(1_500);
    if let Ok(resp) = client.call(IpcRequest::DrainAndStop { timeout_ms }) {
        let _ = matches!(
            resp,
            IpcResponse::DrainAck
                | IpcResponse::Error(IpcError {
                    code: IpcErrorCode::Draining,
                    ..
                })
        );
    }
}

fn wait_until_daemon_lock_released(
    paths: &RuntimePaths,
    timeout: Duration,
) -> Result<(), RsvuError> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(probe) = AdvisoryLock::try_acquire_exclusive(&paths.daemon_lock_path)? {
            drop(probe);
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(RsvuError::Storage {
                category: "daemon_upgrade_drain_timeout",
                detail: "old_daemon_held_lock_past_deadline".to_owned(),
            });
        }
        std::thread::sleep(Duration::from_millis(15));
    }
}

fn wait_for_upgraded_daemon(
    paths: &RuntimePaths,
    policy: &UpgradePolicy,
) -> Result<IpcClient, RsvuError> {
    let total_wait = policy
        .connect_timeout
        .saturating_add(policy.drain_timeout)
        .saturating_add(policy.lock_release_timeout);
    let deadline = Instant::now() + total_wait;
    loop {
        match try_connect_checked(paths, policy) {
            ProbeOutcome::Compatible(client) => return Ok(client),
            ProbeOutcome::ProtocolIncompatible(err) => return Err(err),
            ProbeOutcome::NeedsUpgrade | ProbeOutcome::UnavailableOrDraining => {}
        }
        if Instant::now() >= deadline {
            return Err(RsvuError::Storage {
                category: "daemon_upgrade_wait_timeout",
                detail: "timed_out_waiting_for_upgrade_coordinator".to_owned(),
            });
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
