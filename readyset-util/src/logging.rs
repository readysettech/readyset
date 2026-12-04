//! Utility functions for logging

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Key for parsing mismatch logging.
pub const PARSING_LOG_PARSING_MISMATCH_SQLPARSER_FAILED: &str = "PARSING";

/// Key for TCP connection logging.
pub const TCP_CONNECTION_LOG_RECEIVED_FROM_UNKNOWN_SOURCE: &str = "TCP";

/// Key for sampler logging.
pub const SAMPLER_LOG_SAMPLER: &str = "SAMPLER";

/// Key for shallow cache upstream connection failure.
pub const ADAPTER_SHALLOW_REFRESH_OPEN: &str = "ADAPTER_SHALLOW_REFRESH_OPEN";
/// Key for shallow cache set schema failure.
pub const ADAPTER_SHALLOW_REFRESH_SET_SCHEMA: &str = "ADAPTER_SHALLOW_REFRESH_SET_SCHEMA";
/// Key for shallow cache set session variables failure.
pub const ADAPTER_SHALLOW_REFRESH_SET_VARS: &str = "ADAPTER_SHALLOW_REFRESH_SET_VARS";
/// Key for shallow cache refresh execution failure.
pub const ADAPTER_SHALLOW_REFRESH_RUN: &str = "ADAPTER_SHALLOW_REFRESH_RUN";
/// Key for shallow cache refresh result set read failure.
pub const ADAPTER_SHALLOW_REFRESH_READ: &str = "ADAPTER_SHALLOW_REFRESH_READ";
/// Key for shallow cache refresh send failure.
pub const ADAPTER_SHALLOW_REFRESH_SEND_REQUEST: &str = "ADAPTER_SHALLOW_REFRESH_SEND_REQUEST";

/// Key for failing to confirm a committed write with the replicator.
pub const ADAPTER_WRITE_ACK: &str = "ADAPTER_WRITE_ACK";

/// Key for a write barrier failing ahead of a write marker.
pub const REPLICATOR_WRITE_BARRIER: &str = "REPLICATOR_WRITE_BARRIER";

/// Key for a session failing to reach any upstream server.
pub const ADAPTER_SESSION_UPSTREAM_CONNECT: &str = "ADAPTER_SESSION_UPSTREAM_CONNECT";

/// Key for cache-ACL probe connection failure.
pub const ADAPTER_ACL_PROBE_CONNECT: &str = "ADAPTER_ACL_PROBE_CONNECT";
/// Key for cache-ACL probe failure.
pub const ADAPTER_ACL_PROBE: &str = "ADAPTER_ACL_PROBE";
/// Key for cache-ACL fingerprint read failure.
pub const ADAPTER_ACL_FINGERPRINT: &str = "ADAPTER_ACL_FINGERPRINT";
/// Key for cache-ACL serve declines.
pub const ADAPTER_ACL_DECLINED: &str = "ADAPTER_ACL_DECLINED";

/// Key for eviction being unable to bring memory under the limit.
pub const EVICTION_WORKER_LIMIT_UNREACHABLE: &str = "EVICTION_WORKER_LIMIT_UNREACHABLE";

/// Key for an eviction check that returned an error.
pub const EVICTION_WORKER_CHECK_FAILED: &str = "EVICTION_WORKER_CHECK_FAILED";

/// Key for the adapter's status reporter failing to fetch the controller's status.
pub const ADAPTER_CONTROLLER_STATUS: &str = "ADAPTER_CONTROLLER_STATUS";

fn interval_for_key(key: &str) -> Duration {
    let var_name = format!("{}_LOG_RATE_LIMIT_SECS", key.to_ascii_uppercase());
    std::env::var(var_name)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(60))
}

fn check_rate_limit(key: &str) -> bool {
    static NEXT_LOG_TIME: LazyLock<Mutex<HashMap<String, AtomicU64>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Couldn't get system time");

    let mut map = NEXT_LOG_TIME.lock().expect("lock poisoned");
    let entry = map.entry(key.to_string()).or_insert(AtomicU64::new(0));
    let next_log = entry.load(Ordering::Relaxed);
    let should_log = now.as_secs() >= next_log;

    if should_log {
        let interval = interval_for_key(key);
        entry.store((now + interval).as_secs(), Ordering::Relaxed);
    }

    should_log
}

/// Rate limit a function call.
///
/// If `should_limit` is true, the function will be called only if the rate limit has not been
/// exceeded.
///
/// `key` is a string that will be used to identify the rate limit.
///
/// The rate limit is controlled by the `{KEY}_LOG_RATE_LIMIT_SECS` environment variable.
/// Note that this is evaluated at the time of the function call, so it's not suitable for
/// hot paths.
pub fn rate_limit<F>(should_limit: bool, key: &str, f: F)
where
    F: FnOnce(),
{
    if !should_limit || check_rate_limit(key) {
        f();
    }
}
