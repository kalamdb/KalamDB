//! Test-only fault injection for robustness suites.
//!
//! Failpoints are compiled into debug/test builds and compiled out of release
//! builds (`debug_assertions = false`). They stay inert unless a test enables a
//! named point through [`enable`], the `KALAMDB_FAILPOINT` environment variable
//! (comma-separated names), or the file named by `KALAMDB_FAILPOINT_FILE`.
//! Production request paths only pay an atomic load in debug builds.

/// Drop the last flushed row while still reporting a successful flush.
pub const DROP_ROW_ON_FLUSH: &str = "drop_row_on_flush";
/// Skip the RocksDB WAL fsync that normally follows a durable write.
pub const SKIP_WAL_FSYNC: &str = "skip_wal_fsync";
/// Force the next WAL fsync to fail.
pub const WAL_FSYNC_ERROR: &str = "wal_fsync_error";
/// Acknowledge a store write without persisting it.
pub const DROP_ACKED_WRITE: &str = "drop_acked_write";
/// Write invalid JSON to `manifest.json`.
pub const CORRUPT_MANIFEST: &str = "corrupt_manifest";
/// Skip the manifest tempfile fsync.
pub const SKIP_MANIFEST_FSYNC: &str = "skip_manifest_fsync";
/// Skip the Parquet file fsync before publish.
pub const SKIP_PARQUET_FSYNC: &str = "skip_parquet_fsync";
/// Treat every role as allowed to read `system.*` tables.
pub const WRONG_PERMISSION_CHECK: &str = "wrong_permission_check";
/// Fail writes with `ENOSPC` / storage-full.
pub const ENOSPC: &str = "enospc";
/// Sleep briefly to widen race windows during chaos runs.
pub const RANDOM_DELAY: &str = "random_delay";
/// Accept SQL that the parser would normally reject.
pub const PARSE_ACCEPT_INVALID: &str = "parse_accept_invalid";
/// Accept JOIN queries on the live-subscription parser.
pub const SUBSCRIBE_ACCEPT_JOIN: &str = "subscribe_accept_join";
/// Drop a committed live-query change notification.
pub const LIVE_DROP_EVENT: &str = "live_drop_event";
/// Deliver live-query rows that the subscription WHERE clause should hide.
pub const LIVE_SKIP_FILTER: &str = "live_skip_filter";

#[cfg(debug_assertions)]
mod imp {
    use std::{
        sync::{
            atomic::{AtomicU64, Ordering},
            Mutex, MutexGuard, OnceLock,
        },
        thread,
        time::Duration,
    };

    use super::*;

    const BIT_DROP_ROW_ON_FLUSH: u64 = 1 << 0;
    const BIT_SKIP_WAL_FSYNC: u64 = 1 << 1;
    const BIT_WAL_FSYNC_ERROR: u64 = 1 << 2;
    const BIT_DROP_ACKED_WRITE: u64 = 1 << 3;
    const BIT_CORRUPT_MANIFEST: u64 = 1 << 4;
    const BIT_SKIP_MANIFEST_FSYNC: u64 = 1 << 5;
    const BIT_SKIP_PARQUET_FSYNC: u64 = 1 << 6;
    const BIT_WRONG_PERMISSION_CHECK: u64 = 1 << 7;
    const BIT_ENOSPC: u64 = 1 << 8;
    const BIT_RANDOM_DELAY: u64 = 1 << 9;
    const BIT_PARSE_ACCEPT_INVALID: u64 = 1 << 10;
    const BIT_SUBSCRIBE_ACCEPT_JOIN: u64 = 1 << 11;
    const BIT_LIVE_DROP_EVENT: u64 = 1 << 12;
    const BIT_LIVE_SKIP_FILTER: u64 = 1 << 13;

    static MASK: AtomicU64 = AtomicU64::new(0);
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    fn bit_for(name: &str) -> Option<u64> {
        Some(match name {
            DROP_ROW_ON_FLUSH => BIT_DROP_ROW_ON_FLUSH,
            SKIP_WAL_FSYNC => BIT_SKIP_WAL_FSYNC,
            WAL_FSYNC_ERROR => BIT_WAL_FSYNC_ERROR,
            DROP_ACKED_WRITE => BIT_DROP_ACKED_WRITE,
            CORRUPT_MANIFEST => BIT_CORRUPT_MANIFEST,
            SKIP_MANIFEST_FSYNC => BIT_SKIP_MANIFEST_FSYNC,
            SKIP_PARQUET_FSYNC => BIT_SKIP_PARQUET_FSYNC,
            WRONG_PERMISSION_CHECK => BIT_WRONG_PERMISSION_CHECK,
            ENOSPC => BIT_ENOSPC,
            RANDOM_DELAY => BIT_RANDOM_DELAY,
            PARSE_ACCEPT_INVALID => BIT_PARSE_ACCEPT_INVALID,
            SUBSCRIBE_ACCEPT_JOIN => BIT_SUBSCRIBE_ACCEPT_JOIN,
            LIVE_DROP_EVENT => BIT_LIVE_DROP_EVENT,
            LIVE_SKIP_FILTER => BIT_LIVE_SKIP_FILTER,
            _ => return None,
        })
    }

    fn parse_names(raw: &str) -> u64 {
        raw.split([',', '\n', '\r'])
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .filter_map(bit_for)
            .fold(0, |mask, bit| mask | bit)
    }

    fn env_mask() -> u64 {
        static ENV: OnceLock<u64> = OnceLock::new();
        *ENV.get_or_init(|| {
            std::env::var("KALAMDB_FAILPOINT").map(|value| parse_names(&value)).unwrap_or(0)
        })
    }

    fn file_mask() -> u64 {
        let Ok(path) = std::env::var("KALAMDB_FAILPOINT_FILE") else {
            return 0;
        };
        std::fs::read_to_string(path).map(|value| parse_names(&value)).unwrap_or(0)
    }

    fn active_mask() -> u64 {
        MASK.load(Ordering::SeqCst) | env_mask() | file_mask()
    }

    /// Serializes failpoint tests that share process-wide state.
    ///
    /// Hold this guard for the whole test, including setup writes. [`FailpointGuard`]
    /// does not take this lock, so callers can enable points after setup without
    /// deadlocking.
    pub fn lock_for_tests() -> MutexGuard<'static, ()> {
        TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn enable(name: &str) {
        if let Some(bit) = bit_for(name) {
            MASK.fetch_or(bit, Ordering::SeqCst);
        }
    }

    pub fn disable(name: &str) {
        if let Some(bit) = bit_for(name) {
            MASK.fetch_and(!bit, Ordering::SeqCst);
        }
    }

    pub fn disable_all() {
        MASK.store(0, Ordering::SeqCst);
    }

    pub fn hit(name: &str) -> bool {
        let Some(bit) = bit_for(name) else {
            return false;
        };
        if active_mask() & bit == 0 {
            return false;
        }
        if bit == BIT_RANDOM_DELAY {
            thread::sleep(Duration::from_millis(5));
        }
        true
    }

    pub fn guard_io(_site: &str) -> std::io::Result<()> {
        if hit(ENOSPC) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "No space left on device",
            ));
        }
        let _ = hit(RANDOM_DELAY);
        Ok(())
    }

    /// RAII helper that enables one failpoint and clears runtime state on drop.
    ///
    /// Callers must already hold [`lock_for_tests`].
    pub struct FailpointGuard {
        name: &'static str,
    }

    impl FailpointGuard {
        pub fn enable(name: &'static str) -> Self {
            disable_all();
            enable(name);
            Self { name }
        }
    }

    impl Drop for FailpointGuard {
        fn drop(&mut self) {
            disable(self.name);
            disable_all();
        }
    }
}

#[cfg(not(debug_assertions))]
mod imp {
    /// Release builds compile failpoints out; the lock is a no-op.
    pub fn lock_for_tests() -> ReleaseLock {
        ReleaseLock
    }

    pub struct ReleaseLock;

    pub fn enable(_name: &str) {}
    pub fn disable(_name: &str) {}
    pub fn disable_all() {}
    pub fn hit(_name: &str) -> bool {
        false
    }
    pub fn guard_io(_site: &str) -> std::io::Result<()> {
        Ok(())
    }

    pub struct FailpointGuard;

    impl FailpointGuard {
        pub fn enable(_name: &'static str) -> Self {
            Self
        }
    }
}

pub use imp::{disable, disable_all, enable, guard_io, hit, lock_for_tests, FailpointGuard};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failpoint_enable_and_hit_round_trip() {
        let _lock = lock_for_tests();
        disable_all();
        let _guard = FailpointGuard::enable(ENOSPC);
        assert!(hit(ENOSPC));
        assert!(!hit(DROP_ROW_ON_FLUSH));
        let err = guard_io("test").expect_err("enospc failpoint should fail writes");
        assert_eq!(err.kind(), std::io::ErrorKind::StorageFull);
    }

    #[test]
    fn failpoint_unknown_name_is_inert() {
        let _lock = lock_for_tests();
        disable_all();
        assert!(!hit("not_a_real_failpoint"));
    }
}
