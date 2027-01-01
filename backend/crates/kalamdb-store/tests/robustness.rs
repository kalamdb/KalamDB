//! Store-level disk-full, WAL failpoint, and planted-write tests.
//!
//! Run: `cargo nextest run -p kalamdb-store --test robustness`

use std::sync::Arc;

use kalamdb_commons::failpoint::{
    disable_all, lock_for_tests, FailpointGuard, DROP_ACKED_WRITE, ENOSPC, SKIP_WAL_FSYNC,
    WAL_FSYNC_ERROR,
};
use kalamdb_configs::RocksDbSettings;
use kalamdb_store::{open_storage_backend, Partition, StorageBackend};
use tempfile::TempDir;

fn open_backend(sync_writes: bool) -> (Arc<dyn StorageBackend>, TempDir) {
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("rocksdb");
    let settings = RocksDbSettings {
        sync_writes,
        disable_wal: false,
        ..Default::default()
    };
    let (backend, _) = open_storage_backend(&db_path, &settings).expect("open rocksdb");
    (backend, temp_dir)
}

#[test]
fn disk_full_enospc_failpoint_rejects_put_without_losing_prior_row() {
    let _lock = lock_for_tests();
    disable_all();
    let (backend, _tmp) = open_backend(true);
    let partition = Partition::new("hot_data");
    backend.create_partition(&partition).unwrap();
    backend.put(&partition, b"keep", b"original").unwrap();

    let err = {
        let _guard = FailpointGuard::enable(ENOSPC);
        backend.put(&partition, b"new", b"value").expect_err("ENOSPC put must fail")
    };
    let message = err.to_string().to_lowercase();
    assert!(
        message.contains("space") || message.contains("enospc") || message.contains("storage"),
        "disk-full error should be explicit, got {err}"
    );
    assert_eq!(backend.get(&partition, b"keep").unwrap(), Some(b"original".to_vec()));
    assert_eq!(backend.get(&partition, b"new").unwrap(), None);

    backend.put(&partition, b"new", b"value").unwrap();
    assert_eq!(backend.get(&partition, b"new").unwrap(), Some(b"value".to_vec()));
}

#[test]
fn planted_drop_acked_write_is_detected_by_read_after_write() {
    let _lock = lock_for_tests();
    disable_all();
    let (backend, _tmp) = open_backend(true);
    let partition = Partition::new("hot_data");
    backend.create_partition(&partition).unwrap();

    backend.put(&partition, b"row", b"v1").unwrap();
    assert_eq!(backend.get(&partition, b"row").unwrap(), Some(b"v1".to_vec()));

    {
        let _guard = FailpointGuard::enable(DROP_ACKED_WRITE);
        backend.put(&partition, b"row", b"v2").unwrap();
        assert_ne!(
            backend.get(&partition, b"row").unwrap(),
            Some(b"v2".to_vec()),
            "dropped acknowledged write must be visible to a read-after-write check"
        );
    }

    assert_eq!(backend.get(&partition, b"row").unwrap(), Some(b"v1".to_vec()));
}

#[test]
fn wal_fsync_error_is_returned_and_skip_fsync_hides_it() {
    let _lock = lock_for_tests();
    disable_all();
    let (backend, _tmp) = open_backend(true);
    let partition = Partition::new("hot_data");
    backend.create_partition(&partition).unwrap();

    {
        let _guard = FailpointGuard::enable(WAL_FSYNC_ERROR);
        let err = backend
            .put(&partition, b"durable", b"no")
            .expect_err("WAL fsync failure must not be acknowledged");
        assert!(err.to_string().contains("WAL fsync"), "unexpected error: {err}");
    }

    {
        disable_all();
        kalamdb_commons::failpoint::enable(WAL_FSYNC_ERROR);
        kalamdb_commons::failpoint::enable(SKIP_WAL_FSYNC);
        backend
            .put(&partition, b"skipped", b"yes")
            .expect("skip_wal_fsync hides the fsync error");
        disable_all();
    }

    backend.sync_wal().unwrap();
    assert_eq!(backend.get(&partition, b"skipped").unwrap(), Some(b"yes".to_vec()));
}

#[test]
fn wal_fsync_error_on_sync_wal_is_detected() {
    let _lock = lock_for_tests();
    disable_all();
    let (backend, _tmp) = open_backend(false);
    let _guard = FailpointGuard::enable(WAL_FSYNC_ERROR);
    let err = backend.sync_wal().expect_err("sync_wal must surface fsync failure");
    assert!(err.to_string().contains("WAL fsync"), "unexpected error: {err}");
}
