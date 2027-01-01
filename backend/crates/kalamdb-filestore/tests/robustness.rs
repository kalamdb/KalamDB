//! Filestore disk-full and planted manifest/fsync tests.
//!
//! Run: `cargo nextest run -p kalamdb-filestore --test robustness`

use kalamdb_commons::{
    failpoint::{disable_all, lock_for_tests, FailpointGuard, CORRUPT_MANIFEST, ENOSPC},
    models::{ids::StorageId, TableId},
    schemas::TableType,
};
use kalamdb_filestore::{read_manifest_json, write_manifest_json, StorageCached};
use kalamdb_system::{providers::storages::models::StorageType, Storage};
use tempfile::TempDir;

fn create_test_storage(temp_dir: &std::path::Path) -> Storage {
    let now = chrono::Utc::now().timestamp_millis();
    Storage {
        storage_id: StorageId::from("robust_fs"),
        storage_name: "robust_fs".to_string(),
        description: None,
        storage_type: StorageType::Filesystem,
        base_directory: temp_dir.to_string_lossy().to_string(),
        credentials: None,
        config_json: None,
        shared_tables_template: "{namespace}/{tableName}".to_string(),
        user_tables_template: "{namespace}/{tableName}/{userId}".to_string(),
        created_at: now,
        updated_at: now,
    }
}

#[test]
fn disk_full_enospc_failpoint_rejects_manifest_write_and_keeps_previous() {
    let _lock = lock_for_tests();
    disable_all();
    let temp = TempDir::new().unwrap();
    let storage = StorageCached::with_default_timeouts(create_test_storage(temp.path()));
    let table_id = TableId::from_strings("ns", "events");
    write_manifest_json(&storage, TableType::Shared, &table_id, None, r#"{"version":1}"#).unwrap();

    let err = {
        let _guard = FailpointGuard::enable(ENOSPC);
        write_manifest_json(&storage, TableType::Shared, &table_id, None, r#"{"version":2}"#)
            .expect_err("ENOSPC manifest write must fail")
    };
    let message = err.to_string().to_lowercase();
    assert!(
        message.contains("space") || message.contains("enospc") || message.contains("storage"),
        "disk-full error should be explicit, got {err}"
    );

    let kept = read_manifest_json(&storage, TableType::Shared, &table_id, None).unwrap();
    assert!(kept.contains("\"version\":1"), "previous manifest must survive: {kept}");

    write_manifest_json(&storage, TableType::Shared, &table_id, None, r#"{"version":3}"#).unwrap();
    let updated = read_manifest_json(&storage, TableType::Shared, &table_id, None).unwrap();
    assert!(updated.contains("\"version\":3"), "write after recovery failed: {updated}");
}

#[test]
fn planted_corrupt_manifest_is_detected_by_json_read() {
    let _lock = lock_for_tests();
    disable_all();
    let temp = TempDir::new().unwrap();
    let storage = StorageCached::with_default_timeouts(create_test_storage(temp.path()));
    let table_id = TableId::from_strings("ns", "orders");
    write_manifest_json(&storage, TableType::Shared, &table_id, None, r#"{"ok":true}"#).unwrap();
    let baseline = read_manifest_json(&storage, TableType::Shared, &table_id, None).unwrap();
    serde_json::from_str::<serde_json::Value>(&baseline).expect("baseline manifest json");

    {
        let _guard = FailpointGuard::enable(CORRUPT_MANIFEST);
        storage
            .write_manifest_sync(
                TableType::Shared,
                &table_id,
                None,
                &serde_json::json!({"ok":true}),
            )
            .unwrap();
    }

    let raw = read_manifest_json(&storage, TableType::Shared, &table_id, None).unwrap();
    assert!(
        serde_json::from_str::<serde_json::Value>(&raw).is_err(),
        "corrupt manifest failpoint must be detected by a JSON parse check, got {raw}"
    );
}
