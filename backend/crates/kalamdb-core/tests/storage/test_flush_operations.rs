//! Tests for flush operations
//!
//! These tests cover utility functions and error scenarios in flush operations.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use kalamdb_core::manifest::{flush::helpers, FlushMetadata};

#[test]
fn extract_pk_field_name_skips_system_columns() {
    let with_id = Arc::new(Schema::new(vec![
        Field::new("_version", DataType::Int64, false),
        Field::new("_user_id", DataType::Utf8, true),
        Field::new("_deleted", DataType::Boolean, true),
        Field::new("id", DataType::Int32, false),
        Field::new("email", DataType::Utf8, false),
    ]));
    assert_eq!(helpers::extract_pk_field_name(&with_id), "id");

    let system_only = Arc::new(Schema::new(vec![
        Field::new("_version", DataType::Int64, false),
        Field::new("_deleted", DataType::Boolean, true),
    ]));
    assert_eq!(helpers::extract_pk_field_name(&system_only), "id");
    assert_eq!(helpers::extract_pk_field_name(&Arc::new(Schema::empty())), "id");
}

#[test]
fn advance_cursor_appends_a_zero_byte() {
    for key in [b"user123".as_slice(), b"", b"\x00\xff\x80"] {
        let next = helpers::advance_cursor(key);
        assert_eq!(next.len(), key.len() + 1);
        assert_eq!(&next[..key.len()], key);
        assert_eq!(*next.last().unwrap(), 0);
    }
}

#[test]
fn calculate_dedup_ratio_covers_empty_partial_and_full_reduction() {
    assert_eq!(helpers::calculate_dedup_ratio(0, 0), 0.0);
    assert_eq!(helpers::calculate_dedup_ratio(100, 100), 0.0);
    assert_eq!(helpers::calculate_dedup_ratio(100, 80), 20.0);
    assert_eq!(helpers::calculate_dedup_ratio(1000, 900), 10.0);
    assert_eq!(helpers::calculate_dedup_ratio(1000, 500), 50.0);
    assert_eq!(helpers::calculate_dedup_ratio(1000, 1), 99.9);
    assert_eq!(helpers::calculate_dedup_ratio(100, 0), 100.0);
}

#[test]
fn flush_metadata_serializes_scope_and_errors() {
    let shared = serde_json::to_string(&FlushMetadata::shared_table()).unwrap();
    assert!(shared.contains("shared_table"), "{shared}");

    let errors = vec!["Failed to flush user_123".to_string()];
    let user = serde_json::to_string(&FlushMetadata::user_table(3, errors)).unwrap();
    assert!(user.contains("user_123"), "{user}");
}
