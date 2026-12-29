//! Base trait for table providers with unified DML operations
//!
//! This module provides:
//! - BaseTableProvider<K, V> trait for generic table operations
//! - TableProviderCore shared structure for common services
//! - Shared MVCC-oriented scan helpers for user and shared tables
//!
//! **Design Rationale**:
//! - Eliminates most of the historic duplicate code across User/Shared/Stream providers
//! - Generic over storage key (K) and value (V) types
//! - No separate handlers - DML logic implemented directly in providers
//! - Shared core reduces memory overhead (Arc<TableProviderCore> vs per-provider fields)
//! - New planning-only helpers are moving into `kalamdb-datafusion-sources`
//!
//! ## Streaming vs MVCC Constraints
//!
//! **Why full iterator-based streaming is NOT possible for User/Shared tables:**
//!
//! User and Shared tables use MVCC (Multi-Version Concurrency Control) with version
//! resolution. This means:
//!
//! 1. Multiple versions of the same row may exist (each INSERT/UPDATE creates a new _seq)
//! 2. To return the "current" row, we must find MAX(_seq) per primary key
//! 3. Tombstones (_deleted = true) must hide older versions
//!
//! This inherently requires seeing ALL rows before returning ANY results, making
//! true streaming impossible. The flow is:
//!
//! ```text
//! Hot Storage (RocksDB) ─┐
//!                        ├──> Merge ──> Version Resolution ──> Filter Deleted ──> Result
//! Cold Storage (Parquet) ┘       (requires ALL rows to find MAX(_seq) per PK)
//! ```
//!
//! Stream tables ARE streamable** because they:
//! - Are append-only (no updates, no version resolution needed)
//! - Use TTL-based eviction instead of tombstones
//! - Can return rows as they're scanned with early termination on LIMIT
//! - They now use the provider-family-specific exec-backed path in `stream_table_provider.rs`
//!   instead of sharing the MVCC-oriented flow below
//!
//! ## Architecture
//!
//! ```text
//! User/Shared TableProvider::scan()
//!             │
//!             ▼
//! base_scan() ── combines filters, remaps projections, and builds the deferred
//!                MVCC execution plan used by user/shared providers
//!             │
//!             ▼
//! scan_kvs_with_context() ── provider-specific hot/cold scan implementation:
//!   • User: user-scoped RocksDB prefix + Parquet, MVCC merge
//!   • Shared: full RocksDB + Parquet, MVCC merge
//!             │
//!             ▼
//! resolve_latest_scan_from_futures() ── shared concurrent hot/cold fetch +
//!                                       MVCC winner selection
//!
//! Stream tables bypass this path and build deferred execution descriptors in
//! `stream_table_provider.rs` so the hot-store scan runs at execute time.
//! ```

mod cold_pk;
mod deferred;
mod hot_scan;
mod provider;
mod rows;
mod versions;

pub(crate) use cold_pk::{
    ensure_pk_absent_in_cold, find_row_by_pk, find_rows_by_pks, validate_pk_update,
};
pub use cold_pk::{pk_exists_batch_in_cold, pk_exists_in_cold};
pub(crate) use deferred::{
    cached_manifest_is_hot_only, coerce_pk_scalar, scan_diagnostics_enabled,
    storage_ordinals_for_point_get, DeferredMvccScanProvider,
};
pub use deferred::{
    extract_pk_equality_literal, filter_uses_deleted_column, is_count_only_projection,
    typed_pk_literal_from_filter, MvccScanResult,
};
pub use hot_scan::{
    apply_limit, build_count_only_batch, calculate_scan_limit, compute_cold_columns,
    compute_metadata_only_cold_columns, reject_truncated_count_scan,
    reject_truncated_unbounded_scan, UNBOUNDED_COUNT_SCAN_LIMIT,
};
pub(crate) use hot_scan::{
    authoritative_hot_index_plan, count_resolved_rows_from_futures, masks_secondary_index_deletes,
    resolve_latest_scan_from_futures, scan_hot_index_resolved, SecondaryDeleteMask,
};
pub(crate) use provider::{plan_scan_output, BaseTableProvider, PlannedScanOutput};
pub use rows::{
    build_notification_row, build_stream_notification_row, embedding_columns,
    extract_embedding_vector,
};
pub use versions::{
    direct_insert_versions, next_statement_version, snapshot_bound_from_log_index,
    statement_row_version, transaction_snapshot_bound,
};

pub(crate) use crate::utils::parquet::{scan_provider_parquet_result, scan_provider_parquet_stats};
pub use crate::utils::{
    core::TableProviderCore,
    row_utils::{
        extract_full_user_context, extract_seq_bounds_from_filter, inject_system_columns,
        materialize_scan_rows, resolve_user_scope, rows_to_arrow_batch, system_user_id, ScanRow,
    },
};
