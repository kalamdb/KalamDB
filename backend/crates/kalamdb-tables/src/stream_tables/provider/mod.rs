//! Stream table provider implementation with RLS + TTL
//!
//! This module provides StreamTableEngine implementing BaseTableProvider<StreamTableRowId,
//! StreamTableRow> for ephemeral event streams with Row-Level Security and TTL-based eviction.
//!
//! **Key Features**:
//! - Direct fields (no wrapper layer)
//! - Shared core via Arc<TableProviderCore>
//! - No handlers - all DML logic inline
//! - Partition isolation and SQL row policies
//! - Commit log-backed storage (append-only, no Parquet)
//! - TTL-based eviction in scan operations

use std::{
    collections::HashSet,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use datafusion::{
    arrow::{array::Int64Array, datatypes::SchemaRef, record_batch::RecordBatch},
    catalog::Session,
    datasource::TableProvider,
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{dml::InsertOp, Expr, TableProviderFilterPushDown},
    physical_expr::PhysicalExpr,
    physical_plan::ExecutionPlan,
    scalar::ScalarValue,
};
// Arrow <-> JSON helpers
use kalamdb_commons::models::rows::Row;
use kalamdb_commons::{
    constants::SystemColumnNames,
    conversions::{arrow_json_conversion::coerce_scalar_for_arrow_field, scalar_to_pk_string},
    ids::{StreamTableRowId, VersionId},
    models::UserId,
    websocket::ChangeNotification,
    PolicyCommand, Role, TableType,
};
use kalamdb_datafusion_sources::{
    exec::{
        finalize_deferred_batch, DeferredBatchExec, DeferredBatchOutput, DeferredBatchSource,
        DeferredScanDiagnostics, ScanAccess,
    },
    provider::{
        combined_filter, merged_projection_scan_descriptor, pushdown_results_for_filters,
        FilterCapability, ScanDescriptor, SourceProvider,
    },
};
use kalamdb_rls::BoundAuthorization;
use kalamdb_session_datafusion::{check_user_table_write_access, session_error_to_datafusion};
use kalamdb_store::StorageError;
use kalamdb_system::{live_notify_scope, publish_live_table_change};
use tracing::Instrument;

use crate::{
    error::KalamDbError,
    error_extensions::KalamDbResultExt,
    rls::{policy_role, scan_command, session_state_with_rls_command},
    shared_tables::shared_table_authorization::TableAuthorization,
    stream_tables::{StreamTableRow, StreamTableStore},
    utils::{
        base::{
            extract_seq_bounds_from_filter, scan_diagnostics_enabled, BaseTableProvider,
            TableProviderCore,
        },
        row_utils::extract_user_context,
    },
};

/// Stream append, TTL, and hard-delete engine.
///
/// **Architecture**:
/// - Stateless provider (user context passed per-operation)
/// - Direct fields (no wrapper layer)
/// - Shared core via Arc<TableProviderCore> (holds schema, pk_name, column_defaults,
///   non_null_columns)
/// - Owner partition plus command-specific row policies
/// - HOT-ONLY storage (ephemeral data, no Parquet)
/// - TTL-based eviction
#[derive(Clone)]
pub struct StreamTableEngine {
    /// Shared core (services, schema, pk_name, column_defaults, non_null_columns)
    pub(crate) core: Arc<TableProviderCore>,
    pub(crate) authorization: TableAuthorization,

    /// StreamTableStore for DML operations (commit log-backed)
    store: Arc<StreamTableStore>,

    /// TTL in seconds (optional)
    ttl_seconds: Option<u64>,
}

include!("scan_source.rs");
include!("operations.rs");
include!("sql.rs");
