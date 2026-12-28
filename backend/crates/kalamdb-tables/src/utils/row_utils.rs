use std::{collections::BTreeMap, sync::Arc};

use datafusion::{
    arrow::{
        datatypes::{Schema, SchemaRef},
        record_batch::{RecordBatch, RecordBatchOptions},
    },
    catalog::Session,
    logical_expr::{Expr, Operator},
    scalar::ScalarValue,
};
use kalamdb_commons::{
    constants::SystemColumnNames,
    conversions::arrow_json_conversion::json_rows_to_arrow_batch,
    ids::VersionId,
    models::{rows::Row, ReadContext, Role, UserId},
};
use kalamdb_session_datafusion::{
    extract_full_user_context as extract_full_user_context_session,
    extract_user_context as extract_user_context_session,
};
use once_cell::sync::Lazy;

use crate::{error::KalamDbError, error_extensions::KalamDbResultExt};

static SYSTEM_USER_ID: Lazy<UserId> = Lazy::new(|| UserId::from("_system"));

fn is_version_column(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(col) if col.name == SystemColumnNames::VERSION)
}

fn extract_i64_literal(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(ScalarValue::Int64(Some(val)), _) => Some(*val),
        _ => None,
    }
}

pub(super) fn invert_comparison_operator(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        _ => None,
    }
}

fn normalize_version_comparison(
    binary: &datafusion::logical_expr::BinaryExpr,
) -> Option<(Operator, i64)> {
    if is_version_column(&binary.left) {
        let value = extract_i64_literal(&binary.right)?;
        return Some((binary.op, value));
    }

    if is_version_column(&binary.right) {
        let value = extract_i64_literal(&binary.left)?;
        let op = invert_comparison_operator(binary.op)?;
        return Some((op, value));
    }

    None
}

/// Shared core state for all table providers
/// Returns (since_version, until_version).
/// since_version is exclusive (>), until_version is inclusive (<=).
/// For equality (_version = X), returns a window that matches that value.
pub fn extract_version_bounds_from_filter(expr: &Expr) -> (Option<VersionId>, Option<VersionId>) {
    match expr {
        Expr::BinaryExpr(binary) => match binary.op {
            Operator::And => {
                // Combine bounds from AND expressions
                let (min_l, max_l) = extract_version_bounds_from_filter(&binary.left);
                let (min_r, max_r) = extract_version_bounds_from_filter(&binary.right);

                let min = match (min_l, min_r) {
                    (Some(a), Some(b)) => Some(if a > b { a } else { b }), // Max of mins
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };

                let max = match (max_l, max_r) {
                    (Some(a), Some(b)) => Some(if a < b { a } else { b }), // Min of maxes
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                };
                (min, max)
            },
            Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq => {
                let (op, val) = match normalize_version_comparison(binary) {
                    Some(result) => result,
                    None => return (None, None),
                };

                match op {
                    Operator::Eq => {
                        let since = VersionId::try_from_i64(val.saturating_sub(1)).ok();
                        (since, VersionId::try_from_i64(val).ok())
                    },
                    Operator::Gt | Operator::GtEq => {
                        let since_raw = if op == Operator::Gt {
                            val
                        } else {
                            val.saturating_sub(1)
                        };
                        (VersionId::try_from_i64(since_raw).ok(), None)
                    },
                    Operator::Lt | Operator::LtEq => {
                        let until_raw = if op == Operator::Lt {
                            val.saturating_sub(1)
                        } else {
                            val
                        };
                        (None, VersionId::try_from_i64(until_raw).ok())
                    },
                    _ => (None, None),
                }
            },
            _ => (None, None),
        },
        _ => (None, None),
    }
}

/// Legacy name kept for call sites still importing the old helper.
pub fn extract_seq_bounds_from_filter(expr: &Expr) -> (Option<VersionId>, Option<VersionId>) {
    extract_version_bounds_from_filter(expr)
}

/// Collect `col = literal` predicates from an equality or AND tree.
pub fn extract_equality_predicates(expr: &Expr) -> Vec<(&str, ScalarValue)> {
    let mut out = Vec::new();
    collect_equality_predicates(expr, &mut out);
    out
}

fn collect_equality_predicates<'a>(expr: &'a Expr, out: &mut Vec<(&'a str, ScalarValue)>) {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            collect_equality_predicates(&binary.left, out);
            collect_equality_predicates(&binary.right, out);
        },
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            match (binary.left.as_ref(), binary.right.as_ref()) {
                (Expr::Column(col), Expr::Literal(value, _)) if !value.is_null() => {
                    out.push((col.name.as_str(), value.clone()));
                },
                (Expr::Literal(value, _), Expr::Column(col)) if !value.is_null() => {
                    out.push((col.name.as_str(), value.clone()));
                },
                _ => {},
            }
        },
        _ => {},
    }
}

/// String form used for manifest min/max and Parquet Bloom equality prune.
pub fn scalar_to_prune_string(value: &ScalarValue) -> Option<String> {
    match value {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        ScalarValue::Int64(Some(v)) => Some(v.to_string()),
        ScalarValue::Int32(Some(v)) => Some(v.to_string()),
        ScalarValue::Int16(Some(v)) => Some(v.to_string()),
        ScalarValue::Int8(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt64(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt32(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt16(Some(v)) => Some(v.to_string()),
        ScalarValue::UInt8(Some(v)) => Some(v.to_string()),
        ScalarValue::Boolean(Some(v)) => Some(v.to_string()),
        ScalarValue::Date32(Some(v)) => Some(v.to_string()),
        ScalarValue::Date64(Some(v)) => Some(v.to_string()),
        ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => Some(v.to_string()),
        _ => None,
    }
}

/// Return a shared `_system` user identifier for scope-agnostic operations
pub fn system_user_id() -> &'static UserId {
    &SYSTEM_USER_ID
}

/// Resolve user scope, defaulting to the shared system identifier for scope-less tables
pub fn resolve_user_scope(scope: Option<&UserId>) -> &UserId {
    scope.unwrap_or_else(|| system_user_id())
}

/// Extract (user_id, role) from DataFusion SessionState extensions.
pub fn extract_user_context(state: &dyn Session) -> Result<(&UserId, Role), KalamDbError> {
    extract_user_context_session(state).map_err(|e| {
        KalamDbError::InvalidOperation(format!("SessionUserContext not found in extensions: {}", e))
    })
}

/// Extract full session context (user_id, role, read_context) from DataFusion SessionState
/// extensions.
///
/// Use this when you need to check read routing (leader-only reads in Raft cluster mode).
pub fn extract_full_user_context(
    state: &dyn Session,
) -> Result<(&UserId, Role, ReadContext), KalamDbError> {
    extract_full_user_context_session(state).map_err(|e| {
        KalamDbError::InvalidOperation(format!("SessionUserContext not found in extensions: {}", e))
    })
}

/// Helper function to inject system columns (`_version`, `_deleted`) into Row values
pub fn inject_system_columns(
    schema: &SchemaRef,
    row: &mut Row,
    version_value: i64,
    deleted_value: bool,
) {
    insert_system_values(
        row,
        schema
            .field_with_name(SystemColumnNames::VERSION)
            .is_ok()
            .then_some(version_value),
        schema
            .field_with_name(SystemColumnNames::DELETED)
            .is_ok()
            .then_some(deleted_value),
    );
}

fn insert_system_values(row: &mut Row, version: Option<i64>, deleted: Option<bool>) {
    if let Some(version_value) = version {
        row.values.insert(
            SystemColumnNames::VERSION.to_string(),
            ScalarValue::Int64(Some(version_value)),
        );
    }
    if let Some(deleted_value) = deleted {
        row.values.insert(
            SystemColumnNames::DELETED.to_string(),
            ScalarValue::Boolean(Some(deleted_value)),
        );
    }
}

/// Trait implemented by provider row types to expose system columns and JSON payload
pub trait ScanRow {
    fn row(&self) -> &Row;
    /// Take ownership of the inner Row, avoiding a clone when consuming.
    fn into_row(self) -> Row;
    fn version_value(&self) -> i64;
    fn deleted_flag(&self) -> bool;
}

impl ScanRow for crate::SharedTableRow {
    fn row(&self) -> &Row {
        &self.fields
    }

    fn into_row(self) -> Row {
        self.fields
    }

    fn version_value(&self) -> i64 {
        self._version.as_i64()
    }

    fn deleted_flag(&self) -> bool {
        self._deleted
    }
}

impl ScanRow for crate::UserTableRow {
    fn row(&self) -> &Row {
        &self.fields
    }

    fn into_row(self) -> Row {
        self.fields
    }

    fn version_value(&self) -> i64 {
        self._version.as_i64()
    }

    fn deleted_flag(&self) -> bool {
        self._deleted
    }
}

impl ScanRow for crate::StreamTableRow {
    fn row(&self) -> &Row {
        &self.fields
    }

    fn into_row(self) -> Row {
        self.fields
    }

    fn version_value(&self) -> i64 {
        self._version.as_i64()
    }

    fn deleted_flag(&self) -> bool {
        false
    }
}

fn projected_scan_schema(schema: &SchemaRef, projection: Option<&[usize]>) -> SchemaRef {
    let Some(indices) = projection else {
        return Arc::clone(schema);
    };
    let fields: Vec<_> = indices.iter().map(|&i| Arc::clone(&schema.fields()[i])).collect();
    Arc::new(Schema::new(fields))
}

/// Convert resolved key-value rows into schema-aligned [`Row`] maps with system columns.
pub fn materialize_scan_rows<K, R, F>(
    schema: &SchemaRef,
    kvs: Vec<(K, R)>,
    projection: Option<&[usize]>,
    mut enrich_row: F,
) -> Result<(SchemaRef, Vec<Row>), KalamDbError>
where
    R: ScanRow,
    F: FnMut(&mut Row, &R),
{
    let target_schema = projected_scan_schema(schema, projection);
    if projection.is_some_and(|indices| indices.is_empty()) {
        return Ok((target_schema, Vec::new()));
    }
    let rows = materialize_chunk(&target_schema, kvs.into_iter(), &mut enrich_row);
    Ok((target_schema, rows))
}

fn materialize_chunk<K, R: ScanRow>(
    schema: &SchemaRef,
    kvs: impl ExactSizeIterator<Item = (K, R)>,
    enrich_row: &mut impl FnMut(&mut Row, &R),
) -> Vec<Row> {
    let include_version = schema.field_with_name(SystemColumnNames::VERSION).is_ok();
    let include_deleted = schema.field_with_name(SystemColumnNames::DELETED).is_ok();
    let mut rows: Vec<Row> = Vec::with_capacity(kvs.len());
    for (_key, row) in kvs {
        let version = include_version.then(|| row.version_value());
        let deleted = include_deleted.then(|| row.deleted_flag());
        let mut extra = Row::new(BTreeMap::new());
        enrich_row(&mut extra, &row);
        let mut materialized = row.into_row();
        if !extra.values.is_empty() {
            materialized.values.extend(extra.values);
        }
        insert_system_values(&mut materialized, version, deleted);
        rows.push(materialized);
    }

    rows
}

/// Convert resolved key-value rows into an Arrow RecordBatch with system columns injected
pub fn rows_to_arrow_batch<K, R, F>(
    schema: &SchemaRef,
    kvs: Vec<(K, R)>,
    projection: Option<&[usize]>,
    enrich_row: F,
) -> Result<RecordBatch, KalamDbError>
where
    R: ScanRow,
    F: FnMut(&mut Row, &R),
{
    let mut batches = rows_to_arrow_batches(schema, kvs, projection, usize::MAX, enrich_row)?;
    Ok(batches.remove(0))
}

/// Convert resolved rows into owned batches of at most `chunk_rows`.
///
/// Each chunk is built and the source rows for that chunk are dropped before
/// the next chunk. Callers that still need one batch pass `usize::MAX`.
pub fn rows_to_arrow_batches<K, R, F>(
    schema: &SchemaRef,
    kvs: Vec<(K, R)>,
    projection: Option<&[usize]>,
    chunk_rows: usize,
    enrich_row: F,
) -> Result<Vec<RecordBatch>, KalamDbError>
where
    R: ScanRow,
    F: FnMut(&mut Row, &R),
{
    let chunk_rows = chunk_rows.max(1);
    let row_count = kvs.len();
    if row_count == 0 || projection.is_some_and(|indexes| indexes.is_empty()) {
        let (target_schema, rows) = materialize_scan_rows(schema, kvs, projection, enrich_row)?;
        if target_schema.fields().is_empty() {
            let batch = if row_count == 0 {
                RecordBatch::new_empty(target_schema)
            } else {
                let options = RecordBatchOptions::new().with_row_count(Some(row_count));
                RecordBatch::try_new_with_options(target_schema, vec![], &options).map_err(
                    |error| {
                        KalamDbError::InvalidOperation(format!(
                            "Failed to build Arrow batch: {error}"
                        ))
                    },
                )?
            };
            return Ok(vec![batch]);
        }
        let batch = json_rows_to_arrow_batch(&target_schema, rows)
            .into_invalid_operation("Failed to build Arrow batch")?;
        return Ok(vec![batch]);
    }

    let target_schema = projected_scan_schema(schema, projection);
    let mut kvs = kvs.into_iter();
    let mut enrich_row = enrich_row;
    let mut batches = Vec::with_capacity(row_count.div_ceil(chunk_rows));
    // Preserve the initial short batch produced by splitting from the end.
    // Only the current chunk needs a second allocation for materialized rows.
    let mut take = (row_count - 1) % chunk_rows + 1;
    while kvs.len() > 0 {
        let rows = materialize_chunk(&target_schema, kvs.by_ref().take(take), &mut enrich_row);
        take = chunk_rows;
        batches.push(
            json_rows_to_arrow_batch(&target_schema, rows)
                .into_invalid_operation("Failed to build Arrow batch")?,
        );
    }
    Ok(batches)
}
