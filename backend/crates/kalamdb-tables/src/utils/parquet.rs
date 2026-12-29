use datafusion::{
    arrow::record_batch::RecordBatch,
    logical_expr::{Expr, Operator},
    scalar::ScalarValue,
};
use kalamdb_commons::{
    constants::SystemColumnNames,
    ids::SeqId,
    models::{
        rows::{stored_scalar_cmp, StoredScalarValue},
        schemas::TableDefinition,
        UserId,
    },
};
use kalamdb_system::Manifest;

use crate::{
    error::KalamDbError,
    manifest::{ColdScanPruning, ManifestAccessPlanner, ParquetScanStats},
    utils::{
        core::TableProviderCore,
        row_utils::{
            extract_equality_predicates, extract_seq_bounds_from_filter,
            invert_comparison_operator, scalar_to_prune_string,
        },
    },
};

pub(crate) struct ParquetScanResult {
    read: crate::manifest::planner::ColdBatchRead,
}

impl ParquetScanResult {
    pub(crate) async fn next_batch(&mut self) -> Option<Result<RecordBatch, KalamDbError>> {
        self.read.next_batch().await
    }

    /// File stats. Drain [`Self::next_batch`] first.
    pub(crate) async fn stats(self) -> crate::manifest::ParquetScanStats {
        self.read.stats().await
    }
}

pub(crate) async fn scan_provider_parquet_result(
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    filter: Option<&Expr>,
    columns: Option<&[String]>,
) -> Result<ParquetScanResult, KalamDbError> {
    scan_parquet_files_internal_async(core, user_id, filter, columns, false).await
}

pub(crate) async fn scan_provider_parquet_stats(
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    filter: Option<&Expr>,
    columns: Option<&[String]>,
) -> Result<ParquetScanResult, KalamDbError> {
    scan_parquet_files_internal_async(core, user_id, filter, columns, true).await
}

async fn scan_parquet_files_internal_async(
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    filter: Option<&Expr>,
    columns: Option<&[String]>,
    record_visited_files: bool,
) -> Result<ParquetScanResult, KalamDbError> {
    let table_id = core.table_id();
    let table_type = core.table_type();
    let schema = core.schema_ref();
    let cache_result = core.services.manifest_service.get_or_load_async(table_id, user_id).await;

    // Fast path: if manifest loaded successfully and has no segments,
    // skip the entire cold path (storage registry, planner, file I/O)
    if let Ok(Some(entry)) = &cache_result {
        if entry.manifest.segments.is_empty() {
            return Ok(ParquetScanResult {
                read: crate::manifest::planner::ColdBatchRead::ready(ParquetScanStats::default()),
            });
        }
    }

    let scope_label = user_id
        .map(|uid| format!("user={}", uid.as_str()))
        .unwrap_or_else(|| format!("scope={}", table_type.as_str()));
    let mut manifest_entry = None;
    let mut use_degraded_mode = false;

    match &cache_result {
        Ok(Some(entry)) => {
            log::trace!(
                "[PARQUET_SCAN_ASYNC] Got manifest: table={} {} segments={} sync_state={:?}",
                table_id,
                scope_label,
                entry.manifest.segments.len(),
                entry.sync_state
            );
            // Shared manifests reuse an immutable cache entry. User-scoped
            // manifests are loaded from RocksDB and still checked on each read.
            let validation = if user_id.is_none() {
                core.validate_cached_manifest(entry)
            } else {
                core.services.manifest_service.validate_manifest(&entry.manifest)
            };
            if let Err(e) = validation {
                log::warn!(
                    "⚠️  [MANIFEST CORRUPTION] table={} {} error={} | Triggering rebuild",
                    table_id,
                    scope_label,
                    e
                );
                if let Err(mark_err) =
                    core.services.manifest_service.mark_as_stale(table_id, user_id)
                {
                    log::warn!(
                        "⚠️  Failed to mark manifest as stale: table={} {} error={}",
                        table_id,
                        scope_label,
                        mark_err
                    );
                }
                use_degraded_mode = true;
                let uid = user_id.cloned();
                let scope_for_spawn = scope_label.clone();
                let table_id_for_spawn = table_id.clone();
                let manifest_service_clone = core.services.manifest_service.clone();
                tokio::task::spawn_blocking(move || {
                    log::info!(
                        "🔧 [MANIFEST REBUILD STARTED] table={} {}",
                        table_id_for_spawn,
                        scope_for_spawn
                    );
                    match manifest_service_clone.rebuild_manifest(&table_id_for_spawn, uid.as_ref())
                    {
                        Ok(_) => {
                            log::info!(
                                "✅ [MANIFEST REBUILD COMPLETED] table={} {}",
                                table_id_for_spawn,
                                scope_for_spawn
                            );
                        },
                        Err(e) => {
                            log::error!(
                                "❌ [MANIFEST REBUILD FAILED] table={} {} error={}",
                                table_id_for_spawn,
                                scope_for_spawn,
                                e
                            );
                        },
                    }
                });
            } else if filter
                .is_some_and(|expr| excludes_cold_rows(expr, core.table_def(), &entry.manifest))
            {
                let total_files = entry.manifest.segments.len();
                return Ok(ParquetScanResult {
                    read: crate::manifest::planner::ColdBatchRead::ready(ParquetScanStats {
                        total_files,
                        skipped_files: total_files,
                        ..Default::default()
                    }),
                });
            } else {
                manifest_entry = Some(entry.clone());
            }
        },
        Ok(None) => {
            log::trace!(
                "[PARQUET_SCAN_ASYNC] Manifest cache MISS | table={} | {} | \
                 fallback=directory_scan",
                table_id,
                scope_label
            );
            use_degraded_mode = true;
        },
        Err(kalamdb_store::StorageError::SerializationError(e)) => {
            return Err(KalamDbError::InvalidOperation(format!(
                "Failed to load manifest for {} {}: {}",
                table_id, scope_label, e
            )));
        },
        Err(e) => {
            log::warn!(
                "⚠️  Manifest cache ERROR | table={} | {} | error={} | fallback=directory_scan",
                table_id,
                scope_label,
                e
            );
            use_degraded_mode = true;
        },
    }

    // Resolve storage only when the manifest cannot already prove the cold path is empty.
    let storage_id = core
        .schema_registry()
        .get_storage_id(table_id)
        .map_err(|_| KalamDbError::TableNotFound(format!("Table not found: {}", table_id)))?;

    let storage_registry = core.services.storage_registry.as_ref().ok_or_else(|| {
        KalamDbError::InvalidOperation("Storage registry not configured".to_string())
    })?;
    let storage_cached = storage_registry.get_cached(&storage_id)?.ok_or_else(|| {
        KalamDbError::InvalidOperation(format!("Storage '{}' not found", storage_id.as_str()))
    })?;

    let planner = ManifestAccessPlanner::new();
    let table_def = core.schema_registry().get_table_if_exists(table_id).ok().flatten();
    let mut pruning = cold_scan_pruning(filter, table_def.as_deref());
    if pruning.seq_range.is_none() {
        if let (Some(expr), Some(entry)) = (filter, manifest_entry.as_ref()) {
            if let Some(first) = earliest_matching_version(expr, core.table_def(), &entry.manifest)
            {
                pruning.seq_range = Some((first, SeqId::from_i64(i64::MAX)));
            }
        }
    }

    let read = planner
        .scan_parquet_files_async(
            manifest_entry.as_ref().map(|entry| &entry.manifest),
            storage_cached,
            table_type,
            table_id,
            user_id,
            pruning,
            use_degraded_mode,
            schema.clone(),
            core.services.schema_registry.as_ref(),
            columns,
            record_visited_files,
        )
        .await?;

    log::trace!(
        "[PARQUET_SCAN_ASYNC] cold read started: table={} {} use_degraded_mode={}",
        table_id,
        scope_label,
        use_degraded_mode
    );

    Ok(ParquetScanResult { read })
}

/// Translate a BIGINT floor (including one supplied by RLS) to a conservative
/// storage-version range for file and row-group pruning. A mutable sequence
/// can fall below the floor on UPDATE. Keep every version from the earliest
/// possible match onward so newer edits and tombstones still mask older rows.
fn earliest_matching_version(
    expr: &Expr,
    table: &TableDefinition,
    manifest: &Manifest,
) -> Option<SeqId> {
    let Expr::BinaryExpr(binary) = expr else {
        return None;
    };
    if binary.op == Operator::And {
        return earliest_matching_version(&binary.left, table, manifest)
            .max(earliest_matching_version(&binary.right, table, manifest));
    }
    if binary.op != Operator::GtEq || manifest.segments.len() < 2 {
        return None;
    }
    let (Expr::Column(column), Expr::Literal(ScalarValue::Int64(Some(floor)), _)) =
        (binary.left.as_ref(), binary.right.as_ref())
    else {
        return None;
    };
    let id = table.columns.iter().find(|c| c.column_name == column.name)?.column_id;
    // Avoid walking the segment list for unindexed or unselective filters.
    let Some(StoredScalarValue::Int64(Some(min))) = &manifest.column_stats.get(&id)?.min else {
        return None;
    };
    let Ok(min) = min.parse::<i64>() else {
        return None;
    };
    if min >= *floor {
        return None;
    }
    manifest
        .segments
        .iter()
        .filter(|segment| segment.is_readable())
        .filter(|segment| {
            // Missing, mixed-type or old-schema statistics cannot rule out a match.
            segment.schema_version != table.schema_version
                || !matches!(
                    segment.column_stats.get(&id).and_then(|s| s.max.as_ref()),
                    Some(StoredScalarValue::Int64(Some(max)))
                        if max.parse::<i64>().is_ok_and(|max| max < *floor)
                )
        })
        .map(|segment| segment.min_seq)
        .min()
}

/// Only reject a scan when direct, typed comparisons prove it empty.
/// Casts, functions and mismatched column types stay with DataFusion.
fn excludes_cold_rows(expr: &Expr, table: &TableDefinition, manifest: &Manifest) -> bool {
    let excludes = |column: &Expr, op: Operator, literal: &Expr| {
        let (Expr::Column(column), Expr::Literal(value, _)) = (column, literal) else {
            return false;
        };
        // Floating-point extrema cannot exclude NaNs.
        if matches!(value, ScalarValue::Float32(_) | ScalarValue::Float64(_)) {
            return false;
        }
        let Some(stats) = table
            .columns
            .iter()
            .find(|c| c.column_name == column.name)
            .and_then(|c| manifest.column_stats.get(&c.column_id))
        else {
            return false;
        };
        let (Some(min), Some(max)) = (&stats.min, &stats.max) else {
            return false;
        };
        let value = StoredScalarValue::from(value);
        match op {
            Operator::Eq => {
                stored_scalar_cmp(min, &value).is_some_and(|c| c.is_gt())
                    || stored_scalar_cmp(max, &value).is_some_and(|c| c.is_lt())
            },
            Operator::Gt => stored_scalar_cmp(max, &value).is_some_and(|c| c.is_le()),
            Operator::GtEq => stored_scalar_cmp(max, &value).is_some_and(|c| c.is_lt()),
            Operator::Lt => stored_scalar_cmp(min, &value).is_some_and(|c| c.is_ge()),
            Operator::LtEq => stored_scalar_cmp(min, &value).is_some_and(|c| c.is_gt()),
            _ => false,
        }
    };
    match expr {
        Expr::InList(list) if !list.negated => {
            list.list.iter().all(|value| excludes(&list.expr, Operator::Eq, value))
        },
        Expr::Between(b) if !b.negated => {
            excludes(&b.expr, Operator::GtEq, &b.low) || excludes(&b.expr, Operator::LtEq, &b.high)
        },
        Expr::BinaryExpr(b) => match b.op {
            Operator::And => {
                excludes_cold_rows(&b.left, table, manifest)
                    || excludes_cold_rows(&b.right, table, manifest)
            },
            Operator::Or => {
                excludes_cold_rows(&b.left, table, manifest)
                    && excludes_cold_rows(&b.right, table, manifest)
            },
            Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq => {
                excludes(&b.left, b.op, &b.right)
                    || invert_comparison_operator(b.op)
                        .is_some_and(|op| excludes(&b.right, op, &b.left))
            },
            _ => false,
        },
        _ => false,
    }
}

fn cold_scan_pruning(
    filter: Option<&Expr>,
    table_def: Option<&TableDefinition>,
) -> ColdScanPruning {
    let (min_version, max_version) =
        filter.map(extract_seq_bounds_from_filter).unwrap_or((None, None));
    let seq_range = match (min_version, max_version) {
        (Some(min), Some(max)) => {
            Some((SeqId::from_i64(min.as_i64()), SeqId::from_i64(max.as_i64())))
        },
        _ => None,
    };
    let mut pruning = ColdScanPruning {
        seq_range,
        indexed_equalities: Vec::new(),
        bloom: None,
    };
    let Some(filter) = filter else {
        return pruning;
    };
    let Some(table) = table_def else {
        return pruning;
    };

    let mut pk_bloom = None;
    let mut scalar_bloom = None;
    for (name, value) in extract_equality_predicates(filter) {
        if name == SystemColumnNames::VERSION {
            continue;
        }
        let Some(column) = table.columns.iter().find(|column| column.column_name == name) else {
            continue;
        };
        let indexed = column.is_primary_key
            || table.scalar_indexes.iter().any(|index| {
                index.columns.iter().any(|column_id| column_id.as_u64() == column.column_id)
            });
        if !indexed {
            continue;
        }
        let Some(value_str) = scalar_to_prune_string(&value) else {
            continue;
        };
        pruning.indexed_equalities.push((column.column_id, value_str.clone()));
        if column.data_type().supports_equality_bloom() {
            if column.is_primary_key {
                pk_bloom.get_or_insert((name.to_string(), value_str));
            } else {
                scalar_bloom.get_or_insert((name.to_string(), value_str));
            }
        }
    }
    pruning.bloom = scalar_bloom.or(pk_bloom);
    pruning
}
