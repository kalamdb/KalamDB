//! User Export Job Executor
//!
//! Exports all user tables for a specific user across all namespaces by:
//! 1. Triggering a flush job for every user table (ensures all buffered RocksDB writes are
//!    persisted as Parquet files).
//! 2. Waiting for all flush jobs to reach a terminal state.
//! 3. Reading the raw Parquet files from `StorageCached` and packaging them into a ZIP archive at
//!    `{data_path}/exports/{user_id}/{export_id}.zip`.
//!
//! ## Parameters Format
//! ```json
//! {
//!   "user_id": "user-123",
//!   "export_id": "UE-20260101-abcdef"
//! }
//! ```

use std::{collections::HashMap, fs, time::Duration};

use async_trait::async_trait;
use kalamdb_commons::{
    ids::UserTableRowId,
    models::UserId,
    schemas::{TableOptions, TableType},
    JobId, TableId,
};
use kalamdb_core::error::KalamDbError;
use kalamdb_store::EntityStore;
use kalamdb_system::{JobStatus, JobType};
use kalamdb_transfer::{
    is_safe_transfer_id, user_export_zip_path, UserDataExportFile, UserDataExportStats,
};
use serde::{Deserialize, Serialize};
use tokio::time::sleep;

use crate::{
    executors::{flush::FlushParams, JobContext, JobDecision, JobExecutor, JobParams},
    AppContextJobsExt,
};

/// Maximum time to wait for all flush jobs to complete.
const FLUSH_WAIT_TIMEOUT: Duration = Duration::from_secs(5 * 60); // 5 min
/// Poll interval while waiting for flush jobs.
const FLUSH_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Typed parameters for user data export operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserExportParams {
    /// User ID whose data to export
    pub user_id: String,
    /// Unique export identifier (used for filename and lookup)
    pub export_id: String,
}

impl JobParams for UserExportParams {
    fn validate(&self) -> Result<(), KalamDbError> {
        if self.user_id.is_empty() {
            return Err(KalamDbError::InvalidOperation("user_id cannot be empty".to_string()));
        }
        UserId::try_new(self.user_id.clone()).map_err(|error| {
            KalamDbError::InvalidOperation(format!("invalid user_id: {}", error))
        })?;
        if self.export_id.is_empty() {
            return Err(KalamDbError::InvalidOperation("export_id cannot be empty".to_string()));
        }
        if !is_safe_transfer_id(&self.export_id) {
            return Err(KalamDbError::InvalidOperation(
                "export_id contains unsafe characters".to_string(),
            ));
        }
        Ok(())
    }
}

/// User Export Executor
///
/// Flush-first approach: triggers flush jobs for every user table, waits for
/// completion, then reads the raw Parquet files and bundles them into a ZIP.
pub struct UserExportExecutor;

impl Default for UserExportExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl UserExportExecutor {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl JobExecutor for UserExportExecutor {
    type Params = UserExportParams;

    fn job_type(&self) -> JobType {
        JobType::UserExport
    }

    fn name(&self) -> &'static str {
        "UserExportExecutor"
    }

    async fn execute(&self, ctx: &JobContext<Self::Params>) -> Result<JobDecision, KalamDbError> {
        let params = ctx.params();
        let user_id = UserId::from(params.user_id.as_str());
        let export_id = &params.export_id;

        ctx.log_info(&format!(
            "Starting user data export for user '{}', export_id='{}'",
            user_id, export_id
        ));

        // ── Phase 1: Discover all user tables ───────────────────────────────
        let schema_registry = ctx.app_ctx.schema_registry();
        let all_tables = schema_registry.scan_all_table_definitions()?;
        let user_tables: Vec<_> =
            all_tables.into_iter().filter(|t| t.table_type == TableType::User).collect();

        ctx.log_info(&format!("Found {} user tables to flush and export", user_tables.len()));

        if user_tables.is_empty() {
            return Ok(JobDecision::Completed {
                message: Some("No user tables found to export".to_string()),
            });
        }

        // ── Phase 2: Submit flush jobs for every user table ─────────────────
        let job_manager = ctx.app_ctx.job_manager();
        // Maps JobId → table_id string (for logging) for flushed tables.
        let mut flush_jobs: HashMap<JobId, String> = HashMap::new();
        // Tables whose flush was skipped (nothing to flush) — still copy files.
        let mut tables_with_storage: Vec<_> = Vec::new();

        for table_def in &user_tables {
            let table_id =
                TableId::new(table_def.namespace_id.clone(), table_def.table_name.clone());
            let table_label =
                format!("{}.{}", table_def.namespace_id.as_str(), table_def.table_name.as_str());

            // Extract storage_id; skip non-user table_options (shouldn't happen).
            let storage_id = match &table_def.table_options {
                TableOptions::User(opts) => opts.storage_id.clone(),
                _ => {
                    ctx.log_warn(&format!(
                        "Table {} has unexpected table_options variant, skipping",
                        table_label
                    ));
                    continue;
                },
            };

            // ── Quick check: does this table have any RocksDB data for this user? ──
            // If not, skip the flush job entirely. The Parquet files (if any) will
            // still be copied in Phase 4.
            let has_rocksdb_data = {
                let provider_opt = schema_registry.get_kalam_provider(&table_id);
                if let Some(provider_arc) = provider_opt {
                    if let Some(store) = provider_arc.user_store() {
                        // Scan with the user-specific prefix to check only this user's data
                        let user_prefix = UserTableRowId::user_prefix(&user_id);
                        let partition = store.partition();
                        store
                            .backend()
                            .scan(&partition, Some(&user_prefix), None, Some(1))
                            .map(|mut iter| iter.next().is_some())
                            .unwrap_or(true) // on error, assume data exists
                    } else {
                        true // can't determine, assume there's data
                    }
                } else {
                    false // no provider, skip flush
                }
            };

            tables_with_storage.push((table_def.clone(), storage_id));

            // Skip flush if no RocksDB data for this user
            if !has_rocksdb_data {
                ctx.log_debug(&format!(
                    "Table {} has no RocksDB data for user {}, skipping flush",
                    table_label, user_id
                ));
                continue;
            }

            let flush_params = FlushParams {
                table_id: table_id.clone(),
                table_type: TableType::User,
                flush_threshold: None,
            };
            let flush_key = format!("export-flush:{}:{}", params.user_id, table_id);

            match job_manager
                .create_job_typed(JobType::Flush, flush_params, Some(flush_key), None)
                .await
            {
                Ok(job_id) => {
                    ctx.log_debug(&format!(
                        "Submitted flush job {} for table {}",
                        job_id, table_label
                    ));
                    flush_jobs.insert(job_id, table_label);
                },
                Err(KalamDbError::IdempotentConflict(_)) => {
                    // A flush job with this key already exists — OK, we'll wait for it.
                    ctx.log_debug(&format!(
                        "Flush job already pending for table {}, will wait",
                        table_label
                    ));
                },
                Err(KalamDbError::Other(ref msg))
                    if msg.contains("pre-validation returned false") =>
                {
                    // Nothing to flush (table is already fully on disk).
                    ctx.log_debug(&format!(
                        "Table {} has nothing to flush, proceeding to copy",
                        table_label
                    ));
                },
                Err(e) => {
                    ctx.log_warn(&format!(
                        "Failed to create flush job for table {}: {}",
                        table_label, e
                    ));
                    // Continue — we will still try to copy whatever Parquet files exist.
                },
            }
        }

        // ── Phase 3: Wait for all flush jobs to reach terminal state ─────────
        if !flush_jobs.is_empty() {
            ctx.log_info(&format!("Waiting for {} flush jobs to complete…", flush_jobs.len()));

            let deadline = tokio::time::Instant::now() + FLUSH_WAIT_TIMEOUT;
            let mut pending: HashMap<JobId, String> = flush_jobs.clone();

            loop {
                if pending.is_empty() {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    ctx.log_warn(&format!(
                        "Timed out waiting for {} flush job(s); proceeding with available data",
                        pending.len()
                    ));
                    break;
                }

                let mut still_pending: HashMap<JobId, String> = HashMap::new();
                for (job_id, label) in &pending {
                    match job_manager.get_job(job_id).await {
                        Ok(Some(job)) => {
                            let terminal = matches!(
                                job.status,
                                JobStatus::Completed
                                    | JobStatus::Failed
                                    | JobStatus::Cancelled
                                    | JobStatus::Skipped
                            );
                            if terminal {
                                ctx.log_debug(&format!(
                                    "Flush job {} for {} finished with status {:?}",
                                    job_id, label, job.status
                                ));
                            } else {
                                still_pending.insert(job_id.clone(), label.clone());
                            }
                        },
                        Ok(None) => {
                            // Job disappeared — treat as done.
                            ctx.log_debug(&format!(
                                "Flush job {} not found (may have been cleaned up), continuing",
                                job_id
                            ));
                        },
                        Err(e) => {
                            ctx.log_warn(&format!("Error polling flush job {}: {}", job_id, e));
                            still_pending.insert(job_id.clone(), label.clone());
                        },
                    }
                }

                pending = still_pending;
                if !pending.is_empty() {
                    sleep(FLUSH_POLL_INTERVAL).await;
                }
            }
        }

        // ── Phase 4: Stream Parquet files into a ZIP on disk ─────────────────
        ctx.log_info("Reading Parquet files and building ZIP archive…");

        let exports_dir = ctx.app_ctx.config().storage.exports_dir();
        let user_exports_dir = exports_dir.join(params.user_id.as_str());
        fs::create_dir_all(&user_exports_dir).map_err(|e| {
            KalamDbError::InvalidOperation(format!(
                "Failed to create exports directory '{}': {}",
                user_exports_dir.display(),
                e
            ))
        })?;
        let zip_filename = format!("{}.zip", export_id);
        let zip_path = user_export_zip_path(&exports_dir, params.user_id.as_str(), export_id);

        struct ExportChunk {
            namespace_id: String,
            table_name: String,
            file_name: String,
            data: Vec<u8>,
        }

        let (tx, mut rx) = tokio::sync::mpsc::channel::<ExportChunk>(1);
        let zip_path_for_writer = zip_path.clone();
        let writer = tokio::task::spawn_blocking(move || {
            let mut export = UserDataExportFile::create(&zip_path_for_writer)?;
            while let Some(chunk) = rx.blocking_recv() {
                export.add_file(
                    &chunk.namespace_id,
                    &chunk.table_name,
                    &chunk.file_name,
                    &chunk.data,
                )?;
            }
            export.finish()
        });

        let storage_registry = ctx.app_ctx.storage_registry();

        for (table_def, storage_id) in &tables_with_storage {
            let table_label =
                format!("{}.{}", table_def.namespace_id.as_str(), table_def.table_name.as_str());
            let table_id =
                TableId::new(table_def.namespace_id.clone(), table_def.table_name.clone());

            let storage_cached = match storage_registry.get_cached(storage_id) {
                Ok(Some(sc)) => sc,
                Ok(None) => {
                    ctx.log_warn(&format!(
                        "Storage backend '{}' not found for table {}, skipping",
                        storage_id, table_label
                    ));
                    continue;
                },
                Err(e) => {
                    ctx.log_warn(&format!(
                        "Failed to get storage for table {}: {}",
                        table_label, e
                    ));
                    continue;
                },
            };

            let files = match storage_cached
                .list_parquet_files(TableType::User, &table_id, Some(&user_id))
                .await
            {
                Ok(f) => f,
                Err(e) => {
                    ctx.log_warn(&format!(
                        "Failed to list Parquet files for table {}: {}",
                        table_label, e
                    ));
                    continue;
                },
            };

            if files.is_empty() {
                ctx.log_debug(&format!("No Parquet files for table {}, skipping", table_label));
                continue;
            }

            for filename in &files {
                let get_result = match storage_cached
                    .get(TableType::User, &table_id, Some(&user_id), filename)
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        ctx.log_warn(&format!(
                            "Failed to read '{}' from table {}: {}",
                            filename, table_label, e
                        ));
                        continue;
                    },
                };

                tx.send(ExportChunk {
                    namespace_id: table_def.namespace_id.as_str().to_string(),
                    table_name: table_def.table_name.as_str().to_string(),
                    file_name: filename.clone(),
                    data: get_result.data.to_vec(),
                })
                .await
                .map_err(|_| {
                    KalamDbError::InvalidOperation(
                        "user export writer stopped before the archive was finished".to_string(),
                    )
                })?;
            }
        }

        drop(tx);
        let written = writer.await.map_err(|error| {
            KalamDbError::InvalidOperation(format!("user export task failed: {error}"))
        })?;
        let UserDataExportStats {
            raw_bytes: total_bytes,
            file_count: total_files,
            zip_bytes: zip_size,
        } = match written {
            Ok(stats) => stats,
            Err(error) => {
                let _ = fs::remove_file(&zip_path);
                return Err(super::transfer_error(error));
            },
        };

        if total_files == 0 {
            let _ = fs::remove_file(&zip_path);
            return Ok(JobDecision::Completed {
                message: Some("No data found for this user in any table".to_string()),
            });
        }

        ctx.log_info(&format!(
            "Export complete: {} Parquet files, {} raw bytes, ZIP {} bytes written to {}",
            total_files,
            total_bytes,
            zip_size,
            zip_path.display()
        ));

        Ok(JobDecision::Completed {
            message: Some(format!(
                "Exported {} Parquet files ({} bytes) to {}",
                total_files, zip_size, zip_filename
            )),
        })
    }

    async fn execute_leader(
        &self,
        ctx: &JobContext<Self::Params>,
    ) -> Result<JobDecision, KalamDbError> {
        self.execute(ctx).await
    }
}
