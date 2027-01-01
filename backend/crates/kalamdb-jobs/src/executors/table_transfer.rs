//! Table export/import job executors.
//!
//! Table export is intentionally Parquet-first: it flushes hot RocksDB rows for the selected
//! table scope, then archives committed Parquet segments plus manifest metadata. Table import only
//! accepts this archive format so copied Parquet files are registered through the manifest service.

use std::{
    collections::HashMap,
    fs,
    sync::{Arc, OnceLock},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use kalamdb_commons::{models::UserId, schemas::TableType, JobId, TableId};
use kalamdb_core::error::KalamDbError;
use kalamdb_store::EntityStore;
use kalamdb_system::{
    providers::jobs::models::JobFilter, JobStatus, JobType, Manifest, SegmentStatus,
};
use kalamdb_transfer::{
    import_segment_filename, is_safe_transfer_id, parse_transfer_user_id,
    validate_table_transfer_scope, StreamingTableExport, TableExportArchiveMetadata,
    TableExportArchiveReader, TableExportSegmentData,
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::sleep,
};

use crate::{
    executors::{flush::FlushParams, JobContext, JobDecision, JobExecutor, JobParams},
    AppContextJobsExt,
};

const FLUSH_WAIT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const FLUSH_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Typed parameters for single-table export operations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableExportParams {
    pub table_id: TableId,
    pub table_type: TableType,
    #[serde(default)]
    pub user_id: Option<String>,
    pub export_id: String,
}

impl JobParams for TableExportParams {
    fn validate(&self) -> Result<(), KalamDbError> {
        validate_table_transfer_scope(self.table_type, self.user_id.as_deref())
            .map_err(super::transfer_error)?;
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

/// Typed parameters for importing a table export archive into one table scope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableImportParams {
    pub table_id: TableId,
    pub table_type: TableType,
    #[serde(default)]
    pub user_id: Option<String>,
    pub import_id: String,
}

impl JobParams for TableImportParams {
    fn validate(&self) -> Result<(), KalamDbError> {
        validate_table_transfer_scope(self.table_type, self.user_id.as_deref())
            .map_err(super::transfer_error)?;
        if self.import_id.is_empty() {
            return Err(KalamDbError::InvalidOperation("import_id cannot be empty".to_string()));
        }
        if !is_safe_transfer_id(&self.import_id) {
            return Err(KalamDbError::InvalidOperation(
                "import_id contains unsafe characters".to_string(),
            ));
        }
        Ok(())
    }
}

pub struct TableExportExecutor;

impl TableExportExecutor {
    pub fn new() -> Self {
        Self
    }
}

pub struct TableImportExecutor {
    slots: OnceLock<Arc<Semaphore>>,
}

impl TableImportExecutor {
    pub fn new() -> Self {
        Self {
            slots: OnceLock::new(),
        }
    }
}

#[async_trait]
impl JobExecutor for TableExportExecutor {
    type Params = TableExportParams;

    fn job_type(&self) -> JobType {
        JobType::TableExport
    }

    fn name(&self) -> &'static str {
        "TableExportExecutor"
    }

    async fn execute(&self, ctx: &JobContext<Self::Params>) -> Result<JobDecision, KalamDbError> {
        let params = ctx.params();
        let target_user_id = parse_transfer_user_id(params.table_type, params.user_id.as_deref())
            .map_err(super::transfer_error)?;
        let table_label = params.table_id.full_name();

        ctx.log_info(&format!(
            "Starting table export for {} (type={}, user_id={:?}, export_id={})",
            table_label,
            params.table_type.as_str(),
            target_user_id.as_ref().map(UserId::as_str),
            params.export_id
        ));

        let schema_registry = ctx.app_ctx.schema_registry();
        let table_def =
            schema_registry.get_table_if_exists(&params.table_id)?.ok_or_else(|| {
                KalamDbError::TableNotFound(format!("Table not found: {}", table_label))
            })?;

        if table_def.table_type != params.table_type {
            return Err(KalamDbError::InvalidOperation(format!(
                "Table {} has type {}, not {}",
                table_label,
                table_def.table_type.as_str(),
                params.table_type.as_str()
            )));
        }

        maybe_flush_table_scope(ctx, &params.table_id, params.table_type, target_user_id.as_ref())
            .await?;

        let storage_id = schema_registry.get_storage_id(&params.table_id)?;
        let storage_cached = ctx
            .app_ctx
            .storage_registry()
            .get_cached(&storage_id)
            .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?
            .ok_or_else(|| {
                KalamDbError::InvalidOperation(format!("Storage '{}' not found", storage_id))
            })?;

        let manifest_entry = ctx
            .app_ctx
            .manifest_service()
            .get_or_load(&params.table_id, target_user_id.as_ref())
            .map_err(|error| {
                KalamDbError::InvalidOperation(format!("Failed to load manifest: {}", error))
            })?;

        let mut export_manifest = manifest_entry
            .map(|entry| entry.manifest.clone())
            .unwrap_or_else(|| Manifest::new(params.table_id.clone(), target_user_id.clone()));
        export_manifest
            .segments
            .retain(|segment| segment.status == SegmentStatus::Committed);

        let metadata = TableExportArchiveMetadata::new(
            params.table_id.clone(),
            params.table_type,
            target_user_id.clone(),
            table_def.as_ref().clone(),
            export_manifest.clone(),
        );

        let exports_dir = ctx.app_ctx.config().storage.exports_dir().join("tables");
        fs::create_dir_all(&exports_dir).map_err(|error| {
            KalamDbError::InvalidOperation(format!(
                "Failed to create table exports directory '{}': {}",
                exports_dir.display(),
                error
            ))
        })?;
        let zip_path = exports_dir.join(format!("{}.zip", params.export_id));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<TableExportSegmentData>(1);
        let zip_path_for_writer = zip_path.clone();
        let writer = tokio::task::spawn_blocking(move || {
            let mut export = StreamingTableExport::create(&zip_path_for_writer)?;
            while let Some(segment) = rx.blocking_recv() {
                export.write_segment(&segment.source_path, &segment.data)?;
            }
            export.finish(metadata)
        });

        let produced = async {
            for segment in &export_manifest.segments {
                let get_result = match storage_cached
                    .get(
                        params.table_type,
                        &params.table_id,
                        target_user_id.as_ref(),
                        &segment.path,
                    )
                    .await
                {
                    Ok(result) => result,
                    Err(error) => {
                        let wrapped = KalamDbError::InvalidOperation(format!(
                            "Failed to read Parquet segment '{}' for {}: {}",
                            segment.path, table_label, error
                        ));
                        if is_missing_parquet_file_error(&wrapped) {
                            ctx.log_warn(&format!(
                                "Skipping missing Parquet segment '{}' for {} during export: {}",
                                segment.path, table_label, error
                            ));
                            continue;
                        }
                        return Err(wrapped);
                    },
                };
                tx.send(TableExportSegmentData {
                    source_path: segment.path.clone(),
                    data: get_result.data.to_vec(),
                })
                .await
                .map_err(|_| {
                    KalamDbError::InvalidOperation(
                        "table export writer stopped before the archive was finished".to_string(),
                    )
                })?;
            }
            Ok(())
        }
        .await;
        drop(tx);
        let written = writer.await.map_err(|error| {
            KalamDbError::InvalidOperation(format!("table export task failed: {error}"))
        })?;
        let zip = match (produced, written) {
            (Ok(()), Ok(stats)) => stats,
            (_, Err(error)) => {
                let _ = fs::remove_file(&zip_path);
                return Err(super::transfer_error(error));
            },
            (Err(error), Ok(_)) => {
                let _ = fs::remove_file(&zip_path);
                return Err(error);
            },
        };
        let zip_size = zip.zip_bytes;

        ctx.log_info(&format!(
            "Table export complete: {} Parquet files, {} raw bytes, ZIP {} bytes written to {}",
            zip.file_count,
            zip.raw_bytes,
            zip_size,
            zip_path.display()
        ));

        Ok(JobDecision::Completed {
            message: Some(format!(
                "Exported {} Parquet files ({} bytes) to {}.zip",
                zip.file_count, zip_size, params.export_id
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

#[async_trait]
impl JobExecutor for TableImportExecutor {
    type Params = TableImportParams;

    fn job_type(&self) -> JobType {
        JobType::TableImport
    }

    fn name(&self) -> &'static str {
        "TableImportExecutor"
    }

    async fn execute(&self, ctx: &JobContext<Self::Params>) -> Result<JobDecision, KalamDbError> {
        let params = ctx.params();
        let target_user_id = parse_transfer_user_id(params.table_type, params.user_id.as_deref())
            .map_err(super::transfer_error)?;
        let table_label = params.table_id.full_name();

        ctx.log_info(&format!(
            "Starting table import into {} (type={}, user_id={:?}, import_id={})",
            table_label,
            params.table_type.as_str(),
            target_user_id.as_ref().map(UserId::as_str),
            params.import_id
        ));

        let schema_registry = ctx.app_ctx.schema_registry();
        let table_def =
            schema_registry.get_table_if_exists(&params.table_id)?.ok_or_else(|| {
                KalamDbError::TableNotFound(format!("Table not found: {}", table_label))
            })?;

        if table_def.table_type != params.table_type {
            return Err(KalamDbError::InvalidOperation(format!(
                "Table {} has type {}, not {}",
                table_label,
                table_def.table_type.as_str(),
                params.table_type.as_str()
            )));
        }

        let limits = ctx.app_ctx.config().security.table_import;
        if !(1..=Semaphore::MAX_PERMITS).contains(&limits.max_concurrent) {
            return Err(KalamDbError::InvalidOperation(format!(
                "security.table_import.max_concurrent = {} must be between 1 and {}",
                limits.max_concurrent,
                Semaphore::MAX_PERMITS
            )));
        }
        let slots = self.slots.get_or_init(|| Arc::new(Semaphore::new(limits.max_concurrent)));
        let permit =
            slots.clone().acquire_owned().await.map_err(|_| {
                KalamDbError::InvalidOperation("Table import executor stopped".into())
            })?;
        let imports_dir = ctx.app_ctx.config().storage.exports_dir().join("imports");
        let zip_path = imports_dir.join(format!("{}.zip", params.import_id));
        let zip_path_for_reader = zip_path.clone();
        let (mut permit, opened) = import_step(permit, move || {
            TableExportArchiveReader::open_with_limits(&zip_path_for_reader, limits)
        })
        .await?;
        let mut reader = opened.map_err(super::transfer_error)?;
        let metadata = reader.metadata().clone();

        if metadata.source_table_type != params.table_type {
            return Err(KalamDbError::InvalidOperation(format!(
                "Exported table type {} cannot be imported into {} table {}",
                metadata.source_table_type.as_str(),
                params.table_type.as_str(),
                table_label
            )));
        }

        if metadata.table_definition.columns != table_def.columns {
            return Err(KalamDbError::InvalidOperation(format!(
                "Exported schema does not match target table {}",
                table_label
            )));
        }

        let source_segments_by_path = metadata
            .manifest
            .segments
            .iter()
            .filter(|segment| segment.status == SegmentStatus::Committed)
            .map(|segment| (segment.path.clone(), segment.clone()))
            .collect::<HashMap<_, _>>();

        let storage_id = schema_registry.get_storage_id(&params.table_id)?;
        let storage_cached = ctx
            .app_ctx
            .storage_registry()
            .get_cached(&storage_id)
            .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?
            .ok_or_else(|| {
                KalamDbError::InvalidOperation(format!("Storage '{}' not found", storage_id))
            })?;

        let mut imported_segments = Vec::new();
        let mut total_bytes = 0usize;
        let mut file_count = 0usize;

        loop {
            let (slot, (returned, next)) = import_step(permit, move || {
                let next = reader.read_next_file();
                (reader, next)
            })
            .await?;
            permit = slot;
            reader = returned;
            let Some(file) = next.map_err(super::transfer_error)? else {
                break;
            };
            let index = file_count;
            file_count += 1;
            let data_len = file.data.len();
            let target_filename =
                import_segment_filename(&params.import_id, index, &file.metadata.source_path);
            storage_cached
                .put(
                    params.table_type,
                    &params.table_id,
                    target_user_id.as_ref(),
                    &target_filename,
                    Bytes::from(file.data),
                )
                .await
                .map_err(|error| {
                    KalamDbError::InvalidOperation(format!(
                        "Failed to store imported Parquet segment '{}' for {}: {}",
                        target_filename, table_label, error
                    ))
                })?;

            let mut segment = source_segments_by_path
                .get(&file.metadata.source_path)
                .cloned()
                .ok_or_else(|| {
                    KalamDbError::InvalidOperation(format!(
                        "Export metadata has no committed manifest segment for '{}'",
                        file.metadata.source_path
                    ))
                })?;
            segment.id =
                format!("import-{}-{:05}-{}", params.import_id, index, uuid::Uuid::new_v4());
            segment.path = target_filename;
            segment.schema_version = table_def.schema_version;
            segment.size_bytes = data_len as u64;
            segment.status = SegmentStatus::Committed;
            imported_segments.push(segment);
            total_bytes += data_len;
        }

        if imported_segments.is_empty() {
            return Ok(JobDecision::Completed {
                message: Some(format!(
                    "No Parquet files found in import archive for {}",
                    table_label
                )),
            });
        }

        let manifest_service = ctx.app_ctx.manifest_service();
        let mut target_manifest = manifest_service
            .ensure_manifest_initialized(&params.table_id, target_user_id.as_ref())
            .map_err(|error| {
                KalamDbError::InvalidOperation(format!("Failed to load target manifest: {}", error))
            })?;
        target_manifest.table_id = params.table_id.clone();
        target_manifest.user_id = target_user_id.clone();
        for segment in imported_segments {
            target_manifest.add_segment(segment);
        }
        manifest_service
            .persist_manifest(&params.table_id, target_user_id.as_ref(), &target_manifest)
            .map_err(|error| {
                KalamDbError::InvalidOperation(format!(
                    "Failed to persist target manifest: {}",
                    error
                ))
            })?;

        if let Err(error) = fs::remove_file(&zip_path) {
            ctx.log_warn(&format!(
                "Imported data successfully, but failed to remove staged ZIP '{}': {}",
                zip_path.display(),
                error
            ));
        }

        Ok(JobDecision::Completed {
            message: Some(format!(
                "Imported {} Parquet files ({} bytes) into {}",
                file_count, total_bytes, table_label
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

async fn maybe_flush_table_scope(
    ctx: &JobContext<TableExportParams>,
    table_id: &TableId,
    table_type: TableType,
    user_id: Option<&UserId>,
) -> Result<(), KalamDbError> {
    let has_user_hot_rows = if table_type == TableType::User {
        user_id.map(|uid| user_table_has_hot_rows(ctx, table_id, uid)).unwrap_or(true)
    } else {
        true
    };

    if !has_user_hot_rows {
        ctx.log_debug("Selected user scope has no RocksDB rows; copying existing Parquet data");
        return Ok(());
    }

    let job_manager = ctx.app_ctx.job_manager();
    let flush_params = FlushParams {
        table_id: table_id.clone(),
        table_type,
        flush_threshold: None,
    };
    let flush_key = format!("table-export-flush:{}:{}", table_id, table_type.as_str());

    let mut flush_job: Option<JobId> = None;
    match job_manager
        .create_job_typed(JobType::Flush, flush_params, Some(flush_key.clone()), None)
        .await
    {
        Ok(job_id) => {
            ctx.log_debug(&format!("Submitted flush job {} for {}", job_id, table_id.full_name()));
            flush_job = Some(job_id);
        },
        Err(KalamDbError::IdempotentConflict(_)) => {
            ctx.log_debug(
                "A matching flush job is already active; proceeding after existing data is \
                 available",
            );
            flush_job = find_active_flush_job(&job_manager, &flush_key).await?;
        },
        Err(KalamDbError::Other(ref message))
            if message.contains("pre-validation returned false") =>
        {
            ctx.log_debug("No hot rows need flushing before table export");
        },
        Err(error) => return Err(error),
    }

    if let Some(job_id) = flush_job {
        wait_for_flush_job(ctx, &job_id).await?;
    }

    Ok(())
}

async fn find_active_flush_job(
    job_manager: &crate::jobs_manager::JobsManager,
    idempotency_key: &str,
) -> Result<Option<JobId>, KalamDbError> {
    let filter = JobFilter {
        job_type: Some(JobType::Flush),
        idempotency_key: Some(idempotency_key.to_string()),
        ..Default::default()
    };

    Ok(job_manager
        .list_jobs(filter)
        .await?
        .into_iter()
        .find(|job| {
            matches!(
                job.status,
                JobStatus::New | JobStatus::Queued | JobStatus::Running | JobStatus::Retrying
            )
        })
        .map(|job| job.job_id))
}

async fn wait_for_flush_job(
    ctx: &JobContext<TableExportParams>,
    job_id: &JobId,
) -> Result<(), KalamDbError> {
    let job_manager = ctx.app_ctx.job_manager();
    let deadline = tokio::time::Instant::now() + FLUSH_WAIT_TIMEOUT;

    loop {
        if tokio::time::Instant::now() >= deadline {
            ctx.log_warn(&format!(
                "Timed out waiting for flush job {}; proceeding with available Parquet data",
                job_id
            ));
            return Ok(());
        }

        match job_manager.get_job(job_id).await? {
            Some(job) => {
                if matches!(
                    job.status,
                    JobStatus::Completed
                        | JobStatus::Failed
                        | JobStatus::Cancelled
                        | JobStatus::Skipped
                ) {
                    if job.status != JobStatus::Completed && job.status != JobStatus::Skipped {
                        ctx.log_warn(&format!(
                            "Flush job {} finished with status {}; export will copy available data",
                            job_id, job.status
                        ));
                    }
                    return Ok(());
                }
            },
            None => return Ok(()),
        }

        sleep(FLUSH_POLL_INTERVAL).await;
    }
}

fn user_table_has_hot_rows(
    ctx: &JobContext<TableExportParams>,
    table_id: &TableId,
    user_id: &UserId,
) -> bool {
    let Some(provider_arc) = ctx.app_ctx.schema_registry().get_kalam_provider(table_id) else {
        return false;
    };
    let Some(store) = provider_arc.user_store() else {
        return true;
    };
    let user_prefix = kalamdb_commons::ids::UserTableRowId::user_prefix(user_id);
    let partition = store.partition();
    store
        .backend()
        .scan(&partition, Some(&user_prefix), None, Some(1))
        .map(|mut iter| iter.next().is_some())
        .unwrap_or(true)
}

impl Default for TableExportExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for TableImportExecutor {
    fn default() -> Self {
        Self::new()
    }
}

fn is_missing_parquet_file_error(err: &KalamDbError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("not found")
        && (msg.contains("object at location")
            || msg.contains("no such file or directory")
            || msg.contains("failed to open parquet stream")
            || msg.contains("/batch-"))
}

/// The blocking task owns the slot even if a timeout drops the job future.
async fn import_step<T: Send + 'static>(
    permit: OwnedSemaphorePermit,
    step: impl FnOnce() -> T + Send + 'static,
) -> Result<(OwnedSemaphorePermit, T), KalamDbError> {
    tokio::task::spawn_blocking(move || (permit, step())).await.map_err(|error| {
        KalamDbError::InvalidOperation(format!("table import task failed: {error}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn import_slot_outlives_cancelled_job_until_blocking_step_returns() {
        let slots = Arc::new(Semaphore::new(1));
        let permit = slots.clone().acquire_owned().await.unwrap();
        let (started, ready) = oneshot::channel();
        let (finish, blocked) = oneshot::channel();
        let job = tokio::spawn(import_step(permit, move || {
            started.send(()).unwrap();
            blocked.blocking_recv().unwrap();
        }));
        ready.await.unwrap();
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        let occupied = slots.try_acquire().is_err();
        finish.send(()).unwrap();
        assert!(occupied);
        let _returned = tokio::time::timeout(Duration::from_secs(2), slots.acquire())
            .await
            .unwrap()
            .unwrap();
    }
}
