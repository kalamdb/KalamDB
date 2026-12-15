use std::collections::HashMap;

use datafusion::arrow::record_batch::RecordBatch;
use kalamdb_commons::{
    conversions::arrow_json_conversion::json_rows_to_arrow_batch,
    ids::{UserTableRowId, VersionId},
    next_storage_key_bytes, pk_bucket_key_from_row, KSerializable, PkBucketKey, StorageKey, UserId,
};
use kalamdb_filestore::spool::FlushSpool;
use kalamdb_store::{EntityStore, IndexedEntityStore};

use super::{cleanup::Cleanup, row_action::RowAction};
use crate::{
    flush::{
        base::{
            helpers::{add_system_columns, FlushVersionRow},
            FlushDedupStats,
        },
        scope_writer::{FlushScopeWriteResult, FlushScopeWriter},
    },
    FlushError, Result,
};

/// A primary key's versions need not be adjacent. Retain only the winning
/// offsets and version metadata in memory, replaying the same encoded snapshot
/// after all winners are known. Never resolve versions independently per batch.
#[derive(Default)]
pub(super) struct FlushWindow {
    payloads: FlushSpool,
    winners: HashMap<PkBucketKey, usize>,
    versions: Vec<(VersionId, RowAction)>,
}

impl FlushWindow {
    pub fn push<K: StorageKey, V: KSerializable + FlushVersionRow + 'static>(
        &mut self,
        store: &IndexedEntityStore<K, V>,
        key: &K,
        version: VersionId,
        bytes: &[u8],
        pk: &str,
        stats: &mut FlushDedupStats,
    ) -> Result<()> {
        if self.versions.last().is_some_and(|(prev, _)| *prev >= version) {
            return Err(FlushError::InvalidOperation("unordered hot row versions".into()));
        }
        let (bucket, deleted) = match store.row_identity(bytes, pk, version)? {
            Some(identity) => identity,
            None => {
                let row = store.deserialize(key, bytes)?;
                (pk_bucket_key_from_row(row.fields(), pk, version), row.is_deleted())
            },
        };
        self.payloads.push(bytes)?;
        if let Some(old) = self.winners.insert(bucket, self.versions.len()) {
            self.versions[old].1 = RowAction::Remove;
        }
        let action = if deleted {
            RowAction::Tombstone
        } else {
            RowAction::Publish
        };
        self.versions.push((version, action));
        stats.rows_before_dedup += 1;
        stats.deleted_count += usize::from(deleted);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn finish<K: StorageKey, V: KSerializable + FlushVersionRow + 'static>(
        mut self,
        store: &IndexedEntityStore<K, V>,
        key_for: impl Fn(VersionId) -> K,
        writer: &FlushScopeWriter<'_>,
        user_id: Option<&UserId>,
        pk: &str,
        retain: bool,
        chunk_rows: usize,
        stats: &mut FlushDedupStats,
    ) -> Result<Option<FlushScopeWriteResult>> {
        stats.rows_after_dedup += self.winners.len();
        let mut mask = None;
        let mut live = 0;
        for (bucket, offset) in self.winners {
            let action = &mut self.versions[offset].1;
            if *action == RowAction::Tombstone {
                stats.tombstones_filtered += 1;
                let preserve = retain
                    || mask.get_or_insert_with(|| writer.cold_mask(user_id, pk)).preserves(&bucket);
                *action = if preserve {
                    RowAction::Preserve
                } else {
                    RowAction::Remove
                };
            } else if retain {
                *action = RowAction::Preserve;
            } else {
                live += 1;
            }
        }
        drop(mask);
        let mut published = self
            .versions
            .iter()
            .filter(|(_, action)| *action == RowAction::Publish)
            .map(|(version, _)| *version);
        let range = published.next().map(|min| (min, published.next_back().unwrap_or(min)));
        let outcome = (|| -> Result<Option<FlushScopeWriteResult>> {
            let cleanup = std::cell::RefCell::new(Cleanup::default());
            let mut reader = self.payloads.into_reader()?;
            let mut bytes = Vec::new();
            let last_version = self.versions.last().map(|(version, _)| *version);
            let mut versions = self.versions.into_iter();
            let mut next_batch = || -> Result<Option<RecordBatch>> {
                let mut rows = Vec::new();
                let mut size = 0;
                for (version, action) in versions.by_ref() {
                    FlushSpool::read_record(&mut reader, &mut bytes)?;
                    if action == RowAction::Preserve {
                        continue;
                    }
                    let key = key_for(version);
                    let row = store.deserialize(&key, &bytes)?;
                    cleanup.borrow_mut().stage(store, &key, &row)?;
                    if action == RowAction::Publish {
                        size += bytes.len();
                        rows.push(add_system_columns(row.into_fields(), version.as_i64(), false));
                        if rows.len() >= chunk_rows.min(4096) || size >= 4 * 1024 * 1024 {
                            break;
                        }
                    }
                }
                if rows.is_empty() {
                    return Ok(None);
                }
                json_rows_to_arrow_batch(writer.schema(), rows)
                    .map(Some)
                    .map_err(FlushError::Arrow)
            };
            let batches = std::iter::from_fn(move || next_batch().transpose());
            let result = if let Some((min, max)) = range {
                Some(writer.write_scope(user_id, live, min, max, batches, || {
                    cleanup.borrow_mut().prepare()
                })?)
            } else {
                // Drain superseded versions even when no Parquet file is needed.
                for batch in batches {
                    batch?;
                }
                cleanup.borrow_mut().prepare()?;
                None
            };
            // Never remove hot versions before publication and the scope hook.
            let mut cleanup = cleanup.into_inner();
            if let Err(err) = cleanup.apply(store) {
                log::error!("Flush cleanup failed: {err}");
                let retry = cleanup.rewind().and_then(|()| cleanup.apply(store));
                if let Err(retry_err) = retry {
                    if result.is_some() {
                        // The segment is already published. Keep that result and
                        // leave remaining hot rows for a later cleanup attempt.
                        log::error!(
                            "Flush cleanup retry failed after the segment was committed: {retry_err}"
                        );
                        if let Err(mark_err) = writer.mark_pending(user_id) {
                            log::error!(
                                "Could not requeue pending cleanup after flush: {mark_err}"
                            );
                        }
                    } else {
                        return Err(retry_err);
                    }
                }
            }
            if result.is_none() {
                writer.note_retained_hot(user_id);
            } else if let Some(last) = last_version {
                // A write between snapshot creation and mark_syncing can have
                // observed the previous PendingWrite flag. Re-arm that scope
                // if newer data was already present when we published.
                let follow_up = (|| -> Result<()> {
                    let start = next_storage_key_bytes(&key_for(last).storage_key());
                    let prefix = user_id.map(UserTableRowId::user_prefix);
                    let mut newer = store.backend().scan(
                        &store.partition(),
                        prefix.as_deref(),
                        Some(&start),
                        Some(1),
                    )?;
                    if newer.next().transpose()?.is_some() {
                        writer.mark_pending(user_id)?;
                    }
                    Ok(())
                })();
                if let Err(err) = follow_up {
                    log::error!(
                        "Flush follow-up check failed after the segment was committed: {err}"
                    );
                    if let Err(mark_err) = writer.mark_pending(user_id) {
                        log::error!(
                            "Could not requeue pending writes after flush follow-up failure: {mark_err}"
                        );
                    }
                }
            }
            Ok(result)
        })();
        if outcome.is_err() {
            if let Err(err) = writer.mark_pending(user_id) {
                log::error!("Could not requeue failed flush: {err}");
            }
        }
        outcome
    }
}
