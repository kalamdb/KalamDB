use std::io::Seek;

use kalamdb_commons::{KSerializable, StorageKey};
use kalamdb_filestore::spool::{FlushSpool, FlushSpoolReader};
use kalamdb_store::{EntityStore, IndexedEntityStore, Operation};

use crate::{flush::base::config::DELETE_BATCH_SIZE, Result};

/// The main key and index keys belong to one immutable row version. Keep them
/// together so a cleanup batch can never delete half of a row's indexes.
#[derive(Default)]
pub(super) struct Cleanup {
    keys: FlushSpool,
    rows: usize,
    prepared: Option<FlushSpoolReader>,
}

impl Cleanup {
    pub fn stage<K: StorageKey, V: KSerializable + 'static>(
        &mut self,
        store: &IndexedEntityStore<K, V>,
        key: &K,
        row: &V,
    ) -> Result<()> {
        self.keys.push(&key.storage_key())?;
        for index in store.indexes() {
            // Only versioned indexes participate, so an empty key is never valid.
            self.keys.push(&index.extract_key(key, row).unwrap_or_default())?;
        }
        self.rows += 1;
        Ok(())
    }

    /// Flush and rewind the cleanup spool so a later tail write cannot fail
    /// after the segment has already been published.
    pub fn prepare(&mut self) -> Result<()> {
        if self.rows == 0 || self.prepared.is_some() {
            return Ok(());
        }
        let keys = std::mem::take(&mut self.keys);
        self.prepared = Some(keys.into_reader()?);
        Ok(())
    }

    pub fn rewind(&mut self) -> Result<()> {
        if let Some(reader) = self.prepared.as_mut() {
            reader.rewind().map_err(kalamdb_filestore::FilestoreError::from)?;
        }
        Ok(())
    }

    pub fn apply<K: StorageKey, V: KSerializable + 'static>(
        &mut self,
        store: &IndexedEntityStore<K, V>,
    ) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let partitions: Vec<_> = std::iter::once(store.partition())
            .chain(store.indexes().iter().map(|index| index.partition()))
            .collect();
        if self.prepared.is_none() {
            let keys = std::mem::take(&mut self.keys);
            self.prepared = Some(keys.into_reader()?);
        }
        let mut reader = self.prepared.as_mut().expect("cleanup spool is prepared");
        let mut operations = Vec::new();
        let mut bytes = 0;
        let mut rows = 0;
        for _ in 0..self.rows {
            for partition in &partitions {
                let mut key = Vec::new();
                FlushSpool::read_record(&mut reader, &mut key)?;
                if !key.is_empty() {
                    bytes += key.len();
                    operations.push(Operation::Delete {
                        partition: partition.clone(),
                        key,
                    });
                }
            }
            rows += 1;
            if rows >= DELETE_BATCH_SIZE || bytes >= 4 * 1024 * 1024 {
                store.commit_operations(std::mem::take(&mut operations))?;
                rows = 0;
                bytes = 0;
            }
        }
        if !operations.is_empty() {
            store.commit_operations(operations)?;
        }
        Ok(())
    }
}
