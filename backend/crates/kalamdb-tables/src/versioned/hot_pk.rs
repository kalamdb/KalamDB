use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::Arc,
};

use datafusion::{arrow::datatypes::SchemaRef, scalar::ScalarValue};
use kalamdb_commons::{
    ids::VersionId, models::rows::Row, scalar_to_pk_string, websocket::ChangeNotification,
    KSerializable, StorageKey, TableId, UserId,
};
use kalamdb_store::{
    entity_store::EntityStore, storage_trait::Operation, IndexedEntityStore, StorageError,
};

use crate::{
    error::KalamDbError, error_extensions::KalamDbResultExt, utils::core::TableProviderCore,
};

/// One hot primary-key lookup: the current row, its delete tombstone, or a miss.
pub(crate) enum HotPkLookup<K, V> {
    Live(K, V),
    Tombstoned(K, V),
    Missing,
}

/// Classify the newest hot index hit. One lookup decides live, deleted, or absent.
pub(crate) fn classify_hot_pk<K, V>(
    entry: Option<(K, V)>,
    deleted: impl FnOnce(&V) -> bool,
) -> HotPkLookup<K, V> {
    match entry {
        Some((key, row)) if deleted(&row) => HotPkLookup::Tombstoned(key, row),
        Some((key, row)) => HotPkLookup::Live(key, row),
        None => HotPkLookup::Missing,
    }
}

/// Hot primary-key state seen while inserting a non-generated key.
pub(crate) enum InsertPredecessor<K, V> {
    Tombstone(K, V),
    Missing,
}

/// A live hot row is a uniqueness error. A tombstone is returned for replacement.
pub(crate) fn hot_insert_predecessor<K, V>(
    store: &IndexedEntityStore<K, V>,
    prefix: &[u8],
    pk_str: &str,
    pk_name: &str,
) -> Result<InsertPredecessor<K, V>, KalamDbError>
where
    K: StorageKey,
    V: KSerializable + 'static,
{
    let mut result = InsertPredecessor::Missing;
    let mut duplicate = false;
    store
        .visit_latest_payloads_by_index_prefixes(0, &[prefix], |_, key, bytes| {
            if let Some(row) = insert_tombstone(store, &key, bytes)? {
                result = InsertPredecessor::Tombstone(key, row);
            } else {
                duplicate = true;
            }
            Ok(())
        })
        .into_kalamdb_error("PK index scan failed")?;
    if duplicate {
        return Err(pk_already_exists(pk_str, pk_name, Some("hot storage")));
    }
    Ok(result)
}

/// A live predecessor is a duplicate. Only decode a complete tombstone
/// when the insert needs its old index keys for atomic replacement.
fn insert_tombstone<K: StorageKey, V: KSerializable + 'static>(
    store: &IndexedEntityStore<K, V>,
    key: &K,
    bytes: &[u8],
) -> Result<Option<V>, StorageError> {
    match store.row_deleted_flag(bytes)? {
        Some(false) => Ok(None),
        Some(true) => {
            let row = store.decode_entity(key, bytes)?;
            kalamdb_observability::dml_stage::record_baseline_decode();
            Ok(Some(row))
        },
        None => Err(StorageError::Other(
            "row codec cannot report a tombstone without a full decode".into(),
        )),
    }
}

pub(crate) async fn write_replaced_row<K, V>(
    store: &IndexedEntityStore<K, V>,
    previous: Option<(K, V)>,
    row_key: K,
    entity: V,
    error_context: &str,
) -> Result<(), KalamDbError>
where
    K: StorageKey + Clone + Send + Sync + 'static,
    V: KSerializable + Clone + Send + Sync + 'static,
{
    let written = if previous.is_some() {
        store.replace_async(previous, row_key, entity).await
    } else {
        store.insert_async(row_key, entity).await
    };
    written.map_err(|error| KalamDbError::InvalidOperation(format!("{error_context}: {error}")))
}

pub(crate) async fn hot_row_or_else<V, Fut>(
    hot: Option<V>,
    cold: Fut,
    missing: &'static str,
) -> Result<V, KalamDbError>
where
    Fut: Future<Output = Result<Option<V>, KalamDbError>>,
{
    if let Some(row) = hot {
        return Ok(row);
    }
    cold.await?.ok_or_else(|| KalamDbError::NotFound(missing.to_string()))
}

pub(crate) fn pk_column_scalar(
    schema: &SchemaRef,
    pk_name: &str,
    pk_value: &str,
) -> Result<ScalarValue, KalamDbError> {
    let pk_field = schema.field_with_name(pk_name).map_err(|error| {
        KalamDbError::InvalidOperation(format!("PK column lookup failed: {error}"))
    })?;
    kalamdb_commons::conversions::parse_string_as_scalar(pk_value, pk_field.data_type())
        .map_err(KalamDbError::InvalidOperation)
}

pub(crate) fn live_indexed_row<K, V>(
    entry: Option<(K, V)>,
    deleted: impl FnOnce(&V) -> bool,
) -> Option<(K, V)> {
    entry.and_then(|(key, row)| {
        if deleted(&row) {
            None
        } else {
            Some((key, row))
        }
    })
}

pub(crate) async fn patch_stored_row<K, V>(
    store: &IndexedEntityStore<K, V>,
    row_key: &K,
    missing_label: impl std::fmt::Display,
) -> Result<(), KalamDbError>
where
    K: StorageKey + Clone + Send + Sync + 'static,
    V: KSerializable + Clone + Send + Sync + 'static,
{
    let row = store
        .get(row_key)
        .into_kalamdb_error("Failed to load row for commit_seq patch")?
        .ok_or_else(|| {
            KalamDbError::NotFound(format!(
                "row '{missing_label}' not found while patching commit_seq"
            ))
        })?;
    store.insert_async(row_key.clone(), row).await.map_err(|error| {
        KalamDbError::InvalidOperation(format!("Failed to patch commit_seq: {error}"))
    })
}

pub(crate) fn insert_pk_parts<'a>(
    auto_increment: bool,
    row: &'a Row,
    pk_name: &str,
) -> Result<Option<(&'a ScalarValue, String)>, KalamDbError> {
    if auto_increment {
        return Ok(None);
    }
    let Some(pk_value) = row.get(pk_name) else {
        return Ok(None);
    };
    if matches!(pk_value, ScalarValue::Null) {
        return Ok(None);
    }
    let pk_str = crate::utils::unified_dml::extract_user_pk_value(row, pk_name)?;
    Ok(Some((pk_value, pk_str)))
}

pub(crate) fn pk_text_to_scalar(
    schema: &SchemaRef,
    pk_name: &str,
    pk_value: &str,
) -> Result<ScalarValue, KalamDbError> {
    let pk_field = schema.field_with_name(pk_name).map_err(|error| {
        KalamDbError::InvalidOperation(format!(
            "PK column '{pk_name}' not found in schema: {error}"
        ))
    })?;
    kalamdb_commons::conversions::parse_string_as_scalar(pk_value, pk_field.data_type())
        .map_err(KalamDbError::InvalidOperation)
}

pub(crate) async fn latest_hot_by_prefix<K, V>(
    store: &IndexedEntityStore<K, V>,
    prefix: Vec<u8>,
    storage_ordinals: Option<&[usize]>,
) -> Result<Option<(K, V)>, KalamDbError>
where
    K: StorageKey + Clone + Send + Sync + 'static,
    V: KSerializable + Clone + Send + Sync + 'static,
{
    match storage_ordinals {
        Some(ordinals) => store
            .get_latest_by_index_prefix_selected(0, &prefix, ordinals)
            .into_kalamdb_error("PK index scan failed"),
        None => store
            .get_latest_by_index_prefix(0, &prefix)
            .into_kalamdb_error("PK index scan failed"),
    }
}

pub(crate) fn mutation_target_from_hot<K, V>(
    lookup: HotPkLookup<K, V>,
    cold: Option<V>,
) -> MutationTarget<K, V> {
    match lookup {
        HotPkLookup::Live(key, row) => MutationTarget::Hot(key, row),
        HotPkLookup::Tombstoned(key, row) => MutationTarget::Tombstoned(key, row),
        HotPkLookup::Missing => match cold {
            Some(row) => MutationTarget::Cold(row),
            None => MutationTarget::Missing,
        },
    }
}

/// Live predecessor for a delete. `None` when the key is missing or already tombstoned.
///
/// The hot key is `Some` when hot storage holds the row. The row itself is moved,
/// not cloned.
pub(crate) fn optional_live_row<K, V>(target: MutationTarget<K, V>) -> Option<(Option<K>, V)> {
    match target {
        MutationTarget::Hot(key, row) => Some((Some(key), row)),
        MutationTarget::Cold(row) => Some((None, row)),
        MutationTarget::Tombstoned(_, _) | MutationTarget::Missing => None,
    }
}

pub(crate) fn mutation_applied<K>(
    result: Result<Option<K>, KalamDbError>,
) -> Result<bool, KalamDbError> {
    match result {
        Ok(Some(_)) => Ok(true),
        Ok(None) | Err(KalamDbError::NotFound(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Build insert or tombstone-replacement operations without calling the backend.
pub(crate) fn append_insert_batch_ops<K, V>(
    store: &IndexedEntityStore<K, V>,
    entries: &[(K, V)],
    replaced_tombstones: &mut HashMap<String, (K, V)>,
    pk_name: &str,
    fields_of: impl Fn(&V) -> &Row,
    operations: &mut Vec<Operation>,
) -> Result<(), KalamDbError>
where
    K: StorageKey + Clone,
    V: KSerializable + Clone + 'static,
{
    if entries.is_empty() {
        return Ok(());
    }
    if replaced_tombstones.is_empty() {
        return store.append_insert_ops(entries, operations).map_err(|error| {
            KalamDbError::InvalidOperation(format!("Failed to batch insert table rows: {error}"))
        });
    }
    for (key, entity) in entries {
        let previous = crate::utils::unified_dml::extract_user_pk_value(fields_of(entity), pk_name)
            .ok()
            .and_then(|pk| replaced_tombstones.remove(&pk));
        append_replaced_row_ops(
            store,
            operations,
            previous,
            key,
            entity,
            "Failed to batch insert table rows",
        )?;
    }
    Ok(())
}

pub(crate) fn append_replaced_row_ops<K, V>(
    store: &IndexedEntityStore<K, V>,
    operations: &mut Vec<Operation>,
    previous: Option<(K, V)>,
    row_key: &K,
    entity: &V,
    error_context: &str,
) -> Result<(), KalamDbError>
where
    K: StorageKey + Clone,
    V: KSerializable + Clone + 'static,
{
    store
        .append_replace_ops(
            operations,
            previous.as_ref().map(|(key, row)| (key, row)),
            row_key,
            entity,
            None,
        )
        .map_err(|error| KalamDbError::InvalidOperation(format!("{error_context}: {error}")))
}

pub(crate) fn required_pk_scalar(row: &Row, pk_name: &str) -> Result<ScalarValue, KalamDbError> {
    row.get(pk_name)
        .cloned()
        .ok_or_else(|| KalamDbError::InvalidOperation(format!("Prior row missing PK {pk_name}")))
}

/// Vector or delete work for one row inside a scope finish.
///
/// Absent when the table has no vector columns. The scope still receives one
/// pending-write mark.
#[derive(Debug, Clone, PartialEq)]
pub enum PlannedScopeFinish {
    Upsert { version: VersionId, row: Row },
    Delete { version: VersionId, pk: String },
}

/// One applied hot mutation, including the prior row for file cleanup.
pub struct DeferredMutation<K> {
    pub key: K,
    pub notification: Option<ChangeNotification>,
    pub prior: Row,
    /// Update payload used to drop replaced file columns. `None` for deletes.
    pub payload: Option<Row>,
}

/// Live row plus the hot key the next version replaces.
///
/// The row is moved. Callers that still need the field map clone that map.
pub(crate) fn require_live_row<K, V>(
    target: MutationTarget<K, V>,
    pk_name: &str,
    pk_value: &str,
) -> Result<(Option<K>, V), KalamDbError> {
    match target {
        MutationTarget::Hot(key, row) => Ok((Some(key), row)),
        MutationTarget::Cold(row) => Ok((None, row)),
        MutationTarget::Tombstoned(_, _) => {
            Err(KalamDbError::NotFound(format!("Row with {pk_name}={pk_value} was deleted")))
        },
        MutationTarget::Missing => Err(KalamDbError::NotFound(format!(
            "Row with {pk_name}={pk_value} not found (checked both hot and cold storage)"
        ))),
    }
}

/// One owned baseline row. The hot key is present only when hot storage has it.
pub(crate) enum LoadedBaseline<K, V> {
    Hot(K, V),
    Cold(V),
}

/// Move a resolved baseline into an update. A tombstone and a miss are errors.
pub(crate) fn take_update_baseline<K, V>(
    baseline: super::AuthoritativeBaseline<K, V>,
    deleted: impl FnOnce(&V) -> bool,
    pk_name: &str,
    pk_value: &str,
) -> Result<LoadedBaseline<K, V>, KalamDbError> {
    match baseline {
        super::AuthoritativeBaseline::Hot { key, row } => {
            if deleted(&row) {
                return Err(KalamDbError::NotFound(format!(
                    "Row with {pk_name}={pk_value} was deleted"
                )));
            }
            Ok(LoadedBaseline::Hot(key, row))
        },
        super::AuthoritativeBaseline::Cold { row } => Ok(LoadedBaseline::Cold(row)),
        super::AuthoritativeBaseline::Missing => Err(KalamDbError::NotFound(format!(
            "Row with {pk_name}={pk_value} not found (checked both hot and cold storage)"
        ))),
    }
}

/// Move a resolved baseline into a delete. A tombstone and a miss delete nothing.
pub(crate) fn take_delete_baseline<K, V>(
    baseline: super::AuthoritativeBaseline<K, V>,
    deleted: impl FnOnce(&V) -> bool,
) -> Option<LoadedBaseline<K, V>> {
    match baseline {
        super::AuthoritativeBaseline::Hot { key, row } => {
            if deleted(&row) {
                None
            } else {
                Some(LoadedBaseline::Hot(key, row))
            }
        },
        super::AuthoritativeBaseline::Cold { row } => Some(LoadedBaseline::Cold(row)),
        super::AuthoritativeBaseline::Missing => None,
    }
}

/// Keep the tombstone key. Insert replacement and version checks use this row.
pub(crate) fn authoritative_baseline<K, V>(
    target: MutationTarget<K, V>,
) -> super::AuthoritativeBaseline<K, V> {
    match target {
        MutationTarget::Hot(key, row) | MutationTarget::Tombstoned(key, row) => {
            super::AuthoritativeBaseline::Hot { key, row }
        },
        MutationTarget::Cold(row) => super::AuthoritativeBaseline::Cold { row },
        MutationTarget::Missing => super::AuthoritativeBaseline::Missing,
    }
}

/// The row an update or delete will rewrite, plus the hot key to drop when one exists.
pub(crate) enum MutationTarget<K, V> {
    /// Live hot row. The key is deleted in the same write as the new version.
    Hot(K, V),
    /// Row exists only in a cold segment. The new hot key has no predecessor.
    Cold(V),
    /// Newest hot row is already a tombstone. The key stays so an insert can replace it.
    Tombstoned(K, V),
    /// Absent from hot and cold storage.
    Missing,
}

/// Hot rows a batch insert must replace, keyed by primary-key text.
pub(crate) struct HotInsertScan<K, V> {
    pub duplicate: Option<String>,
    pub tombstones: HashMap<String, (K, V)>,
}

/// Walk hot primary-key prefixes once.
///
/// A live row is a duplicate. A tombstone is loaded so the insert can delete
/// that key in the same write. An empty prefix is neither.
pub(crate) fn scan_hot_pk_insert<K, V>(
    store: &IndexedEntityStore<K, V>,
    pk_prefixes: &[(String, Vec<u8>)],
) -> Result<HotInsertScan<K, V>, KalamDbError>
where
    K: StorageKey,
    V: KSerializable + 'static,
{
    let mut result = HotInsertScan {
        duplicate: None,
        tombstones: HashMap::new(),
    };
    let mut visit = |position: usize, key: K, bytes: &[u8]| {
        if result.duplicate.is_none() {
            let pk = &pk_prefixes[position].0;
            if let Some(row) = insert_tombstone(store, &key, bytes)? {
                result.tombstones.insert(pk.clone(), (key, row));
            } else {
                result.duplicate = Some(pk.clone());
                result.tombstones.clear();
            }
        }
        Ok(())
    };
    if let [(_, prefix)] = pk_prefixes {
        store.visit_latest_payloads_by_index_prefixes(0, &[prefix], &mut visit)
    } else {
        let prefixes: Vec<_> = pk_prefixes.iter().map(|(_, prefix)| prefix.as_slice()).collect();
        store.visit_latest_payloads_by_index_prefixes(0, &prefixes, &mut visit)
    }
    .into_kalamdb_error("PK index scan failed")?;
    Ok(result)
}

/// Bind PKs directly from either ordinal columns or logical rows. The
/// single-row path needs neither a duplicate set nor a temporary Row.
pub(crate) async fn validate_insert_keys<'a, K, V>(
    store: &Arc<IndexedEntityStore<K, V>>,
    core: &TableProviderCore,
    scope: Option<&UserId>,
    values: impl Iterator<Item = &'a ScalarValue>,
    prefix_for: impl Fn(&ScalarValue) -> Vec<u8>,
) -> Result<HashMap<String, (K, V)>, KalamDbError>
where
    K: StorageKey + Clone + Send + Sync + 'static,
    V: KSerializable + Send + Sync + 'static,
{
    let pk_name = core.primary_key_field_name();
    let mut keys = values.filter(|value| !matches!(value, ScalarValue::Null)).map(|value| {
        let text = scalar_to_pk_string(value).map_err(|_| {
            KalamDbError::InvalidOperation(format!(
                "Primary key column '{pk_name}' has unsupported or NULL value"
            ))
        })?;
        Ok::<_, KalamDbError>((text, prefix_for(value)))
    });
    let Some(first) = keys.next().transpose()? else {
        return Ok(HashMap::new());
    };
    let Some(second) = keys.next().transpose()? else {
        let single = [first];
        let scan = scan_hot_pk_insert(store, &single)?;
        if let Some(duplicate) = scan.duplicate {
            return Err(pk_already_exists(&duplicate, pk_name, Some("hot")));
        }
        if scan.tombstones.is_empty() {
            let keys = std::slice::from_ref(&single[0].0);
            if let Some(duplicate) =
                crate::utils::base::pk_exists_batch_in_cold(core, scope, keys).await?
            {
                return Err(pk_already_exists(&duplicate, pk_name, Some("cold")));
            }
        }
        return Ok(scan.tombstones);
    };
    let mut prefixes = Vec::with_capacity(keys.size_hint().1.unwrap_or(0).saturating_add(2));
    prefixes.extend([first, second]);
    for key in keys {
        prefixes.push(key?);
    }
    let mut seen = HashSet::with_capacity(prefixes.len());
    for (text, _) in &prefixes {
        if !seen.insert(text.as_str()) {
            return Err(KalamDbError::AlreadyExists(format!(
                "Primary key violation: value '{text}' appears multiple times in the insert batch for column '{pk_name}'"
            )));
        }
    }
    drop(seen);
    tombstones_replacing_insert_keys(
        Arc::clone(store),
        core,
        scope,
        pk_name,
        prefixes,
        Some("hot"),
        Some("cold"),
    )
    .await
}

/// Hot tombstones an insert must replace, after rejecting live hot and cold keys.
pub(crate) async fn tombstones_replacing_insert_keys<K, V>(
    store: Arc<IndexedEntityStore<K, V>>,
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    pk_name: &str,
    prefixes: Vec<(String, Vec<u8>)>,
    hot_qualifier: Option<&str>,
    cold_qualifier: Option<&str>,
) -> Result<HashMap<String, (K, V)>, KalamDbError>
where
    K: StorageKey + Clone + Send + Sync + 'static,
    V: KSerializable + Send + Sync + 'static,
{
    if prefixes.is_empty() {
        return Ok(HashMap::new());
    }

    let (hot_scan, prefixes) = if prefixes.len() == 1 {
        (scan_hot_pk_insert(&store, &prefixes)?, prefixes)
    } else {
        tokio::task::spawn_blocking(move || {
            scan_hot_pk_insert(&store, &prefixes).map(|scan| (scan, prefixes))
        })
        .await
        .map_err(|error| {
            KalamDbError::InvalidOperation(format!("spawn_blocking error: {error}"))
        })??
    };

    if let Some(duplicate) = hot_scan.duplicate {
        return Err(pk_already_exists(&duplicate, pk_name, hot_qualifier));
    }

    let mut cold_keys = Vec::with_capacity(prefixes.len());
    for (pk_str, _) in prefixes {
        if !hot_scan.tombstones.contains_key(&pk_str) {
            cold_keys.push(pk_str);
        }
    }
    if !cold_keys.is_empty() {
        if let Some(found_pk) =
            crate::utils::base::pk_exists_batch_in_cold(core, user_id, &cold_keys).await?
        {
            return Err(pk_already_exists(&found_pk, pk_name, cold_qualifier));
        }
    }
    Ok(hot_scan.tombstones)
}

fn pk_already_exists(pk: &str, column: &str, qualifier: Option<&str>) -> KalamDbError {
    match qualifier {
        Some(place) => KalamDbError::AlreadyExists(format!(
            "Primary key violation: value '{pk}' already exists in column '{column}' ({place})"
        )),
        None => KalamDbError::AlreadyExists(format!(
            "Primary key violation: value '{pk}' already exists in column '{column}'"
        )),
    }
}

/// Build an insert notification only when a topic or live subscriber is watching.
pub(crate) fn insert_notification_when_watched(
    watched: bool,
    table_id: TableId,
    row: impl FnOnce() -> Row,
) -> Option<ChangeNotification> {
    if watched {
        Some(ChangeNotification::insert(table_id, row()))
    } else {
        None
    }
}

/// Live update notification. `pk_column` is the primary-key column included in the change.
pub(crate) fn update_notification(
    table_id: TableId,
    old_row: Row,
    new_row: Row,
    pk_column: String,
) -> ChangeNotification {
    ChangeNotification::update(table_id, old_row, new_row, vec![pk_column])
}

/// Build an update notification only when a topic or live subscriber is watching.
pub(crate) fn update_notification_when_watched(
    watched: bool,
    table_id: TableId,
    old_row: impl FnOnce() -> Row,
    new_row: impl FnOnce() -> Row,
    pk_column: String,
) -> Option<ChangeNotification> {
    watched.then(|| update_notification(table_id, old_row(), new_row(), pk_column))
}
