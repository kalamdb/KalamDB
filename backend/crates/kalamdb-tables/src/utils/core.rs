use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock, Weak},
};

use datafusion::{arrow::datatypes::SchemaRef, logical_expr::Expr};
use kalamdb_commons::{
    schemas::{TableDefinition, TableType},
    websocket::ChangeNotification,
    TableId,
};
use kalamdb_filestore::StorageRegistry;
use kalamdb_store::StorageError;
use kalamdb_system::{
    ClusterCoordinator as ClusterCoordinatorTrait, ManifestCacheEntry,
    ManifestService as ManifestServiceTrait, NotificationService as NotificationServiceTrait,
    SchemaRegistry as SchemaRegistryTrait, TablePoliciesTableProvider,
    TopicPublisher as TopicPublisherTrait,
};
use kalamdb_transactions::CommitSequenceSource;

use crate::{
    error::KalamDbError,
    row_codec::{
        empty_storage_schema, storage_schema_for_table, storage_schema_for_table_versions,
        storage_schema_for_table_with_arrow,
    },
};

/// Combined services struct shared across all table providers.
///
/// All table providers need the same set of services. Wrapping them in a single
/// `Arc<TableServices>` avoids 6 individual `Arc` clones per provider, reducing
/// per-table memory overhead significantly.
pub struct TableServices {
    /// Schema registry for table metadata and Arrow schema caching
    pub schema_registry: Arc<dyn SchemaRegistryTrait<Error = KalamDbError>>,

    /// System columns service for _seq and _deleted management
    pub system_columns: Arc<kalamdb_system::SystemColumnsService>,

    /// Storage registry for resolving full storage paths (optional)
    pub storage_registry: Option<Arc<StorageRegistry>>,

    /// Manifest service interface (for manifest cache + rebuilds)
    pub manifest_service: Arc<dyn ManifestServiceTrait>,

    /// Live query manager interface (for change notifications)
    pub notification_service: Arc<dyn NotificationServiceTrait<Notification = ChangeNotification>>,

    /// Cluster coordinator for leader checks
    pub cluster_coordinator: Arc<dyn ClusterCoordinatorTrait>,

    /// Commit-sequence source for stamping direct DML writes that bypass the applier fast path.
    pub commit_sequence_source: Arc<dyn CommitSequenceSource>,

    /// Topic publisher for synchronous CDC publishing (optional, None when topics are not
    /// configured)
    pub topic_publisher: Option<Arc<dyn TopicPublisherTrait>>,

    /// Persisted shared-table RLS policy catalog. Missing means subject roles fail closed.
    pub table_policies: Option<Arc<TablePoliciesTableProvider>>,
}

impl TableServices {
    /// Create a new `TableServices` bundle.
    pub fn new(
        schema_registry: Arc<dyn SchemaRegistryTrait<Error = KalamDbError>>,
        system_columns: Arc<kalamdb_system::SystemColumnsService>,
        storage_registry: Option<Arc<StorageRegistry>>,
        manifest_service: Arc<dyn ManifestServiceTrait>,
        notification_service: Arc<dyn NotificationServiceTrait<Notification = ChangeNotification>>,
        cluster_coordinator: Arc<dyn ClusterCoordinatorTrait>,
        commit_sequence_source: Arc<dyn CommitSequenceSource>,
        topic_publisher: Option<Arc<dyn TopicPublisherTrait>>,
    ) -> Self {
        Self {
            schema_registry,
            system_columns,
            storage_registry,
            manifest_service,
            notification_service,
            cluster_coordinator,
            commit_sequence_source,
            topic_publisher,
            table_policies: None,
        }
    }

    pub fn with_table_policies(mut self, table_policies: Arc<TablePoliciesTableProvider>) -> Self {
        self.table_policies = Some(table_policies);
        self
    }
}

/// Shared core state for all table providers
///
/// **Memory Optimization**: All provider types share this core structure,
/// reducing per-table memory footprint from 3× allocation to 1× allocation.
/// Services are bundled into a single `Arc<TableServices>` to further
/// reduce Arc overhead.
///
/// Also hosts per-table cached fields: schema, primary key name/id, column defaults,
/// and a precomputed set of non-nullable column names for fast constraint checks.
pub struct TableProviderCore {
    /// Complete table definition (contains namespace_id, table_name, table_type, columns, etc.)
    table_def: Arc<TableDefinition>,

    /// Cached TableId (constructed from namespace_id + table_name for O(1) access)
    table_id: TableId,

    /// Bundled services (schema_registry, system_columns, manifest, notifications, etc.)
    pub services: Arc<TableServices>,

    /// Only the last successfully checked allocation. Eviction can still free
    /// the manifest and its segment metadata.
    validated_manifest: RwLock<Weak<ManifestCacheEntry>>,

    /// Cached primary key field name (O(1) access)
    primary_key_field_name: String,

    /// Cached primary key column_id (O(1) access, avoids O(n) column scan)
    primary_key_column_id: u64,

    /// Cached flag: is PK auto-increment? (avoids repeated column iteration)
    is_auto_increment_pk: bool,

    /// Cached Arrow schema (prevents panics if table is dropped while provider is in use)
    schema: SchemaRef,

    /// Cached ordinal storage schema for selected-column KOBJ decode.
    storage_schema: Arc<kalamdb_serialization::StorageSchema>,

    /// DataFusion column defaults used by INSERT planning.
    column_defaults: HashMap<String, Expr>,

    /// Precomputed set of non-nullable column names for fast NOT NULL constraint checks.
    non_null_columns: HashSet<String>,
}

impl TableProviderCore {
    /// Create new core with required services and table definition
    pub fn new(
        table_def: Arc<TableDefinition>,
        services: Arc<TableServices>,
        primary_key_field_name: String,
        schema: SchemaRef,
        column_defaults: HashMap<String, Expr>,
    ) -> Self {
        use kalamdb_commons::constants::SystemColumnNames;

        // Precompute non-nullable columns from the schema.
        // Exclude system columns (_seq, _deleted) because they are auto-generated
        // during INSERT and should not be validated against user-provided data.
        let non_null_columns: HashSet<String> = schema
            .fields()
            .iter()
            .filter(|f| !f.is_nullable() && !SystemColumnNames::is_system_column(f.name()))
            .map(|f| f.name().clone())
            .collect();

        // Find PK column (O(n) once at construction, then O(1) access for all derived values)
        let pk_column = table_def.storage_key_column();

        // Extract primary key column_id
        let primary_key_column_id = pk_column.map(|c| c.column_id).unwrap_or(0);

        // Check if PK is auto-increment (AUTO_INCREMENT or SNOWFLAKE_ID function)
        let is_auto_increment_pk = if let Some(pk_col) = pk_column {
            pk_col
                .default_value
                .as_routine_call()
                .is_some_and(|call| call.is_id_generator_default())
        } else {
            // No PK column means no uniqueness constraint to check
            true
        };

        // Cache TableId (constructed once, then O(1) access)
        let table_id = table_def.table_id();

        let storage_schema =
            storage_schema_for_table_with_arrow(table_def.as_ref(), schema.as_ref())
                .or_else(|_| storage_schema_for_table(table_def.as_ref()))
                .unwrap_or_else(|_| empty_storage_schema());

        Self {
            table_def,
            table_id,
            services,
            validated_manifest: RwLock::new(Weak::new()),
            primary_key_field_name,
            primary_key_column_id,
            is_auto_increment_pk,
            schema,
            storage_schema,
            column_defaults,
            non_null_columns,
        }
    }

    /// The manifest service publishes a new Arc on every replacement. A weak
    /// reference prevents address reuse, even after the old entry is evicted.
    pub(super) fn validate_cached_manifest(
        &self,
        entry: &Arc<ManifestCacheEntry>,
    ) -> Result<(), StorageError> {
        if self
            .validated_manifest
            .read()
            .is_ok_and(|last| last.as_ptr() == Arc::as_ptr(entry))
        {
            return Ok(());
        }
        // Never hold a lock across validation or cache a failed check.
        self.services.manifest_service.validate_manifest(&entry.manifest)?;
        if let Ok(mut last) = self.validated_manifest.write() {
            *last = Arc::downgrade(entry);
        }
        Ok(())
    }

    // ===========================
    // Delegating accessors for backward compatibility
    // ===========================

    /// Schema registry accessor
    pub fn schema_registry(&self) -> &Arc<dyn SchemaRegistryTrait<Error = KalamDbError>> {
        &self.services.schema_registry
    }

    /// System columns service accessor
    pub fn system_columns(&self) -> &Arc<kalamdb_system::SystemColumnsService> {
        &self.services.system_columns
    }

    /// Storage registry accessor
    pub fn storage_registry(&self) -> &Option<Arc<StorageRegistry>> {
        &self.services.storage_registry
    }

    /// ManifestService accessor
    pub fn manifest_service(&self) -> &Arc<dyn ManifestServiceTrait> {
        &self.services.manifest_service
    }

    /// NotificationService accessor
    pub fn notification_service(
        &self,
    ) -> &Arc<dyn NotificationServiceTrait<Notification = ChangeNotification>> {
        &self.services.notification_service
    }

    /// Cluster coordinator accessor
    pub fn cluster_coordinator(&self) -> &Arc<dyn ClusterCoordinatorTrait> {
        &self.services.cluster_coordinator
    }

    /// Commit sequence source accessor.
    pub fn commit_sequence_source(&self) -> &Arc<dyn CommitSequenceSource> {
        &self.services.commit_sequence_source
    }

    /// Table definition accessor
    pub fn table_def(&self) -> &Arc<TableDefinition> {
        &self.table_def
    }

    /// TableId accessor (constructed from namespace_id and table_name)
    pub fn table_id(&self) -> &TableId {
        &self.table_id
    }

    /// Cached Arrow schema
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Cached Arrow schema (cloned Arc)
    pub fn schema_ref(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Cached ordinal storage schema for selected-column row decode.
    pub fn storage_schema(&self) -> &Arc<kalamdb_serialization::StorageSchema> {
        &self.storage_schema
    }

    /// Register layouts for rows written before the current `schema_version`.
    ///
    /// Decoding a v2 body uses `layout_for_version`. A schema built from only the
    /// latest definition cannot place a dropped column's old slot.
    pub fn with_historical_definitions(mut self, versions: &[TableDefinition]) -> Self {
        if versions.is_empty() {
            return self;
        }
        let current_version = self.table_def.schema_version;
        if versions.last().is_some_and(|latest| latest.schema_version == current_version) {
            if let Ok(schema) =
                storage_schema_for_table_versions(versions, Some(self.schema.as_ref()))
            {
                self.storage_schema = schema;
                return self;
            }
        }
        let Ok(current_version) = u16::try_from(current_version) else {
            return self;
        };
        let mut schema = (*self.storage_schema).clone();
        for prior in versions {
            let Ok(version) = u16::try_from(prior.schema_version) else {
                continue;
            };
            if version == current_version {
                continue;
            }
            let Ok(prior_schema) = storage_schema_for_table(prior) else {
                continue;
            };
            schema.register_historical_version(version, &prior_schema.fields);
        }
        self.storage_schema = Arc::new(schema);
        self
    }

    /// Is PK auto-increment? (O(1), precomputed at construction)
    pub fn is_auto_increment_pk(&self) -> bool {
        self.is_auto_increment_pk
    }

    /// Logical identity for live update and delete events.
    pub(crate) fn notification_key_columns(&self) -> Vec<String> {
        if self.table_def().has_composite_key() {
            self.table_def()
                .get_primary_key_columns()
                .into_iter()
                .map(str::to_owned)
                .collect()
        } else {
            vec![self.primary_key_field_name.clone()]
        }
    }

    pub fn primary_key_field_name(&self) -> &str {
        &self.primary_key_field_name
    }

    /// Primary key column_id accessor (O(1), precomputed at construction)
    pub fn primary_key_column_id(&self) -> u64 {
        self.primary_key_column_id
    }

    /// Column defaults accessor
    pub fn column_defaults(&self) -> &HashMap<String, Expr> {
        &self.column_defaults
    }

    /// Get column default for a specific column
    pub fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.column_defaults.get(column)
    }

    /// Precomputed set of non-nullable column names.
    ///
    /// Use this instead of recomputing from schema on every insert/update.
    pub fn non_null_columns(&self) -> &HashSet<String> {
        &self.non_null_columns
    }

    /// Cloneable TableId handle (for backward compatibility)
    pub fn table_id_arc(&self) -> Arc<TableId> {
        Arc::new(self.table_id.clone())
    }

    /// TableType accessor
    pub fn table_type(&self) -> TableType {
        self.table_def.table_type
    }

    /// Check if any topic routes are configured for this table's ID.
    #[inline]
    pub fn has_topic_routes(&self, table_id: &TableId) -> bool {
        self.services
            .topic_publisher
            .as_ref()
            .is_some_and(|tp| tp.has_topics_for_table(table_id))
    }

    /// Publish a row change to matching topics synchronously.
    ///
    /// In cluster mode, publishing is tied to local apply plus the local topic route cache.
    /// That lets the topic-owning node materialize CDC events for data groups led by
    /// other nodes without requiring a separate async notification queue.
    pub async fn publish_to_topics(
        &self,
        table_id: &TableId,
        op: kalamdb_commons::models::TopicOp,
        row: &kalamdb_commons::models::rows::Row,
        user_id: Option<&kalamdb_commons::models::UserId>,
    ) {
        let topic_pub = match self.services.topic_publisher.as_ref() {
            Some(tp) if tp.has_topics_for_table(table_id) => tp,
            _ => return,
        };

        let topic_pub = Arc::clone(topic_pub);
        let table_id_for_task = table_id.clone();
        let table_id_for_log = table_id.clone();
        let row = row.clone();
        let user_id = user_id.cloned();

        let result = tokio::task::spawn_blocking(move || {
            topic_pub.publish_for_table(&table_id_for_task, op, &row, user_id.as_ref())
        })
        .await;

        match result {
            Ok(Ok(_)) => {},
            Ok(Err(e)) => log::warn!("Topic publish failed for table {}: {}", table_id_for_log, e),
            Err(e) => log::warn!("Topic publish task failed for table {}: {}", table_id_for_log, e),
        }
    }

    /// Publish a batch of row changes to matching topics.
    ///
    /// Uses `publish_batch_for_table` which batches RocksDB writes, reuses JSON
    /// serialization, and acquires partition locks once per partition instead of
    /// once per row — significantly faster than calling `publish_to_topics()` in a loop.
    pub async fn publish_batch_to_topics(
        &self,
        table_id: &TableId,
        op: kalamdb_commons::models::TopicOp,
        rows: &[kalamdb_commons::models::rows::Row],
        user_id: Option<&kalamdb_commons::models::UserId>,
    ) {
        if rows.is_empty() {
            return;
        }

        let topic_pub = match self.services.topic_publisher.as_ref() {
            Some(tp) if tp.has_topics_for_table(table_id) => tp,
            _ => return,
        };

        let topic_pub = Arc::clone(topic_pub);
        let table_id_for_task = table_id.clone();
        let table_id_for_log = table_id.clone();
        let rows = rows.to_vec();
        let user_id = user_id.cloned();

        let result = tokio::task::spawn_blocking(move || {
            topic_pub.publish_batch_for_table(&table_id_for_task, op, &rows, user_id.as_ref())
        })
        .await;

        match result {
            Ok(Ok(_)) => {},
            Ok(Err(e)) => {
                log::warn!("Topic batch publish failed for table {}: {}", table_id_for_log, e)
            },
            Err(e) => {
                log::warn!("Topic batch publish task failed for table {}: {}", table_id_for_log, e)
            },
        }
    }
}
