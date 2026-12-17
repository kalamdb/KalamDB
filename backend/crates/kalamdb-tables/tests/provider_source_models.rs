use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{StringArray, UInt64Array},
        datatypes::SchemaRef,
        record_batch::RecordBatch,
    },
    datasource::TableProvider,
    execution::context::SessionContext,
    logical_expr::{col, lit, Expr},
    physical_plan::{collect, displayable},
    scalar::ScalarValue,
};
use kalamdb_commons::{
    constants::SystemColumnNames,
    ids::{StreamTableRowId, UserTableRowId, VersionId},
    models::{
        datatypes::KalamDataType,
        rows::Row,
        schemas::{ColumnDefinition, ScalarIndexDefinition, TableDefinition, TableOptions},
        ColumnId, ReadContext, Role, SchemaId, StorageId, StreamTableRow, TableId, TableName,
    },
    schemas::ColumnDefault,
    websocket::ChangeNotification,
    OperationKind, TableAccess, TableType, TransactionId, UserId,
};
use kalamdb_datafusion_sources::exec::DeferredBatchExec;
use kalamdb_filestore::StorageRegistry;
use kalamdb_session_datafusion::ScanDiagnosticsContext;
use kalamdb_sharding::ShardRouter;
use kalamdb_store::{test_utils::InMemoryBackend, EntityStore, StorageBackend, StorageError};
use kalamdb_system::{
    ClusterCoordinator, Manifest, ManifestCacheEntry, ManifestService, NotificationService,
    SchemaRegistry, SessionUserContext, Storage, StorageType, StoragesTableProvider,
    SystemColumnsService,
};
use kalamdb_tables::{
    new_indexed_shared_table_store, new_indexed_user_table_store, new_stream_table_store,
    storage_schema_for_table, utils::TableServices, KalamTableProvider, SharedTableRow,
    StreamTableEngine, StreamTableStorageMode, StreamTableStoreConfig, TableProviderCore,
    TableRowDml, UserTableRow,
};
use kalamdb_transactions::{
    CommitSequenceSource, StagedMutation, TransactionAccessError, TransactionAccessValidator,
    TransactionMutationSink, TransactionOverlay, TransactionOverlayEntry, TransactionOverlayExec,
    TransactionQueryContext, TransactionQueryExtension,
};
use tempfile::TempDir;

mod explain_scan_helpers;

#[allow(dead_code)]
#[path = "../src/utils/test_backend.rs"]
mod recording_backend;

use explain_scan_helpers::assert_explain_analyze_scan_targets;

fn total_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|batch| batch.num_rows()).sum()
}

fn assert_metric(metrics_text: &str, expected: &str) {
    assert!(
        metrics_text.contains(expected),
        "expected metric '{expected}' in metrics: {metrics_text}"
    );
}

fn row(values: Vec<(&str, ScalarValue)>) -> Row {
    Row::from_vec(values.into_iter().map(|(name, value)| (name.to_string(), value)).collect())
}

#[derive(Debug, Clone)]
struct TestSchemaRegistry {
    table_def: Arc<TableDefinition>,
    schema: SchemaRef,
    storage_id: StorageId,
}

impl TestSchemaRegistry {
    fn new(table_def: Arc<TableDefinition>, schema: SchemaRef, storage_id: StorageId) -> Self {
        Self {
            table_def,
            schema,
            storage_id,
        }
    }
}

impl SchemaRegistry for TestSchemaRegistry {
    type Error = kalamdb_tables::KalamDbError;

    fn get_arrow_schema(&self, table_id: &TableId) -> Result<SchemaRef, Self::Error> {
        if &TableId::from_strings(
            self.table_def.namespace_id.as_str(),
            self.table_def.table_name.as_str(),
        ) == table_id
        {
            Ok(Arc::clone(&self.schema))
        } else {
            Err(kalamdb_tables::KalamDbError::TableNotFound(table_id.to_string()))
        }
    }

    fn get_table_if_exists(
        &self,
        table_id: &TableId,
    ) -> Result<Option<Arc<TableDefinition>>, Self::Error> {
        if &TableId::from_strings(
            self.table_def.namespace_id.as_str(),
            self.table_def.table_name.as_str(),
        ) == table_id
        {
            Ok(Some(Arc::clone(&self.table_def)))
        } else {
            Ok(None)
        }
    }

    fn get_arrow_schema_for_version(
        &self,
        table_id: &TableId,
        _schema_version: u32,
    ) -> Result<SchemaRef, Self::Error> {
        self.get_arrow_schema(table_id)
    }

    fn get_storage_id(&self, _table_id: &TableId) -> Result<StorageId, Self::Error> {
        Ok(self.storage_id.clone())
    }
}

#[derive(Debug, Default)]
struct NoopManifestService;

#[async_trait]
impl ManifestService for NoopManifestService {
    fn get_or_load(
        &self,
        _table_id: &TableId,
        _user_id: Option<&UserId>,
    ) -> Result<Option<Arc<ManifestCacheEntry>>, StorageError> {
        Ok(None)
    }

    async fn get_or_load_async(
        &self,
        _table_id: &TableId,
        _user_id: Option<&UserId>,
    ) -> Result<Option<Arc<ManifestCacheEntry>>, StorageError> {
        Ok(None)
    }

    fn validate_manifest(&self, _manifest: &Manifest) -> Result<(), StorageError> {
        Ok(())
    }

    fn mark_as_stale(
        &self,
        _table_id: &TableId,
        _user_id: Option<&UserId>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn rebuild_manifest(
        &self,
        _table_id: &TableId,
        _user_id: Option<&UserId>,
    ) -> Result<Manifest, StorageError> {
        panic!("rebuild_manifest is unused in provider source-model tests")
    }

    fn mark_pending_write(
        &self,
        _table_id: &TableId,
        _user_id: Option<&UserId>,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn ensure_manifest_initialized(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
    ) -> Result<Manifest, StorageError> {
        Ok(Manifest::new(table_id.clone(), user_id.cloned()))
    }

    fn stage_before_flush(
        &self,
        _table_id: &TableId,
        _user_id: Option<&UserId>,
        _manifest: &Manifest,
    ) -> Result<(), StorageError> {
        Ok(())
    }

    fn get_manifest_user_ids(&self, _table_id: &TableId) -> Result<Vec<UserId>, StorageError> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Default)]
struct NoopNotificationService;

impl NotificationService for NoopNotificationService {
    type Notification = ChangeNotification;

    fn has_subscribers(&self, _user_id: Option<&UserId>, _table_id: &TableId) -> bool {
        false
    }

    fn notify_table_change(
        &self,
        _user_id: Option<UserId>,
        _table_id: TableId,
        _notification: Self::Notification,
    ) {
    }
}

#[derive(Default)]
struct RecordingNotificationService {
    sent: Mutex<Vec<(Option<UserId>, ChangeNotification)>>,
}

impl NotificationService for RecordingNotificationService {
    type Notification = ChangeNotification;

    fn has_subscribers(&self, _user_id: Option<&UserId>, _table_id: &TableId) -> bool {
        true
    }

    fn notify_table_change(
        &self,
        user_id: Option<UserId>,
        _table_id: TableId,
        notification: Self::Notification,
    ) {
        self.sent.lock().expect("notification lock").push((user_id, notification));
    }
}

#[derive(Debug, Default)]
struct NoopClusterCoordinator {
    cluster_mode: bool,
}

#[async_trait]
impl ClusterCoordinator for NoopClusterCoordinator {
    async fn is_cluster_mode(&self) -> bool {
        self.cluster_mode
    }

    async fn is_meta_leader(&self) -> bool {
        true
    }

    async fn meta_leader_addr(&self) -> Option<String> {
        None
    }

    async fn is_leader_for_user(&self, _user_id: &UserId) -> bool {
        true
    }

    async fn is_leader_for_shared(&self, _table_id: &TableId) -> bool {
        true
    }

    async fn leader_addr_for_user(&self, _user_id: &UserId) -> Option<String> {
        None
    }

    async fn leader_addr_for_shared(&self, _table_id: &TableId) -> Option<String> {
        None
    }
}

#[derive(Debug, Default)]
struct TestCommitSequence {
    current: AtomicU64,
}

impl CommitSequenceSource for TestCommitSequence {
    fn frontier(&self, _group_id: kalamdb_sharding::GroupId) -> u64 {
        self.current.load(Ordering::Relaxed)
    }

    fn current_committed(&self) -> u64 {
        self.current.load(Ordering::Relaxed)
    }

    fn allocate_next(&self) -> u64 {
        self.current.fetch_add(1, Ordering::Relaxed) + 1
    }
}

#[derive(Debug, Default)]
struct NoopMutationSink;

impl TransactionMutationSink for NoopMutationSink {
    fn stage_mutation(&self, _mutation: StagedMutation) -> Result<(), TransactionAccessError> {
        Ok(())
    }
}

#[derive(Debug, Default)]
struct AllowAllAccessValidator;

impl TransactionAccessValidator for AllowAllAccessValidator {
    fn validate_table_access(
        &self,
        _transaction_id: &TransactionId,
        _table_id: &TableId,
        _table_type: TableType,
        _user_id: Option<&UserId>,
    ) -> Result<(), TransactionAccessError> {
        Ok(())
    }
}

struct OwnedServices {
    services: Arc<TableServices>,
    schema: SchemaRef,
    _temp_dir: TempDir,
}

fn session_with_role(user_id: &UserId, role: Role) -> SessionContext {
    let mut state = SessionContext::new().state().clone();
    state.config_mut().options_mut().extensions.insert(SessionUserContext::new(
        user_id.clone(),
        role,
        ReadContext::Internal,
    ));
    SessionContext::new_with_state(state)
}

fn session_with_user(user_id: &UserId) -> SessionContext {
    session_with_role(user_id, Role::Dba)
}

fn session_with_scan_diagnostics(user_id: &UserId) -> SessionContext {
    let mut state = session_with_user(user_id).state().clone();
    state
        .config_mut()
        .options_mut()
        .extensions
        .insert(ScanDiagnosticsContext::enabled());
    SessionContext::new_with_state(state)
}

fn session_with_transaction(
    user_id: &UserId,
    tx_context: TransactionQueryContext,
) -> SessionContext {
    let mut state = session_with_user(user_id).state().clone();
    state
        .config_mut()
        .options_mut()
        .extensions
        .insert(TransactionQueryExtension::new(tx_context));
    SessionContext::new_with_state(state)
}

fn build_storage_registry(
    backend: Arc<dyn StorageBackend>,
    temp_dir: &TempDir,
) -> Arc<StorageRegistry> {
    let storages_provider = Arc::new(StoragesTableProvider::new(backend));
    let base_directory = temp_dir.path().to_string_lossy().into_owned();
    storages_provider
        .create_storage(Storage {
            storage_id: StorageId::local(),
            storage_name: "Local Storage".to_string(),
            description: Some("Provider source-model test storage".to_string()),
            storage_type: StorageType::Filesystem,
            base_directory: base_directory.clone(),
            credentials: None,
            config_json: None,
            shared_tables_template: "shared/{namespace}/{table}".to_string(),
            user_tables_template: "user/{namespace}/{table}/{userId}".to_string(),
            created_at: 1_000,
            updated_at: 1_000,
        })
        .expect("seed local storage");

    Arc::new(StorageRegistry::new(
        storages_provider,
        base_directory,
        Default::default(),
        Default::default(),
    ))
}

fn build_services(
    table_def: Arc<TableDefinition>,
    backend: Arc<dyn StorageBackend>,
) -> OwnedServices {
    build_services_with(table_def, backend, Arc::new(NoopNotificationService), false)
}

fn build_services_with(
    table_def: Arc<TableDefinition>,
    backend: Arc<dyn StorageBackend>,
    notifications: Arc<dyn NotificationService<Notification = ChangeNotification>>,
    cluster_mode: bool,
) -> OwnedServices {
    let schema = table_def.to_arrow_schema().expect("build arrow schema");
    let temp_dir = tempfile::tempdir().expect("create temp dir");
    let storage_registry = build_storage_registry(backend, &temp_dir);
    let schema_registry = Arc::new(TestSchemaRegistry::new(
        Arc::clone(&table_def),
        Arc::clone(&schema),
        StorageId::local(),
    ));

    let services = Arc::new(TableServices::new(
        schema_registry,
        Arc::new(SystemColumnsService::new(1)),
        Some(storage_registry),
        Arc::new(NoopManifestService),
        notifications,
        Arc::new(NoopClusterCoordinator { cluster_mode }),
        Arc::new(TestCommitSequence::default()),
        None,
    ));

    OwnedServices {
        services,
        schema,
        _temp_dir: temp_dir,
    }
}

fn build_user_table_definition(table_id: &TableId) -> Arc<TableDefinition> {
    let mut table_def = TableDefinition::new(
        table_id.namespace_id().clone(),
        table_id.table_name().clone(),
        TableType::User,
        vec![
            ColumnDefinition::new(
                1,
                "id".to_string(),
                1,
                KalamDataType::BigInt,
                false,
                true,
                false,
                ColumnDefault::None,
                None,
            ),
            ColumnDefinition::simple(2, "name", 2, KalamDataType::Text),
        ],
        TableOptions::user(),
        None,
    )
    .expect("build user table definition");
    SystemColumnsService::new(1)
        .add_system_columns(&mut table_def)
        .expect("add user system columns");
    Arc::new(table_def)
}

fn build_shared_table_definition(table_id: &TableId) -> Arc<TableDefinition> {
    let mut table_options = TableOptions::shared();
    if let TableOptions::Shared(options) = &mut table_options {
        options.access_level = Some(TableAccess::Public);
    }

    let mut table_def = TableDefinition::new(
        table_id.namespace_id().clone(),
        table_id.table_name().clone(),
        TableType::Shared,
        vec![
            ColumnDefinition::new(
                1,
                "id".to_string(),
                1,
                KalamDataType::BigInt,
                false,
                true,
                false,
                ColumnDefault::None,
                None,
            ),
            ColumnDefinition::simple(2, "name", 2, KalamDataType::Text),
        ],
        table_options,
        None,
    )
    .expect("build shared table definition");
    SystemColumnsService::new(1)
        .add_system_columns(&mut table_def)
        .expect("add shared system columns");
    Arc::new(table_def)
}

fn build_stream_table_definition(table_id: &TableId) -> Arc<TableDefinition> {
    build_stream_table_definition_with_pk(table_id, KalamDataType::Text)
}

fn build_stream_table_definition_with_pk(
    table_id: &TableId,
    pk_type: KalamDataType,
) -> Arc<TableDefinition> {
    stream_table_definition(table_id, pk_type, true)
}

fn stream_table_definition(
    table_id: &TableId,
    event_id_type: KalamDataType,
    has_primary_key: bool,
) -> Arc<TableDefinition> {
    let mut table_def = TableDefinition::new(
        table_id.namespace_id().clone(),
        table_id.table_name().clone(),
        TableType::Stream,
        vec![
            ColumnDefinition::new(
                1,
                "event_id".to_string(),
                1,
                event_id_type,
                false,
                has_primary_key,
                false,
                ColumnDefault::None,
                None,
            ),
            ColumnDefinition::simple(2, "payload", 2, KalamDataType::Text),
        ],
        TableOptions::stream(3_600),
        None,
    )
    .expect("build stream table definition");
    SystemColumnsService::new(1)
        .add_system_columns(&mut table_def)
        .expect("add stream system columns");
    Arc::new(table_def)
}

fn overlay_context(
    transaction_id: TransactionId,
    table_id: TableId,
    table_type: TableType,
    user_id: Option<UserId>,
    primary_key: &str,
    payload: Row,
) -> TransactionQueryContext {
    let mut overlay = TransactionOverlay::new(transaction_id.clone());
    overlay.apply_entry(TransactionOverlayEntry {
        transaction_id: transaction_id.clone(),
        mutation_order: 0,
        table_id,
        table_type,
        user_id,
        operation_kind: OperationKind::Insert,
        primary_key: primary_key.to_string(),
        payload,
        tombstone: false,
    });

    TransactionQueryContext::new(
        transaction_id,
        Arc::new(std::sync::atomic::AtomicU64::new(1)),
        Arc::new(overlay),
        Arc::new(NoopMutationSink),
        Arc::new(AllowAllAccessValidator),
    )
}

#[tokio::test]
async fn stream_provider_scan_uses_deferred_batch_exec_and_returns_rows() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("events"));
    let table_def = build_stream_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_stream_table_store(
        &table_id,
        StreamTableStoreConfig {
            base_dir: services._temp_dir.path().join("streams").join("events"),
            max_rows_per_user: 64,
            shard_router: ShardRouter::default_config(),
            ttl_seconds: Some(3_600),
            storage_mode: StreamTableStorageMode::Memory,
        },
        storage_schema_for_table(&table_def).expect("stream storage schema"),
    ));
    let provider = Arc::new(StreamTableEngine::new(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "event_id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
        Some(3_600),
    ));

    let user_id = UserId::new("stream-owner");
    provider
        .insert(
            &user_id,
            row(vec![
                ("event_id", ScalarValue::Utf8(Some("evt-1".to_string()))),
                ("payload", ScalarValue::Utf8(Some("hello".to_string()))),
            ]),
            kalamdb_commons::ids::VersionId::from(1_i64),
        )
        .await
        .expect("seed stream row");

    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build stream plan");

    assert!(plan.is::<DeferredBatchExec>());
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan_text.contains("source=stream_table_scan"), "{plan_text}");
    assert!(plan_text.contains("storage_tiers=[hot=rocksdb]"), "{plan_text}");
    assert!(plan_text.contains("stream=true"), "{plan_text}");

    let batches = collect(Arc::clone(&plan), state.task_ctx()).await.expect("collect stream plan");
    assert_eq!(total_rows(&batches), 1);
    let metrics = plan.metrics().expect("stream scan metrics should be present").to_string();
    assert_metric(&metrics, "output_rows=1");
    assert_metric(&metrics, "hot_rows_scanned=1");
    assert_metric(&metrics, "cold_rows_scanned=0");
    assert_metric(&metrics, "cold_files_scanned=0");

    ctx.register_table(table_id.table_name().as_str(), provider)
        .expect("register stream provider for explain analyze");
    assert_explain_analyze_scan_targets(
        &ctx,
        table_id.table_name().as_str(),
        &[
            "DeferredBatchExec: source=stream_table_scan",
            "storage_tiers=[hot=rocksdb]",
            "hot_rows_scanned=1",
            "cold_files_scanned=0",
        ],
        "stream hot-only scan",
    )
    .await;
}

#[tokio::test]
async fn stream_provider_delete_matches_every_primary_key_type() {
    let uuid = |byte: u8| ScalarValue::FixedSizeBinary(16, Some(vec![byte; 16]));
    let text = |value: &str| ScalarValue::Utf8(Some(value.to_string()));
    let cases = [
        (KalamDataType::Text, text("a"), text("b")),
        (KalamDataType::BigInt, ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(2))),
        (KalamDataType::Int, ScalarValue::Int32(Some(1)), ScalarValue::Int32(Some(2))),
        (
            KalamDataType::SmallInt,
            ScalarValue::Int16(Some(1)),
            ScalarValue::Int16(Some(2)),
        ),
        (
            KalamDataType::Boolean,
            ScalarValue::Boolean(Some(true)),
            ScalarValue::Boolean(Some(false)),
        ),
        (KalamDataType::Uuid, uuid(1), uuid(2)),
    ];

    for storage_mode in [StreamTableStorageMode::Memory, StreamTableStorageMode::File] {
        for (pk_type, dropped_pk, kept_pk) in cases.clone() {
            let case = format!("{pk_type:?} in {storage_mode:?} mode");
            let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
            let table_id = TableId::new(SchemaId::new("app"), TableName::new("events_delete"));
            let table_def = build_stream_table_definition_with_pk(&table_id, pk_type);
            let services = build_services(Arc::clone(&table_def), backend);
            let store = Arc::new(new_stream_table_store(
                &table_id,
                StreamTableStoreConfig {
                    base_dir: services._temp_dir.path().join("streams").join("events_delete"),
                    max_rows_per_user: 64,
                    shard_router: ShardRouter::default_config(),
                    ttl_seconds: Some(3_600),
                    storage_mode,
                },
                storage_schema_for_table(&table_def).expect("stream storage schema"),
            ));
            let provider = StreamTableEngine::new(
                Arc::new(TableProviderCore::new(
                    table_def,
                    Arc::clone(&services.services),
                    "event_id".to_string(),
                    Arc::clone(&services.schema),
                    HashMap::new(),
                )),
                store,
                Some(3_600),
            );

            let user_id = UserId::new("stream-owner");
            provider
                .insert_batch(
                    &user_id,
                    vec![
                        row(vec![("event_id", dropped_pk), ("payload", text("drop"))]),
                        row(vec![("event_id", kept_pk), ("payload", text("keep"))]),
                    ],
                    &[VersionId::from(1_i64), VersionId::from(2_i64)],
                )
                .await
                .unwrap_or_else(|error| panic!("seed {case}: {error}"));

            let state = session_with_user(&user_id).state();
            let delete = provider
                .delete_from(&state, vec![col("payload").eq(lit("drop"))])
                .await
                .unwrap_or_else(|error| panic!("delete {case}: {error}"));
            collect(delete, state.task_ctx()).await.expect("collect delete result");

            // Memory mode keeps a null `_timestamp` from the insert, so read only `payload`.
            let projection = match storage_mode {
                StreamTableStorageMode::Memory => {
                    Some(vec![services.schema.index_of("payload").expect("payload column")])
                },
                StreamTableStorageMode::File => None,
            };
            let plan = provider
                .scan(&state, projection.as_deref(), &[], None)
                .await
                .expect("build stream scan");
            let batches = collect(plan, state.task_ctx()).await.expect("collect stream rows");
            let payloads: Vec<String> = batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.column_by_name("payload").expect("payload column");
                    let values = column.as_any().downcast_ref::<StringArray>().expect("utf8");
                    values.iter().flatten().map(str::to_string).collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(payloads, ["keep"], "{case}");
        }
    }
}

const STREAM_STORAGE_MODES: [StreamTableStorageMode; 2] =
    [StreamTableStorageMode::Memory, StreamTableStorageMode::File];

fn text_value(value: &str) -> ScalarValue {
    ScalarValue::Utf8(Some(value.to_string()))
}

struct StreamFixture {
    engine: StreamTableEngine,
    notifications: Arc<RecordingNotificationService>,
    services: OwnedServices,
    table_def: Arc<TableDefinition>,
    table_id: TableId,
    storage_mode: StreamTableStorageMode,
}

impl StreamFixture {
    fn new(storage_mode: StreamTableStorageMode) -> Self {
        Self::with_options(storage_mode, true, false)
    }

    fn with_options(
        storage_mode: StreamTableStorageMode,
        has_primary_key: bool,
        cluster_mode: bool,
    ) -> Self {
        let table_id = TableId::new(SchemaId::new("app"), TableName::new("events_exact"));
        let table_def = stream_table_definition(&table_id, KalamDataType::Text, has_primary_key);
        let notifications = Arc::new(RecordingNotificationService::default());
        let recorder: Arc<dyn NotificationService<Notification = ChangeNotification>> =
            notifications.clone();
        let services = build_services_with(
            Arc::clone(&table_def),
            Arc::new(InMemoryBackend::new()),
            recorder,
            cluster_mode,
        );
        let engine = Self::open(&services, &table_def, &table_id, storage_mode);
        Self {
            engine,
            notifications,
            services,
            table_def,
            table_id,
            storage_mode,
        }
    }

    fn open(
        services: &OwnedServices,
        table_def: &Arc<TableDefinition>,
        table_id: &TableId,
        storage_mode: StreamTableStorageMode,
    ) -> StreamTableEngine {
        let key = table_def
            .columns
            .iter()
            .find(|column| column.is_primary_key)
            .map(|column| column.column_name.clone())
            .unwrap_or_else(|| SystemColumnNames::VERSION.to_string());
        let store = Arc::new(new_stream_table_store(
            table_id,
            StreamTableStoreConfig {
                base_dir: services._temp_dir.path().join("streams").join("events_exact"),
                max_rows_per_user: 10_000,
                shard_router: ShardRouter::default_config(),
                ttl_seconds: Some(3_600),
                storage_mode,
            },
            storage_schema_for_table(table_def).expect("stream storage schema"),
        ));
        StreamTableEngine::new(
            Arc::new(TableProviderCore::new(
                Arc::clone(table_def),
                Arc::clone(&services.services),
                key,
                Arc::clone(&services.schema),
                HashMap::new(),
            )),
            store,
            Some(3_600),
        )
    }

    fn reopen(&mut self) {
        self.engine =
            Self::open(&self.services, &self.table_def, &self.table_id, self.storage_mode);
    }

    async fn insert(&self, user_id: &UserId, events: &[(i64, &str, &str)]) {
        let rows = events
            .iter()
            .map(|(_, id, payload)| {
                row(vec![
                    ("event_id", text_value(id)),
                    ("payload", text_value(payload)),
                ])
            })
            .collect();
        let versions: Vec<_> =
            events.iter().map(|(version, ..)| VersionId::from(*version)).collect();
        self.engine.insert_batch(user_id, rows, &versions).await.expect("insert events");
        self.notifications.sent.lock().expect("notification lock").clear();
    }

    async fn delete(&self, user_id: &UserId, filters: Vec<Expr>) -> u64 {
        delete_stream_events(&self.engine, user_id, filters).await
    }

    async fn versions(&self, user_id: &UserId) -> Vec<i64> {
        self.engine
            .store_arc()
            .scan_user(user_id, None, usize::MAX)
            .expect("scan events")
            .into_iter()
            .map(|(key, _)| key.version().as_i64())
            .collect()
    }
}

async fn delete_stream_events(
    engine: &StreamTableEngine,
    user_id: &UserId,
    filters: Vec<Expr>,
) -> u64 {
    let state = session_with_role(user_id, Role::User).state();
    let plan = engine.delete_from(&state, filters).await.expect("plan stream delete");
    let batches = collect(plan, state.task_ctx()).await.expect("collect delete count");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("delete count")
        .value(0)
}

#[tokio::test]
async fn stream_delete_removes_only_matched_events_with_the_same_key() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::new(mode);
        let user = UserId::new("owner");
        fixture
            .insert(
                &user,
                &[
                    (1, "a", "drop"),
                    (2, "a", "keep"),
                    (3, "a", "drop"),
                    (4, "b", "keep"),
                ],
            )
            .await;

        let filter = vec![col("payload").eq(lit("drop"))];
        assert_eq!(fixture.delete(&user, filter.clone()).await, 2, "{mode:?}");
        assert_eq!(fixture.versions(&user).await, [2, 4], "{mode:?}");
        assert_eq!(fixture.delete(&user, filter).await, 0, "repeated delete in {mode:?}");

        let by_version = vec![col(SystemColumnNames::VERSION).eq(lit(2_i64))];
        assert_eq!(fixture.delete(&user, by_version).await, 1, "{mode:?}");
        assert_eq!(fixture.versions(&user).await, [4], "{mode:?}");
    }
}

#[tokio::test]
async fn stream_delete_works_without_a_primary_key_or_a_filter() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::with_options(mode, false, false);
        let user = UserId::new("owner");
        fixture
            .insert(&user, &[(1, "a", "drop"), (2, "a", "keep"), (3, "a", "keep")])
            .await;

        let filter = vec![col("payload").eq(lit("drop"))];
        assert_eq!(fixture.delete(&user, filter).await, 1, "{mode:?}");
        let by_key = fixture.engine.delete_events_by_pk_value(&user, "2").await;
        assert_eq!(by_key.expect("delete by event version"), 1, "{mode:?}");
        assert!(fixture.engine.delete_events_by_pk_value(&user, "not-a-version").await.is_err());
        assert_eq!(fixture.versions(&user).await, [3], "{mode:?}");
        assert_eq!(fixture.delete(&user, Vec::new()).await, 1, "{mode:?}");
        assert!(fixture.versions(&user).await.is_empty(), "{mode:?}");
    }
}

#[tokio::test]
async fn stream_key_delete_counts_every_event_with_that_key() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::new(mode);
        let user = UserId::new("owner");
        fixture.insert(&user, &[(1, "a", "x"), (2, "a", "y"), (3, "b", "z")]).await;

        let deleted = fixture.engine.delete_events_by_pk_value(&user, "a").await;
        assert_eq!(deleted.expect("delete by key"), 2, "{mode:?}");
        assert_eq!(fixture.versions(&user).await, [3], "{mode:?}");
        let repeated = fixture.engine.delete_events_by_pk_value(&user, "a").await;
        assert_eq!(repeated.expect("repeat delete by key"), 0, "{mode:?}");
    }
}

#[tokio::test]
async fn stream_delete_stays_inside_the_effective_user() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::new(mode);
        let (alice, bob) = (UserId::new("alice"), UserId::new("bob"));
        fixture.insert(&alice, &[(1, "a", "same")]).await;
        fixture.insert(&bob, &[(1, "a", "same")]).await;

        let filter = vec![col("payload").eq(lit("same"))];
        assert_eq!(fixture.delete(&alice, filter).await, 1, "{mode:?}");
        assert!(fixture.versions(&alice).await.is_empty(), "{mode:?}");
        assert_eq!(fixture.versions(&bob).await, [1], "{mode:?}");
        let sent = fixture.notifications.sent.lock().expect("notification lock");
        assert!(sent.iter().all(|(scope, _)| scope.as_ref() == Some(&alice)), "{mode:?}");
    }
}

#[tokio::test]
async fn stream_delete_publishes_the_removed_event() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::new(mode);
        let user = UserId::new("owner");
        fixture.insert(&user, &[(1, "a", "drop"), (2, "a", "keep")]).await;
        let filter = vec![col("payload").eq(lit("drop"))];
        fixture.delete(&user, filter.clone()).await;
        fixture.delete(&user, filter).await;

        let sent = fixture.notifications.sent.lock().expect("notification lock");
        assert_eq!(sent.len(), 1, "only the delete that removed the event reports it: {mode:?}");
        let change = &sent[0].1;
        assert_eq!(change.row_id.as_deref(), Some("owner:1"));
        assert_eq!(change.row_data.values.get("payload"), Some(&text_value("drop")));
        assert!(!change.row_data.values.contains_key(SystemColumnNames::VERSION));
        let original = change.old_data.as_ref().expect("removed row");
        assert_eq!(
            original.values.get(SystemColumnNames::VERSION),
            Some(&ScalarValue::Int64(Some(1)))
        );
    }
}

#[tokio::test]
async fn stream_delete_is_rejected_in_cluster_mode_before_mutation() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::with_options(mode, true, true);
        let user = UserId::new("owner");
        fixture.insert(&user, &[(1, "a", "drop")]).await;
        let state = session_with_role(&user, Role::User).state();
        let error = fixture
            .engine
            .delete_from(&state, Vec::new())
            .await
            .expect_err("clustered predicate delete");
        assert!(error.to_string().contains("cluster mode"), "{error}");
        assert_eq!(fixture.versions(&user).await, [1], "{mode:?}");
        assert!(fixture.notifications.sent.lock().expect("notification lock").is_empty());
    }
}

#[tokio::test]
async fn stream_delete_ignores_expired_events() {
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::new(mode);
        let user = UserId::new("owner");
        let version = VersionId::from(1_i64);
        fixture
            .engine
            .store_arc()
            .put(
                &StreamTableRowId::new(user.clone(), version),
                &StreamTableRow {
                    user_id: user.clone(),
                    _version: version,
                    _timestamp: 1_700_000_000_000,
                    fields: row(vec![
                        ("event_id", text_value("a")),
                        ("payload", text_value("old")),
                    ]),
                },
            )
            .expect("seed expired event");
        fixture.insert(&user, &[(2, "a", "new")]).await;

        assert_eq!(fixture.delete(&user, Vec::new()).await, 1, "{mode:?}");
        assert_eq!(fixture.versions(&user).await, [1], "TTL cleanup owns it: {mode:?}");
    }
}

#[tokio::test]
async fn stream_delete_survives_a_reopen() {
    let mut fixture = StreamFixture::new(StreamTableStorageMode::File);
    let user = UserId::new("owner");
    fixture.insert(&user, &[(1, "a", "drop"), (2, "a", "keep")]).await;
    assert_eq!(fixture.delete(&user, vec![col("payload").eq(lit("drop"))]).await, 1);
    fixture.reopen();
    assert_eq!(fixture.versions(&user).await, [2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_stream_deletes_count_each_event_once() {
    const EVENTS: i64 = 200;
    for mode in STREAM_STORAGE_MODES {
        let fixture = StreamFixture::new(mode);
        let user = UserId::new("owner");
        let events: Vec<_> = (1..=EVENTS).map(|version| (version, "a", "old")).collect();
        fixture.insert(&user, &events).await;

        let deletes: Vec<_> = (0..4)
            .map(|_| {
                let (engine, user) = (fixture.engine.clone(), user.clone());
                tokio::spawn(async move {
                    delete_stream_events(&engine, &user, vec![col("payload").eq(lit("old"))]).await
                })
            })
            .collect();
        let inserts = {
            let (engine, user) = (fixture.engine.clone(), user.clone());
            tokio::spawn(async move {
                for version in EVENTS + 1..=EVENTS + 50 {
                    let event = row(vec![
                        ("event_id", text_value("a")),
                        ("payload", text_value("new")),
                    ]);
                    engine
                        .insert_batch(&user, vec![event], &[VersionId::from(version)])
                        .await
                        .expect("insert while deleting");
                }
            })
        };
        let mut deleted = 0;
        for delete in deletes {
            deleted += delete.await.expect("delete task");
        }
        inserts.await.expect("insert task");

        assert_eq!(deleted, EVENTS as u64, "{mode:?}");
        let expected: Vec<_> = (EVENTS + 1..=EVENTS + 50).collect();
        assert_eq!(fixture.versions(&user).await, expected, "{mode:?}");
        let sent = fixture.notifications.sent.lock().expect("notification lock");
        let reported: Vec<_> =
            sent.iter().filter_map(|(_, change)| change.row_id.clone()).collect();
        assert_eq!(reported.len(), EVENTS as usize, "{mode:?}");
        assert_eq!(reported.iter().collect::<HashSet<_>>().len(), EVENTS as usize, "{mode:?}");
    }
}

#[tokio::test]
async fn user_provider_scan_uses_deferred_batch_exec_and_returns_rows() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("users_exec_plain"));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    let user_id = UserId::new("user-owner");
    let seq = kalamdb_commons::ids::VersionId::from(1);
    store
        .insert(
            &kalamdb_commons::ids::UserTableRowId::new(user_id.clone(), seq),
            &UserTableRow {
                user_id: user_id.clone(),
                _version: seq,
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("committed".to_string()))),
                ]),
            },
        )
        .expect("seed user row");

    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build user plan");

    assert!(plan.is::<DeferredBatchExec>());
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan_text.contains("source=user_table_scan"), "{plan_text}");
    assert!(plan_text.contains("storage_tiers=[hot=rocksdb,cold=parquet]"), "{plan_text}");
    assert!(plan_text.contains("mvcc=true"), "{plan_text}");

    let batches = collect(Arc::clone(&plan), state.task_ctx()).await.expect("collect user plan");
    assert_eq!(total_rows(&batches), 1);
    let metrics = plan.metrics().expect("user scan metrics should be present").to_string();
    assert_metric(&metrics, "output_rows=1");
    assert_metric(&metrics, "hot_rows_scanned=1");
    assert_metric(&metrics, "cold_rows_scanned=0");
    assert_metric(&metrics, "cold_files_scanned=0");

    ctx.register_table(table_id.table_name().as_str(), provider)
        .expect("register user provider for explain analyze");
    assert_explain_analyze_scan_targets(
        &ctx,
        table_id.table_name().as_str(),
        &[
            "DeferredBatchExec: source=user_table_scan",
            "storage_tiers=[hot=rocksdb,cold=parquet]",
            "hot_rows_scanned=1",
            "cold_files_scanned=0",
        ],
        "user hot-only scan",
    )
    .await;
}

#[tokio::test]
async fn user_provider_dba_session_reads_only_subject_rows() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("users_exec_scoped"));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );

    let root_user = UserId::new("root");
    let dba_user = UserId::new("jamal-dba");

    store
        .insert(
            &kalamdb_commons::ids::UserTableRowId::new(root_user.clone(), 1.into()),
            &UserTableRow {
                user_id: root_user.clone(),
                _version: 1.into(),
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("root-row".to_string()))),
                ]),
            },
        )
        .expect("seed root row");
    store
        .insert(
            &kalamdb_commons::ids::UserTableRowId::new(dba_user.clone(), 2.into()),
            &UserTableRow {
                user_id: dba_user.clone(),
                _version: 2.into(),
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(2))),
                    ("name", ScalarValue::Utf8(Some("jamal-row".to_string()))),
                ]),
            },
        )
        .expect("seed dba row");

    let ctx = session_with_role(&dba_user, Role::Dba);
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build user plan");
    let batches = collect(plan, state.task_ctx()).await.expect("collect user plan");

    assert_eq!(total_rows(&batches), 1);

    let batch = batches.first().expect("one batch");
    let names = batch
        .column_by_name("name")
        .expect("name column")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("utf8 name array");
    assert_eq!(names.value(0), "jamal-row");
}

#[tokio::test]
async fn user_provider_delete_only_tombstones_subject_row() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("users_exec_delete_scoped"));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );

    let root_user = UserId::new("root");
    let dba_user = UserId::new("jamal-dba");

    store
        .insert(
            &kalamdb_commons::ids::UserTableRowId::new(root_user.clone(), 1.into()),
            &UserTableRow {
                user_id: root_user.clone(),
                _version: 1.into(),
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("root-row".to_string()))),
                ]),
            },
        )
        .expect("seed root row");
    store
        .insert(
            &kalamdb_commons::ids::UserTableRowId::new(dba_user.clone(), 2.into()),
            &UserTableRow {
                user_id: dba_user.clone(),
                _version: 2.into(),
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("jamal-row".to_string()))),
                ]),
            },
        )
        .expect("seed dba row");

    let (deleted_row_key, _) = provider
        .delete_user_by_pk_value_deferred(
            &dba_user,
            "1",
            kalamdb_commons::ids::VersionId::from(3_i64),
        )
        .await
        .expect("delete dba row")
        .expect("delete produced tombstone");
    assert_eq!(deleted_row_key.user_id, dba_user);

    let root_ctx = session_with_role(&root_user, Role::System);
    let root_state = root_ctx.state();
    let root_plan = provider.scan(&root_state, None, &[], None).await.expect("build root scan");
    let root_batches = collect(root_plan, root_state.task_ctx()).await.expect("collect root rows");

    assert_eq!(total_rows(&root_batches), 1);
    let root_names = root_batches[0]
        .column_by_name("name")
        .expect("root name column")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("root utf8 name array");
    assert_eq!(root_names.value(0), "root-row");

    let dba_ctx = session_with_role(&dba_user, Role::Dba);
    let dba_state = dba_ctx.state();
    let dba_plan = provider.scan(&dba_state, None, &[], None).await.expect("build dba scan");
    let dba_batches = collect(dba_plan, dba_state.task_ctx()).await.expect("collect dba rows");

    assert_eq!(total_rows(&dba_batches), 0);
}

#[tokio::test]
async fn user_provider_scan_with_overlay_uses_transaction_overlay_exec() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("users_exec"));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );

    let user_id = UserId::new("user-owner");
    let seq = kalamdb_commons::ids::VersionId::from(1);
    store
        .insert(
            &kalamdb_commons::ids::UserTableRowId::new(user_id.clone(), seq),
            &UserTableRow {
                user_id: user_id.clone(),
                _version: seq,
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("committed".to_string()))),
                ]),
            },
        )
        .expect("seed user row");

    let tx_context = overlay_context(
        TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8d"),
        table_id.clone(),
        TableType::User,
        Some(user_id.clone()),
        "2",
        row(vec![
            ("id", ScalarValue::Int64(Some(2))),
            ("name", ScalarValue::Utf8(Some("overlay".to_string()))),
        ]),
    );

    let ctx = session_with_transaction(&user_id, tx_context);
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build user plan");

    assert!(plan.is::<TransactionOverlayExec>());
    let child = plan.children().into_iter().next().expect("overlay child plan");
    assert!(child.as_ref().is::<DeferredBatchExec>());

    let batches = collect(plan, state.task_ctx()).await.expect("collect user plan");
    assert_eq!(total_rows(&batches), 2);
}

#[tokio::test]
async fn shared_provider_scan_uses_deferred_batch_exec_and_returns_rows() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_exec_plain"));
    let table_def = build_shared_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    let seq = kalamdb_commons::ids::VersionId::from(1);
    store
        .insert(
            &seq,
            &SharedTableRow {
                _version: seq,
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("committed".to_string()))),
                ]),
            },
        )
        .expect("seed shared row");

    let user_id = UserId::new("shared-reader");
    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build shared plan");

    assert!(plan.is::<DeferredBatchExec>());
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan_text.contains("source=shared_table_scan"), "{plan_text}");
    assert!(plan_text.contains("storage_tiers=[hot=rocksdb,cold=parquet]"), "{plan_text}");
    assert!(plan_text.contains("mvcc=true"), "{plan_text}");

    let batches = collect(Arc::clone(&plan), state.task_ctx()).await.expect("collect shared plan");
    assert_eq!(total_rows(&batches), 1);
    let metrics = plan.metrics().expect("shared scan metrics should be present").to_string();
    assert_metric(&metrics, "output_rows=1");
    assert_metric(&metrics, "hot_rows_scanned=1");
    assert_metric(&metrics, "cold_rows_scanned=0");
    assert_metric(&metrics, "cold_files_scanned=0");

    ctx.register_table(table_id.table_name().as_str(), provider)
        .expect("register shared provider for explain analyze");
    assert_explain_analyze_scan_targets(
        &ctx,
        table_id.table_name().as_str(),
        &[
            "DeferredBatchExec: source=shared_table_scan",
            "storage_tiers=[hot=rocksdb,cold=parquet]",
            "hot_rows_scanned=1",
            "cold_files_scanned=0",
        ],
        "shared hot-only scan",
    )
    .await;
}

#[tokio::test]
async fn shared_provider_unindexed_scan_keeps_latest_and_hides_tombstones() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_exec_latest"));
    let table_def = build_shared_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    let versions = [
        (1_i64, 1_i64, "old", false),
        (2, 1, "new", false),
        (3, 2, "gone", true),
        (4, 3, "kept", false),
        (5, 3, "kept", true),
    ];
    for (version, id, name, deleted) in versions {
        let seq = kalamdb_commons::ids::VersionId::from(version);
        store
            .insert(
                &seq,
                &SharedTableRow {
                    _version: seq,
                    _deleted: deleted,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(id))),
                        ("name", ScalarValue::Utf8(Some(name.to_string()))),
                    ]),
                },
            )
            .expect("seed shared row");
    }

    let ctx = session_with_scan_diagnostics(&UserId::new("shared-reader"));
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build shared plan");
    let batches = collect(Arc::clone(&plan), state.task_ctx()).await.expect("collect shared plan");
    assert_eq!(total_rows(&batches), 1);
    let names = batches[0]
        .column_by_name("name")
        .expect("name column")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("name strings");
    assert_eq!(names.value(0), "new");

    let filtered = provider
        .scan(&state, None, &[col("name").eq(lit("old"))], None)
        .await
        .expect("build filtered plan");
    let filtered_batches =
        collect(filtered, state.task_ctx()).await.expect("collect filtered plan");
    assert_eq!(total_rows(&filtered_batches), 0);
}

#[tokio::test]
async fn shared_provider_scan_with_overlay_uses_transaction_overlay_exec() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_exec"));
    let table_def = build_shared_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );

    let seq = kalamdb_commons::ids::VersionId::from(1);
    store
        .insert(
            &seq,
            &SharedTableRow {
                _version: seq,
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("committed".to_string()))),
                ]),
            },
        )
        .expect("seed shared row");

    let user_id = UserId::new("shared-reader");
    let tx_context = overlay_context(
        TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8e"),
        table_id.clone(),
        TableType::Shared,
        None,
        "2",
        row(vec![
            ("id", ScalarValue::Int64(Some(2))),
            ("name", ScalarValue::Utf8(Some("overlay".to_string()))),
        ]),
    );

    let ctx = session_with_transaction(&user_id, tx_context);
    let state = ctx.state();
    let plan = provider.scan(&state, None, &[], None).await.expect("build shared plan");

    assert!(plan.is::<TransactionOverlayExec>());
    let child = plan.children().into_iter().next().expect("overlay child plan");
    assert!(child.as_ref().is::<DeferredBatchExec>());

    let batches = collect(plan, state.task_ctx()).await.expect("collect shared plan");
    assert_eq!(total_rows(&batches), 2);
}

#[tokio::test]
async fn shared_provider_conversation_filter_seeks_scalar_index() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_indexed_messages"));
    let table_def = build_indexed_shared_messages_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    for seq in 1_i64..=40 {
        let conversation_id = if seq <= 20 { 1_i64 } else { 2_i64 };
        let row_id = kalamdb_commons::ids::VersionId::from(seq);
        store
            .insert(
                &row_id,
                &SharedTableRow {
                    _version: row_id,
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(conversation_id))),
                        ("created_at_ms", ScalarValue::Int64(Some(1_000 + seq))),
                    ]),
                },
            )
            .expect("seed indexed shared row");
    }

    let user_id = UserId::new("shared-reader");
    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let filter = col("conversation_id")
        .eq(lit(1_i64))
        .and(col("created_at_ms").lt(lit(10_000_i64)));
    let plan = provider
        .scan(&state, None, &[filter], None)
        .await
        .expect("build indexed shared plan");
    let batches = collect(Arc::clone(&plan), state.task_ctx())
        .await
        .expect("collect indexed shared plan");
    let metrics = plan.metrics().expect("indexed shared scan metrics").to_string();

    assert_eq!(total_rows(&batches), 20);
    assert_metric(&metrics, "output_rows=20");
    assert_metric(&metrics, "hot_rows_scanned=20");
}

#[tokio::test]
#[ntest::timeout(1500)]
async fn shared_provider_numeric_range_filters_index_keys_before_row_fetch() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_numeric_range"));
    let table_def = build_indexed_shared_messages_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    for seq in [2_i64, 10, 20, 30] {
        let row_id = kalamdb_commons::ids::VersionId::from(seq);
        store
            .insert(
                &row_id,
                &SharedTableRow {
                    _version: row_id,
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(1))),
                        ("created_at_ms", ScalarValue::Int64(Some(seq))),
                    ]),
                },
            )
            .expect("seed digit-boundary created_at values");
    }

    let user_id = UserId::new("shared-reader");
    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let filter = col("conversation_id").eq(lit(1_i64)).and(col("created_at_ms").lt(lit(15_i64)));
    let plan = provider
        .scan(&state, None, &[filter], None)
        .await
        .expect("build numeric range plan");
    let batches = collect(Arc::clone(&plan), state.task_ctx())
        .await
        .expect("collect numeric range plan");
    let metrics = plan.metrics().expect("numeric range metrics").to_string();

    assert_eq!(total_rows(&batches), 2, "2 and 10 match created_at < 15; 20 and 30 do not");
    assert_metric(&metrics, "output_rows=2");
    assert_metric(&metrics, "hot_rows_scanned=2");
}

#[tokio::test]
async fn literal_equality_update_seeks_the_leading_index_column() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_equality_update"));
    let table_def = build_indexed_shared_messages_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );

    for (seq, conversation_id) in [(1_i64, 1_i64), (2, 1), (3, 2)] {
        let row_id = kalamdb_commons::ids::VersionId::from(seq);
        store
            .insert(
                &row_id,
                &SharedTableRow {
                    _version: row_id,
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(conversation_id))),
                        ("created_at_ms", ScalarValue::Int64(Some(100 + seq))),
                    ]),
                },
            )
            .expect("seed equality update row");
    }

    let transaction_id = TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f90");
    let user_id = UserId::new("shared-writer");
    let assignments = [("created_at_ms".to_string(), ScalarValue::Int64(Some(5)))];
    let mutations = provider
        .plan_literal_equality_updates(
            &transaction_id,
            &user_id,
            None,
            None,
            "conversation_id",
            &ScalarValue::Int64(Some(1)),
            &assignments,
        )
        .await
        .expect("plan equality update")
        .expect("leading index column is seekable");

    let mut primary_keys: Vec<_> =
        mutations.iter().map(|mutation| mutation.primary_key.as_str()).collect();
    primary_keys.sort_unstable();
    assert_eq!(primary_keys, ["1", "2"]);
    assert!(mutations.iter().all(|mutation| {
        mutation.payload.get("created_at_ms") == Some(&ScalarValue::Int64(Some(5)))
            && mutation.payload.values.len() == 1
    }));

    let trailing = provider
        .plan_literal_equality_updates(
            &transaction_id,
            &user_id,
            None,
            None,
            "created_at_ms",
            &ScalarValue::Int64(Some(101)),
            &assignments,
        )
        .await
        .expect("plan trailing column");
    assert!(trailing.is_none(), "a non-leading index column is not an equality prefix");

    let mut overlay = TransactionOverlay::new(transaction_id.clone());
    overlay.apply_entry(TransactionOverlayEntry {
        transaction_id: transaction_id.clone(),
        mutation_order: 0,
        table_id: table_id.clone(),
        table_type: TableType::Shared,
        user_id: None,
        operation_kind: OperationKind::Delete,
        primary_key: "1".to_string(),
        payload: Row::new(std::collections::BTreeMap::new()),
        tombstone: true,
    });
    let remaining = provider
        .plan_literal_equality_updates(
            &transaction_id,
            &user_id,
            None,
            Some(&overlay),
            "conversation_id",
            &ScalarValue::Int64(Some(1)),
            &assignments,
        )
        .await
        .expect("plan with delete overlay")
        .expect("seek still applies");
    assert_eq!(
        remaining
            .iter()
            .map(|mutation| mutation.primary_key.as_str())
            .collect::<Vec<_>>(),
        ["2"]
    );

    overlay.apply_entry(TransactionOverlayEntry {
        transaction_id,
        mutation_order: 1,
        table_id,
        table_type: TableType::Shared,
        user_id: None,
        operation_kind: OperationKind::Update,
        primary_key: "2".to_string(),
        payload: row(vec![("conversation_id", ScalarValue::Int64(Some(9)))]),
        tombstone: false,
    });
    let moved = provider
        .plan_literal_equality_updates(
            &TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f91"),
            &user_id,
            None,
            Some(&overlay),
            "conversation_id",
            &ScalarValue::Int64(Some(1)),
            &assignments,
        )
        .await
        .expect("plan after seek column changed");
    assert!(moved.is_none(), "a staged change to the seek column uses the planner");
}

#[tokio::test]
async fn shared_provider_scalar_index_seek_does_not_resurrect_superseded_version() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_indexed_update"));
    let table_def = build_indexed_shared_messages_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    for seq in 1_i64..=20 {
        let row_id = kalamdb_commons::ids::VersionId::from(seq);
        store
            .insert(
                &row_id,
                &SharedTableRow {
                    _version: row_id,
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(1))),
                        ("created_at_ms", ScalarValue::Int64(Some(1_000 + seq))),
                    ]),
                },
            )
            .expect("seed indexed shared row");
    }

    // An update replaces the hot key and its scalar index entry in one write.
    // The old conversation_id=1 entry must not come back from the seek.
    let previous_id1 = kalamdb_commons::ids::VersionId::from(1);
    let previous_id1_row = SharedTableRow {
        _version: previous_id1,
        _deleted: false,
        fields: row(vec![
            ("id", ScalarValue::Int64(Some(1))),
            ("conversation_id", ScalarValue::Int64(Some(1))),
            ("created_at_ms", ScalarValue::Int64(Some(1_001))),
        ]),
    };
    let updated_seq = kalamdb_commons::ids::VersionId::from(24);
    store
        .replace(
            Some((&previous_id1, &previous_id1_row)),
            &updated_seq,
            &SharedTableRow {
                _version: updated_seq,
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("conversation_id", ScalarValue::Int64(Some(2))),
                    ("created_at_ms", ScalarValue::Int64(Some(9_000))),
                ]),
            },
        )
        .expect("replace id 1 onto conversation 2");

    let previous_id2 = kalamdb_commons::ids::VersionId::from(2);
    let previous_id2_row = SharedTableRow {
        _version: previous_id2,
        _deleted: false,
        fields: row(vec![
            ("id", ScalarValue::Int64(Some(2))),
            ("conversation_id", ScalarValue::Int64(Some(1))),
            ("created_at_ms", ScalarValue::Int64(Some(1_002))),
        ]),
    };
    let tombstone_seq = kalamdb_commons::ids::VersionId::from(23);
    store
        .replace(
            Some((&previous_id2, &previous_id2_row)),
            &tombstone_seq,
            &SharedTableRow {
                _version: tombstone_seq,
                _deleted: true,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(2))),
                    ("conversation_id", ScalarValue::Int64(Some(1))),
                    ("created_at_ms", ScalarValue::Int64(Some(1_023))),
                ]),
            },
        )
        .expect("replace id 2 with a tombstone");

    let user_id = UserId::new("shared-reader");
    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let filter = col("conversation_id").eq(lit(1_i64));
    let plan = provider
        .scan(&state, None, &[filter], None)
        .await
        .expect("build indexed shared plan after update");
    let batches = collect(Arc::clone(&plan), state.task_ctx())
        .await
        .expect("collect indexed shared plan after update");

    assert_eq!(
        total_rows(&batches),
        18,
        "scalar index seek must hide superseded versions and tombstones"
    );
    let metrics = plan.metrics().expect("indexed shared scan metrics").to_string();
    // The moved row leaves the conversation_id=1 index, and the delete tombstone
    // is not written there, so the seek reads the 18 remaining live keys.
    assert_metric(&metrics, "hot_rows_scanned=18");
}

#[tokio::test]
async fn user_provider_conversation_filter_seeks_scalar_index() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("user_indexed_messages"));
    let table_def = build_indexed_user_messages_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        Arc::clone(&backend),
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = Arc::new(KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    ));

    let user_id = UserId::new("user-owner");
    for seq in 1_i64..=40 {
        let conversation_id = if seq <= 20 { 1_i64 } else { 2_i64 };
        let row_id = kalamdb_commons::ids::VersionId::from(seq);
        store
            .insert(
                &kalamdb_commons::ids::UserTableRowId::new(user_id.clone(), row_id),
                &UserTableRow {
                    user_id: user_id.clone(),
                    _version: row_id,
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(conversation_id))),
                        ("created_at_ms", ScalarValue::Int64(Some(1_000 + seq))),
                    ]),
                },
            )
            .expect("seed indexed user row");
    }

    let ctx = session_with_scan_diagnostics(&user_id);
    let state = ctx.state();
    let filter = col("conversation_id")
        .eq(lit(1_i64))
        .and(col("created_at_ms").lt(lit(10_000_i64)));
    let plan = provider
        .scan(&state, None, &[filter], None)
        .await
        .expect("build indexed user plan");
    let batches = collect(Arc::clone(&plan), state.task_ctx())
        .await
        .expect("collect indexed user plan");
    let metrics = plan.metrics().expect("indexed user scan metrics").to_string();

    assert_eq!(total_rows(&batches), 20);
    assert_metric(&metrics, "output_rows=20");
    assert_metric(&metrics, "hot_rows_scanned=20");
}

fn build_indexed_shared_messages_definition(table_id: &TableId) -> Arc<TableDefinition> {
    let mut table_options = TableOptions::shared();
    if let TableOptions::Shared(options) = &mut table_options {
        options.access_level = Some(TableAccess::Public);
    }

    let mut table_def = TableDefinition::new(
        table_id.namespace_id().clone(),
        table_id.table_name().clone(),
        TableType::Shared,
        vec![
            ColumnDefinition::new(
                1,
                "id".to_string(),
                1,
                KalamDataType::BigInt,
                false,
                true,
                false,
                ColumnDefault::None,
                None,
            ),
            ColumnDefinition::simple(2, "conversation_id", 2, KalamDataType::BigInt),
            ColumnDefinition::simple(3, "created_at_ms", 3, KalamDataType::BigInt),
        ],
        table_options,
        None,
    )
    .expect("build indexed shared table definition");
    SystemColumnsService::new(1)
        .add_system_columns(&mut table_def)
        .expect("add shared system columns");
    table_def.scalar_indexes = vec![ScalarIndexDefinition::new(
        "idx_messages_conversation",
        vec![ColumnId::new(2), ColumnId::new(3)],
        false,
    )];
    Arc::new(table_def)
}

fn build_indexed_user_messages_definition(table_id: &TableId) -> Arc<TableDefinition> {
    let mut table_def = TableDefinition::new(
        table_id.namespace_id().clone(),
        table_id.table_name().clone(),
        TableType::User,
        vec![
            ColumnDefinition::new(
                1,
                "id".to_string(),
                1,
                KalamDataType::BigInt,
                false,
                true,
                false,
                ColumnDefault::None,
                None,
            ),
            ColumnDefinition::simple(2, "conversation_id", 2, KalamDataType::BigInt),
            ColumnDefinition::simple(3, "created_at_ms", 3, KalamDataType::BigInt),
        ],
        TableOptions::user(),
        None,
    )
    .expect("build indexed user table definition");
    SystemColumnsService::new(1)
        .add_system_columns(&mut table_def)
        .expect("add user system columns");
    table_def.scalar_indexes = vec![ScalarIndexDefinition::new(
        "idx_messages_ai_conversation",
        vec![ColumnId::new(2), ColumnId::new(3)],
        false,
    )];
    Arc::new(table_def)
}

#[tokio::test]
#[ntest::timeout(1500)]
async fn user_sql_dml_writes_each_version_once_with_statement_commit_seq() {
    let recording = Arc::new(recording_backend::RecordingBackend::new());
    let backend: Arc<dyn StorageBackend> = recording.clone();
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("user_dml_once"));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        backend,
        &table_id,
        "id",
        storage_schema_for_table(&table_def).unwrap(),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );
    let user_id = UserId::new("root");
    for seq in 1_i64..=2 {
        store
            .insert(
                &kalamdb_commons::ids::UserTableRowId::new(user_id.clone(), seq.into()),
                &UserTableRow {
                    user_id: user_id.clone(),
                    _version: seq.into(),
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("name", ScalarValue::Utf8(Some("before".to_string()))),
                    ]),
                },
            )
            .unwrap();
    }
    let ctx = session_with_role(&user_id, Role::Dba);
    let mut state = ctx.state();
    let config = state.config().clone().with_batch_size(1);
    *state.config_mut() = config;
    let tx_ctx = session_with_transaction(
        &user_id,
        overlay_context(
            TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8f"),
            table_id.clone(),
            TableType::User,
            Some(user_id.clone()),
            "3",
            row(vec![
                ("id", ScalarValue::Int64(Some(3))),
                ("name", ScalarValue::Utf8(Some("staged".into()))),
            ]),
        ),
    );
    let tx_state = tx_ctx.state();
    let before = recording.batch_calls();
    let plan = TableProvider::update(
        &provider,
        &tx_state,
        vec![("name".into(), lit("transactional"))],
        vec![col("id").gt(lit(0_i64))],
    )
    .await
    .unwrap();
    collect(plan, tx_state.task_ctx()).await.unwrap();
    let plan = provider.delete_from(&tx_state, vec![col("id").gt(lit(0_i64))]).await.unwrap();
    collect(plan, tx_state.task_ctx()).await.unwrap();
    assert_eq!(
        recording.batch_calls(),
        before,
        "explicit transactions stage without writing storage"
    );
    let before = recording.batch_calls();
    let plan = TableProvider::update(
        &provider,
        &state,
        vec![("name".to_string(), lit("after"))],
        vec![col("id").gt(lit(0_i64))],
    )
    .await
    .unwrap();
    collect(plan, state.task_ctx()).await.unwrap();
    assert_eq!(
        recording.batch_calls() - before,
        1,
        "one storage batch writes every updated row"
    );
    let mut update_commit = None;
    for id in 1_i64..=2 {
        let (_, prefix) = store
            .find_best_index_for_filter_expr(Some(&user_id), &col("id").eq(lit(id)))
            .unwrap();
        let (_, latest) = store.get_latest_by_index_prefix(0, &prefix).unwrap().unwrap();
        assert!(!latest._deleted);
        assert!(latest._version.as_i64() > 0);
        assert_eq!(latest.fields.get("name"), Some(&ScalarValue::Utf8(Some("after".to_string()))));
        assert_eq!(
            update_commit.get_or_insert(latest._version).as_u64() >> 16,
            latest._version.as_u64() >> 16,
            "rows in one statement share a log index and take distinct ordinals"
        );
    }
    let before = recording.batch_calls();
    let plan = TableProvider::update(
        &provider,
        &state,
        vec![("name".to_string(), lit("after"))],
        vec![col("id").gt(lit(0_i64))],
    )
    .await
    .unwrap();
    collect(plan, state.task_ctx()).await.unwrap();
    assert_eq!(recording.batch_calls(), before, "no-op UPDATE must not write a version");
    let before = recording.batch_calls();
    let plan = provider.delete_from(&state, vec![col("id").gt(lit(0_i64))]).await.unwrap();
    collect(plan, state.task_ctx()).await.unwrap();
    assert_eq!(recording.batch_calls() - before, 1, "one storage batch writes every tombstone");
    let mut delete_commit = None;
    for id in 1_i64..=2 {
        let (_, prefix) = store
            .find_best_index_for_filter_expr(Some(&user_id), &col("id").eq(lit(id)))
            .unwrap();
        let (_, latest) = store.get_latest_by_index_prefix(0, &prefix).unwrap().unwrap();
        assert!(latest._deleted);
        assert!(latest._version > update_commit.unwrap());
        assert_eq!(
            delete_commit.get_or_insert(latest._version).as_u64() >> 16,
            latest._version.as_u64() >> 16,
            "rows in one statement share a log index and take distinct ordinals"
        );
    }
}

#[tokio::test]
#[ntest::timeout(1500)]
async fn shared_sql_dml_writes_each_version_once_with_statement_commit_seq() {
    let recording = Arc::new(recording_backend::RecordingBackend::new());
    let backend: Arc<dyn StorageBackend> = recording.clone();
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_dml_once"));
    let table_def = build_shared_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        backend,
        &table_id,
        "id",
        storage_schema_for_table(&table_def).unwrap(),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );
    let user_id = UserId::new("root");
    for seq in 1_i64..=2 {
        store
            .insert(
                &seq.into(),
                &SharedTableRow {
                    _version: seq.into(),
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("name", ScalarValue::Utf8(Some("before".to_string()))),
                    ]),
                },
            )
            .unwrap();
    }
    let ctx = session_with_role(&user_id, Role::Dba);
    let mut state = ctx.state();
    let config = state.config().clone().with_batch_size(1);
    *state.config_mut() = config;
    let tx_ctx = session_with_transaction(
        &user_id,
        overlay_context(
            TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8f"),
            table_id.clone(),
            TableType::Shared,
            None,
            "3",
            row(vec![
                ("id", ScalarValue::Int64(Some(3))),
                ("name", ScalarValue::Utf8(Some("staged".into()))),
            ]),
        ),
    );
    let tx_state = tx_ctx.state();
    let before = recording.batch_calls();
    let plan = TableProvider::update(
        &provider,
        &tx_state,
        vec![("name".into(), lit("transactional"))],
        vec![col("id").gt(lit(0_i64))],
    )
    .await
    .unwrap();
    collect(plan, tx_state.task_ctx()).await.unwrap();
    let plan = provider.delete_from(&tx_state, vec![col("id").gt(lit(0_i64))]).await.unwrap();
    collect(plan, tx_state.task_ctx()).await.unwrap();
    assert_eq!(
        recording.batch_calls(),
        before,
        "explicit transactions stage without writing storage"
    );
    let before = recording.batch_calls();
    let plan = TableProvider::update(
        &provider,
        &state,
        vec![("name".to_string(), lit("after"))],
        vec![col("id").gt(lit(0_i64))],
    )
    .await
    .unwrap();
    collect(plan, state.task_ctx()).await.unwrap();
    assert_eq!(
        recording.batch_calls() - before,
        1,
        "one storage batch writes every updated row"
    );
    let mut update_commit = None;
    for id in 1_i64..=2 {
        let (_, prefix) =
            store.find_best_index_for_filter_expr(None, &col("id").eq(lit(id))).unwrap();
        let (_, latest) = store.get_latest_by_index_prefix(0, &prefix).unwrap().unwrap();
        assert!(!latest._deleted);
        assert!(latest._version.as_i64() > 0);
        assert_eq!(latest.fields.get("name"), Some(&ScalarValue::Utf8(Some("after".to_string()))));
        assert_eq!(
            update_commit.get_or_insert(latest._version).as_u64() >> 16,
            latest._version.as_u64() >> 16,
            "rows in one statement share a log index and take distinct ordinals"
        );
    }
    let before = recording.batch_calls();
    let plan = TableProvider::update(
        &provider,
        &state,
        vec![("name".to_string(), lit("after"))],
        vec![col("id").gt(lit(0_i64))],
    )
    .await
    .unwrap();
    collect(plan, state.task_ctx()).await.unwrap();
    assert_eq!(recording.batch_calls(), before, "no-op UPDATE must not write a version");
    let before = recording.batch_calls();
    let plan = provider.delete_from(&state, vec![col("id").gt(lit(0_i64))]).await.unwrap();
    collect(plan, state.task_ctx()).await.unwrap();
    assert_eq!(recording.batch_calls() - before, 1, "one storage batch writes every tombstone");
    let mut delete_commit = None;
    for id in 1_i64..=2 {
        let (_, prefix) =
            store.find_best_index_for_filter_expr(None, &col("id").eq(lit(id))).unwrap();
        let (_, latest) = store.get_latest_by_index_prefix(0, &prefix).unwrap().unwrap();
        assert!(latest._deleted);
        assert!(latest._version > update_commit.unwrap());
        assert_eq!(
            delete_commit.get_or_insert(latest._version).as_u64() >> 16,
            latest._version.as_u64() >> 16,
            "rows in one statement share a log index and take distinct ordinals"
        );
    }
}

#[tokio::test]
#[ntest::timeout(3000)]
async fn user_and_shared_tables_execute_the_same_hot_paths() {
    let user_id = UserId::new("hot-path-user");
    let transaction_id = TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25fa0");
    let filters = vec![
        col("conversation_id").eq(lit(1_i64)),
        col("created_at_ms").gt_eq(lit(0_i64)),
    ];
    let assignments = [("created_at_ms".to_string(), ScalarValue::Int64(Some(5)))];

    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let user_table_id = TableId::new(SchemaId::new("app"), TableName::new("user_hot_paths"));
    let user_def = build_indexed_user_messages_definition(&user_table_id);
    let user_services = build_services(Arc::clone(&user_def), Arc::clone(&backend));
    let user_store = Arc::new(new_indexed_user_table_store(
        Arc::clone(&backend),
        &user_table_id,
        "id",
        storage_schema_for_table(&user_def).expect("user storage schema"),
        &user_def.scalar_indexes,
        &user_def.columns,
    ));
    for (seq, conversation_id, created_at) in [(1_i64, 1_i64, 10_i64), (2, 1, 20), (3, 2, 30)] {
        user_store
            .insert(
                &kalamdb_commons::ids::UserTableRowId::new(user_id.clone(), seq.into()),
                &UserTableRow {
                    user_id: user_id.clone(),
                    _version: seq.into(),
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(conversation_id))),
                        ("created_at_ms", ScalarValue::Int64(Some(created_at))),
                    ]),
                },
            )
            .expect("seed user hot path");
    }
    let user_engine = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            user_def,
            Arc::clone(&user_services.services),
            "id".to_string(),
            Arc::clone(&user_services.schema),
            HashMap::new(),
        )),
        Arc::clone(&user_store),
    );

    let shared_backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let shared_table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_hot_paths"));
    let shared_def = build_indexed_shared_messages_definition(&shared_table_id);
    let shared_services = build_services(Arc::clone(&shared_def), Arc::clone(&shared_backend));
    let shared_store = Arc::new(new_indexed_shared_table_store(
        shared_backend,
        &shared_table_id,
        "id",
        storage_schema_for_table(&shared_def).expect("shared storage schema"),
        &shared_def.scalar_indexes,
        &shared_def.columns,
    ));
    for (seq, conversation_id, created_at) in [(1_i64, 1_i64, 10_i64), (2, 1, 20), (3, 2, 30)] {
        shared_store
            .insert(
                &kalamdb_commons::ids::VersionId::from(seq),
                &SharedTableRow {
                    _version: kalamdb_commons::ids::VersionId::from(seq),
                    _deleted: false,
                    fields: row(vec![
                        ("id", ScalarValue::Int64(Some(seq))),
                        ("conversation_id", ScalarValue::Int64(Some(conversation_id))),
                        ("created_at_ms", ScalarValue::Int64(Some(created_at))),
                    ]),
                },
            )
            .expect("seed shared hot path");
    }
    let shared_engine = KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            shared_def,
            Arc::clone(&shared_services.services),
            "id".to_string(),
            Arc::clone(&shared_services.schema),
            HashMap::new(),
        )),
        Arc::clone(&shared_store),
    );

    let user_scan = user_engine
        .columnar_hot_scan(Some(&user_id), None, None, None, None, false)
        .await
        .expect("user columnar scan")
        .expect("user table executes columnar_hot_scan");
    let shared_scan = shared_engine
        .columnar_hot_scan(None, None, None, None, None, false)
        .await
        .expect("shared columnar scan")
        .expect("shared table executes columnar_hot_scan");
    assert_eq!(user_scan.0.num_rows(), 3);
    assert_eq!(shared_scan.0.num_rows(), 3);

    let user_sum = user_engine
        .sum_hot_covering_integers(Some(&user_id), &filters, "created_at_ms")
        .await
        .expect("user covering sum")
        .expect("user table executes sum_hot_covering_integers");
    let shared_sum = shared_engine
        .sum_hot_covering_integers(None, &filters, "created_at_ms")
        .await
        .expect("shared covering sum")
        .expect("shared table executes sum_hot_covering_integers");
    assert_eq!(user_sum, (2, 30));
    assert_eq!(shared_sum, user_sum);

    let seek = ScalarValue::Int64(Some(1));
    let user_updates = user_engine
        .plan_literal_equality_updates(
            &transaction_id,
            &user_id,
            None,
            None,
            "conversation_id",
            &seek,
            &assignments,
        )
        .await
        .expect("user equality plan")
        .expect("user table executes plan_literal_equality_updates");
    let shared_updates = shared_engine
        .plan_literal_equality_updates(
            &transaction_id,
            &user_id,
            None,
            None,
            "conversation_id",
            &seek,
            &assignments,
        )
        .await
        .expect("shared equality plan")
        .expect("shared table executes plan_literal_equality_updates");
    let mut user_keys: Vec<_> =
        user_updates.iter().map(|mutation| mutation.primary_key.clone()).collect();
    let mut shared_keys: Vec<_> =
        shared_updates.iter().map(|mutation| mutation.primary_key.clone()).collect();
    user_keys.sort();
    shared_keys.sort();
    assert_eq!(user_keys, ["1", "2"]);
    assert_eq!(shared_keys, user_keys);
}

#[tokio::test]
#[ntest::timeout(3000)]
async fn shared_force_policy_check_applies_using_and_with_check_through_kalam_provider() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("shared_rls_shell"));
    let table_def = build_shared_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        backend,
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let seq = kalamdb_commons::ids::VersionId::from(1);
    store
        .insert(
            &seq,
            &SharedTableRow {
                _version: seq,
                _deleted: false,
                fields: row(vec![
                    ("id", ScalarValue::Int64(Some(1))),
                    ("name", ScalarValue::Utf8(Some("secret".to_string()))),
                ]),
            },
        )
        .expect("seed shared row");
    let provider = KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );
    let user_id = UserId::new("member");
    let candidate = row(vec![
        ("id", ScalarValue::Int64(Some(1))),
        ("name", ScalarValue::Utf8(Some("secret".to_string()))),
    ]);
    assert!(
        provider
            .check_shared_rows_authorized(
                &user_id,
                Role::User,
                kalamdb_commons::PolicyCommand::Select,
                false,
                std::slice::from_ref(&candidate),
                None,
            )
            .await
            .is_err(),
        "USING read predicate denies a row when no policy is bound"
    );
    assert!(
        provider
            .check_shared_rows_authorized(
                &user_id,
                Role::User,
                kalamdb_commons::PolicyCommand::Insert,
                true,
                &[candidate],
                None,
            )
            .await
            .is_err(),
        "WITH CHECK denies a row when no policy is bound"
    );

    let member = session_with_role(&user_id, Role::User);
    let member_state = member.state();
    let plan = provider
        .scan_shared_relation(&member_state, None, &[], None)
        .await
        .expect("member scan");
    let batches = collect(plan, member_state.task_ctx()).await.expect("collect member scan");
    assert_eq!(total_rows(&batches), 0, "default deny hides shared rows");

    let admin = session_with_role(&user_id, Role::Dba);
    let admin_state = admin.state();
    let plan = provider
        .scan_shared_relation(&admin_state, None, &[], None)
        .await
        .expect("admin scan");
    let batches = collect(plan, admin_state.task_ctx()).await.expect("collect admin scan");
    assert_eq!(total_rows(&batches), 1, "policy bypass still returns the row");
}

#[tokio::test]
#[ntest::timeout(3000)]
async fn kalam_provider_insert_update_and_delete_typed_rows_without_sql() {
    let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
    let table_id = TableId::new(SchemaId::new("app"), TableName::new("direct_row_dml"));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        backend,
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );
    let user_id = UserId::new("direct-writer");
    let inserted = provider
        .insert_rows(
            &user_id,
            vec![row(vec![
                ("id", ScalarValue::Int64(Some(1))),
                ("name", ScalarValue::Utf8(Some("before".to_string()))),
            ])],
            &[kalamdb_commons::ids::VersionId::from(1)],
        )
        .await
        .expect("direct insert");
    assert_eq!(inserted, 1);

    let updated = provider
        .update_row_by_pk(
            &user_id,
            "1",
            row(vec![("name", ScalarValue::Utf8(Some("after".to_string())))]),
            kalamdb_commons::ids::VersionId::from(2),
        )
        .await
        .expect("direct update");
    assert!(updated);

    let deleted = provider
        .delete_row_by_pk(&user_id, "1", kalamdb_commons::ids::VersionId::from(3))
        .await
        .expect("direct delete");
    assert!(deleted);
}

const WIDE_COMMIT_ROWS: i64 = 25_000;

fn wide_commit_rows(duplicate_last: bool) -> (Vec<Row>, Vec<VersionId>) {
    let mut rows = Vec::with_capacity(WIDE_COMMIT_ROWS as usize);
    let mut versions = Vec::with_capacity(WIDE_COMMIT_ROWS as usize);
    for seq in 1..=WIDE_COMMIT_ROWS {
        let id = if duplicate_last && seq == WIDE_COMMIT_ROWS {
            1
        } else {
            seq
        };
        rows.push(row(vec![
            ("id", ScalarValue::Int64(Some(id))),
            ("name", ScalarValue::Utf8(Some(seq.to_string()))),
        ]));
        versions.push(VersionId::from(seq));
    }
    (rows, versions)
}

fn recording_user_provider(
    table_name: &str,
) -> (Arc<recording_backend::RecordingBackend>, KalamTableProvider, OwnedServices) {
    let recording = Arc::new(recording_backend::RecordingBackend::new());
    let backend: Arc<dyn StorageBackend> = recording.clone();
    let table_id = TableId::new(SchemaId::new("app"), TableName::new(table_name));
    let table_def = build_user_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_user_table_store(
        backend,
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("user storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::user(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        Arc::clone(&store),
    );
    (recording, provider, services)
}

fn recording_shared_provider(
    table_name: &str,
) -> (Arc<recording_backend::RecordingBackend>, KalamTableProvider, OwnedServices) {
    let recording = Arc::new(recording_backend::RecordingBackend::new());
    let backend: Arc<dyn StorageBackend> = recording.clone();
    let table_id = TableId::new(SchemaId::new("app"), TableName::new(table_name));
    let table_def = build_shared_table_definition(&table_id);
    let services = build_services(Arc::clone(&table_def), Arc::clone(&backend));
    let store = Arc::new(new_indexed_shared_table_store(
        backend,
        &table_id,
        "id",
        storage_schema_for_table(&table_def).expect("shared storage schema"),
        &table_def.scalar_indexes,
        &table_def.columns,
    ));
    let provider = KalamTableProvider::shared(
        Arc::new(TableProviderCore::new(
            table_def,
            Arc::clone(&services.services),
            "id".to_string(),
            Arc::clone(&services.schema),
            HashMap::new(),
        )),
        store,
    );
    (recording, provider, services)
}

#[tokio::test]
#[ntest::timeout(20_000)]
async fn user_commit_of_25000_rows_submits_one_storage_batch() {
    let user_id = UserId::new("wide-user");
    let (recording, provider, _services) = recording_user_provider("user_wide_commit");
    let (rows, versions) = wide_commit_rows(false);
    let before = recording.batch_calls();

    let inserted = provider
        .insert_user_batch_with_versions(&user_id, rows, &versions)
        .await
        .expect("25000 user rows");

    assert_eq!(inserted.len(), WIDE_COMMIT_ROWS as usize);
    assert_eq!(recording.batch_calls() - before, 1);
    let stored = provider
        .user_store()
        .expect("user store")
        .get(&UserTableRowId::new(user_id.clone(), versions[0]))
        .expect("read first row");
    assert!(stored.is_some());
}

#[tokio::test]
#[ntest::timeout(20_000)]
async fn user_commit_failure_on_last_row_writes_nothing() {
    let user_id = UserId::new("wide-user");
    let (recording, provider, _services) = recording_user_provider("user_wide_fail");
    let (rows, versions) = wide_commit_rows(true);
    let before = recording.batch_calls();

    let error = provider
        .insert_user_batch_with_versions(&user_id, rows, &versions)
        .await
        .expect_err("duplicate last primary key");

    assert!(error.to_string().contains("Primary key violation"), "{error}");
    assert_eq!(recording.batch_calls(), before);
    let stored = provider
        .user_store()
        .expect("user store")
        .get(&UserTableRowId::new(user_id, versions[0]))
        .expect("read after failed commit");
    assert!(stored.is_none());
}

#[tokio::test]
#[ntest::timeout(20_000)]
async fn shared_commit_of_25000_rows_submits_one_storage_batch() {
    let user_id = UserId::new("wide-shared");
    let (recording, provider, _services) = recording_shared_provider("shared_wide_commit");
    let (rows, versions) = wide_commit_rows(false);
    let before = recording.batch_calls();

    let inserted = provider
        .insert_shared_batch_with_versions(Some(&user_id), rows, &versions)
        .await
        .expect("25000 shared rows");

    assert_eq!(inserted.len(), WIDE_COMMIT_ROWS as usize);
    assert_eq!(recording.batch_calls() - before, 1);
    let stored = provider
        .shared_store()
        .expect("shared store")
        .get(&versions[0])
        .expect("read first shared row");
    assert!(stored.is_some());
}

#[tokio::test]
#[ntest::timeout(20_000)]
async fn shared_commit_failure_on_last_row_writes_nothing() {
    let user_id = UserId::new("wide-shared");
    let (recording, provider, _services) = recording_shared_provider("shared_wide_fail");
    let (rows, versions) = wide_commit_rows(true);
    let before = recording.batch_calls();

    let error = provider
        .insert_shared_batch_with_versions(Some(&user_id), rows, &versions)
        .await
        .expect_err("duplicate last primary key");

    assert!(error.to_string().contains("Primary key violation"), "{error}");
    assert_eq!(recording.batch_calls(), before);
    let stored = provider
        .shared_store()
        .expect("shared store")
        .get(&versions[0])
        .expect("read after failed shared commit");
    assert!(stored.is_none());
}
