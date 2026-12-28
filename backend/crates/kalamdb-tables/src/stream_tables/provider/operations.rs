impl StreamTableEngine {
    /// Create a new stream table provider
    ///
    /// # Arguments
    /// * `core` - Shared core with services, schema, pk_name, etc.
    /// * `store` - StreamTableStore for this table (hot-only)
    /// * `ttl_seconds` - Optional TTL for event eviction
    pub fn new(
        core: Arc<TableProviderCore>,
        store: Arc<StreamTableStore>,
        ttl_seconds: Option<u64>,
    ) -> Self {
        Self {
            authorization: TableAuthorization::new(),
            core,
            store,
            ttl_seconds,
        }
    }

    /// Build a complete Row from StreamTableRow including system column (_seq)
    ///
    /// This ensures live query notifications include all columns, not just user-defined fields.
    /// Stream tables don't have _deleted column.
    fn build_notification_row(entity: &StreamTableRow) -> Row {
        crate::utils::base::build_stream_notification_row(&entity.fields, entity._version)
    }

    fn now_millis() -> Result<u64, KalamDbError> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .into_invalid_operation("System time error")
            .map(|d| d.as_millis() as u64)
    }

    /// Recheck DELETE policies on the exact events this statement will remove.
    pub async fn check_delete_versions(
        &self,
        user_id: &UserId,
        role: Role,
        versions: &HashSet<VersionId>,
    ) -> Result<(), KalamDbError> {
        if versions.is_empty() {
            return Ok(());
        }
        let policies = self.authorization.bind_policies(
            &self.core,
            user_id,
            role,
            PolicyCommand::Delete,
            false,
        )?;
        if policies.bypasses_rls() {
            return Ok(());
        }
        let denied =
            || KalamDbError::InvalidOperation("row-level security denied STREAM DELETE".into());
        if policies.is_default_deny() {
            return Err(denied());
        }
        let auth = self.authorization.bind_authorization(&self.core, &policies, None).await?;
        let store = self.store_arc();
        let user = user_id.clone();
        let versions = versions.clone();
        let now = Self::now_millis()?;
        let allowed = tokio::task::spawn_blocking(move || {
            let mut allowed = true;
            store
                .for_each_user_streaming_page(&user, None, None, now, 8192, None, |page| {
                    allowed = auth.authorizes_all(page.iter().filter_map(|(key, row)| {
                        versions.contains(&key.version()).then_some(&row.fields)
                    }));
                    Ok(allowed)
                })
                .map(|()| allowed)
        })
        .await
        .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?
        .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?;
        if !allowed {
            return Err(denied());
        }
        Ok(())
    }

    /// Hard deletes remove every event for a key. Recheck all matching
    /// images so an allowed duplicate cannot delete a hidden event.
    pub async fn check_delete_keys(
        &self,
        user_id: &UserId,
        role: Role,
        keys: &[String],
    ) -> Result<(), KalamDbError> {
        let policies = self.authorization.bind_policies(
            &self.core,
            user_id,
            role,
            PolicyCommand::Delete,
            false,
        )?;
        if policies.bypasses_rls() {
            return Ok(());
        }
        let denied =
            || KalamDbError::InvalidOperation("row-level security denied STREAM DELETE".into());
        if policies.is_default_deny() {
            return Err(denied());
        }
        let auth = self.authorization.bind_authorization(&self.core, &policies, None).await?;
        let store = self.store_arc();
        let user = user_id.clone();
        let pk_column = self.primary_key_field_name().to_owned();
        let keys: HashSet<String> = keys.iter().cloned().collect();
        let now = Self::now_millis()?;
        let allowed = tokio::task::spawn_blocking(move || {
            let mut allowed = true;
            store
                .for_each_user_streaming_page(&user, None, None, now, 8192, None, |page| {
                    allowed = auth.authorizes_all(page.iter().filter_map(|(_, row)| {
                        let key = row.fields.get(&pk_column)?;
                        keys.contains(&key.to_string()).then_some(&row.fields)
                    }));
                    Ok(allowed)
                })
                .map(|()| allowed)
        })
        .await
        .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?
        .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?;
        if !allowed {
            return Err(denied());
        }
        Ok(())
    }

    /// Expose the underlying store for maintenance jobs such as stream eviction.
    pub fn store_arc(&self) -> Arc<StreamTableStore> {
        self.store.clone()
    }

    pub fn primary_key_name(&self) -> &str {
        BaseTableProvider::<StreamTableRowId, StreamTableRow>::core(self).primary_key_field_name()
    }

    pub async fn insert(
        &self,
        user_id: &UserId,
        row_data: Row,
        version: VersionId,
    ) -> Result<StreamTableRowId, KalamDbError> {
        BaseTableProvider::insert(self, user_id, row_data, version).await
    }

    pub async fn insert_batch(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<StreamTableRowId>, KalamDbError> {
        BaseTableProvider::insert_batch(self, user_id, rows, versions).await
    }

    pub async fn update_by_id_field(
        &self,
        user_id: &UserId,
        id_value: &str,
        updates: Row,
        version: VersionId,
    ) -> Result<Option<StreamTableRowId>, KalamDbError> {
        BaseTableProvider::update_by_id_field(self, user_id, id_value, updates, version).await
    }

    pub async fn find_row_key_by_id_field(
        &self,
        user_id: &UserId,
        id_value: &str,
    ) -> Result<Option<StreamTableRowId>, KalamDbError> {
        BaseTableProvider::find_row_key_by_id_field(self, user_id, id_value).await
    }

    pub async fn update(
        &self,
        user_id: &UserId,
        key: &StreamTableRowId,
        updates: Row,
        version: VersionId,
    ) -> Result<Option<StreamTableRowId>, KalamDbError> {
        BaseTableProvider::update(self, user_id, key, updates, version).await
    }

    /// Hard-delete every visible event of `user_id` whose primary key is `pk_value`.
    ///
    /// A stream key is not unique, so this can remove several events. A stream
    /// without a declared primary key is keyed by `_version`, which names one event.
    /// Returns the number of removed events.
    pub async fn delete_events_by_pk_value(
        &self,
        user_id: &UserId,
        pk_value: &str,
    ) -> Result<usize, KalamDbError> {
        let pk_name = self.core.primary_key_field_name();
        if pk_name == SystemColumnNames::VERSION {
            let version = VersionId::from_decimal_str(pk_value)
                .into_invalid_operation("Invalid stream event version")?;
            return self.delete_events(user_id, HashSet::from([version])).await;
        }

        let schema = self.schema_ref();
        let pk_index =
            schema.index_of(pk_name).into_invalid_operation("Failed to resolve stream primary key")?;
        let ttl_ms = self.ttl_seconds.map(|seconds| seconds * 1000);
        let now_ms = Self::now_millis()?;
        let store = Arc::clone(&self.store);
        let scan_user = user_id.clone();
        let target = pk_value.to_string();
        let versions = tokio::task::spawn_blocking(move || {
            let pk_field = schema.field(pk_index);
            let mut versions = HashSet::new();
            store.for_each_user_streaming_page(
                &scan_user,
                None,
                ttl_ms,
                now_ms,
                8_192,
                None,
                |page| {
                    for (key, entity) in page {
                        let Some(value) = entity.fields.get(pk_field.name()) else {
                            continue;
                        };
                        if value.is_null() {
                            continue;
                        }
                        // File-backed rows decode UUIDs as plain Binary, so restore the
                        // column type before comparing.
                        let key_text = coerce_scalar_for_arrow_field(value.clone(), pk_field)
                            .and_then(|value| scalar_to_pk_string(&value))
                            .map_err(|error| {
                                StorageError::SerializationError(format!(
                                    "stream event {} has an unreadable primary key: {error}",
                                    key.version().as_i64()
                                ))
                            })?;
                        if key_text == target {
                            versions.insert(key.version());
                        }
                    }
                    Ok(true)
                },
            )?;
            Ok::<_, StorageError>(versions)
        })
        .await
        .into_invalid_operation("Stream key scan task failed")?
        .into_invalid_operation("Failed to scan stream table keys")?;

        self.delete_events(user_id, versions).await
    }

    /// Hard-delete exactly the events in `versions`, then publish one DELETE for each.
    ///
    /// Returns the number of events that this call removed. Events that expired, or
    /// that a concurrent delete removed first, are not counted or published.
    async fn delete_events(
        &self,
        user_id: &UserId,
        versions: HashSet<VersionId>,
    ) -> Result<usize, KalamDbError> {
        if versions.is_empty() {
            return Ok(0);
        }
        let publication = Arc::clone(self.store.publication_lock(user_id)).write_owned().await;
        let ttl_ms = self.ttl_seconds.map(|seconds| seconds * 1000);
        let now_ms = Self::now_millis()?;
        let engine = self.clone();
        let user_id = user_id.clone();
        // Publishing stays in the same task as the removal. A cancelled request then
        // cannot remove events without telling their subscribers.
        tokio::task::spawn_blocking(move || {
            let _publication = publication;
            let mut removed = Vec::new();
            let outcome =
                engine.store.remove_events(&user_id, &versions, ttl_ms, now_ms, &mut removed);
            engine.publish_deleted_events(&user_id, &removed);
            outcome.map(|()| removed.len())
        })
        .await
        .into_invalid_operation("Stream delete task failed")?
        .into_invalid_operation("Failed to delete stream events")
    }

    fn publish_deleted_events(
        &self,
        user_id: &UserId,
        removed: &[(StreamTableRowId, StreamTableRow)],
    ) {
        let table_id = self.core.table_id();
        let service = &self.core.services.notification_service;
        let scope = live_notify_scope(TableType::Stream, Some(user_id));
        if removed.is_empty() || !service.has_subscribers(scope.as_ref(), table_id) {
            return;
        }
        let schema = self.schema_ref();
        for (key, entity) in removed {
            // Subscription filters compare typed values, and file-backed rows lose
            // some types (UUID reads back as Binary).
            let fields = match crate::versioned::coerce_row_batch(
                vec![entity.fields.clone()],
                &schema,
            ) {
                Ok(mut rows) => rows.pop().unwrap_or_else(|| entity.fields.clone()),
                Err(error) => {
                    log::error!("Deleted stream event published with stored types: {error}");
                    entity.fields.clone()
                },
            };
            let event = crate::utils::base::build_stream_notification_row(&fields, entity._version);
            let row_id = format!("{}:{}", key.user_id().as_str(), key.version().as_i64());
            publish_live_table_change(
                Some(service.as_ref()),
                TableType::Stream,
                Some(user_id),
                table_id,
                ChangeNotification::delete_event(table_id.clone(), event, row_id),
            );
        }
    }
}

impl SourceProvider for StreamTableEngine {
    fn filter_capability(&self, _filter: &Expr) -> FilterCapability {
        FilterCapability::Exact
    }

    fn scan_descriptor(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> ScanDescriptor {
        merged_projection_scan_descriptor(self.schema_ref(), projection, filters, limit)
    }
}

#[async_trait]
impl BaseTableProvider<StreamTableRowId, StreamTableRow> for StreamTableEngine {
    fn core(&self) -> &crate::utils::base::TableProviderCore {
        &self.core
    }

    fn construct_row_from_parquet_data(
        &self,
        user_id: &UserId,
        row_data: &crate::utils::version_resolution::ParquetRowData,
    ) -> Result<Option<(StreamTableRowId, StreamTableRow)>, KalamDbError> {
        let row_key = StreamTableRowId::new(user_id.clone(), row_data.version);
        let row = StreamTableRow {
            user_id: user_id.clone(),
            _version: row_data.version,
            _timestamp: match row_data
                .fields
                .get(kalamdb_commons::constants::SystemColumnNames::TIMESTAMP)
            {
                Some(datafusion::common::ScalarValue::Int64(Some(ts))) => *ts,
                _ => 0,
            },
            fields: row_data.fields.clone(),
        };
        Ok(Some((row_key, row)))
    }

    /// Stream tables are append-only and do not support UPDATE-by-key lookups.
    /// Hard delete by PK is handled by a scan in `delete_events_by_pk_value`.
    async fn find_row_key_by_id_field(
        &self,
        _user_id: &UserId,
        _id_value: &str,
    ) -> Result<Option<StreamTableRowId>, KalamDbError> {
        // Stream tables do not maintain a mutable PK lookup path for UPDATE.
        Ok(None)
    }

    async fn insert(
        &self,
        user_id: &UserId,
        row_data: Row,
        version: VersionId,
    ) -> Result<StreamTableRowId, KalamDbError> {
        let user_id = user_id.clone();
        let now_ms = Self::now_millis()?;
        let entity = StreamTableRow {
            user_id: user_id.clone(),
            _version: version,
            _timestamp: now_ms as i64,
            fields: row_data,
        };
        let row_key = StreamTableRowId::new(user_id.clone(), version);

        let _publication = self.store.publication_lock(&user_id).read().await;
        self.store.put(&row_key, &entity).map_err(|e| {
            KalamDbError::InvalidOperation(format!("Failed to insert stream event: {}", e))
        })?;

        crate::versioned::fanout_row_change(
            &self.core,
            Some(&user_id),
            Some(&user_id),
            kalamdb_commons::models::TopicOp::Insert,
            || Self::build_notification_row(&entity),
            ChangeNotification::insert,
        )
        .await;

        Ok(row_key)
    }

    async fn insert_batch(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<StreamTableRowId>, KalamDbError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }

        let row_count = rows.len();
        let span = tracing::debug_span!(
            "stream.insert_batch",
            table_id = %self.core.table_id(),
            user_id = %user_id.as_str(),
            row_count
        );
        async move {
            let coerced_rows = crate::versioned::coerce_row_batch(rows, &self.schema_ref())?;
            let row_count = coerced_rows.len();

            if versions.len() != row_count {
                return Err(KalamDbError::InvalidOperation(format!(
                    "versions length {} does not match rows length {}",
                    versions.len(),
                    row_count
                )));
            }

            let now_ms = Self::now_millis()?;
            let user_id_owned = user_id.clone();
            let versions_owned: Vec<VersionId> = versions.to_vec();
            let entries = tokio::task::spawn_blocking(move || {
                let mut entries: Vec<(StreamTableRowId, StreamTableRow)> =
                    Vec::with_capacity(row_count);
                for (row_data, version) in coerced_rows.into_iter().zip(versions_owned) {
                    let row_key = StreamTableRowId::new(user_id_owned.clone(), version);
                    entries.push((
                        row_key,
                        StreamTableRow {
                            user_id: user_id_owned.clone(),
                            _version: version,
                            _timestamp: now_ms as i64,
                            fields: row_data,
                        },
                    ));
                }
                entries
            })
            .await
            .map_err(|e| KalamDbError::InvalidOperation(format!("spawn_blocking error: {}", e)))?;

            let _publication = self.store.publication_lock(user_id).read().await;
            self.store.put_batch(&entries).map_err(|e| {
                KalamDbError::InvalidOperation(format!(
                    "Failed to batch insert stream events: {}",
                    e
                ))
            })?;

            let row_keys: Vec<StreamTableRowId> =
                entries.iter().map(|(row_key, _)| row_key.clone()).collect();

            crate::versioned::fanout_insert_notifications(
                &self.core,
                Some(user_id),
                Some(user_id),
                || {
                    entries
                        .iter()
                        .map(|(_row_key, entity)| Self::build_notification_row(entity))
                        .collect()
                },
            )
            .await;

            Ok(row_keys)
        }
        .instrument(span)
        .await
    }

    async fn update(
        &self,
        _user_id: &UserId,
        _key: &StreamTableRowId,
        _updates: Row,
        _version: VersionId,
    ) -> Result<Option<StreamTableRowId>, KalamDbError> {
        Err(KalamDbError::InvalidOperation(
            "UPDATE is not supported for STREAM tables".to_string(),
        ))
    }

    async fn update_by_pk_value(
        &self,
        _user_id: &UserId,
        _pk_value: &str,
        _updates: Row,
        _version: VersionId,
    ) -> Result<Option<StreamTableRowId>, KalamDbError> {
        Err(KalamDbError::InvalidOperation(
            "UPDATE is not supported for STREAM tables".to_string(),
        ))
    }

    async fn delete_by_pk_value(
        &self,
        user_id: &UserId,
        pk_value: &str,
        _version: VersionId,
    ) -> Result<bool, KalamDbError> {
        Ok(self.delete_events_by_pk_value(user_id, pk_value).await? > 0)
    }

    async fn scan_with_version_resolution_to_kvs_async(
        &self,
        user_id: &UserId,
        _filter: Option<&Expr>,
        since_seq: Option<VersionId>,
        limit: Option<usize>,
        _keep_deleted: bool,
        _cold_columns: Option<&[String]>,
        _snapshot_commit_seq: Option<VersionId>,
    ) -> Result<Vec<(StreamTableRowId, StreamTableRow)>, KalamDbError> {
        // since_seq is exclusive, so start at seq + 1
        let start_seq = since_seq
            .map(|seq| VersionId::try_from_i64(seq.as_i64().saturating_add(1)).unwrap_or(seq));

        let ttl_ms = self.ttl_seconds.map(|s| s * 1000);
        let now_ms = Self::now_millis()?;
        let results = match limit {
            Some(scan_limit) => {
                self.store
                    .scan_user_streaming_async(user_id, start_seq, scan_limit, ttl_ms, now_ms)
                    .await
            },
            None => {
                let store = self.store.clone();
                let user_id = user_id.clone();
                tokio::task::spawn_blocking(move || {
                    let mut results = Vec::new();
                    store.for_each_user_streaming_page(
                        &user_id,
                        start_seq,
                        ttl_ms,
                        now_ms,
                        8_192,
                        None,
                        |page| {
                            results.extend(page);
                            Ok(true)
                        },
                    )?;
                    Ok(results)
                })
                .await
                .map_err(|error| {
                    KalamDbError::InvalidOperation(format!("stream scan task failed: {error}"))
                })?
            },
        }
        .map_err(|e| {
            KalamDbError::InvalidOperation(format!(
                "Failed to scan stream table hot storage: {}",
                e
            ))
        })?;

        // TODO(phase 13.6): Apply filter expression for simple predicates if provided
        Ok(results)
    }
}
