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

    pub async fn delete_by_id_field(
        &self,
        user_id: &UserId,
        id_value: &str,
        version: VersionId,
    ) -> Result<bool, KalamDbError> {
        BaseTableProvider::delete_by_id_field(self, user_id, id_value, version).await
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
    /// Hard delete by PK is handled by a scan in `delete_by_pk_value`.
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
        // STREAM tables support DELETE by PK value for hard delete
        // PK column is typically an auto-generated ID (e.g., ULID(), event_id, etc.)

        // Scan all rows for this user to find matching PK values
        // Note: This is O(n) but STREAM tables are typically append-only with TTL eviction
        let rows = self.store.scan_user(user_id, None, usize::MAX).map_err(|e| {
            KalamDbError::InvalidOperation(format!("Failed to scan stream table keys: {}", e))
        })?;

        let pk_name = self.primary_key_field_name();
        let mut deleted_count = 0;

        for (key, entity) in rows {
            // Check if PK column matches the target value
            if let Some(row_pk_value) = entity.fields.get(pk_name) {
                let row_pk_str = match row_pk_value {
                    ScalarValue::Utf8(Some(s)) => s.clone(),
                    ScalarValue::Int64(Some(i)) => i.to_string(),
                    ScalarValue::Int32(Some(i)) => i.to_string(),
                    _ => continue,
                };

                if row_pk_str == pk_value {
                    // Delete this row
                    self.store.delete(&key).map_err(|e| {
                        KalamDbError::InvalidOperation(format!(
                            "Failed to delete stream event: {}",
                            e
                        ))
                    })?;

                    deleted_count += 1;

                    let notification_service = self.core.services.notification_service.clone();
                    let table_id = self.core.table_id().clone();
                    let scope = kalamdb_system::live_notify_scope(
                        kalamdb_commons::TableType::Stream,
                        Some(user_id),
                    );
                    if notification_service.has_subscribers(scope.as_ref(), &table_id) {
                        let row_id_str =
                            format!("{}:{}", key.user_id().as_str(), key.version().as_i64());
                        let notification =
                            ChangeNotification::delete_hard(table_id.clone(), row_id_str);
                        kalamdb_system::publish_live_table_change(
                            Some(notification_service.as_ref()),
                            kalamdb_commons::TableType::Stream,
                            Some(user_id),
                            &table_id,
                            notification,
                        );
                    }
                }
            }
        }

        Ok(deleted_count > 0)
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
