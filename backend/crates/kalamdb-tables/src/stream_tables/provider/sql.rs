// Manual Debug to satisfy DataFusion's TableProvider: Debug bound
impl std::fmt::Debug for StreamTableEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let table_id = self.core.table_id_arc();
        f.debug_struct("StreamTableEngine")
            .field("table_id", &table_id)
            .field("table_type", &self.core.table_type())
            .field("ttl_seconds", &self.ttl_seconds)
            .field("primary_key_field_name", &self.core.primary_key_field_name())
            .finish()
    }
}

// Implement DataFusion TableProvider trait
#[async_trait]
impl TableProvider for StreamTableEngine {
    fn schema(&self) -> SchemaRef {
        self.schema_ref()
    }

    fn table_type(&self) -> datafusion::logical_expr::TableType {
        datafusion::logical_expr::TableType::Base
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.core.get_column_default(column)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        kalamdb_session_datafusion::check_user_table_access(state, self.core.table_id())
            .map_err(session_error_to_datafusion)?;
        self.validate_transaction_table_access(state)?;
        self.ensure_leader_read(state).await.map_err(crate::error::into_datafusion)?;

        let (user_id, role) = extract_user_context(state).map_err(crate::error::into_datafusion)?;

        let command = scan_command(state);
        let role = policy_role(state, self.core.table_type(), role, command);
        let policies = self
            .authorization
            .bind_policies(&self.core, user_id, role, command, false)
            .map_err(crate::error::into_datafusion)?;
        let authorization = if policies.bypasses_rls() {
            None
        } else {
            Some(
                self.authorization
                    .bind_authorization(&self.core, &policies, None)
                    .await
                    .map_err(crate::error::into_datafusion)?,
            )
        };
        let descriptor = self.scan_descriptor(projection, filters, limit);
        let combined_filter = combined_filter(filters);
        let crate::utils::base::PlannedScanOutput {
            output_projection,
            output_schema,
            physical_filter,
        } = crate::utils::base::plan_scan_output(
            state,
            &descriptor.schema,
            projection,
            descriptor.projection.as_deref(),
            !filters.is_empty(),
            combined_filter.clone(),
        )?;

        let source = Arc::new(StreamScanSource {
            core: Arc::clone(&self.core),
            store: Arc::clone(&self.store),
            ttl_seconds: self.ttl_seconds,
            user_id: user_id.clone(),
            authorization,
            descriptor,
            filter: combined_filter,
            physical_filter,
            output_projection,
            output_schema,
        });

        if scan_diagnostics_enabled(state) {
            Ok(Arc::new(DeferredBatchExec::new_with_scan_diagnostics(source)))
        } else {
            Ok(Arc::new(DeferredBatchExec::new(source)))
        }
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(pushdown_results_for_filters(filters, |filter| self.filter_capability(filter)))
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        check_user_table_write_access(state, self.core.table_id())
            .map_err(session_error_to_datafusion)?;

        if insert_op != InsertOp::Append {
            return Err(DataFusionError::Plan(format!(
                "{} is not supported for stream tables",
                insert_op
            )));
        }

        let (user_id, role) =
            extract_user_context(state).map_err(|e| DataFusionError::Execution(e.to_string()))?;

        let rows = kalamdb_datafusion_sources::dml::collect_input_rows(state, input).await?;
        let role = policy_role(state, self.core.table_type(), role, PolicyCommand::Insert);
        let policies = self
            .authorization
            .bind_policies(&self.core, user_id, role, PolicyCommand::Insert, true)
            .map_err(crate::error::into_datafusion)?;
        self.authorization
            .ensure_rows_authorized(&self.core, &policies, &rows, None, "WITH CHECK")
            .await?;
        let mut versions = Vec::with_capacity(rows.len());
        for _ in 0..rows.len() {
            let sequence = self.core.services.commit_sequence_source.allocate_next();
            let version = VersionId::try_from_local_sequence(sequence)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            versions.push(version);
        }
        let inserted = self
            .insert_batch(user_id, rows, &versions)
            .await
            .map_err(crate::error::into_datafusion)?;
        kalamdb_datafusion_sources::dml::rows_affected_plan(state, inserted.len() as u64).await
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        check_user_table_write_access(state, self.core.table_id())
            .map_err(session_error_to_datafusion)?;

        let (user_id, role) =
            extract_user_context(state).map_err(|e| DataFusionError::Execution(e.to_string()))?;

        // This path changes only the local log. A peer would keep the events, so
        // refuse before any event is removed. A cluster section with no peers is
        // still one node, and that node can delete its own log.
        if self.core.services.cluster_coordinator.has_remote_cluster_peers().await {
            return Err(DataFusionError::Plan(
                "DELETE with a SQL predicate is not supported for STREAM tables in cluster mode"
                    .to_string(),
            ));
        }

        // `_version` names one event. The primary key does not: it can repeat in a
        // stream, and a stream can have none.
        let schema = self.schema_ref();
        let projection = kalamdb_datafusion_sources::dml::dml_scan_projection(
            &schema,
            &filters,
            &[],
            &[SystemColumnNames::VERSION],
        )?;
        let delete_state = session_state_with_rls_command(state, PolicyCommand::Delete)?;
        let mut versions = HashSet::new();
        crate::utils::datafusion_dml::visit_matching_batches(
            self,
            &delete_state,
            &filters,
            projection.as_deref(),
            |batch| {
                let column = batch
                    .column_by_name(SystemColumnNames::VERSION)
                    .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "Stream scan did not return the event version".to_string(),
                        )
                    })?;
                for version in column.iter().flatten() {
                    versions.insert(
                        VersionId::try_from_i64(version)
                            .map_err(|error| DataFusionError::Execution(error.to_string()))?,
                    );
                }
                Ok(())
            },
        )
        .await?;

        let role = policy_role(state, self.core.table_type(), role, PolicyCommand::Delete);
        self.check_delete_versions(user_id, role, &versions)
            .await
            .map_err(crate::error::into_datafusion)?;
        let deleted = self
            .delete_events(user_id, versions)
            .await
            .map_err(crate::error::into_datafusion)?;
        kalamdb_datafusion_sources::dml::rows_affected_plan(state, deleted as u64).await
    }

    async fn update(
        &self,
        _state: &dyn Session,
        _assignments: Vec<(String, Expr)>,
        _filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Plan("UPDATE not supported for STREAM tables".to_string()))
    }
}

// KalamTableProvider: extends TableProvider with KalamDB-specific DML
#[async_trait]
impl crate::utils::dml_provider::TableRowDml for StreamTableEngine {
    async fn insert_rows(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<usize, KalamDbError> {
        let keys = self.insert_batch(user_id, rows, versions).await?;
        Ok(keys.len())
    }

    async fn insert_rows_returning(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<ScalarValue>, KalamDbError> {
        let keys = self.insert_batch(user_id, rows, versions).await?;
        Ok(keys.into_iter().map(|k| ScalarValue::Int64(Some(k.version.as_i64()))).collect())
    }
}
