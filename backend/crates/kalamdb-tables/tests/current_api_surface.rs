fn uses_current_table_provider_surface() {
    use datafusion::datasource::TableProvider;
    fn _assert_trait<T: TableProvider>() {}
}

fn uses_current_execution_plan_surface() {
    use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
    fn _assert_trait<T: ExecutionPlan>() {}
    fn _accept(_props: PlanProperties) {}
}

fn uses_shared_exec_surface() {
    use kalamdb_datafusion_sources::exec::{DeferredBatchExec, DeferredBatchSource};
    fn _builder(_source: std::sync::Arc<dyn DeferredBatchSource>) -> DeferredBatchExec {
        DeferredBatchExec::new(_source)
    }
}

#[test]
fn current_api_surface_is_reachable() {
    uses_current_table_provider_surface();
    uses_current_execution_plan_surface();
    uses_shared_exec_surface();
}
