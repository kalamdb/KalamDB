//! Linked together so CI does not link the full engine once per source file.

#[path = "support/mod.rs"]
mod support;

#[path = "sql/autocommit_perf_regression.rs"]
mod autocommit_perf_regression;
#[path = "sql/prepared_metadata_cache.rs"]
mod prepared_metadata_cache;
#[path = "sql/session_tx_reconciliation.rs"]
mod session_tx_reconciliation;
#[path = "sql/sql_autocommit_regression.rs"]
mod sql_autocommit_regression;
#[path = "sql/sql_cached_point_get.rs"]
mod sql_cached_point_get;
#[path = "sql/sql_default_select_order.rs"]
mod sql_default_select_order;
#[path = "sql/sql_file_cleanup.rs"]
mod sql_file_cleanup;
#[path = "sql/statement_plan_once.rs"]
mod statement_plan_once;
#[path = "sql/test_all_sql_functions.rs"]
mod test_all_sql_functions;
#[path = "sql/test_context_functions.rs"]
mod test_context_functions;
#[path = "sql/test_cte_support.rs"]
mod test_cte_support;
#[path = "sql/test_datafusion55_sql_features.rs"]
mod test_datafusion55_sql_features;
#[path = "sql/test_information_schema_columns.rs"]
mod test_information_schema_columns;
#[path = "sql/test_information_schema_parameters.rs"]
mod test_information_schema_parameters;
#[path = "sql/test_typed_handlers.rs"]
mod test_typed_handlers;
#[path = "sql/test_vector_search_sql.rs"]
mod test_vector_search_sql;
