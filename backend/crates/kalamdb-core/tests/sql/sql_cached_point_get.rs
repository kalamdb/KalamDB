use std::{collections::HashMap, sync::Arc};

use crate::support::{
    create_cluster_app_context, create_context_files_table, create_executor, create_shared_table,
    create_user_table, execute_ok, execute_ok_with_params, insert_sql, observer_exec_ctx,
    result_rows, unique_namespace,
};
use datafusion_common::ScalarValue;
use kalamdb_commons::{
    models::{
        datatypes::KalamDataType,
        schemas::{ColumnDefinition, TableDefinition, TableOptions},
        KalamCellValue, TableId, TableName, UserId,
    },
    schemas::ColumnDefault,
    Role, TableType,
};
use kalamdb_core::{
    app_context::AppContext,
    sql::{ExecutionContext, ExecutionResult, SqlExecutor},
};

fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn file_ref_json(id: &str, sha256: &str) -> String {
    format!(
        r#"{{"id":"{id}","sub":"f0001","name":"index.md","size":12,"mime":"text/markdown","sha256":"{sha256}"}}"#
    )
}

fn cell_text(row: &HashMap<String, KalamCellValue>, column: &str) -> String {
    let value = row
        .get(column)
        .unwrap_or_else(|| panic!("missing column '{column}' in {row:?}"));
    if let Some(text) = value.as_str() {
        return text.to_string();
    }
    if let Some(number) = value.as_i64() {
        return number.to_string();
    }
    value.to_string()
}

fn file_ref_sha256(row: &HashMap<String, KalamCellValue>) -> String {
    let value = row.get("file_ref").unwrap_or_else(|| panic!("missing file_ref in {row:?}"));
    if let Some(text) = value.as_str() {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(text) {
            if let Some(sha) = parsed.get("sha256").and_then(|sha| sha.as_str()) {
                return sha.to_string();
            }
        }
        return text.to_string();
    }
    if let Some(sha) = value.get("sha256").and_then(|sha| sha.as_str()) {
        return sha.to_string();
    }
    panic!("file_ref was not a FileRef JSON value: {value}");
}

fn assert_single_column(row: &HashMap<String, KalamCellValue>, column: &str) {
    assert!(
        row.contains_key(column),
        "expected column '{column}', got {:?}",
        row.keys().collect::<Vec<_>>()
    );
    assert!(
        row.keys().filter(|name| *name != column).all(|name| name.starts_with('_')),
        "SELECT {column} must not expose other user columns, got {:?}",
        row.keys().collect::<Vec<_>>()
    );
}

async fn create_stream_table(app_ctx: &Arc<AppContext>, table_name: &str) -> TableId {
    let table_id =
        TableId::new(unique_namespace("sql_point_get_stream"), TableName::new(table_name));
    let id_col = ColumnDefinition::new(
        1,
        "id".to_string(),
        1,
        KalamDataType::BigInt,
        false,
        true,
        false,
        ColumnDefault::None,
        None,
    );
    let name_col = ColumnDefinition::simple(2, "name", 2, KalamDataType::Text);
    let mut table_def = TableDefinition::new(
        table_id.namespace_id().clone(),
        table_id.table_name().clone(),
        TableType::Stream,
        vec![id_col, name_col],
        TableOptions::stream(120),
        None,
    )
    .expect("create stream table definition");
    app_ctx
        .system_columns_service()
        .add_system_columns(&mut table_def)
        .expect("add system columns");
    app_ctx
        .schema_registry()
        .register_table(table_def)
        .expect("register stream table");
    table_id
}

fn assert_name_point_get(label: &str, result: ExecutionResult, expected_name: &str) {
    let rows = result_rows(result);
    assert_eq!(rows.len(), 1, "{label} should return one row");
    assert_single_column(&rows[0], "name");
    assert_eq!(
        cell_text(&rows[0], "name"),
        expected_name,
        "{label} must return the selected name, not the primary key"
    );
}

async fn repeat_name_lookup(
    executor: &SqlExecutor,
    exec_ctx: &ExecutionContext,
    sql: &str,
    params: Vec<ScalarValue>,
    expected_name: &str,
    repeats: usize,
) {
    for i in 0..repeats {
        let result = execute_ok_with_params(executor, exec_ctx, sql, params.clone()).await;
        assert_name_point_get(&format!("lookup {i}"), result, expected_name);
    }
}

#[tokio::test]
#[ntest::timeout(20000)]
async fn cached_point_get_keeps_file_ref_select_list_after_update() {
    let (app_ctx, _test_db) = create_cluster_app_context().await;
    let table_id = create_context_files_table(
        &app_ctx,
        &unique_namespace("sql_point_get_files"),
        "context_files",
    )
    .await;
    let executor = create_executor(Arc::clone(&app_ctx));
    let exec_ctx = ExecutionContext::new(
        UserId::from("sql-point-get-file-user"),
        Role::User,
        app_ctx.base_session_context(),
    );

    let first_sha = "7505522b895796b845b734eab8baef4a60b6fe224cc2615978ee26a768bdb392";
    let second_sha = "8505522b895796b845b734eab8baef4a60b6fe224cc2615978ee26a768bdb393";
    let first_ref = file_ref_json("328909262921138176", first_sha);
    let second_ref = file_ref_json("328909262921138177", second_sha);
    let qualified = format!("{}.{}", table_id.namespace_id(), table_id.table_name());

    execute_ok(
        &executor,
        &exec_ctx,
        &format!(
            "INSERT INTO {qualified} (path, file_ref) VALUES ('index.md', {})",
            sql_string(&first_ref)
        ),
    )
    .await;

    let select_file_ref = format!("SELECT file_ref FROM {qualified} WHERE path = $1");
    let path_param = vec![ScalarValue::Utf8(Some("index.md".to_string()))];

    for i in 0..4 {
        let rows = result_rows(
            execute_ok_with_params(&executor, &exec_ctx, &select_file_ref, path_param.clone())
                .await,
        );
        assert_eq!(rows.len(), 1, "file_ref lookup {i} should return one row");
        assert_single_column(&rows[0], "file_ref");
        assert_eq!(
            file_ref_sha256(&rows[0]),
            first_sha,
            "file_ref lookup {i} must keep the FILE column, not return path"
        );
    }

    execute_ok(
        &executor,
        &exec_ctx,
        &format!(
            "UPDATE {qualified} SET file_ref = {} WHERE path = 'index.md'",
            sql_string(&second_ref)
        ),
    )
    .await;

    let updated = result_rows(
        execute_ok_with_params(&executor, &exec_ctx, &select_file_ref, path_param.clone()).await,
    );
    assert_eq!(file_ref_sha256(&updated[0]), second_sha);

    let missing = result_rows(
        execute_ok_with_params(
            &executor,
            &exec_ctx,
            &select_file_ref,
            vec![ScalarValue::Utf8(Some("missing.md".to_string()))],
        )
        .await,
    );
    assert!(missing.is_empty(), "missing PK must not invent a file_ref row");

    let star = result_rows(
        execute_ok_with_params(
            &executor,
            &exec_ctx,
            &format!("SELECT * FROM {qualified} WHERE path = $1"),
            path_param.clone(),
        )
        .await,
    );
    assert_eq!(cell_text(&star[0], "path"), "index.md");
    assert_eq!(file_ref_sha256(&star[0]), second_sha);

    let reordered = result_rows(
        execute_ok_with_params(
            &executor,
            &exec_ctx,
            &format!("SELECT file_ref, path FROM {qualified} WHERE path = $1"),
            path_param.clone(),
        )
        .await,
    );
    assert_eq!(file_ref_sha256(&reordered[0]), second_sha);
    assert_eq!(cell_text(&reordered[0], "path"), "index.md");

    let pk_only = result_rows(
        execute_ok_with_params(
            &executor,
            &exec_ctx,
            &format!("SELECT path FROM {qualified} WHERE path = $1"),
            path_param.clone(),
        )
        .await,
    );
    assert_eq!(cell_text(&pk_only[0], "path"), "index.md");
    assert!(!pk_only[0].contains_key("file_ref"));

    let literal = result_rows(
        execute_ok(
            &executor,
            &exec_ctx,
            &format!("SELECT file_ref FROM {qualified} WHERE path = 'index.md'"),
        )
        .await,
    );
    assert_eq!(file_ref_sha256(&literal[0]), second_sha);
    let literal_cached = result_rows(
        execute_ok(
            &executor,
            &exec_ctx,
            &format!("SELECT file_ref FROM {qualified} WHERE path = 'index.md'"),
        )
        .await,
    );
    assert_eq!(file_ref_sha256(&literal_cached[0]), second_sha);

    let limited = format!("SELECT file_ref FROM {qualified} WHERE path = $1 LIMIT 1");
    for i in 0..3 {
        let rows = result_rows(
            execute_ok_with_params(&executor, &exec_ctx, &limited, path_param.clone()).await,
        );
        assert_eq!(rows.len(), 1, "LIMIT 1 lookup {i}");
        assert_single_column(&rows[0], "file_ref");
        assert_eq!(file_ref_sha256(&rows[0]), second_sha);
    }
}

fn assert_cached_scalar_rows(label: &str, result: ExecutionResult) -> ExecutionResult {
    assert!(
        result.is_scalar_rows(),
        "{label}: cached `pk = $1` must skip Arrow (ExecutionResult::ScalarRows). Returning Rows \
         rebuilds a RecordBatch for HTTP JSON. See docs/architecture/sql-cache-performance.md. \
         Got {result:?}"
    );
    result
}

#[tokio::test]
#[ntest::timeout(20000)]
async fn cached_pk_point_get_skips_arrow_after_plan_cache_hit() {
    let (app_ctx, _test_db) = create_cluster_app_context().await;
    let executor = create_executor(Arc::clone(&app_ctx));
    let exec_ctx = observer_exec_ctx(&app_ctx);
    let table =
        create_shared_table(&app_ctx, &unique_namespace("sql_point_get_skip_arrow"), "message")
            .await;
    execute_ok(&executor, &exec_ctx, &insert_sql(&table, 1, "alpha")).await;

    let qualified = format!("{}.{}", table.namespace_id(), table.table_name());
    let all_user_columns = format!("SELECT id, name FROM {qualified} WHERE id = $1");
    let pk = vec![ScalarValue::Int64(Some(1))];

    // First execution populates the plan cache and may still use Arrow.
    let _ = execute_ok_with_params(&executor, &exec_ctx, &all_user_columns, pk.clone()).await;
    let cached = assert_cached_scalar_rows(
        "SELECT id, name WHERE id = $1",
        execute_ok_with_params(&executor, &exec_ctx, &all_user_columns, pk.clone()).await,
    );
    let rows = result_rows(cached);
    assert_eq!(cell_text(&rows[0], "id"), "1");
    assert_eq!(cell_text(&rows[0], "name"), "alpha");

    let projected = format!("SELECT name FROM {qualified} WHERE id = $1");
    let _ = execute_ok_with_params(&executor, &exec_ctx, &projected, pk.clone()).await;
    let projected_cached = assert_cached_scalar_rows(
        "SELECT name WHERE id = $1",
        execute_ok_with_params(&executor, &exec_ctx, &projected, pk.clone()).await,
    );
    assert_name_point_get("projected skip-Arrow", projected_cached, "alpha");

    let extra_predicate = format!("SELECT name FROM {qualified} WHERE id = $1 AND name = $2");
    let extra_params = vec![
        ScalarValue::Int64(Some(1)),
        ScalarValue::Utf8(Some("alpha".to_string())),
    ];
    let _ =
        execute_ok_with_params(&executor, &exec_ctx, &extra_predicate, extra_params.clone()).await;
    let extra_cached =
        execute_ok_with_params(&executor, &exec_ctx, &extra_predicate, extra_params).await;
    assert!(
        !extra_cached.is_scalar_rows(),
        "AND predicates after the PK lookup must keep the Arrow residual-filter path, got \
         {extra_cached:?}"
    );
    assert_name_point_get("pk plus name filter", extra_cached, "alpha");

    let miss_params = vec![
        ScalarValue::Int64(Some(1)),
        ScalarValue::Utf8(Some("nope".to_string())),
    ];
    let miss = execute_ok_with_params(&executor, &exec_ctx, &extra_predicate, miss_params).await;
    assert!(
        result_rows(miss).is_empty(),
        "skip-Arrow must not drop residual AND filters after the PK lookup"
    );
}

#[tokio::test]
#[ntest::timeout(20000)]
async fn cached_point_get_projects_non_pk_columns_across_table_types() {
    let (app_ctx, _test_db) = create_cluster_app_context().await;
    let executor = create_executor(Arc::clone(&app_ctx));
    let exec_ctx = observer_exec_ctx(&app_ctx);

    let user_table =
        create_user_table(&app_ctx, &unique_namespace("sql_point_get_user"), "blogs").await;
    let shared_table =
        create_shared_table(&app_ctx, &unique_namespace("sql_point_get_shared"), "blogs").await;
    let stream_table = create_stream_table(&app_ctx, "events").await;

    execute_ok(&executor, &exec_ctx, &insert_sql(&user_table, 1, "alpha")).await;
    execute_ok(&executor, &exec_ctx, &insert_sql(&user_table, 2, "beta")).await;
    execute_ok(&executor, &exec_ctx, &insert_sql(&shared_table, 1, "shared-alpha")).await;
    execute_ok(&executor, &exec_ctx, &insert_sql(&stream_table, 1, "stream-alpha")).await;

    let user_sql = format!(
        "SELECT name FROM {}.{} WHERE id = $1",
        user_table.namespace_id(),
        user_table.table_name()
    );
    repeat_name_lookup(
        &executor,
        &exec_ctx,
        &user_sql,
        vec![ScalarValue::Int64(Some(1))],
        "alpha",
        4,
    )
    .await;
    repeat_name_lookup(
        &executor,
        &exec_ctx,
        &user_sql,
        vec![ScalarValue::Int64(Some(2))],
        "beta",
        2,
    )
    .await;

    let aliased_sql = format!(
        "SELECT name AS title FROM {}.{} WHERE id = $1",
        user_table.namespace_id(),
        user_table.table_name()
    );
    let aliased_pk = vec![ScalarValue::Int64(Some(1))];
    let aliased = result_rows(
        execute_ok_with_params(&executor, &exec_ctx, &aliased_sql, aliased_pk.clone()).await,
    );
    let aliased_cached = assert_cached_scalar_rows(
        "SELECT name AS title WHERE id = $1",
        execute_ok_with_params(&executor, &exec_ctx, &aliased_sql, aliased_pk).await,
    );
    let aliased_cached = result_rows(aliased_cached);
    for (label, rows) in [("first", &aliased), ("cached", &aliased_cached)] {
        assert_eq!(rows.len(), 1, "{label} alias lookup");
        assert_eq!(
            cell_text(&rows[0], "title"),
            "alpha",
            "{label} aliased SELECT must keep the output name"
        );
        assert!(!rows[0].contains_key("id"), "{label} alias lookup must not return the PK");
    }

    repeat_name_lookup(
        &executor,
        &exec_ctx,
        &format!(
            "SELECT name FROM {}.{} WHERE id = $1",
            shared_table.namespace_id(),
            shared_table.table_name()
        ),
        vec![ScalarValue::Int64(Some(1))],
        "shared-alpha",
        3,
    )
    .await;
    repeat_name_lookup(
        &executor,
        &exec_ctx,
        &format!(
            "SELECT name FROM {}.{} WHERE id = $1",
            stream_table.namespace_id(),
            stream_table.table_name()
        ),
        vec![ScalarValue::Int64(Some(1))],
        "stream-alpha",
        3,
    )
    .await;
}

#[tokio::test]
async fn uuid_suffix_survives_scans_and_point_reads_across_flush() {
    let (app_ctx, _test_db) = create_cluster_app_context().await;
    let executor = create_executor(Arc::clone(&app_ctx));
    let ctx = observer_exec_ctx(&app_ctx);
    let namespace = unique_namespace("uuid_suffix");
    execute_ok(&executor, &ctx, &format!("CREATE SCHEMA {namespace}")).await;
    for kind in ["USER", "SHARED"] {
        let table = format!("{namespace}.{}_messages", kind.to_lowercase());
        execute_ok(
            &executor,
            &ctx,
            &format!("CREATE TABLE {table} (id UUID PRIMARY KEY, name TEXT) WITH (TYPE='{kind}')"),
        )
        .await;
        execute_ok(&executor, &ctx, &format!(
            "INSERT INTO {table} (id, name) VALUES ('00000000-0000-4000-8000-000000000001','first'), ('00000000-0000-4000-8000-000000000002','second')"
        )).await;
        for cold in [false, true] {
            if cold {
                execute_ok(&executor, &ctx, &format!("STORAGE FLUSH TABLE {table}")).await;
            }
            let scan =
                execute_ok(&executor, &ctx, &format!("SELECT name FROM {table} ORDER BY name"))
                    .await;
            let names: Vec<_> = result_rows(scan).iter().map(|r| cell_text(r, "name")).collect();
            assert_eq!(names, ["first", "second"], "{kind} cold={cold}");
            for (suffix, name) in [(1_u128, "first"), (2, "second")] {
                repeat_name_lookup(
                    &executor,
                    &ctx,
                    &format!("SELECT name FROM {table} WHERE id = $1"),
                    vec![ScalarValue::FixedSizeBinary(
                        16,
                        Some(
                            uuid::Uuid::parse_str(&format!("00000000-0000-4000-8000-{suffix:012}"))
                                .unwrap()
                                .as_bytes()
                                .to_vec(),
                        ),
                    )],
                    name,
                    2,
                )
                .await;
            }
        }
        let update = execute_ok(
            &executor,
            &ctx,
            &format!("UPDATE {table} SET name = 'updated' WHERE id = '00000000-0000-4000-8000-000000000001' RETURNING name"),
        )
        .await;
        let changed = result_rows(update);
        assert_eq!(changed.len(), 1);
        assert_eq!(cell_text(&changed[0], "name"), "updated");

        let all =
            execute_ok(&executor, &ctx, &format!("UPDATE {table} SET name = 'both' RETURNING id"))
                .await;
        let returned = result_rows(all);
        assert_eq!(returned.len(), 2);
        assert_ne!(returned[0]["id"], returned[1]["id"]);
    }
}
