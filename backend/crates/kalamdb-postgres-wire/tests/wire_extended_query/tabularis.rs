//! SQL shapes used by Tabularis's PostgreSQL driver, including its MCP safety checks.
use super::{
    connect_settings_client, spawn_wire_test_server, spawn_wire_test_server_with_config, Role,
    ServerConfig,
};
use tokio_postgres::{types::Type, SimpleQueryMessage};

#[tokio::test]
#[ntest::timeout(30000)]
async fn tabularis_editor_and_protected_reads() {
    let (url, listener, _app, _db) = spawn_wire_test_server().await;
    let client = connect_settings_client(&url).await;
    let other = connect_settings_client(&url).await;
    let base = "app.tabularis_base_search_path";
    let _: String = client
        .query_one("SELECT set_config($1, 'public', false)", &[&base])
        .await
        .unwrap()
        .get(0);
    let path = client.prepare(
        "SELECT set_config('search_path', CASE WHEN btrim(b.path) = '' THEN quote_ident($1)
         ELSE quote_ident($1) || ', ' || b.path END, false)
         FROM (SELECT coalesce(current_setting($2, true), current_setting('search_path')) AS path) b"
    ).await.unwrap();
    for schema in ["Team \"A\"", "masky", "masky"] {
        let row = client.query_one(&path, &[&schema, &base]).await.unwrap();
        let expected = if schema == "masky" {
            "masky, public"
        } else {
            r#""Team ""A""", public"#
        };
        assert_eq!(row.get::<_, String>(0), expected);
    }
    let session = "SELECT (SELECT coalesce(json_agg(name ORDER BY name), '[]')
        FROM pg_prepared_statements WHERE from_sql)::text,
        (SELECT count(*) FROM pg_prepared_statements WHERE NOT from_sql),
        (SELECT coalesce(json_agg(classid || ':' || objid || ':' || objsubid || ':' || mode
          ORDER BY classid, objid, objsubid, mode), '[]') FROM pg_locks
          WHERE locktype = 'advisory' AND pid = pg_backend_pid())::text";
    client.batch_execute("BEGIN READ ONLY").await.unwrap();
    let before = client.query_typed_one(session, &[]).await.unwrap();
    assert_eq!(before.get::<_, String>(0), "[]");
    assert_eq!(before.get::<_, i64>(1), 1);
    assert_eq!(before.get::<_, String>(2), "[]");
    assert_eq!(other.query_typed_one(session, &[]).await.unwrap().get::<_, i64>(1), 0);
    let mode = "SELECT current_setting('transaction_read_only')";
    assert_eq!(client.query_typed_one(mode, &[]).await.unwrap().get::<_, String>(0), "on");
    client.batch_execute("SAVEPOINT protected").await.unwrap();
    for sql in [
        "CREATE SCHEMA forbidden",
        "SELECT setval('x', 1)",
        "SELECT file_delete('x')",
    ] {
        let err = client.batch_execute(sql).await.unwrap_err();
        assert_eq!(err.code().unwrap().code(), "25006", "{sql}");
        client.batch_execute("ROLLBACK TO SAVEPOINT protected").await.unwrap();
    }
    let after = client.simple_query(&format!("ROLLBACK; {session}")).await.unwrap();
    assert!(after
        .iter()
        .any(|msg| matches!(msg, SimpleQueryMessage::Row(row) if row.get(1)==Some("1"))));
    assert_eq!(client.query_typed_one(mode, &[]).await.unwrap().get::<_, String>(0), "off");
    drop(path);
    assert_eq!(client.query_typed_one(session, &[]).await.unwrap().get::<_, i64>(1), 0);
    listener.shutdown().await.unwrap();
}

#[tokio::test]
#[ntest::timeout(30000)]
async fn tabularis_column_types_and_explain() {
    let (url, listener, _app, _db) = spawn_wire_test_server().await;
    let client = connect_settings_client(&url).await;
    let rows = client
        .query(
            "SELECT CASE WHEN t.typbasetype <> 0 THEN
        (SELECT t2.typname FROM pg_type t2 WHERE t2.oid = t.typbasetype)
        ELSE t.typname END AS type_name FROM pg_type t WHERE t.typname = $1",
            &[&"int8"],
        )
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), "int8");
    for query in [
        "EXPLAIN (FORMAT JSON) SELECT 1",
        "EXPLAIN (FORMAT JSON, ANALYZE, BUFFERS) SELECT 1",
    ] {
        let plan = client.prepare(query).await.unwrap();
        assert_eq!(plan.columns().len(), 1);
        assert_eq!(plan.columns()[0].name(), "QUERY PLAN");
        assert_eq!(plan.columns()[0].type_(), &Type::JSON);
        let rows = client.simple_query(query).await.unwrap();
        assert!(
            rows.iter().any(|msg| matches!(msg, SimpleQueryMessage::Row(row)
            if row.get(0).is_some_and(|value| value.contains("Node Type")))),
            "{rows:?}"
        );
    }
    listener.shutdown().await.unwrap();
}

#[tokio::test]
#[ntest::timeout(30000)]
async fn tabularis_live_view_metadata_and_permissions() {
    let (url, listener, _app, _db) =
        spawn_wire_test_server_with_config(ServerConfig::default(), &[("viewer", Role::User)])
            .await;
    let admin = connect_settings_client(&url).await;
    let viewer = connect_settings_client(&url.replace("user=admin ", "user=viewer ")).await;
    admin
        .batch_execute("CREATE SCHEMA tabprobe; CREATE VIEW tabprobe.probe AS SELECT 42 AS value")
        .await
        .unwrap();
    let sql = "SELECT pg_get_viewdef(($1::text)::regclass, true) AS definition";
    let name = r#""tabprobe"."probe""#;
    let lookup = admin.prepare(sql).await.unwrap();
    let body: String = admin.query_one(&lookup, &[&name]).await.unwrap().get(0);
    assert_eq!(body, "SELECT 42 AS value");
    let metadata = "SELECT a.attname FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
        JOIN pg_attribute a ON a.attrelid=c.oid WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind='v'";
    let column: String = admin.query_one(metadata, &[&"tabprobe", &"probe"]).await.unwrap().get(0);
    assert_eq!(column, "value");
    let hidden: Option<String> = viewer.query_one(sql, &[&name]).await.unwrap().get(0);
    assert!(hidden.is_none());
    assert!(viewer.batch_execute("DROP VIEW tabprobe.probe").await.is_err());
    assert!(admin.batch_execute("DROP VIEW IF EXISTS pg_catalog.pg_views").await.is_err());
    admin
        .batch_execute("CREATE OR REPLACE VIEW tabprobe.probe AS SELECT 43 AS value")
        .await
        .unwrap();
    assert_eq!(
        admin.query_one(&lookup, &[&name]).await.unwrap().get::<_, String>(0),
        "SELECT 43 AS value"
    );
    admin.batch_execute(r#"DROP VIEW IF EXISTS "tabprobe"."probe""#).await.unwrap();
    let dropped: Option<String> = admin.query_one(&lookup, &[&name]).await.unwrap().get(0);
    assert!(dropped.is_none());
    listener.shutdown().await.unwrap();
}
