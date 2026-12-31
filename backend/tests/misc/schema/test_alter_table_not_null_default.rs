//! `ALTER TABLE ... ADD COLUMN ... NOT NULL` with a missing or null default.
//!
//! PostgreSQL accepts the column on an empty table and rejects it only when an existing row would
//! hold a null. Later inserts still enforce NOT NULL. Existing rows can be hot or flushed.

use kalam_client::{models::ResponseStatus, parse_i64};

use super::test_support::{consolidated_helpers, fixtures, flush_helpers, TestServer};

pub(super) const USER: &str = "alter_user";

/// Column definitions whose value for an existing row is null.
const NULL_FILLED: &[&str] = &[
    "INT NOT NULL",
    "INT NOT NULL DEFAULT NULL",
    "{ns}.null_domain NOT NULL",
    "INT NOT NULL DEFAULT {ns}.null_immutable()",
    "INT NOT NULL DEFAULT {ns}.null_volatile()",
];

pub(super) async fn run(server: &TestServer, sql: &str) {
    let resp = server.execute_sql(sql).await;
    assert_eq!(resp.status, ResponseStatus::Success, "{sql}: {:?}", resp.error);
}

pub(super) async fn run_as_user(server: &TestServer, sql: &str) {
    let resp = server.execute_sql_as_user(sql, USER).await;
    assert_eq!(resp.status, ResponseStatus::Success, "{sql}: {:?}", resp.error);
}

async fn assert_rejected_for_nulls(server: &TestServer, sql: &str) {
    let resp = server.execute_sql(sql).await;
    assert_eq!(resp.status, ResponseStatus::Error, "{sql} must be rejected");
    let message = resp.error.expect("error").message;
    assert!(message.contains("contains null values"), "{sql}: {message}");
}

pub(super) async fn setup(name: &str) -> (TestServer, String) {
    let server = TestServer::new_shared().await;
    let ns = consolidated_helpers::unique_namespace(name);
    fixtures::create_namespace(&server, &ns).await;
    for sql in [
        format!("CREATE DOMAIN {ns}.null_domain AS INT DEFAULT NULL"),
        format!("CREATE DOMAIN {ns}.seven_domain AS INT DEFAULT 7"),
        format!(
            "CREATE FUNCTION {ns}.null_immutable() RETURNS INT LANGUAGE SQL IMMUTABLE AS $$ \
             SELECT CAST(NULL AS INT) $$"
        ),
        format!(
            "CREATE FUNCTION {ns}.null_volatile() RETURNS INT LANGUAGE SQL VOLATILE AS $$ SELECT \
             CAST(NULL AS INT) $$"
        ),
        format!("CREATE FUNCTION {ns}.nine() RETURNS INT LANGUAGE SQL IMMUTABLE AS $$ SELECT 9 $$"),
    ] {
        run(&server, &sql).await;
    }
    (server, ns)
}

pub(super) async fn create_table(server: &TestServer, table: &str, table_type: &str) {
    run(
        server,
        &format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, body TEXT) WITH (TYPE = '{table_type}')"
        ),
    )
    .await;
}

/// Insert into `table` as the owner of its rows.
pub(super) async fn insert(server: &TestServer, table: &str, table_type: &str, id: i64) {
    let sql = format!("INSERT INTO {table} (id, body) VALUES ({id}, 'row')");
    if table_type == "USER" {
        run_as_user(server, &sql).await;
    } else {
        run(server, &sql).await;
    }
}

pub(super) async fn flush(server: &TestServer, ns: &str, name: &str, table_type: &str) {
    let result = if table_type == "USER" {
        flush_helpers::execute_flush_synchronously(server, ns, name).await
    } else {
        flush_helpers::execute_shared_flush_synchronously(server, ns, name).await
    };
    assert!(result.expect("flush").rows_flushed > 0, "{ns}.{name} must flush rows");
}

#[actix_web::test]
async fn empty_table_accepts_null_default_and_inserts_enforce_not_null() {
    let (server, ns) = setup("alter_nn_empty").await;
    for table_type in ["SHARED", "USER"] {
        for (index, column) in NULL_FILLED.iter().enumerate() {
            let table = format!("{ns}.empty_{}_{index}", table_type.to_lowercase());
            create_table(&server, &table, table_type).await;
            let column = column.replace("{ns}", &ns);
            run(&server, &format!("ALTER TABLE {table} ADD COLUMN extra {column}")).await;

            for sql in [
                format!("INSERT INTO {table} (id, body) VALUES (1, 'omitted')"),
                format!("INSERT INTO {table} (id, body, extra) VALUES (1, 'null', NULL)"),
            ] {
                let resp = server.execute_sql_as_user(&sql, USER).await;
                let admin = server.execute_sql(&sql).await;
                assert_eq!(resp.status, ResponseStatus::Error, "{column}: {sql}");
                assert_eq!(admin.status, ResponseStatus::Error, "{column}: {sql}");
            }

            run(&server, &format!("INSERT INTO {table} (id, body, extra) VALUES (2, 'ok', 5)"))
                .await;
            let resp = server.execute_sql(&format!("SELECT id, extra FROM {table}")).await;
            let rows = resp.rows_as_maps();
            assert_eq!(rows.len(), 1, "{column}");
            assert_eq!(rows[0].get("extra").map(parse_i64), Some(5), "{column}");
        }
    }
}

#[actix_web::test]
async fn hot_rows_reject_null_default() {
    let (server, ns) = setup("alter_nn_hot").await;
    for table_type in ["SHARED", "USER"] {
        let table = format!("{ns}.hot_{}", table_type.to_lowercase());
        create_table(&server, &table, table_type).await;
        insert(&server, &table, table_type, 1).await;
        for column in NULL_FILLED {
            let column = column.replace("{ns}", &ns);
            assert_rejected_for_nulls(
                &server,
                &format!("ALTER TABLE {table} ADD COLUMN extra {column}"),
            )
            .await;
        }
    }
}

#[actix_web::test]
async fn flushed_rows_reject_null_default() {
    let (server, ns) = setup("alter_nn_cold").await;
    for table_type in ["SHARED", "USER"] {
        let name = format!("cold_{}", table_type.to_lowercase());
        let table = format!("{ns}.{name}");
        create_table(&server, &table, table_type).await;
        insert(&server, &table, table_type, 1).await;
        flush(&server, &ns, &name, table_type).await;
        for column in NULL_FILLED {
            let column = column.replace("{ns}", &ns);
            assert_rejected_for_nulls(
                &server,
                &format!("ALTER TABLE {table} ADD COLUMN extra {column}"),
            )
            .await;
        }
    }
}

#[actix_web::test]
async fn rows_deleted_after_a_flush_do_not_block_the_column() {
    let (server, ns) = setup("alter_nn_deleted").await;
    for table_type in ["SHARED", "USER"] {
        let name = format!("gone_{}", table_type.to_lowercase());
        let table = format!("{ns}.{name}");
        create_table(&server, &table, table_type).await;
        insert(&server, &table, table_type, 1).await;
        flush(&server, &ns, &name, table_type).await;
        let delete = format!("DELETE FROM {table} WHERE id = 1");
        if table_type == "USER" {
            run_as_user(&server, &delete).await;
        } else {
            run(&server, &delete).await;
        }
        // The flushed file still holds the deleted row, so each type must stay readable.
        for (index, column_type) in [
            "INT",
            "SMALLINT",
            "DOUBLE",
            "BOOLEAN",
            "TEXT",
            "UUID",
            "TIMESTAMP",
            "DATE",
            "DECIMAL(10, 2)",
            "JSON",
            "BYTES",
            "EMBEDDING(3)",
        ]
        .iter()
        .enumerate()
        {
            run(
                &server,
                &format!(
                    "ALTER TABLE {table} ADD COLUMN extra_{index} {column_type} NOT NULL DEFAULT \
                     NULL"
                ),
            )
            .await;
            let select = format!("SELECT id, extra_{index} FROM {table}");
            let resp = if table_type == "USER" {
                server.execute_sql_as_user(&select, USER).await
            } else {
                server.execute_sql(&select).await
            };
            assert_eq!(resp.status, ResponseStatus::Success, "{column_type}: {:?}", resp.error);
            assert!(resp.rows_as_maps().is_empty(), "{column_type}");
        }
    }
}

#[actix_web::test]
async fn deleted_hot_rows_do_not_block_the_column() {
    let (server, ns) = setup("alter_nn_hot_deleted").await;
    for table_type in ["SHARED", "USER"] {
        let table = format!("{ns}.hot_gone_{}", table_type.to_lowercase());
        create_table(&server, &table, table_type).await;
        insert(&server, &table, table_type, 1).await;
        let delete = format!("DELETE FROM {table} WHERE id = 1");
        if table_type == "USER" {
            run_as_user(&server, &delete).await;
        } else {
            run(&server, &delete).await;
        }
        run(&server, &format!("ALTER TABLE {table} ADD COLUMN extra INT NOT NULL")).await;
        let select = format!("SELECT id, extra FROM {table}");
        let resp = if table_type == "USER" {
            server.execute_sql_as_user(&select, USER).await
        } else {
            server.execute_sql(&select).await
        };
        assert_eq!(resp.status, ResponseStatus::Success, "{:?}", resp.error);
        assert!(resp.rows_as_maps().is_empty());
    }
}

#[actix_web::test]
async fn non_null_defaults_fill_hot_and_flushed_rows() {
    let (server, ns) = setup("alter_nn_filled").await;
    for table_type in ["SHARED", "USER"] {
        let name = format!("filled_{}", table_type.to_lowercase());
        let table = format!("{ns}.{name}");
        create_table(&server, &table, table_type).await;
        insert(&server, &table, table_type, 1).await;
        flush(&server, &ns, &name, table_type).await;
        insert(&server, &table, table_type, 2).await;

        for column in [
            "lit INT NOT NULL DEFAULT 5".to_string(),
            format!("dom {ns}.seven_domain NOT NULL"),
            format!("fun INT NOT NULL DEFAULT {ns}.nine()"),
            // A nullable column may default to null on a populated table.
            "opt INT DEFAULT NULL".to_string(),
        ] {
            run(&server, &format!("ALTER TABLE {table} ADD COLUMN {column}")).await;
        }

        let select = format!("SELECT id, lit, dom, fun, opt FROM {table} ORDER BY id");
        let resp = if table_type == "USER" {
            server.execute_sql_as_user(&select, USER).await
        } else {
            server.execute_sql(&select).await
        };
        assert_eq!(resp.status, ResponseStatus::Success, "{:?}", resp.error);
        let rows = resp.rows_as_maps();
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(row.get("lit").map(parse_i64), Some(5));
            assert_eq!(row.get("dom").map(parse_i64), Some(7));
            assert_eq!(row.get("fun").map(parse_i64), Some(9));
            assert!(row.get("opt").unwrap().is_null());
        }
    }
}
