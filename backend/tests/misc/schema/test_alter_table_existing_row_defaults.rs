//! Values that existing rows get from `ALTER TABLE ... ADD COLUMN ... DEFAULT`.
//!
//! Every test reads hot and flushed rows of SHARED and USER tables.

use std::collections::{BTreeMap, HashSet};

use kalam_client::{
    models::{KalamCellValue, ResponseStatus},
    parse_i64,
};

use super::{
    test_alter_table_not_null_default::{
        create_table, flush, insert, run, run_as_user, setup, USER,
    },
    test_support::TestServer,
};

const TABLE_TYPES: [&str; 2] = ["SHARED", "USER"];

async fn write(server: &TestServer, table_type: &str, sql: &str) {
    if table_type == "USER" {
        run_as_user(server, sql).await;
    } else {
        run(server, sql).await;
    }
}

/// `column` of every visible row by `id`.
async fn values(
    server: &TestServer,
    table: &str,
    table_type: &str,
    column: &str,
) -> BTreeMap<i64, KalamCellValue> {
    let sql = format!("SELECT id, {column} FROM {table}");
    let resp = if table_type == "USER" {
        server.execute_sql_as_user(&sql, USER).await
    } else {
        server.execute_sql(&sql).await
    };
    assert_eq!(resp.status, ResponseStatus::Success, "{sql}: {:?}", resp.error);
    resp.rows_as_maps()
        .iter()
        .map(|row| (row.get("id").map(parse_i64).unwrap(), row.get(column).expect(column).clone()))
        .collect()
}

async fn int_values(
    server: &TestServer,
    table: &str,
    table_type: &str,
    column: &str,
) -> Vec<Option<i64>> {
    values(server, table, table_type, column)
        .await
        .values()
        .map(|value| (!value.is_null()).then(|| parse_i64(value)))
        .collect()
}

/// Table with rows 1 and 2 flushed, and rows 3 and 4 hot.
async fn populated(server: &TestServer, ns: &str, prefix: &str, table_type: &str) -> String {
    let name = format!("{prefix}_{}", table_type.to_lowercase());
    let table = format!("{ns}.{name}");
    create_table(server, &table, table_type).await;
    for id in [1, 2] {
        insert(server, &table, table_type, id).await;
    }
    flush(server, ns, &name, table_type).await;
    for id in [3, 4] {
        insert(server, &table, table_type, id).await;
    }
    table
}

#[actix_web::test]
async fn volatile_defaults_are_evaluated_for_each_row() {
    let (server, ns) = setup("alter_volatile").await;
    for table_type in TABLE_TYPES {
        let table = populated(&server, &ns, "volatile", table_type).await;
        for (column, definition) in [
            ("r", "FLOAT DEFAULT random()"),
            ("d", "DOUBLE NOT NULL DEFAULT RANDOM()"),
            ("u", "TEXT DEFAULT ULID()"),
            ("s", "BIGINT NOT NULL DEFAULT SNOWFLAKE_ID()"),
        ] {
            run(&server, &format!("ALTER TABLE {table} ADD COLUMN {column} {definition}")).await;
            let first = values(&server, &table, table_type, column).await;
            assert_eq!(first.keys().copied().collect::<Vec<_>>(), [1, 2, 3, 4], "{definition}");
            assert!(first.values().all(|value| !value.is_null()), "{definition}: {first:?}");
            let distinct: HashSet<_> = first.values().map(ToString::to_string).collect();
            if column == "r" || column == "d" {
                // Two random draws can be equal; one value reused for every row cannot pass.
                assert!(distinct.len() > 1, "{definition}: {first:?}");
            } else {
                assert_eq!(distinct.len(), 4, "{definition}: {first:?}");
            }

            // The value is stored, so later reads and flushes return the same one.
            assert_eq!(values(&server, &table, table_type, column).await, first);
        }

        let before = values(&server, &table, table_type, "d").await;
        let name = table.split_once('.').unwrap().1;
        flush(&server, &ns, name, table_type).await;
        assert_eq!(values(&server, &table, table_type, "d").await, before);

        insert(&server, &table, table_type, 5).await;
        assert!(!values(&server, &table, table_type, "d").await[&5].is_null());
    }
}

#[actix_web::test]
async fn volatile_defaults_reach_flushed_rows_of_every_user() {
    let (server, ns) = setup("alter_volatile_users").await;
    let table = format!("{ns}.many_users");
    create_table(&server, &table, "USER").await;
    let users = ["volatile_a", "volatile_b"];
    for user in users {
        let sql = format!("INSERT INTO {table} (id, body) VALUES (1, 'row')");
        let resp = server.execute_sql_as_user(&sql, user).await;
        assert_eq!(resp.status, ResponseStatus::Success, "{:?}", resp.error);
    }
    flush(&server, &ns, "many_users", "USER").await;
    run(
        &server,
        &format!("ALTER TABLE {table} ADD COLUMN u TEXT NOT NULL DEFAULT ULID()"),
    )
    .await;

    let mut seen = HashSet::new();
    for user in users {
        let resp = server.execute_sql_as_user(&format!("SELECT u FROM {table}"), user).await;
        let rows = resp.rows_as_maps();
        assert_eq!(rows.len(), 1, "{user}");
        let value = rows[0].get("u").unwrap();
        assert!(!value.is_null(), "{user}");
        seen.insert(value.to_string());
    }
    assert_eq!(seen.len(), 2);
}

#[actix_web::test]
async fn nullable_columns_inherit_domain_defaults() {
    let (server, ns) = setup("alter_domain").await;
    run(&server, &format!("CREATE DOMAIN {ns}.qty AS INT DEFAULT 7")).await;
    for table_type in TABLE_TYPES {
        let table = populated(&server, &ns, "domain", table_type).await;
        run(&server, &format!("ALTER TABLE {table} ADD COLUMN stock {ns}.qty")).await;
        assert_eq!(int_values(&server, &table, table_type, "stock").await, [Some(7); 4]);

        // A column default takes precedence over the domain default, also when it is null.
        run(&server, &format!("ALTER TABLE {table} ADD COLUMN none {ns}.qty DEFAULT NULL")).await;
        assert_eq!(int_values(&server, &table, table_type, "none").await, [None; 4]);

        insert(&server, &table, table_type, 5).await;
        assert_eq!(int_values(&server, &table, table_type, "stock").await, [Some(7); 5]);
    }
}

#[actix_web::test]
async fn set_and_drop_default_preserve_existing_values() {
    let (server, ns) = setup("alter_set_default").await;
    for table_type in TABLE_TYPES {
        let table = populated(&server, &ns, "kept", table_type).await;
        run(&server, &format!("ALTER TABLE {table} ADD COLUMN a INT DEFAULT 5")).await;
        run(&server, &format!("ALTER TABLE {table} ADD COLUMN b INT")).await;

        for column in ["a", "b"] {
            run(&server, &format!("ALTER TABLE {table} ALTER COLUMN {column} SET DEFAULT 9")).await;
        }
        assert_eq!(int_values(&server, &table, table_type, "a").await, [Some(5); 4]);
        assert_eq!(int_values(&server, &table, table_type, "b").await, [None; 4]);
        insert(&server, &table, table_type, 5).await;

        for column in ["a", "b"] {
            run(&server, &format!("ALTER TABLE {table} ALTER COLUMN {column} DROP DEFAULT")).await;
        }
        insert(&server, &table, table_type, 6).await;

        let name = table.split_once('.').unwrap().1;
        let a = [Some(5), Some(5), Some(5), Some(5), Some(9), None];
        let b = [None, None, None, None, Some(9), None];
        assert_eq!(int_values(&server, &table, table_type, "a").await, a);
        assert_eq!(int_values(&server, &table, table_type, "b").await, b);
        flush(&server, &ns, name, table_type).await;
        assert_eq!(int_values(&server, &table, table_type, "a").await, a);
        assert_eq!(int_values(&server, &table, table_type, "b").await, b);

        let update = format!("UPDATE {table} SET body = 'changed' WHERE id = 1");
        write(&server, table_type, &update).await;
        assert_eq!(int_values(&server, &table, table_type, "a").await, a);
    }
}

/// Rows share the first key column, so a backfill keyed on it alone would mix them up.
#[actix_web::test]
async fn composite_key_rows_get_their_own_volatile_default() {
    let (server, ns) = setup("alter_composite").await;
    for table_type in TABLE_TYPES {
        let name = format!("composite_{}", table_type.to_lowercase());
        let table = format!("{ns}.{name}");
        run(
            &server,
            &format!(
                "CREATE TABLE {table} (tenant TEXT, id BIGINT, body TEXT, PRIMARY KEY (tenant, \
                 id)) WITH (TYPE = '{table_type}')"
            ),
        )
        .await;
        for id in 1..=4 {
            let sql = format!("INSERT INTO {table} (tenant, id, body) VALUES ('t', {id}, 'row')");
            write(&server, table_type, &sql).await;
            if id == 2 {
                flush(&server, &ns, &name, table_type).await;
            }
        }

        let nulls = format!("ALTER TABLE {table} ADD COLUMN n INT NOT NULL");
        let resp = server.execute_sql(&nulls).await;
        assert_eq!(resp.status, ResponseStatus::Error, "{nulls}");

        let add = format!("ALTER TABLE {table} ADD COLUMN r TEXT NOT NULL DEFAULT ULID()");
        run(&server, &add).await;
        let first = values(&server, &table, table_type, "r").await;
        assert_eq!(first.keys().copied().collect::<Vec<_>>(), [1, 2, 3, 4]);
        assert!(first.values().all(|value| !value.is_null()), "{first:?}");
        let distinct: HashSet<_> = first.values().map(ToString::to_string).collect();
        assert_eq!(distinct.len(), 4, "{first:?}");

        flush(&server, &ns, &name, table_type).await;
        let update = format!("UPDATE {table} SET body = 'new' WHERE tenant = 't' AND id = 1");
        write(&server, table_type, &update).await;
        assert_eq!(values(&server, &table, table_type, "r").await, first);
    }
}

#[actix_web::test]
async fn one_statement_adds_several_volatile_not_null_columns() {
    let (server, ns) = setup("alter_several").await;
    for table_type in TABLE_TYPES {
        let table = populated(&server, &ns, "several", table_type).await;
        run(
            &server,
            &format!(
                "ALTER TABLE {table} ADD COLUMN a TEXT NOT NULL DEFAULT ULID(), ADD COLUMN b \
                 TEXT NOT NULL DEFAULT ULID()"
            ),
        )
        .await;
        for column in ["a", "b"] {
            let stored = values(&server, &table, table_type, column).await;
            assert_eq!(stored.keys().copied().collect::<Vec<_>>(), [1, 2, 3, 4], "{column}");
            assert!(stored.values().all(|value| !value.is_null()), "{column}: {stored:?}");
        }

        // A column skipped by IF NOT EXISTS keeps its values while the other clause applies.
        let a = values(&server, &table, table_type, "a").await;
        run(
            &server,
            &format!(
                "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS a TEXT DEFAULT ULID(), ADD COLUMN c \
                 INT DEFAULT 3"
            ),
        )
        .await;
        assert_eq!(values(&server, &table, table_type, "a").await, a);
        assert_eq!(int_values(&server, &table, table_type, "c").await, [Some(3); 4]);
    }
}

#[actix_web::test]
async fn drop_column_is_rejected_beside_a_stored_default() {
    let (server, ns) = setup("alter_drop_beside").await;
    for table_type in TABLE_TYPES {
        let table = populated(&server, &ns, "drop_beside", table_type).await;
        run(&server, &format!("ALTER TABLE {table} ADD COLUMN k INT DEFAULT 7")).await;

        // A failed backfill could not restore `k` on rows it had already rewritten.
        let sql = format!("ALTER TABLE {table} DROP COLUMN k, ADD COLUMN u TEXT DEFAULT ULID()");
        let resp = server.execute_sql(&sql).await;
        assert_eq!(resp.status, ResponseStatus::Error, "{sql}");

        assert_eq!(int_values(&server, &table, table_type, "k").await, [Some(7); 4]);
        let probe = format!("SELECT u FROM {table}");
        assert_eq!(server.execute_sql(&probe).await.status, ResponseStatus::Error, "{probe}");
    }
}
