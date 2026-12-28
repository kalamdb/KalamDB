//! Tests for CREATE TABLE IF NOT EXISTS with constraints.

use kalamdb_commons::models::SchemaId;
use kalamdb_dialect::ddl::create_table::CreateTableStatement;

fn default_ns() -> SchemaId {
    SchemaId::new("default")
}

#[test]
fn test_if_not_exists_basic() {
    let sql = "CREATE TABLE IF NOT EXISTS test.users (id BIGINT, name TEXT)";
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(stmt.if_not_exists);
    assert_eq!(stmt.table_name.as_str(), "users");
    assert_eq!(stmt.namespace_id.as_str(), "test");
}

#[test]
fn test_if_not_exists_with_primary_key() {
    let sql = r#"
        CREATE TABLE IF NOT EXISTS test.products (
            id BIGINT PRIMARY KEY,
            name TEXT NOT NULL
        )
    "#;
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(stmt.if_not_exists);
    assert_eq!(stmt.primary_key_column.as_deref(), Some("id"));
    assert!(!stmt.schema.field_with_name("id").unwrap().is_nullable());
    assert!(!stmt.schema.field_with_name("name").unwrap().is_nullable());
}

#[test]
fn test_exact_user_query() {
    let sql = r#"
        CREATE TABLE IF NOT EXISTS playing_with_neon(
            id BIGINT PRIMARY KEY,
            name TEXT NOT NULL,
            value REAL
        )
    "#;
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(stmt.if_not_exists);
    assert_eq!(stmt.table_name.as_str(), "playing_with_neon");
    assert_eq!(stmt.primary_key_column.as_deref(), Some("id"));
    assert!(stmt.schema.field_with_name("id").is_ok());
    assert!(stmt.schema.field_with_name("name").is_ok());
    assert!(stmt.schema.field_with_name("value").is_ok());
    assert!(!stmt.schema.field_with_name("id").unwrap().is_nullable());
    assert!(!stmt.schema.field_with_name("name").unwrap().is_nullable());
    assert!(stmt.schema.field_with_name("value").unwrap().is_nullable());
}

#[test]
fn test_without_if_not_exists() {
    let sql = "CREATE TABLE test.orders (id BIGINT PRIMARY KEY, total REAL)";
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(!stmt.if_not_exists);
}

#[test]
fn test_multiple_not_null_columns() {
    let sql = r#"
        CREATE TABLE IF NOT EXISTS test.employees (
            id BIGINT PRIMARY KEY,
            first_name TEXT NOT NULL,
            last_name TEXT NOT NULL,
            email TEXT NOT NULL,
            department TEXT
        )
    "#;
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(stmt.if_not_exists);
    assert_eq!(stmt.primary_key_column.as_deref(), Some("id"));
    assert!(!stmt.schema.field_with_name("id").unwrap().is_nullable());
    assert!(!stmt.schema.field_with_name("first_name").unwrap().is_nullable());
    assert!(!stmt.schema.field_with_name("last_name").unwrap().is_nullable());
    assert!(!stmt.schema.field_with_name("email").unwrap().is_nullable());
    assert!(stmt.schema.field_with_name("department").unwrap().is_nullable());
}

#[test]
fn test_primary_key_table_constraint() {
    let sql = r#"
        CREATE TABLE IF NOT EXISTS test.items (
            id BIGINT,
            name TEXT NOT NULL,
            PRIMARY KEY (id)
        )
    "#;
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(stmt.if_not_exists);
    assert_eq!(stmt.primary_key_column.as_deref(), Some("id"));
    assert!(!stmt.schema.field_with_name("id").unwrap().is_nullable());
}

#[test]
fn test_table_types_with_if_not_exists() {
    let sql =
        "CREATE TABLE IF NOT EXISTS test.user_data (id BIGINT PRIMARY KEY) WITH (TYPE = 'USER')";
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
    assert!(stmt.if_not_exists);
    assert_eq!(stmt.table_type, kalamdb_commons::schemas::TableType::User);

    let err = CreateTableStatement::parse(
        "CREATE USER TABLE IF NOT EXISTS test.user_data (id BIGINT PRIMARY KEY)",
        &default_ns(),
    )
    .expect_err("CREATE USER TABLE must be rejected");
    assert!(err.contains("CREATE USER TABLE"));

    let sql = "CREATE SHARED TABLE IF NOT EXISTS test.shared_data (id BIGINT PRIMARY KEY)";
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
    assert!(stmt.if_not_exists);
    assert_eq!(stmt.table_type, kalamdb_commons::schemas::TableType::Shared);

    let sql = r#"
        CREATE STREAM TABLE IF NOT EXISTS test.events (
            id BIGINT PRIMARY KEY
        ) WITH (
            TTL_SECONDS = 3600
        )
    "#;
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
    assert!(stmt.if_not_exists);
    assert_eq!(stmt.table_type, kalamdb_commons::schemas::TableType::Stream);
}

#[test]
fn test_validation_primary_key_not_null() {
    let sql = "CREATE TABLE test.data (id BIGINT PRIMARY KEY)";
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();

    assert!(!stmt.schema.field_with_name("id").unwrap().is_nullable());
}

#[test]
fn test_validation_multiple_primary_keys_rejected() {
    let sql = r#"
        CREATE TABLE test.invalid (
            id1 BIGINT PRIMARY KEY,
            id2 BIGINT PRIMARY KEY
        )
    "#;
    let result = CreateTableStatement::parse(sql, &default_ns());

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Multiple PRIMARY KEY"));
}

#[test]
fn test_validation_composite_primary_key_on_user_and_shared() {
    let sql = r#"
        CREATE TABLE test.members (
            id1 BIGINT,
            id2 BIGINT,
            PRIMARY KEY (id1, id2)
        )
    "#;
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
    assert!(stmt.primary_key_column.is_none());
    assert_eq!(stmt.primary_key_columns(), ["id1", "id2"]);
    assert!(!stmt.schema.field_with_name("id1").unwrap().is_nullable());
    assert!(!stmt.schema.field_with_name("id2").unwrap().is_nullable());

    let user = r#"
        CREATE TABLE test.members (
            id1 BIGINT,
            id2 BIGINT,
            PRIMARY KEY (id2, id1)
        ) WITH (TYPE = 'USER')
    "#;
    let stmt = CreateTableStatement::parse(user, &default_ns()).unwrap();
    assert_eq!(stmt.table_type, kalamdb_commons::schemas::TableType::User);
    assert_eq!(stmt.primary_key_columns(), ["id2", "id1"]);

    let stream = r#"
        CREATE STREAM TABLE test.events (
            id1 BIGINT,
            id2 BIGINT,
            PRIMARY KEY (id1, id2)
        ) WITH (
            TTL_SECONDS = 3600
        )
    "#;
    let err = CreateTableStatement::parse(stream, &default_ns()).unwrap_err();
    assert!(err.contains("Composite PRIMARY KEY requires a USER or SHARED table"), "{err}");
}

#[test]
#[ignore]
fn test_validation_invalid_column_names() {
    let sql = "CREATE TABLE test.invalid (`id-with-dash` BIGINT)";
    let result = CreateTableStatement::parse(sql, &default_ns());

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(err.contains("alphanumeric") || err.contains("Invalid column name"));
}

#[test]
fn test_validation_primary_key_must_exist() {
    let sql = r#"
        CREATE TABLE test.invalid (
            id BIGINT,
            name TEXT,
            PRIMARY KEY (nonexistent)
        )
    "#;
    let result = CreateTableStatement::parse(sql, &default_ns());

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("not found"));
}

#[test]
fn varchar_limit_is_kept_on_the_column_field() {
    let sql = "CREATE TABLE test.items (id BIGINT PRIMARY KEY, name VARCHAR(255), body TEXT)";
    let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
    let name = stmt.schema.field_with_name("name").unwrap();
    let body = stmt.schema.field_with_name("body").unwrap();
    assert_eq!(
        name.metadata()
            .get(kalamdb_commons::conversions::KALAM_CHAR_MAX_METADATA_KEY)
            .map(String::as_str),
        Some("255")
    );
    assert!(body
        .metadata()
        .get(kalamdb_commons::conversions::KALAM_CHAR_MAX_METADATA_KEY)
        .is_none());
}
