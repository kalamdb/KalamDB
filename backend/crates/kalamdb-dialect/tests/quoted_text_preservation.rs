//! User-provided text must survive DDL parsing unchanged, and keywords inside it must not be
//! read as clauses.

use kalamdb_commons::{models::SchemaId, schemas::ColumnDefault};
use kalamdb_dialect::{
    contracts::{compile_contract_sql, ContractTypeKind},
    ddl::{
        alter_namespace::AlterSchemaStatement,
        backup_namespace::BackupDatabaseStatement,
        comment::CommentOnStatement,
        create_table::CreateTableStatement,
        describe_table::DescribeTableStatement,
        job_commands::{parse_job_command, JobCommand},
        restore_namespace::RestoreDatabaseStatement,
        set_search_path::SetSearchPathStatement,
        subscribe_commands::SubscribeStatement,
    },
};
use serde_json::Value as JsonValue;

/// Scripts, emojis, characters whose uppercase form changes length, quotes and keywords.
const TEXTS: &[&str] = &[
    "مرحبا  بالعالم",
    "שלום  עולם",
    "你好，世界",
    "🎉 👩‍👩‍👧  🚀",
    "İstanbul ŉ ß ſ ǰ ΐ",
    "it's  ''quoted''",
    "SET OPTIONS (a = 1) NOT NULL DEFAULT 1 AUTO_INCREMENT ) USING x WITH",
    "-- not a comment /* nor this */ ; $$",
    r#"{"key":  "a\"b", "n": [1, 2]}"#,
];

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn ns() -> SchemaId {
    SchemaId::new("app")
}

#[test]
fn schema_descriptions_and_options_are_preserved() {
    for text in TEXTS {
        let value = quoted(text);
        let stmt =
            AlterSchemaStatement::parse(&format!("Alter Schema app Set Description {value};"))
                .unwrap();
        assert_eq!(stmt.name.as_str(), "app");
        assert_eq!(stmt.options["description"], JsonValue::String(text.to_string()));

        let stmt = AlterSchemaStatement::parse(&format!(
            "ALTER NAMESPACE app\nSET  OPTIONS (note = {value}, size = 3)"
        ))
        .unwrap();
        assert_eq!(stmt.options["note"], JsonValue::String(text.to_string()));
        assert_eq!(stmt.options["size"], JsonValue::from(3));
    }
}

#[test]
fn comments_are_preserved() {
    for text in TEXTS {
        let sql = format!("COMMENT ON TYPE app.t IS {}", quoted(text));
        let stmt = CommentOnStatement::parse(&sql, &ns()).unwrap();
        assert_eq!(stmt.comment.as_deref(), Some(*text));
    }
}

#[test]
fn column_defaults_are_preserved() {
    for text in TEXTS {
        let sql = format!(
            "CREATE TABLE app.t (id BIGINT PRIMARY KEY AUTO_INCREMENT, body TEXT DEFAULT {}, n INT \
             auto_increment) USING kalamdb WITH (type = 'shared')",
            quoted(text)
        );
        let stmt = CreateTableStatement::parse(&sql, &ns()).unwrap();
        assert_eq!(
            stmt.column_defaults["body"],
            ColumnDefault::Literal(JsonValue::String(text.to_string()))
        );
        assert!(matches!(stmt.column_defaults["id"], ColumnDefault::FunctionCall(_)));
        assert!(matches!(stmt.column_defaults["n"], ColumnDefault::FunctionCall(_)));
    }
}

#[test]
fn contract_column_defaults_are_preserved() {
    for text in TEXTS {
        let value = quoted(text);
        let snapshot = compile_contract_sql(
            &format!(
                "CREATE SCHEMA app; CREATE TABLE app.t (id BIGINT PRIMARY KEY, body TEXT DEFAULT \
                 {value}, tail TEXT DEFAULT {value} NOT NULL);"
            ),
            "app",
        )
        .unwrap();
        let ContractTypeKind::ImplicitTableRow { fields, .. } = &snapshot.types["app.t"].kind
        else {
            panic!("app.t must have an implicit row type");
        };
        assert_eq!(fields[1].default_expr.as_deref(), Some(value.as_str()));
        assert!(!fields[1].not_null, "{text}");
        assert_eq!(fields[2].default_expr.as_deref(), Some(value.as_str()));
        assert!(fields[2].not_null, "{text}");
    }
}

#[test]
fn subscription_filters_are_preserved() {
    for text in TEXTS {
        let value = quoted(&format!("{text} FROM messages OPTIONS (last_rows=9)"));
        let stmt = SubscribeStatement::parse(&format!(
            "SUBSCRIBE TO messages WHERE body = {value} Options (last_rows=5)"
        ))
        .unwrap();
        assert_eq!(
            stmt.select_query,
            format!("SELECT * FROM default.messages WHERE body = {value}")
        );
        assert_eq!(stmt.options.last_rows, Some(5));
    }
}

#[test]
fn quoted_paths_and_ids_are_preserved() {
    for text in TEXTS {
        let value = quoted(text);
        let backup = BackupDatabaseStatement::parse(&format!("backup database to {value}"));
        assert_eq!(backup.unwrap().backup_path, *text);
        let restore = RestoreDatabaseStatement::parse(&format!("Restore Database From {value}"));
        assert_eq!(restore.unwrap().backup_path, *text);
        let JobCommand::Kill { job_id } = parse_job_command(&format!("KILL  JOB {value}")).unwrap();
        assert_eq!(job_id, *text);
    }
}

#[test]
fn malformed_commands_return_errors() {
    // `ſ` uppercases to `S`, and the emoji sit across keyword byte lengths.
    for sql in [
        "",
        "DEſCRIBE t",
        "DEſC t",
        "DESCRIBE",
        "DESCRIBE TABLE 🎉 🎉",
        "DESCRIBE TABLE t hıstory",
        "DESCRIBE TABLE 't",
    ] {
        assert!(DescribeTableStatement::parse(sql).is_err(), "{sql}");
        assert!(DescribeTableStatement::parse_shorthand(sql).is_err(), "{sql}");
    }
    for sql in [
        "ALTER ſCHEMA app SET DESCRIPTION 'x'",
        "ALTER SCHEMA app SET DESCRIPTION 'é",
        "ALTER SCHEMA app SET DESCRIPTION é",
        "ALTER SCHEMA app SET OPTIONS (a = 'é",
        "ALTER SCHEMA app SET OPTIONS (é)",
    ] {
        assert!(AlterSchemaStatement::parse(sql).is_err(), "{sql}");
    }
    for sql in [
        "BACKUP DATABAſE TO 'x'",
        "BACKUP DATABASE 🎉",
        "BACKUP DATABASE TO 'é",
    ] {
        assert!(BackupDatabaseStatement::parse(sql).is_err(), "{sql}");
    }
    for sql in [
        "SET search_path é🎉",
        "SET search_path TO 'é",
        "ſET search_path TO a",
    ] {
        assert!(SetSearchPathStatement::parse(sql).is_err(), "{sql}");
    }
    for sql in [
        "SUBSCRIBE TO t OPTIONS",
        "SUBSCRIBE TO t OPTIONS (é",
        "SUBSCRIBE TO t WHERE a = 'é",
    ] {
        assert!(SubscribeStatement::parse(sql).is_err(), "{sql}");
    }
}
