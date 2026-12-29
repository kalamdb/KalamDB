//! User-provided text must survive DDL parsing unchanged, and keywords inside it must not be
//! read as clauses.

use kalamdb_commons::{models::SchemaId, schemas::ColumnDefault};
use kalamdb_dialect::{
    contracts::{compile_contract_sql, ContractTableKind, ContractTypeKind},
    ddl::{
        alter_namespace::AlterSchemaStatement,
        backup_namespace::BackupDatabaseStatement,
        comment::CommentOnStatement,
        create_table::CreateTableStatement,
        describe_table::DescribeTableStatement,
        job_commands::{parse_job_command, JobCommand},
        parsing::parse_optional_in_clause,
        restore_namespace::RestoreDatabaseStatement,
        set_search_path::SetSearchPathStatement,
        show_table_stats::ShowTableStatsStatement,
        storage_commands::CreateStorageStatement,
        subscribe_commands::SubscribeStatement,
        topic_commands::parse_create_topic,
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

#[test]
fn clauses_after_names_spelled_like_keywords_are_found() {
    let stmt =
        CreateTableStatement::parse("CREATE TABLE using (id INT) USING kalamdb", &ns()).unwrap();
    assert_eq!(stmt.table_name.as_str(), "using");

    for (sql, table, history) in [
        ("DESCRIBE TABLE app . history HISTORY", "history", true),
        ("DESCRIBE TABLE app . history", "history", false),
        ("DESCRIBE TABLE history", "history", false),
        ("DESCRIBE TABLE app.t /* c */ HISTORY;", "t", true),
    ] {
        let stmt = DescribeTableStatement::parse(sql).unwrap();
        assert_eq!((stmt.table_name.as_str(), stmt.show_history), (table, history), "{sql}");
    }
    assert!(DescribeTableStatement::parse("DESCRIBE TABLE app.t HISTORY extra").is_err());
}

#[test]
fn qualified_names_are_read_across_comments() {
    for sql in [
        "SHOW STATS FOR TABLE app.messages",
        "SHOW STATS FOR TABLE app./*c*/messages",
        "SHOW STATS FOR TABLE app/*c*/.messages",
    ] {
        let stmt = ShowTableStatsStatement::parse(sql).unwrap();
        assert_eq!(stmt.namespace_id.unwrap().as_str(), "app", "{sql}");
        assert_eq!(stmt.table_name.as_str(), "messages", "{sql}");
    }
    assert_eq!(parse_create_topic("CREATE TOPIC app./*c*/t").unwrap().topic_name, "app.t");

    let namespace = parse_optional_in_clause("SHOW TABLES IN foo", "SHOW TABLES").unwrap();
    assert_eq!(namespace.as_deref(), Some("foo"));
    for sql in ["SHOW TABLES IN foo.bar", "SHOW TABLES IN foo/*c*/.bar"] {
        assert!(parse_optional_in_clause(sql, "SHOW TABLES").is_err(), "{sql}");
    }
}

#[test]
fn invalid_ids_return_errors() {
    for sql in ["SET search_path TO 'a/b,c'", "SET search_path TO \"a/b,c\""] {
        assert!(SetSearchPathStatement::parse(sql).is_err(), "{sql}");
    }
    let stmt = SetSearchPathStatement::parse("SET search_path TO 'a,b', app").unwrap();
    assert_eq!(stmt.schemas[0].as_str(), "a,b");
    assert_eq!(stmt.schemas[1].as_str(), "app");

    let storage = |id: &str| {
        CreateStorageStatement::parse(&format!(
            "CREATE /* note */ STORAGE {id} TYPE filesystem PATH '/tmp'"
        ))
    };
    assert!(storage("\"bad id\"").is_err());
    assert_eq!(storage("name").unwrap().storage_id.as_str(), "name");
}

#[test]
fn contract_compiler_matches_the_runtime_parser() {
    let snapshot = compile_contract_sql(
        "CREATE SCHEMA app; CREATE TABLE app.t (id BIGINT PRIMARY KEY, a INT DEFAULT (NULL), b INT \
         DEFAULT (1 + 2) NOT NULL, c INT DEFAULT NULL) WITH (TYPE='USER', TYPE='SHARED');",
        "app",
    )
    .unwrap();
    assert_eq!(snapshot.tables["app.t"].kind, ContractTableKind::Shared);
    let ContractTypeKind::ImplicitTableRow { fields, .. } = &snapshot.types["app.t"].kind else {
        panic!("app.t must have an implicit row type");
    };
    let defaults: Vec<_> = fields[1..].iter().map(|f| f.default_expr.as_deref()).collect();
    assert_eq!(defaults, [Some("(NULL)"), Some("(1 + 2)"), Some("NULL")]);

    let topic = "CREATE SCHEMA app; CREATE TABLE app.t (id BIGINT PRIMARY KEY, body TEXT); CREATE \
                 TOPIC app.events;";
    let compile = |alter: &str| compile_contract_sql(&format!("{topic} {alter};"), "app");
    assert!(compile("ALTER TOPIC app.events SET RETENTION (retention_seconds = 5)").is_ok());
    assert!(compile("ALTER TOPIC app.events ADD SOURCE app.t ON INSERT WHERE body = 'x'").is_ok());
    let invalid = "ALTER TOPIC app.events ADD SOURCE app.t ON INSERT WHERE body = E'\\uZZZZ'";
    assert!(compile(invalid).is_err());
}
