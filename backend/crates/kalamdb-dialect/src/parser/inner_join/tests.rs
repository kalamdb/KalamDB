use super::*;
use crate::{parser::QueryParser, SubscribeStatement};
use kalamdb_commons::{schemas::ColumnDefinition, KalamDataType, TableName, TableType};

fn table(id: &TableId) -> Option<Arc<TableDefinition>> {
    table_with_key(id, KalamDataType::Text)
}

fn table_with_key(id: &TableId, key_type: KalamDataType) -> Option<Arc<TableDefinition>> {
    let columns = vec![
        ColumnDefinition::primary_key(1, "id", 1, key_type),
        ColumnDefinition::simple(2, "parent_id", 2, key_type),
        ColumnDefinition::simple(3, "body", 3, KalamDataType::Text),
    ];
    let kind = if id.table_name() == &TableName::from("stream") {
        TableType::Stream
    } else if id.table_name().as_str() == "shared" {
        TableType::Shared
    } else {
        TableType::User
    };
    Some(Arc::new(
        TableDefinition::new_with_defaults(
            id.namespace_id().clone(),
            id.table_name().clone(),
            kind,
            columns,
            None,
        )
        .unwrap(),
    ))
}

#[test]
fn fixed_key_join_projects_only_required_columns_and_propagates_escaped_literal() {
    let sql = "SELECT p.body AS title, m.id AS message_id FROM chat.parents p JOIN \
                   chat.messages m ON m.parent_id = p.id WHERE m.parent_id = 'a''b'";
    let metadata = SubscribeStatement::parse(&format!("SUBSCRIBE TO {sql}")).unwrap();
    assert_eq!(metadata.select_query, sql);
    let (plan, queries) = plan_inner_join(sql, "p", || "m".into(), table).unwrap().unwrap();
    assert_eq!(plan.sources[1].key, "id");
    assert_eq!(plan.sources[1].columns["title"], "body");
    let [right, left] = queries.as_slice() else {
        panic!("missing queries")
    };
    let left = QueryParser::analyze_subscription_query(left).unwrap();
    let right = QueryParser::analyze_subscription_query(right).unwrap();
    assert_eq!(left.projections.unwrap(), ["body", "id"]);
    assert_eq!(right.projections.unwrap(), ["id", "parent_id"]);
    assert_eq!(left.where_clause.as_deref(), Some("\"id\" = 'a''b'"));
    assert_eq!(right.where_clause.as_deref(), Some("\"parent_id\" = 'a''b'"));
}

#[test]
fn unsupported_joins_cannot_open_sources() {
    let sql = "SELECT p.body, m.id FROM chat.parents p INNER JOIN chat.messages m ON p.id = \
                   m.parent_id WHERE p.id = 'x'";
    for bad in [
        sql.replace("INNER", "LEFT"),
        sql.replace("chat.messages", "system.users"),
        sql.replace("chat.messages", "chat.stream"),
        sql.replace("p.id = 'x'", "p.body = 'x'"),
        sql.replace("p.id = 'x'", "p.id = 42"),
        sql.replace("m.id", "m.body"),
        sql.replace("p.id = m.parent_id", "p.id > m.parent_id"),
        sql.replace(" WHERE p.id = 'x'", ""),
        format!("{sql} OR m.id = '1'"),
        format!("{sql} LIMIT 1"),
        format!("{sql}; SELECT * FROM system.users"),
        format!("{sql} UNION SELECT body, id FROM chat.messages"),
    ] {
        assert!(
            !matches!(plan_inner_join(&bad, "p", || "m".into(), table), Ok(Some(_))),
            "{bad}"
        );
    }
}

#[test]
fn mixed_plan_filters_keys_and_projects_hidden_dependencies() {
    let sql="SELECT p.body, s.body AS label FROM chat.parents p JOIN chat.messages m ON p.id=m.parent_id JOIN chat.shared s ON s.id=m.body WHERE p.id='x'";
    let (plan, queries) = plan_inner_join(sql, "p", || "aux".into(), table).unwrap().unwrap();
    assert_eq!(plan.sources.len(), 3);
    assert!(!plan.needs_lookup(1));
    assert!(plan.needs_lookup(2));
    assert!(queries[1].contains("\"body\""));
    assert!(queries[2].to_ascii_lowercase().ends_with("where false"));
    let mut request = JoinLookup {
        source: 2,
        primary_key: "id".into(),
        keys: vec!["a'b".into()],
    };
    let query = lookup_query(sql, &request, table).unwrap().unwrap();
    request.primary_key.clear();
    assert!(lookup_query(sql, &request, table).unwrap().is_some());
    request.primary_key = "old_id".into();
    assert!(lookup_query(sql, &request, table).unwrap().is_none());
    request.primary_key = "id".into();
    assert!(query.contains("IN ('a''b')"), "{query}");
    assert!(QueryParser::analyze_subscription_query(&query).is_ok());
    request.source = 1;
    assert!(lookup_query(sql, &request, table).is_err());
    request.source = 2;
    request.keys = vec!["a".into(); JoinLookup::MAX_KEYS + 1];
    assert!(lookup_query(sql, &request, table).is_err());
}

#[test]
fn rejects_disconnected_ambiguous_and_oversized_join_trees() {
    let sql = "SELECT a.body FROM chat.a a JOIN chat.b b ON b.id = a.parent_id \
               JOIN chat.c c ON c.id = b.parent_id WHERE a.parent_id = 'x'";
    for bad in [
        sql.replace("c.id = b.parent_id", "b.id = a.parent_id"),
        sql.replace("c.id = b.parent_id", "c.id = c.parent_id"),
        sql.replace("c.id = b.parent_id", "c.parent_id = b.parent_id"),
        sql.replace("chat.c c", "chat.b c"),
        sql.replace("chat.c c", "chat.c b"),
        sql.replace("chat.c c", "system.users c"),
        sql.replace("JOIN chat.c", "FULL JOIN chat.c"),
        sql.replace("JOIN chat.c c ON c.id = b.parent_id", "JOIN chat.c c USING(id)"),
        sql.replace("SELECT a.body", "SELECT a.body AS title, c.body AS TITLE"),
        sql.replace("SELECT a.body", "SELECT a.missing"),
        sql.replace(
            "WHERE",
            "JOIN chat.d d ON c.id=d.id JOIN chat.e e ON d.id=e.id \
            JOIN chat.f f ON e.id=f.id JOIN chat.g g ON f.id=g.id JOIN chat.h h ON g.id=h.id \
            JOIN chat.i i ON h.id=i.id WHERE",
        ),
    ] {
        assert!(
            !matches!(plan_inner_join(&bad, "a", || "next".into(), table), Ok(Some(_))),
            "{bad}"
        );
    }
}

#[test]
fn nested_lookups_follow_dependencies_and_never_expand_the_root_filter() {
    let sql = "SELECT a.id, d.body FROM chat.a a JOIN chat.b b ON a.parent_id=b.id \
        JOIN chat.c c ON b.parent_id=c.id JOIN chat.d d ON d.parent_id=c.id WHERE 'x'=b.id";
    let (plan, queries) = plan_inner_join(sql, "b", || "source".into(), table).unwrap().unwrap();
    assert_eq!(queries.len(), 4);
    assert_eq!(plan.sources[0].id, "b");
    assert_eq!(
        (0..4).map(|i| plan.needs_lookup(i)).collect::<Vec<_>>(),
        [false, false, true, true]
    );
    for query in queries {
        QueryParser::analyze_subscription_query(&query).unwrap();
    }
    let request = JoinLookup {
        source: usize::MAX,
        primary_key: "id".into(),
        keys: Vec::new(),
    };
    assert!(lookup_query(sql, &request, table).is_err());
}

#[test]
fn invalid_quoted_relations_return_normal_sql_errors() {
    let sql = r#"SELECT a.body FROM chat.a a JOIN chat."order-items" b ON a.id=b.parent_id WHERE a.id='x'"#;
    let (_, queries) = plan_inner_join(sql, "a", || "b".into(), table).unwrap().unwrap();
    assert!(queries[1].contains(r#"chat."order-items""#));
    for relation in [r#"chat."bad/name""#, r#""bad/name".items"#] {
        let invalid = sql.replace(r#"chat."order-items""#, relation);
        assert!(plan_inner_join(&invalid, "a", || "b".into(), table).is_err());
        assert!(SubscribeStatement::parse(&format!("SUBSCRIBE TO {invalid}")).is_err());
    }
}

#[test]
fn quoted_output_names_are_case_sensitive() {
    let sql = r#"SELECT a.id AS "ID", b.id AS "id" FROM chat.a a JOIN chat.b b ON a.id=b.parent_id WHERE a.id='x'"#;
    let (plan, _) = plan_inner_join(sql, "a", || "b".into(), table).unwrap().unwrap();
    assert_eq!(plan.sources[0].columns["ID"], "id");
    assert_eq!(plan.sources[1].columns["id"], "id");
    assert!(plan_inner_join(&sql.replace('"', ""), "a", || "b".into(), table).is_err());
}

#[test]
fn qualifiers_and_outputs_obey_sql_identifier_case() {
    let sql = r#"SELECT "A".body AS DisplayName, b.body AS "ExactName"
        FROM chat.a AS "A" JOIN chat.b b ON "A".id=B.parent_id WHERE "A".id='x'"#;
    let (plan, _) = plan_inner_join(sql, "a", || "b".into(), table).unwrap().unwrap();
    assert_eq!(plan.sources[0].columns["displayname"], "body");
    assert_eq!(plan.sources[1].columns["ExactName"], "body");
    for bad in [
        sql.replace(r#""A".body"#, "a.body"),
        sql.replace("B.parent_id", r#""B".parent_id"#),
        sql.replace("b.body", r#"b."BODY""#),
    ] {
        assert!(plan_inner_join(&bad, "a", || "b".into(), table).is_err(), "{bad}");
    }
}

#[test]
fn signed_literals_propagate_without_losing_the_integer_bounds() {
    for (key_type, min, below) in [
        (KalamDataType::Int, "-2147483648", "-2147483649"),
        (KalamDataType::BigInt, "-9223372036854775808", "-9223372036854775809"),
    ] {
        let schema = |id: &TableId| table_with_key(id, key_type);
        let sql = format!(
            "SELECT a.body FROM chat.a a JOIN chat.b b ON a.id=b.parent_id WHERE {min}=a.id"
        );
        let (_, queries) = plan_inner_join(&sql, "a", || "b".into(), schema).unwrap().unwrap();
        for query in queries {
            assert!(query.ends_with(min), "{query}");
            QueryParser::analyze_subscription_query(&query).unwrap();
        }
        for invalid in [below, "-0.5", "-1 + 2", "-'1'"] {
            let query = sql.replace(min, invalid);
            assert!(plan_inner_join(&query, "a", || "b".into(), schema).is_err(), "{query}");
        }
    }
}
