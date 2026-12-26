//! Topic pub/sub SQL command parsers.
//!
//! This module handles parsing of topic-related SQL commands:
//! - CREATE TOPIC: Define a new pub/sub topic
//! - DROP TOPIC: Remove a topic
//! - ALTER TOPIC ADD SOURCE: Add a table route to a topic
//! - ALTER TOPIC SET/CLEAR RETENTION: Configure topic retention limits
//! - CONSUME FROM: Consume messages from a topic
//! - RESET CONSUMER GROUP: Move a consumer group cursor to a specific next offset

use std::str::FromStr;

use kalamdb_commons::models::{PayloadMode, TableId, TopicId, TopicOp};
use sqlparser::tokenizer::Token;

use crate::{
    ddl::parsing::parse_table_reference,
    parser::{
        query_parser::QueryParser,
        utils::{
            normalize_sql,
            sql_tokens::{string_literal, SqlTokens},
        },
    },
    DdlAst,
};

/// CREATE TOPIC statement
///
/// Syntax:
/// ```sql
/// CREATE TOPIC <topic_name>
/// [PARTITIONS <count>]
/// [WITH (retention_seconds = <int|NULL>, retention_max_bytes = <int|NULL>)];
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTopicStatement {
    pub topic_name: String,
    pub if_not_exists: bool,
    pub partitions: Option<u32>,
    /// Outer `None` means omitted; inner `None` means explicit SQL NULL.
    pub retention_seconds: Option<Option<i64>>,
    /// Outer `None` means omitted; inner `None` means explicit SQL NULL.
    pub retention_max_bytes: Option<Option<i64>>,
}

/// DROP TOPIC statement
///
/// Syntax:
/// ```sql
/// DROP TOPIC [IF EXISTS] <topic_name>;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct DropTopicStatement {
    pub topic_name: String,
    pub if_exists: bool,
}

/// CLEAR TOPIC statement
///
/// Syntax:
/// ```sql
/// CLEAR TOPIC <topic_name>;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ClearTopicStatement {
    pub topic_id: kalamdb_commons::models::TopicId,
}

/// ALTER TOPIC ADD SOURCE statement
///
/// Syntax:
/// ```sql
/// ALTER TOPIC <topic_name>
/// ADD SOURCE <table_name>
/// ON <operation>
/// [WHERE <filter>]
/// [WITH (payload = '<mode>')];
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct AddTopicSourceStatement {
    pub topic_name: String,
    pub table_id: TableId,
    pub table_name_qualified: bool,
    pub operation: TopicOp,
    pub filter_expr: Option<String>,
    pub payload_mode: PayloadMode,
}

/// ALTER TOPIC SET RETENTION statement
///
/// Syntax:
/// ```sql
/// ALTER TOPIC <topic_name>
/// SET RETENTION WITH (retention_seconds = <int|NULL>, retention_max_bytes = <int|NULL>);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct AlterTopicRetentionStatement {
    pub topic_name: String,
    /// Outer `None` means omitted; inner `None` means explicit SQL NULL.
    pub retention_seconds: Option<Option<i64>>,
    /// Outer `None` means omitted; inner `None` means explicit SQL NULL.
    pub retention_max_bytes: Option<Option<i64>>,
}

/// ALTER TOPIC CLEAR RETENTION statement
///
/// Syntax:
/// ```sql
/// ALTER TOPIC <topic_name> CLEAR RETENTION;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ClearTopicRetentionStatement {
    pub topic_name: String,
}

/// CONSUME FROM statement
///
/// Syntax:
/// ```sql
/// CONSUME FROM <topic_name>
/// [GROUP '<group_id>']
/// [FROM <position>]
/// [LIMIT <count>];
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumeStatement {
    pub topic_name: String,
    pub group_id: Option<String>,
    pub position: ConsumePosition,
    pub limit: Option<u64>,
}

/// Position to start consuming from
#[derive(Debug, Clone, PartialEq)]
pub enum ConsumePosition {
    /// Start from earliest available message
    Earliest,
    /// Start from latest message (only new messages)
    Latest,
    /// Start from specific offset
    Offset(u64),
}

/// ACK statement for committing consumer group offsets
///
/// Syntax:
/// ```sql
/// ACK <topic_name>
/// GROUP '<group_id>'
/// [PARTITION <partition_id>]
/// UPTO OFFSET <offset>;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct AckStatement {
    pub topic_name: String,
    pub group_id: String,
    pub partition_id: u32,
    pub upto_offset: u64,
}

/// RESET CONSUMER GROUP statement for moving a group cursor.
///
/// Syntax:
/// ```sql
/// RESET CONSUMER GROUP '<group_id>'
/// ON <topic_name>
/// [PARTITION <partition_id>]
/// TO <offset>;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ResetConsumerGroupStatement {
    pub topic_name: String,
    pub group_id: String,
    pub partition_id: u32,
    pub next_offset: u64,
}

// Implement DdlAst trait for all topic statement types
impl DdlAst for CreateTopicStatement {}
impl DdlAst for DropTopicStatement {}
impl DdlAst for ClearTopicStatement {}
impl DdlAst for AddTopicSourceStatement {}
impl DdlAst for AlterTopicRetentionStatement {}
impl DdlAst for ClearTopicRetentionStatement {}
impl DdlAst for ConsumeStatement {}
impl DdlAst for AckStatement {}
impl DdlAst for ResetConsumerGroupStatement {}

/// Parse CREATE TOPIC statement
///
/// Syntax: CREATE TOPIC [IF NOT EXISTS] <name> [PARTITIONS <count>] [WITH (...)]
pub fn parse_create_topic(sql: &str) -> Result<CreateTopicStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let mut name_at = tokens
        .strip_prefix("CREATE TOPIC")
        .ok_or_else(|| "Expected CREATE TOPIC".to_string())?;

    let if_not_exists = tokens.match_phrase("IF", name_at).is_some();
    if if_not_exists {
        name_at = tokens
            .match_phrase("IF NOT EXISTS", name_at)
            .ok_or_else(|| "Expected IF NOT EXISTS after CREATE TOPIC".to_string())?;
    }
    let (topic_name, clauses) = tokens
        .object_name(name_at)
        .ok_or_else(|| "Topic name required after CREATE TOPIC".to_string())?;

    // Optional: PARTITIONS <count>
    let partitions = match tokens.find("PARTITIONS", clauses) {
        Some(clause) => {
            Some(parse_number(&tokens, clause.end, "Partition count must be a positive integer")?)
        },
        None => None,
    };

    let (retention_seconds, retention_max_bytes) = match tokens.find("WITH", clauses) {
        Some(clause) => parse_retention_options(tokens.text_from(clause.end))?,
        None => (None, None),
    };

    Ok(CreateTopicStatement {
        topic_name,
        if_not_exists,
        partitions,
        retention_seconds,
        retention_max_bytes,
    })
}

/// Parse DROP TOPIC statement
///
/// Syntax: DROP TOPIC [IF EXISTS] <name>
pub fn parse_drop_topic(sql: &str) -> Result<DropTopicStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let rest = tokens
        .strip_prefix("DROP TOPIC")
        .ok_or_else(|| "Expected DROP TOPIC".to_string())?;
    let after_if_exists = tokens.match_phrase("IF EXISTS", rest);

    Ok(DropTopicStatement {
        topic_name: parse_topic_name(&tokens, after_if_exists.unwrap_or(rest))?.0,
        if_exists: after_if_exists.is_some(),
    })
}

/// Parse CLEAR TOPIC statement
///
/// Syntax: CLEAR TOPIC <name>
pub fn parse_clear_topic(sql: &str) -> Result<ClearTopicStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let name_at = tokens
        .strip_prefix("CLEAR TOPIC")
        .ok_or_else(|| "Expected CLEAR TOPIC".to_string())?;

    Ok(ClearTopicStatement {
        topic_id: TopicId::new(parse_topic_name(&tokens, name_at)?.0),
    })
}

/// True when `clause` directly follows the topic name in an ALTER TOPIC statement.
pub(crate) fn alter_topic_has_clause(sql: &str, clause: &str) -> bool {
    SqlTokens::tokenize(sql).is_ok_and(|tokens| {
        parse_alter_topic_name(&tokens)
            .is_ok_and(|(_, clauses)| tokens.match_phrase(clause, clauses).is_some())
    })
}

/// Parse ALTER TOPIC SET RETENTION statement
///
/// Syntax: ALTER TOPIC <name> SET RETENTION WITH (...)
pub fn parse_alter_topic_set_retention(sql: &str) -> Result<AlterTopicRetentionStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let (topic_name, clauses) = parse_alter_topic_name(&tokens)?;
    let set_retention = tokens
        .find("SET RETENTION", clauses)
        .ok_or_else(|| "Expected SET RETENTION".to_string())?;
    let with_clause = tokens
        .find("WITH", set_retention.end)
        .ok_or_else(|| "WITH clause not found".to_string())?;
    let (retention_seconds, retention_max_bytes) =
        parse_retention_options(tokens.text_from(with_clause.end))?;

    Ok(AlterTopicRetentionStatement {
        topic_name,
        retention_seconds,
        retention_max_bytes,
    })
}

/// Parse ALTER TOPIC CLEAR RETENTION statement
///
/// Syntax: ALTER TOPIC <name> CLEAR RETENTION
pub fn parse_alter_topic_clear_retention(
    sql: &str,
) -> Result<ClearTopicRetentionStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let (topic_name, clauses) = parse_alter_topic_name(&tokens)?;
    if tokens.find("CLEAR RETENTION", clauses).is_none() {
        return Err("Expected CLEAR RETENTION".to_string());
    }

    Ok(ClearTopicRetentionStatement { topic_name })
}

/// Parse ALTER TOPIC ADD SOURCE statement
///
/// Syntax: ALTER TOPIC <name> ADD SOURCE <table> ON <op> [WHERE ...] [WITH (...)]
pub fn parse_alter_topic_add_source(sql: &str) -> Result<AddTopicSourceStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let (topic_name, clauses) = parse_alter_topic_name(&tokens)?;

    let source = tokens
        .find("ADD SOURCE", clauses)
        .ok_or_else(|| "Expected ADD SOURCE".to_string())?;
    let (table_str, after_table) = tokens
        .object_name(source.end)
        .ok_or_else(|| "Missing value after SOURCE".to_string())?;
    let (table_id, table_name_qualified) = parse_table_id(&table_str)?;

    let on = tokens
        .find("ON", after_table)
        .ok_or_else(|| "ON keyword not found".to_string())?;
    let (operation, after_operation) =
        tokens.word(on.end).ok_or_else(|| "Missing value after ON".to_string())?;
    let operation = parse_topic_operation(operation)?;

    let with_clause = tokens.find("WITH", after_operation);

    // Optional: WHERE clause (everything up to WITH or the end)
    let filter_expr = match tokens.find("WHERE", after_operation) {
        Some(clause) => {
            let end = with_clause
                .as_ref()
                .map(|with| with.start)
                .filter(|start| *start >= clause.end)
                .unwrap_or(tokens.len());
            let filter_expr = normalize_sql(tokens.text(clause.end..end));
            QueryParser::validate_row_filter_expr(&filter_expr).map_err(|e| e.to_string())?;
            Some(filter_expr)
        },
        None => None,
    };

    // Optional: WITH clause for payload mode
    let payload_mode = match with_clause {
        Some(clause) => parse_payload_mode(&tokens, clause.end)?,
        None => PayloadMode::Full,
    };

    Ok(AddTopicSourceStatement {
        topic_name,
        table_id,
        table_name_qualified,
        operation,
        filter_expr,
        payload_mode,
    })
}

/// Parse CONSUME FROM statement
///
/// Syntax: CONSUME FROM <topic> [GROUP '<id>'] [FROM <pos>] [LIMIT <n>]
pub fn parse_consume(sql: &str) -> Result<ConsumeStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let name_at = tokens
        .strip_prefix("CONSUME FROM")
        .ok_or_else(|| "Expected CONSUME FROM".to_string())?;
    let (topic_name, clauses) = parse_topic_name(&tokens, name_at)?;

    let group_id = match tokens.find("GROUP", clauses) {
        Some(clause) => Some(parse_group_id(&tokens, clause.end)?),
        None => None,
    };
    let position = match tokens.find("FROM", clauses) {
        Some(clause) => parse_consume_position(&tokens, clause.end)?,
        None => ConsumePosition::Latest,
    };
    let limit = match tokens.find("LIMIT", clauses) {
        Some(clause) => {
            Some(parse_number(&tokens, clause.end, "LIMIT must be a positive integer")?)
        },
        None => None,
    };

    Ok(ConsumeStatement {
        topic_name,
        group_id,
        position,
        limit,
    })
}

/// Parse ACK statement
///
/// Syntax: ACK <topic> GROUP '<group>' [PARTITION <n>] UPTO OFFSET <offset>
pub fn parse_ack(sql: &str) -> Result<AckStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let name_at = tokens.strip_prefix("ACK").ok_or_else(|| "Expected ACK statement".to_string())?;
    let (topic_name, clauses) = parse_topic_name(&tokens, name_at)?;

    let group = tokens
        .find("GROUP", clauses)
        .ok_or_else(|| "ACK requires GROUP clause".to_string())?;
    let offset = tokens
        .find("UPTO OFFSET", clauses)
        .ok_or_else(|| "ACK requires UPTO OFFSET clause".to_string())?;

    Ok(AckStatement {
        topic_name,
        group_id: parse_group_id(&tokens, group.end)?,
        partition_id: parse_partition_id(&tokens, clauses)?,
        upto_offset: parse_offset(&tokens, offset.end)?,
    })
}

/// Parse RESET CONSUMER GROUP statement.
///
/// Syntax: RESET CONSUMER GROUP '<group>' ON <topic> [PARTITION <n>] TO <offset>
pub fn parse_reset_consumer_group(sql: &str) -> Result<ResetConsumerGroupStatement, String> {
    let tokens = SqlTokens::tokenize(sql)?;
    let group_at = tokens
        .strip_prefix("RESET CONSUMER GROUP")
        .ok_or_else(|| "Expected RESET CONSUMER GROUP statement".to_string())?;
    let group_id = parse_group_id(&tokens, group_at)?;

    let on = tokens
        .find("ON", group_at + 1)
        .ok_or_else(|| "RESET requires ON <topic>".to_string())?;
    let (topic_name, clauses) = parse_topic_name(&tokens, on.end)?;
    let to = tokens
        .find("TO", clauses)
        .ok_or_else(|| "RESET requires TO <offset>".to_string())?;

    Ok(ResetConsumerGroupStatement {
        topic_name,
        group_id,
        partition_id: parse_partition_id(&tokens, clauses)?,
        next_offset: parse_offset(&tokens, to.end)?,
    })
}

// Helper functions

/// Topic name at `at` and the position after it.
fn parse_topic_name(tokens: &SqlTokens<'_>, at: usize) -> Result<(String, usize), String> {
    tokens.object_name(at).ok_or_else(|| "Expected topic name".to_string())
}

/// Topic name after ALTER TOPIC and the position after it.
fn parse_alter_topic_name(tokens: &SqlTokens<'_>) -> Result<(String, usize), String> {
    let name_at = tokens
        .strip_prefix("ALTER TOPIC")
        .ok_or_else(|| "Expected ALTER TOPIC".to_string())?;
    parse_topic_name(tokens, name_at)
}

fn parse_number<T: FromStr>(tokens: &SqlTokens<'_>, at: usize, error: &str) -> Result<T, String> {
    tokens
        .value(at)
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| error.to_string())
}

fn parse_offset(tokens: &SqlTokens<'_>, at: usize) -> Result<u64, String> {
    let value = tokens.value(at).ok_or_else(|| "Missing offset value".to_string())?;
    value
        .parse()
        .map_err(|_| format!("Invalid offset '{value}'. Must be a non-negative integer"))
}

/// Optional PARTITION clause, defaulting to partition 0.
fn parse_partition_id(tokens: &SqlTokens<'_>, from: usize) -> Result<u32, String> {
    match tokens.find("PARTITION", from) {
        Some(clause) => {
            parse_number(tokens, clause.end, "PARTITION must be a non-negative integer")
        },
        None => Ok(0),
    }
}

fn parse_group_id(tokens: &SqlTokens<'_>, at: usize) -> Result<String, String> {
    tokens.value(at).ok_or_else(|| "Missing consumer group ID".to_string())
}

fn parse_table_id(table_str: &str) -> Result<(TableId, bool), String> {
    let (namespace, table_name) = parse_table_reference(table_str)?;
    match namespace {
        Some(namespace) => {
            TableId::try_from_strings(&namespace, &table_name).map(|table_id| (table_id, true))
        },
        None => TableId::try_from_namespace(kalamdb_commons::SchemaId::default_ns(), &table_name)
            .map(|table_id| (table_id, false)),
    }
}

fn parse_topic_operation(op_str: &str) -> Result<TopicOp, String> {
    match op_str.to_ascii_uppercase().as_str() {
        "INSERT" => Ok(TopicOp::Insert),
        "UPDATE" => Ok(TopicOp::Update),
        "DELETE" => Ok(TopicOp::Delete),
        op => Err(format!("Invalid operation '{}'. Expected INSERT, UPDATE, or DELETE", op)),
    }
}

type ParsedRetentionOptions = (Option<Option<i64>>, Option<Option<i64>>);

/// Parse the parenthesized option list after WITH.
fn parse_retention_options(options: &str) -> Result<ParsedRetentionOptions, String> {
    let options = normalize_sql(options);
    let inner = options
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| "WITH clause must be parenthesized".to_string())?;

    let mut retention_seconds = None;
    let mut retention_max_bytes = None;

    for option in inner.split(',') {
        let option = option.trim();
        if option.is_empty() {
            continue;
        }

        let (key, value) = option
            .split_once('=')
            .ok_or_else(|| "Expected key = value in WITH clause".to_string())?;
        let key = key.trim().to_ascii_lowercase();
        let value = parse_nullable_i64(value.trim())?;

        match key.as_str() {
            "retention_seconds" => {
                if retention_seconds.is_some() {
                    return Err("Duplicate retention_seconds option".to_string());
                }
                retention_seconds = Some(value);
            },
            "retention_max_bytes" => {
                if retention_max_bytes.is_some() {
                    return Err("Duplicate retention_max_bytes option".to_string());
                }
                retention_max_bytes = Some(value);
            },
            _ => return Err(format!("Unknown topic retention option '{}'", key)),
        }
    }

    if retention_seconds.is_none() && retention_max_bytes.is_none() {
        return Err("WITH clause must include retention_seconds or retention_max_bytes".to_string());
    }

    Ok((retention_seconds, retention_max_bytes))
}

fn parse_nullable_i64(value: &str) -> Result<Option<i64>, String> {
    let trimmed = value.trim_matches(|c| c == '\'' || c == '"').trim_end_matches(';');
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Ok(None);
    }

    let parsed = trimmed
        .parse::<i64>()
        .map_err(|_| format!("Invalid retention value '{}'. Expected integer or NULL", value))?;
    if parsed < 0 {
        return Err("Retention values must be non-negative integers or NULL".to_string());
    }

    Ok(Some(parsed))
}

/// Parse `(payload = <mode>)` after WITH.
fn parse_payload_mode(tokens: &SqlTokens<'_>, from: usize) -> Result<PayloadMode, String> {
    if tokens.token(from) != Some(&Token::LParen) {
        return Err("WITH clause must be parenthesized".to_string());
    }
    let is_payload = matches!(tokens.token(from + 1), Some(Token::Word(word))
        if word.value.eq_ignore_ascii_case("payload"));
    if !is_payload {
        return Err("Expected 'payload' parameter in WITH clause".to_string());
    }
    if tokens.token(from + 2) != Some(&Token::Eq) {
        return Err("Expected '=' after 'payload'".to_string());
    }

    let mode = match tokens.token(from + 3) {
        Some(Token::Word(word)) => word.value.as_str(),
        Some(token) => string_literal(token).unwrap_or_default(),
        None => "",
    };
    if tokens.token(from + 4) != Some(&Token::RParen) || from + 5 != tokens.len() {
        return Err(format!(
            "Invalid payload option '{}'. Expected (payload = 'key' | 'full' | 'diff')",
            tokens.text_from(from)
        ));
    }
    match mode.to_ascii_lowercase().as_str() {
        "key" => Ok(PayloadMode::Key),
        "full" => Ok(PayloadMode::Full),
        "diff" => Ok(PayloadMode::Diff),
        m => Err(format!("Invalid payload mode '{}'. Expected 'key', 'full', or 'diff'", m)),
    }
}

fn parse_consume_position(tokens: &SqlTokens<'_>, at: usize) -> Result<ConsumePosition, String> {
    let position = tokens.value(at).ok_or_else(|| "Missing position after FROM".to_string())?;
    match position.to_ascii_uppercase().as_str() {
        "EARLIEST" => Ok(ConsumePosition::Earliest),
        "LATEST" => Ok(ConsumePosition::Latest),
        offset => offset
            .parse()
            .map(ConsumePosition::Offset)
            .map_err(|_| format!("Invalid offset '{offset}'. Must be a number")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_create_topic() {
        let stmt = parse_create_topic("CREATE TOPIC app.notifications").unwrap();
        assert_eq!(stmt.topic_name, "app.notifications");
        assert!(!stmt.if_not_exists);
        assert_eq!(stmt.partitions, None);
    }

    #[test]
    fn test_parse_create_topic_if_not_exists() {
        let stmt = parse_create_topic("CREATE TOPIC IF NOT EXISTS app.notifications").unwrap();
        assert_eq!(stmt.topic_name, "app.notifications");
        assert!(stmt.if_not_exists);
        assert_eq!(stmt.partitions, None);
    }

    #[test]
    fn test_parse_create_topic_with_partitions() {
        let stmt = parse_create_topic("CREATE TOPIC app.events PARTITIONS 4").unwrap();
        assert_eq!(stmt.topic_name, "app.events");
        assert_eq!(stmt.partitions, Some(4));
    }

    #[test]
    fn test_parse_create_topic_with_retention() {
        let stmt = parse_create_topic(
            "CREATE TOPIC app.events PARTITIONS 4 WITH (retention_seconds = 3600, \
             retention_max_bytes = NULL)",
        )
        .unwrap();

        assert_eq!(stmt.topic_name, "app.events");
        assert_eq!(stmt.partitions, Some(4));
        assert_eq!(stmt.retention_seconds, Some(Some(3600)));
        assert_eq!(stmt.retention_max_bytes, Some(None));
    }

    #[test]
    fn test_parse_alter_topic_set_retention() {
        let stmt = parse_alter_topic_set_retention(
            "ALTER TOPIC app.events SET RETENTION WITH (retention_seconds = NULL, \
             retention_max_bytes = 1048576)",
        )
        .unwrap();

        assert_eq!(stmt.topic_name, "app.events");
        assert_eq!(stmt.retention_seconds, Some(None));
        assert_eq!(stmt.retention_max_bytes, Some(Some(1048576)));
    }

    #[test]
    fn test_parse_alter_topic_clear_retention() {
        let stmt =
            parse_alter_topic_clear_retention("ALTER TOPIC app.events CLEAR RETENTION").unwrap();

        assert_eq!(stmt.topic_name, "app.events");
    }

    #[test]
    fn test_parse_alter_topic_add_source_validates_filter() {
        let stmt = parse_alter_topic_add_source(
            "ALTER TOPIC app.events ADD SOURCE app.messages ON INSERT WHERE priority >= 5",
        )
        .unwrap();

        assert_eq!(stmt.topic_name, "app.events");
        assert!(stmt.table_name_qualified);
        assert_eq!(stmt.filter_expr, Some("priority >= 5".to_string()));
    }

    #[test]
    fn test_parse_alter_topic_add_source_tracks_unqualified_table_names() {
        let stmt =
            parse_alter_topic_add_source("ALTER TOPIC app.events ADD SOURCE messages ON INSERT")
                .unwrap();

        assert_eq!(stmt.table_id.namespace_id().as_str(), "default");
        assert_eq!(stmt.table_id.table_name().as_str(), "messages");
        assert!(!stmt.table_name_qualified);
    }

    #[test]
    fn test_parse_alter_topic_add_source_rejects_filter_subquery() {
        let err = parse_alter_topic_add_source(
            "ALTER TOPIC app.events ADD SOURCE app.messages ON INSERT WHERE EXISTS (SELECT 1)",
        )
        .unwrap_err();

        assert!(err.contains("does not support subqueries"));
    }

    #[test]
    fn test_parse_alter_topic_add_source_rejects_filter_trailing_tokens() {
        let err = parse_alter_topic_add_source(
            "ALTER TOPIC app.events ADD SOURCE app.messages ON INSERT WHERE id = 1; DROP TOPIC x",
        )
        .unwrap_err();

        assert!(err.contains("trailing tokens"));
    }

    #[test]
    fn test_parse_drop_topic() {
        let stmt = parse_drop_topic("DROP TOPIC app.old_topic").unwrap();
        assert_eq!(stmt.topic_name, "app.old_topic");
        assert!(!stmt.if_exists);
    }

    #[test]
    fn test_parse_drop_topic_if_exists() {
        let stmt = parse_drop_topic("DROP TOPIC IF EXISTS chat_demo.ai_inbox").unwrap();
        assert_eq!(stmt.topic_name, "chat_demo.ai_inbox");
        assert!(stmt.if_exists);
    }

    #[test]
    fn test_parse_consume_basic() {
        let stmt = parse_consume("CONSUME FROM app.messages").unwrap();
        assert_eq!(stmt.topic_name, "app.messages");
        assert_eq!(stmt.group_id, None);
        assert_eq!(stmt.position, ConsumePosition::Latest);
        assert_eq!(stmt.limit, None);
    }

    #[test]
    fn test_parse_consume_with_group() {
        let stmt = parse_consume("CONSUME FROM app.messages GROUP 'ai-service'").unwrap();
        assert_eq!(stmt.topic_name, "app.messages");
        assert_eq!(stmt.group_id, Some("ai-service".to_string()));
    }

    #[test]
    fn test_parse_consume_with_position() {
        let stmt = parse_consume("CONSUME FROM app.messages FROM EARLIEST LIMIT 100").unwrap();
        assert_eq!(stmt.position, ConsumePosition::Earliest);
        assert_eq!(stmt.limit, Some(100));
    }

    #[test]
    fn test_parse_ack_basic() {
        let stmt = parse_ack("ACK app.messages GROUP 'ai-service' UPTO OFFSET 100").unwrap();
        assert_eq!(stmt.topic_name, "app.messages");
        assert_eq!(stmt.group_id, "ai-service");
        assert_eq!(stmt.partition_id, 0);
        assert_eq!(stmt.upto_offset, 100);
    }

    #[test]
    fn test_parse_ack_with_partition() {
        let stmt =
            parse_ack("ACK app.messages GROUP 'ai-service' PARTITION 2 UPTO OFFSET 500").unwrap();
        assert_eq!(stmt.topic_name, "app.messages");
        assert_eq!(stmt.group_id, "ai-service");
        assert_eq!(stmt.partition_id, 2);
        assert_eq!(stmt.upto_offset, 500);
    }

    #[test]
    fn test_parse_reset_consumer_group_basic() {
        let stmt =
            parse_reset_consumer_group("RESET CONSUMER GROUP 'ai-service' ON app.messages TO 0")
                .unwrap();
        assert_eq!(stmt.topic_name, "app.messages");
        assert_eq!(stmt.group_id, "ai-service");
        assert_eq!(stmt.partition_id, 0);
        assert_eq!(stmt.next_offset, 0);
    }

    #[test]
    fn test_parse_reset_consumer_group_with_partition() {
        let stmt = parse_reset_consumer_group(
            "RESET CONSUMER GROUP 'ai-service' ON app.messages PARTITION 2 TO 500;",
        )
        .unwrap();
        assert_eq!(stmt.topic_name, "app.messages");
        assert_eq!(stmt.group_id, "ai-service");
        assert_eq!(stmt.partition_id, 2);
        assert_eq!(stmt.next_offset, 500);
    }

    #[test]
    fn topic_filter_text_is_preserved() {
        for filter in [
            "body = 'مرحبا  بالعالم'",
            "body = 'שלום' AND id > 1",
            "body = '你好  WITH (payload = ''key'') WHERE x'",
            "body = '🎉 it''s  ON DELETE -- not a comment'",
            "body = 'İstanbul ŉ ß ſ' AND \"with\" = 1",
        ] {
            let stmt = parse_alter_topic_add_source(&format!(
                "alter topic app.events\n add source app.messages on insert\n where   {filter}\n \
                 with (payload = 'diff');"
            ))
            .unwrap();
            assert_eq!(stmt.filter_expr.as_deref(), Some(filter));
            assert_eq!(stmt.operation, TopicOp::Insert);
            assert_eq!(stmt.payload_mode, PayloadMode::Diff);
        }
    }

    #[test]
    fn topic_keywords_in_names_and_values_are_not_clauses() {
        let stmt = parse_create_topic("CREATE TOPIC app.partitions").unwrap();
        assert_eq!((stmt.topic_name.as_str(), stmt.partitions), ("app.partitions", None));

        let stmt =
            parse_consume("CONSUME FROM app.group GROUP 'ŉ a FROM 5 LIMIT 9' LIMIT 3").unwrap();
        assert_eq!(stmt.group_id.as_deref(), Some("ŉ a FROM 5 LIMIT 9"));
        assert_eq!(stmt.position, ConsumePosition::Latest);
        assert_eq!(stmt.limit, Some(3));

        let stmt = parse_ack(
            "ACK app.messages GROUP 'it''s  PARTITION 7 你好' /* PARTITION 8 */ UPTO OFFSET 5",
        )
        .unwrap();
        assert_eq!(stmt.group_id, "it's  PARTITION 7 你好");
        assert_eq!((stmt.partition_id, stmt.upto_offset), (0, 5));

        let stmt =
            parse_reset_consumer_group("RESET CONSUMER GROUP 'ŉ ON x TO 1' ON app.messages TO 9")
                .unwrap();
        assert_eq!(stmt.group_id, "ŉ ON x TO 1");
        assert_eq!((stmt.topic_name.as_str(), stmt.next_offset), ("app.messages", 9));
    }

    #[test]
    fn malformed_topic_commands_return_errors() {
        for sql in [
            "CREATE TOPIC",
            "CREATE TOPIC IF é",
            "CREATE TOPIC a PARTITIONS",
            "CREATE TOPIC a WITH é",
        ] {
            assert!(parse_create_topic(sql).is_err(), "{sql}");
        }
        for sql in [
            "DROP TOPIC",
            "DROP TOPIC IF EXISTS",
            "DROP TOPIC 'é",
            "DROP ŉTOPIC x",
        ] {
            assert!(parse_drop_topic(sql).is_err(), "{sql}");
        }
        // `é` straddles the byte length of IF EXISTS.
        assert_eq!(parse_drop_topic("DROP TOPIC abcdefghé").unwrap().topic_name, "abcdefghé");
        for sql in [
            "ALTER TOPIC a ADD SOURCE",
            "ALTER TOPIC a ADD SOURCE t ON",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WHERE",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WHERE x = 'é",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WITH (payload",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WITH (payload = é)",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WITH (payload = key-extra)",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WITH (payload = 'key'",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WITH payload = 'key'",
            "ALTER TOPIC a ADD SOURCE t ON INSERT WITH (payload = 'key') extra",
        ] {
            assert!(parse_alter_topic_add_source(sql).is_err(), "{sql}");
        }
        for sql in [
            "CONSUME FROM",
            "CONSUME FROM a GROUP",
            "CONSUME FROM a FROM",
            "CONSUME FROM a FROM é",
        ] {
            assert!(parse_consume(sql).is_err(), "{sql}");
        }
        for sql in [
            "ACK",
            "ACK a GROUP",
            "ACK a GROUP 'g' UPTO OFFSET",
            "ACK a GROUP 'g UPTO OFFSET 1",
        ] {
            assert!(parse_ack(sql).is_err(), "{sql}");
        }
        for sql in [
            "RESET CONSUMER GROUP",
            "RESET CONSUMER GROUP 'g' ON",
            "RESET CONSUMER GROUP 'g' ON a TO é",
        ] {
            assert!(parse_reset_consumer_group(sql).is_err(), "{sql}");
        }
    }
}
