//! DESCRIBE TABLE statement parser
//!
//! Parses SQL statements like:
//! - DESCRIBE TABLE table_name
//! - DESCRIBE TABLE namespace.table_name
//! - DESC TABLE table_name
//! - DESCRIBE TABLE table_name HISTORY (show schema versions)

use kalamdb_commons::models::{SchemaId, TableName};

use crate::{
    ddl::{parsing::parse_table_reference, DdlResult},
    parser::utils::sql_tokens::SqlTokens,
};

/// DESCRIBE TABLE statement
#[derive(Debug, Clone, PartialEq)]
pub struct DescribeTableStatement {
    /// Optional namespace (if qualified name used)
    pub namespace_id: Option<SchemaId>,

    /// Table name to describe
    pub table_name: TableName,

    /// If true, show schema history (all versions)
    pub show_history: bool,
}

impl DescribeTableStatement {
    /// Parse a DESCRIBE TABLE statement from SQL
    ///
    /// Supports syntax:
    /// - DESCRIBE TABLE table_name
    /// - DESCRIBE TABLE namespace.table_name
    /// - DESC TABLE table_name (shorthand)
    /// - DESCRIBE TABLE table_name HISTORY
    pub fn parse(sql: &str) -> DdlResult<Self> {
        Self::parse_with_table_keyword(sql)
    }

    /// Parse DataFusion-style `DESCRIBE namespace.table` / `DESC table` (without `TABLE`).
    pub fn parse_shorthand(sql: &str) -> DdlResult<Self> {
        let tokens = SqlTokens::tokenize(sql)?;
        let describe = tokens.strip_prefix("DESCRIBE");
        let rest = describe
            .or_else(|| tokens.strip_prefix("DESC"))
            .ok_or_else(|| "Expected DESCRIBE or DESC".to_string())?;
        if tokens.match_phrase("TABLE", rest).is_some()
            || (describe.is_some() && tokens.match_phrase("NAMESPACE", rest).is_some())
        {
            return Err("Expected DESCRIBE <table> or DESCRIBE TABLE <table>".to_string());
        }
        Self::parse_table(&tokens, rest)
    }

    fn parse_with_table_keyword(sql: &str) -> DdlResult<Self> {
        let tokens = SqlTokens::tokenize(sql)?;
        let rest = tokens
            .strip_prefix("DESCRIBE TABLE")
            .or_else(|| tokens.strip_prefix("DESC TABLE"))
            .ok_or_else(|| "Expected DESCRIBE TABLE or DESC TABLE".to_string())?;
        Self::parse_table(&tokens, rest)
    }

    /// Parse `<table> [HISTORY]` starting at token `from`.
    fn parse_table(tokens: &SqlTokens<'_>, from: usize) -> DdlResult<Self> {
        let (table_ref, end) = tokens
            .object_name(from)
            .ok_or_else(|| "Expected table name after DESCRIBE".to_string())?;
        let show_history = end < tokens.len();
        if show_history && tokens.match_phrase("HISTORY", end) != Some(tokens.len()) {
            return Err(format!("Unexpected text after table name: {}", tokens.text_from(end)));
        }

        let (namespace, table) = parse_table_reference(&table_ref)?;
        Ok(Self {
            namespace_id: namespace.map(|ns| SchemaId::new(&ns)),
            table_name: TableName::new(&table),
            show_history,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_describe_shorthand() {
        let stmt = DescribeTableStatement::parse_shorthand("DESCRIBE chat.messages").unwrap();
        assert_eq!(stmt.namespace_id.unwrap().as_str(), "chat");
        assert_eq!(stmt.table_name.as_str(), "messages");
        assert!(!stmt.show_history);
    }

    #[test]
    fn test_parse_desc_shorthand() {
        let stmt = DescribeTableStatement::parse_shorthand("desc users").unwrap();
        assert!(stmt.namespace_id.is_none());
        assert_eq!(stmt.table_name.as_str(), "users");
    }

    #[test]
    fn test_parse_describe_shorthand_history() {
        let stmt =
            DescribeTableStatement::parse_shorthand("DESCRIBE chat.messages HISTORY").unwrap();
        assert_eq!(stmt.namespace_id.unwrap().as_str(), "chat");
        assert_eq!(stmt.table_name.as_str(), "messages");
        assert!(stmt.show_history);
    }

    #[test]
    fn test_parse_describe_table() {
        let stmt = DescribeTableStatement::parse("DESCRIBE TABLE users").unwrap();
        assert!(stmt.namespace_id.is_none());
        assert_eq!(stmt.table_name.as_str(), "users");
    }

    #[test]
    fn test_parse_describe_table_qualified() {
        let stmt = DescribeTableStatement::parse("DESCRIBE TABLE app.users").unwrap();
        assert_eq!(stmt.namespace_id.unwrap().as_str(), "app");
        assert_eq!(stmt.table_name.as_str(), "users");
    }

    #[test]
    fn test_parse_desc_table() {
        let stmt = DescribeTableStatement::parse("DESC TABLE users").unwrap();
        assert!(stmt.namespace_id.is_none());
        assert_eq!(stmt.table_name.as_str(), "users");
    }

    #[test]
    fn test_parse_describe_table_lowercase() {
        let stmt = DescribeTableStatement::parse("describe table myapp.messages").unwrap();
        assert_eq!(stmt.namespace_id.unwrap().as_str(), "myapp");
        assert_eq!(stmt.table_name.as_str(), "messages");
    }

    #[test]
    fn test_parse_describe_table_missing_name() {
        let result = DescribeTableStatement::parse("DESCRIBE TABLE");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_qualified_name() {
        let result = DescribeTableStatement::parse("DESCRIBE TABLE a.b.c");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_statement() {
        let result = DescribeTableStatement::parse("DESCRIBE NAMESPACE app");
        assert!(result.is_err());
    }

    #[test]
    fn test_describe_table_history() {
        let stmt = DescribeTableStatement::parse("DESCRIBE TABLE users HISTORY").unwrap();
        assert!(stmt.namespace_id.is_none());
        assert_eq!(stmt.table_name.as_str(), "users");
        assert!(stmt.show_history);
    }

    #[test]
    fn test_desc_table_history() {
        let stmt = DescribeTableStatement::parse("DESC TABLE users HISTORY").unwrap();
        assert!(stmt.namespace_id.is_none());
        assert_eq!(stmt.table_name.as_str(), "users");
        assert!(stmt.show_history);
    }

    #[test]
    fn test_describe_qualified_table_history() {
        let stmt = DescribeTableStatement::parse("DESCRIBE TABLE myapp.messages HISTORY").unwrap();
        assert_eq!(stmt.namespace_id.unwrap().as_str(), "myapp");
        assert_eq!(stmt.table_name.as_str(), "messages");
        assert!(stmt.show_history);
    }

    #[test]
    fn test_describe_table_no_history() {
        let stmt = DescribeTableStatement::parse("DESCRIBE TABLE users").unwrap();
        assert!(!stmt.show_history);
    }
}
