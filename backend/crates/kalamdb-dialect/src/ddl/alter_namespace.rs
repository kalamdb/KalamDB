//! ALTER NAMESPACE statement parser
//!
//! Parses SQL statements like:
//! - ALTER NAMESPACE app SET OPTIONS (key1 = 'value1', key2 = 'value2')
//! - ALTER NAMESPACE app SET DESCRIPTION 'Human readable description'

use std::collections::HashMap;

use kalamdb_commons::models::SchemaId;
use serde_json::Value as JsonValue;

use crate::{
    ddl::{create_type::split_top_level, parsing::parse_sql_string, DdlResult},
    parser::utils::{normalize_sql, sql_tokens::SqlTokens},
};

/// ALTER NAMESPACE statement
#[derive(Debug, Clone, PartialEq)]
pub struct AlterSchemaStatement {
    /// Namespace name to alter
    pub name: SchemaId,

    /// Options to set
    pub options: HashMap<String, JsonValue>,
}

impl AlterSchemaStatement {
    /// Parse an ALTER NAMESPACE statement from SQL
    ///
    /// Supports syntax:
    /// - ALTER NAMESPACE name SET OPTIONS (key1 = 'value1', key2 = 42, key3 = true)
    /// - ALTER NAMESPACE name SET DESCRIPTION 'text'
    pub fn parse(sql: &str) -> DdlResult<Self> {
        let tokens = SqlTokens::tokenize(sql)?;
        let name_at = tokens
            .strip_prefix("ALTER SCHEMA")
            .or_else(|| tokens.strip_prefix("ALTER NAMESPACE"))
            .ok_or_else(|| "Expected ALTER SCHEMA statement".to_string())?;

        let (name_end, options) = if let Some(clause) = tokens.find("SET OPTIONS", name_at) {
            let options = Self::parse_options(&normalize_sql(tokens.text_from(clause.end)))?;
            (clause.start, options)
        } else if let Some(clause) = tokens.find("SET DESCRIPTION", name_at) {
            let description = parse_sql_string(tokens.text_from(clause.end))
                .map_err(|_| "SET DESCRIPTION value must be single-quoted".to_string())?;
            let options =
                HashMap::from([("description".to_string(), JsonValue::String(description))]);
            (clause.start, options)
        } else {
            return Err("Expected SET OPTIONS or SET DESCRIPTION clause".to_string());
        };

        let name = tokens.text(name_at..name_end);
        if name.is_empty() {
            return Err("Namespace name is required".to_string());
        }

        Ok(Self {
            name: SchemaId::new(name),
            options,
        })
    }

    /// Parse options from the (key1 = value1, key2 = value2) format
    fn parse_options(options_str: &str) -> DdlResult<HashMap<String, JsonValue>> {
        let options_str = options_str.trim();

        if !options_str.starts_with('(') || !options_str.ends_with(')') {
            return Err("Options must be enclosed in parentheses".to_string());
        }

        let inner = &options_str[1..options_str.len() - 1].trim();

        if inner.is_empty() {
            return Ok(HashMap::new());
        }

        let mut options = HashMap::new();

        for pair in split_top_level(inner, ',') {
            let mut parts = pair.splitn(2, '=').map(|s| s.trim());
            let key = parts.next();
            let value_str = parts.next();

            if key.is_none() || value_str.is_none() {
                return Err(format!("Invalid option format: {}", pair));
            }

            let key = key.unwrap().to_string();
            let value_str = value_str.unwrap();

            // Parse value as JSON
            let value = if value_str.starts_with('\'') {
                // String value
                JsonValue::String(parse_sql_string(value_str)?)
            } else if value_str == "true" || value_str == "false" {
                // Boolean value
                JsonValue::Bool(value_str == "true")
            } else if let Ok(num) = value_str.parse::<i64>() {
                // Integer value
                JsonValue::Number(num.into())
            } else if let Ok(num) = value_str.parse::<f64>() {
                // Float value
                JsonValue::Number(
                    serde_json::Number::from_f64(num)
                        .ok_or_else(|| "Invalid number".to_string())?,
                )
            } else {
                return Err(format!("Invalid value format: {}", value_str));
            };

            options.insert(key, value);
        }

        Ok(options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_alter_namespace() {
        let stmt = AlterSchemaStatement::parse(
            "ALTER NAMESPACE app SET OPTIONS (max_tables = 100, region = 'us-west')",
        )
        .unwrap();

        assert_eq!(stmt.name.as_str(), "app");
        assert_eq!(stmt.options.len(), 2);
        assert_eq!(stmt.options.get("max_tables"), Some(&JsonValue::Number(100.into())));
        assert_eq!(stmt.options.get("region"), Some(&JsonValue::String("us-west".to_string())));
    }

    #[test]
    fn test_parse_alter_namespace_empty_options() {
        let stmt = AlterSchemaStatement::parse("ALTER NAMESPACE app SET OPTIONS ()").unwrap();

        assert_eq!(stmt.name.as_str(), "app");
        assert!(stmt.options.is_empty());
    }

    #[test]
    fn test_parse_alter_namespace_boolean() {
        let stmt = AlterSchemaStatement::parse("ALTER NAMESPACE app SET OPTIONS (enabled = true)")
            .unwrap();

        assert_eq!(stmt.options.get("enabled"), Some(&JsonValue::Bool(true)));
    }

    #[test]
    fn test_parse_alter_namespace_missing_name() {
        let result = AlterSchemaStatement::parse("ALTER NAMESPACE SET OPTIONS ()");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_alter_namespace_set_description() {
        let stmt =
            AlterSchemaStatement::parse("ALTER NAMESPACE app SET DESCRIPTION 'Chat namespace'")
                .unwrap();

        assert_eq!(stmt.name.as_str(), "app");
        assert_eq!(
            stmt.options.get("description"),
            Some(&JsonValue::String("Chat namespace".to_string()))
        );
    }
}
