//! PostgreSQL `CREATE SCHEMA`.
//!
//! The classifier rejects `CREATE NAMESPACE`. [`crate::ddl::CreateNamespaceStatement`] still
//! parses that text for historical migration files.

use kalamdb_commons::models::SchemaId;

use crate::ddl::{
    parsing::{strip_keyword_ci, take_keyword_ci},
    DdlResult,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSchemaStatement {
    pub name: SchemaId,
    pub if_not_exists: bool,
}

impl CreateSchemaStatement {
    pub fn parse(sql: &str) -> DdlResult<Self> {
        let mut rest = strip_keyword_ci(sql.trim().trim_end_matches(';'), "CREATE SCHEMA")
            .ok_or_else(|| "Expected CREATE SCHEMA statement".to_string())?;
        let if_not_exists = take_keyword_ci(&mut rest, "IF NOT EXISTS");
        let (name, leftover) = crate::ddl::create_type::take_ident(rest)?;
        if !leftover.trim().is_empty() {
            return Err("Unexpected tokens after CREATE SCHEMA name".to_string());
        }
        Ok(Self {
            name: SchemaId::new(name),
            if_not_exists,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_create_schema() {
        let stmt = CreateSchemaStatement::parse("CREATE SCHEMA IF NOT EXISTS chat").unwrap();
        assert_eq!(stmt.name.as_str(), "chat");
        assert!(stmt.if_not_exists);
    }

    #[test]
    fn create_schema_handles_non_ascii_text() {
        // The name straddles the byte length of IF NOT EXISTS.
        let stmt = CreateSchemaStatement::parse("CREATE SCHEMA abcdefghijklé").unwrap();
        assert_eq!(stmt.name.as_str(), "abcdefghijklé");
        assert!(CreateSchemaStatement::parse("CREATE SCHEMA 🎉🎉🎉🎉").is_err());
    }
}
