//! Storage management SQL commands
//!
//! This module provides SQL command parsing for storage management:
//! - CREATE STORAGE: Register a new storage backend
//! - ALTER STORAGE: Modify storage configuration
//! - DROP STORAGE: Remove a storage backend
//! - SHOW STORAGES: List all registered storages

use kalamdb_commons::models::StorageType;
use kalamdb_commons::StorageId;
use serde::{Deserialize, Serialize};

use crate::parser::utils::sql_tokens::SqlTokens;

/// CREATE STORAGE command
///
/// Syntax:
/// ```sql
/// CREATE STORAGE storage_id
///   TYPE 'filesystem' | 's3' | 'gcs' | 'azure'
///   NAME 'storage_name'
///   [DESCRIPTION 'description']
///   BASE_DIRECTORY 'path'
///   [CONFIG '{...json...}']
///   SHARED_TABLES_TEMPLATE 'template'
///   USER_TABLES_TEMPLATE 'template';
/// ```
///
/// Example:
/// ```sql
/// CREATE STORAGE s3_prod
///   TYPE 's3'
///   NAME 'Production S3 Storage'
///   DESCRIPTION 'S3 bucket for production data'
///   BASE_DIRECTORY 's3://my-bucket/kalamdb/'
///   SHARED_TABLES_TEMPLATE '{namespace}/{tableName}/'
///   USER_TABLES_TEMPLATE '{namespace}/{tableName}/{userId}/';
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CreateStorageStatement {
    /// Unique storage identifier
    pub storage_id: StorageId,

    /// Storage type: 'filesystem' or 's3'
    pub storage_type: StorageType,

    /// Human-readable storage name (optional in SQL; defaults to storage_id)
    pub storage_name: String,

    /// Optional description
    pub description: Option<String>,

    /// Base directory or S3 bucket path
    pub base_directory: String,

    /// Template for shared table paths
    pub shared_tables_template: String,

    /// Template for user table paths
    pub user_tables_template: String,

    /// Optional credentials JSON for secure storage backends
    pub credentials: Option<String>,

    /// Optional backend-specific configuration JSON.
    ///
    /// This is stored in `system.storages.config_json` as raw JSON text.
    pub config_json: Option<String>,
}

impl CreateStorageStatement {
    /// Parse CREATE STORAGE from SQL
    ///
    /// sqlparser has no grammar for this statement, so clauses are located on its token stream.
    pub fn parse(sql: &str) -> Result<Self, String> {
        let tokens = SqlTokens::tokenize(sql)?;
        let id_at = tokens
            .strip_prefix("CREATE STORAGE")
            .ok_or_else(|| "SQL must start with CREATE STORAGE".to_string())?;
        let (storage_id, clauses) = tokens
            .word(id_at)
            .ok_or_else(|| "Expected storage identifier after CREATE STORAGE".to_string())?;
        let optional = |keyword: &str| tokens.string_clause(keyword, clauses);
        let required = |keyword: &str| {
            optional(keyword)?.ok_or_else(|| format!("{keyword} keyword not found"))
        };

        // TYPE accepts both 'filesystem' and filesystem
        let type_clause = tokens
            .find("TYPE", clauses)
            .ok_or_else(|| "TYPE keyword not found".to_string())?;
        let storage_type = tokens
            .value(type_clause.end)
            .ok_or_else(|| "Missing value after TYPE".to_string())?;
        match storage_type.as_str() {
            "filesystem" | "s3" | "gcs" | "azure" => {},
            other => {
                return Err(format!(
                    "Invalid storage type '{}'. Must be 'filesystem', 's3', 'gcs', or 'azure'",
                    other
                ));
            },
        }

        // NAME defaults to the storage id
        let storage_name = optional("NAME")?.unwrap_or_else(|| storage_id.to_string());
        let description = optional("DESCRIPTION")?;

        // PATH (filesystem) and BUCKET (S3) are aliases for BASE_DIRECTORY
        let base_directory = match storage_type.as_str() {
            "filesystem" => match optional("PATH")? {
                Some(path) => path,
                None => required("BASE_DIRECTORY")?,
            },
            "s3" => match optional("BUCKET")? {
                Some(bucket) if bucket.starts_with("s3://") => bucket,
                Some(bucket) => format!("s3://{bucket}"),
                None => required("BASE_DIRECTORY")?,
            },
            _ => required("BASE_DIRECTORY")?,
        };

        let shared_tables_template = optional("SHARED_TABLES_TEMPLATE")?.unwrap_or_default();
        let user_tables_template = optional("USER_TABLES_TEMPLATE")?.unwrap_or_default();

        Ok(CreateStorageStatement {
            storage_id: StorageId::try_new(storage_id).map_err(|e| e.to_string())?,
            storage_type: StorageType::from(storage_type.as_str()),
            storage_name,
            description,
            base_directory,
            shared_tables_template,
            user_tables_template,
            credentials: optional("CREDENTIALS")?,
            config_json: optional("CONFIG")?,
        })
    }
}

/// ALTER STORAGE command
///
/// Syntax:
/// ```sql
/// ALTER STORAGE storage_id
///   [SET NAME 'new_name']
///   [SET DESCRIPTION 'new_description']
///   [SET SHARED_TABLES_TEMPLATE 'new_template']
///   [SET USER_TABLES_TEMPLATE 'new_template'];
/// ```
///
/// Example:
/// ```sql
/// ALTER STORAGE local
///   SET NAME 'Local Filesystem'
///   SET DESCRIPTION 'Updated description';
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AlterStorageStatement {
    /// Storage identifier to alter
    pub storage_id: StorageId,

    /// New storage name (if updating)
    pub storage_name: Option<String>,

    /// New description (if updating)
    pub description: Option<String>,

    /// New shared tables template (if updating)
    pub shared_tables_template: Option<String>,

    /// New user tables template (if updating)
    pub user_tables_template: Option<String>,

    /// New backend-specific configuration JSON
    pub config_json: Option<String>,
}

impl AlterStorageStatement {
    /// Parse ALTER STORAGE from SQL
    pub fn parse(sql: &str) -> Result<Self, String> {
        let tokens = SqlTokens::tokenize(sql)?;
        let id_at = tokens
            .strip_prefix("ALTER STORAGE")
            .ok_or_else(|| "SQL must start with ALTER STORAGE".to_string())?;
        let (storage_id, clauses) = tokens
            .word(id_at)
            .ok_or_else(|| "Expected storage identifier after ALTER STORAGE".to_string())?;
        let set_value = |clause: &str| tokens.string_clause(clause, clauses);

        Ok(AlterStorageStatement {
            storage_id: StorageId::try_new(storage_id).map_err(|e| e.to_string())?,
            storage_name: set_value("SET NAME")?,
            description: set_value("SET DESCRIPTION")?,
            shared_tables_template: set_value("SET SHARED_TABLES_TEMPLATE")?,
            user_tables_template: set_value("SET USER_TABLES_TEMPLATE")?,
            config_json: set_value("SET CONFIG")?,
        })
    }
}

/// DROP STORAGE command
///
/// Syntax:
/// ```sql
/// DROP STORAGE [IF EXISTS] storage_id;
/// ```
///
/// Example:
/// ```sql
/// DROP STORAGE old_storage;
/// DROP STORAGE IF EXISTS old_storage;
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DropStorageStatement {
    /// Storage identifier to drop
    pub storage_id: StorageId,

    /// If true, do not error when the storage does not exist
    pub if_exists: bool,
}

impl DropStorageStatement {
    /// Parse DROP STORAGE from SQL
    pub fn parse(sql: &str) -> Result<Self, String> {
        let tokens = SqlTokens::tokenize(sql)?;
        let after_prefix = tokens
            .strip_prefix("DROP STORAGE")
            .ok_or_else(|| "SQL must start with DROP STORAGE".to_string())?;

        let (if_exists, id_at) =
            if let Some(after_if) = tokens.match_phrase("IF EXISTS", after_prefix) {
                (true, after_if)
            } else if tokens.match_phrase("IF", after_prefix).is_some() {
                return Err("Expected EXISTS after IF in DROP STORAGE".to_string());
            } else {
                (false, after_prefix)
            };

        let (storage_id, end) = tokens
            .word(id_at)
            .ok_or_else(|| "Expected storage identifier after DROP STORAGE".to_string())?;
        if end != tokens.len() {
            return Err(format!("Unexpected tokens after DROP STORAGE: {}", tokens.text_from(end)));
        }

        Ok(DropStorageStatement {
            storage_id: StorageId::try_new(storage_id).map_err(|e| e.to_string())?,
            if_exists,
        })
    }
}

/// SHOW STORAGES command
///
/// Syntax:
/// ```sql
/// SHOW STORAGES;
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ShowStoragesStatement;

impl ShowStoragesStatement {
    /// Parse SHOW STORAGES from SQL
    pub fn parse(sql: &str) -> Result<Self, String> {
        let tokens = SqlTokens::tokenize(sql)?;
        let after_prefix = tokens
            .strip_prefix("SHOW STORAGES")
            .ok_or_else(|| "SQL must be 'SHOW STORAGES'".to_string())?;
        if after_prefix != tokens.len() {
            return Err("SQL must be 'SHOW STORAGES'".to_string());
        }

        Ok(ShowStoragesStatement)
    }
}

/// STORAGE CHECK command
///
/// Syntax:
/// ```sql
/// STORAGE CHECK storage_id;            -- Basic connectivity check
/// STORAGE CHECK storage_id EXTENDED;   -- Extended check with size info
/// ```
///
/// Example:
/// ```sql
/// STORAGE CHECK local;
/// STORAGE CHECK s3_prod EXTENDED;
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckStorageStatement {
    /// Storage identifier to check
    pub storage_id: StorageId,

    /// If true, perform extended check with size information
    pub extended: bool,
}

impl CheckStorageStatement {
    /// Parse STORAGE CHECK from SQL
    pub fn parse(sql: &str) -> Result<Self, String> {
        let tokens = SqlTokens::tokenize(sql)?;
        let id_at = tokens
            .strip_prefix("STORAGE CHECK")
            .ok_or_else(|| "SQL must start with STORAGE CHECK".to_string())?;

        let (storage_id, after_id) = tokens
            .word(id_at)
            .ok_or_else(|| "Expected storage identifier after STORAGE CHECK".to_string())?;

        let extended = if after_id == tokens.len() {
            false
        } else if let Some(after_ext) = tokens.match_phrase("EXTENDED", after_id) {
            if after_ext != tokens.len() {
                return Err(format!(
                    "Unexpected tokens after STORAGE CHECK: {}",
                    tokens.text_from(after_ext)
                ));
            }
            true
        } else {
            return Err(format!(
                "Unexpected tokens after STORAGE CHECK: {}",
                tokens.text_from(after_id)
            ));
        };

        Ok(CheckStorageStatement {
            storage_id: StorageId::try_new(storage_id).map_err(|e| e.to_string())?,
            extended,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_storage_filesystem() {
        let sql = r#"
            CREATE STORAGE local
                TYPE 'filesystem'
                NAME 'Local Storage'
                DESCRIPTION 'Local filesystem storage'
                BASE_DIRECTORY '/data/storage'
                SHARED_TABLES_TEMPLATE '{namespace}/{tableName}/'
                USER_TABLES_TEMPLATE '{namespace}/{tableName}/{userId}/'
        "#;

        let stmt = CreateStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id, StorageId::local());
        assert_eq!(stmt.storage_type, StorageType::Filesystem);
        assert_eq!(stmt.storage_name, "Local Storage");
        assert_eq!(stmt.description, Some("Local filesystem storage".to_string()));
        assert_eq!(stmt.base_directory, "/data/storage");
        assert_eq!(stmt.shared_tables_template, "{namespace}/{tableName}/");
        assert_eq!(stmt.user_tables_template, "{namespace}/{tableName}/{userId}/");
        assert_eq!(stmt.credentials, None);
    }

    #[test]
    fn test_create_storage_without_name_defaults_to_id() {
        let sql = r#"
            CREATE STORAGE minimal
                TYPE 'filesystem'
                BASE_DIRECTORY '/data/minimal'
        "#;

        let stmt = CreateStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id, StorageId::new("minimal"));
        // When NAME omitted, storage_name should default to storage_id
        assert_eq!(stmt.storage_name, "minimal");
        assert_eq!(stmt.base_directory, "/data/minimal");
    }

    #[test]
    fn test_create_storage_s3() {
        let sql = r#"
            CREATE STORAGE s3_prod
                TYPE 's3'
                NAME 'S3 Production'
                BASE_DIRECTORY 's3://my-bucket/'
                SHARED_TABLES_TEMPLATE '{namespace}/{tableName}/'
                USER_TABLES_TEMPLATE '{namespace}/{tableName}/{userId}/'
                CREDENTIALS '{"access_key":"ABC","secret_key":"XYZ"}'
        "#;

        let stmt = CreateStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id, StorageId::new("s3_prod"));
        assert_eq!(stmt.storage_type, StorageType::S3);
        assert_eq!(stmt.base_directory, "s3://my-bucket/");
        assert_eq!(stmt.description, None);
        assert_eq!(
            stmt.credentials,
            Some("{\"access_key\":\"ABC\",\"secret_key\":\"XYZ\"}".to_string())
        );
    }

    #[test]
    fn test_create_storage_invalid_type() {
        let sql = r#"
            CREATE STORAGE bad
                TYPE 'invalid'
                NAME 'Bad Storage'
                BASE_DIRECTORY '/data'
                SHARED_TABLES_TEMPLATE '{namespace}/'
                USER_TABLES_TEMPLATE '{namespace}/{userId}/'
        "#;

        let result = CreateStorageStatement::parse(sql);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Invalid storage type"));
    }

    #[test]
    fn test_alter_storage_all_fields() {
        let sql = r#"
            ALTER STORAGE local
                SET NAME 'Updated Local'
                SET DESCRIPTION 'Updated description'
                SET SHARED_TABLES_TEMPLATE '{namespace}/shared/{tableName}/'
                SET USER_TABLES_TEMPLATE '{namespace}/users/{userId}/{tableName}/'
        "#;

        let stmt = AlterStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id.as_str(), "local");
        assert_eq!(stmt.storage_name, Some("Updated Local".to_string()));
        assert_eq!(stmt.description, Some("Updated description".to_string()));
        assert_eq!(
            stmt.shared_tables_template,
            Some("{namespace}/shared/{tableName}/".to_string())
        );
        assert_eq!(
            stmt.user_tables_template,
            Some("{namespace}/users/{userId}/{tableName}/".to_string())
        );
    }

    #[test]
    fn test_alter_storage_partial() {
        let sql = "ALTER STORAGE local SET NAME 'New Name'";

        let stmt = AlterStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id.as_str(), "local");
        assert_eq!(stmt.storage_name, Some("New Name".to_string()));
        assert_eq!(stmt.description, None);
    }

    #[test]
    fn test_drop_storage() {
        let sql = "DROP STORAGE old_storage;";

        let stmt = DropStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id.as_str(), "old_storage");
        assert!(!stmt.if_exists);
    }

    #[test]
    fn test_drop_storage_if_exists() {
        let sql = "DROP STORAGE IF EXISTS old_storage";

        let stmt = DropStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id.as_str(), "old_storage");
        assert!(stmt.if_exists);
    }

    #[test]
    fn test_show_storages() {
        let sql = "SHOW STORAGES;";
        let stmt = ShowStoragesStatement::parse(sql).unwrap();
        assert!(matches!(stmt, ShowStoragesStatement));
    }

    #[test]
    fn test_show_storages_no_semicolon() {
        let sql = "SHOW STORAGES";
        let stmt = ShowStoragesStatement::parse(sql).unwrap();
        assert!(matches!(stmt, ShowStoragesStatement));
    }

    #[test]
    fn test_storage_check_basic() {
        let sql = "STORAGE CHECK local";
        let stmt = CheckStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id.as_str(), "local");
        assert!(!stmt.extended);
    }

    #[test]
    fn test_storage_check_extended() {
        let sql = "STORAGE CHECK my_s3_storage EXTENDED;";
        let stmt = CheckStorageStatement::parse(sql).unwrap();
        assert_eq!(stmt.storage_id.as_str(), "my_s3_storage");
        assert!(stmt.extended);
    }

    #[test]
    fn create_storage_preserves_quoted_values() {
        for text in [
            "مخزن  الإنتاج",
            "אחסון ראשי",
            "生产存储",
            "🚀 fast  👩‍💻",
            "İstanbul ŉ ß ſ",
            "é NAME x PATH '/etc' CONFIG '{}' -- /* TYPE s3 */ ;",
        ] {
            let sql = format!(
                "create storage foo type filesystem description '{}' path '/tmp' config \
                 '{{\"k\":  \"a\\\"b\"}}'",
                text.replace('\'', "''")
            );
            let stmt = CreateStorageStatement::parse(&sql).unwrap();
            assert_eq!(stmt.storage_name, "foo");
            assert_eq!(stmt.description.as_deref(), Some(text));
            assert_eq!(stmt.base_directory, "/tmp");
            assert_eq!(stmt.config_json.as_deref(), Some(r#"{"k":  "a\"b"}"#));
        }
    }

    #[test]
    fn create_storage_ignores_clauses_in_comments() {
        let stmt = CreateStorageStatement::parse(
            "CREATE STORAGE foo -- NAME 'wrong'\n TYPE filesystem /* PATH '/wrong' */ PATH '/tmp'",
        )
        .unwrap();
        assert_eq!(stmt.storage_name, "foo");
        assert_eq!(stmt.base_directory, "/tmp");
    }

    #[test]
    fn create_storage_id_may_match_a_clause_keyword() {
        let stmt = CreateStorageStatement::parse("CREATE STORAGE name TYPE filesystem PATH '/tmp'")
            .unwrap();
        assert_eq!(stmt.storage_id.as_str(), "name");
        assert_eq!(stmt.storage_name, "name");
    }

    #[test]
    fn alter_storage_preserves_quoted_values() {
        let stmt = AlterStorageStatement::parse(
            "ALTER STORAGE local\n  SET DESCRIPTION 'ŉ it''s  SET NAME ''x'' 你好'\n  \
             SET CONFIG '{\"a\":  1}'",
        )
        .unwrap();
        assert_eq!(stmt.storage_name, None);
        assert_eq!(stmt.description.as_deref(), Some("ŉ it's  SET NAME 'x' 你好"));
        assert_eq!(stmt.config_json.as_deref(), Some("{\"a\":  1}"));
    }

    #[test]
    fn malformed_storage_commands_return_errors() {
        for sql in [
            "",
            "CREATE STORAGE",
            "CREATE STORAGE é",
            "CREATE STORAGE foo TYPE",
            "CREATE STORAGE foo TYPE filesystem PATH",
            "CREATE STORAGE foo TYPE filesystem PATH '/tmp' NAME",
            "CREATE STORAGE foo TYPE filesystem PATH '/tmp' NAME é",
            "CREATE STORAGE foo TYPE filesystem PATH '/tmp' DESCRIPTION 'é",
            "CREATE STORAGE foo TYPE filesystem PATH '/tmp' /* é",
        ] {
            assert!(CreateStorageStatement::parse(sql).is_err(), "{sql}");
        }
        for sql in [
            "ALTER STORAGE",
            "ALTER STORAGE local SET NAME",
            "ALTER STORAGE local SET NAME 'é",
            "ALTER ſTORAGE local SET NAME 'x'",
        ] {
            assert!(AlterStorageStatement::parse(sql).is_err(), "{sql}");
        }
    }
}
