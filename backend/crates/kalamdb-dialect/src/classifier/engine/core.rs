use kalamdb_commons::{models::SchemaId, Role};
use kalamdb_session::is_admin_role;

use crate::{
    classifier::types::{SqlStatement, SqlStatementKind, StatementClassificationError},
    ddl::{topic_commands::alter_topic_has_clause, *},
    parser::{utils::tokens_to_words, KalamParser},
};

fn is_topic_trigger(words: &[&str]) -> bool {
    words.windows(2).any(|window| window == ["ON", "TOPIC"])
}

#[inline]
fn leading_ascii_keyword(sql: &str) -> Option<&str> {
    let trimmed = crate::ddl::parsing::skip_ws_and_comments(sql);
    let bytes = trimmed.as_bytes();
    let mut end = 0;
    while end < bytes.len()
        && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_' || bytes[end] == b'$')
    {
        end += 1;
    }
    if end == 0 {
        return None;
    }
    if bytes.get(end) == Some(&b'.') {
        return None;
    }
    Some(&trimmed[..end])
}

impl SqlStatement {
    /// Wrap a parsed statement into SqlStatement with sql_text
    fn wrap<F, E>(sql: &str, parser: F) -> Result<Self, StatementClassificationError>
    where
        F: FnOnce() -> Result<SqlStatementKind, E>,
        E: std::fmt::Display,
    {
        parser().map(|kind| Self::new(sql.to_string(), kind)).map_err(|err| {
            StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: err.to_string(),
            }
        })
    }

    /// Classify and parse SQL statement in one pass with authorization check
    ///
    /// This method combines classification, authorization, and parsing:
    /// - Hot path: SELECT/INSERT/DELETE check authorization then return immediately
    /// - DDL: Check authorization first, then parse and embed AST in enum variant
    /// - Authorization failures: Return Err immediately (fail-fast)
    /// - Parse errors: Return StatementClassificationError::InvalidSql
    ///
    /// Performance: 99% of queries (SELECT/INSERT/DELETE) bypass DDL parsing entirely.
    ///
    /// # Arguments
    /// * `sql` - The SQL statement to classify and parse
    /// * `default_namespace` - Default namespace for unqualified table names
    /// * `role` - The user's role for authorization checking
    ///
    /// # Returns
    /// * `Ok(SqlStatement)` if authorized and parsed successfully
    /// * `Err(String)` if authorization failed
    pub fn classify_and_parse(
        sql: &str,
        default_namespace: &SchemaId,
        role: Role,
    ) -> Result<Self, StatementClassificationError> {
        // Hot path: Check SELECT/WITH/INSERT/UPDATE/DELETE first (99% of queries)
        // before tokenizing the entire SQL string or allocating word vectors.
        if let Some(first_word) = leading_ascii_keyword(sql) {
            if first_word.eq_ignore_ascii_case("SELECT") || first_word.eq_ignore_ascii_case("WITH")
            {
                return Ok(Self::new(sql.to_string(), SqlStatementKind::Select));
            }
            if first_word.eq_ignore_ascii_case("INSERT") {
                return Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::Insert(crate::ddl::InsertStatement),
                ));
            }
            if first_word.eq_ignore_ascii_case("DELETE") {
                return Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::Delete(crate::ddl::DeleteStatement),
                ));
            }
            if first_word.eq_ignore_ascii_case("UPDATE") {
                return Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::Update(crate::ddl::UpdateStatement),
                ));
            }
        }

        let tokens = KalamParser::tokenize(sql).unwrap_or_default();

        // Build words list from tokens for pattern matching
        let mut words: Vec<String> = if !tokens.is_empty() {
            tokens_to_words(&tokens)
        } else {
            Vec::new()
        };

        if words.is_empty() {
            let mut sql_upper = crate::ddl::parsing::skip_ws_and_comments(sql).to_string();
            sql_upper.make_ascii_uppercase();
            words = sql_upper.split_whitespace().map(|s| s.to_string()).collect();
        }

        let first_keyword_upper = words.first().cloned().unwrap_or_default();
        let word_refs: Vec<&str> = words.iter().map(|s| s.as_str()).collect();

        if word_refs.is_empty() {
            return Ok(Self::new(sql.to_string(), SqlStatementKind::Unknown));
        }

        // Admin users (DBA, System) can do anything - skip authorization checks
        let is_admin = is_admin_role(role);
        let can_manage_policy = is_admin || role == Role::Service;
        if matches!(word_refs.as_slice(), ["CREATE" | "ALTER" | "DROP", "SCHEDULE", ..])
            && !is_admin
        {
            return Err(StatementClassificationError::Unauthorized(
                "Admin privileges required for schedules".into(),
            ));
        }

        // Hot path: Check SELECT/INSERT/DELETE first (99% of queries)
        // DML statements - create typed markers for handler pattern
        // CTEs (WITH clause) are treated as SELECT queries
        match first_keyword_upper.as_str() {
            "SELECT" | "WITH" => {
                return Ok(Self::new(sql.to_string(), SqlStatementKind::Select));
            },
            "INSERT" => {
                return Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::Insert(crate::ddl::InsertStatement),
                ));
            },
            "DELETE" => {
                return Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::Delete(crate::ddl::DeleteStatement),
                ));
            },
            "UPDATE" => {
                return Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::Update(crate::ddl::UpdateStatement),
                ));
            },
            _ => {},
        }

        // Check multi-word prefixes and parse DDL statements
        match word_refs.as_slice() {
            ["CREATE", "POLICY", ..] => {
                if !can_manage_policy {
                    return Err(StatementClassificationError::Unauthorized(
                        "System, DBA, or Service role required for policy operations".to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    CreatePolicyStatement::parse(sql, default_namespace)
                        .map(SqlStatementKind::CreatePolicy)
                })
            },
            ["ALTER", "POLICY", ..] => {
                if !can_manage_policy {
                    return Err(StatementClassificationError::Unauthorized(
                        "System, DBA, or Service role required for policy operations".to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    AlterPolicyStatement::parse(sql, default_namespace)
                        .map(SqlStatementKind::AlterPolicy)
                })
            },
            ["DROP", "POLICY", ..] => {
                if !can_manage_policy {
                    return Err(StatementClassificationError::Unauthorized(
                        "System, DBA, or Service role required for policy operations".to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    DropPolicyStatement::parse(sql, default_namespace)
                        .map(SqlStatementKind::DropPolicy)
                })
            },
            ["CREATE", "NAMESPACE", ..] => Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: "CREATE NAMESPACE is not valid PostgreSQL; use CREATE SCHEMA".to_string(),
            }),
            ["CREATE", "SCHEMA", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for schema operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    CreateSchemaStatement::parse(sql).map(SqlStatementKind::CreateSchema)
                })
            },
            ["CREATE", "TYPE", ..] | ["CREATE", "OR", "REPLACE", "TYPE", ..] => {
                Self::wrap(sql, || {
                    CreateTypeStatement::parse(sql, default_namespace)
                        .map(SqlStatementKind::CreateType)
                })
            },
            ["ALTER", "TYPE", ..] => Self::wrap(sql, || {
                AlterTypeStatement::parse(sql, default_namespace).map(SqlStatementKind::AlterType)
            }),
            ["DROP", "TYPE", ..] => Self::wrap(sql, || {
                DropTypeStatement::parse(sql, default_namespace).map(SqlStatementKind::DropType)
            }),
            ["CREATE", "DOMAIN", ..] | ["CREATE", "OR", "REPLACE", "DOMAIN", ..] => {
                Self::wrap(sql, || {
                    CreateDomainStatement::parse(sql, default_namespace)
                        .map(SqlStatementKind::CreateDomain)
                })
            },
            ["ALTER", "DOMAIN", ..] => Self::wrap(sql, || {
                AlterDomainStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::AlterDomain)
            }),
            ["DROP", "DOMAIN", ..] => Self::wrap(sql, || {
                DropDomainStatement::parse(sql, default_namespace).map(SqlStatementKind::DropDomain)
            }),
            ["CREATE", "PROCEDURE", ..]
            | ["CREATE", "OR", "REPLACE", "PROCEDURE", ..]
            | ["CREATE", "FUNCTION", ..]
            | ["CREATE", "OR", "REPLACE", "FUNCTION", ..] => Self::wrap(sql, || {
                CreateProcedureStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::CreateProcedure)
            }),
            ["ALTER", "PROCEDURE", ..] | ["ALTER", "FUNCTION", ..] => Self::wrap(sql, || {
                AlterRoutineStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::AlterRoutine)
            }),
            ["DROP", "PROCEDURE", ..] | ["DROP", "FUNCTION", ..] => Self::wrap(sql, || {
                DropProcedureStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::DropProcedure)
            }),
            ["COMMENT", "ON", ..] => Self::wrap(sql, || {
                CommentOnStatement::parse(sql, default_namespace).map(SqlStatementKind::CommentOn)
            }),
            ["GRANT", "EXECUTE", ..] => Self::wrap(sql, || {
                GrantExecuteStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::GrantExecute)
            }),
            ["REVOKE", "EXECUTE", ..] => Self::wrap(sql, || {
                RevokeExecuteStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::RevokeExecute)
            }),
            ["CALL", ..] => Self::wrap(sql, || {
                CallStatement::parse(sql, default_namespace).map(SqlStatementKind::Call)
            }),
            ["CREATE", "TRIGGER", ..] if is_topic_trigger(&word_refs) => Self::wrap(sql, || {
                CreateTriggerStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::CreateTrigger)
            }),
            ["DROP", "TRIGGER", ..] => Self::wrap(sql, || {
                DropTriggerStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::DropTrigger)
            }),
            ["ALTER", "TRIGGER", ..] => Self::wrap(sql, || {
                AlterTriggerStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::AlterTrigger)
            }),
            ["CREATE", "SCHEDULE", ..] => Self::wrap(sql, || {
                CreateScheduleStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::CreateSchedule)
            }),
            ["DROP", "SCHEDULE", ..] => Self::wrap(sql, || {
                DropScheduleStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::DropSchedule)
            }),
            ["ALTER", "SCHEDULE", ..] => Self::wrap(sql, || {
                AlterScheduleStatement::parse(sql, default_namespace)
                    .map(SqlStatementKind::AlterSchedule)
            }),
            ["ALTER", "SCHEMA", ..] | ["ALTER", "NAMESPACE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for namespace operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    AlterSchemaStatement::parse(sql).map(SqlStatementKind::AlterSchema)
                })
            },
            ["DROP", "SCHEMA", ..] | ["DROP", "NAMESPACE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for namespace operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    DropSchemaStatement::parse(sql).map(SqlStatementKind::DropSchema)
                })
            },
            ["SHOW", "SCHEMAS", ..] | ["SHOW", "NAMESPACES", ..] => {
                // Read-only, allowed for all users
                Self::wrap(sql, || {
                    ShowSchemasStatement::parse(sql).map(SqlStatementKind::ShowSchemas)
                })
            },

            // SET SCHEMA / USE <name> - switch default schema
            ["SET", "SCHEMA", ..] | ["USE", "NAMESPACE", ..] | ["SET", "NAMESPACE", ..] => {
                // Allowed for all users (actual table access is checked per-query)
                Self::wrap(sql, || UseSchemaStatement::parse(sql).map(SqlStatementKind::UseSchema))
            },
            ["USE", ..] => {
                // USE <name> shorthand (SET SCHEMA is handled above)
                Self::wrap(sql, || UseSchemaStatement::parse(sql).map(SqlStatementKind::UseSchema))
            },

            // Storage operations - require admin
            ["CREATE", "STORAGE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for storage operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    CreateStorageStatement::parse(sql).map(SqlStatementKind::CreateStorage)
                })
            },
            ["ALTER", "STORAGE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for storage operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    AlterStorageStatement::parse(sql).map(SqlStatementKind::AlterStorage)
                })
            },
            ["DROP", "STORAGE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for storage operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    DropStorageStatement::parse(sql).map(SqlStatementKind::DropStorage)
                })
            },
            ["SHOW", "STORAGES", ..] => {
                // Read-only, allowed for all users
                Self::wrap(sql, || {
                    ShowStoragesStatement::parse(sql).map(SqlStatementKind::ShowStorages)
                })
            },

            // View operations - DataFusion compatibility (authorization handled in handler)
            ["DROP", "VIEW", ..] => Self::wrap(sql, || {
                DropViewStatement::parse(sql, default_namespace).map(SqlStatementKind::DropView)
            }),
            _ if is_create_view(&word_refs) => {
                match CreateViewStatement::parse(sql, default_namespace) {
                    Ok(stmt) => Ok(Self::new(sql.to_string(), SqlStatementKind::CreateView(stmt))),
                    Err(e) => {
                        log::error!(
                            target: "sql::parse",
                            "❌ CREATE VIEW parsing failed | sql='{}' | error='{}'",
                            sql,
                            e
                        );
                        Err(StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: format!("Invalid CREATE VIEW statement: {}", e),
                        })
                    },
                }
            },

            ["CREATE", "USER", "TABLE", ..] => Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: "CREATE USER TABLE is not valid PostgreSQL; use CREATE TABLE ... WITH \
                          (TYPE = 'USER')"
                    .to_string(),
            }),

            // Table operations - authorization deferred to table ownership checks
            ["CREATE", "SHARED", "TABLE", ..]
            | ["CREATE", "STREAM", "TABLE", ..]
            | ["CREATE", "TABLE", ..] => {
                // Parse CREATE TABLE statement with detailed error logging
                match CreateTableStatement::parse(sql, default_namespace) {
                    Ok(stmt) => Ok(Self::new(sql.to_string(), SqlStatementKind::CreateTable(stmt))),
                    Err(e) => {
                        log::error!(
                            target: "sql::parse",
                            "❌ CREATE TABLE parsing failed | sql='{}' | error='{}'",
                            sql,
                            e
                        );
                        // Return the error to the user instead of Unknown
                        Err(StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: format!("Invalid CREATE TABLE statement: {}", e),
                        })
                    },
                }
            },
            ["CREATE", "INDEX", ..] | ["CREATE", "UNIQUE", "INDEX", ..] => Self::wrap(sql, || {
                parse_create_index_on(sql, default_namespace).map(SqlStatementKind::AlterTable)
            }),
            ["DROP", "INDEX", ..] => Self::wrap(sql, || {
                parse_drop_index(sql, default_namespace).map(SqlStatementKind::AlterTable)
            }),
            ["ALTER", "INDEX", ..] => Self::wrap(sql, || {
                parse_alter_index(sql, default_namespace).map(SqlStatementKind::AlterTable)
            }),
            ["ALTER", "TABLE", ..]
            | ["ALTER", "USER", "TABLE", ..]
            | ["ALTER", "SHARED", "TABLE", ..]
            | ["ALTER", "STREAM", "TABLE", ..] => Self::wrap(sql, || {
                AlterTableStatement::parse(sql, default_namespace).map(SqlStatementKind::AlterTable)
            }),
            ["DROP", "USER", "TABLE", ..]
            | ["DROP", "SHARED", "TABLE", ..]
            | ["DROP", "STREAM", "TABLE", ..]
            | ["DROP", "TABLE", ..] => Self::wrap(sql, || {
                DropTableStatement::parse(sql, default_namespace).map(SqlStatementKind::DropTable)
            }),
            ["SHOW", "TABLES", ..] => {
                // Read-only, allowed for all users
                Self::wrap(sql, || {
                    ShowTablesStatement::parse(sql).map(SqlStatementKind::ShowTables)
                })
            },
            ["DESCRIBE", "TABLE", ..] | ["DESC", "TABLE", ..] => {
                // Read-only, allowed for all users
                Self::wrap(sql, || {
                    DescribeTableStatement::parse(sql).map(SqlStatementKind::DescribeTable)
                })
            },
            ["SHOW", "STATS", ..] => {
                // Read-only, allowed for all users
                Self::wrap(sql, || {
                    ShowTableStatsStatement::parse(sql).map(SqlStatementKind::ShowStats)
                })
            },

            // Storage maintenance operations - authorization deferred to table ownership checks
            ["STORAGE", "FLUSH", "ALL", ..] => Self::wrap(sql, || {
                FlushAllTablesStatement::parse_with_default(sql, default_namespace)
                    .map(SqlStatementKind::FlushAllTables)
            }),
            ["STORAGE", "FLUSH", "TABLE", ..] => Self::wrap(sql, || {
                FlushTableStatement::parse(sql).map(SqlStatementKind::FlushTable)
            }),
            ["STORAGE", "COMPACT", "ALL", ..] => Self::wrap(sql, || {
                CompactAllTablesStatement::parse_with_default(sql, default_namespace)
                    .map(SqlStatementKind::CompactAllTables)
            }),
            ["STORAGE", "COMPACT", "TABLE", ..] => Self::wrap(sql, || {
                CompactTableStatement::parse(sql).map(SqlStatementKind::CompactTable)
            }),
            ["STORAGE", "CHECK", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for storage operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    CheckStorageStatement::parse(sql).map(SqlStatementKind::CheckStorage)
                })
            },
            ["SHOW", "MANIFEST"] | ["SHOW", "MANIFEST", "CACHE", ..] => Self::wrap(sql, || {
                ShowManifestStatement::parse(sql).map(SqlStatementKind::ShowManifest)
            }),
            // Show user export status / download link
            ["SHOW", "EXPORT", ..] => Self::wrap(sql, || {
                crate::ddl::export_commands::ShowExportStatement::parse(sql)
                    .map(SqlStatementKind::ShowExport)
            }),

            // Job management - require admin
            ["KILL", "JOB", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for job management"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || parse_job_command(sql).map(SqlStatementKind::KillJob))
            },
            ["KILL", "LIVE", "QUERY", ..] => {
                // Users can kill their own live queries
                Self::wrap(sql, || {
                    KillLiveQueryStatement::parse(sql).map(SqlStatementKind::KillLiveQuery)
                })
            },

            // Cluster operations - require admin
            ["CLUSTER", "SNAPSHOT", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterSnapshot))
            },
            ["CLUSTER", "PURGE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }

                let tokens_no_ws: Vec<&sqlparser::tokenizer::Token> = tokens
                    .iter()
                    .filter(|tok| !matches!(tok, sqlparser::tokenizer::Token::Whitespace(_)))
                    .collect();

                let parse_u64 = |token: &sqlparser::tokenizer::Token| -> Option<u64> {
                    match token {
                        sqlparser::tokenizer::Token::Number(value, _) => value.parse::<u64>().ok(),
                        sqlparser::tokenizer::Token::Word(word) => word.value.parse::<u64>().ok(),
                        _ => None,
                    }
                };

                let is_upto = |token: &sqlparser::tokenizer::Token| match token {
                    sqlparser::tokenizer::Token::Word(word) => {
                        word.value.eq_ignore_ascii_case("upto")
                    },
                    _ => false,
                };

                let upto = tokens_no_ws
                    .iter()
                    .enumerate()
                    .find_map(|(idx, _)| {
                        if idx + 3 < tokens_no_ws.len()
                            && matches!(tokens_no_ws[idx], sqlparser::tokenizer::Token::Minus)
                            && matches!(tokens_no_ws[idx + 1], sqlparser::tokenizer::Token::Minus)
                            && is_upto(tokens_no_ws[idx + 2])
                        {
                            parse_u64(tokens_no_ws[idx + 3])
                        } else {
                            None
                        }
                    })
                    .or_else(|| tokens_no_ws.iter().find_map(|t| parse_u64(t)));

                let Some(upto) = upto else {
                    return Err(StatementClassificationError::InvalidSql {
                        sql: sql.to_string(),
                        message: "CLUSTER PURGE requires --upto <index> or a numeric index"
                            .to_string(),
                    });
                };

                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterPurge(upto)))
            },
            ["CLUSTER", "TRIGGER", "ELECTION", ..] | ["CLUSTER", "TRIGGER-ELECTION", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterTriggerElection))
            },
            ["CLUSTER", "TRANSFER", "LEADER", node_id, ..]
            | ["CLUSTER", "TRANSFER-LEADER", node_id, ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }
                let node_id = node_id.parse::<u64>().map_err(|_| {
                    StatementClassificationError::InvalidSql {
                        sql: sql.to_string(),
                        message: "CLUSTER TRANSFER-LEADER requires a numeric node id".to_string(),
                    }
                })?;
                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterTransferLeader(node_id)))
            },
            ["CLUSTER", "JOIN", node_id, ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }

                let node_id = node_id.parse::<u64>().map_err(|_| {
                    StatementClassificationError::InvalidSql {
                        sql: sql.to_string(),
                        message: "CLUSTER JOIN requires a numeric node id".to_string(),
                    }
                })?;
                let original_parts: Vec<&str> = sql.split_whitespace().collect();
                let upper_parts: Vec<String> =
                    original_parts.iter().map(|part| part.to_ascii_uppercase()).collect();
                let (rpc_addr, api_addr) = if upper_parts.get(3).map(String::as_str) == Some("RPC")
                {
                    let rpc_addr = original_parts.get(4).ok_or_else(|| {
                        StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: "CLUSTER JOIN requires RPC address".to_string(),
                        }
                    })?;
                    if upper_parts.get(5).map(String::as_str) != Some("API") {
                        return Err(StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: "CLUSTER JOIN requires API address".to_string(),
                        });
                    }
                    let api_addr = original_parts.get(6).ok_or_else(|| {
                        StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: "CLUSTER JOIN requires API address".to_string(),
                        }
                    })?;
                    ((*rpc_addr).to_string(), (*api_addr).to_string())
                } else {
                    let rpc_addr = original_parts.get(3).ok_or_else(|| {
                        StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: "CLUSTER JOIN requires RPC address".to_string(),
                        }
                    })?;
                    let api_addr = original_parts.get(4).ok_or_else(|| {
                        StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: "CLUSTER JOIN requires API address".to_string(),
                        }
                    })?;
                    ((*rpc_addr).to_string(), (*api_addr).to_string())
                };

                Ok(Self::new(
                    sql.to_string(),
                    SqlStatementKind::ClusterJoin {
                        node_id,
                        rpc_addr,
                        api_addr,
                    },
                ))
            },
            ["CLUSTER", "REBALANCE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterRebalance))
            },
            ["CLUSTER", "STEPDOWN", ..] | ["CLUSTER", "STEP-DOWN", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterStepdown))
            },
            ["CLUSTER", "CLEAR", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for cluster operations"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::ClusterClear))
            },
            ["CLUSTER", "LIST", ..] | ["CLUSTER", "STATUS", ..] | ["CLUSTER", "LS", ..] => {
                Err(StatementClassificationError::InvalidSql {
                    sql: sql.to_string(),
                    message: "CLUSTER LIST is a CLI-only command. Use \\cluster list in kalam, or \
                              query system.cluster and system.cluster_groups directly."
                        .to_string(),
                })
            },
            ["CLUSTER", "LEAVE", ..] => Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: "CLUSTER LEAVE is not supported yet".to_string(),
            }),

            // Transaction control
            ["BEGIN", ..] | ["START", "TRANSACTION", ..] => {
                Self::validate_isolation_level_clause(sql)?;
                Ok(Self::new(sql.to_string(), SqlStatementKind::BeginTransaction))
            },
            ["COMMIT", ..] => Ok(Self::new(sql.to_string(), SqlStatementKind::CommitTransaction)),
            ["SAVEPOINT", ..] => {
                let name = Self::parse_savepoint_name(sql, "SAVEPOINT")?;
                Ok(Self::new(sql.to_string(), SqlStatementKind::Savepoint(name)))
            },
            ["RELEASE", ..] => {
                let name = Self::parse_savepoint_name(sql, "RELEASE")?;
                Ok(Self::new(sql.to_string(), SqlStatementKind::ReleaseSavepoint(name)))
            },
            ["ROLLBACK", ..] => {
                if word_refs.contains(&"TO") {
                    let name = Self::parse_savepoint_name(sql, "ROLLBACK TO")?;
                    Ok(Self::new(sql.to_string(), SqlStatementKind::RollbackToSavepoint(name)))
                } else {
                    Ok(Self::new(sql.to_string(), SqlStatementKind::RollbackTransaction))
                }
            },

            // Live query subscriptions - allowed for all users
            ["SUBSCRIBE", "TO", ..] => Self::wrap(sql, || {
                SubscribeStatement::parse_with_default_namespace(sql, default_namespace)
                    .map(SqlStatementKind::Subscribe)
            }),

            // Topic pub/sub commands
            ["CREATE", "TOPIC", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for topic management"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    crate::ddl::topic_commands::parse_create_topic(sql)
                        .map(SqlStatementKind::CreateTopic)
                })
            },
            ["DROP", "TOPIC", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for topic management"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    crate::ddl::topic_commands::parse_drop_topic(sql)
                        .map(SqlStatementKind::DropTopic)
                })
            },
            ["CLEAR", "TOPIC", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for topic management"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    crate::ddl::topic_commands::parse_clear_topic(sql)
                        .map(SqlStatementKind::ClearTopic)
                })
            },
            ["ALTER", "TOPIC", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for topic management"
                            .to_string(),
                    ));
                }
                if alter_topic_has_clause(sql, "SET RETENTION") {
                    Self::wrap(sql, || {
                        crate::ddl::topic_commands::parse_alter_topic_set_retention(sql)
                            .map(SqlStatementKind::AlterTopicRetention)
                    })
                } else if alter_topic_has_clause(sql, "CLEAR RETENTION") {
                    Self::wrap(sql, || {
                        crate::ddl::topic_commands::parse_alter_topic_clear_retention(sql)
                            .map(SqlStatementKind::ClearTopicRetention)
                    })
                } else {
                    Self::wrap(sql, || {
                        crate::ddl::topic_commands::parse_alter_topic_add_source(sql)
                            .map(SqlStatementKind::AddTopicSource)
                    })
                }
            },
            ["CONSUME", "FROM", ..] | ["CONSUME", ..] => {
                // All authenticated users can consume from topics
                Self::wrap(sql, || {
                    crate::ddl::topic_commands::parse_consume(sql)
                        .map(SqlStatementKind::ConsumeTopic)
                })
            },
            ["ACK", ..] => {
                // All authenticated users can acknowledge topic offsets
                Self::wrap(sql, || {
                    crate::ddl::topic_commands::parse_ack(sql).map(SqlStatementKind::AckTopic)
                })
            },
            ["RESET", "CONSUMER", "GROUP", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for consumer group reset"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    crate::ddl::topic_commands::parse_reset_consumer_group(sql)
                        .map(SqlStatementKind::ResetConsumerGroup)
                })
            },
            ["RESET", "SEARCH_PATH", ..] => Self::wrap(sql, || {
                crate::PostgresSetting::parse(sql)
                    .and_then(|c| c.ok_or_else(|| "expected setting".into()))
                    .map(SqlStatementKind::PostgresSetting)
            }),

            // Backup and restore operations - require admin
            ["BACKUP", "DATABASE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for backup operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    BackupDatabaseStatement::parse(sql).map(SqlStatementKind::BackupDatabase)
                })
            },
            ["RESTORE", "DATABASE", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for restore operations"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    RestoreDatabaseStatement::parse(sql).map(SqlStatementKind::RestoreDatabase)
                })
            },

            // Export user data - any authenticated user can export their own data
            ["EXPORT", "USER", "DATA", ..] => Self::wrap(sql, || {
                crate::ddl::export_commands::ExportUserDataStatement::parse(sql)
                    .map(SqlStatementKind::ExportUserData)
            }),

            // User management - require admin (except ALTER USER for self)
            ["CREATE", "USER", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for user management"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || {
                    CreateUserStatement::parse(sql).map(SqlStatementKind::CreateUser)
                })
            },
            ["ALTER", "USER", ..] => {
                // Authorization deferred to handler (users can alter their own account)
                Self::wrap(sql, || AlterUserStatement::parse(sql).map(SqlStatementKind::AlterUser))
            },
            ["DROP", "USER", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for user management"
                            .to_string(),
                    ));
                }
                Self::wrap(sql, || DropUserStatement::parse(sql).map(SqlStatementKind::DropUser))
            },

            // DataFusion Meta Commands - Admin only
            // These commands are passed directly to DataFusion for parsing and execution.
            // No custom parsing needed - DataFusion handles them natively.
            // Supported: EXPLAIN, SET, SHOW (options), SHOW ALL, SHOW COLUMNS, DESCRIBE/DESC
            ["EXPLAIN", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for EXPLAIN commands"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::DataFusionMetaCommand))
            },
            ["SET", "TRANSACTION", ..]
            | ["SET", "SESSION", "CHARACTERISTICS", "AS", "TRANSACTION", ..] => {
                Self::validate_isolation_level_clause(sql)?;
                Ok(Self::new(sql.to_string(), SqlStatementKind::SetTransaction))
            },
            ["SET", ..] | ["RESET", ..] => {
                let command = crate::PostgresSetting::parse(sql).map_err(|message| {
                    StatementClassificationError::InvalidSql {
                        sql: sql.to_string(),
                        message,
                    }
                })?;
                if let Some(command) = command {
                    Ok(Self::new(sql.to_string(), SqlStatementKind::PostgresSetting(command)))
                } else if is_admin {
                    Ok(Self::new(sql.to_string(), SqlStatementKind::DataFusionMetaCommand))
                } else {
                    Err(StatementClassificationError::Unauthorized(
                        "Admin privileges required for engine settings".into(),
                    ))
                }
            },
            ["SHOW", "COLUMNS", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for SHOW COLUMNS"
                            .to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::DataFusionMetaCommand))
            },
            ["SHOW", "ALL", ..] => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for SHOW ALL".to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::DataFusionMetaCommand))
            },
            // PostgreSQL SHOW <guc> / SHOW TRANSACTION ISOLATION LEVEL (JDBC, HikariCP).
            // Specific SHOW TABLES/NAMESPACES/ALL/COLUMNS arms above take precedence.
            ["SHOW", ..] => {
                let command = crate::PostgresSetting::parse(sql).map_err(|message| {
                    StatementClassificationError::InvalidSql {
                        sql: sql.to_string(),
                        message,
                    }
                })?;
                Ok(Self::new(
                    sql.to_string(),
                    command
                        .map(SqlStatementKind::PostgresSetting)
                        .unwrap_or(SqlStatementKind::DataFusionMetaCommand),
                ))
            },
            // DESCRIBE <table> or DESC <table> (without TABLE keyword) - DataFusion style
            // Note: DESCRIBE TABLE is handled above as KalamDB custom command.
            // execute_meta_command rewrites these to information_schema with Kalam types.
            ["DESCRIBE", next, ..] if *next != "TABLE" => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for DESCRIBE".to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::DataFusionMetaCommand))
            },
            ["DESC", next, ..] if *next != "TABLE" => {
                if !is_admin {
                    return Err(StatementClassificationError::Unauthorized(
                        "Admin privileges (DBA or System role) required for DESC".to_string(),
                    ));
                }
                Ok(Self::new(sql.to_string(), SqlStatementKind::DataFusionMetaCommand))
            },

            // Unknown
            _ => match KalamParser::parse(sql) {
                Ok(statements) => {
                    if let Some(statement) = statements.first() {
                        Err(StatementClassificationError::InvalidSql {
                            sql: sql.to_string(),
                            message: format!("Unsupported statement type: {}", statement),
                        })
                    } else {
                        Ok(Self::new(sql.to_string(), SqlStatementKind::Unknown))
                    }
                },
                Err(err) => Err(StatementClassificationError::InvalidSql {
                    sql: sql.to_string(),
                    message: err.to_string(),
                }),
            },
        }
    }

    fn parse_savepoint_name(
        sql: &str,
        keyword: &str,
    ) -> Result<String, StatementClassificationError> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let tokens: Vec<&str> = trimmed.split_whitespace().collect();
        let name = match keyword {
            "SAVEPOINT" => tokens.get(1).copied(),
            "RELEASE" => {
                if tokens.get(1).map(|t| t.eq_ignore_ascii_case("SAVEPOINT")).unwrap_or(false) {
                    tokens.get(2).copied()
                } else {
                    tokens.get(1).copied()
                }
            },
            "ROLLBACK TO" => {
                let to_pos = tokens.iter().position(|t| t.eq_ignore_ascii_case("TO"));
                match to_pos {
                    Some(idx) => {
                        if tokens
                            .get(idx + 1)
                            .map(|t| t.eq_ignore_ascii_case("SAVEPOINT"))
                            .unwrap_or(false)
                        {
                            tokens.get(idx + 2).copied()
                        } else {
                            tokens.get(idx + 1).copied()
                        }
                    },
                    None => None,
                }
            },
            _ => None,
        };
        let Some(raw_name) = name else {
            return Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: format!("Missing savepoint name in {} statement", keyword),
            });
        };
        let clean = raw_name.trim_matches('"').trim();
        if clean.is_empty() {
            return Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: format!("Empty savepoint name in {} statement", keyword),
            });
        }
        Ok(clean.to_string())
    }

    fn validate_isolation_level_clause(sql: &str) -> Result<(), StatementClassificationError> {
        let upper = sql
            .trim()
            .trim_end_matches(';')
            .split_whitespace()
            .map(|t| t.trim_matches(',').to_ascii_uppercase())
            .collect::<Vec<_>>()
            .join(" ");

        if upper.contains("ISOLATION LEVEL SERIALIZABLE") {
            return Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: "SQLSTATE 0A000: transaction isolation level SERIALIZABLE is not \
                          supported; KalamDB supports SNAPSHOT / REPEATABLE READ / READ COMMITTED"
                    .to_string(),
            });
        }
        if upper.contains("ISOLATION LEVEL READ UNCOMMITTED") {
            return Err(StatementClassificationError::InvalidSql {
                sql: sql.to_string(),
                message: "SQLSTATE 0A000: transaction isolation level READ UNCOMMITTED is not \
                          supported; KalamDB supports SNAPSHOT / REPEATABLE READ / READ COMMITTED"
                    .to_string(),
            });
        }
        Ok(())
    }

    /// Check if the given role is authorized to execute this statement
    ///
    /// Implements role-based access control (RBAC) with the following hierarchy:
    /// - System: Full access to all operations
    /// - DBA: Administrative operations (user management, namespace DDL, storage)
    /// - Service: Service account operations (limited DDL, full DML)
    /// - User: Standard user operations (DML only, table-level authorization)
    ///
    /// # Arguments
    /// * `role` - The user's role
    ///
    /// # Returns
    /// * `Ok(())` if authorized
    /// * `Err(String)` with error message if not authorized
    ///
    /// # Authorization Rules
    /// 1. Admin users (DBA, System) can execute any statement
    /// 2. DDL operations (CREATE/ALTER/DROP) require DBA+ role
    /// 3. User management (CREATE/ALTER/DROP USER) requires DBA+ role
    /// 4. Storage operations require DBA+ role
    /// 5. Read-only operations (SELECT, SHOW, DESCRIBE) allowed for all authenticated users
    /// 6. Table-level operations (CREATE/ALTER/DROP TABLE) defer to per-table authorization
    /// 7. DML operations defer to table-level access control
    pub fn check_authorization(&self, role: Role) -> Result<(), String> {
        // Admin users (DBA, System) can do anything
        if matches!(role, Role::Dba | Role::System) {
            return Ok(());
        }

        if matches!(role, Role::User)
            && !matches!(
                &self.kind,
                SqlStatementKind::Select
                    | SqlStatementKind::Insert(_)
                    | SqlStatementKind::Update(_)
                    | SqlStatementKind::Delete(_)
                    | SqlStatementKind::Call(_)
                    | SqlStatementKind::SetSearchPath(_)
                    | SqlStatementKind::PostgresSetting(_)
            )
        {
            return Err(format!(
                "Regular users may only execute SELECT and DML statements; '{}' requires an \
                 elevated role",
                self.name()
            ));
        }

        match &self.kind {
            // Storage and global operations require admin privileges
            SqlStatementKind::CreateStorage(_)
            | SqlStatementKind::AlterStorage(_)
            | SqlStatementKind::DropStorage(_)
            | SqlStatementKind::KillJob(_)
            | SqlStatementKind::ClusterSnapshot
            | SqlStatementKind::ClusterPurge(_)
            | SqlStatementKind::ClusterTriggerElection
            | SqlStatementKind::ClusterTransferLeader(_)
            | SqlStatementKind::ClusterJoin { .. }
            | SqlStatementKind::ClusterRebalance
            | SqlStatementKind::ClusterStepdown
            | SqlStatementKind::ClusterClear => Err("Admin privileges (DBA or System role) \
                                                     required for storage and cluster operations"
                .to_string()),

            // User management requires admin privileges (except for self-modification in ALTER
            // USER)
            SqlStatementKind::CreateUser(_) | SqlStatementKind::DropUser(_) => {
                Err("Admin privileges (DBA or System role) required for user management"
                    .to_string())
            },

            // ALTER USER allowed for self (changing own password), admin for others
            // The actual target user check is deferred to execute_alter_user method
            SqlStatementKind::AlterUser(_) => Ok(()),

            // Namespace DDL requires admin privileges
            SqlStatementKind::CreateSchema(_)
            | SqlStatementKind::AlterSchema(_)
            | SqlStatementKind::DropSchema(_) => Err("Admin privileges (DBA or System role) \
                                                      required for namespace operations"
                .to_string()),

            SqlStatementKind::ShowSchemas(_)
            | SqlStatementKind::ShowTables(_)
            | SqlStatementKind::ShowStorages(_)
            | SqlStatementKind::CheckStorage(_)
            | SqlStatementKind::ShowStats(_)
            | SqlStatementKind::ShowManifest(_)
            | SqlStatementKind::DescribeTable(_)
            | SqlStatementKind::UseSchema(_)
            | SqlStatementKind::SetSearchPath(_)
            | SqlStatementKind::PostgresSetting(_) => Ok(()),

            SqlStatementKind::CreateTable(_)
            | SqlStatementKind::CreateView(_)
            | SqlStatementKind::DropView(_)
            | SqlStatementKind::CreateType(_)
            | SqlStatementKind::AlterType(_)
            | SqlStatementKind::DropType(_)
            | SqlStatementKind::CreateDomain(_)
            | SqlStatementKind::AlterDomain(_)
            | SqlStatementKind::DropDomain(_)
            | SqlStatementKind::CreateProcedure(_)
            | SqlStatementKind::AlterRoutine(_)
            | SqlStatementKind::DropProcedure(_)
            | SqlStatementKind::CommentOn(_)
            | SqlStatementKind::CreateTrigger(_)
            | SqlStatementKind::CreateSchedule(_)
            | SqlStatementKind::DropTrigger(_)
            | SqlStatementKind::DropSchedule(_)
            | SqlStatementKind::AlterTrigger(_)
            | SqlStatementKind::AlterSchedule(_)
            | SqlStatementKind::GrantExecute(_)
            | SqlStatementKind::RevokeExecute(_)
            | SqlStatementKind::AlterTable(_)
            | SqlStatementKind::DropTable(_)
            | SqlStatementKind::FlushTable(_)
            | SqlStatementKind::FlushAllTables(_)
            | SqlStatementKind::CompactTable(_)
            | SqlStatementKind::CompactAllTables(_) => {
                // Table-level authorization will be checked in the execution methods
                // Users can only create/modify/drop tables they own
                // Admin users can operate on any table (already returned above)
                Ok(())
            },

            SqlStatementKind::CreatePolicy(_)
            | SqlStatementKind::AlterPolicy(_)
            | SqlStatementKind::DropPolicy(_) => {
                if role == Role::Service {
                    Ok(())
                } else {
                    Err("System, DBA, or Service role required for policy operations".to_string())
                }
            },

            // SELECT, INSERT, UPDATE, DELETE - defer to table access control
            SqlStatementKind::Select
            | SqlStatementKind::Insert(_)
            | SqlStatementKind::Update(_)
            | SqlStatementKind::Delete(_) => {
                // Query-level authorization is enforced by per-user sessions.
                // User tables are filtered by user_id in UserTableProvider.
                // Shared tables are FORCE RLS via BoundTablePolicies.
                Ok(())
            },

            // Subscriptions, transactions, and other operations allowed for all users
            SqlStatementKind::Subscribe(_)
            | SqlStatementKind::ConsumeTopic(_)
            | SqlStatementKind::AckTopic(_)
            | SqlStatementKind::KillLiveQuery(_)
            | SqlStatementKind::ExportUserData(_)
            | SqlStatementKind::ShowExport(_)
            | SqlStatementKind::BeginTransaction
            | SqlStatementKind::CommitTransaction
            | SqlStatementKind::RollbackTransaction
            | SqlStatementKind::Savepoint(_)
            | SqlStatementKind::ReleaseSavepoint(_)
            | SqlStatementKind::RollbackToSavepoint(_)
            | SqlStatementKind::SetTransaction
            | SqlStatementKind::Call(_) => Ok(()),

            // Topic management requires admin
            SqlStatementKind::CreateTopic(_)
            | SqlStatementKind::DropTopic(_)
            | SqlStatementKind::ClearTopic(_)
            | SqlStatementKind::AddTopicSource(_)
            | SqlStatementKind::AlterTopicRetention(_)
            | SqlStatementKind::ClearTopicRetention(_)
            | SqlStatementKind::ResetConsumerGroup(_) => Err("Admin privileges (DBA or System \
                                                              role) required for topic management"
                .to_string()),

            // Backup/Restore requires admin
            SqlStatementKind::BackupDatabase(_) | SqlStatementKind::RestoreDatabase(_) => {
                Err("Admin privileges (DBA or System role) required for backup/restore operations"
                    .to_string())
            },

            // SET / SHOW ALL / SHOW COLUMNS are admin-checked at classify time.
            // PostgreSQL SHOW <guc> (JDBC) is allowed for all roles.
            SqlStatementKind::DataFusionMetaCommand => Ok(()),

            SqlStatementKind::Unknown => {
                // Unknown statements will fail in execute anyway
                // Allow them through so we can return a better error message
                Ok(())
            },
        }
    }
}

fn is_create_view(tokens: &[&str]) -> bool {
    if tokens.first().copied() != Some("CREATE") {
        return false;
    }

    let Some(view_pos) = tokens.iter().position(|t| *t == "VIEW") else {
        return false;
    };

    tokens[1..view_pos]
        .iter()
        .all(|token| matches!(*token, "OR" | "REPLACE" | "TEMP" | "TEMPORARY" | "MATERIALIZED"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_select_keeps_original_sql() {
        let sql = "SELECT * FROM default.tasks WHERE id = 1";
        let stmt = SqlStatement::classify_and_parse(sql, &SchemaId::new("default"), Role::User)
            .expect("SELECT should classify");

        assert!(matches!(stmt.kind(), SqlStatementKind::Select));
        assert_eq!(stmt.as_str(), sql);
    }

    #[test]
    fn classify_select_with_current_user_call_defers_to_datafusion() {
        let sql = "SELECT current_user()";
        let stmt = SqlStatement::classify_and_parse(sql, &SchemaId::new("default"), Role::User)
            .expect("SELECT should classify without custom parser rejection");

        assert!(matches!(stmt.kind(), SqlStatementKind::Select));
        assert_eq!(stmt.as_str(), sql);
    }

    #[test]
    fn classify_select_with_custom_udf_call_defers_to_datafusion() {
        let sql = "SELECT SNOWFLAKE_ID()";
        let stmt = SqlStatement::classify_and_parse(sql, &SchemaId::new("default"), Role::User)
            .expect("SELECT should classify without custom parser rejection");

        assert!(matches!(stmt.kind(), SqlStatementKind::Select));
        assert_eq!(stmt.as_str(), sql);
    }

    #[test]
    fn classify_dml_defers_parse_errors_to_datafusion() {
        let sql = "UPDATE default.tasks SET value = WHERE id = 1";
        let stmt = SqlStatement::classify_and_parse(sql, &SchemaId::new("default"), Role::User)
            .expect("UPDATE should classify and let DataFusion own parse/plan errors");

        assert!(matches!(stmt.kind(), SqlStatementKind::Update(_)));
        assert_eq!(stmt.as_str(), sql);
    }

    #[test]
    fn regular_user_authorization_allows_only_select_and_dml() {
        let namespace = SchemaId::new("default");

        for sql in [
            "SELECT 1",
            "INSERT INTO default.tasks (id) VALUES (1)",
            "UPDATE default.tasks SET id = 2 WHERE id = 1",
            "DELETE FROM default.tasks WHERE id = 1",
            "CALL default.echo('hi')",
        ] {
            let stmt = SqlStatement::classify_and_parse(sql, &namespace, Role::User)
                .expect("DML/query should classify for regular users");
            assert!(stmt.check_authorization(Role::User).is_ok(), "{sql}");
        }

        for sql in [
            "SHOW SCHEMAS",
            "CREATE TABLE default.tasks (id BIGINT PRIMARY KEY) WITH (TYPE='USER')",
            "BEGIN",
            "EXPORT USER DATA",
        ] {
            let stmt = SqlStatement::classify_and_parse(sql, &namespace, Role::User)
                .expect("statement should classify before central authorization check");
            assert!(stmt.check_authorization(Role::User).is_err(), "{sql}");
        }
    }

    #[test]
    fn classify_alter_topic_by_clause_after_the_name() {
        let classify = |sql: &str| {
            SqlStatement::classify_and_parse(sql, &SchemaId::new("default"), Role::Dba)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .name()
                .to_string()
        };
        for topic in ["events", "app.events", "app.retention"] {
            assert_eq!(
                classify(&format!(
                    "ALTER TOPIC {topic} SET RETENTION WITH (retention_seconds = 60)"
                )),
                "ALTER TOPIC SET RETENTION"
            );
            assert_eq!(
                classify(&format!("ALTER TOPIC {topic} CLEAR RETENTION")),
                "ALTER TOPIC CLEAR RETENTION"
            );
            assert_eq!(
                classify(&format!(
                    "ALTER TOPIC {topic} ADD SOURCE app.t ON INSERT WHERE body = 'x SET RETENTION y'"
                )),
                "ALTER TOPIC ADD SOURCE"
            );
        }
    }

    #[test]
    fn classify_create_type_composite_and_reserved() {
        let ns = SchemaId::new("app");
        let stmt = SqlStatement::classify_and_parse(
            "CREATE TYPE chat.recipient_result AS (user_id TEXT, delivered BOOLEAN)",
            &ns,
            Role::Dba,
        )
        .expect("CREATE TYPE should classify");
        assert!(matches!(stmt.kind(), SqlStatementKind::CreateType(_)));

        let err =
            SqlStatement::classify_and_parse("CREATE TYPE t AS UNION (a INT)", &ns, Role::Dba)
                .expect_err("UNION must be reserved");
        assert!(err.to_string().contains("reserved"));
    }

    #[test]
    fn classify_from_table_and_search_path() {
        let ns = SchemaId::new("app");
        let from_table_err = SqlStatement::classify_and_parse(
            "CREATE TYPE chat.user FROM TABLE chat.users",
            &ns,
            Role::Dba,
        )
        .expect_err("FROM TABLE must be rejected in PostgreSQL 18");
        assert!(from_table_err.to_string().contains("FROM TABLE"));

        let domain = SqlStatement::classify_and_parse(
            "CREATE DOMAIN chat.positive_int AS INT NOT NULL CHECK (VALUE > 0)",
            &ns,
            Role::Dba,
        )
        .expect("CREATE DOMAIN should classify");
        assert!(matches!(domain.kind(), SqlStatementKind::CreateDomain(_)));

        let search = SqlStatement::classify_and_parse("SET search_path TO chat", &ns, Role::Dba)
            .expect("SET search_path should classify");
        assert!(matches!(
            search.kind(),
            SqlStatementKind::PostgresSetting(crate::PostgresSetting::Set { name, .. })
                if name == "search_path"
        ));

        let session =
            SqlStatement::classify_and_parse("SET SESSION search_path TO chat", &ns, Role::User)
                .expect("SET SESSION search_path should classify for any role");
        assert!(matches!(
            session.kind(),
            SqlStatementKind::PostgresSetting(crate::PostgresSetting::Set { name, .. })
                if name == "search_path"
        ));

        let reset = SqlStatement::classify_and_parse("RESET search_path", &ns, Role::Dba)
            .expect("RESET search_path should classify");
        assert!(matches!(
            reset.kind(),
            SqlStatementKind::PostgresSetting(crate::PostgresSetting::Set {
                name,
                value: None,
                ..
            }) if name == "search_path"
        ));

        let schema = SqlStatement::classify_and_parse("CREATE SCHEMA chat", &ns, Role::Dba)
            .expect("CREATE SCHEMA should classify");
        assert!(matches!(schema.kind(), SqlStatementKind::CreateSchema(_)));
    }
}
