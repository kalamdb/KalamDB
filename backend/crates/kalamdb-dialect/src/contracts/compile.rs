//! Compile multi-file SQL into a [`ContractSnapshot`].

use std::collections::{BTreeMap, BTreeSet, HashMap};

use arrow::datatypes::DataType;
use kalamdb_commons::{
    datatypes::{assert_finite_type_graph, TypeGraphNode},
    models::{RoutineId, SchemaId, TypeId},
};
use sqlparser::{
    ast::{Expr, TableConstraint},
    parser::Parser,
    tokenizer::Token,
};

use super::{
    arrow::resolve_arrow_type,
    snapshot::{
        ContractField, ContractRoutine, ContractSnapshot, ContractTable, ContractTableKind,
        ContractTrigger, ContractType, ContractTypeKind, RoutineCardinality,
    },
    ContractError,
};
use crate::{
    ddl::{
        create_type::{matching_paren, parse_type_reference, split_qualified_ident, take_ident},
        topic_commands::{parse_alter_topic_add_source, parse_create_topic},
        AlterDomainOperation, AlterDomainStatement, AlterRoutineAction, AlterRoutineStatement,
        AlterTypeOperation, AlterTypeStatement, CommentOnStatement, CommentOnTarget,
        CreateDomainStatement, CreateNamespaceStatement, CreateProcedureStatement,
        CreateSchemaStatement, CreateTriggerStatement, CreateTypeBody, CreateTypeStatement,
        DomainCheckClause, DropDomainStatement, DropProcedureStatement, DropTypeStatement,
        EnumValueNeighbor, GrantExecuteStatement, RevokeExecuteStatement, SetSearchPathStatement,
        TypeReference, UseSchemaStatement,
    },
    parser::utils::sql_tokens::SqlTokens,
    split_statements, KalamDbDialect,
};

#[derive(Debug, Clone, Copy)]
pub struct ContractSource<'a> {
    pub path: &'a str,
    pub sql: &'a str,
}

pub fn compile_contract_sql(
    sql: &str,
    default_schema: &str,
) -> Result<ContractSnapshot, ContractError> {
    compile_contract(&[ContractSource { path: "<sql>", sql }], default_schema)
}

pub fn compile_contract(
    sources: &[ContractSource<'_>],
    default_schema: &str,
) -> Result<ContractSnapshot, ContractError> {
    let default_schema = fold_ident(default_schema);
    let mut schemas = BTreeSet::new();
    schemas.insert(default_schema.clone());

    let mut tables: BTreeMap<String, RawTable> = BTreeMap::new();
    let mut types: BTreeMap<String, RawType> = BTreeMap::new();
    let mut topics: BTreeMap<String, RawTopic> = BTreeMap::new();
    let mut routines: BTreeMap<String, ContractRoutine> = BTreeMap::new();
    let mut triggers: BTreeMap<String, ContractTrigger> = BTreeMap::new();
    let mut table_alias: HashMap<String, TypeId> = HashMap::new();
    let mut alters = Vec::new();
    let mut domain_alters = Vec::new();
    let mut routine_alters = Vec::new();
    let mut pending_grants = Vec::new();
    let mut pending_revokes = Vec::new();
    let mut pending_comments = Vec::new();

    let mut ordered: Vec<ContractSource<'_>> = sources.to_vec();
    ordered.sort_by_key(|source| source.path);

    for source in &ordered {
        let statements = split_statements(source.sql)
            .map_err(|err| ContractError::new(format!("{}: {err}", source.path)))?;
        let mut search_path = vec![default_schema.clone()];
        for stmt in statements {
            apply_statement(
                source.path,
                &stmt,
                &mut ContractCompileState {
                    search_path: &mut search_path,
                    default_schema: &default_schema,
                    schemas: &mut schemas,
                    tables: &mut tables,
                    types: &mut types,
                    topics: &mut topics,
                    routines: &mut routines,
                    triggers: &mut triggers,
                    table_alias: &mut table_alias,
                    alters: &mut alters,
                    domain_alters: &mut domain_alters,
                    routine_alters: &mut routine_alters,
                    pending_grants: &mut pending_grants,
                    pending_revokes: &mut pending_revokes,
                    pending_comments: &mut pending_comments,
                },
            )?;
        }
    }

    for alter in alters {
        apply_alter(&alter, &mut types)?;
    }
    for alter in domain_alters {
        apply_domain_alter(&alter, &mut types)?;
    }
    for alter in routine_alters {
        apply_routine_alter(&alter, &mut routines)?;
    }
    for grant in pending_grants {
        match &grant.target {
            crate::ddl::ExecuteTarget::Routine { routine_id, .. } => {
                let routine = routines.get_mut(routine_id.as_str()).ok_or_else(|| {
                    ContractError::new(format!("GRANT EXECUTE on unknown routine '{routine_id}'"))
                })?;
                routine.grants.insert(grant.grantee);
            },
            crate::ddl::ExecuteTarget::AllInSchema {
                namespace_id,
                expected_kind,
            } => {
                for routine in routines.values_mut() {
                    if routine.schema == namespace_id.as_str() && routine.kind == *expected_kind {
                        routine.grants.insert(grant.grantee.clone());
                    }
                }
            },
        }
    }
    for revoke in pending_revokes {
        match &revoke.target {
            crate::ddl::ExecuteTarget::Routine { routine_id, .. } => {
                if let Some(routine) = routines.get_mut(routine_id.as_str()) {
                    routine.grants.remove(&revoke.grantee);
                }
            },
            crate::ddl::ExecuteTarget::AllInSchema {
                namespace_id,
                expected_kind,
            } => {
                for routine in routines.values_mut() {
                    if routine.schema == namespace_id.as_str() && routine.kind == *expected_kind {
                        routine.grants.remove(&revoke.grantee);
                    }
                }
            },
        }
    }

    let mut extra_type_comments = HashMap::new();
    for comment in pending_comments {
        apply_comment_on(
            &comment,
            &mut types,
            &tables,
            &topics,
            &mut routines,
            &mut extra_type_comments,
        )?;
    }

    resolve_snapshot(
        schemas,
        tables,
        types,
        topics,
        routines,
        triggers,
        table_alias,
        extra_type_comments,
    )
}

struct RawTable {
    schema: String,
    name: String,
    kind: ContractTableKind,
    fields: Vec<ContractField>,
}

enum RawType {
    Composite {
        schema: String,
        fields: Vec<ContractField>,
        comment: Option<String>,
    },
    Enum {
        schema: String,
        labels: Vec<String>,
        comment: Option<String>,
    },
    Domain {
        schema: String,
        base_type: ContractField,
        collation: Option<String>,
        default_expr: Option<String>,
        not_null: bool,
        checks: Vec<DomainCheckClause>,
        comment: Option<String>,
    },
    Alias {
        schema: String,
        table_id: String,
        comment: Option<String>,
    },
}

struct RawTopic {
    sources: BTreeSet<String>,
}

struct ContractCompileState<'a> {
    search_path: &'a mut Vec<String>,
    default_schema: &'a str,
    schemas: &'a mut BTreeSet<String>,
    tables: &'a mut BTreeMap<String, RawTable>,
    types: &'a mut BTreeMap<String, RawType>,
    topics: &'a mut BTreeMap<String, RawTopic>,
    routines: &'a mut BTreeMap<String, ContractRoutine>,
    triggers: &'a mut BTreeMap<String, ContractTrigger>,
    table_alias: &'a mut HashMap<String, TypeId>,
    alters: &'a mut Vec<AlterTypeStatement>,
    domain_alters: &'a mut Vec<AlterDomainStatement>,
    routine_alters: &'a mut Vec<AlterRoutineStatement>,
    pending_grants: &'a mut Vec<GrantExecuteStatement>,
    pending_revokes: &'a mut Vec<RevokeExecuteStatement>,
    pending_comments: &'a mut Vec<CommentOnStatement>,
}

fn apply_statement(
    path: &str,
    sql: &str,
    state: &mut ContractCompileState<'_>,
) -> Result<(), ContractError> {
    let search_path = &mut *state.search_path;
    let default_schema = state.default_schema;
    let schemas = &mut *state.schemas;
    let tables = &mut *state.tables;
    let types = &mut *state.types;
    let topics = &mut *state.topics;
    let routines = &mut *state.routines;
    let triggers = &mut *state.triggers;
    let table_alias = &mut *state.table_alias;
    let alters = &mut *state.alters;
    let domain_alters = &mut *state.domain_alters;
    let routine_alters = &mut *state.routine_alters;
    let pending_grants = &mut *state.pending_grants;
    let pending_revokes = &mut *state.pending_revokes;
    let pending_comments = &mut *state.pending_comments;
    let current = search_path.first().cloned().unwrap_or_else(|| default_schema.to_string());
    let ns = SchemaId::new(current.clone());

    if let Ok(stmt) = SetSearchPathStatement::parse(sql) {
        *search_path = stmt.schemas.iter().map(|s| fold_ident(s.as_str())).collect();
        schemas.extend(search_path.iter().cloned());
        return Ok(());
    }
    if let Ok(stmt) = UseSchemaStatement::parse(sql) {
        let schema = fold_ident(stmt.namespace.as_str());
        schemas.insert(schema.clone());
        *search_path = vec![schema];
        return Ok(());
    }
    if let Ok(stmt) = CreateSchemaStatement::parse(sql) {
        schemas.insert(fold_ident(stmt.name.as_str()));
        return Ok(());
    }
    if let Ok(stmt) = CreateNamespaceStatement::parse(sql) {
        schemas.insert(fold_ident(stmt.name.as_str()));
        return Ok(());
    }
    if starts_ci(sql, "CREATE TYPE") {
        let stmt = CreateTypeStatement::parse(sql, &ns).map_err(err(path))?;
        ingest_create_type(stmt, &current, types, table_alias)?;
        return Ok(());
    }
    if starts_ci(sql, "ALTER TYPE") {
        let stmt = AlterTypeStatement::parse(sql, &ns).map_err(err(path))?;
        alters.push(stmt);
        return Ok(());
    }
    if starts_ci(sql, "DROP TYPE") {
        let stmt = DropTypeStatement::parse(sql, &ns).map_err(err(path))?;
        for (target_ns, target_name) in stmt.targets {
            let key = format!("{}.{}", fold_ident(target_ns.as_str()), fold_ident(&target_name));
            types.remove(&key);
        }
        return Ok(());
    }
    if starts_ci(sql, "CREATE DOMAIN") || starts_ci(sql, "CREATE OR REPLACE DOMAIN") {
        let stmt = CreateDomainStatement::parse(sql, &ns).map_err(err(path))?;
        ingest_create_domain(stmt, &current, types)?;
        return Ok(());
    }
    if starts_ci(sql, "ALTER DOMAIN") {
        let stmt = AlterDomainStatement::parse(sql, &ns).map_err(err(path))?;
        domain_alters.push(stmt);
        return Ok(());
    }
    if starts_ci(sql, "DROP DOMAIN") {
        let stmt = DropDomainStatement::parse(sql, &ns).map_err(err(path))?;
        for target in stmt.targets {
            let key = format!(
                "{}.{}",
                fold_ident(target.namespace_id.as_str()),
                fold_ident(&target.name)
            );
            types.remove(&key);
        }
        return Ok(());
    }
    if starts_ci(sql, "CREATE PROCEDURE")
        || starts_ci(sql, "CREATE OR REPLACE PROCEDURE")
        || starts_ci(sql, "CREATE FUNCTION")
        || starts_ci(sql, "CREATE OR REPLACE FUNCTION")
    {
        let stmt = CreateProcedureStatement::parse(sql, &ns).map_err(err(path))?;
        ingest_procedure(stmt, &current, routines)?;
        return Ok(());
    }
    if starts_ci(sql, "ALTER FUNCTION") || starts_ci(sql, "ALTER PROCEDURE") {
        let stmt = AlterRoutineStatement::parse(sql, &ns).map_err(err(path))?;
        routine_alters.push(stmt);
        return Ok(());
    }
    if starts_ci(sql, "DROP FUNCTION") || starts_ci(sql, "DROP PROCEDURE") {
        let stmt = DropProcedureStatement::parse(sql, &ns).map_err(err(path))?;
        let folded = fold_ident(stmt.routine_id.as_str());
        routines.remove(&folded);
        return Ok(());
    }
    if starts_ci(sql, "CREATE TRIGGER") {
        let stmt = CreateTriggerStatement::parse(sql, &ns).map_err(err(path))?;
        let key = stmt.trigger_id.as_str().to_string();
        if triggers.contains_key(&key) {
            return Err(ContractError::new(format!("duplicate trigger '{key}'")));
        }
        triggers.insert(
            key,
            ContractTrigger {
                trigger_id: stmt.trigger_id.as_str().to_string(),
                topic_id: stmt.topic_id.as_str().to_string(),
                routine_id: stmt.routine_id.as_str().to_string(),
                principal: stmt.principal,
                start_from: stmt.start_from,
                retries: stmt.retries,
                retry_backoff_ms: stmt.retry_backoff_ms,
                concurrency: stmt.concurrency,
            },
        );
        return Ok(());
    }
    if starts_ci(sql, "GRANT EXECUTE") {
        pending_grants.push(GrantExecuteStatement::parse(sql, &ns).map_err(err(path))?);
        return Ok(());
    }
    if starts_ci(sql, "REVOKE EXECUTE") {
        pending_revokes.push(RevokeExecuteStatement::parse(sql, &ns).map_err(err(path))?);
        return Ok(());
    }
    if starts_ci(sql, "COMMENT ON") {
        pending_comments.push(CommentOnStatement::parse(sql, &ns).map_err(err(path))?);
        return Ok(());
    }
    if looks_like_create_table(sql) {
        ingest_table(sql, &current, tables, types, table_alias)?;
        return Ok(());
    }
    if starts_ci(sql, "CREATE TOPIC") {
        ingest_create_topic(sql, &current, topics).map_err(err(path))?;
        return Ok(());
    }
    if starts_ci(sql, "ALTER TOPIC") {
        let tokens = SqlTokens::tokenize(sql).map_err(err(path))?;
        if tokens.contains("ADD SOURCE") {
            ingest_topic_source(sql, &current, topics).map_err(err(path))?;
        }
        return Ok(());
    }
    Ok(())
}

fn ingest_create_type(
    stmt: CreateTypeStatement,
    current_schema: &str,
    types: &mut BTreeMap<String, RawType>,
    table_alias: &mut HashMap<String, TypeId>,
) -> Result<(), ContractError> {
    let schema = fold_ident(stmt.namespace_id.as_str());
    let name = fold_ident(&stmt.name);
    let type_id = format!("{schema}.{name}");
    if types.contains_key(&type_id) {
        return Err(ContractError::new(format!("duplicate type '{type_id}'")));
    }
    let comment = stmt.comment;
    let raw = match stmt.body {
        CreateTypeBody::Composite { fields } => RawType::Composite {
            schema: schema.clone(),
            fields: fields
                .into_iter()
                .enumerate()
                .map(|(index, field)| {
                    let mut contract = field_from_ref(field.name, field.type_ref, &schema);
                    contract.slot = (index + 1) as i32;
                    contract
                })
                .collect(),
            comment,
        },
        CreateTypeBody::Enum { labels } => RawType::Enum {
            schema: schema.clone(),
            labels,
            comment,
        },
        CreateTypeBody::FromTable {
            table_namespace_id,
            table_name,
        } => {
            let table_schema = table_namespace_id
                .as_ref()
                .map(|ns| fold_ident(ns.as_str()))
                .unwrap_or_else(|| current_schema.to_string());
            let table_id = format!("{table_schema}.{}", fold_ident(&table_name));
            let alias_id = TypeId::new(type_id.clone());
            if let Some(existing) = table_alias.insert(table_id.clone(), alias_id.clone()) {
                return Err(ContractError::new(format!(
                    "table '{table_id}' already has row alias '{}'",
                    existing
                )));
            }
            RawType::Alias {
                schema,
                table_id,
                comment,
            }
        },
    };
    types.insert(type_id, raw);
    Ok(())
}

fn ingest_create_domain(
    stmt: CreateDomainStatement,
    current_schema: &str,
    types: &mut BTreeMap<String, RawType>,
) -> Result<(), ContractError> {
    let schema = fold_ident(stmt.namespace_id.as_str());
    let name = fold_ident(&stmt.name);
    let type_id = format!("{schema}.{name}");
    if types.contains_key(&type_id) {
        return Err(ContractError::new(format!("duplicate domain or type '{type_id}'")));
    }
    let base_type = field_from_ref(name, stmt.base_type, current_schema);
    types.insert(
        type_id,
        RawType::Domain {
            schema,
            base_type,
            collation: stmt.collation,
            default_expr: stmt.default_expr,
            not_null: stmt.not_null,
            checks: stmt.checks,
            comment: None,
        },
    );
    Ok(())
}

fn ingest_procedure(
    stmt: CreateProcedureStatement,
    current_schema: &str,
    routines: &mut BTreeMap<String, ContractRoutine>,
) -> Result<(), ContractError> {
    let schema = fold_ident(stmt.namespace_id.as_str());
    let name = fold_ident(&stmt.name);
    let routine_id = RoutineId::from_parts(Some(&stmt.namespace_id), &name);
    let base_key = routine_id.as_str().to_string();
    let parameters: Vec<ContractField> = stmt
        .parameters
        .into_iter()
        .enumerate()
        .map(|(idx, param)| {
            let mut field = field_from_ref(param.name, param.type_ref, current_schema);
            field.param_mode = param.mode;
            field.has_default = param.default_expr.is_some();
            field.default_expr = param.default_expr;
            field.slot = (idx + 1) as i32;
            field
        })
        .collect();
    let returns_table: Vec<ContractField> = stmt
        .returns_table
        .into_iter()
        .enumerate()
        .map(|(idx, (col_name, col_ty))| {
            let mut field = field_from_ref(col_name, col_ty, current_schema);
            field.slot = (idx + 1) as i32;
            field
        })
        .collect();
    let return_type = stmt
        .return_type
        .map(|ty| field_from_ref("returns".to_string(), ty, current_schema));
    let cardinality = if !returns_table.is_empty() {
        RoutineCardinality::Table
    } else if stmt.returns_setof {
        RoutineCardinality::SetOf
    } else if (stmt.kind == kalamdb_commons::models::RoutineKind::Procedure
        && !parameters.iter().any(|p| p.param_mode.is_output()))
        || return_type.as_ref().is_none_or(|ret| {
            ret.type_id.is_none() && ret.type_name.eq_ignore_ascii_case("void") && !ret.is_array
        })
    {
        RoutineCardinality::Void
    } else {
        RoutineCardinality::Scalar
    };
    let signature = canonical_routine_signature(&schema, &name, &parameters);
    let insert_key = if let Some(existing) = routines.get(&base_key) {
        if existing.signature == signature {
            if !stmt.or_replace {
                return Err(ContractError::new(format!("duplicate procedure '{base_key}'")));
            }
            base_key.clone()
        } else {
            if routines.contains_key(&signature) && !stmt.or_replace {
                return Err(ContractError::new(format!(
                    "duplicate overloaded procedure '{signature}'"
                )));
            }
            signature.clone()
        }
    } else {
        base_key.clone()
    };
    let is_internal = stmt
        .language
        .as_deref()
        .is_some_and(|lang| lang.eq_ignore_ascii_case("INTERNAL"))
        || schema.eq_ignore_ascii_case("pg_catalog")
        || schema.eq_ignore_ascii_case("system");
    let comment = stmt
        .comment
        .or_else(|| routines.get(&insert_key).and_then(|prev| prev.comment.clone()));
    routines.insert(
        insert_key,
        ContractRoutine {
            routine_id,
            signature,
            schema,
            name,
            kind: stmt.kind,
            cardinality,
            parameters,
            return_type,
            returns_table,
            language: stmt.language,
            security: stmt.security,
            volatility: stmt.volatility,
            null_safety: stmt.null_safety,
            parallel_safety: stmt.parallel_safety,
            is_internal,
            body: stmt.body,
            grants: BTreeSet::new(),
            comment,
        },
    );
    Ok(())
}

fn canonical_routine_signature(schema: &str, name: &str, parameters: &[ContractField]) -> String {
    let mut param_types = Vec::new();
    for param in parameters {
        if !param.param_mode.is_input() {
            continue;
        }
        let mut ty = param
            .type_id
            .as_ref()
            .map(|id| id.as_str().to_ascii_lowercase())
            .unwrap_or_else(|| param.type_name.to_ascii_lowercase());
        if param.is_array {
            ty.push_str("[]");
        }
        param_types.push(ty);
    }
    format!("{schema}.{name}({})", param_types.join(","))
}

fn ingest_table(
    sql: &str,
    current_schema: &str,
    tables: &mut BTreeMap<String, RawTable>,
    types: &mut BTreeMap<String, RawType>,
    table_alias: &mut HashMap<String, TypeId>,
) -> Result<(), ContractError> {
    let (schema, name, fields, row_alias) = parse_contract_table(sql, current_schema)?;
    let table_id = format!("{schema}.{name}");
    if tables.contains_key(&table_id) {
        return Err(ContractError::new(format!("duplicate table '{table_id}'")));
    }
    if let Some(alias) = row_alias {
        let alias_key = alias.as_str().to_string();
        if types.contains_key(&alias_key) {
            return Err(ContractError::new(format!("duplicate type '{alias_key}'")));
        }
        if let Some(existing) = table_alias.insert(table_id.clone(), alias.clone()) {
            return Err(ContractError::new(format!(
                "table '{table_id}' already has row alias '{}'",
                existing
            )));
        }
        types.insert(
            alias_key,
            RawType::Alias {
                schema: schema.clone(),
                table_id: table_id.clone(),
                comment: None,
            },
        );
    }
    tables.insert(
        table_id,
        RawTable {
            schema,
            name,
            kind: table_kind_from_sql(sql),
            fields,
        },
    );
    Ok(())
}

fn ingest_create_topic(
    sql: &str,
    current_schema: &str,
    topics: &mut BTreeMap<String, RawTopic>,
) -> Result<(), String> {
    let stmt = parse_create_topic(sql)?;
    let topic_id = qualify_topic_id(&stmt.topic_name, current_schema);
    if topics.contains_key(&topic_id) {
        if stmt.if_not_exists {
            return Ok(());
        }
        return Err(format!("duplicate topic '{topic_id}'"));
    }
    topics.insert(
        topic_id,
        RawTopic {
            sources: BTreeSet::new(),
        },
    );
    Ok(())
}

fn ingest_topic_source(
    sql: &str,
    current_schema: &str,
    topics: &mut BTreeMap<String, RawTopic>,
) -> Result<(), String> {
    let stmt = parse_alter_topic_add_source(sql)?;
    let topic_id = qualify_topic_id(&stmt.topic_name, current_schema);
    let table_id = qualify_source_table(&stmt, current_schema);
    let topic = topics
        .get_mut(&topic_id)
        .ok_or_else(|| format!("ALTER TOPIC on unknown topic '{topic_id}'"))?;
    topic.sources.insert(table_id);
    Ok(())
}

fn qualify_topic_id(name: &str, current_schema: &str) -> String {
    let name = fold_ident(name.trim_end_matches(';'));
    if name.contains('.') {
        name
    } else {
        format!("{current_schema}.{name}")
    }
}

fn qualify_source_table(
    stmt: &crate::ddl::AddTopicSourceStatement,
    current_schema: &str,
) -> String {
    if stmt.table_name_qualified {
        format!(
            "{}.{}",
            fold_ident(stmt.table_id.namespace_id().as_str()),
            fold_ident(stmt.table_id.table_name().as_str())
        )
    } else {
        format!("{}.{}", current_schema, fold_ident(stmt.table_id.table_name().as_str()))
    }
}

fn parse_contract_table(
    sql: &str,
    current_schema: &str,
) -> Result<(String, String, Vec<ContractField>, Option<TypeId>), ContractError> {
    let rest = strip_create_table_prefix(sql)
        .ok_or_else(|| ContractError::new("expected CREATE TABLE"))?;
    let rest = if starts_ci(rest, "IF NOT EXISTS") {
        rest["IF NOT EXISTS".len()..].trim_start()
    } else {
        rest
    };
    let (qual, after) = split_qualified_ident(rest).map_err(ContractError::new)?;
    let schema = qual
        .namespace_id
        .as_ref()
        .map(|ns| fold_ident(ns.as_str()))
        .unwrap_or_else(|| current_schema.to_string());
    let name = fold_ident(&qual.name);
    let after = after.trim_start();
    if !after.starts_with('(') {
        return Err(ContractError::new("expected column list"));
    }
    let close =
        matching_paren(after).ok_or_else(|| ContractError::new("unterminated column list"))?;
    let body = &after[1..close];
    let mut fields = Vec::new();
    let mut primary_key = None;
    for part in crate::ddl::create_type::split_top_level(body, ',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if starts_ci(part, "PRIMARY KEY")
            || starts_ci(part, "CONSTRAINT")
            || starts_ci(part, "UNIQUE")
            || starts_ci(part, "CHECK")
            || starts_ci(part, "FOREIGN KEY")
        {
            let dialect = KalamDbDialect::default();
            let mut parser = Parser::new(&dialect)
                .try_with_sql(part)
                .map_err(|error| ContractError::new(error.to_string()))?;
            let constraint = parser
                .parse_optional_table_constraint()
                .map_err(|error| ContractError::new(error.to_string()))?;
            if constraint.is_none() || parser.peek_token().token != Token::EOF {
                return Err(ContractError::new("invalid table constraint"));
            }
            if let Some(TableConstraint::PrimaryKey(key)) = constraint {
                if primary_key.is_some() || key.columns.is_empty() {
                    return Err(ContractError::new("Invalid or multiple PRIMARY KEY definitions"));
                }
                let mut names = Vec::with_capacity(key.columns.len());
                for part in key.columns {
                    let Expr::Identifier(column) = &part.column.expr else {
                        return Err(ContractError::new("PRIMARY KEY must name a column"));
                    };
                    names.push(fold_ident(&column.value));
                }
                primary_key = Some(names);
            }
            continue;
        }
        fields.push(parse_table_column(part, &schema)?);
    }
    if let Some(keys) = primary_key {
        if fields.iter().any(|field| field.primary_key) {
            return Err(ContractError::new("Multiple PRIMARY KEY definitions found"));
        }
        for (index, key) in keys.iter().enumerate() {
            let field = fields.iter_mut().find(|field| &field.name == key).ok_or_else(|| {
                ContractError::new(format!("PRIMARY KEY references unknown column '{key}'"))
            })?;
            if field.primary_key {
                return Err(ContractError::new(format!("Duplicate PRIMARY KEY column '{key}'")));
            }
            field.primary_key = true;
            field.primary_key_ordinal = Some(
                u16::try_from(index + 1)
                    .map_err(|_| ContractError::new("Too many PRIMARY KEY columns"))?,
            );
            field.not_null = true;
        }
    } else if fields.iter().filter(|field| field.primary_key).count() > 1 {
        return Err(ContractError::new("Multiple PRIMARY KEY definitions found"));
    }
    for (index, field) in fields.iter_mut().enumerate() {
        field.slot = (index + 1) as i32;
    }
    let mut leftover = after[close + 1..].trim_start();
    let mut row_alias = None;
    if starts_ci(leftover, "ROW TYPE") {
        leftover = leftover["ROW TYPE".len()..].trim_start();
        let (alias, rest) = split_qualified_ident(leftover).map_err(ContractError::new)?;
        let alias_schema = alias
            .namespace_id
            .as_ref()
            .map(|ns| fold_ident(ns.as_str()))
            .unwrap_or_else(|| schema.clone());
        if alias_schema != schema {
            return Err(ContractError::new(
                "row alias and source table must remain in the same schema",
            ));
        }
        row_alias = Some(TypeId::from_parts(
            Some(&SchemaId::new(&alias_schema)),
            &fold_ident(&alias.name),
        ));
        leftover = rest.trim_start();
        let _ = leftover;
    }
    Ok((schema, name, fields, row_alias))
}

fn parse_table_column(input: &str, schema: &str) -> Result<ContractField, ContractError> {
    let (raw_type_token, _) = take_ident(input)
        .ok()
        .and_then(|(_, rest)| take_ident(rest.trim_start()).ok())
        .unwrap_or_default();
    let is_serial = raw_type_token.eq_ignore_ascii_case("SERIAL")
        || raw_type_token.eq_ignore_ascii_case("BIGSERIAL")
        || raw_type_token.eq_ignore_ascii_case("SMALLSERIAL");
    let (name, rest) = take_ident(input).map_err(ContractError::new)?;
    let (mut type_ref, rest) =
        parse_type_reference(rest.trim_start()).map_err(ContractError::new)?;
    let constraints = SqlTokens::tokenize(rest).map_err(ContractError::new)?;
    let primary_key = constraints.contains("PRIMARY KEY");
    let is_identity_always = constraints.contains("GENERATED ALWAYS AS IDENTITY");
    let is_identity_by_default = constraints.contains("GENERATED BY DEFAULT AS IDENTITY");
    let is_identity = is_serial || is_identity_always || is_identity_by_default;
    let is_generated = !is_identity && constraints.contains("GENERATED ALWAYS AS");
    let is_read_only = is_generated || is_identity_always;
    if constraints.contains("NOT NULL") || primary_key || is_identity {
        type_ref.not_null = true;
    }
    if constraints.contains("NONEMPTY") {
        type_ref.nonempty = true;
    }
    let default_expr = extract_column_default_expr(&constraints);
    let mut field = field_from_ref(name, type_ref, schema);
    field.primary_key = primary_key;
    field.primary_key_ordinal = primary_key.then_some(1);
    field.has_default = default_expr.is_some() || is_identity;
    field.default_expr = default_expr;
    field.is_identity = is_identity;
    field.is_generated = is_generated;
    field.is_read_only = is_read_only;
    Ok(field)
}

fn extract_column_default_expr(constraints: &SqlTokens<'_>) -> Option<String> {
    let mut search_from = 0;
    let start = loop {
        let default = constraints.find("DEFAULT", search_from)?;
        let is_identity_option = default.start > 0
            && constraints.match_phrase("BY", default.start - 1) == Some(default.start);
        if !is_identity_option {
            break default.end;
        }
        search_from = default.end;
    };
    // The expression has at least one token, so `DEFAULT NULL` keeps its NULL. An opening
    // parenthesis stays in the scan so `DEFAULT (NULL)` is skipped as one group.
    let scan_from = match constraints.token(start) {
        Some(Token::LParen) => start,
        _ => start + 1,
    };
    let end = [
        "NOT NULL",
        "NULL",
        "PRIMARY KEY",
        "UNIQUE",
        "CHECK",
        "REFERENCES",
    ]
    .into_iter()
    .filter_map(|keyword| constraints.find(keyword, scan_from))
    .map(|clause| clause.start)
    .min()
    .unwrap_or(constraints.len());
    let expr = constraints.text(start..end);
    (!expr.is_empty()).then(|| expr.to_string())
}

fn strip_create_table_prefix(sql: &str) -> Option<&str> {
    let trimmed = sql.trim();
    if starts_ci(trimmed, "CREATE USER TABLE") {
        Some(trimmed["CREATE USER TABLE".len()..].trim_start())
    } else if starts_ci(trimmed, "CREATE SHARED TABLE") {
        Some(trimmed["CREATE SHARED TABLE".len()..].trim_start())
    } else if starts_ci(trimmed, "CREATE STREAM TABLE") {
        Some(trimmed["CREATE STREAM TABLE".len()..].trim_start())
    } else if starts_ci(trimmed, "CREATE TABLE") {
        Some(trimmed["CREATE TABLE".len()..].trim_start())
    } else {
        None
    }
}

fn looks_like_create_table(sql: &str) -> bool {
    strip_create_table_prefix(sql).is_some()
}

fn table_kind_from_sql(sql: &str) -> ContractTableKind {
    let trimmed = sql.trim();
    if starts_ci(trimmed, "CREATE USER TABLE") {
        return ContractTableKind::User;
    }
    if starts_ci(trimmed, "CREATE SHARED TABLE") {
        return ContractTableKind::Shared;
    }
    if starts_ci(trimmed, "CREATE STREAM TABLE") {
        return ContractTableKind::Stream;
    }
    using_kalamdb_kind(sql).unwrap_or(ContractTableKind::Unspecified)
}

fn using_kalamdb_kind(sql: &str) -> Option<ContractTableKind> {
    let tokens = SqlTokens::tokenize(sql).ok()?;
    let options = tokens.find("WITH", 0).map_or(tokens.len(), |clause| clause.end);
    // The last TYPE wins, as in `CreateTableStatement::parse`.
    let kind = (options..tokens.len())
        .rev()
        .filter(|at| tokens.match_phrase("TYPE", *at).is_some())
        .filter(|at| tokens.token(at + 1) == Some(&Token::Eq))
        .find_map(|at| match tokens.value(at + 2)?.trim().to_ascii_uppercase().as_str() {
            "STREAM" => Some(ContractTableKind::Stream),
            "SHARED" => Some(ContractTableKind::Shared),
            "USER" => Some(ContractTableKind::User),
            _ => None,
        });
    kind.or_else(|| tokens.contains("USING KALAMDB").then_some(ContractTableKind::Unspecified))
}

fn apply_comment_on(
    stmt: &CommentOnStatement,
    types: &mut BTreeMap<String, RawType>,
    tables: &BTreeMap<String, RawTable>,
    topics: &BTreeMap<String, RawTopic>,
    routines: &mut BTreeMap<String, ContractRoutine>,
    extra_type_comments: &mut HashMap<String, Option<String>>,
) -> Result<(), ContractError> {
    match &stmt.target {
        CommentOnTarget::Type { namespace_id, name } => {
            let key = fold_ident(&format!("{}.{}", namespace_id.as_str(), name));
            if let Some(raw) = types.get_mut(&key) {
                set_raw_type_comment(raw, stmt.comment.clone());
                return Ok(());
            }
            if tables.contains_key(&key) || topics.contains_key(&key) {
                extra_type_comments.insert(key, stmt.comment.clone());
                return Ok(());
            }
            Err(ContractError::new(format!(
                "COMMENT ON TYPE unknown type '{namespace_id}.{name}'"
            )))
        },
        CommentOnTarget::Procedure(routine_id) | CommentOnTarget::Function(routine_id) => {
            let folded = fold_ident(routine_id.as_str());
            let key = if routines.contains_key(&folded) {
                folded
            } else {
                routine_id.as_str().to_string()
            };
            let routine = routines.get_mut(&key).ok_or_else(|| {
                ContractError::new(format!("COMMENT ON unknown routine '{routine_id}'"))
            })?;
            routine.comment = stmt.comment.clone();
            Ok(())
        },
    }
}

fn set_raw_type_comment(raw: &mut RawType, comment: Option<String>) {
    match raw {
        RawType::Composite { comment: slot, .. }
        | RawType::Enum { comment: slot, .. }
        | RawType::Domain { comment: slot, .. }
        | RawType::Alias { comment: slot, .. } => {
            *slot = comment;
        },
    }
}

fn raw_type_comment(raw: &RawType) -> Option<String> {
    match raw {
        RawType::Composite { comment, .. }
        | RawType::Enum { comment, .. }
        | RawType::Domain { comment, .. }
        | RawType::Alias { comment, .. } => comment.clone(),
    }
}

fn apply_alter(
    stmt: &AlterTypeStatement,
    types: &mut BTreeMap<String, RawType>,
) -> Result<(), ContractError> {
    let key = format!("{}.{}", stmt.namespace_id.as_str(), stmt.name).to_ascii_lowercase();
    let mut raw = types.remove(&key).ok_or_else(|| {
        ContractError::new(format!(
            "ALTER TYPE on unknown type '{}.{}'",
            stmt.namespace_id, stmt.name
        ))
    })?;
    match (&mut raw, &stmt.operation) {
        (
            RawType::Composite { fields, schema, .. },
            AlterTypeOperation::AddAttribute { field, type_ref },
        ) => {
            let mut added = field_from_ref(field.clone(), type_ref.clone(), schema);
            added.slot = fields.iter().map(|item| item.slot).max().unwrap_or(0) + 1;
            if fields.iter().any(|item| item.name == added.name && !item.dropped) {
                return Err(ContractError::new(format!(
                    "attribute '{}' already exists on type",
                    added.name
                )));
            }
            fields.push(added);
        },
        (RawType::Composite { fields, .. }, AlterTypeOperation::DropAttribute { field, .. }) => {
            let name = fold_ident(field);
            if let Some(existing) =
                fields.iter_mut().find(|item| item.name == name && !item.dropped)
            {
                existing.dropped = true;
            }
        },
        (RawType::Composite { fields, .. }, AlterTypeOperation::RenameAttribute { from, to }) => {
            let from = fold_ident(from);
            let to = fold_ident(to);
            if let Some(field) = fields.iter_mut().find(|item| item.name == from) {
                field.name = to;
            }
        },
        (
            RawType::Composite { fields, schema, .. },
            AlterTypeOperation::AlterAttributeType { field, type_ref },
        ) => {
            let name = fold_ident(field);
            if let Some(existing) =
                fields.iter_mut().find(|item| item.name == name && !item.dropped)
            {
                let slot = existing.slot;
                *existing = field_from_ref(name, type_ref.clone(), schema);
                existing.slot = slot;
            }
        },
        (_, AlterTypeOperation::SetSchema { schema }) => {
            let folded = fold_ident(schema.as_str());
            match &mut raw {
                RawType::Composite {
                    schema: current, ..
                }
                | RawType::Enum {
                    schema: current, ..
                }
                | RawType::Domain {
                    schema: current, ..
                }
                | RawType::Alias {
                    schema: current, ..
                } => {
                    *current = folded;
                },
            }
        },
        (_, AlterTypeOperation::RenameType { .. }) => {},
        (
            RawType::Enum { labels, .. },
            AlterTypeOperation::AddValue {
                label,
                if_not_exists,
                neighbor,
            },
        ) => apply_add_value(labels, label, *if_not_exists, neighbor.as_ref())?,
        _ => {
            return Err(ContractError::new(format!(
                "ALTER TYPE '{}.{}' is not valid for this type kind",
                stmt.namespace_id, stmt.name
            )));
        },
    }
    let schema = match &raw {
        RawType::Composite { schema, .. }
        | RawType::Enum { schema, .. }
        | RawType::Domain { schema, .. }
        | RawType::Alias { schema, .. } => schema.clone(),
    };
    let name = match &stmt.operation {
        AlterTypeOperation::RenameType { new_name } => fold_ident(new_name),
        _ => stmt.name.clone(),
    };
    let new_key = format!("{schema}.{name}").to_ascii_lowercase();
    if new_key != key && types.contains_key(&new_key) {
        return Err(ContractError::new(format!("type '{new_key}' already exists")));
    }
    types.insert(new_key, raw);
    Ok(())
}

fn apply_domain_alter(
    stmt: &AlterDomainStatement,
    types: &mut BTreeMap<String, RawType>,
) -> Result<(), ContractError> {
    let key = format!("{}.{}", stmt.namespace_id.as_str(), stmt.name).to_ascii_lowercase();
    let mut raw = types.remove(&key).ok_or_else(|| {
        ContractError::new(format!(
            "ALTER DOMAIN on unknown domain '{}.{}'",
            stmt.namespace_id, stmt.name
        ))
    })?;
    let mut target_name = stmt.name.clone();
    match (&mut raw, &stmt.operation) {
        (RawType::Domain { default_expr, .. }, AlterDomainOperation::SetDefault { expr }) => {
            *default_expr = Some(expr.clone());
        },
        (RawType::Domain { default_expr, .. }, AlterDomainOperation::DropDefault) => {
            *default_expr = None;
        },
        (
            RawType::Domain { not_null, .. },
            AlterDomainOperation::SetNotNull | AlterDomainOperation::AddNotNull { .. },
        ) => {
            *not_null = true;
        },
        (RawType::Domain { not_null, .. }, AlterDomainOperation::DropNotNull) => {
            *not_null = false;
        },
        (RawType::Domain { checks, .. }, AlterDomainOperation::AddCheck { clause }) => {
            checks.push(clause.clone());
        },
        (
            RawType::Domain {
                checks, not_null, ..
            },
            AlterDomainOperation::DropConstraint {
                name, if_exists, ..
            },
        ) => {
            let before_len = checks.len();
            checks.retain(|c| !c.name.as_ref().is_some_and(|n| n.eq_ignore_ascii_case(name)));
            if checks.len() == before_len && name.to_ascii_lowercase().contains("not_null") {
                *not_null = false;
            } else if checks.len() == before_len && !*if_exists {
                return Err(ContractError::new(format!(
                    "constraint '{name}' for domain '{}.{}' does not exist",
                    stmt.namespace_id, stmt.name
                )));
            }
        },
        (RawType::Domain { checks, .. }, AlterDomainOperation::RenameConstraint { from, to }) => {
            let Some(check) = checks
                .iter_mut()
                .find(|c| c.name.as_ref().is_some_and(|n| n.eq_ignore_ascii_case(from)))
            else {
                return Err(ContractError::new(format!(
                    "constraint '{from}' for domain '{}.{}' does not exist",
                    stmt.namespace_id, stmt.name
                )));
            };
            check.name = Some(to.clone());
        },
        (RawType::Domain { checks, .. }, AlterDomainOperation::ValidateConstraint { name }) => {
            if let Some(check) = checks
                .iter_mut()
                .find(|c| c.name.as_ref().is_some_and(|n| n.eq_ignore_ascii_case(name)))
            {
                check.validated = true;
            }
        },
        (RawType::Domain { .. }, AlterDomainOperation::OwnerTo { .. }) => {},
        (RawType::Domain { .. }, AlterDomainOperation::RenameTo { new_name }) => {
            target_name = fold_ident(new_name);
        },
        (
            RawType::Domain {
                schema: current, ..
            },
            AlterDomainOperation::SetSchema { schema },
        ) => {
            *current = fold_ident(schema.as_str());
        },
        _ => {
            return Err(ContractError::new(format!(
                "ALTER DOMAIN '{}.{}' is not valid on a non-domain type",
                stmt.namespace_id, stmt.name
            )));
        },
    }
    let schema = match &raw {
        RawType::Domain { schema, .. } => schema.clone(),
        _ => unreachable!(),
    };
    let new_key = format!("{schema}.{target_name}").to_ascii_lowercase();
    if new_key != key && types.contains_key(&new_key) {
        return Err(ContractError::new(format!("domain '{new_key}' already exists")));
    }
    types.insert(new_key, raw);
    Ok(())
}

fn apply_routine_alter(
    stmt: &AlterRoutineStatement,
    routines: &mut BTreeMap<String, ContractRoutine>,
) -> Result<(), ContractError> {
    let key = fold_ident(stmt.routine_id.as_str());
    let mut routine = routines.remove(&key).ok_or_else(|| {
        ContractError::new(format!(
            "ALTER {} on unknown routine '{}'",
            stmt.expected_kind.as_str(),
            stmt.routine_id
        ))
    })?;
    match &stmt.action {
        AlterRoutineAction::RenameTo { new_name } => {
            let folded_name = fold_ident(new_name);
            routine.name = folded_name.clone();
            routine.routine_id =
                RoutineId::from_parts(Some(&SchemaId::new(&routine.schema)), &folded_name);
        },
        AlterRoutineAction::SetSchema { new_namespace_id } => {
            let folded_schema = fold_ident(new_namespace_id.as_str());
            routine.schema = folded_schema.clone();
            routine.routine_id =
                RoutineId::from_parts(Some(&SchemaId::new(&folded_schema)), &routine.name);
        },
        AlterRoutineAction::Options { security, .. } => {
            if let Some(sec) = security {
                routine.security = *sec;
            }
        },
        AlterRoutineAction::OwnerTo { .. } | AlterRoutineAction::DependsOnExtension { .. } => {},
    }
    let new_key = routine.routine_id.as_str().to_string();
    routines.insert(new_key, routine);
    Ok(())
}

fn apply_add_value(
    labels: &mut Vec<String>,
    label: &str,
    if_not_exists: bool,
    neighbor: Option<&EnumValueNeighbor>,
) -> Result<(), ContractError> {
    if labels.iter().any(|existing| existing == label) {
        if if_not_exists {
            return Ok(());
        }
        return Err(ContractError::new(format!("duplicate ENUM label '{label}'")));
    }
    let insert_at =
        match neighbor {
            None => labels.len(),
            Some(EnumValueNeighbor::Before(existing)) => labels
                .iter()
                .position(|item| item == existing)
                .ok_or_else(|| ContractError::new(format!("ENUM label '{existing}' not found")))?,
            Some(EnumValueNeighbor::After(existing)) => {
                labels.iter().position(|item| item == existing).ok_or_else(|| {
                    ContractError::new(format!("ENUM label '{existing}' not found"))
                })? + 1
            },
        };
    labels.insert(insert_at, label.to_string());
    Ok(())
}

fn field_from_ref(name: String, type_ref: TypeReference, current_schema: &str) -> ContractField {
    let (type_name, type_id) = if let Some(data_type) = type_ref.builtin_data_type() {
        (data_type.sql_name(), None)
    } else {
        let schema = type_ref
            .namespace_id
            .as_ref()
            .map(|ns| fold_ident(ns.as_str()))
            .unwrap_or_else(|| current_schema.to_string());
        let type_name = fold_ident(&type_ref.name);
        let id = TypeId::from_parts(Some(&SchemaId::new(&schema)), &type_name);
        (id.to_string(), Some(id))
    };
    ContractField {
        name: fold_ident(&name),
        type_name,
        type_id,
        data_type: type_ref.data_type,
        is_array: type_ref.is_array,
        not_null: type_ref.not_null,
        nonempty: type_ref.nonempty,
        primary_key: false,
        primary_key_ordinal: None,
        has_default: false,
        default_expr: None,
        is_identity: false,
        is_generated: false,
        is_read_only: false,
        param_mode: kalamdb_commons::models::RoutineParameterMode::In,
        slot: 0,
        dropped: false,
    }
}

fn assert_named_type_graphs(types: &BTreeMap<String, ContractType>) -> Result<(), ContractError> {
    let mut nodes = HashMap::new();
    for ty in types.values() {
        let node = match &ty.kind {
            ContractTypeKind::Composite { fields }
            | ContractTypeKind::ImplicitTableRow { fields, .. } => {
                let refs: Vec<kalamdb_commons::LogicalTypeRef> = fields
                    .iter()
                    .filter(|field| !field.dropped)
                    .map(|field| {
                        let inner = if let Some(type_id) = &field.type_id {
                            kalamdb_commons::LogicalTypeRef::named(type_id.clone())
                        } else {
                            kalamdb_commons::LogicalTypeRef::from_builtin(
                                field.data_type.unwrap_or(kalamdb_commons::KalamDataType::Text),
                            )
                        };
                        if field.is_array {
                            kalamdb_commons::LogicalTypeRef::list(inner, true)
                        } else {
                            inner
                        }
                    })
                    .collect();
                TypeGraphNode::from_type_refs(&refs)
            },
            ContractTypeKind::RowAlias { source } => TypeGraphNode {
                children: vec![source.clone()],
                field_count: 1,
            },
            ContractTypeKind::Domain { base_type, .. } => {
                let children = base_type.type_id.iter().cloned().collect();
                TypeGraphNode {
                    children,
                    field_count: 1,
                }
            },
            _ => TypeGraphNode::default(),
        };
        nodes.insert(ty.type_id.clone(), node);
    }
    for ty in types.values() {
        assert_finite_type_graph(&ty.type_id, &nodes)
            .map_err(|error| ContractError::new(error.message))?;
    }
    Ok(())
}

fn resolve_snapshot(
    schemas: BTreeSet<String>,
    tables: BTreeMap<String, RawTable>,
    types: BTreeMap<String, RawType>,
    topics: BTreeMap<String, RawTopic>,
    routines: BTreeMap<String, ContractRoutine>,
    triggers: BTreeMap<String, ContractTrigger>,
    table_alias: HashMap<String, TypeId>,
    extra_type_comments: HashMap<String, Option<String>>,
) -> Result<ContractSnapshot, ContractError> {
    for table_id in tables.keys() {
        if types.contains_key(table_id) {
            return Err(ContractError::new(format!(
                "type '{table_id}' collides with implicit table row type"
            )));
        }
        if topics.contains_key(table_id) {
            return Err(ContractError::new(format!(
                "topic '{table_id}' collides with implicit table row type"
            )));
        }
    }
    for type_id in types.keys() {
        if topics.contains_key(type_id) {
            return Err(ContractError::new(format!(
                "type '{type_id}' collides with topic payload type"
            )));
        }
    }

    let mut kind_map: HashMap<String, (ContractTypeKind, Option<DataType>)> = HashMap::new();
    let mut snapshot_types = BTreeMap::new();
    let mut snapshot_tables = BTreeMap::new();
    let mut type_comments: HashMap<String, Option<String>> = HashMap::new();

    for (table_id, table) in &tables {
        let mut pk_fields: Vec<&ContractField> =
            table.fields.iter().filter(|f| !f.dropped && f.primary_key).collect();
        pk_fields.sort_by_key(|f| f.primary_key_ordinal.unwrap_or(u16::MAX));
        let primary_key: Vec<String> = pk_fields.into_iter().map(|f| f.name.clone()).collect();
        snapshot_tables.insert(
            table_id.clone(),
            ContractTable {
                table_id: table_id.clone(),
                schema: table.schema.clone(),
                name: table.name.clone(),
                kind: table.kind,
                row_type_id: TypeId::new(table_id.clone()),
                row_alias_id: table_alias.get(table_id).cloned(),
                primary_key,
                fields: table.fields.clone(),
            },
        );
        kind_map.insert(
            table_id.clone(),
            (
                ContractTypeKind::ImplicitTableRow {
                    table_id: table_id.clone(),
                    fields: table.fields.clone(),
                },
                None,
            ),
        );
        type_comments
            .insert(table_id.clone(), extra_type_comments.get(table_id).cloned().flatten());
    }

    for (type_id, raw) in &types {
        let kind = match raw {
            RawType::Composite { fields, .. } => ContractTypeKind::Composite {
                fields: fields.clone(),
            },
            RawType::Enum { labels, .. } => ContractTypeKind::Enum {
                labels: labels.clone(),
            },
            RawType::Domain {
                base_type,
                collation,
                default_expr,
                not_null,
                checks,
                ..
            } => ContractTypeKind::Domain {
                base_type: base_type.clone(),
                collation: collation.clone(),
                default_expr: default_expr.clone(),
                not_null: *not_null,
                checks: checks.clone(),
            },
            RawType::Alias { table_id, .. } => {
                if !snapshot_tables.contains_key(table_id) {
                    return Err(ContractError::new(format!(
                        "row alias '{type_id}' references missing table '{table_id}'"
                    )));
                }
                ContractTypeKind::RowAlias {
                    source: TypeId::new(table_id.clone()),
                }
            },
        };
        kind_map.insert(type_id.clone(), (kind, None));
        type_comments.insert(type_id.clone(), raw_type_comment(raw));
    }

    for (topic_id, topic) in &topics {
        for source in &topic.sources {
            if !snapshot_tables.contains_key(source) {
                return Err(ContractError::new(format!(
                    "topic '{topic_id}' source '{source}' is not a table"
                )));
            }
        }
        kind_map.insert(
            topic_id.clone(),
            (
                ContractTypeKind::TopicPayload {
                    topic_id: topic_id.clone(),
                    sources: topic.sources.iter().cloned().collect(),
                },
                None,
            ),
        );
        type_comments
            .insert(topic_id.clone(), extra_type_comments.get(topic_id).cloned().flatten());
    }

    for type_id in kind_map.keys().cloned().collect::<Vec<_>>() {
        let mut visiting = Vec::new();
        let type_ref = TypeReference {
            namespace_id: None,
            name: type_id.clone(),
            data_type: None,
            syntactic_modifier: None,
            is_array: false,
            not_null: true,
            nonempty: false,
        };
        let arrow = resolve_arrow_type(&type_ref, &kind_map, &mut visiting)?;
        if let Some(entry) = kind_map.get_mut(&type_id) {
            entry.1 = Some(arrow);
        }
    }

    for (type_id, (kind, arrow)) in &kind_map {
        let (schema, name) = split_id(type_id);
        snapshot_types.insert(
            type_id.clone(),
            ContractType {
                type_id: TypeId::new(type_id.clone()),
                schema,
                name,
                kind: kind.clone(),
                arrow: arrow.clone().ok_or_else(|| {
                    ContractError::new(format!("failed to resolve Arrow type for '{type_id}'"))
                })?,
                comment: type_comments.get(type_id).cloned().flatten(),
            },
        );
    }

    for routine in routines.values() {
        for field in routine
            .parameters
            .iter()
            .chain(routine.return_type.iter())
            .chain(routine.returns_table.iter())
        {
            if let Some(type_id) = &field.type_id {
                if !kind_map.contains_key(type_id.as_str()) {
                    return Err(ContractError::new(format!(
                        "unknown type '{}' in procedure '{}'",
                        type_id, routine.routine_id
                    )));
                }
            }
        }
    }

    assert_named_type_graphs(&snapshot_types)?;

    Ok(ContractSnapshot {
        schemas,
        tables: snapshot_tables,
        types: snapshot_types,
        routines,
        triggers,
    })
}

fn split_id(id: &str) -> (String, String) {
    match id.rsplit_once('.') {
        Some((schema, name)) => (schema.to_string(), name.to_string()),
        None => (String::new(), id.to_string()),
    }
}

fn fold_ident(value: &str) -> String {
    value.trim().trim_matches('"').to_ascii_lowercase()
}

fn starts_ci(sql: &str, prefix: &str) -> bool {
    let sql = sql.trim_start();
    sql.len() >= prefix.len()
        && sql.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

fn err(path: &str) -> impl Fn(String) -> ContractError + '_ {
    move |message| ContractError::new(format!("{path}: {message}"))
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;

    use super::*;
    use crate::contracts::{canonical_contract_hash, diff_contracts};

    #[test]
    fn search_path_and_use_canonicalize() {
        let via_search = compile_contract_sql(
            "SET search_path TO chat; CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT \
             NULL);",
            "public",
        )
        .unwrap();
        let via_use = compile_contract_sql(
            "USE chat; CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL);",
            "public",
        )
        .unwrap();
        assert_eq!(canonical_contract_hash(&via_search), canonical_contract_hash(&via_use));
        assert!(via_search.types.contains_key("chat.users"));
        assert!(matches!(
            via_search.types["chat.users"].kind,
            ContractTypeKind::ImplicitTableRow { .. }
        ));
    }

    #[test]
    fn multi_file_order_independent() {
        let type_sql = "CREATE SCHEMA chat; CREATE TYPE chat.address AS (city TEXT, country TEXT);";
        let table_sql =
            "CREATE TABLE chat.customers (id BIGINT PRIMARY KEY, address chat.address);";
        let a = compile_contract(
            &[
                ContractSource {
                    path: "a.sql",
                    sql: table_sql,
                },
                ContractSource {
                    path: "b.sql",
                    sql: type_sql,
                },
            ],
            "public",
        )
        .unwrap();
        let b = compile_contract(
            &[
                ContractSource {
                    path: "b.sql",
                    sql: type_sql,
                },
                ContractSource {
                    path: "a.sql",
                    sql: table_sql,
                },
            ],
            "public",
        )
        .unwrap();
        assert_eq!(canonical_contract_hash(&a), canonical_contract_hash(&b));
        assert!(matches!(a.types["chat.address"].arrow, DataType::Struct(_)));
        assert!(matches!(a.types["chat.customers"].arrow, DataType::Struct(_)));
    }

    #[test]
    fn row_alias_does_not_copy_fields() {
        let snapshot = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TABLE chat.users (
               id BIGINT PRIMARY KEY,
               first_name TEXT NOT NULL
             ) ROW TYPE chat.user;
             CREATE TYPE chat.person FROM TABLE chat.users;",
            "public",
        );
        assert!(snapshot.is_err(), "FROM TABLE must fail in PostgreSQL 18");

        let snapshot = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TABLE chat.users (
               id BIGINT PRIMARY KEY,
               first_name TEXT NOT NULL
             ) ROW TYPE chat.user;",
            "public",
        )
        .unwrap();
        match &snapshot.types["chat.user"].kind {
            ContractTypeKind::RowAlias { source } => {
                assert_eq!(source.as_str(), "chat.users");
            },
            other => panic!("expected alias, got {other:?}"),
        }
        assert!(matches!(snapshot.types["chat.user"].arrow, DataType::Struct(_)));
    }

    #[test]
    fn arrays_resolve_to_list() {
        let snapshot = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TYPE chat.recipient_result AS (user_id TEXT);
             CREATE TYPE chat.send_message_result AS (
               recipients chat.recipient_result[]
             );",
            "public",
        )
        .unwrap();
        assert!(matches!(snapshot.types["chat.send_message_result"].arrow, DataType::Struct(_)));
        let DataType::Struct(fields) = &snapshot.types["chat.send_message_result"].arrow else {
            panic!("struct");
        };
        assert!(matches!(fields[0].data_type(), DataType::List(_)));
    }

    #[test]
    fn comments_and_formatting_do_not_change_hash() {
        let compact = compile_contract_sql(
            "CREATE SCHEMA chat; CREATE TYPE chat.address AS (city TEXT, country TEXT);",
            "public",
        )
        .unwrap();
        let pretty = compile_contract_sql(
            "-- addresses\nCREATE SCHEMA chat;\n\nCREATE TYPE chat.address AS (\n  city TEXT,\n  \
             country TEXT\n);",
            "public",
        )
        .unwrap();
        assert_eq!(canonical_contract_hash(&compact), canonical_contract_hash(&pretty));
    }

    #[test]
    fn cycles_and_missing_refs_fail() {
        let cycle =
            compile_contract_sql("CREATE TYPE a AS (b b); CREATE TYPE b AS (a a);", "public")
                .unwrap_err();
        assert!(cycle.message.contains("cycle"));

        let missing = compile_contract_sql(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, addr missing.address);",
            "public",
        )
        .unwrap_err();
        assert!(missing.message.contains("unknown type"));
    }

    #[test]
    fn table_kind_follows_create_and_using_kalamdb() {
        let snapshot = compile_contract_sql(
            "CREATE USER TABLE chat.todos (id TEXT PRIMARY KEY);
             CREATE STREAM TABLE chat.events (id BIGINT PRIMARY KEY);
             CREATE TABLE chat.messages (id TEXT PRIMARY KEY) USING kalamdb WITH (type = 'user');",
            "public",
        )
        .unwrap();
        assert_eq!(snapshot.tables["chat.todos"].kind, ContractTableKind::User);
        assert_eq!(snapshot.tables["chat.events"].kind, ContractTableKind::Stream);
        assert_eq!(snapshot.tables["chat.messages"].kind, ContractTableKind::User);
    }

    #[test]
    fn collision_with_implicit_row_type_fails() {
        let err = compile_contract_sql(
            "CREATE TABLE chat.users (id BIGINT PRIMARY KEY);
             CREATE TYPE chat.users AS (id TEXT);",
            "public",
        )
        .unwrap_err();
        assert!(err.message.contains("collides") || err.message.contains("duplicate"));
    }

    #[test]
    fn diff_includes_type_evolution_security_and_grants() {
        let before = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TYPE chat.address AS (city TEXT);
             CREATE FUNCTION chat.get_user(id TEXT)
             RETURNS chat.address
             LANGUAGE SQL
             SECURITY INVOKER
             AS $$ SELECT 1; $$;
             GRANT EXECUTE ON FUNCTION chat.get_user TO PUBLIC;",
            "public",
        )
        .unwrap();
        let after = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TYPE chat.address AS (city TEXT, country TEXT);
             CREATE FUNCTION chat.get_user(id TEXT)
             RETURNS chat.address
             LANGUAGE SQL
             SECURITY DEFINER
             AS $$ SELECT 1; $$;
             GRANT EXECUTE ON FUNCTION chat.get_user TO user;",
            "public",
        )
        .unwrap();
        let diff = diff_contracts(&before, &after);
        let joined = diff.statements.join("\n");
        assert!(joined.contains("ALTER TYPE chat.address ADD ATTRIBUTE country TEXT"));
        assert!(joined.contains("SECURITY DEFINER"));
        assert!(joined.contains("REVOKE EXECUTE ON FUNCTION chat.get_user FROM PUBLIC"));
        assert!(joined.contains("GRANT EXECUTE ON FUNCTION chat.get_user TO user"));
    }

    #[test]
    fn compile_ingests_create_trigger() {
        let snapshot = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE PROCEDURE chat.on_message(payload JSON);
             CREATE TRIGGER chat.process_message
               ON TOPIC chat.ai_inbox
               EXECUTE PROCEDURE chat.on_message(PAYLOAD)
               WITH (principal = 'system', start = 'latest', retries = 5, retry_backoff = '1s', \
             concurrency = 1);",
            "public",
        )
        .unwrap();
        let trigger = snapshot.triggers.get("chat.process_message").expect("trigger");
        assert_eq!(trigger.topic_id, "chat.ai_inbox");
        assert_eq!(trigger.routine_id, "chat.on_message");
        assert_eq!(trigger.principal, "system");
        assert_eq!(trigger.start_from, "latest");
        assert_eq!(trigger.retries, 5);
        assert_eq!(trigger.retry_backoff_ms, 1000);
        assert_eq!(trigger.concurrency, 1);
    }

    #[test]
    fn topic_sources_become_payload_type() {
        let snapshot = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TABLE chat.messages (id BIGINT PRIMARY KEY, body TEXT NOT NULL);
             CREATE TABLE chat.direct_messages (id BIGINT PRIMARY KEY, body TEXT NOT NULL);
             CREATE TOPIC chat.ai_inbox;
             ALTER TOPIC chat.ai_inbox ADD SOURCE chat.messages ON INSERT;
             ALTER TOPIC chat.ai_inbox ADD SOURCE chat.direct_messages ON INSERT;
             CREATE FUNCTION chat.on_message(payload chat.ai_inbox NOT NULL)
             RETURNS chat.ai_inbox;",
            "public",
        )
        .unwrap();
        match &snapshot.types["chat.ai_inbox"].kind {
            ContractTypeKind::TopicPayload { topic_id, sources } => {
                assert_eq!(topic_id, "chat.ai_inbox");
                assert_eq!(
                    sources,
                    &vec![
                        "chat.direct_messages".to_string(),
                        "chat.messages".to_string()
                    ]
                );
            },
            other => panic!("expected topic payload, got {other:?}"),
        }
        assert_eq!(
            snapshot.routines["chat.on_message"].parameters[0]
                .type_id
                .as_ref()
                .map(|id| id.as_str()),
            Some("chat.ai_inbox")
        );
        assert_eq!(
            snapshot.routines["chat.on_message"]
                .return_type
                .as_ref()
                .and_then(|field| field.type_id.as_ref())
                .map(|id| id.as_str()),
            Some("chat.ai_inbox")
        );
        assert!(matches!(snapshot.types["chat.ai_inbox"].arrow, DataType::Utf8));
    }

    #[test]
    fn topic_source_must_be_a_table() {
        let err = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TOPIC chat.ai_inbox;
             ALTER TOPIC chat.ai_inbox ADD SOURCE chat.missing ON INSERT;",
            "public",
        )
        .unwrap_err();
        assert!(err.message.contains("not a table"), "{err}");
    }

    #[test]
    fn topic_name_cannot_collide_with_table_or_type() {
        let table_collision = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TABLE chat.ai_inbox (id BIGINT PRIMARY KEY);
             CREATE TOPIC chat.ai_inbox;",
            "public",
        )
        .unwrap_err();
        assert!(table_collision.message.contains("collides"), "{table_collision}");

        let type_collision = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TYPE chat.ai_inbox AS ENUM ('a');
             CREATE TOPIC chat.ai_inbox;",
            "public",
        )
        .unwrap_err();
        assert!(type_collision.message.contains("collides"), "{type_collision}");
    }

    #[test]
    fn create_comments_are_kept_but_do_not_change_hash() {
        let without = compile_contract_sql(
            "CREATE SCHEMA chat; CREATE TYPE chat.address AS (city TEXT);",
            "public",
        )
        .unwrap();
        let with = compile_contract_sql(
            "CREATE SCHEMA chat; CREATE TYPE chat.address AS (city TEXT); COMMENT ON TYPE \
             chat.address IS 'Postal address';",
            "public",
        )
        .unwrap();
        assert_eq!(canonical_contract_hash(&without), canonical_contract_hash(&with));
        assert!(without.types["chat.address"].comment.is_none());
        assert_eq!(with.types["chat.address"].comment.as_deref(), Some("Postal address"));
    }

    #[test]
    fn comment_on_and_or_replace_preserve_docs() {
        let snapshot = compile_contract_sql(
            "CREATE SCHEMA api;
             CREATE TYPE api.point AS (x INT, y INT);
             CREATE FUNCTION api.health() RETURNS TEXT;
             COMMENT ON FUNCTION api.health IS 'Liveness probe';
             CREATE OR REPLACE FUNCTION api.health() RETURNS TEXT LANGUAGE JAVASCRIPT AS $$ return \
             \"ok\"; $$;
             COMMENT ON TYPE api.point IS '2D point';
             COMMENT ON FUNCTION api.health IS 'HTTP liveness';",
            "public",
        )
        .unwrap();
        assert_eq!(snapshot.types["api.point"].comment.as_deref(), Some("2D point"));
        assert_eq!(snapshot.routines["api.health"].comment.as_deref(), Some("HTTP liveness"));
        assert_eq!(snapshot.routines["api.health"].language.as_deref(), Some("JAVASCRIPT"));
    }

    #[test]
    fn comment_only_diff_emits_comment_on() {
        let before = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TYPE chat.address AS (city TEXT);
             CREATE FUNCTION chat.ping() RETURNS TEXT LANGUAGE JAVASCRIPT AS $$ return \"ok\"; $$;",
            "public",
        )
        .unwrap();
        let after = compile_contract_sql(
            "CREATE SCHEMA chat;
             CREATE TYPE chat.address AS (city TEXT);
             COMMENT ON TYPE chat.address IS 'Postal address';
             CREATE FUNCTION chat.ping() RETURNS TEXT LANGUAGE JAVASCRIPT AS $$ return \"ok\"; $$;
             COMMENT ON FUNCTION chat.ping IS 'Liveness probe';",
            "public",
        )
        .unwrap();
        let joined = diff_contracts(&before, &after).statements.join("\n");
        assert!(joined.contains("COMMENT ON TYPE chat.address IS 'Postal address'"), "{joined}");
        assert!(joined.contains("COMMENT ON FUNCTION chat.ping IS 'Liveness probe'"), "{joined}");
        assert!(!joined.contains("CREATE TYPE"), "{joined}");
        assert!(!joined.contains("CREATE OR REPLACE FUNCTION"), "{joined}");
    }

    #[test]
    fn alter_type_add_value_compiles_into_enum_labels() {
        let snapshot = compile_contract_sql(
            "CREATE SCHEMA app;
             CREATE TYPE app.status AS ENUM ('active', 'blocked');
             ALTER TYPE app.status ADD VALUE 'archived';
             ALTER TYPE app.status ADD VALUE 'pending' BEFORE 'active';",
            "public",
        )
        .unwrap();
        match &snapshot.types["app.status"].kind {
            ContractTypeKind::Enum { labels } => {
                assert_eq!(
                    labels,
                    &vec![
                        "pending".to_string(),
                        "active".into(),
                        "blocked".into(),
                        "archived".into()
                    ]
                );
            },
            other => panic!("expected enum, got {other:?}"),
        }
    }

    #[test]
    fn enum_label_growth_diffs_to_add_value() {
        let before = compile_contract_sql(
            "CREATE SCHEMA app; CREATE TYPE app.status AS ENUM ('active', 'blocked');",
            "public",
        )
        .unwrap();
        let after = compile_contract_sql(
            "CREATE SCHEMA app; CREATE TYPE app.status AS ENUM ('pending', 'active', 'blocked', \
             'archived');",
            "public",
        )
        .unwrap();
        let joined = diff_contracts(&before, &after).statements.join("\n");
        assert!(
            joined.contains("ALTER TYPE app.status ADD VALUE 'pending' BEFORE 'active'"),
            "{joined}"
        );
        assert!(
            joined.contains("ALTER TYPE app.status ADD VALUE 'archived' AFTER 'blocked'"),
            "{joined}"
        );
        assert!(!joined.contains("DROP TYPE"), "{joined}");
    }

    #[test]
    fn t003_t004_extended_metadata_overloads_cardinality_and_scoped_hashes() {
        use crate::contracts::{scoped_contract_hashes, RoutineCardinality};

        let sql_v1 = r#"
CREATE SCHEMA school;
CREATE TYPE school.role_kind AS ENUM ('owner', 'teacher', 'parent', 'student');
CREATE DOMAIN school.non_empty_code AS TEXT NOT NULL CHECK (VALUE <> '');
CREATE TABLE school.enrollments (
  enrollment_id TEXT PRIMARY KEY,
  seq_no BIGINT GENERATED ALWAYS AS IDENTITY,
  display_code TEXT GENERATED ALWAYS AS (enrollment_id) STORED,
  role school.role_kind NOT NULL DEFAULT 'student',
  tuition NUMERIC(12, 2) NOT NULL DEFAULT 0.00
) WITH (TYPE = 'SHARED');
CREATE PROCEDURE school.ping();
CREATE FUNCTION school.book_slot(
  IN lesson_id BIGINT NOT NULL,
  IN note TEXT DEFAULT 'standard',
  VARIADIC tags TEXT[]
) RETURNS BOOLEAN;
CREATE FUNCTION school.book_slot(
  IN lesson_code TEXT NOT NULL
) RETURNS BOOLEAN;
CREATE FUNCTION school.list_enrollments(IN school_id TEXT NOT NULL)
RETURNS SETOF school.enrollments;
CREATE FUNCTION school.summary(IN school_id TEXT NOT NULL)
RETURNS TABLE (enrollment_id TEXT, tuition NUMERIC(12, 2));
"#;
        let snap1 = compile_contract_sql(sql_v1, "public").unwrap();
        let table = &snap1.tables["school.enrollments"];
        assert_eq!(table.primary_key, vec!["enrollment_id"]);
        assert_eq!(
            table.ordered_key_fields().iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            vec!["enrollment_id"]
        );
        let seq_field = table.fields.iter().find(|f| f.name == "seq_no").unwrap();
        assert!(seq_field.is_identity && seq_field.is_read_only && seq_field.has_default);
        let gen_field = table.fields.iter().find(|f| f.name == "display_code").unwrap();
        assert!(gen_field.is_generated && gen_field.is_read_only);
        let role_field = table.fields.iter().find(|f| f.name == "role").unwrap();
        assert!(role_field.has_default);
        assert_eq!(role_field.default_expr.as_deref(), Some("'student'"));

        // Required insert fields exclude defaults, identity, and generated columns
        let required: Vec<&str> =
            table.required_insert_fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(required, vec!["enrollment_id"]);

        // Patchable fields exclude primary key and read-only columns
        let patchable: Vec<&str> =
            table.patchable_fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(patchable, vec!["role", "tuition"]);

        // Routine cardinalities and overloads
        assert_eq!(snap1.routines["school.ping"].cardinality, RoutineCardinality::Void);
        assert_eq!(snap1.routines["school.book_slot"].cardinality, RoutineCardinality::Scalar);
        assert!(
            snap1.routines.contains_key("school.book_slot(text)"),
            "overloaded signature must coexist"
        );
        assert_eq!(
            snap1.routines["school.list_enrollments"].cardinality,
            RoutineCardinality::SetOf
        );
        assert_eq!(snap1.routines["school.summary"].cardinality, RoutineCardinality::Table);
        assert_eq!(snap1.routines["school.summary"].returns_table.len(), 2);

        // Scoped hashes: adding an unrelated table/routine does not invalidate existing scoped
        // hashes
        let hashes_v1 = scoped_contract_hashes(&snap1);
        let sql_v2 = format!(
            "{sql_v1}\nCREATE TABLE school.audit_logs (id TEXT PRIMARY KEY);\nCREATE PROCEDURE \
             school.noop();"
        );
        let snap2 = compile_contract_sql(&sql_v2, "public").unwrap();
        let hashes_v2 = scoped_contract_hashes(&snap2);
        assert_ne!(hashes_v1.contract_hash, hashes_v2.contract_hash);
        assert_eq!(hashes_v1.tables["school.enrollments"], hashes_v2.tables["school.enrollments"]);
        assert_eq!(hashes_v1.routines["school.book_slot"], hashes_v2.routines["school.book_slot"]);
    }
}
