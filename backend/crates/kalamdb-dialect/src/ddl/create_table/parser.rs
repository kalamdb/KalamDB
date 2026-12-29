use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::Arc,
};

use arrow::datatypes::{DataType, Field, Schema};
use kalamdb_commons::{
    constants::SystemColumnNames,
    conversions::{with_character_maximum_length, with_kalam_data_type_metadata},
    models::{
        datatypes::{KalamDataType, ToArrowType},
        SchemaId, StorageId, TableName,
    },
    schemas::{policy::FlushPolicy, ColumnDefault, TableCompression, TableType},
};
use once_cell::sync::Lazy;
use regex::Regex;
use sqlparser::{
    ast::{ColumnOption, CreateTable, ObjectNamePart, Statement, TableConstraint},
    tokenizer::Token,
};

use super::types::CreateTableStatement;
use crate::{
    compatibility::{character_maximum_length, map_sql_type_to_kalam, sql_type_to_type_reference},
    ddl::column_default::expr_to_column_default,
    parser::{
        utils::{format_span, sql_tokens::SqlTokens},
        KalamParser,
    },
    validation::validate_column_name,
};

static RE_STORAGE_ID: Lazy<Regex> = Lazy::new(|| Regex::new(r"^[a-zA-Z0-9_-]+$").unwrap());
static CREATE_USER_TABLE_PREFIX_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?i)^\s*CREATE\s+USER\s+TABLE\b").unwrap());
static CREATE_TYPED_PREFIX_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?i)^\s*CREATE\s+(SHARED|STREAM)\s+TABLE").unwrap());

fn object_name_ident(part: &ObjectNamePart) -> Result<&str, String> {
    match part {
        ObjectNamePart::Identifier(ident) if !ident.value.is_empty() => Ok(ident.value.as_str()),
        _ => Err("Invalid table name format. Expected 'table_name' or 'namespace.table_name'"
            .to_string()),
    }
}

impl CreateTableStatement {
    /// Parse a SQL statement into a CreateTableStatement
    pub fn parse(sql: &str, default_namespace: &SchemaId) -> Result<Self, String> {
        crate::ddl::reject_access_level_sql(sql)?;
        if CREATE_USER_TABLE_PREFIX_RE.is_match(sql) {
            return Err("CREATE USER TABLE syntax is no longer supported; use CREATE TABLE ... \
                        WITH (TYPE = 'USER')"
                .to_string());
        }
        let (normalized_sql, create_prefix_table_type) = normalize_create_table_sql(sql);

        let mut statements =
            KalamParser::parse(normalized_sql.as_ref()).map_err(|e| e.to_string())?;
        if statements.len() != 1 {
            return Err("Expected exactly one statement".to_string());
        }
        let statement = statements.remove(0);

        match statement {
            Statement::CreateTable(CreateTable {
                name,
                columns,
                constraints,
                table_options,
                if_not_exists,
                ..
            }) => {
                // 1. Parse table name and namespace
                let (namespace_id, table_name) = if name.0.len() == 1 {
                    (default_namespace.clone(), TableName::from(object_name_ident(&name.0[0])?))
                } else if name.0.len() == 2 {
                    (
                        SchemaId::from(object_name_ident(&name.0[0])?),
                        TableName::from(object_name_ident(&name.0[1])?),
                    )
                } else {
                    return Err("Invalid table name format. Expected 'table_name' or \
                                'namespace.table_name'"
                        .to_string());
                };

                // Validate names using shared commons rules.
                if let Err(error) = SchemaId::try_parse_reference(namespace_id.as_str()) {
                    let span = name.0.first().and_then(|part| match part {
                        ObjectNamePart::Identifier(ident) => Some(ident.span),
                        _ => None,
                    });
                    let location = span.map(format_span);
                    return Err(format!(
                        "Invalid namespace name '{}': {}{}",
                        namespace_id,
                        error,
                        location.as_deref().map(|s| format!(" ({s})")).unwrap_or_default()
                    ));
                }
                if let Err(error) = TableName::try_new(table_name.as_str()) {
                    let span = name.0.last().and_then(|part| match part {
                        ObjectNamePart::Identifier(ident) => Some(ident.span),
                        _ => None,
                    });
                    let location = span.map(format_span);
                    return Err(format!(
                        "Invalid table name '{}': {}{}",
                        table_name,
                        error,
                        location.as_deref().map(|s| format!(" ({s})")).unwrap_or_default()
                    ));
                }

                // 2. Parse options (TYPE, STORAGE, FLUSH_POLICY, etc.)
                let mut table_type = create_prefix_table_type.unwrap_or(TableType::Shared);
                let mut storage_id = None;
                let mut use_user_storage = false;
                let mut flush_policy = None;
                let mut deleted_retention_hours = None;
                let mut ttl_seconds = None;
                let mut compression = None;
                let mut eviction_strategy = None;
                let mut max_stream_size_bytes = None;

                // Handle options (was with_options)
                let options_vec = match table_options {
                    sqlparser::ast::CreateTableOptions::With(opts) => opts,
                    sqlparser::ast::CreateTableOptions::Options(opts) => opts,
                    _ => vec![],
                };

                for option in options_vec {
                    if let sqlparser::ast::SqlOption::KeyValue { key, value } = option {
                        let key_str = key.value.to_uppercase();
                        let value_str = value.to_string().replace('\'', ""); // Remove quotes

                        match key_str.as_str() {
                            "TYPE" => {
                                let requested_type = TableType::from_str_opt(&value_str)
                                    .ok_or_else(|| {
                                        format!(
                                            "Invalid TYPE option '{}'. Supported: USER, SHARED, \
                                             STREAM",
                                            value_str
                                        )
                                    })?;

                                if let Some(prefix_type) = create_prefix_table_type {
                                    if requested_type != prefix_type {
                                        return Err(format!(
                                            "Conflicting table type definitions: CREATE {:?} \
                                             TABLE vs TYPE option {:?}",
                                            prefix_type, requested_type
                                        ));
                                    }
                                }

                                table_type = requested_type;
                            },
                            "STORAGE_ID" => {
                                if !RE_STORAGE_ID.is_match(&value_str) {
                                    return Err(format!(
                                        "Invalid STORAGE_ID '{}'. Only alphanumeric, underscore, \
                                         and hyphen allowed.",
                                        value_str
                                    ));
                                }
                                storage_id = Some(StorageId::from(value_str));
                            },
                            "USE_USER_STORAGE" => {
                                use_user_storage = value_str.to_uppercase() == "TRUE";
                            },
                            "FLUSH_POLICY" => {
                                // Format: "rows:1000" or "interval:60" or "rows:1000,interval:60"
                                let mut rows = 0;
                                let mut interval = 0;

                                for part in value_str.split(',') {
                                    let mut kv = part.splitn(2, ':');
                                    let key = kv.next();
                                    let value = kv.next();
                                    if key.is_none() || value.is_none() {
                                        return Err(format!(
                                            "Invalid FLUSH_POLICY format '{}'. Expected \
                                             'key:value'",
                                            part
                                        ));
                                    }
                                    match key.unwrap().to_uppercase().as_str() {
                                        "ROWS" => {
                                            rows = value
                                                .unwrap()
                                                .parse()
                                                .map_err(|_| "Invalid row limit in FLUSH_POLICY")?;
                                        },
                                        "INTERVAL" => {
                                            interval = value
                                                .unwrap()
                                                .parse()
                                                .map_err(|_| "Invalid interval in FLUSH_POLICY")?;
                                        },
                                        _ => {
                                            return Err(format!(
                                                "Unknown FLUSH_POLICY key '{}'",
                                                key.unwrap()
                                            ));
                                        },
                                    }
                                }

                                let policy = if rows > 0 && interval > 0 {
                                    FlushPolicy::Combined {
                                        row_limit: rows,
                                        interval_seconds: interval,
                                    }
                                } else if rows > 0 {
                                    FlushPolicy::RowLimit { row_limit: rows }
                                } else if interval > 0 {
                                    FlushPolicy::TimeInterval {
                                        interval_seconds: interval,
                                    }
                                } else {
                                    return Err("FLUSH_POLICY must specify 'rows' or 'interval' \
                                                > 0"
                                    .to_string());
                                };

                                // Validate policy immediately
                                policy.validate()?;
                                flush_policy = Some(policy);
                            },
                            "DELETED_RETENTION_HOURS" => {
                                let hours: u32 = value_str
                                    .parse()
                                    .map_err(|_| "Invalid DELETED_RETENTION_HOURS")?;
                                deleted_retention_hours = Some(hours);
                            },
                            "TTL_SECONDS" => {
                                let seconds: u64 =
                                    value_str.parse().map_err(|_| "Invalid TTL_SECONDS")?;
                                ttl_seconds = Some(seconds);
                            },
                            "ACCESS_LEVEL" => {
                                return Err(crate::ddl::ACCESS_LEVEL_UNSUPPORTED.to_string());
                            },
                            "COMPRESSION" => {
                                compression = Some(parse_compression_option(&value_str)?);
                            },
                            "EVICTION_STRATEGY" => {
                                eviction_strategy =
                                    Some(parse_eviction_strategy_option(&value_str)?);
                            },
                            "MAX_STREAM_SIZE_BYTES" => {
                                let bytes: u64 = value_str
                                    .parse()
                                    .map_err(|_| "Invalid MAX_STREAM_SIZE_BYTES")?;
                                max_stream_size_bytes = Some(bytes);
                            },
                            _ => return Err(format!("Unknown table option '{}'", key_str)),
                        }
                    }
                }

                // 3. Validate options based on table type
                if table_type == TableType::Stream && ttl_seconds.is_none() {
                    return Err("STREAM tables must specify 'TTL_SECONDS'".to_string());
                }
                if table_type != TableType::Stream && ttl_seconds.is_some() {
                    return Err("TTL_SECONDS is only supported for STREAM tables".to_string());
                }
                if table_type == TableType::Stream && storage_id.is_some() {
                    return Err(
                        "STORAGE_ID is only supported for USER and SHARED tables".to_string()
                    );
                }
                if table_type == TableType::Stream && flush_policy.is_some() {
                    return Err(
                        "FLUSH_POLICY is only supported for USER and SHARED tables".to_string()
                    );
                }
                if table_type == TableType::Stream && compression.is_some() {
                    return Err(
                        "COMPRESSION is only supported for USER and SHARED tables".to_string()
                    );
                }
                if table_type != TableType::User && use_user_storage {
                    return Err("USE_USER_STORAGE is only supported for USER tables".to_string());
                }
                if table_type != TableType::Stream && eviction_strategy.is_some() {
                    return Err("EVICTION_STRATEGY is only supported for STREAM tables".to_string());
                }
                if table_type != TableType::Stream && max_stream_size_bytes.is_some() {
                    return Err(
                        "MAX_STREAM_SIZE_BYTES is only supported for STREAM tables".to_string()
                    );
                }

                // 4. Parse columns and constraints
                let mut arrow_fields = Vec::new();
                let mut column_defaults = HashMap::new();
                let mut column_type_refs = HashMap::new();
                let mut primary_key_columns = Vec::new();

                // Check table constraints for PRIMARY KEY
                for constraint in constraints {
                    match constraint {
                        TableConstraint::PrimaryKey(pk) => {
                            if !primary_key_columns.is_empty() {
                                return Err("Multiple PRIMARY KEY definitions found".to_string());
                            }
                            if pk.columns.is_empty() {
                                return Err("PRIMARY KEY requires a column".to_string());
                            }
                            if pk.columns.len() > 1
                                && !matches!(table_type, TableType::User | TableType::Shared)
                            {
                                return Err(
                                    "Composite PRIMARY KEY requires a USER or SHARED table"
                                        .to_string(),
                                );
                            }
                            for key in pk.columns {
                                let sqlparser::ast::Expr::Identifier(ident) = &key.column.expr
                                else {
                                    return Err("Complex expressions in PRIMARY KEY not supported"
                                        .to_string());
                                };
                                primary_key_columns.push(ident.value.clone());
                            }
                        },
                        TableConstraint::Check(_) => {
                            return Err("CHECK constraints are not enforced. Use a named ENUM for allowed values.".into());
                        },
                        TableConstraint::Unique { .. } => {},
                        _ => {},
                    }
                }

                let mut seen_column_names: HashSet<String> = HashSet::new();
                for col in columns {
                    let col_name = col.name.value;
                    // Column names are case-insensitive (folded to lowercase), so
                    // `name` / `Name` / `NAME` all refer to the same column and
                    // would produce a broken table with duplicate columns.
                    let col_name_lower = col_name.to_ascii_lowercase();
                    if !seen_column_names.insert(col_name_lower.clone()) {
                        return Err(format!(
                            "Duplicate column name '{}'. Column names are case-insensitive.",
                            col_name
                        ));
                    }

                    // ORMs may declare read-only system fields in generated DDL.
                    // Keep storage, defaults and key ownership with the engine.
                    let system_type = match col_name_lower.as_str() {
                        SystemColumnNames::VERSION => Some(KalamDataType::BigInt),
                        SystemColumnNames::DELETED => Some(KalamDataType::Boolean),
                        _ => None,
                    };
                    if let Some(expected) = system_type {
                        let ty = sql_type_to_type_reference(&col.data_type)?;
                        if !matches!(table_type, TableType::Shared | TableType::User)
                            || ty.is_array
                            || ty.builtin_data_type() != Some(expected)
                            || col.options.iter().any(|opt| {
                                !matches!(opt.option, ColumnOption::NotNull | ColumnOption::Null)
                            })
                            || primary_key_columns
                                .iter()
                                .any(|key| key.eq_ignore_ascii_case(&col_name))
                        {
                            return Err(format!(
                                "Invalid declaration for reserved system column '{col_name}'"
                            ));
                        }
                        continue;
                    }

                    if let Err(error) = validate_column_name(&col_name) {
                        return Err(format!("Invalid column name '{}': {}", col_name, error));
                    }

                    let type_ref = sql_type_to_type_reference(&col.data_type)?;
                    let kalam_type = type_ref.builtin_data_type().unwrap_or_else(|| {
                        map_sql_type_to_kalam(&col.data_type)
                            .unwrap_or(kalamdb_commons::KalamDataType::Text)
                    });
                    let mut data_type = kalam_type
                        .to_arrow_type()
                        .map_err(|e| format!("Unsupported SQL data type: {}", e))?;
                    if type_ref.is_array {
                        data_type = DataType::List(std::sync::Arc::new(Field::new(
                            "item", data_type, true,
                        )));
                    }
                    if type_ref.builtin_data_type().is_none()
                        || type_ref.is_array
                        || type_ref.name.eq_ignore_ascii_case("jsonb")
                        || type_ref.name.eq_ignore_ascii_case("timestamptz")
                        || type_ref.name.eq_ignore_ascii_case("geometry")
                    {
                        column_type_refs.insert(col_name.clone(), type_ref);
                    }
                    let is_nullable = true;

                    // Check column options (PRIMARY KEY, DEFAULT, NOT NULL)
                    let mut col_is_nullable = is_nullable; // Default from type mapping

                    for option in col.options {
                        match &option.option {
                            ColumnOption::PrimaryKey(..) => {
                                if !primary_key_columns.is_empty() {
                                    return Err(
                                        "Multiple PRIMARY KEY definitions found".to_string()
                                    );
                                }
                                primary_key_columns.push(col_name.clone());
                                col_is_nullable = false; // PKs cannot be null
                            },
                            ColumnOption::Check(_) => {
                                return Err("CHECK constraints are not enforced. Use a named ENUM for allowed values.".into());
                            },
                            ColumnOption::Unique(_) => {},
                            ColumnOption::NotNull => {
                                col_is_nullable = false;
                            },
                            ColumnOption::Null => {},
                            ColumnOption::Default(expr) => {
                                let default_spec = expr_to_column_default(expr, &namespace_id)?;
                                column_defaults.insert(col_name.clone(), default_spec);
                            },
                            ColumnOption::DialectSpecific(tokens) => {
                                // Check for AUTO_INCREMENT
                                let s = tokens
                                    .iter()
                                    .map(|t| t.to_string())
                                    .collect::<Vec<_>>()
                                    .join(" ");
                                if s.to_uppercase().contains("AUTO_INCREMENT") {
                                    column_defaults.insert(
                                        col_name.clone(),
                                        generated_id_default(&kalam_type),
                                    );
                                }
                            },
                            // GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY
                            ColumnOption::Generated {
                                generated_as:
                                    sqlparser::ast::GeneratedAs::Always
                                    | sqlparser::ast::GeneratedAs::ByDefault,
                                generation_expr: None,
                                ..
                            } => {
                                column_defaults
                                    .insert(col_name.clone(), generated_id_default(&kalam_type));
                            },
                            ColumnOption::Identity(..) => {
                                column_defaults
                                    .insert(col_name.clone(), generated_id_default(&kalam_type));
                            },
                            _ => {},
                        }
                    }

                    // SERIAL/BIGSERIAL/SMALLSERIAL types imply auto-increment.
                    // int4/int2 serials use serial_id(); bigint serials use SNOWFLAKE_ID().
                    if !column_defaults.contains_key(&col_name) && is_serial_type(&col.data_type) {
                        column_defaults.insert(col_name.clone(), generated_id_default(&kalam_type));
                    }

                    // Create the field and attach KalamDataType metadata for types
                    // that aren't recoverable from Arrow (like FILE, JSON)
                    let field = Field::new(&col_name, data_type, col_is_nullable);
                    let mut field = with_kalam_data_type_metadata(field, &kalam_type);
                    if let Some(max_chars) = character_maximum_length(&col.data_type) {
                        field = with_character_maximum_length(field, max_chars);
                    }
                    arrow_fields.push(field);
                }

                if arrow_fields.is_empty() {
                    return Err("Table must have at least one column".to_string());
                }

                let table_has_composite_key = primary_key_columns.len() > 1;
                let mut seen = HashSet::new();
                for (position, pk) in primary_key_columns.iter_mut().enumerate() {
                    let field = arrow_fields
                        .iter_mut()
                        .find(|field| field.name().eq_ignore_ascii_case(pk))
                        .ok_or_else(|| {
                            format!("PRIMARY KEY column '{pk}' not found in column list")
                        })?;
                    if !seen.insert(field.name().clone()) {
                        return Err(format!("Duplicate PRIMARY KEY column '{pk}'"));
                    }
                    pk.clone_from(field.name());
                    *field = field.clone().with_nullable(false);
                    if table_has_composite_key {
                        field
                            .metadata_mut()
                            .insert(Self::KEY_POSITION.to_owned(), position.to_string());
                    }
                }
                let primary_key_column = if table_has_composite_key {
                    None
                } else {
                    primary_key_columns.pop()
                };

                Ok(CreateTableStatement {
                    table_name,
                    namespace_id,
                    table_type,
                    schema: Arc::new(Schema::new(arrow_fields)),
                    column_defaults,
                    column_type_refs,
                    primary_key_column,
                    storage_id,
                    use_user_storage,
                    flush_policy,
                    deleted_retention_hours,
                    ttl_seconds,
                    compression,
                    eviction_strategy,
                    max_stream_size_bytes,
                    if_not_exists,
                })
            },
            _ => Err("Not a CREATE TABLE statement".to_string()),
        }
    }
}

fn parse_compression_option(value: &str) -> Result<TableCompression, String> {
    value.parse()
}

fn parse_eviction_strategy_option(value: &str) -> Result<String, String> {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "time_based" | "size_based" | "hybrid" => Ok(normalized),
        _ => Err(format!(
            "Invalid EVICTION_STRATEGY '{}'. Supported: time_based, size_based, hybrid",
            value
        )),
    }
}

fn normalize_create_table_sql(sql: &str) -> (Cow<'_, str>, Option<TableType>) {
    // `CURRENT_USER()` is a zero-argument function in `KalamDbDialect::parse_prefix`.
    // The statement is parsed as written.
    let with_defaults = rewrite_auto_increment(sql);
    let without_using = match strip_using_access_method(with_defaults.as_ref()) {
        Some(stripped) => Cow::Owned(stripped),
        None => with_defaults,
    };

    if let Some(caps) = CREATE_TYPED_PREFIX_RE.captures(without_using.as_ref()) {
        let requested_type = caps[1].to_ascii_uppercase();
        let table_type = TableType::from_str_opt(&requested_type).unwrap_or(TableType::User);
        let normalized_sql = CREATE_TYPED_PREFIX_RE
            .replace(without_using.as_ref(), "CREATE TABLE")
            .into_owned();
        (Cow::Owned(normalized_sql), Some(table_type))
    } else {
        (without_using, None)
    }
}

/// Remove the `USING <identifier>` clause after the closing paren of column definitions.
///
/// PostgreSQL uses this for table access methods, e.g. `CREATE TABLE t (...) USING kalamdb`.
fn strip_using_access_method(sql: &str) -> Option<String> {
    if !find_ci(sql, "using") {
        return None;
    }
    let tokens = SqlTokens::tokenize(sql).ok()?;
    let mut search_from = 0;
    let using = loop {
        let using = tokens.find("USING", search_from)?;
        let after_columns =
            using.start > 0 && tokens.token(using.start - 1) == Some(&Token::RParen);
        if after_columns && matches!(tokens.token(using.end), Some(Token::Word(_))) {
            break using;
        }
        search_from = using.end;
    };
    let clause = tokens.span(using.start..using.end + 1);
    Some(format!("{}{}", &sql[..clause.start], &sql[clause.end..]))
}

/// MySQL `AUTO_INCREMENT` becomes `DEFAULT SNOWFLAKE_ID()`.
///
/// SQL keywords are case-insensitive. A space or an underscore both count. Quoted text and
/// comments are left as written.
fn rewrite_auto_increment(sql: &str) -> Cow<'_, str> {
    if !find_ci(sql, "auto_increment") && !find_ci(sql, "auto increment") {
        return Cow::Borrowed(sql);
    }
    // SQL that does not tokenize is rejected by the parser with the original text.
    let Ok(tokens) = SqlTokens::tokenize(sql) else {
        return Cow::Borrowed(sql);
    };
    let mut out = String::with_capacity(sql.len() + 8);
    let mut copied = 0;
    for at in 0..tokens.len() {
        let end = tokens
            .match_phrase("AUTO_INCREMENT", at)
            .or_else(|| tokens.match_phrase("AUTO INCREMENT", at));
        if let Some(end) = end {
            let keyword = tokens.span(at..end);
            out.push_str(&sql[copied..keyword.start]);
            out.push_str("DEFAULT SNOWFLAKE_ID()");
            copied = keyword.end;
        }
    }
    out.push_str(&sql[copied..]);
    Cow::Owned(out)
}

fn find_ci(haystack: &str, needle: &str) -> bool {
    let bytes = haystack.as_bytes();
    let needle = needle.as_bytes();
    if needle.is_empty() || bytes.len() < needle.len() {
        return false;
    }
    let last = bytes.len() - needle.len();
    for index in 0..=last {
        if bytes[index..index + needle.len()].eq_ignore_ascii_case(needle) {
            return true;
        }
    }
    false
}

/// int4 and int2 identity columns use a process-local int4 counter. bigint
/// identity columns keep `SNOWFLAKE_ID()` so existing 64-bit ids still fit.
fn generated_id_default(data_type: &KalamDataType) -> ColumnDefault {
    let name = match data_type {
        KalamDataType::BigInt => "SNOWFLAKE_ID",
        _ => "serial_id",
    };
    ColumnDefault::function(name, Vec::new())
}

/// Returns true if the SQL data type is a PostgreSQL SERIAL type that implies
/// auto-increment semantics (SERIAL, BIGSERIAL, SMALLSERIAL and their aliases).
fn is_serial_type(data_type: &sqlparser::ast::DataType) -> bool {
    if let sqlparser::ast::DataType::Custom(name, _) = data_type {
        let ident = name
            .0
            .iter()
            .map(|id| id.to_string().to_lowercase())
            .collect::<Vec<_>>()
            .join(".");
        matches!(
            ident.as_str(),
            "serial" | "serial2" | "serial4" | "serial8" | "bigserial" | "smallserial"
        )
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFAULT_NS: &str = "sales";

    fn default_ns() -> SchemaId {
        SchemaId::new(DEFAULT_NS)
    }

    fn default_function_name<'a>(stmt: &'a CreateTableStatement, column: &str) -> Option<&'a str> {
        match stmt.column_defaults.get(column) {
            Some(ColumnDefault::FunctionCall(call)) => Some(call.unqualified_name()),
            _ => None,
        }
    }

    #[test]
    fn orm_system_columns_are_acknowledged_without_physical_duplicates() {
        for kind in ["USER", "SHARED"] {
            let sql = format!("CREATE TABLE sample (id UUID PRIMARY KEY, _version BIGINT NOT NULL, _deleted BOOLEAN, name TEXT) WITH (TYPE='{kind}')");
            let stmt = CreateTableStatement::parse(&sql, &default_ns()).unwrap();
            assert_eq!(stmt.schema.fields().len(), 2);
            assert_eq!(stmt.schema.field(0).name(), "id");
            assert_eq!(stmt.schema.field(1).name(), "name");
            assert!(!stmt.column_type_refs.contains_key("_version"));
            assert!(!stmt.column_type_refs.contains_key("_deleted"));
        }
    }

    #[test]
    fn orm_system_columns_reject_conflicting_declarations() {
        for declaration in [
            "_version TEXT",
            "_deleted BIGINT",
            "_version BIGINT DEFAULT 1",
            "_deleted BOOLEAN DEFAULT false",
            "_version BIGINT PRIMARY KEY",
            "_version BIGINT, PRIMARY KEY (_version)",
            "_deleted BOOLEAN, _DELETED BOOLEAN",
            "_version BIGINT[]",
            "_owner TEXT",
        ] {
            let sql = format!("CREATE TABLE sample (id UUID, {declaration}) WITH (TYPE='USER')");
            assert!(CreateTableStatement::parse(&sql, &default_ns()).is_err(), "{sql}");
        }
    }

    #[test]
    fn never_accept_unenforced_checks() {
        for columns in [
            "v TEXT CHECK (v IN ('A','B'))",
            "v TEXT, CHECK (v IN ('A','B'))",
        ] {
            let sql = format!(
                "CREATE TABLE sample (id UUID PRIMARY KEY, {columns}) WITH (TYPE='SHARED')"
            );
            let err = CreateTableStatement::parse(&sql, &default_ns()).unwrap_err();
            assert!(err.contains("CHECK"), "{err}");
        }
    }

    #[test]
    fn modern_create_table_parses() {
        let sql = r#"
CREATE TABLE sales.orders2 (
    order_id        INT,
    customer_id     STRING NOT NULL,
    ordered_at      TIMESTAMP
)
WITH (
    TYPE = 'USER',
    STORAGE_ID = 's3-us',
    FLUSH_POLICY = 'rows:1000,interval:60'
);
"#;

        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert_eq!(stmt.table_type, TableType::User);
        assert_eq!(stmt.table_name.as_str(), "orders2");
        assert_eq!(stmt.namespace_id.as_str(), "sales");
        assert_eq!(stmt.storage_id.unwrap().as_str(), "s3-us");
        assert!(matches!(stmt.flush_policy, Some(FlushPolicy::Combined { .. })));
    }

    #[test]
    fn quoted_create_table_keeps_postgres_names() {
        let stmt = CreateTableStatement::parse(
            r#"CREATE TABLE "directus_fields" ("id" serial primary key, "sort" integer, "limit" integer)"#,
            &default_ns(),
        )
        .unwrap();
        assert_eq!(stmt.table_name.as_str(), "directus_fields");
        let names: Vec<_> =
            stmt.schema.fields().iter().map(|field| field.name().as_str()).collect();
        assert_eq!(names, vec!["id", "sort", "limit"]);
    }

    #[test]
    fn create_table_parses_type_specific_options() {
        let user_sql = r#"
CREATE TABLE sales.user_profile (
    id BIGINT PRIMARY KEY,
    name TEXT
) WITH (
    TYPE = 'USER',
    STORAGE_ID = 'local-ssd',
    USE_USER_STORAGE = true,
    FLUSH_POLICY = 'rows:1000',
    COMPRESSION = 'zstd'
);
"#;
        let stmt = CreateTableStatement::parse(user_sql, &default_ns()).unwrap();
        assert_eq!(stmt.table_type, TableType::User);
        assert_eq!(stmt.storage_id.unwrap().as_str(), "local-ssd");
        assert!(stmt.use_user_storage);
        assert!(matches!(stmt.flush_policy, Some(FlushPolicy::RowLimit { .. })));
        assert_eq!(stmt.compression, Some(TableCompression::Zstd));

        let stream_sql = r#"
CREATE TABLE sales.events (
    event_id TEXT,
    payload JSON
) WITH (
    TYPE = 'STREAM',
    TTL_SECONDS = 3600,
    EVICTION_STRATEGY = 'hybrid',
    MAX_STREAM_SIZE_BYTES = 1048576
);
"#;
        let stmt = CreateTableStatement::parse(stream_sql, &default_ns()).unwrap();
        assert_eq!(stmt.table_type, TableType::Stream);
        assert_eq!(stmt.ttl_seconds, Some(3600));
        assert_eq!(stmt.eviction_strategy.as_deref(), Some("hybrid"));
        assert_eq!(stmt.max_stream_size_bytes, Some(1_048_576));
        assert_eq!(stmt.compression, None);

        let none_sql = "CREATE TABLE sales.raw (id BIGINT PRIMARY KEY) WITH (TYPE='SHARED', \
                        COMPRESSION='none')";
        let stmt = CreateTableStatement::parse(none_sql, &default_ns()).unwrap();
        assert_eq!(stmt.table_type, TableType::Shared);
        assert_eq!(stmt.compression, Some(TableCompression::None));
    }

    #[test]
    fn create_table_rejects_unsupported_compression() {
        let sql = "CREATE TABLE sales.bad_compression (id BIGINT PRIMARY KEY) WITH (TYPE='USER', \
                   COMPRESSION='lz4')";
        let err = CreateTableStatement::parse(sql, &default_ns()).unwrap_err();
        assert!(err.contains("Supported: none, snappy, zstd"));
    }

    #[test]
    fn create_table_rejects_stream_compression() {
        let sql = "CREATE TABLE sales.bad_stream (id BIGINT PRIMARY KEY) WITH (TYPE='STREAM', \
                   TTL_SECONDS=60, COMPRESSION='snappy')";
        let err = CreateTableStatement::parse(sql, &default_ns()).unwrap_err();
        assert!(err.contains("COMPRESSION is only supported for USER and SHARED tables"));
    }

    #[test]
    fn create_table_rejects_unsupported_type_options() {
        let err = CreateTableStatement::parse(
            "CREATE TABLE sales.bad_user (id BIGINT PRIMARY KEY) WITH (TYPE='USER', \
             TTL_SECONDS=60)",
            &default_ns(),
        )
        .unwrap_err();
        assert!(err.contains("TTL_SECONDS is only supported for STREAM tables"));

        let err = CreateTableStatement::parse(
            "CREATE TABLE sales.bad_shared (id TEXT) WITH (TYPE='SHARED', ACCESS_LEVEL='PUBLIC')",
            &default_ns(),
        )
        .unwrap_err();
        assert!(err.contains("ACCESS_LEVEL is not supported"));
        assert!(err.contains("CREATE POLICY"));

        let err = CreateTableStatement::parse(
            "CREATE SHARED TABLE sales.legacy (id TEXT) ACCESS LEVEL private",
            &default_ns(),
        )
        .unwrap_err();
        assert!(err.contains("ACCESS_LEVEL is not supported"));
    }

    #[test]
    fn duplicate_column_names_are_rejected_case_insensitively() {
        // KalamDB folds column names to lowercase, so `name`, `Name`, and `NAME`
        // all refer to the same column. Without this check, CREATE TABLE would
        // succeed but produce a permanently broken table.
        let sql = r#"
CREATE TABLE sales.widgets (
    id BIGINT PRIMARY KEY,
    name STRING,
    Name STRING
);
"#;

        let err = CreateTableStatement::parse(sql, &default_ns()).unwrap_err();
        assert!(
            err.contains("Duplicate column name"),
            "expected duplicate-column error, got: {err}"
        );
    }

    #[test]
    fn exact_duplicate_column_names_are_rejected() {
        let sql = r#"
CREATE TABLE sales.widgets (
    id BIGINT PRIMARY KEY,
    label STRING,
    label STRING
);
"#;

        let err = CreateTableStatement::parse(sql, &default_ns()).unwrap_err();
        assert!(
            err.contains("Duplicate column name"),
            "expected duplicate-column error, got: {err}"
        );
    }

    #[test]
    fn stream_table_requires_ttl() {
        let sql = r#"
CREATE TABLE sales.activity (
    event_id STRING PRIMARY KEY,
    payload STRING
) WITH (
    TYPE = 'STREAM'
);
"#;

        let err = CreateTableStatement::parse(sql, &default_ns()).unwrap_err();
        assert!(err.contains("STREAM tables must specify"));
    }

    #[test]
    fn test_text_primary_key_shared() {
        // Test STRING PRIMARY KEY
        let sql_string = r#"
CREATE TABLE sales.system_config (
    key STRING PRIMARY KEY,
    value STRING
) WITH (
    TYPE = 'SHARED'
)
"#;
        let stmt = CreateTableStatement::parse(sql_string, &default_ns()).unwrap();
        assert_eq!(stmt.primary_key_column.as_deref(), Some("key"));
        assert_eq!(stmt.table_type, TableType::Shared);

        // Test TEXT PRIMARY KEY (common in tests and docs)
        let sql_text = r#"
CREATE TABLE sales.config2 (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITH (
    TYPE = 'SHARED'
)
"#;
        let stmt = CreateTableStatement::parse(sql_text, &default_ns()).unwrap();
        assert_eq!(stmt.primary_key_column.as_deref(), Some("key"));
        assert_eq!(stmt.table_type, TableType::Shared);
    }

    #[test]
    fn test_current_user_default() {
        let sql = r#"
CREATE TABLE concurrent.user_data (
    id INTEGER,
    message TEXT,
    timestamp BIGINT,
    current_user_id TEXT DEFAULT CURRENT_USER()
) WITH (TYPE='USER', FLUSH_POLICY='rows:100')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert!(stmt.column_defaults.contains_key("current_user_id"));
    }

    #[test]
    fn test_current_user_no_parens() {
        let sql = r#"
CREATE TABLE concurrent.user_data_no_parens (
    id INTEGER,
    message TEXT,
    timestamp BIGINT,
    current_user_id TEXT DEFAULT CURRENT_USER
) WITH (TYPE='USER')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert!(stmt.column_defaults.contains_key("current_user_id"));
    }

    #[test]
    fn test_serial_auto_increment() {
        let sql = r#"
CREATE TABLE sales.orders (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL
) WITH (TYPE = 'SHARED')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert!(
            stmt.column_defaults.contains_key("id"),
            "BIGSERIAL should auto-add SNOWFLAKE_ID() default"
        );
        assert_eq!(stmt.primary_key_column.as_deref(), Some("id"));
    }

    #[test]
    fn test_serial_variants_get_auto_increment() {
        for (serial_type, label, default_name) in &[
            ("SERIAL", "SERIAL", "serial_id"),
            ("BIGSERIAL", "BIGSERIAL", "snowflake_id"),
            ("SMALLSERIAL", "SMALLSERIAL", "serial_id"),
        ] {
            let sql = format!(
                "CREATE TABLE sales.t_{} (id {} PRIMARY KEY, name TEXT) WITH (TYPE = 'SHARED')",
                label.to_lowercase(),
                serial_type
            );
            let stmt = CreateTableStatement::parse(&sql, &default_ns())
                .unwrap_or_else(|e| panic!("{label} failed: {e}"));
            assert_eq!(
                default_function_name(&stmt, "id"),
                Some(*default_name),
                "{label} should default to {default_name}()"
            );
        }
    }

    #[test]
    fn test_using_access_method_stripped() {
        let sql = r#"
CREATE TABLE sales.compression_test (
    id BIGINT PRIMARY KEY DEFAULT SNOWFLAKE_ID(),
    data TEXT
) USING kalamdb
  WITH (TYPE = 'USER')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert_eq!(stmt.table_type, TableType::User);
        assert_eq!(stmt.table_name.as_str(), "compression_test");
    }

    #[test]
    fn test_using_access_method_with_options() {
        let sql = r#"
CREATE TABLE sales.my_table (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
) USING kalamdb
  WITH (TYPE = 'USER', STORAGE_ID = 'local-ssd')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert_eq!(stmt.table_type, TableType::User);
        assert_eq!(stmt.storage_id.unwrap().as_str(), "local-ssd");
        assert!(stmt.column_defaults.contains_key("id"), "BIGSERIAL auto-increment");
        assert!(stmt.column_defaults.contains_key("created_at"), "NOW() default");
    }

    #[test]
    fn test_generated_always_as_identity() {
        let sql = r#"
CREATE TABLE sales.identity_test (
    id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT
) WITH (TYPE = 'SHARED')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert_eq!(
            default_function_name(&stmt, "id"),
            Some("serial_id"),
            "INTEGER GENERATED ALWAYS AS IDENTITY should default to serial_id()"
        );
    }

    #[test]
    fn default_procedure_uses_call_models() {
        use kalamdb_commons::{CallArgument, RoutineId};

        let sql = r#"
CREATE TABLE sales.orders (
    id BIGINT PRIMARY KEY DEFAULT next_id('v1'),
    created_at TIMESTAMP DEFAULT NOW()
) WITH (TYPE = 'USER')
"#;
        let stmt = CreateTableStatement::parse(sql, &default_ns()).unwrap();
        assert_eq!(
            stmt.column_defaults.get("id"),
            Some(&ColumnDefault::procedure(
                RoutineId::from_parts(
                    Some(&kalamdb_commons::models::SchemaId::new("sales")),
                    "next_id"
                ),
                vec![CallArgument::text("v1")],
            ))
        );
        assert_eq!(
            stmt.column_defaults.get("created_at"),
            Some(&ColumnDefault::function("NOW", vec![]))
        );

        let ns = kalamdb_commons::models::SchemaId::new(DEFAULT_NS);
        let call = crate::ddl::CallStatement::parse("CALL next_id('v1')", &ns).unwrap();
        assert_eq!(stmt.column_defaults.get("id").unwrap().as_routine_call(), Some(&call.call));
    }
}
