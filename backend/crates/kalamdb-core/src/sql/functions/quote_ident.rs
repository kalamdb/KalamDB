//! PostgreSQL quote_ident(text) for a single identifier, including schema names.
use datafusion::logical_expr::{Signature, Volatility};
use kalamdb_commons::{arrow_utils::arrow_utf8, helpers::naming::quote_sql_identifier};

use super::scalar::{map_text, scalar_udf, text_at};

scalar_udf! {
    pub struct QuoteIdentFunction;
    name = "quote_ident";
    aliases = ["pg_catalog.quote_ident"];
    signature = Signature::exact(vec![arrow_utf8()], Volatility::Immutable);
    returns utf8;
    invoke(args) {
        map_text(&args, |row| Ok(text_at(&args.args[0], row)?.map(quote_ident)))
    }
}

fn quote_ident(name: &str) -> String {
    let mut bytes = name.bytes();
    let simple = matches!(bytes.next(), Some(b'a'..=b'z' | b'_'))
        && bytes.all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'));
    if simple && QUOTED_KEYWORDS.binary_search(&name).is_err() {
        name.to_owned()
    } else {
        quote_sql_identifier(name)
    }
}

// PostgreSQL 18 parser/kwlist.h, sorted, excluding UNRESERVED_KEYWORD.
// quote_ident also quotes type/function and column-name keywords. The dialect's
// DDL validation list has a different purpose and does not cover those categories.
#[rustfmt::skip]
const QUOTED_KEYWORDS: &[&str] = &[
    "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric",
    "authorization", "between", "bigint", "binary", "bit", "boolean", "both", "case", "cast",
    "char", "character", "check", "coalesce", "collate", "collation", "column", "concurrently",
    "constraint", "create", "cross", "current_catalog", "current_date", "current_role",
    "current_schema", "current_time", "current_timestamp", "current_user", "dec", "decimal",
    "default", "deferrable", "desc", "distinct", "do", "else", "end", "except", "exists",
    "extract", "false", "fetch", "float", "for", "foreign", "freeze", "from", "full", "grant",
    "greatest", "group", "grouping", "having", "ilike", "in", "initially", "inner", "inout",
    "int", "integer", "intersect", "interval", "into", "is", "isnull", "join", "json",
    "json_array", "json_arrayagg", "json_exists", "json_object", "json_objectagg", "json_query",
    "json_scalar", "json_serialize", "json_table", "json_value", "lateral", "leading", "least",
    "left", "like", "limit", "localtime", "localtimestamp", "merge_action", "national",
    "natural", "nchar", "none", "normalize", "not", "notnull", "null", "nullif", "numeric",
    "offset", "on", "only", "or", "order", "out", "outer", "overlaps", "overlay", "placing",
    "position", "precision", "primary", "real", "references", "returning", "right", "row",
    "select", "session_user", "setof", "similar", "smallint", "some", "substring", "symmetric",
    "system_user", "table", "tablesample", "then", "time", "timestamp", "to", "trailing",
    "treat", "trim", "true", "union", "unique", "user", "using", "values", "varchar",
    "variadic", "verbose", "when", "where", "window", "with", "xmlattributes", "xmlconcat",
    "xmlelement", "xmlexists", "xmlforest", "xmlnamespaces", "xmlparse", "xmlpi", "xmlroot",
    "xmlserialize", "xmltable",
];
