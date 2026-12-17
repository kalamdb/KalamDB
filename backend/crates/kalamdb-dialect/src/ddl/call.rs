//! CALL procedure parser.

use kalamdb_commons::models::{RoutineCall, RoutineId, SchemaId};

use crate::ddl::{
    column_default::parse_call_argument_sql, create_type::split_qualified_ident,
    parsing::starts_with_ci, DdlResult,
};

/// Parsed `CALL schema.name(args...)`. Same `RoutineCall` as column `DEFAULT fn(...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallStatement {
    pub call: RoutineCall,
}

impl CallStatement {
    pub fn parse(sql: &str, default_namespace: &SchemaId) -> DdlResult<Self> {
        let mut rest = crate::ddl::parsing::trim_sql_comments_and_semicolons(sql)?;
        if !crate::ddl::parsing::take_keyword_ci(&mut rest, "CALL") {
            return Err("Expected CALL statement".to_string());
        }
        let (qual, after) = split_qualified_ident(rest)?;
        let after = crate::ddl::parsing::skip_ws_and_comments(after);
        if !after.starts_with('(') {
            return Err("Expected argument list after procedure name".to_string());
        }
        let close = crate::ddl::create_type::matching_paren(after)
            .ok_or_else(|| "Unterminated CALL argument list".to_string())?;
        let leftover =
            strip_gui_limit_offset(crate::ddl::parsing::skip_ws_and_comments(&after[close + 1..]))?;
        if !leftover.is_empty() {
            return Err(format!("Unexpected tokens after CALL arguments: '{leftover}'"));
        }
        let args_body = &after[1..close];
        let mut arguments = Vec::new();
        let mut named_arguments = Vec::new();
        let mut saw_named = false;
        let mut seen_names = std::collections::HashSet::new();
        if !crate::ddl::parsing::skip_ws_and_comments(args_body).is_empty() {
            for part in crate::ddl::create_type::split_top_level(args_body, ',') {
                let part = crate::ddl::parsing::skip_ws_and_comments(part).trim_end();
                if let Some((arg_name, arg_expr)) = split_named_call_arg(part)? {
                    saw_named = true;
                    if !seen_names.insert(arg_name.clone()) {
                        return Err(format!("argument name \"{arg_name}\" used more than once"));
                    }
                    arguments.push(parse_call_argument_sql(arg_expr.trim())?);
                    named_arguments.push(Some(arg_name));
                } else {
                    if saw_named {
                        return Err("positional argument cannot follow named argument".to_string());
                    }
                    arguments.push(parse_call_argument_sql(part)?);
                    named_arguments.push(None);
                }
            }
        }
        let namespace_id = qual.namespace_or(default_namespace);
        Ok(Self {
            call: RoutineCall::with_named_arguments(
                RoutineId::from_parts(Some(&namespace_id), &qual.name),
                arguments,
                named_arguments,
            ),
        })
    }
}

fn split_named_call_arg(part: &str) -> DdlResult<Option<(String, &str)>> {
    let bytes = part.as_bytes();
    let mut i = 0usize;
    let mut depth = 0i32;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'\'' {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            },
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'"' {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            },
            b'(' => {
                depth += 1;
                i += 1;
            },
            b')' => {
                depth -= 1;
                i += 1;
            },
            b'=' if depth == 0 && i + 1 < bytes.len() && bytes[i + 1] == b'>' => {
                let lhs = part[..i].trim();
                let rhs = &part[i + 2..];
                let (ident, leftover) = crate::ddl::create_type::take_ident(lhs)?;
                if !crate::ddl::parsing::skip_ws_and_comments(leftover).is_empty() {
                    return Err(format!("Invalid named argument target '{lhs}'"));
                }
                return Ok(Some((ident, rhs)));
            },
            b':' if depth == 0 && i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                let lhs = part[..i].trim();
                let rhs = &part[i + 2..];
                let (ident, leftover) = crate::ddl::create_type::take_ident(lhs)?;
                if !crate::ddl::parsing::skip_ws_and_comments(leftover).is_empty() {
                    return Err(format!("Invalid named argument target '{lhs}'"));
                }
                return Ok(Some((ident, rhs)));
            },
            _ => {
                i += 1;
            },
        }
    }
    Ok(None)
}

/// GUI clients such as Tabularis wrap every statement with `LIMIT n OFFSET m`.
/// `CALL` returns at most one result row, so the paging clause is ignored.
fn strip_gui_limit_offset(rest: &str) -> DdlResult<&str> {
    let rest = consume_limit_or_offset(rest.trim(), "LIMIT")?;
    let rest = consume_limit_or_offset(rest.trim(), "OFFSET")?;
    let rest = consume_limit_or_offset(rest.trim(), "LIMIT")?;
    Ok(rest.trim())
}

fn consume_limit_or_offset<'a>(rest: &'a str, keyword: &str) -> DdlResult<&'a str> {
    if !starts_with_ci(rest, keyword) {
        return Ok(rest);
    }
    if rest.len() > keyword.len() {
        let next = rest.as_bytes()[keyword.len()];
        if next.is_ascii_alphabetic() || next == b'_' {
            return Ok(rest);
        }
    }
    let after_keyword = rest[keyword.len()..].trim_start();
    let digits = after_keyword
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(after_keyword.len());
    if digits == 0 {
        return Err(format!("Expected integer after {keyword}"));
    }
    Ok(&after_keyword[digits..])
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::{CallArgument, KalamDataType};

    use super::*;

    #[test]
    fn trailing_non_ascii_text_is_not_a_paging_clause() {
        // The second emoji straddles the byte length of LIMIT and OFFSET.
        assert_eq!(strip_gui_limit_offset("🎉🎉"), Ok("🎉🎉"));
        assert_eq!(strip_gui_limit_offset("LIMIT 1 OFFSET 0 🎉🎉"), Ok("🎉🎉"));
    }

    #[test]
    fn parse_call_positional_and_placeholder() {
        let ns = SchemaId::new("app");
        let stmt = CallStatement::parse("CALL api.echo('hi', $1, 7, true, NULL)", &ns).unwrap();
        assert_eq!(stmt.call.routine_id.as_str(), "api.echo");
        assert_eq!(stmt.call.routine_id.namespace_id(), Some(SchemaId::new("api")));
        assert_eq!(
            stmt.call.arguments,
            vec![
                CallArgument::text("hi"),
                CallArgument::Placeholder(1),
                CallArgument::bigint(7),
                CallArgument::boolean(true),
                CallArgument::Null,
            ]
        );
    }

    #[test]
    fn parse_call_uses_default_namespace() {
        let ns = SchemaId::new("chat");
        let stmt = CallStatement::parse("CALL ping()", &ns).unwrap();
        assert_eq!(stmt.call.routine_id.as_str(), "chat.ping");
        assert!(stmt.call.arguments.is_empty());
    }

    #[test]
    fn parse_call_ignores_gui_limit_offset_suffix() {
        let ns = SchemaId::new("app");
        let stmt = CallStatement::parse(
            r#"CALL "kobj_fnlint_mtyd04d2_22tq_0"."health"() LIMIT 501 OFFSET 0"#,
            &ns,
        )
        .expect("Tabularis appends LIMIT/OFFSET to CALL");
        assert_eq!(stmt.call.routine_id.as_str(), "kobj_fnlint_mtyd04d2_22tq_0.health");
        assert!(stmt.call.arguments.is_empty());

        CallStatement::parse("CALL api.echo('hi') LIMIT 501", &ns).unwrap();
        CallStatement::parse("CALL api.echo('hi') OFFSET 0", &ns).unwrap();
    }

    #[test]
    fn parse_call_rejects_non_limit_trailing_tokens() {
        let ns = SchemaId::new("app");
        let err = CallStatement::parse("CALL api.echo('hi') RETURNING x", &ns).unwrap_err();
        assert!(err.contains("Unexpected tokens after CALL arguments"));
    }

    #[test]
    fn parse_call_accepts_catalog_typed_arguments() {
        let ns = SchemaId::new("app");
        let stmt = CallStatement::parse(
            "CALL api.echo(CAST('{\"ok\":true}' AS JSON), UUID \
             '550e8400-e29b-41d4-a716-446655440000', X'ff00')",
            &ns,
        )
        .unwrap();
        assert_eq!(
            stmt.call.arguments,
            vec![
                CallArgument::json(serde_json::json!({"ok": true})),
                CallArgument::uuid("550e8400-e29b-41d4-a716-446655440000"),
                CallArgument::typed(KalamDataType::Bytes, serde_json::json!([255, 0]),),
            ]
        );
    }
}
