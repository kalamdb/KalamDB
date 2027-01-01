//! Live INNER JOIN planning only. Every source is executed by the ordinary live engine.
use kalamdb_commons::{
    schemas::TableDefinition,
    websocket_messages::{InnerJoinPlan, JoinLookup},
    KalamDataType, TableId,
};
use sqlparser::ast::Statement;
use std::sync::Arc;

use self::shape::InnerJoinShape;
use super::KalamParser;
pub(crate) use syntax::inner_join_shape;

mod binding;
mod shape;
mod source;
mod syntax;
#[cfg(test)]
mod tests;

const SHAPE: &str = "Live INNER JOIN requires distinct schema-qualified USER or SHARED tables, qualified columns, primary-key equalities and WHERE join_key = literal";

/// Keep initial planning and later key refreshes on the same validation path.
fn with_bound_join<T>(
    sql: &str,
    lookup: impl Fn(&TableId) -> Option<Arc<TableDefinition>>,
    build: impl FnOnce(InnerJoinShape<'_>, &[KalamDataType]) -> Result<T, String>,
) -> Result<Option<T>, String> {
    let statements = KalamParser::parse(sql).map_err(|e| e.to_string())?;
    let [Statement::Query(query)] = statements.as_slice() else {
        return Ok(None);
    };
    let Some(mut shape) = inner_join_shape(query)? else {
        return Ok(None);
    };
    let types = binding::bind(&mut shape, lookup)?;
    build(shape, &types).map(Some)
}

/// Bind once at registration. Generate one filtered query per source without
/// ever handing the live engine a multi-table statement.
pub fn plan_inner_join(
    sql: &str,
    subscription_id: &str,
    mut next_id: impl FnMut() -> String,
    lookup: impl Fn(&TableId) -> Option<Arc<TableDefinition>>,
) -> Result<Option<(InnerJoinPlan, Vec<String>)>, String> {
    with_bound_join(sql, lookup, |mut shape, _| {
        let mut queries = Vec::with_capacity(shape.plan.sources.len());
        for index in 0..shape.plan.sources.len() {
            shape.plan.sources[index].id = if index == 0 {
                subscription_id.to_owned()
            } else {
                next_id()
            };
            queries.push(source::query(&shape, index, &[])?);
        }
        Ok((shape.plan, queries))
    })
}

/// A changed foreign-key set needs only a replacement of the dependent stream.
/// Revalidate the original JOIN instead of accepting client-supplied SQL fragments.
/// A missing query means the pinned primary key changed. Replan the whole group.
pub fn lookup_query(
    sql: &str,
    request: &JoinLookup,
    lookup: impl Fn(&TableId) -> Option<Arc<TableDefinition>>,
) -> Result<Option<String>, String> {
    with_bound_join(sql, lookup, |shape, types| {
        let Some(&ty) = types.get(request.source) else {
            return Err(SHAPE.into());
        };
        if !shape.plan.needs_lookup(request.source) {
            return Err("Invalid dependent JOIN source".into());
        }
        let keys = binding::lookup_literals(request, ty)?;
        // Early v1 clients sent only the source index and keys.
        if !request.primary_key.is_empty()
            && shape.plan.sources[request.source].primary_key != request.primary_key
        {
            return Ok(None);
        }
        source::query(&shape, request.source, &keys).map(Some)
    })?
    .ok_or_else(|| SHAPE.into())
}
