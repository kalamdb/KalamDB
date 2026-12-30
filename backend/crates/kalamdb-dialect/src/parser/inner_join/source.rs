use sqlparser::ast::{
    BinaryOperator, Expr, Ident, Query, SelectItem, SetExpr, TableFactor, TableWithJoins, Value,
};
use std::collections::BTreeSet;

use super::{shape::InnerJoinShape, SHAPE};
use crate::parser::QueryParser;

fn column(name: &str) -> Expr {
    Expr::Identifier(Ident::with_quote('"', name))
}

/// Keep unrelated clauses intact for the regular fail-closed validator.
fn single_table(shape: &InnerJoinShape<'_>, index: usize) -> Result<Query, String> {
    let mut query = shape.query.clone();
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Err(SHAPE.into());
    };
    let mut relation = shape.relations[index].1.clone();
    if let TableFactor::Table { alias, .. } = &mut relation {
        *alias = None;
    }
    select.from = vec![TableWithJoins {
        relation,
        joins: vec![],
    }];
    select.projection = vec![SelectItem::UnnamedExpr(column(
        &shape.plan.sources[index].key,
    ))];
    select.selection = None;
    Ok(query)
}

pub(super) fn validate(shape: &InnerJoinShape<'_>) -> Result<(), String> {
    QueryParser::analyze_subscription_query_ast(&single_table(shape, 0)?)
        .map(|_| ())
        .map_err(|e| e.into_user_message())
}

pub(super) fn query(
    shape: &InnerJoinShape<'_>,
    index: usize,
    keys: &[Value],
) -> Result<String, String> {
    let mut query = single_table(shape, index)?;
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Err(SHAPE.into());
    };
    let source = &shape.plan.sources[index];
    let mut names: BTreeSet<_> = source.columns.values().collect();
    names.insert(&source.primary_key);
    names.insert(&source.key);
    for parent in shape
        .plan
        .sources
        .iter()
        .filter_map(|s| s.parent.as_ref())
        .filter(|p| p.source == index)
    {
        names.insert(&parent.column);
    }
    select.projection =
        names.into_iter().map(|name| SelectItem::UnnamedExpr(column(name))).collect();
    // Even empty lookups register an authorized route and consume one slot.
    // FALSE never fetches a table while the parent snapshot is loading.
    select.selection = Some(if !shape.plan.needs_lookup(index) {
        Expr::BinaryOp {
            left: Box::new(column(&source.key)),
            op: BinaryOperator::Eq,
            right: Box::new(Expr::value(shape.literal.clone())),
        }
    } else if keys.is_empty() {
        Expr::value(Value::Boolean(false))
    } else {
        Expr::InList {
            expr: Box::new(column(&source.key)),
            list: keys.iter().cloned().map(Expr::value).collect(),
            negated: false,
        }
    });
    Ok(query.to_string())
}
