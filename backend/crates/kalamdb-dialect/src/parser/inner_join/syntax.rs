use std::collections::BTreeSet;

use kalamdb_commons::{
    websocket_messages::{InnerJoinPlan, JoinParent, JoinSource},
    TableId,
};
use sqlparser::ast::{
    BinaryOperator, Expr, Join, JoinConstraint, JoinOperator, ObjectNamePart, Query, SelectItem,
    SetExpr, TableFactor, Value,
};

use super::{shape::InnerJoinShape, SHAPE};
use crate::parser::utils::{normalized_ident, signed_integer_literal};

fn relation(table: &TableFactor) -> Result<(TableId, String), String> {
    let TableFactor::Table {
        name,
        alias,
        args: None,
        with_hints,
        version: None,
        with_ordinality: false,
        partitions,
        json_path: None,
        sample: None,
        index_hints,
    } = table
    else {
        return Err(SHAPE.into());
    };
    let [ObjectNamePart::Identifier(ns), ObjectNamePart::Identifier(name)] = name.0.as_slice()
    else {
        return Err(SHAPE.into());
    };
    if !with_hints.is_empty()
        || !partitions.is_empty()
        || !index_hints.is_empty()
        || alias.as_ref().is_some_and(|a| !a.columns.is_empty() || a.at.is_some())
        || ns.value.contains('.')
        || name.value.contains('.')
    {
        return Err(SHAPE.into());
    }
    let table_id = TableId::try_from_strings(&ns.value, &name.value).map_err(|_| SHAPE)?;
    if table_id.namespace_id().is_system_namespace() {
        return Err(SHAPE.into());
    }
    Ok((table_id, normalized_ident(alias.as_ref().map_or(name, |a| &a.name))))
}

fn equality(expr: &Expr) -> Result<(&Expr, &Expr), String> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => Ok((left, right)),
        Expr::Nested(inner) => equality(inner),
        _ => Err(SHAPE.into()),
    }
}

fn qualified(expr: &Expr, aliases: &[String]) -> Result<(usize, String), String> {
    let Expr::CompoundIdentifier(parts) = expr else {
        return Err(SHAPE.into());
    };
    let [alias, col] = parts.as_slice() else {
        return Err(SHAPE.into());
    };
    let qualifier = normalized_ident(alias);
    let side = aliases.iter().position(|a| a == &qualifier).ok_or(SHAPE)?;
    if col.value.starts_with('_') {
        return Err(SHAPE.into());
    }
    Ok((side, normalized_ident(col)))
}

type Edges = Vec<Vec<(usize, String, String)>>;

fn add_edge(
    index: usize,
    join: &Join,
    aliases: &[String],
    edges: &mut Edges,
) -> Result<(), String> {
    let (JoinOperator::Inner(JoinConstraint::On(on)) | JoinOperator::Join(JoinConstraint::On(on))) =
        &join.join_operator
    else {
        return Err(SHAPE.into());
    };
    let (left, right) = equality(on)?;
    let (i, l) = qualified(left, aliases)?;
    let (j, r) = qualified(right, aliases)?;
    if join.global || i == j || i.max(j) != index {
        return Err(SHAPE.into());
    }
    edges[i].push((j, l.clone(), r.clone()));
    edges[j].push((i, r, l));
    Ok(())
}

fn root_filter(
    selection: &Expr,
    aliases: &[String],
    edges: &Edges,
) -> Result<(usize, String, Value), String> {
    let (left, right) = equality(selection)?;
    let (key, value) = if matches!(right, Expr::CompoundIdentifier(_)) {
        (right, left)
    } else {
        (left, right)
    };
    let (root, key) = qualified(key, aliases)?;
    if !edges[root].iter().any(|(_, column, _)| *column == key) {
        return Err(SHAPE.into());
    }

    let literal = match value {
        Expr::Value(v)
            if matches!(v.value, Value::SingleQuotedString(_) | Value::Number(_, false)) =>
        {
            v.value.clone()
        },
        Expr::UnaryOp { .. } => {
            Value::Number(signed_integer_literal(value).ok_or(SHAPE)?.to_string(), false)
        },
        _ => return Err(SHAPE.into()),
    };
    Ok((root, key, literal))
}

fn project(
    items: &[SelectItem],
    aliases: &[String],
    order: &[usize],
    sources: &mut [JoinSource],
) -> Result<(), String> {
    let mut outputs = BTreeSet::new();
    for item in items {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => return Err(SHAPE.into()),
        };
        let (side, name) = qualified(expr, aliases)?;
        let output = alias.map_or_else(|| name.clone(), normalized_ident);
        if !outputs.insert(output.to_ascii_lowercase()) {
            return Err("Duplicate live JOIN output name. Use AS to disambiguate".into());
        }
        sources[order[side]].columns.insert(output, name);
    }
    Ok(())
}

/// Each ON must connect the newly introduced table to one earlier table.
/// That makes a tree, which we re-root at the literal for subscription planning.
pub(crate) fn inner_join_shape(query: &Query) -> Result<Option<InnerJoinShape<'_>>, String> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(None);
    };
    let [from] = select.from.as_slice() else {
        return Ok(None);
    };
    if from.joins.is_empty() {
        return Ok(None);
    }
    if from.joins.len() >= InnerJoinPlan::MAX_SOURCES || !select.optimizer_hints.is_empty() {
        return Err(SHAPE.into());
    }
    let mut aliases = Vec::new();
    let mut tables = Vec::new();
    let mut edges = vec![Vec::new(); from.joins.len() + 1];
    for (index, relation_ast) in std::iter::once(&from.relation)
        .chain(from.joins.iter().map(|j| &j.relation))
        .enumerate()
    {
        let (id, alias) = relation(relation_ast)?;
        if aliases.contains(&alias) || tables.iter().any(|(other, _)| other == &id) {
            return Err(SHAPE.into());
        }
        aliases.push(alias);
        tables.push((id, relation_ast));
        if index == 0 {
            continue;
        }
        add_edge(index, &from.joins[index - 1], &aliases, &mut edges)?;
    }
    let (root, key, literal) =
        root_filter(select.selection.as_ref().ok_or(SHAPE)?, &aliases, &edges)?;
    let mut order = vec![usize::MAX; tables.len()];
    let mut pending = vec![(root, key, None)];
    let mut relations = Vec::with_capacity(tables.len());
    let mut sources = Vec::with_capacity(tables.len());
    while let Some((index, key, parent)) = pending.pop() {
        let source = sources.len();
        order[index] = source;
        relations.push(tables[index].clone());
        sources.push(JoinSource {
            id: String::new(),
            primary_key: String::new(),
            key,
            parent,
            columns: Default::default(),
        });
        for (other, column, target) in edges[index].drain(..).rev() {
            if order[other] == usize::MAX {
                pending.push((other, target, Some(JoinParent { source, column })));
            }
        }
    }
    project(&select.projection, &aliases, &order, &mut sources)?;
    let shape = InnerJoinShape {
        query,
        relations,
        literal,
        plan: InnerJoinPlan { sources },
    };
    super::source::validate(&shape)?;
    Ok(Some(shape))
}
