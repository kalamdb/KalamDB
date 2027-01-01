use kalamdb_commons::websocket_messages::JoinLookup;
use kalamdb_commons::{schemas::TableDefinition, KalamDataType, TableId, TableType};
use sqlparser::ast::Value;
use std::sync::Arc;

use super::{shape::InnerJoinShape, SHAPE};

fn key_type(table: &TableDefinition, name: &str) -> Result<KalamDataType, String> {
    let col = table.columns.iter().find(|c| c.column_name == name).ok_or(SHAPE)?;
    if col.named_type_id().is_some()
        || col.is_array()
        || !matches!(
            col.data_type(),
            KalamDataType::Int | KalamDataType::BigInt | KalamDataType::Text
        )
    {
        return Err("Live JOIN keys must be INT, BIGINT or TEXT".into());
    }
    Ok(col.data_type())
}

pub(super) fn bind(
    shape: &mut InnerJoinShape<'_>,
    lookup: impl Fn(&TableId) -> Option<Arc<TableDefinition>>,
) -> Result<Vec<KalamDataType>, String> {
    let tables = shape
        .relations
        .iter()
        .map(|(id, _)| lookup(id).ok_or(SHAPE))
        .collect::<Result<Vec<_>, _>>()?;
    let mut types = Vec::with_capacity(tables.len());
    for (source, table) in shape.plan.sources.iter_mut().zip(&tables) {
        let fields = table.primary_key_fields();
        let [pk] = fields.as_slice() else {
            return Err(SHAPE.into());
        };
        if !matches!(table.table_type, TableType::User | TableType::Shared)
            || pk.column_name.starts_with('_')
            || source
                .columns
                .values()
                .any(|name| !table.columns.iter().any(|col| &col.column_name == name))
        {
            return Err(SHAPE.into());
        }
        key_type(table, &pk.column_name)?;
        source.primary_key = pk.column_name.clone();
        types.push(key_type(table, &source.key)?);
    }
    for (source, ty) in shape.plan.sources.iter().zip(&types) {
        if let Some(parent) = &source.parent {
            let base = &shape.plan.sources[parent.source];
            if (source.primary_key != source.key && base.primary_key != parent.column)
                || key_type(&tables[parent.source], &parent.column)? != *ty
            {
                return Err(SHAPE.into());
            }
        }
    }
    match (types[0], &shape.literal) {
        (KalamDataType::Text, Value::SingleQuotedString(_)) => {},
        (KalamDataType::Int, Value::Number(n, false)) if n.parse::<i32>().is_ok() => {},
        (KalamDataType::BigInt, Value::Number(n, false)) if n.parse::<i64>().is_ok() => {},
        _ => return Err("Live JOIN literal must match the join key type".into()),
    }
    Ok(types)
}

pub(super) fn lookup_literals(
    request: &JoinLookup,
    ty: KalamDataType,
) -> Result<Vec<Value>, String> {
    if request.keys.len() > JoinLookup::MAX_KEYS
        || serde_json::to_vec(&request.keys).map_err(|_| SHAPE)?.len() > JoinLookup::MAX_KEY_BYTES
    {
        return Err("Live JOIN lookup limit exceeded".into());
    }
    request
        .keys
        .iter()
        .map(|key| {
            let number = || key.as_i64().or_else(|| key.as_str()?.parse::<i64>().ok());
            match ty {
                KalamDataType::Text => {
                    key.as_str().map(|text| Value::SingleQuotedString(text.to_owned()))
                },
                KalamDataType::Int => number()
                    .and_then(|n| i32::try_from(n).ok())
                    .map(|n| Value::Number(n.to_string(), false)),
                KalamDataType::BigInt => number().map(|n| Value::Number(n.to_string(), false)),
                _ => None,
            }
            .ok_or_else(|| "Invalid live JOIN lookup key".into())
        })
        .collect()
}
