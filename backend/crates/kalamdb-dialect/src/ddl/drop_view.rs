//! DROP VIEW [IF EXISTS] schema.view.
use kalamdb_commons::models::{SchemaId, TableId};
use sqlparser::ast::{ObjectType, Statement};

use crate::{ddl::DdlResult, parser::KalamParser};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropViewStatement {
    pub id: TableId,
    pub if_exists: bool,
}

impl DropViewStatement {
    pub fn parse(sql: &str, default_schema: &SchemaId) -> DdlResult<Self> {
        let Statement::Drop {
            object_type: ObjectType::View,
            names,
            if_exists,
            cascade: false,
            purge: false,
            temporary: false,
            table: None,
            ..
        } = KalamParser::parse_one(sql).map_err(|e| e.to_string())?
        else {
            return Err("Expected DROP VIEW [IF EXISTS] name without CASCADE".into());
        };
        let [name] = names.as_slice() else {
            return Err("DROP VIEW requires one view".into());
        };
        let parts = name
            .0
            .iter()
            .map(|part| part.as_ident().map(|id| id.value.as_str()))
            .collect::<Option<Vec<_>>>()
            .ok_or("Invalid view name")?;
        let id = match parts.as_slice() {
            [view] => TableId::try_from_namespace(default_schema.clone(), view)?,
            [schema, view] => TableId::try_from_strings(schema, view)?,
            _ => return Err("Expected [schema.]view".into()),
        };
        let schema = id.namespace_id();
        if schema.is_system_schema()
            || schema.is_pg_catalog()
            || schema.is_information_schema()
            || schema.is_datafusion_schema()
        {
            return Err("Cannot drop a catalog view".into());
        }
        Ok(Self { id, if_exists })
    }
}
