//! Typed Dart procedure clients generated from [`ProcedureCatalog`].

use std::collections::HashSet;

use kalamdb_commons::TypeId;
use kalamdb_sql::contracts::{ContractField, ContractSnapshot, ContractTypeKind};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::rows::{escape_dart_string, row_class_context, DartColumn, RowClassContext};
use crate::workflow::schema::{
    naming::{pascal_case, snake_case, AssignedNames},
    output::line_docs,
    procedures::{ProcedureCatalog, ProcedureSpec},
    types::{render_field_type, TargetLang},
};

#[derive(Serialize)]
pub struct FunctionsContext {
    pub namespaces: Vec<NamespaceContext>,
}

#[derive(Serialize)]
pub struct NamespaceContext {
    pub object_ident: String,
    pub class_name: String,
    pub procedures: Vec<MethodContext>,
    pub has_queue: bool,
}

#[derive(Serialize)]
pub struct MethodContext {
    pub doc: String,
    pub result_ident: String,
    pub method_ident: String,
    pub has_params: bool,
    pub request_ident: String,
    pub schema: String,
    pub name: String,
    pub has_result: bool,
    pub return_block: String,
    pub queue_version: Option<u64>,
    pub local_path: String,
    pub local_alias: String,
    pub schema_path: String,
}

#[derive(Serialize)]
pub struct ResultAlias {
    pub doc: String,
    pub ident: String,
    pub ty: String,
}

pub fn procedure_types(
    snapshot: &ContractSnapshot,
    names: &AssignedNames,
    procedures: &ProcedureCatalog<'_>,
) -> (Vec<RowClassContext>, Vec<ResultAlias>) {
    let mut classes = Vec::new();
    let mut aliases = Vec::new();
    for spec in procedures.procedures() {
        if spec.has_params() {
            classes.push(row_class_context(
                &spec.request_ident(),
                spec.parameters(),
                names,
                snapshot,
                spec.comment(),
                false,
            ));
        }
        aliases.push(ResultAlias {
            doc: line_docs(spec.comment(), "/// "),
            ident: spec.result_ident(),
            ty: spec
                .return_type()
                .map(|ret| render_field_type(ret, names, TargetLang::Dart))
                .unwrap_or_else(|| "void".to_string()),
        });
    }
    (classes, aliases)
}

pub fn functions_context(
    snapshot: &ContractSnapshot,
    names: &AssignedNames,
    procedures: &ProcedureCatalog<'_>,
) -> FunctionsContext {
    FunctionsContext {
        namespaces: procedures
            .namespaces()
            .iter()
            .map(|namespace| NamespaceContext {
                object_ident: namespace.object_ident.clone(),
                class_name: namespace_client_class(namespace.schema),
                has_queue: namespace.procedures.iter().any(queueable),
                procedures: namespace
                    .procedures
                    .iter()
                    .map(|spec| method_context(spec, names, snapshot))
                    .collect(),
            })
            .collect(),
    }
}

fn namespace_client_class(schema: &str) -> String {
    format!("{}Functions", pascal_case(schema))
}

fn queueable(spec: &ProcedureSpec<'_>) -> bool {
    spec.routine.schema != "pg_catalog"
        && !spec
            .routine
            .language
            .as_deref()
            .is_some_and(|lang| lang.eq_ignore_ascii_case("internal"))
}

// Queue versions describe one wire signature, never the whole schema. A new
// unrelated table must not strand requests saved by an earlier app version.
fn queue_version(spec: &ProcedureSpec<'_>, snapshot: &ContractSnapshot) -> u64 {
    fn field_hash(
        field: &ContractField,
        snapshot: &ContractSnapshot,
        seen: &mut HashSet<TypeId>,
        hash: &mut Sha256,
    ) {
        hash.update(field.name.as_bytes());
        hash.update([0]);
        hash.update(field.type_name.as_bytes());
        hash.update([0, u8::from(field.not_null), u8::from(field.is_array)]);
        if let Some(id) = &field.type_id {
            hash.update(id.as_str().as_bytes());
            if seen.insert(id.clone()) {
                if let Some(ty) = snapshot.types.get(id.as_str()) {
                    match &ty.kind {
                        ContractTypeKind::Composite { fields } => {
                            for member in fields {
                                field_hash(member, snapshot, seen, hash);
                            }
                        },
                        ContractTypeKind::Enum { labels } => {
                            for label in labels {
                                hash.update(label.as_bytes());
                                hash.update([0]);
                            }
                        },
                        ContractTypeKind::Domain { base_type, .. } => {
                            field_hash(base_type, snapshot, seen, hash);
                        },
                        _ => {},
                    }
                }
            }
        }
        hash.update([0xff]);
    }

    let mut hash = Sha256::new();
    let mut seen = HashSet::new();
    for param in spec.parameters() {
        field_hash(param, snapshot, &mut seen, &mut hash);
    }
    if let Some(result) = spec.return_type() {
        hash.update([0xfe]);
        field_hash(result, snapshot, &mut seen, &mut hash);
    }
    // Stay inside the exact integer range on every Dart target.
    let digest = hash.finalize();
    digest[..6].iter().fold(0u64, |n, byte| n * 256 + u64::from(*byte)) + 1
}

fn method_context(
    spec: &ProcedureSpec<'_>,
    names: &AssignedNames,
    snapshot: &ContractSnapshot,
) -> MethodContext {
    let return_block = match spec.return_type() {
        None => String::new(),
        Some(field) => {
            let decode = DartColumn::from_field(field, names, snapshot).decode_expr("result");
            format!("    return {decode};\n")
        },
    };
    MethodContext {
        doc: line_docs(spec.comment(), "/// "),
        result_ident: spec.result_ident(),
        method_ident: spec.method_ident.clone(),
        has_params: spec.has_params(),
        request_ident: spec.request_ident(),
        schema: escape_dart_string(&spec.routine.schema).replace('$', "\\$"),
        name: escape_dart_string(&spec.routine.name).replace('$', "\\$"),
        local_alias: format!("local_{}", snake_case(&spec.request_ident())),
        local_path: format!(
            "{}/{}.dart",
            snake_case(&spec.routine.schema),
            snake_case(&spec.routine.name)
        ),
        schema_path: String::new(),
        queue_version: queueable(spec).then(|| queue_version(spec, snapshot)),
        has_result: spec.return_type().is_some(),
        return_block,
    }
}
