//! Shared targeting logic for RLS membership mutations.
//!
//! Both synchronous epoch bumping (`shared_table_authorization`) and live-subscription
//! lease invalidation (`live_memberships`) need the same answer: for a given
//! `(principal_column, inputs)` dependency and set of `(row, Option<other>)` row images,
//! did the mutation affect specific string principals or must it invalidate globally?

use datafusion::scalar::ScalarValue;

pub(super) enum ScopeMutationImpact<'a> {
    Global,
    Principals(Vec<&'a str>),
}

pub(super) fn scope_mutation_impact<'a, T: 'a>(
    principal_column: &str,
    inputs: &[String],
    images: &[(&'a T, Option<&'a T>)],
    value: &impl Fn(&'a T, &str) -> Option<&'a ScalarValue>,
) -> ScopeMutationImpact<'a> {
    if images.is_empty() {
        return ScopeMutationImpact::Global;
    }

    let mut principals = Vec::new();
    for &(row, other) in images {
        if other.is_some_and(|other| {
            std::iter::once(principal_column).chain(inputs.iter().map(String::as_str)).all(
                |col_name| {
                    matches!(
                        (value(row, col_name), value(other, col_name)),
                        (Some(a), Some(b)) if a == b
                    )
                },
            )
        }) {
            continue;
        }
        match value(row, principal_column) {
            Some(
                ScalarValue::Utf8(Some(id))
                | ScalarValue::LargeUtf8(Some(id))
                | ScalarValue::Utf8View(Some(id)),
            ) => principals.push(id.as_str()),
            _ => return ScopeMutationImpact::Global,
        }
    }

    ScopeMutationImpact::Principals(principals)
}
