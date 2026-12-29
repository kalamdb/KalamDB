//! Statement-scoped RLS checks for upserts on versioned tables.

use datafusion::{arrow::datatypes::SchemaRef, datasource::TableProvider};
use kalamdb_commons::{
    conversions::arrow_json_conversion::coerce_updates, ids::VersionId, models::rows::Row,
    PolicyCommand,
};
use kalamdb_rls::BoundAuthorization;
use kalamdb_sql::ParsedOnConflictAction;
use kalamdb_tables::KalamTableProvider;

use crate::{
    error::KalamDbError,
    sql::{
        executor::transaction_batch_insert::{
            LiteralOnConflictUpdateRows, OnConflictStagedMutation,
        },
        ExecutionContext,
    },
};

pub(super) struct UpsertAuthorization {
    schema: SchemaRef,
    insert: BoundAuthorization,
    update: Option<(BoundAuthorization, BoundAuthorization)>,
    returning: Option<BoundAuthorization>,
}

impl UpsertAuthorization {
    pub(super) async fn bind(
        provider: &KalamTableProvider,
        ctx: &ExecutionContext,
        snapshot: Option<VersionId>,
        statement: &LiteralOnConflictUpdateRows,
    ) -> Result<Self, KalamDbError> {
        let schema = provider.schema();
        // Validate targets even when the proposed key turns out to be new.
        if let ParsedOnConflictAction::DoUpdate(action) = &statement.action {
            for assignment in &action.assignments {
                let name = &assignment.column_name;
                if name.starts_with('_')
                    || name.eq_ignore_ascii_case(&statement.primary_key_column)
                    || schema.field_with_name(name).is_err()
                {
                    return Err(KalamDbError::InvalidOperation(format!(
                        "Invalid ON CONFLICT update column '{name}'"
                    )));
                }
            }
        }
        let bind = |command, check| {
            provider.bind_authorization(
                ctx.user_id(),
                if provider.is_user() && command != PolicyCommand::Select {
                    ctx.authenticated_role()
                } else {
                    ctx.user_role()
                },
                command,
                check,
                snapshot,
            )
        };
        // Check every candidate before probing for a conflict, including DO NOTHING.
        let insert = bind(PolicyCommand::Insert, true).await?;
        if !insert.authorizes_all(&statement.rows) {
            return Err(Self::denied());
        }
        let update = if matches!(statement.action, ParsedOnConflictAction::DoUpdate(_)) {
            Some((
                bind(PolicyCommand::Update, false).await?,
                bind(PolicyCommand::Update, true).await?,
            ))
        } else {
            None
        };
        let returning = if statement.returning.is_some() {
            Some(bind(PolicyCommand::Select, false).await?)
        } else {
            None
        };
        Ok(Self {
            schema,
            insert,
            update,
            returning,
        })
    }

    pub(super) fn check_update(
        &self,
        old: &Row,
        staged: &mut OnConflictStagedMutation,
    ) -> Result<(), KalamDbError> {
        let (using, check) = self.update.as_ref().ok_or_else(Self::denied)?;
        if !using.authorizes(old)
            || self.returning.as_ref().is_some_and(|select| !select.authorizes(old))
        {
            return Err(Self::denied());
        }
        // Evaluate the complete row with exactly the coerced values sent to storage.
        let updates = coerce_updates(staged.mutation.payload.clone(), &self.schema)
            .map_err(KalamDbError::InvalidOperation)?;
        staged.returned_row.values.extend(updates.values.clone());
        staged.mutation.payload = updates;
        if !check.authorizes(&staged.returned_row) {
            return Err(Self::denied());
        }
        Ok(())
    }

    pub(super) fn finish(&self, rows: &[Row]) -> Result<(), KalamDbError> {
        if !self.insert.is_current()
            || self
                .update
                .as_ref()
                .is_some_and(|(using, check)| !using.is_current() || !check.is_current())
            || self.returning.as_ref().is_some_and(|select| !select.authorizes_all(rows))
        {
            return Err(Self::denied());
        }
        Ok(())
    }

    fn denied() -> KalamDbError {
        KalamDbError::PermissionDenied("row-level security policy denied ON CONFLICT".into())
    }
}
