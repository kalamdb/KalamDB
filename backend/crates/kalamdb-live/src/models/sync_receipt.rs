//! A bounded resume hint, never a source of rows or permissions.
use std::sync::Arc;

use kalamdb_commons::{ids::VersionId, models::UserId, schemas::TableDefinition, Role};

use crate::traits::LiveAuthorization;

pub(crate) struct SyncReceipt {
    pub token: Arc<str>,
    pub checkpoint: Option<VersionId>,
    pub user: UserId,
    pub role: Role,
    pub query: Arc<str>,
    pub table: Arc<TableDefinition>,
    pub authorization: Option<Arc<dyn LiveAuthorization>>,
    pub filtered: bool,
}

impl SyncReceipt {
    pub fn matches(&self, other: &Self) -> bool {
        self.user == other.user
            && self.role == other.role
            && self.query == other.query
            && self.table.created_at == other.table.created_at
            && self.table.schema_version == other.table.schema_version
            && self.table.shared_version_domain() == other.table.shared_version_domain()
            && self.authorization.is_some() == other.authorization.is_some()
    }
}
