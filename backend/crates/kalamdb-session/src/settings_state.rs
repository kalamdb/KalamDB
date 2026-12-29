use std::{collections::HashMap, sync::Arc};

use kalamdb_commons::{TransactionId, UserId};

/// Named savepoint snapshot of session/local settings and optional local user.
pub(crate) type SavepointSnapshot = (
    String,
    Arc<HashMap<String, String>>,
    Arc<HashMap<String, String>>,
    Option<(TransactionId, UserId)>,
);

/// Copy-on-write snapshots keep savepoints cheap until a setting is changed.
#[derive(Debug, Default)]
pub(crate) struct SettingsState {
    /// Transaction property, unaffected by RESET ALL and savepoint rollback.
    pub read_only: bool,
    pub parsed_path: Option<(String, Arc<crate::SearchPath>)>,
    /// Resolved schema for the current path text and user. Recomputed only when
    /// either changes, or the previously chosen schema disappears.
    pub resolved_schema: Option<ResolvedSchema>,
    pub session: Arc<HashMap<String, String>>,
    pub local: Arc<HashMap<String, String>>,
    pub baseline: Option<Arc<HashMap<String, String>>>,
    pub local_user: Option<(TransactionId, UserId)>,
    pub savepoints: Vec<SavepointSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedSchema {
    pub text: String,
    pub user: String,
    pub schema: String,
}
