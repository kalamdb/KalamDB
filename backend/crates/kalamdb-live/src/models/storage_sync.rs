//! State for one bounded, storage-backed live query.
use std::sync::Arc;

use kalamdb_commons::{ids::VersionId, schemas::TableDefinition};

use crate::traits::LiveAuthorization;

/// The client acknowledges the actual last delivered version. A missing
/// acknowledgement target means the final page has already been produced.
#[derive(Debug, Clone)]
pub(crate) struct StorageSync {
    pub token: Arc<str>,
    pub table: Arc<TableDefinition>,
    pub authorization: Option<Arc<dyn LiveAuthorization>>,
    pub predicate: Option<Arc<str>>,
    pub through: Option<VersionId>,
    pub next_after: Option<VersionId>,
}
