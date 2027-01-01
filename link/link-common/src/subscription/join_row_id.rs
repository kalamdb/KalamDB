use std::sync::Arc;

/// Opaque identity of a joined row, local to a single JOIN subscription.
/// Valid until removal or the next reset. Equal projections may have distinct IDs.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JoinRowId(pub(super) Arc<[u64]>);
