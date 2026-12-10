use crate::VersionId;

/// A snapshot page that cannot be fetched until the preceding page commits.
pub(super) struct PendingNextBatch {
    pub(super) wire_id: String,
    pub(super) acknowledge_seq: VersionId,
    pub(super) last_seq: Option<VersionId>,
}
