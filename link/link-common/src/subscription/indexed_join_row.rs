use crate::models::RowData;

/// Charge projection size once, when the source changes. A parent can be
/// repeated in many output rows without repeating its JSON serialization.
pub(super) struct IndexedJoinRow {
    pub row: RowData,
    pub source_bytes: usize,
    pub projected_bytes: usize,
}
