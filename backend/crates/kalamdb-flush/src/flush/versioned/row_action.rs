#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RowAction {
    Publish,
    Tombstone,
    Remove,
    Preserve,
}
