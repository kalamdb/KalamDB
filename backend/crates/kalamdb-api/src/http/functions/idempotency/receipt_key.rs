use kalamdb_commons::{models::RoutineId, UserId};

#[derive(Debug, Eq, Hash, PartialEq)]
pub(super) struct ReceiptKey {
    pub catalog: u64,
    pub user: UserId,
    pub routine: RoutineId,
    pub key: Box<str>,
}
