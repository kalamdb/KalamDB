use tokio::sync::{Mutex, Notify};

/// A pull handle for one shared socket registration. Closing a handle can
/// interrupt an outstanding read without taking the reader's lock first.
pub struct DartSyncSubscription {
    pub(crate) stream: Mutex<Option<kalam_client::SyncSubscription>>,
    pub(crate) cancelled: Notify,
}
