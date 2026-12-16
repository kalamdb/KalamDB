//! Models module for live query and consumer connections
//!
//! Contains shared data structures used by both:
//! - WebSocket live query subscriptions
//! - Topic consumer connections (long polling)

pub mod connection;
mod live_route;
mod storage_sync;
pub mod subscription;
mod sync_receipt;

pub(crate) use sync_receipt::SyncReceipt;
pub(crate) use storage_sync::StorageSync;

pub(crate) use connection::{epoch_millis, LoadCursor};
// Re-export commonly used types
pub use connection::{
    Accept, BufferedNotification, ConnectionEvent, ConnectionRegistration, ConnectionState,
    EventReceiver, EventSender, InitialLoadState, NotificationReceiver, NotificationSender,
    SharedConnectionState, SubscriptionFlowControl, SubscriptionHandle,
    SubscriptionRuntimeMetadata, SubscriptionState, EVENT_CHANNEL_CAPACITY,
    MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION, MAX_SUBSCRIPTIONS_PER_CONNECTION,
    NOTIFICATION_CHANNEL_CAPACITY,
};
pub use live_route::LiveRoute;
pub use subscription::{ChangeNotification, ChangeType, SubscriptionResult};
