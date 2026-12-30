//! WebSocket subscription management for real-time updates.
//!
//! `models` (subscription models) is always available — no `tokio-runtime` needed.
//! The WebSocket manager requires the `tokio-runtime` feature.

mod checkpoint;
mod live_rows_config;
mod live_rows_event;
mod live_rows_materializer;
pub mod models;

pub use live_rows_config::LiveRowsConfig;
pub use live_rows_event::LiveRowsEvent;
pub use live_rows_materializer::LiveRowsMaterializer;
pub use models::{
    SubscriptionAckMode, SubscriptionConfig, SubscriptionInfo, SubscriptionOptions,
    SubscriptionRequest,
};

#[cfg(feature = "tokio-runtime")]
mod delivery;
mod indexed_join_row;
mod join_delta;
mod join_index;
mod join_keys;
mod join_output;
mod join_rebind;
mod join_row_id;
mod join_session;
mod join_step;
mod join_walk;
pub use {join_delta::JoinDelta, join_row_id::JoinRowId};
#[doc(hidden)]
pub use {
    join_rebind::JoinRebind, join_session::JoinSession, join_step::JoinStep,
    kalamdb_commons::websocket_messages::InnerJoinAck,
};
#[cfg(all(test, feature = "tokio-runtime"))]
mod join_regression_tests;
mod join_rows_materializer;
#[cfg(feature = "tokio-runtime")]
mod joined_subscription;
#[cfg(feature = "tokio-runtime")]
pub(crate) use joined_subscription::JoinedSubscription;
mod join_handoff;
#[cfg(feature = "tokio-runtime")]
mod live_rows_subscription;
#[cfg(feature = "tokio-runtime")]
mod live_stream;
#[cfg(feature = "tokio-runtime")]
pub(crate) use live_stream::LiveStream;
#[cfg(feature = "tokio-runtime")]
mod manager;
#[cfg(any(feature = "client-core", test))]
pub use checkpoint::filter_replayed_event;
#[cfg(feature = "tokio-runtime")]
pub(crate) use checkpoint::{batch_envelope, buffer_event, final_resume_seq};
#[cfg(feature = "client-core")]
pub(crate) use checkpoint::{event_progress, subscription_start_ready};
#[cfg(feature = "tokio-runtime")]
pub(crate) use delivery::SubscriptionDelivery;
#[cfg(feature = "tokio-runtime")]
pub use live_rows_subscription::LiveRowsSubscription;
#[cfg(feature = "tokio-runtime")]
pub use manager::SubscriptionManager;
