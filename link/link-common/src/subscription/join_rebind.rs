use kalamdb_commons::websocket_messages::JoinLookup;

use crate::models::{ClientMessage, SubscriptionRequest};

/// One socket command. The snapshot reads only the newly referenced keys.
/// With overlap the long-lived filter covers the entire set without a snapshot.
pub struct JoinRebind {
    pub previous: String,
    pub subscription: SubscriptionRequest,
    pub delta: JoinLookup,
    pub live: Option<(String, JoinLookup)>,
}

impl JoinRebind {
    /// Both transports must establish the replacement before retiring an
    /// overlapping filter, then read only the missing keys.
    pub fn commands(self) -> impl Iterator<Item = (ClientMessage, Option<JoinLookup>)> {
        let live = self.live.map(|(id, lookup)| {
            let subscription = SubscriptionRequest {
                id,
                sql: self.subscription.sql.clone(),
                options: None,
            };
            (ClientMessage::Subscribe { subscription }, Some(lookup))
        });
        live.into_iter().chain([
            (
                ClientMessage::Unsubscribe {
                    subscription_id: self.previous,
                },
                None,
            ),
            (
                ClientMessage::Subscribe {
                    subscription: self.subscription,
                },
                Some(self.delta),
            ),
        ])
    }

    pub fn ids(&self) -> (String, Option<String>) {
        (self.subscription.id.clone(), self.live.as_ref().map(|(id, _)| id.clone()))
    }

    pub fn frame_count(&self) -> usize {
        if self.live.is_some() {
            4
        } else {
            2
        }
    }
}
