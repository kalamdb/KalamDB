use super::{JoinedSubscription, SubscriptionManager};

pub(crate) enum LiveStream {
    Single(SubscriptionManager),
    Joined(JoinedSubscription),
}
