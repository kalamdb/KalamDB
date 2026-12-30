use super::JoinFeeds;
use crate::VersionId;

/// A single stream may resume a cursor. A JOIN always starts with fresh sources.
pub(crate) enum SubscriptionStart {
    Single {
        generation: u64,
        from: Option<VersionId>,
    },
    Joined(Box<JoinFeeds>),
}
