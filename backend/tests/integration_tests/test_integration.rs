//! Integration tests through the HTTP SQL and topic APIs.

// Include the common test support
#[path = "../common/testserver/mod.rs"]
mod test_support;

mod composite_primary_key;

// Topic pub/sub integration tests
mod topic_pubsub;
