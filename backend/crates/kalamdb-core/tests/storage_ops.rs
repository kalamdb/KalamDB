//! Linked together so CI does not link the full engine once per source file.

#[path = "support/mod.rs"]
mod support;

#[path = "storage/shared_live_and_restart.rs"]
mod shared_live_and_restart;
#[path = "storage/shared_shard_ownership.rs"]
mod shared_shard_ownership;
#[path = "storage/test_flush_operations.rs"]
mod test_flush_operations;
#[path = "storage/test_manifest_cache.rs"]
mod test_manifest_cache;
#[path = "storage/test_manifest_operations.rs"]
mod test_manifest_operations;
