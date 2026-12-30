use std::{
    collections::BTreeMap,
    sync::{atomic::AtomicU64, Arc},
};

use datafusion::scalar::ScalarValue;
use kalamdb_commons::{
    ids::{RaftVersionId, VersionId},
    models::rows::Row,
    schemas::TableDefinition,
    TableType, UserId,
};
use kalamdb_sharding::{GroupId, ShardRouter};
use kalamdb_transactions::commit_sequence::{
    CommitSequenceSource, CommitSequenceTracker, SNAPSHOT_UNSET,
};

fn version(entry: u64) -> VersionId {
    RaftVersionId::try_new(entry, 0).unwrap().version()
}

fn table(name: &str) -> TableDefinition {
    TableDefinition::new_with_defaults("history".into(), name.into(), TableType::User, vec![], None)
        .unwrap()
}

#[test]
fn before_images_are_scoped_and_freed_when_the_last_reader_leaves() {
    let tracker = Arc::new(CommitSequenceTracker::new(0));
    let owner = UserId::new("owner");
    let other = UserId::new("other");
    let group = ShardRouter::new(1, 1).user_group_id(&owner);
    let items = table("items");
    let fields = Row::new(BTreeMap::new());
    tracker.observe_committed(group, 1);
    let pin = || tracker.pin_guard(group, &AtomicU64::new(SNAPSHOT_UNSET));
    let first = pin();
    tracker.remember_replacement(&items, Some(&owner), version(1), version(2), false, &fields);
    // A reader can arrive while a write is being persisted.
    let second = pin();
    tracker.observe_committed(group, 2);
    let later = pin();
    tracker.remember_replacement(&items, Some(&owner), version(2), version(3), true, &fields);
    tracker.observe_committed(group, 3);
    let read = |table: &TableDefinition, user: &UserId, entry| {
        tracker.snapshot_rows(table, Some(user), version(entry)).unwrap()
    };
    assert_eq!(read(&items, &owner, 1).len(), 1);
    assert!(!read(&items, &owner, 1)[0].deleted);
    assert!(read(&items, &owner, 2)[0].deleted);
    assert!(read(&items, &other, 1).is_empty());
    assert!(read(&table("other"), &owner, 1).is_empty());
    assert!(read(&items, &owner, 3).is_empty());
    drop(first);
    assert_eq!(read(&items, &owner, 1).len(), 1);
    drop(second);
    assert!(read(&items, &owner, 1).is_empty());
    assert_eq!(read(&items, &owner, 2).len(), 1);
    drop(later);
    assert!(read(&items, &owner, 2).is_empty());
}

#[test]
fn exhausted_history_fails_a_stale_snapshot_without_blocking_future_reads() {
    let tracker = Arc::new(CommitSequenceTracker::new(0));
    let items = table("items");
    let owner = UserId::new("owner");
    let group = GroupId::DataUserShard(0);
    tracker.observe_committed(group, 1);
    let pin = tracker.pin_guard(group, &AtomicU64::new(SNAPSHOT_UNSET));
    let fields = Row::new(BTreeMap::from([(
        "data".into(),
        ScalarValue::Binary(Some(vec![0; 32 * 1024 * 1024])),
    )]));
    tracker.remember_replacement(&items, Some(&owner), version(1), version(2), false, &fields);
    tracker.observe_committed(group, 2);
    assert!(tracker.snapshot_rows(&items, Some(&owner), version(1)).is_err());
    assert!(tracker.snapshot_rows(&items, Some(&owner), version(2)).unwrap().is_empty());
    drop(pin);
    assert!(tracker.snapshot_rows(&items, Some(&owner), version(1)).unwrap().is_empty());
}
