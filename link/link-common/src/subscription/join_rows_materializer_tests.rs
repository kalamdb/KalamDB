use std::{collections::BTreeMap, time::Instant};

use kalamdb_commons::{
    websocket_messages::{JoinParent, JoinSource},
    BatchControl,
};
use serde_json::json;

use super::*;
use crate::subscription::join_handoff::JoinHandoff;

impl JoinRowsMaterializer {
    fn apply(
        &mut self,
        plan: &InnerJoinPlan,
        index: usize,
        event: ChangeEvent,
    ) -> Result<Option<LiveRowsEvent>> {
        let ready = self.apply_events(plan, index, [event], None)?;
        Ok(ready.then(|| self.snapshot(plan)))
    }
}

fn batch(value: Value, more: bool) -> ChangeEvent {
    ChangeEvent::InitialDataBatch {
        subscription_id: "source".into(),
        rows: serde_json::from_value(value).unwrap(),
        batch_control: BatchControl::new(0, more, None),
    }
}

fn plan() -> InnerJoinPlan {
    InnerJoinPlan {
        sources: vec![
            JoinSource {
                id: "first".into(),
                primary_key: "message".into(),
                key: "channel".into(),
                parent: None,
                columns: BTreeMap::from([("body".into(), "body".into())]),
            },
            JoinSource {
                id: "second".into(),
                primary_key: "id".into(),
                key: "id".into(),
                parent: Some(JoinParent {
                    source: 0,
                    column: "channel".into(),
                }),
                columns: BTreeMap::from([("name".into(), "name".into())]),
            },
        ],
    }
}

#[test]
fn join_limits_stop_oversized_snapshots_without_returning_a_prefix() {
    let plan = plan();
    let mut join = JoinRowsMaterializer::new(&plan);
    let children = (0..=MAX_SOURCE_ROWS)
        .map(|id| json!({"message":id,"channel":42,"body":"a"}))
        .collect();
    let result = join.apply(&plan, 0, batch(Value::Array(children), false));
    assert!(result.unwrap_err().to_string().contains("source data exceeds"));

    let mut join = JoinRowsMaterializer::new(&plan);
    let parent = batch(json!([{"id":42, "name":"x".repeat(MAX_BYTES / 8)}]), false);
    assert!(join.apply(&plan, 1, parent).unwrap().is_none());
    let children = (0..8).map(|id| json!({"message":id,"channel":42,"body":"a"})).collect();
    let result = join.apply(&plan, 0, batch(Value::Array(children), false));
    assert!(result.unwrap_err().to_string().contains("result exceeds"));
}

#[test]
fn join_waits_for_both_sources_and_preserves_partial_updates() {
    let plan = plan();
    let mut join = JoinRowsMaterializer::new(&plan);
    let children = batch(
        json!([
            {"message":1,"channel":42,"body":"a"},
            {"message":2,"channel":null,"body":"b"},
            {"message":3,"channel":"42","body":"c"}
        ]),
        true,
    );
    assert!(join.apply(&plan, 0, children).unwrap().is_none());
    assert!(join
        .apply(&plan, 1, batch(json!([{"id":42,"name":"x"}]), false))
        .unwrap()
        .is_none());
    let result = join.apply(&plan, 0, batch(json!([]), false)).unwrap();
    let Some(LiveRowsEvent::Rows { rows, .. }) = result else {
        panic!("missing result")
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["body"].as_str(), Some("a"));
    let update = ChangeEvent::Update {
        subscription_id: "first".into(),
        rows: serde_json::from_value(json!([{"message":1,"body":null}])).unwrap(),
        old_rows: serde_json::from_value(json!([{"message":1,"body":"a"}])).unwrap(),
    };
    let Some(LiveRowsEvent::Rows { rows, .. }) = join.apply(&plan, 0, update).unwrap() else {
        panic!("missing result")
    };
    assert!(rows[0]["body"].is_null());
    assert_eq!(rows[0]["name"].as_str(), Some("x"));
}

fn third_source(parent: usize, column: &str, key: &str) -> JoinSource {
    JoinSource {
        id: "third".into(),
        primary_key: "id".into(),
        key: key.into(),
        parent: Some(JoinParent {
            source: parent,
            column: column.into(),
        }),
        columns: BTreeMap::from([("label".into(), "label".into())]),
    }
}

#[test]
fn lookup_deduplicates_keys_and_waits_for_replacements() {
    let mut plan = plan();
    plan.sources.push(third_source(0, "sender", "id"));
    let mut join = JoinRowsMaterializer::new(&plan);
    let data = json!([
        {"message":1,"channel":42,"sender":"a","body":"one"},
        {"message":2,"channel":42,"sender":"a","body":"two"},
        {"message":3,"channel":42,"sender":null,"body":"none"}
    ]);
    for (i, b) in [data, json!([{"id":42,"name":"room"}]), json!([])].into_iter().enumerate() {
        assert!(join.apply(&plan, i, batch(b, false)).unwrap().is_none());
    }
    let lookup = join.pending.take().unwrap();
    assert_eq!(lookup.source, 2);
    assert_eq!(lookup.keys, vec![json!("a")]);
    let Some(LiveRowsEvent::Rows { rows, .. }) =
        join.apply(&plan, 2, batch(json!([{"id":"a","label":"A"}]), false)).unwrap()
    else {
        panic!("missing lookup")
    };
    assert_eq!(rows.len(), 2);
    let delete = |id| ChangeEvent::Delete {
        subscription_id: "first".into(),
        old_rows: serde_json::from_value(json!([{"message":id}])).unwrap(),
    };
    assert!(join.apply(&plan, 0, delete(1)).unwrap().is_some());
    assert!(join.pending.is_none());
    assert!(join.apply(&plan, 0, delete(2)).unwrap().is_none());
    assert!(join.pending.take().unwrap().keys.is_empty());
    assert!(join.sources[2].rows.is_empty());
}

#[test]
fn selective_join_prunes_unmatched_messages_before_expanding_labels() {
    let mut plan = plan();
    plan.sources.push(third_source(1, "id", "channel"));
    let mut users = third_source(0, "sender", "id");
    users.id = "users".into();
    users.columns.clear();
    plan.sources.push(users);
    let mut join = JoinRowsMaterializer::new(&plan);
    let messages = (0..300)
        .map(|id| json!({"message":id,"channel":42,"body":"one","sender":id}))
        .collect();
    let labels = (0..300).map(|id| json!({"id":id,"channel":42,"label":"test"})).collect();
    join.apply(&plan, 0, batch(Value::Array(messages), false)).unwrap();
    join.apply(&plan, 1, batch(json!([{"id":42,"name":"room"}]), false)).unwrap();
    join.apply(&plan, 2, batch(Value::Array(labels), false)).unwrap();
    join.apply(&plan, 3, batch(json!([]), false)).unwrap();
    assert_eq!(join.pending.take().unwrap().source, 3);
    let Some(LiveRowsEvent::Rows { rows, .. }) =
        join.apply(&plan, 3, batch(json!([{"id":7}]), false)).unwrap()
    else {
        panic!("missing joined rows")
    };
    assert_eq!(rows.len(), 300);
}

#[test]
fn bounded_fanout_rejects_large_products_before_emitting_partial_rows() {
    let mut plan = plan();
    plan.sources.push(third_source(1, "id", "channel"));
    let mut join = JoinRowsMaterializer::new(&plan);
    let messages = (0..101).map(|id| json!({"message":id,"channel":42,"body":"one"})).collect();
    let labels = (0..101).map(|id| json!({"id":id,"channel":42,"label":"test"})).collect();
    join.apply(&plan, 0, batch(Value::Array(messages), false)).unwrap();
    join.apply(&plan, 1, batch(json!([{"id":42,"name":"room"}]), false)).unwrap();
    let error = join.apply(&plan, 2, batch(Value::Array(labels), false)).unwrap_err();
    assert!(error.to_string().contains("row limit"));
}

#[test]
fn new_keys_do_not_evict_live_rows_or_retry_absent_keys() {
    let mut plan = plan();
    plan.sources.push(third_source(0, "sender", "id"));
    let mut join = JoinRowsMaterializer::new(&plan);
    for (i, data) in [
        json!([{"message":1,"channel":42,"sender":7,"body":"a"},
               {"message":2,"channel":42,"sender":9,"body":"b"}]),
        json!([{"id":42,"name":"room"}]),
        json!([]),
    ]
    .into_iter()
    .enumerate()
    {
        join.apply(&plan, i, batch(data, false)).unwrap();
    }
    assert_eq!(join.pending.take().unwrap().keys.len(), 2);
    // Key 9 is covered even though the snapshot had no visible row for it.
    join.apply(&plan, 2, batch(json!([{"id":7,"label":"seven"}]), false)).unwrap();
    let insert = |id, sender| ChangeEvent::Insert {
        subscription_id: "first".into(),
        rows: serde_json::from_value(
            json!([{"message":id,"channel":42,"sender":sender,"body":"c"}]),
        )
        .unwrap(),
    };
    assert!(join.apply(&plan, 0, insert(3, 15)).unwrap().is_none());
    let delta = join.pending.take().unwrap();
    assert_eq!(delta.keys, [json!(15)]);
    let live = join.live_filter(&delta).unwrap();
    assert_eq!(
        live.keys.into_iter().collect::<HashSet<_>>(),
        HashSet::from([json!(7), json!(9), json!(15)])
    );
    assert_eq!(join.sources[2].rows.len(), 1);
    let mut handoff = Some(JoinHandoff::new(2, "old".into(), "source".into(), "third".into()));
    let rename = ChangeEvent::Update {
        subscription_id: "third".into(),
        rows: serde_json::from_value(json!([{"id":7,"label":"renamed"}])).unwrap(),
        old_rows: serde_json::from_value(json!([{"id":7,"label":"seven"}])).unwrap(),
    };
    let mut delta = JoinDelta::default();
    assert!(
        !JoinHandoff::deliver(&mut handoff, &mut join, &plan, 2, rename, Some(&mut delta)).unwrap()
    );
    assert!(JoinHandoff::deliver(
        &mut handoff,
        &mut join,
        &plan,
        2,
        batch(json!([{"id":15,"label":"new"}]), false),
        Some(&mut delta),
    )
    .unwrap());
    assert_eq!(delta.upserts.len(), 2);
    let rows = join.output.snapshot();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|row| row["label"].as_str() == Some("renamed")));
    assert!(join.apply(&plan, 0, insert(4, 9)).unwrap().is_some());
    assert!(join.pending.is_none());
}

#[test]
fn moving_between_overlapping_filters_preserves_the_new_match_in_either_order() {
    let mut plan = plan();
    plan.sources.push(third_source(0, "message", "owner"));
    for insert_first in [true, false] {
        let mut join = JoinRowsMaterializer::new(&plan);
        for (i, data) in [
            json!([{"message":1,"channel":42,"body":"a"}]),
            json!([{"id":42,"name":"room"}]),
            json!([]),
        ]
        .into_iter()
        .enumerate()
        {
            join.apply(&plan, i, batch(data, false)).unwrap();
        }
        assert_eq!(join.pending.take().unwrap().keys, [json!(1)]);
        join.apply(&plan, 2, batch(json!([{"id":77,"owner":1,"label":"x"}]), false))
            .unwrap();
        let parent = ChangeEvent::Insert {
            subscription_id: "first".into(),
            rows: serde_json::from_value(json!([{"message":2,"channel":42,"body":"b"}])).unwrap(),
        };
        assert!(join.apply(&plan, 0, parent).unwrap().is_none());
        assert_eq!(join.pending.take().unwrap().keys, [json!(2)]);
        let mut handoff = Some(JoinHandoff::new(2, "old".into(), "source".into(), "new".into()));
        let add = ChangeEvent::Insert {
            subscription_id: "new".into(),
            rows: serde_json::from_value(json!([{"id":77,"owner":2,"label":"x"}])).unwrap(),
        };
        let revoke = ChangeEvent::Delete {
            subscription_id: "old".into(),
            old_rows: serde_json::from_value(json!([{"id":77}])).unwrap(),
        };
        let mut events = [add, revoke];
        if !insert_first {
            events.reverse();
        }
        for event in events {
            assert!(!JoinHandoff::deliver(&mut handoff, &mut join, &plan, 2, event, None).unwrap());
        }
        assert!(JoinHandoff::deliver(
            &mut handoff,
            &mut join,
            &plan,
            2,
            batch(json!([]), false),
            None
        )
        .unwrap());
        assert!(handoff.is_none());
        let rows = join.output.snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["body"].as_str(), Some("b"));
    }
}

#[test]
fn lookup_changes_cancel_within_a_batch_and_ignore_unrelated_edits() {
    let mut plan = plan();
    plan.sources.push(third_source(0, "sender", "id"));
    let mut join = JoinRowsMaterializer::new(&plan);
    for (index, data) in [
        json!([{"message":1,"channel":42,"sender":"a","body":"one"},
               {"message":2,"channel":42,"sender":"b","body":"two"}]),
        json!([{"id":42,"name":"room"}]),
        json!([]),
    ]
    .into_iter()
    .enumerate()
    {
        join.apply(&plan, index, batch(data, false)).unwrap();
    }
    join.pending.take().unwrap();
    join.apply(&plan, 2, batch(json!([{"id":"a","label":"A"},{"id":"b","label":"B"}]), false))
        .unwrap();
    let edit = |rows| ChangeEvent::Update {
        subscription_id: "first".into(),
        rows: serde_json::from_value(rows).unwrap(),
        old_rows: serde_json::from_value(json!([{"message":1},{"message":2}])).unwrap(),
    };
    for rows in [
        json!([{"message":1,"body":"edited"}]),
        json!([{"message":1,"sender":"b"},{"message":2,"sender":"a"}]),
    ] {
        let Some(LiveRowsEvent::Rows { rows, .. }) = join.apply(&plan, 0, edit(rows)).unwrap()
        else {
            panic!("stable key set must be ready immediately")
        };
        assert_eq!(rows.len(), 2);
        assert!(join.pending.is_none());
    }
    assert!(join
        .apply(&plan, 0, edit(json!([{"message":1,"sender":null},{"message":2,"sender":"c"}])))
        .unwrap()
        .is_none());
    let delta = join.pending.take().unwrap();
    assert_eq!(delta.keys, [json!("c")]);
    assert!(join.live_filter(&delta).is_none());
    assert!(join.sources[2].rows.is_empty());
}

#[test]
fn dependent_key_limits_apply_to_distinct_keys_and_encoded_bytes() {
    let mut plan = plan();
    plan.sources.push(third_source(0, "sender", "id"));
    for keys in [
        (0..=JoinLookup::MAX_KEYS).map(|key| json!(key)).collect::<Vec<_>>(),
        vec![json!("x".repeat(JoinLookup::MAX_KEY_BYTES))],
    ] {
        let mut join = JoinRowsMaterializer::new(&plan);
        join.apply(&plan, 1, batch(json!([{"id":42,"name":"room"}]), false)).unwrap();
        join.apply(&plan, 2, batch(json!([]), false)).unwrap();
        let rows = keys.into_iter().enumerate().map(|(message,sender)|
            json!({"message":message,"channel":42,"sender":sender,"body":"text"})).collect();
        let error = join.apply(&plan, 0, batch(Value::Array(rows), false)).unwrap_err();
        assert!(error.to_string().contains("keys"), "{error}");
        assert!(join.pending.is_none());
    }
}

fn profile_fixture(total: usize, affected: usize) -> (InnerJoinPlan, JoinRowsMaterializer) {
    let mut plan = plan();
    plan.sources.push(third_source(0, "sender", "id"));
    let mut join = JoinRowsMaterializer::new(&plan);
    let rows = (0..total)
        .map(|message| {
            json!({
                "message":message,"channel":42,"sender":if message < affected {7} else {9},
                "body":format!("message {message}")
            })
        })
        .collect();
    join.apply(&plan, 0, batch(Value::Array(rows), false)).unwrap();
    join.apply(&plan, 1, batch(json!([{"id":42,"name":"room"}]), false)).unwrap();
    join.apply(&plan, 2, batch(json!([]), false)).unwrap();
    join.pending.take().unwrap();
    let loaded = join
        .apply(
            &plan,
            2,
            batch(json!([{"id":7,"label":"first"},{"id":9,"label":"other"}]), false),
        )
        .unwrap();
    assert!(matches!(loaded,Some(LiveRowsEvent::Rows{rows,..}) if rows.len() == total));
    (plan, join)
}

fn rename_profile(revision: usize) -> ChangeEvent {
    ChangeEvent::Update {
        subscription_id: "third".into(),
        rows: serde_json::from_value(json!([{"id":7,"label":format!("rename-{revision}")}]))
            .unwrap(),
        old_rows: serde_json::from_value(json!([{"id":7}])).unwrap(),
    }
}

/// Run manually with nextest --run-ignored only --success-output immediate.
/// Exercise the same incoming updates with populated output, excluding setup.
#[test]
#[ignore = "manual live JOIN output benchmark"]
fn benchmark_join_profile_changes() {
    for (total, affected) in [(1000, 10), (8000, 10), (8000, 1000), (8000, 8000)] {
        for mode in ["delta", "retained", "snapshot"] {
            let (plan, mut join) = profile_fixture(total, affected);
            // Retaining the prior result exercises copy-on-write, as in a UI.
            let mut view = (mode == "retained").then(|| join.reset_delta().upserts);
            let changes: Vec<_> = (0..35).map(rename_profile).collect();
            let mut times = Vec::new();
            for (i, change) in changes.into_iter().enumerate() {
                let mut delta = JoinDelta::default();
                let now = Instant::now();
                let ready = join
                    .apply_events(&plan, 2, [change], (mode != "snapshot").then_some(&mut delta))
                    .unwrap();
                let rows = (mode == "snapshot").then(|| join.snapshot(&plan));
                let elapsed = now.elapsed();
                assert!(ready);
                assert_eq!(join.output.projected, affected);
                assert!(delta.removed.is_empty() && !delta.reset);
                let label = format!("rename-{i}");
                if let Some(LiveRowsEvent::Rows { rows, .. }) = rows {
                    assert_eq!(rows.len(), total);
                    assert_eq!(
                        rows.iter().filter(|r| r["label"].as_str() == Some(label.as_str())).count(),
                        affected
                    );
                } else {
                    assert_eq!(delta.upserts.len(), affected);
                    assert!(delta
                        .upserts
                        .values()
                        .all(|r| r["label"].as_str() == Some(label.as_str())));
                    if let Some(view) = &mut view {
                        view.extend(delta.upserts);
                        assert_eq!(view.len(), total);
                    }
                }
                if i >= 5 {
                    times.push(elapsed);
                }
            }
            times.sort_unstable();
            eprintln!(
                "profile {mode} total={total} affected={affected} median={:?} p95={:?}",
                times[15], times[28]
            );
        }
    }
}

#[test]
fn only_matching_output_rows_are_projected_for_a_profile_edit() {
    let (plan, mut join) = profile_fixture(1000, 10);

    let Some(LiveRowsEvent::Rows { rows, .. }) = join.apply(&plan, 2, rename_profile(1)).unwrap()
    else {
        panic!("missing snapshot")
    };
    assert_eq!(rows.len(), 1000);
    assert_eq!(rows.iter().filter(|r| r["label"].as_str() == Some("rename-1")).count(), 10);
    assert_eq!(join.output.projected, 10);
}

#[test]
fn oversized_profile_patch_fails_before_copying_to_output() {
    let (plan, mut join) = profile_fixture(20, 16);
    let change = ChangeEvent::Update {
        subscription_id: "third".into(),
        rows: serde_json::from_value(json!([{"id":7,"label":"x".repeat(MAX_BYTES / 8)}])).unwrap(),
        old_rows: serde_json::from_value(json!([{"id":7}])).unwrap(),
    };
    let error = join.apply_events(&plan, 2, [change], None).unwrap_err();
    assert!(error.to_string().contains("result exceeds"), "{error}");
    assert_eq!(join.output.projected, 0);
}

#[test]
fn repeated_edits_coalesce_and_preserve_previous_projections() {
    let (plan, mut join) = profile_fixture(20, 10);
    let before = join.reset_delta();
    let mut change = JoinDelta::default();
    assert!(join
        .apply_events(&plan, 2, [rename_profile(1), rename_profile(10)], Some(&mut change))
        .unwrap());
    assert_eq!(change.upserts.len(), 10);
    assert_eq!(join.output.projected, 10);
    for (id, row) in change.upserts {
        assert_eq!(row["label"].as_str(), Some("rename-10"));
        assert_eq!(before.upserts[&id]["label"].as_str(), Some("first"));
    }
    let mut noop = JoinDelta::default();
    assert!(join
        .apply_events(&plan, 2, [rename_profile(2), rename_profile(10)], Some(&mut noop))
        .unwrap());
    assert!(!noop.reset && noop.upserts.is_empty() && noop.removed.is_empty());
    assert_eq!(join.output.projected, 0);
}

#[test]
fn each_child_on_a_separate_branch_matches_every_sibling() {
    // Two messages x three labels through one room. None of the IDs are projected.
    let mut plan = plan();
    plan.sources.push(third_source(1, "id", "channel"));
    let mut join = JoinRowsMaterializer::new(&plan);
    let messages =
        json!([{"message":1,"channel":42,"body":"a"},{"message":2,"channel":42,"body":"b"}]);
    join.apply(&plan, 0, batch(messages, false)).unwrap();
    join.apply(&plan, 1, batch(json!([{"id":42,"name":"room"}]), false)).unwrap();
    let mut initial = JoinDelta::default();
    assert!(join
        .apply_events(&plan, 2, [batch(json!([]), false)], Some(&mut initial))
        .unwrap());
    assert!(initial.reset && initial.upserts.is_empty());

    let insert = ChangeEvent::Insert {
        subscription_id: "third".into(),
        rows: serde_json::from_value(json!([
            {"id":11,"channel":42,"label":"x"},
            {"id":12,"channel":42,"label":"y"},
            {"id":13,"channel":42,"label":"z"}
        ]))
        .unwrap(),
    };
    let mut loaded = JoinDelta::default();
    assert!(join.apply_events(&plan, 2, [insert], Some(&mut loaded)).unwrap());
    assert!(!loaded.reset && loaded.removed.is_empty());
    assert_eq!(loaded.upserts.len(), 6);

    let edit = ChangeEvent::Update {
        subscription_id: "first".into(),
        rows: serde_json::from_value(json!([{"message":1,"body":"edited"}])).unwrap(),
        old_rows: serde_json::from_value(json!([{"message":1}])).unwrap(),
    };
    let mut changed = JoinDelta::default();
    assert!(join.apply_events(&plan, 0, [edit], Some(&mut changed)).unwrap());
    assert_eq!(join.output.projected, 3);
    assert_eq!(changed.upserts.len(), 3);
    for (id, row) in changed.upserts {
        assert_eq!(loaded.upserts[&id]["body"].as_str(), Some("a"));
        assert_eq!(row["body"].as_str(), Some("edited"));
    }

    let delete = ChangeEvent::Delete {
        subscription_id: "third".into(),
        old_rows: serde_json::from_value(json!([{"id":12}])).unwrap(),
    };
    let mut removed = JoinDelta::default();
    assert!(join.apply_events(&plan, 2, [delete], Some(&mut removed)).unwrap());
    assert_eq!(join.output.projected, 0);
    assert!(removed.upserts.is_empty());
    assert_eq!(removed.removed.len(), 2);
    for id in removed.removed {
        assert_eq!(loaded.upserts[&id]["label"].as_str(), Some("y"));
    }
    assert_eq!(join.output.snapshot().len(), 4);
}

#[test]
fn replayed_partial_and_full_rows_do_not_schedule_output_work() {
    let (plan, mut join) = profile_fixture(50, 30);
    let row = |v| serde_json::from_value(v).unwrap();
    let previous: RowData = row(json!({"id":7}));
    join.upsert(&plan.sources[2], 2, row(json!({"id":7,"label":"first"})), None)
        .unwrap();
    join.upsert(&plan.sources[2], 2, row(json!({"id":7})), Some(&previous)).unwrap();
    assert!(join.sources[2].edited.is_empty());
    assert!(join.sources[2].dirty.is_empty());
}

#[test]
fn encoded_size_matches_wire_bytes_for_escaped_and_multibyte_values() {
    let batch = json!([{"display_name": "Δ\n\"🦀", "key": i64::MIN}, null]);
    assert_eq!(encoded_size(&batch).unwrap(), serde_json::to_vec(&batch).unwrap().len());
}
