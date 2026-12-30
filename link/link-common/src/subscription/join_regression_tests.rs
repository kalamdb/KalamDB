//! Compare a changing four-table INNER JOIN with a fresh nested-loop join.
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use kalamdb_commons::{
    websocket_messages::{InnerJoinPlan, JoinParent, JoinSource},
    BatchControl,
};
use serde_json::{json, Value};

use super::{join_rows_materializer::JoinRowsMaterializer, JoinDelta, JoinRowId};
use crate::models::{ChangeEvent, RowData};

fn source(id: &str, key: &str, parent: Option<(usize, &str)>) -> JoinSource {
    JoinSource {
        id: id.into(),
        key: key.into(),
        primary_key: "id".into(),
        parent: parent.map(|(source, column)| JoinParent {
            source,
            column: column.into(),
        }),
        columns: [(id.into(), "label".into())].into(),
    }
}

fn batch(rows: Vec<Value>) -> ChangeEvent {
    ChangeEvent::InitialDataBatch {
        subscription_id: "source".into(),
        rows: serde_json::from_value(Value::Array(rows)).unwrap(),
        batch_control: BatchControl::new(0, false, None),
    }
}

// Independent of the plan, feed filters and incremental indexes. Keep duplicate
// projections, since multiple files can have the same displayed name.
fn full_join(tables: &[HashMap<usize, Value>; 4]) -> Vec<Value> {
    let [rooms, messages, users, files] = tables;
    let mut rows = Vec::new();
    for room in rooms.values().filter(|r| r["id"] == 0) {
        for message in messages.values().filter(|m| m["room"] == room["id"]) {
            for user in users.values().filter(|u| u["id"] == message["sender"]) {
                for file in files.values().filter(|f| f["message"] == message["id"]) {
                    rows.push(json!({
                        "room":room["label"], "message":message["label"],
                        "user":user["label"], "file":file["label"]
                    }));
                }
            }
        }
    }
    rows
}

#[test]
fn delta_view_tracks_full_join_through_repeated_branch_changes() {
    let plan = InnerJoinPlan {
        sources: vec![
            source("room", "id", None),
            source("message", "room", Some((0, "id"))),
            source("user", "id", Some((1, "sender"))),
            source("file", "message", Some((1, "id"))),
        ],
    };
    let mut join = JoinRowsMaterializer::new(&plan);
    let mut tables: [HashMap<usize, Value>; 4] = Default::default();
    let mut watched = [vec![json!(0)], vec![json!(0)], vec![], vec![]];
    let mut view: HashMap<JoinRowId, Arc<RowData>> = HashMap::new();
    let mut initial = JoinDelta::default();
    for index in 0..4 {
        let ready = join.apply_events(&plan, index, [batch(vec![])], Some(&mut initial)).unwrap();
        assert_eq!(ready, index == 3);
    }
    assert!(initial.reset && initial.upserts.is_empty());

    // A fixed seed makes every edit, move, deletion and reinsertion reproducible.
    let mut seed = 42_u32;
    let mut pick = |n: usize| {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (seed >> 16) as usize % n
    };
    let mut changed = 0;
    for step in 0..600 {
        let index = pick(4);
        let id = pick([1, 6, 4, 12][index]);
        let input = &plan.sources[index];
        let visible = |r: &Value| watched[index].contains(&r[&input.key]);
        let previous = tables[index].remove(&id).filter(visible);
        let next = if pick(5) == 0 {
            None
        } else {
            let mut row = json!({"id":id,"label":pick(3)});
            if index == 1 {
                row["room"] = json!(usize::from(pick(6) == 0));
                row["sender"] = if pick(6) == 0 {
                    Value::Null
                } else {
                    json!(pick(4))
                };
            } else if index == 3 {
                row["message"] = json!(pick(6));
            }
            tables[index].insert(id, row.clone());
            Some(row).filter(visible)
        };
        let subscription_id = input.id.clone();
        let event = match (previous, next) {
            (None, None) => continue,
            (None, Some(row)) => ChangeEvent::Insert {
                subscription_id,
                rows: vec![serde_json::from_value(row).unwrap()],
            },
            (Some(old), None) => ChangeEvent::Delete {
                subscription_id,
                old_rows: vec![serde_json::from_value(old).unwrap()],
            },
            (Some(old), Some(row)) => ChangeEvent::Update {
                subscription_id,
                rows: vec![serde_json::from_value(row).unwrap()],
                old_rows: vec![serde_json::from_value(old).unwrap()],
            },
        };
        let mut delta = JoinDelta::default();
        let mut ready = join.apply_events(&plan, index, [event], Some(&mut delta)).unwrap();
        let mut lookups = 0;
        while !ready {
            lookups += 1;
            assert!(lookups <= 2, "a message can affect at most two branches");
            let lookup = join.pending.take().expect("expected a dependent snapshot");
            let side = lookup.source;
            assert!(lookup.keys.iter().all(|k| !k.is_null() && !watched[side].contains(k)));
            watched[side] =
                join.live_filter(&lookup).map_or_else(|| lookup.keys.clone(), |f| f.keys);
            let rows = tables[side]
                .values()
                .filter(|row| lookup.keys.contains(&row[&plan.sources[side].key]))
                .cloned()
                .collect();
            ready = join.apply_events(&plan, side, [batch(rows)], Some(&mut delta)).unwrap();
        }
        // An obsolete filter can still yield the correct view while wasting
        // reads. Verify that each branch follows exactly the referenced keys.
        if tables[0].contains_key(&0) {
            for (side, key) in [(2, "sender"), (3, "id")] {
                let expected: HashSet<_> = tables[1]
                    .values()
                    .filter(|row| row["room"] == 0 && !row[key].is_null())
                    .map(|row| &row[key])
                    .collect();
                assert_eq!(watched[side].len(), expected.len(), "filter at step {step}");
                assert!(watched[side].iter().all(|value| expected.contains(value)));
            }
        }
        assert!(!delta.reset);
        for id in delta.removed {
            assert!(!delta.upserts.contains_key(&id));
            assert!(view.remove(&id).is_some(), "unknown removal at step {step}");
        }
        changed += delta.upserts.len();
        for (id, row) in delta.upserts {
            assert_ne!(
                view.insert(id, row.clone()).as_ref(),
                Some(&row),
                "redundant upsert at step {step}"
            );
        }
        let mut expected = full_join(&tables);
        for row in view.values() {
            let row = serde_json::to_value(row.as_ref()).unwrap();
            let Some(i) = expected.iter().position(|item| item == &row) else {
                panic!("unexpected row at step {step}: {row}");
            };
            expected.swap_remove(i);
        }
        assert!(expected.is_empty(), "missing rows at step {step}: {expected:?}");
    }
    assert!(changed > 100, "fixture should exercise diverse changes");
}
