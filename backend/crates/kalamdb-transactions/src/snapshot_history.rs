//! Short-lived before-images for transactions that span a hot-key replacement.
//! Never write them back to the primary or secondary indexes.
use std::{collections::HashMap, sync::Arc};

use kalamdb_commons::{ids::VersionId, models::rows::Row, TableId, UserId};
use kalamdb_sharding::GroupId;

use crate::staged_mutation::approximate_row_size_bytes;

/// A displaced hot row is visible only in [version, replaced_by).
pub struct SnapshotRow {
    pub version: VersionId,
    pub deleted: bool,
    pub fields: Row,
    replaced_by: VersionId,
    table: TableId,
    owner: Option<UserId>,
    bytes: usize,
}

impl SnapshotRow {
    fn visible(&self, bound: VersionId) -> bool {
        self.version <= bound && bound < self.replaced_by
    }
}

#[derive(Default)]
pub(crate) struct SnapshotHistory {
    groups: HashMap<GroupId, Vec<Arc<SnapshotRow>>>,
    bytes: usize,
    // On pressure, fail affected snapshots explicitly rather than returning
    // a partial roster. The writer and newer readers continue normally.
    gaps: HashMap<GroupId, VersionId>,
}

impl SnapshotHistory {
    pub fn remember(
        &mut self,
        group: GroupId,
        table: &TableId,
        owner: Option<&UserId>,
        version: VersionId,
        replaced_by: VersionId,
        deleted: bool,
        fields: &Row,
    ) {
        let bytes = approximate_row_size_bytes(fields)
            + std::mem::size_of::<SnapshotRow>()
            + table.full_name().len()
            + owner.map_or(0, |id| id.as_str().len());
        if self.bytes.saturating_add(bytes) > 32 * 1024 * 1024 {
            self.gaps
                .entry(group)
                .and_modify(|v| *v = (*v).max(replaced_by))
                .or_insert(replaced_by);
            return;
        }
        self.bytes += bytes;
        self.groups.entry(group).or_default().push(Arc::new(SnapshotRow {
            version,
            replaced_by,
            deleted,
            fields: fields.clone(),
            bytes,
            table: table.clone(),
            owner: owner.cloned(),
        }));
    }

    pub fn rows(
        &self,
        group: GroupId,
        table: &TableId,
        owner: Option<&UserId>,
        bound: VersionId,
    ) -> Result<Vec<Arc<SnapshotRow>>, &'static str> {
        if self.gaps.get(&group).is_some_and(|until| bound < *until) {
            return Err("snapshot history exhausted; retry transaction");
        }
        Ok(self
            .groups
            .get(&group)
            .into_iter()
            .flatten()
            .filter(|v| v.visible(bound) && v.table == *table && v.owner.as_ref() == owner)
            .cloned()
            .collect())
    }

    pub fn prune(
        &mut self,
        group: GroupId,
        frontier: VersionId,
        mut pinned: impl FnMut(VersionId, VersionId) -> bool,
    ) {
        if let Some(rows) = self.groups.get_mut(&group) {
            rows.retain(|row| {
                if row.replaced_by > frontier || pinned(row.version, row.replaced_by) {
                    return true;
                }
                self.bytes -= row.bytes;
                false
            });
            if rows.is_empty() {
                self.groups.remove(&group);
            }
        }
        if self
            .gaps
            .get(&group)
            .is_some_and(|end| *end <= frontier && !pinned(VersionId::empty_snapshot(), *end))
        {
            self.gaps.remove(&group);
        }
    }
}
