mod small_segment;
pub(crate) use small_segment::merge_column_stats;

pub use small_segment::{
    compact_small_segments, preview_small_segment_compaction, select_trailing_small_segments,
    SmallSegmentCompactionContext, SmallSegmentCompactionResult, SmallSegmentCompactionSelection,
};
