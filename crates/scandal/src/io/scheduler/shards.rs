//! Stable, independently published slots for the scheduler's monotonically assigned IDs.

use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwapOption;

use crate::io::object::ObjectId;

use super::ObjectShard;

type Slot = ArcSwapOption<ObjectShard>;

/// Segment zero holds IDs 0..2, then 2..4, 4..8, 8..16, and so on. The high bit
/// selects a segment and the remaining bits select the slot within it. Growth
/// initializes O(n) slots in total and never moves or copies earlier shards.
#[derive(Default)]
pub(super) struct ShardIndex {
    segments: [OnceLock<Box<[Slot]>>; u32::BITS as usize],
}

impl ShardIndex {
    #[inline]
    fn position(id: ObjectId) -> (usize, usize) {
        let segment = (id.0 | 1).ilog2() as usize;
        let offset = id.0 as usize & (Self::segment_len(segment) - 1);
        (segment, offset)
    }

    #[inline]
    fn segment_len(segment: usize) -> usize {
        1 << segment.max(1)
    }

    /// Readers never allocate, even for unknown IDs.
    #[inline]
    pub(super) fn get(&self, id: ObjectId) -> Option<&Slot> {
        let (segment, offset) = Self::position(id);
        Some(&self.segments[segment].get()?[offset])
    }

    /// Each monotonically assigned ID has a single publisher. Registration installs
    /// its slot under the registry lock. Retirement clears it after demand drains.
    pub(super) fn publish(&self, id: ObjectId, shard: Option<Arc<ObjectShard>>) {
        let (segment, offset) = Self::position(id);
        let slots = self.segments[segment].get_or_init(|| {
            let len = Self::segment_len(segment);
            (0..len).map(|_| Slot::empty()).collect()
        });
        slots[offset].store(shard);
    }

    /// Eviction visits slots in ID order. Each slot has its own publication point.
    pub(super) fn iter(&self) -> impl Iterator<Item = &Slot> {
        self.segments.iter().filter_map(OnceLock::get).flatten()
    }
}
