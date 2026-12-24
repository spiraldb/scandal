//! Passive metadata range hints bounded per object and per scope generation.
use hashbrown::{HashMap, HashSet};
use rustc_hash::FxBuildHasher;

use super::IoScope;
use crate::io::{ByteRead, IoIntent, ObjectId, ReadHint, ReadTarget};

/// Per-object passive hint accounting so multi-row-group offers for one file
/// neither suppress later row groups nor starve other files in the same scope.
#[derive(Default)]
struct ObjectHints {
    bytes: u64,
    offered_siblings: bool,
    ranges: HashSet<(u64, u32), FxBuildHasher>,
}

/// Bounded passive hint state for one scope generation. Passive entries
/// without a seed cannot count against the scheduler's physical read limits.
#[derive(Default)]
pub(super) struct MetadataHints {
    objects: HashMap<ObjectId, ObjectHints, FxBuildHasher>,
    targets: usize,
}

impl IoScope {
    /// Offer neighboring metadata ranges in this generation without walking
    /// the caller's iterator under the scope lock. Deduplicates repeated
    /// `(offset, len)` offers per object and bounds each object by its
    /// coalescing `max_span_bytes` while keeping total hints bounded per scope.
    pub(crate) fn announce_metadata(
        &self,
        object: ObjectId,
        ranges: impl Iterator<Item = std::ops::Range<u64>>,
    ) {
        self.announce_ranges(object, ranges, None::<std::iter::Empty<_>>);
    }

    pub(in crate::io) fn announce_ranges(
        &self,
        object: ObjectId,
        ranges: impl Iterator<Item = std::ops::Range<u64>>,
        mut siblings: Option<impl Iterator<Item = std::ops::Range<u64>>>,
    ) {
        const MAX_HINTS: usize = 4096;
        const MAX_OBJECTS: usize = 4096;
        if !self.fetch_policy.accepts_hints() {
            return;
        }
        let Some(spec) = self.scheduler.object_spec(object) else {
            return;
        };
        let Some(config) = spec.coalesce else {
            return;
        };
        let (id, remaining_targets, remaining_bytes) = {
            let mut guard = self.touched.lock();
            let Some(g) = guard.as_mut() else { return };
            let hints = g.metadata.get_or_insert_with(Default::default);
            if hints.targets >= MAX_HINTS {
                return;
            }
            if hints.objects.len() >= MAX_OBJECTS && !hints.objects.contains_key(&object) {
                return;
            }
            let entry = hints.objects.entry(object).or_default();
            let obj_bytes = entry.bytes;
            if obj_bytes >= config.max_span_bytes {
                return;
            }
            if entry.offered_siblings {
                siblings = None;
            } else {
                entry.offered_siblings = siblings.is_some();
            }
            (
                g.id,
                MAX_HINTS - hints.targets,
                config.max_span_bytes - obj_bytes,
            )
        };
        // Collect candidate ranges outside the scope lock; deduplicate local
        // duplicates here and against already-announced ranges when committing.
        let extent = self.scheduler.object_len(object);
        let mut seen = HashSet::with_hasher(FxBuildHasher);
        let mut candidates = Vec::new();
        let mut candidate_bytes = 0_u64;
        for range in ranges.chain(siblings.into_iter().flatten()) {
            if candidates.len() >= remaining_targets {
                break;
            }
            if extent.is_some_and(|end| range.end > end) {
                continue;
            }
            let Some(len) = range.end.checked_sub(range.start) else {
                continue;
            };
            let Ok(len_u32 @ 1..) = u32::try_from(len) else {
                continue;
            };
            if !seen.insert((range.start, len_u32)) {
                continue;
            }
            let Some(next_bytes) = candidate_bytes.checked_add(len) else {
                break;
            };
            if next_bytes > remaining_bytes {
                continue;
            }
            candidate_bytes = next_bytes;
            candidates.push((range.start, len_u32));
        }
        if candidates.is_empty() {
            return;
        }

        // Publish only newly admitted ranges under the generation that
        // authorized them. The caller's session can span a scope reset.
        let mut session = self.session();
        {
            let mut guard = self.touched.lock();
            let Some(hints) = guard
                .as_mut()
                .filter(|g| g.id == id)
                .and_then(|g| g.metadata.as_mut())
            else {
                return;
            };
            if hints.targets >= MAX_HINTS
                || (!hints.objects.contains_key(&object) && hints.objects.len() >= MAX_OBJECTS)
            {
                return;
            }
            let mut target_budget = MAX_HINTS - hints.targets;
            let entry = hints.objects.entry(object).or_default();
            let mut byte_budget = config.max_span_bytes.saturating_sub(entry.bytes);
            let mut admitted = 0_usize;
            for (start, len) in candidates {
                if target_budget == 0 || u64::from(len) > byte_budget {
                    continue;
                }
                if !entry.ranges.insert((start, len)) {
                    continue;
                }
                session.submit(
                    ReadTarget::new(object, ByteRead::range(start, len)),
                    IoIntent::Hint(ReadHint::Announce),
                );
                entry.bytes += u64::from(len);
                byte_budget -= u64::from(len);
                target_budget -= 1;
                admitted += 1;
            }
            hints.targets += admitted;
        }
        if !session.submits.is_empty() {
            self.scheduler.flush(&mut session, self, Some(id));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::ByteBuffer;

    use super::*;
    use crate::io::{FetchPriority, IoScheduler, ObjectSpec, PhysicalReadResult};

    #[test]
    fn metadata_allowance_isolates_objects_and_allows_multi_group_announcements() {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let first = io.register(ObjectSpec::nvme("file-a", Some(2 << 20)));
        let second = io.register(ObjectSpec::nvme("file-b", Some(64)));
        let mut session = scope.session();

        // Exhausting file-a's per-object span budget neither seeds a transfer
        // nor starves file-b in the same scope generation.
        scope.announce_metadata(first, std::iter::once(0..(2 << 20)));
        scope.flush(&mut session);
        assert!(io.issue_reads(None, 1).next().is_none());

        // Multi-row-group announcements on the same object (RG 0 then RG 1)
        // must both be admitted without permanently suppressing later calls.
        scope.announce_ranges(
            second,
            std::iter::once(8..16),
            Some(std::iter::once(16..128)),
        );
        let repeated = std::iter::from_fn(|| panic!("walked the sibling directory twice"));
        scope.announce_ranges(second, [16..24, 8..16].into_iter(), Some(repeated));
        session.submit(
            ReadTarget::new(second, ByteRead::range(0, 8)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        // 0..8 coalesces with both RG 0's 8..16 and RG 1's 16..24 (16..128 was OOB).
        assert_eq!(read.read, ByteRead::range(0, 24));
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0u8, 24)),
            None,
        )));

        // Clearing the scope resets per-object budgets for the next generation.
        scope.clear();
        assert_eq!(io.resource_snapshot(), Default::default());
        scope.announce_metadata(first, std::iter::once(8..16));
        session.submit(
            ReadTarget::new(first, ByteRead::range(0, 8)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut session);
        let (read, ack) = io.issue_reads(None, 1).next().unwrap();
        assert_eq!(read.read, ByteRead::range(0, 16));
        ack.complete(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(0u8, 16)),
            None,
        )));
        scope.clear();
        assert_eq!(io.resource_snapshot(), Default::default());
    }
}
