//! Passive directory reads share one execution allowance.
use hashbrown::HashSet;
use rustc_hash::FxBuildHasher;

use super::IoScope;
use crate::io::{ByteRead, IoIntent, ObjectId, ReadHint, ReadTarget};

/// One bounded allowance across all files in the execution. Passive entries
/// without a seed cannot count against the scheduler's physical read limits.
#[derive(Default)]
pub(super) struct MetadataHints {
    objects: HashSet<ObjectId, FxBuildHasher>,
    targets: usize,
    bytes: u64,
}

impl IoScope {
    /// Offer each directory once in this generation. Do not walk a
    /// provider's iterator under the scope lock. A concurrent offer can
    /// consume the allowance before publication, in which case we decline.
    pub(crate) fn announce_metadata(
        &self,
        object: ObjectId,
        ranges: impl Iterator<Item = std::ops::Range<u64>>,
    ) {
        const MAX_HINTS: usize = 4096;
        if !self.fetch_policy.accepts_hints() {
            return;
        }
        let Some(spec) = self.scheduler.object_spec(object) else {
            return;
        };
        let Some(config) = spec.coalesce else {
            return;
        };
        let (id, remaining, mut bytes) = {
            let mut guard = self.touched.lock();
            let Some(g) = guard.as_mut() else { return };
            let hints = g.metadata.get_or_insert_with(Default::default);
            if hints.objects.len() >= MAX_HINTS
                || hints.targets >= MAX_HINTS
                || hints.bytes >= config.max_span_bytes
                || !hints.objects.insert(object)
            {
                return;
            }
            (
                g.id,
                MAX_HINTS - hints.targets,
                config.max_span_bytes - hints.bytes,
            )
        };
        // Publish only these hints under the generation that admitted them.
        // The caller's session can span a scope reset.
        let mut session = self.session();
        let extent = self.scheduler.object_len(object);
        let initial = bytes;
        for range in ranges.take(remaining) {
            if extent.is_some_and(|end| range.end > end) {
                continue;
            }
            let Some(len) = range.end.checked_sub(range.start) else {
                continue;
            };
            let Some(rest) = bytes.checked_sub(len) else {
                break;
            };
            if let Ok(len @ 1..) = u32::try_from(len) {
                session.submit(
                    ReadTarget::new(object, ByteRead::range(range.start, len)),
                    IoIntent::Hint(ReadHint::Announce),
                );
                bytes = rest;
            }
        }
        let total = initial - bytes;
        {
            let mut guard = self.touched.lock();
            let Some(hints) = guard
                .as_mut()
                .filter(|g| g.id == id)
                .and_then(|g| g.metadata.as_mut())
            else {
                return;
            };
            if hints.targets + session.submits.len() > MAX_HINTS
                || hints.bytes.saturating_add(total) > config.max_span_bytes
            {
                return;
            }
            hints.targets += session.submits.len();
            hints.bytes += total;
        }
        self.scheduler.flush(&mut session, self, Some(id));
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
    fn metadata_allowance_is_shared_across_objects_and_resets_on_clear() {
        let io = Arc::new(IoScheduler::default());
        let scope = io.scope();
        let first = io.register(ObjectSpec::nvme("directory", Some(2 << 20)));
        let second = io.register(ObjectSpec::nvme("neighbor", Some(32)));
        let mut session = scope.session();
        // An unconsumed directory exhausts the coalescing allowance but
        // cannot seed a transfer. The next generation can use it again.
        scope.announce_metadata(first, std::iter::once(0..(2 << 20)));
        scope.flush(&mut session);
        assert!(io.issue_reads(None, 1).next().is_none());
        for len in [8, 16] {
            scope.announce_metadata(second, [8..16, 16..33].into_iter());
            session.submit(
                ReadTarget::new(second, ByteRead::range(0, 8)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
            scope.flush(&mut session);
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            assert_eq!(read.read, ByteRead::range(0, len));
            scope.clear();
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0u8, len as usize)),
                None,
            )));
            assert_eq!(io.resource_snapshot(), Default::default());
        }
    }
}
