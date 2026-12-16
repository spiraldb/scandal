//! A probe's read targets only identify objects on the issuing scheduler.
//! The index keeps aliases to completed reads. The physical allocation
//! already owns its grant, including any siblings on the same slab.

use std::sync::{Arc, Weak};

use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure};

use crate::budget::{CacheTier, PinnedKind, S3FifoCache, S3FifoStats};
use crate::io::{FetchPriority, IoScheduler, ReadTarget};
use crate::plan::IoContext;

/// A shared, reclaimable host read index scoped to one object registry.
/// Clones share both the replacement policy and the scheduler binding.
#[derive(Clone, Debug)]
pub struct ProbeCache {
    registry: Weak<IoScheduler>,
    pub(super) index: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
}

impl ProbeCache {
    /// Default data and dictionary capacities shared by both probe drivers.
    #[must_use]
    pub fn for_scheduler(scheduler: &Arc<IoScheduler>) -> Self {
        Self::new(scheduler, 32 << 20, 8 << 20)
    }

    /// Create a read cache with byte limits for data and structural inputs.
    #[must_use]
    pub fn new(scheduler: &Arc<IoScheduler>, data: usize, pinned: usize) -> Self {
        // Keep the same physical read estimate when callers override the
        // budgets. A one-byte estimate can shard a small cache so finely
        // that even a single compressed page cannot be admitted.
        Self::for_block_size(scheduler, data, pinned, 256 << 10)
    }

    /// Size the shards for a known physical read granularity.
    #[must_use]
    pub fn for_block_size(
        scheduler: &Arc<IoScheduler>,
        data: usize,
        pinned: usize,
        block: usize,
    ) -> Self {
        let index = match scheduler.budget().filter(|b| b.reserves_host_io()) {
            Some(pool) => S3FifoCache::for_pool(data, pinned, block, pool),
            None => Arc::new(S3FifoCache::new_for_block_size(data, pinned, block)),
        };
        Self {
            registry: Arc::downgrade(scheduler),
            index,
        }
    }

    /// Access and replacement counters for this index.
    #[must_use]
    pub fn stats(&self) -> S3FifoStats {
        self.index.stats()
    }

    /// Withdraw cache interest. Consumers may still hold slices.
    pub fn clear(&self) {
        self.index.clear();
    }

    /// Reject object IDs issued by a different registry, even in the same pool.
    pub fn check_scheduler(&self, scheduler: &Arc<IoScheduler>) -> VortexResult<()> {
        vortex_ensure!(
            self.registry.ptr_eq(&Arc::downgrade(scheduler)),
            "probe cache belongs to another I/O scheduler"
        );
        Ok(())
    }

    // ReadTarget equality ignores alignment. A cached interior slice can
    // satisfy one consumer while another needs an aligned transfer.
    pub(super) fn host(&self, target: &ReadTarget) -> Option<BufferHandle> {
        self.index
            .get(target)
            .filter(|buf| buf.is_aligned_to(target.read.alignment()))
    }

    /// Read structural inputs in caller order. Only misses require a transfer.
    /// Validate hits too, since a previous probe may have read the same range as data.
    pub async fn read_pinned<T>(
        &self,
        io: &mut IoContext<'_>,
        targets: &[ReadTarget],
        kind: PinnedKind,
        validate: impl Fn(usize, &BufferHandle) -> VortexResult<T>,
    ) -> VortexResult<Vec<T>> {
        self.check_scheduler(io.scheduler())?;
        let mut missing = Vec::new();
        let mut items = Vec::with_capacity(targets.len());
        for &target in targets {
            let hit = self.host(&target);
            if hit.is_none() {
                missing.push(target);
            }
            items.push((target, hit));
        }
        let mut reads = if missing.is_empty() {
            Vec::new()
        } else {
            io.submit_fetch(missing, FetchPriority::Pioneer)
                .wait()
                .await?
        }
        .into_iter();
        let mut insert = Vec::with_capacity(reads.len());
        let mut result = Vec::with_capacity(items.len());
        for (target, hit) in items {
            if let Some(buffer) = hit {
                result.push(validate(result.len(), &buffer)?);
            } else {
                let buffer = reads
                    .next()
                    .ok_or_else(|| vortex_error::vortex_err!("missing structural read result"))?;
                result.push(validate(result.len(), &buffer)?);
                let len = buffer.len();
                insert.push((target, buffer, len, CacheTier::Pinned(kind)));
            }
        }
        self.index.insert_batch(insert);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{ByteRead, ObjectSpec, PhysicalReadResult};
    use std::task::{Context, Poll, Waker};
    use vortex_buffer::{Alignment, ByteBuffer};

    #[test]
    fn an_interior_hit_must_meet_the_structural_read_alignment() -> VortexResult<()> {
        let io = Arc::new(IoScheduler::default());
        let object = io.register(ObjectSpec::nvme("slab", Some(32)));
        let cache = ProbeCache::new(&io, 0, 64);
        let weak = ReadTarget::new(object, ByteRead::range(1, 8));
        let align = Alignment::of::<u64>();
        let strict = ReadTarget::new(object, ByteRead::range_aligned(1, 8, align));
        let kind = PinnedKind::ZoneMap;
        let slice = BufferHandle::new_host(ByteBuffer::zeroed(9).slice(1..9));
        assert!(!slice.is_aligned_to(align));
        assert!(cache.index.insert(weak, slice, 8, CacheTier::Pinned(kind)));
        let scope = io.scope();
        let mut session = scope.session();
        let mut cx = IoContext::new(&scope, &mut session);
        for cold in [true, false] {
            let targets = [strict];
            let mut future = Box::pin(
                cache.read_pinned(&mut cx, &targets, kind, |_, b| Ok(b.is_aligned_to(align))),
            );
            let mut task = Context::from_waker(Waker::noop());
            if cold {
                assert!(future.as_mut().poll(&mut task).is_pending());
                let (_, ack) = io.issue_reads(None, 1).next().unwrap();
                ack.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::zeroed(8)),
                    None,
                )));
            }
            let Poll::Ready(result) = future.as_mut().poll(&mut task) else {
                panic!("unexpected cache miss")
            };
            assert_eq!(result?, [true]);
        }
        Ok(())
    }
}
