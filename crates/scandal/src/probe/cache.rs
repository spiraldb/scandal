//! A probe's read targets only identify objects on the issuing scheduler.
//! The index keeps aliases to completed reads. The physical allocation
//! already owns its grant, including any siblings on the same slab.

use std::sync::{Arc, Weak};

use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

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
    pub async fn read_pinned<T: Send + 'static>(
        &self,
        io: &mut IoContext<'_>,
        targets: &[ReadTarget],
        kind: PinnedKind,
        validate: impl Fn(usize, &BufferHandle) -> VortexResult<T> + Send + 'static,
    ) -> VortexResult<Vec<T>> {
        self.decode_pinned(
            io,
            targets,
            kind,
            FetchPriority::Pioneer,
            false,
            move |buffers, _| {
                buffers
                    .iter()
                    .enumerate()
                    .map(|(i, b)| validate(i, b))
                    .collect()
            },
        )
        .await
    }

    /// Validate and decode a batch of structural inputs on `io.compute`.
    ///
    /// Duplicate miss targets are deduplicated before submitting I/O (taking
    /// the strictest alignment among duplicates). Only the waiting owner can
    /// publish misses, after both delivery and decode succeed. If `decode`
    /// fails on a batch containing cache hits, those cached hits are evicted
    /// so corrupt entries cannot poison subsequent reads.
    pub async fn decode_pinned<T: Send + 'static>(
        &self,
        io: &mut IoContext<'_>,
        targets: &[ReadTarget],
        kind: PinnedKind,
        priority: FetchPriority,
        retain: bool,
        decode: impl FnOnce(Vec<BufferHandle>, &mut ExecutionCtx) -> VortexResult<T> + Send + 'static,
    ) -> VortexResult<T> {
        self.check_scheduler(io.scheduler())?;
        let mut missing: Vec<ReadTarget> = Vec::new();
        let mut entries: Vec<Result<BufferHandle, usize>> = Vec::with_capacity(targets.len());
        let mut hit_targets: Vec<ReadTarget> = Vec::new();
        for &target in targets {
            if let Some(hit) = self.host(&target) {
                hit_targets.push(target);
                entries.push(Ok(hit));
            } else {
                let idx = if let Some(pos) = missing.iter().position(|t| *t == target) {
                    let align = target.read.alignment();
                    if missing[pos].read.alignment() < align {
                        missing[pos].read = missing[pos].read.with_alignment(align);
                    }
                    pos
                } else {
                    let pos = missing.len();
                    missing.push(target);
                    pos
                };
                entries.push(Err(idx));
            }
        }
        let reads = if missing.is_empty() {
            Vec::new()
        } else {
            io.submit_fetches(missing.iter().copied(), priority, retain)
                .wait()
                .await?
        };
        vortex_ensure!(
            reads.len() == missing.len(),
            "missing structural read result"
        );
        let mut result = Vec::with_capacity(entries.len());
        for entry in entries {
            match entry {
                Ok(buffer) => result.push(buffer),
                Err(idx) => result.push(
                    reads
                        .get(idx)
                        .ok_or_else(|| vortex_err!("missing structural read result"))?
                        .clone(),
                ),
            }
        }
        let insert: Vec<_> = missing
            .into_iter()
            .zip(reads)
            .map(|(target, buffer)| {
                let len = buffer.len();
                (target, buffer, len, CacheTier::Pinned(kind))
            })
            .collect();
        match io.compute(move |ctx| decode(result, ctx)).await {
            Ok(decoded) => {
                if !insert.is_empty() {
                    self.index.insert_batch(insert);
                }
                Ok(decoded)
            }
            Err(err) => {
                for target in hit_targets {
                    let _ = self.index.remove_equivalent(&target);
                }
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{ByteRead, ObjectSpec, PhysicalReadResult};
    use crate::plan::{FormatDispatch, FormatQueue};
    use std::task::{Context, Poll, Waker};
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::vortex_err;

    #[test]
    fn pinned_misses_wait_for_acceptance_of_the_entire_verified_batch() -> VortexResult<()> {
        let scheduler = Arc::new(IoScheduler::default());
        let object = scheduler.register(ObjectSpec::nvme("mixed", Some(32)));
        let cache = ProbeCache::new(&scheduler, 0, 64);
        let miss = ReadTarget::new(object, ByteRead::range(0, 8));
        let hit = ReadTarget::new(object, ByteRead::range(16, 8));
        let targets = [miss, hit];
        let kind = PinnedKind::ZoneMap;
        let bytes = BufferHandle::new_host(ByteBuffer::zeroed(8));
        let queue = Arc::new(FormatQueue::default());
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        for (reject_hit, cancel) in [(true, false), (false, true), (false, false)] {
            // Re-seed `hit` for each case (a failed decode on a hit evicts it).
            assert!(
                cache
                    .index
                    .insert(hit, bytes.clone(), 8, CacheTier::Pinned(kind))
            );
            let scope = scheduler.scope();
            let mut session = scope.session();
            let mut io = IoContext::new(&scope, &mut session);
            io.dispatch = FormatDispatch::Operator(Arc::downgrade(&queue));
            let mut task = Context::from_waker(Waker::noop());
            let mut read = Box::pin(cache.read_pinned(&mut io, &targets, kind, move |i, _| {
                vortex_ensure!(!reject_hit || i != 1, "invalid hit");
                Ok(())
            }));
            assert!(read.as_mut().poll(&mut task).is_pending());
            let (request, ack) = scheduler
                .issue_reads(None, 1)
                .next()
                .ok_or_else(|| vortex_err!("missing structural read"))?;
            assert_eq!(request.read, miss.read);
            ack.complete(Ok(PhysicalReadResult::new(bytes.clone(), None)));
            assert!(read.as_mut().poll(&mut task).is_pending());
            let job = queue
                .take()
                .ok_or_else(|| vortex_err!("validation was not dispatched"))?;
            job.run(&mut ctx).deliver();
            assert!(cache.host(&miss).is_none());
            if !cancel {
                let Poll::Ready(result) = read.as_mut().poll(&mut task) else {
                    return Err(vortex_err!("validation did not finish"));
                };
                assert_eq!(result.is_err(), reject_hit);
            }
            drop(read);
            assert_eq!(cache.host(&miss).is_some(), !reject_hit && !cancel);
            assert_eq!(cache.host(&hit).is_some(), !reject_hit);
        }
        Ok(())
    }

    #[test]
    fn decode_pinned_deduplicates_duplicate_misses_and_evicts_corrupt_hits() -> VortexResult<()> {
        use crate::io::ObjectIdentity;
        let scheduler = Arc::new(IoScheduler::default());
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("dedup"),
            8,
            None,
            Some(64),
        ));
        let cache = ProbeCache::new(&scheduler, 0, 128);
        let weak = ReadTarget::new(object, ByteRead::range(0, 8));
        let strict = ReadTarget::new(
            object,
            ByteRead::range_aligned(0, 8, Alignment::of::<u64>()),
        );
        let other = ReadTarget::new(object, ByteRead::range(16, 8));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let mut task = Context::from_waker(Waker::noop());

        // Duplicate miss targets must issue only one fetch per unique range
        // (upgraded to the strictest alignment) and preserve caller order.
        let targets = [weak, other, strict];
        let mut fut = Box::pin(cache.decode_pinned(
            &mut io,
            &targets,
            PinnedKind::Footer,
            FetchPriority::Pioneer,
            false,
            |bufs, _| {
                Ok(bufs
                    .into_iter()
                    .map(|b| b.as_host().as_slice()[0])
                    .collect::<Vec<_>>())
            },
        ));
        assert!(fut.as_mut().poll(&mut task).is_pending());
        let issued: Vec<_> = scheduler.issue_reads(None, 8).collect();
        assert_eq!(issued.len(), 2, "duplicate miss must be deduplicated");
        for (req, ack) in issued {
            let tag = match req.read {
                ByteRead::Range {
                    byte_offset: 0,
                    alignment,
                    ..
                } => {
                    assert!(alignment >= Alignment::of::<u64>());
                    11_u8
                }
                ByteRead::Range {
                    byte_offset: 16, ..
                } => 22_u8,
                other => return Err(vortex_err!("unexpected read {other:?}")),
            };
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(tag, 8)),
                None,
            )));
        }
        let Poll::Ready(Ok(tags)) = fut.as_mut().poll(&mut task) else {
            return Err(vortex_err!("expected decoded duplicate batch"));
        };
        assert_eq!(tags, [11, 22, 11]);
        drop(fut);
        assert!(cache.host(&strict).is_some());

        // If decode fails on a cache hit, the cached entry must be evicted.
        let single = [strict];
        let mut corrupt = Box::pin(cache.decode_pinned(
            &mut io,
            &single,
            PinnedKind::Footer,
            FetchPriority::Pioneer,
            false,
            |_, _| Err::<(), _>(vortex_err!("corrupt checksum")),
        ));
        let Poll::Ready(Err(_)) = corrupt.as_mut().poll(&mut task) else {
            return Err(vortex_err!("expected decode failure"));
        };
        assert!(cache.host(&strict).is_none());
        Ok(())
    }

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
            let mut future = Box::pin(cache.read_pinned(&mut cx, &targets, kind, move |_, b| {
                Ok(b.is_aligned_to(align))
            }));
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
