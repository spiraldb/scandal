//! A probe's read targets only identify objects on the issuing scheduler.
//! The index keeps aliases to completed reads. The physical allocation
//! already owns its grant, including any siblings on the same slab.

use std::sync::{Arc, Weak};

use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_ensure};

use crate::budget::{CacheTier, PinnedKind, S3FifoCache, S3FifoStats};
use crate::io::{IoScheduler, Priority, ReadTarget};
use crate::plan::IoCx;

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
        Self::for_block_size(scheduler, data, pinned, 1)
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

    /// Read structural inputs in caller order. Only misses require a transfer.
    /// Validate hits too, since a previous probe may have read the same range as data.
    pub async fn read_pinned<T>(
        &self,
        io: &mut IoCx<'_>,
        targets: &[ReadTarget],
        kind: PinnedKind,
        validate: impl Fn(usize, &BufferHandle) -> VortexResult<T>,
    ) -> VortexResult<Vec<T>> {
        self.check_scheduler(io.scheduler())?;
        let mut missing = Vec::new();
        let mut items = Vec::with_capacity(targets.len());
        for &target in targets {
            let hit = self.index.get(&target);
            if hit.is_none() {
                missing.push(target);
            }
            items.push((target, hit));
        }
        let mut reads = if missing.is_empty() {
            Vec::new()
        } else {
            io.submit_fetch(missing, Priority::Pioneer).wait().await?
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
