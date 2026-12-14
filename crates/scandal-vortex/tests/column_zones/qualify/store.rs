//! Both readers issue real range requests through the same physical source.
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::kernel::ObjectLatencyProfile;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexResult;
use vortex_io::VortexReadAt;
use vortex_layout::segments::{SegmentCache, SegmentId};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Tier {
    Resident,
    Local,
    Delayed,
}

impl Tier {
    pub(super) const fn profile(self) -> ObjectLatencyProfile {
        match self {
            Self::Resident => ObjectLatencyProfile::in_memory(),
            Self::Local => ObjectLatencyProfile::nvme(),
            Self::Delayed => ObjectLatencyProfile::object_store(),
        }
    }
}

// Prime only raw zone maps. Do not populate the cache with any payload.
#[derive(Default)]
pub(super) struct Zones(pub(super) FxHashMap<u32, BufferHandle>);

#[async_trait]
impl SegmentCache for Zones {
    async fn get(&self, id: SegmentId) -> VortexResult<Option<ByteBuffer>> {
        Ok(self.0.get(&*id).map(|h| h.as_host().clone()))
    }

    async fn put(&self, _: SegmentId, _: ByteBuffer) -> VortexResult<()> {
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Stats {
    pub(super) ranges: Vec<Range<u64>>,
    pub(super) cancelled_bytes: u64,
    pub(super) peak: usize,
    pub(super) busy: Duration,
    pub(super) active: usize,
    busy_since: Option<Instant>,
    next_free: Option<Instant>,
}

struct Transfer {
    stats: Arc<Mutex<Stats>>,
    range: Range<u64>,
    completed: bool,
}

impl Drop for Transfer {
    fn drop(&mut self) {
        let mut stats = self.stats.lock();
        if self.completed {
            stats.ranges.push(self.range.clone());
        } else {
            stats.cancelled_bytes += self.range.end - self.range.start;
        }
        stats.active -= 1;
        if stats.active == 0
            && let Some(start) = stats.busy_since.take()
        {
            stats.busy += start.elapsed();
        }
    }
}

pub(super) struct Store {
    pub(super) inner: Arc<dyn VortexReadAt>,
    pub(super) tier: Tier,
    pub(super) stats: Arc<Mutex<Stats>>,
}

impl VortexReadAt for Store {
    fn concurrency(&self) -> usize {
        16
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        self.inner.size()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let stats = Arc::clone(&self.stats);
        let delayed = self.tier == Tier::Delayed;
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let due = {
                let mut stats = stats.lock();
                let now = Instant::now();
                stats.active += 1;
                stats.peak = stats.peak.max(stats.active);
                stats.busy_since.get_or_insert(now);
                // RTTs overlap, then all transfers share one FIFO link.
                delayed.then(|| {
                    let profile = ObjectLatencyProfile::object_store();
                    let earliest = now + Duration::from_nanos(profile.rtt_ns);
                    let slot = stats.next_free.get_or_insert(earliest);
                    let nanos =
                        (length as u64 * 1_000_000_000).div_ceil(profile.bandwidth_bytes_per_sec);
                    *slot = earliest.max(*slot) + Duration::from_nanos(nanos);
                    *slot
                })
            };
            let mut transfer = Transfer {
                stats,
                range: offset..offset + length as u64,
                completed: false,
            };
            if let Some(deadline) = due {
                tokio::time::sleep_until(deadline.into()).await;
                assert!(Instant::now() >= deadline);
            }
            let result = inner.read_at(offset, length, alignment).await?;
            transfer.completed = true;
            Ok(result)
        })
    }
}
