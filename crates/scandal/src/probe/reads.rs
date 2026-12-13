//! One wave of physical reads. Both probe drivers retain host bytes, with
//! different replacement policies. Device buffers never enter host caches.

use std::mem;

use crate::io::read_batch::PlacedBuffer;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::VortexResult;

use crate::budget::{CacheTier, PinnedKind, S3FifoCache};
use crate::io::{
    ByteRead, IoRequest, IoScope, IoSession, MemoryPlacement, Priority, ReadBatch,
    ReadDependencies, ReadTarget,
};
use crate::plan::{LeafNode, ReadBuffers};
use crate::sync::Waiter;

pub(super) enum Cache<'a> {
    Random(&'a S3FifoCache<ReadTarget, BufferHandle>),
    Sorted(&'a mut FxHashMap<ReadTarget, BufferHandle>),
}

impl Cache<'_> {
    fn lookup(&self, req: &IoRequest) -> Option<BufferHandle> {
        if !req.placement().is_host() {
            return None;
        }
        match self {
            Self::Random(cache) if cache.is_disabled() => None,
            Self::Random(cache) => cache.get(&req.target),
            Self::Sorted(cache) => cache.get(&req.target).cloned(),
        }
        .filter(|buf| buf.is_aligned_to(req.alignment()))
    }

    fn retain(&mut self, entries: &[PlacedBuffer], pinned: &FxHashSet<ReadTarget>) {
        let host = entries
            .iter()
            .filter_map(|((target, placement), buf)| placement.is_host().then_some((*target, buf)));
        match self {
            Self::Random(cache) if cache.is_disabled() => {}
            Self::Random(cache) => cache.insert_batch(
                host.map(|(target, buf)| {
                    let tier = if pinned.contains(&target) {
                        CacheTier::Pinned(PinnedKind::DictValues)
                    } else {
                        CacheTier::Data
                    };
                    (target, buf.clone(), buf.len().max(1), tier)
                })
                .collect(),
            ),
            Self::Sorted(cache) => {
                if cache.len() > 16 {
                    cache.clear();
                }
                cache.extend(host.map(|(target, buf)| (target, buf.clone())));
            }
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct Reads {
    pub(super) buffers: ReadBuffers,
    requests: Vec<IoRequest>,
    pinned: FxHashSet<ReadTarget>,
    pending: Option<ReadBatch>,
}

impl Reads {
    pub(super) fn can_reuse(&self) -> bool {
        self.pending.is_none() && !self.requests.is_empty()
    }

    /// Only keep key buffers named by this payload. Exact lookup is logarithmic
    /// on large waves, including misses on disjoint key and payload columns.
    pub(super) fn reuse(&mut self, keys: &ReadBuffers) {
        if keys.is_empty() || self.requests.is_empty() {
            return;
        }
        let hits = self
            .requests
            .iter()
            .filter(|r| r.intent.delivers_completion())
            .filter_map(|r| {
                keys.get_request(r)
                    .map(|buf| ((r.target, r.placement()), buf.clone()))
            });
        let mut entries = mem::take(&mut self.buffers).into_placed_entries();
        entries.extend(hits);
        self.buffers = ReadBuffers::from_placed_entries(entries);
    }

    fn satisfy(&mut self, cache: &Cache<'_>) {
        self.requests
            .retain(|r| r.intent.delivers_completion() && self.buffers.get_request(r).is_none());
        self.requests = ReadDependencies::new(mem::take(&mut self.requests)).into_required();
        if self.requests.is_empty() || matches!(cache, Cache::Random(c) if c.is_disabled()) {
            return;
        }
        let mut carried = mem::take(&mut self.buffers).into_placed_entries();
        // A target alone identifies ordinary host bytes. Other placements
        // bypass this cache, and aligned hits require checking the handle.
        if let Cache::Random(c) = cache
            && self
                .requests
                .iter()
                .all(|r| r.placement().is_host() && r.alignment() == Alignment::of::<u8>())
        {
            let items = self.requests.drain(..).map(|r| (r.target, r)).collect();
            let mut hits = Vec::new();
            let mut misses = Vec::new();
            c.partition_batch(items, &mut hits, &mut misses);
            carried.extend(
                hits.into_iter()
                    .map(|(target, buf)| ((target, MemoryPlacement::Host), buf)),
            );
            self.requests.extend(misses.into_iter().map(|(_, r)| r));
        } else {
            self.requests.retain(|req| {
                if let Some(buf) = cache.lookup(req) {
                    carried.push(((req.target, req.placement()), buf));
                    false
                } else {
                    true
                }
            });
        }
        self.buffers = ReadBuffers::from_placed_entries(carried);
    }

    pub(super) fn collect(
        &mut self,
        leaf: &dyn LeafNode,
        rows: &crate::plan::RowSet,
        dictionary: bool,
    ) {
        let start = self.requests.len();
        leaf.reads(rows, &mut self.requests);
        if dictionary {
            self.pinned
                .extend(self.requests[start..].iter().map(|r| r.target));
        }
    }

    pub(super) fn poll(
        &mut self,
        cache: &mut Cache<'_>,
        scope: &IoScope,
        session: &mut IoSession,
        submitted: &mut usize,
    ) -> VortexResult<Option<Waiter>> {
        if self.pending.is_none() {
            if self.requests.is_empty() {
                return Ok(None);
            }
            self.satisfy(cache);
            if self.requests.is_empty() {
                return Ok(None);
            }
            self.requests.sort_unstable_by_key(|req| {
                let off = match req.target.read {
                    ByteRead::Range { offset, .. } => offset,
                    ByteRead::Suffix { .. } => u64::MAX,
                };
                (req.target.object.0, off)
            });
            *submitted += self.requests.len();
            // The scope spans every wave. Only the probe cache may retain
            // these bytes beyond this batch, including for windowed leaves.
            self.pending = Some(ReadBatch::stage(
                session,
                Priority::Demand,
                self.requests
                    .drain(..)
                    .map(|req| (req.target, req.placement(), false)),
            ));
            scope.flush(session);
        }
        let Some(batch) = &self.pending else {
            return Ok(None);
        };
        if let Some(waiter) = batch.waiter() {
            return Ok(Some(waiter));
        }
        let delivered = batch.take_entries()?;
        self.pending = None;
        cache.retain(&delivered, &self.pinned);
        let mut entries = mem::take(&mut self.buffers).into_placed_entries();
        entries.extend(delivered);
        self.buffers = ReadBuffers::from_placed_entries(entries);
        Ok(None)
    }
}
