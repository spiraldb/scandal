//! One wave of physical reads. Both probe drivers reuse the same host index. Device buffers never enter host caches.

use std::mem;

use crate::io::read_batch::PlacedBuffer;
use rustc_hash::FxHashSet;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::VortexResult;

use crate::budget::{CacheTier, PinnedKind};
use crate::io::{
    ByteRead, FetchPriority, IoRequest, IoScope, IoSession, MemoryPlacement, ReadBatch,
    ReadDependencies, ReadTarget,
};
use crate::plan::{LeafNode, ReadBuffers, ReadDiscovery};
use crate::sync::Waiter;

use super::ProbeCache;

impl ProbeCache {
    fn lookup(&self, req: &IoRequest) -> Option<BufferHandle> {
        if !req.placement().is_host() {
            return None;
        }
        self.host(&req.target)
    }

    fn retain(&self, entries: &[PlacedBuffer], pinned: &FxHashSet<ReadTarget>) {
        let host = entries
            .iter()
            .filter_map(|((target, placement), buf)| placement.is_host().then_some((*target, buf)));
        if self.index.is_disabled() {
            return;
        }
        self.index.insert_batch(
            host.map(|(target, buf)| {
                let tier = if pinned.contains(&target) {
                    CacheTier::Pinned(PinnedKind::DictValues)
                } else {
                    CacheTier::Data
                };
                (target, buf.clone(), buf.len().max(1), tier)
            })
            .collect(),
        );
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
        let hits = self.requests.iter().filter_map(|r| {
            keys.get_request(r)
                .map(|buf| ((r.target, r.placement()), buf.clone()))
        });
        let mut entries = mem::take(&mut self.buffers).into_placed_entries();
        entries.extend(hits);
        self.buffers = ReadBuffers::from_placed_entries(entries);
    }

    fn satisfy(&mut self, cache: &ProbeCache) {
        self.requests
            .retain(|r| self.buffers.get_request(r).is_none());
        self.requests = ReadDependencies::new(mem::take(&mut self.requests)).into_required();
        if self.requests.is_empty() || cache.index.is_disabled() {
            return;
        }
        let mut carried = mem::take(&mut self.buffers).into_placed_entries();
        // A target alone identifies ordinary host bytes. Other placements
        // bypass this cache, and aligned hits require checking the handle.
        if self
            .requests
            .iter()
            .all(|r| r.placement().is_host() && r.alignment() == Alignment::of::<u8>())
        {
            let items = self.requests.drain(..).map(|r| (r.target, r)).collect();
            let mut hits = Vec::new();
            let mut misses = Vec::new();
            cache.index.partition_batch(items, &mut hits, &mut misses);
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

    pub(super) fn request_count(&self) -> usize {
        self.requests.len()
    }

    pub(super) fn has_unsatisfied_requests_since(&self, start: usize) -> bool {
        self.requests[start..]
            .iter()
            .any(|r| self.buffers.get_request(r).is_none())
    }

    /// Append directly to the ordinary batch. Only staged leaves transfer
    /// their own requests to the next discovery pass.
    pub(super) fn collect_or_defer<'a>(
        &mut self,
        leaf: &dyn LeafNode,
        rows: &crate::plan::RowSet,
        dictionary: bool,
        deferred: impl FnOnce() -> &'a mut Self,
    ) -> VortexResult<ReadDiscovery> {
        let start = self.requests.len();
        let discovery =
            leaf.collect_fetches_with_buffers(rows, &self.buffers, &mut self.requests)?;
        if discovery != ReadDiscovery::Complete {
            let dest = deferred();
            let offset = dest.requests.len();
            dest.requests.extend(self.requests.drain(start..));
            dest.pin(offset, dictionary);
        } else {
            self.pin(start, dictionary);
        }
        Ok(discovery)
    }

    fn pin(&mut self, start: usize, dictionary: bool) {
        if dictionary {
            self.pinned
                .extend(self.requests[start..].iter().map(|r| r.target));
        }
    }

    pub(super) fn collect(
        &mut self,
        leaf: &dyn LeafNode,
        rows: &crate::plan::RowSet,
        dictionary: bool,
    ) -> VortexResult<ReadDiscovery> {
        let start = self.requests.len();
        let discovery =
            leaf.collect_fetches_with_buffers(rows, &self.buffers, &mut self.requests)?;
        self.pin(start, dictionary);
        Ok(discovery)
    }

    pub(super) fn poll(
        &mut self,
        cache: &ProbeCache,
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
                    ByteRead::Range {
                        byte_offset: offset,
                        ..
                    } => offset,
                    ByteRead::Suffix { .. } => u64::MAX,
                };
                (req.target.object.0, off)
            });
            *submitted += self.requests.len();
            // The scope spans every wave. Only the probe cache may retain
            // these bytes beyond this batch, including for windowed leaves.
            self.pending = Some(ReadBatch::stage(
                session,
                FetchPriority::Normal,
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
