//! One wave of physical reads. Both probe drivers retain host bytes, with
//! different replacement policies. Device buffers never enter host caches.

use std::mem;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_err};

use crate::budget::{CacheTier, PinnedKind, S3FifoCache};
use crate::io::{
    ByteRead, IoIntent, IoRequest, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadDependencies, ReadTarget,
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

    fn retain(
        &mut self,
        requests: &[IoRequest],
        buffers: &[BufferHandle],
        pinned: &FxHashSet<ReadTarget>,
    ) {
        let host = requests
            .iter()
            .zip(buffers)
            .filter(|(r, _)| r.placement().is_host());
        match self {
            Self::Random(cache) if cache.is_disabled() => {}
            Self::Random(cache) => cache.insert_batch(
                host.map(|(req, buf)| {
                    let tier = if pinned.contains(&req.target) {
                        CacheTier::Pinned(PinnedKind::DictValues)
                    } else {
                        CacheTier::Data
                    };
                    (req.target, buf.clone(), buf.len().max(1), tier)
                })
                .collect(),
            ),
            Self::Sorted(cache) => {
                if cache.len() > 16 {
                    cache.clear();
                }
                cache.extend(host.map(|(req, buf)| (req.target, buf.clone())));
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
            self.requests.retain(|r| {
                matches!(r.intent, IoIntent::Fetch(_)) && !self.buffers.ensure_subrange_entry(r)
            });
            self.requests = ReadDependencies::new(mem::take(&mut self.requests)).into_required();
            let mut carried = mem::take(&mut self.buffers).into_placed_entries();
            self.requests.retain(|req| {
                if let Some(buf) = cache.lookup(req) {
                    carried.push(((req.target, req.placement()), buf));
                    false
                } else {
                    true
                }
            });
            self.buffers = ReadBuffers::from_placed_entries(carried);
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
            let mut builder = ReadBatchBuilder::with_capacity(self.requests.len());
            for req in &self.requests {
                builder.add_fetch_placed_opts(req.target, req.placement(), req.scope_retain());
            }
            *submitted += self.requests.len();
            self.pending = Some(session.submit_batch(builder, Priority::Demand));
            scope.flush(session);
        }
        let Some(batch) = &self.pending else {
            return Ok(None);
        };
        let handles = match batch.poll() {
            ReadBatchStep::Blocked(waiter) => return Ok(Some(waiter)),
            ReadBatchStep::Ready(res) => res.map_err(|e| vortex_err!("{e}"))?,
        };
        self.pending = None;
        cache.retain(&self.requests, &handles, &self.pinned);
        let mut entries = mem::take(&mut self.buffers).into_placed_entries();
        entries.extend(
            self.requests
                .drain(..)
                .zip(handles)
                .map(|(req, buf)| ((req.target, req.placement()), buf)),
        );
        self.buffers = ReadBuffers::from_placed_entries(entries);
        Ok(None)
    }
}
