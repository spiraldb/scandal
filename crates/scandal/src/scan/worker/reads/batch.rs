//! Ordered read dependencies shared by submission and speculative cost gates.

use rustc_hash::FxHashMap;
use vortex_error::VortexResult;

use crate::io::{IoRequest, MemoryPlacement, ReadTarget};
use crate::plan::ReadBuffers;

impl ReadBuffers {
    /// Resolve every demand dependency before a possible suspension. A decoder
    /// can look up the exact target even if a wider earlier read supplied it
    /// and a different dependency required another trip through the scheduler.
    pub(in crate::scan::worker) fn prepare_reads(
        &self,
        mut requests: Vec<IoRequest>,
    ) -> (Self, ReadDependencies) {
        let mut carried = self.clone();
        requests.retain(|req| !carried.ensure_subrange_entry(req));
        (carried, ReadDependencies::new(requests))
    }
}

type Key = (ReadTarget, MemoryPlacement);

/// The current decoder must wait for the deduplicated prefix. Later phases
/// may benefit from the suffix, but cannot require it until they plan demand.
pub(in crate::scan::worker) struct ReadDependencies {
    requests: Vec<IoRequest>,
    required_len: usize,
    positions: Option<FxHashMap<Key, usize>>,
}

impl ReadDependencies {
    const LINEAR_LIMIT: usize = 8;

    pub(in crate::scan::worker) fn new(requests: Vec<IoRequest>) -> Self {
        let mut batch = Self {
            requests,
            required_len: 0,
            positions: None,
        };
        let mut unique = 0;
        for i in 0..batch.requests.len() {
            let req = batch.requests[i];
            if batch.insert(req, unique, true) {
                batch.requests[unique] = req;
                unique += 1;
            }
        }
        batch.requests.truncate(unique);
        batch.required_len = unique;
        batch
    }

    pub(in crate::scan::worker) fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }

    pub(in crate::scan::worker) fn required(&self) -> &[IoRequest] {
        &self.requests[..self.required_len]
    }

    pub(in crate::scan::worker) fn into_required(mut self) -> Vec<IoRequest> {
        self.requests.truncate(self.required_len);
        self.requests
    }

    pub(in crate::scan::worker) fn optional(&self) -> &[IoRequest] {
        &self.requests[self.required_len..]
    }

    pub(in crate::scan::worker) fn requests(&self) -> &[IoRequest] {
        &self.requests
    }

    fn key(req: &IoRequest) -> Key {
        (req.target, req.placement())
    }

    // During in-place compaction only the prefix up to len contains unique
    // requests. ByteRead equality and hashing ignore alignment.
    fn insert(&mut self, req: IoRequest, len: usize, required: bool) -> bool {
        let prefix = &mut self.requests[..len];
        if len == Self::LINEAR_LIMIT && self.positions.is_none() {
            self.positions = Some(
                prefix
                    .iter()
                    .enumerate()
                    .map(|(i, r)| (Self::key(r), i))
                    .collect(),
            );
        }
        let key = Self::key(&req);
        let i = match &mut self.positions {
            Some(index) => *index.entry(key).or_insert(len),
            None => prefix
                .iter()
                .position(|r| Self::key(r) == key)
                .unwrap_or(len),
        };
        let Some(existing) = prefix.get_mut(i) else {
            return true;
        };
        // A device may reject realignment. A speculative consumer can ask
        // again when it becomes mandatory, without invalidating this read.
        if required || req.placement().is_host() {
            *existing = existing.with_alignment(existing.alignment().max(req.alignment()));
        }
        if req.scope_retain() {
            *existing = existing.with_scope_retain(true);
        }
        false
    }

    /// A format may append some reads before reporting an error. Drop that
    /// candidate before deduplication so it cannot upgrade any existing read.
    /// If the candidate becomes necessary, demand planning reports the error.
    pub(in crate::scan::worker) fn collect_optional<T>(
        out: &mut Vec<T>,
        collect: impl FnOnce(&mut Vec<T>) -> VortexResult<()>,
    ) {
        let start = out.len();
        if collect(out).is_err() {
            out.truncate(start);
        }
    }

    pub(in crate::scan::worker) fn extend_missing(
        &mut self,
        requests: Vec<IoRequest>,
        bufs: &ReadBuffers,
    ) {
        for req in requests {
            if !bufs.satisfies_request(&req) && self.insert(req, self.requests.len(), false) {
                self.requests.push(req);
            }
        }
    }

    // Upgrades to existing reads survive a declined speculative wave.
    pub(in crate::scan::worker) fn truncate(&mut self, len: usize) {
        assert!((self.required_len..=self.requests.len()).contains(&len));
        if let Some(index) = &mut self.positions {
            for req in &self.requests[len..] {
                index.remove(&Self::key(req));
            }
        }
        self.requests.truncate(len);
    }

    pub(in crate::scan::worker) fn bytes(requests: &[IoRequest]) -> u64 {
        requests
            .iter()
            .map(|r| r.target.read.len() as u64)
            .fold(0_u64, u64::saturating_add)
    }
}
