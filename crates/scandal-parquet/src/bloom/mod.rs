//! Parquet split-block Bloom filters. The footer advertises each filter.
//! Only a worker evaluating an admitted offer may fetch it.

use std::ops::{ControlFlow, Range};
use std::sync::Arc;

use arrow_schema::DataType;
use bytes::Bytes;
use parking_lot::RwLock;
use parquet::DecodeResult;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::{BITSET_MAX_LENGTH, Sbbf, SbbfPushDecoder};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_array::expr::BoundExpression;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use scandal::compile::MembershipClause;
use scandal::format::{FetchDecode, IndexProbeCounters, ResidentBytes, RetainedTail};
use scandal::io::{FetchPriority, ObjectId, ReadTarget};
use scandal::plan::{EvidenceCost, FieldOrdinal, IoContext};
use scandal::sync::{FlightAcquire, FlightLeader, FlightPoll, FlightTable};

use crate::metadata::{ParquetRangeSlicer, ParquetSchemaMap, pq_err};

mod scalar;

/// Older writers omit the filter length. Budget a full bitset plus a
/// header until the scheduler can reprice the second read independently.
const UNKNOWN_FILTER_BYTES: usize = BITSET_MAX_LENGTH + 1024;

type SbbfCacheMap = FxHashMap<(usize, usize), Option<Arc<Sbbf>>>;

struct BloomProbe {
    leaf: usize,
    descriptor: ColumnDescPtr,
    bytes: usize,
    clause: MembershipClause,
}

/// Pre-encoded bloom probe bound once per conjunct via [`scandal::plan::SecondaryIndex::prepare_index`].
#[derive(Debug)]
pub(crate) struct PreparedBloomProbe {
    pub(crate) leaf: usize,
    pub(crate) encoded_literals: Vec<Vec<u8>>,
}

/// Scan-scoped thread-safe cache of decoded Parquet Split-Block Bloom Filters (`Sbbf`),
/// keyed by `(row_group_idx, parquet_leaf_idx)`, with footer-tail reuse, sibling announcement,
/// and per-`(rg, leaf)` in-flight deduplication.
#[derive(Debug)]
pub(crate) struct ParquetBloomStore {
    object_id: ObjectId,
    metadata: Arc<ParquetMetaData>,
    cache: RwLock<SbbfCacheMap>,
    flights: FlightTable<(usize, usize), Option<Arc<Sbbf>>>,
    counters: Option<Arc<IndexProbeCounters>>,
    tail: Option<(Range<u64>, Bytes)>,
    sibling_groups: Arc<[usize]>,
}

impl ParquetBloomStore {
    /// Creates a new `ParquetBloomStore` for `object_id` and `metadata`.
    #[must_use]
    pub fn new(object_id: ObjectId, metadata: Arc<ParquetMetaData>) -> Self {
        Self {
            object_id,
            metadata,
            cache: RwLock::new(FxHashMap::default()),
            flights: FlightTable::new(),
            counters: None,
            tail: None,
            sibling_groups: Arc::from([]),
        }
    }

    /// Count physical filter probes, including probes served from the decoded cache.
    #[must_use]
    pub fn with_counters(mut self, counters: Option<Arc<IndexProbeCounters>>) -> Self {
        self.counters = counters;
        self
    }

    /// Reuses already-fetched footer tail bytes when bloom filters reside before the footer.
    #[must_use]
    pub fn with_tail(mut self, tail: Option<(Range<u64>, Bytes)>) -> Self {
        self.tail = tail;
        self
    }

    /// Records surviving row-group ordinals so bloom reads can announce sibling bloom ranges
    /// to `IoScheduler` for coalescing.
    #[must_use]
    pub fn with_sibling_groups(mut self, groups: Arc<[usize]>) -> Self {
        self.sibling_groups = groups;
        self
    }

    /// Return an addressable top-level field with a compatible physical
    /// representation. In particular, an Arrow Date64 can be restored from
    /// a DATE column whose filter contains days, not milliseconds.
    pub(crate) fn leaf(schema: &ParquetSchemaMap, field: FieldOrdinal) -> Option<usize> {
        let leaves = schema.leaf_range(field)?;
        if leaves.len() != 1 {
            return None;
        }
        let arrow = schema.arrow_schema().fields().get(field.0)?;
        let descriptor = schema
            .arrow_metadata()
            .metadata()
            .file_metadata()
            .schema_descr()
            .column(leaves.start);
        let mut ty = arrow.data_type();
        while let DataType::Dictionary(_, value) = ty {
            ty = value.as_ref();
        }
        if descriptor.max_rep_level() != 0
            || descriptor.path().parts().len() != 1
            || descriptor.name() != arrow.name().as_str()
            || matches!(
                (descriptor.physical_type(), ty),
                (PhysicalType::INT96, _)
                    | (PhysicalType::INT32, DataType::Date64)
                    | (
                        PhysicalType::BYTE_ARRAY,
                        DataType::Decimal32(..)
                            | DataType::Decimal64(..)
                            | DataType::Decimal128(..)
                            | DataType::Decimal256(..)
                    )
            )
        {
            return None;
        }
        Some(leaves.start)
    }

    pub(crate) fn filter_bytes(chunk: &ColumnChunkMetaData) -> Option<usize> {
        if chunk.file_path().is_some() || chunk.bloom_filter_offset()? < 0 {
            return None;
        }
        match chunk.bloom_filter_length() {
            Some(n) if n > 0 => usize::try_from(n).ok(),
            Some(_) => None,
            None => Some(UNKNOWN_FILTER_BYTES),
        }
    }

    fn known_filter_range(chunk: &ColumnChunkMetaData) -> Option<Range<u64>> {
        if chunk.file_path().is_some() {
            return None;
        }
        let off = u64::try_from(chunk.bloom_filter_offset()?).ok()?;
        let len = u64::try_from(chunk.bloom_filter_length()?).ok()?;
        if len == 0 {
            return None;
        }
        let end = off.checked_add(len)?;
        Some(off..end)
    }

    fn in_tail(&self, range: &Range<u64>) -> bool {
        self.tail
            .as_ref()
            .is_some_and(|(t, _)| t.start <= range.start && range.end <= t.end)
    }

    fn probe_cost(
        &self,
        cache: &SbbfCacheMap,
        group: usize,
        probe: &BloomProbe,
    ) -> Option<EvidenceCost> {
        match cache.get(&(group, probe.leaf)) {
            Some(None) => None,
            Some(Some(_)) => Some(EvidenceCost::InMemory),
            None => {
                let in_tail = self
                    .metadata
                    .column_chunk(group, probe.leaf)
                    .ok()
                    .and_then(Self::known_filter_range)
                    .is_some_and(|r| self.in_tail(&r));
                if in_tail {
                    Some(EvidenceCost::InMemory)
                } else {
                    Some(EvidenceCost::RequiresIo {
                        estimated_bytes: probe.bytes,
                    })
                }
            }
        }
    }

    pub(crate) fn membership_leaf(
        schema: &ParquetSchemaMap,
        clause: &MembershipClause,
    ) -> Option<usize> {
        let field = clause.resolve_column(schema.vortex_dtype())?;
        let leaf = Self::leaf(schema, field)?;
        let descriptor = schema
            .arrow_metadata()
            .metadata()
            .file_metadata()
            .schema_descr()
            .column(leaf);
        (!clause.literals.is_empty()
            && clause.literals.iter().all(|lit| {
                Self::visit_bytes(&descriptor, lit, clause.float_order, |_| false).is_some()
            }))
        .then_some(leaf)
    }

    /// Costing and probing must resolve the same non-repeated leaf in file order.
    fn probes(
        metadata: &ParquetMetaData,
        group: usize,
        schema: &ParquetSchemaMap,
        predicate: &BoundExpression,
    ) -> impl Iterator<Item = BloomProbe> {
        MembershipClause::extract_all(predicate)
            .into_iter()
            .filter_map(move |clause| {
                let leaf = Self::membership_leaf(schema, &clause)?;
                let chunk = metadata.column_chunk(group, leaf).ok()?;
                let bytes = Self::filter_bytes(chunk)?;
                let descriptor = chunk.column_descr_ptr();
                Some(BloomProbe {
                    leaf,
                    descriptor,
                    bytes,
                    clause,
                })
            })
    }

    /// Pre-encodes membership clauses once for [`scandal::plan::SecondaryIndex::prepare_index`],
    /// returning `(EvidenceCost, Vec<PreparedBloomProbe>)` when at least one bloom applies.
    pub(crate) fn prepare_probes(
        &self,
        group: usize,
        schema: &ParquetSchemaMap,
        predicate: &BoundExpression,
    ) -> Option<(EvidenceCost, Vec<PreparedBloomProbe>)> {
        let cache = self.cache.read();
        let mut prepared = Vec::new();
        let mut estimated_bytes: Option<usize> = None;
        for clause in MembershipClause::extract_all(predicate) {
            let Some(field) = clause.resolve_column(schema.vortex_dtype()) else {
                continue;
            };
            let Some(leaf) = Self::leaf(schema, field) else {
                continue;
            };
            let Ok(chunk) = self.metadata.column_chunk(group, leaf) else {
                continue;
            };
            let Some(bytes) = Self::filter_bytes(chunk) else {
                continue;
            };
            let descriptor = chunk.column_descr_ptr();
            let Some(encoded_literals) =
                Self::encode_literals_bytes(&descriptor, &clause.literals, clause.float_order)
            else {
                continue;
            };
            let probe_cost = match cache.get(&(group, leaf)) {
                Some(None) => continue,
                Some(Some(_)) => 0,
                None => {
                    if Self::known_filter_range(chunk).is_some_and(|r| self.in_tail(&r)) {
                        0
                    } else {
                        bytes
                    }
                }
            };
            estimated_bytes = Some(estimated_bytes.unwrap_or(0).saturating_add(probe_cost));
            prepared.push(PreparedBloomProbe {
                leaf,
                encoded_literals,
            });
        }
        let total = estimated_bytes?;
        let cost = if total == 0 {
            EvidenceCost::InMemory
        } else {
            EvidenceCost::RequiresIo {
                estimated_bytes: total,
            }
        };
        Some((cost, prepared))
    }

    pub(crate) fn index_cost(
        &self,
        group: usize,
        schema: &ParquetSchemaMap,
        predicate: &BoundExpression,
    ) -> Option<EvidenceCost> {
        let cache = self.cache.read();
        let estimated_bytes = Self::probes(&self.metadata, group, schema, predicate)
            .filter_map(|probe| self.probe_cost(&cache, group, &probe))
            .map(|cost| match cost {
                EvidenceCost::InMemory => 0,
                EvidenceCost::RequiresIo { estimated_bytes } => estimated_bytes,
            })
            .reduce(usize::saturating_add)?;
        Some(if estimated_bytes == 0 {
            EvidenceCost::InMemory
        } else {
            EvidenceCost::RequiresIo { estimated_bytes }
        })
    }

    fn announce_sibling_blooms(&self, group: usize, leaves: &[usize], io: &mut IoContext<'_>) {
        if self.sibling_groups.len() <= 1 && leaves.len() <= 1 {
            return;
        }
        let cache = self.cache.read();
        let obj_len = io.scheduler().object_len(self.object_id);
        let mut ranges = Vec::new();
        // Announce additional leaves in the current group + sibling groups' blooms for these leaves.
        for &leaf in leaves {
            for &rg in self.sibling_groups.iter() {
                if rg == group && leaves.len() == 1 {
                    continue;
                }
                if cache.contains_key(&(rg, leaf)) {
                    continue;
                }
                if let Ok(chunk) = self.metadata.column_chunk(rg, leaf)
                    && let Some(r) = Self::known_filter_range(chunk)
                    && !self.in_tail(&r)
                    && obj_len.is_none_or(|len| r.end <= len)
                {
                    ranges.push(r);
                }
            }
        }
        drop(cache);
        if !ranges.is_empty() {
            io.announce_metadata(self.object_id, ranges.into_iter());
        }
    }

    /// Evaluates pre-prepared bloom probes: checks cached `Sbbf`s synchronously with ZERO
    /// `io.compute` hops, falling back to `get_or_load` only on cache misses!
    pub(crate) async fn refutes_prepared(
        &self,
        group: usize,
        probes: &[PreparedBloomProbe],
        io: &mut IoContext<'_>,
        rejected_zones: impl Fn(usize) -> usize,
    ) -> VortexResult<bool> {
        if probes.is_empty() {
            return Ok(false);
        }
        // Fast path: check any already-cached filters synchronously before touching I/O!
        let mut uncached_indices = Vec::new();
        {
            let cache = self.cache.read();
            for (idx, probe) in probes.iter().enumerate() {
                match cache.get(&(group, probe.leaf)) {
                    Some(Some(sbbf)) => {
                        let absent = Self::all_encoded_absent(sbbf, &probe.encoded_literals);
                        if let Some(counters) = &self.counters {
                            counters.record_probe();
                            if absent {
                                counters.record_pruned(
                                    u64::try_from(rejected_zones(probe.leaf)).unwrap_or(u64::MAX),
                                );
                            }
                        }
                        if absent {
                            return Ok(true);
                        }
                    }
                    Some(None) => {}
                    None => uncached_indices.push(idx),
                }
            }
        }
        if uncached_indices.is_empty() {
            return Ok(false);
        }
        let uncached_leaves: Vec<usize> = uncached_indices
            .iter()
            .map(|&idx| probes[idx].leaf)
            .collect();
        self.announce_sibling_blooms(group, &uncached_leaves, io);

        for idx in uncached_indices {
            let probe = &probes[idx];
            let Some(sbbf) = self.get_or_load(group, probe.leaf, io).await? else {
                continue;
            };
            let absent = Self::all_encoded_absent(&sbbf, &probe.encoded_literals);
            if let Some(counters) = &self.counters {
                counters.record_probe();
                if absent {
                    counters.record_pruned(
                        u64::try_from(rejected_zones(probe.leaf)).unwrap_or(u64::MAX),
                    );
                }
            }
            if absent {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A negative probe covers every window of this physical row group.
    /// Count the refuting leaf's zones in the same job. A second suspension
    /// for telemetry would give a racing payload an extra chance to win.
    pub(crate) async fn refutes(
        &self,
        group: usize,
        schema: &ParquetSchemaMap,
        predicate: &BoundExpression,
        io: &mut IoContext<'_>,
        rejected_zones: impl Fn(usize) -> usize + Clone + Send + 'static,
    ) -> VortexResult<bool> {
        let metadata = Arc::clone(&self.metadata);
        let schema = schema.clone();
        let predicate = predicate.clone();
        let mut probes = io
            .compute(move |_| {
                Ok(Self::probes(&metadata, group, &schema, &predicate).collect::<Vec<_>>())
            })
            .await?;
        {
            let cache = self.cache.read();
            probes.retain(|probe| self.probe_cost(&cache, group, probe).is_some());
            probes.sort_by_key(|probe| self.probe_cost(&cache, group, probe));
        }
        let leaves: Vec<usize> = probes.iter().map(|p| p.leaf).collect();
        self.announce_sibling_blooms(group, &leaves, io);

        for probe in probes {
            let Some(sbbf) = self.get_or_load(group, probe.leaf, io).await? else {
                continue;
            };
            let count = self.counters.as_ref().map(|_| rejected_zones.clone());
            let (absent, zones) = io
                .compute(move |_| {
                    let absent = Self::all_literals_absent(
                        &sbbf,
                        &probe.descriptor,
                        &probe.clause.literals,
                        probe.clause.float_order,
                    );
                    let zones = if absent {
                        count.map(|count| count(probe.leaf))
                    } else {
                        None
                    };
                    Ok((absent, zones))
                })
                .await?;
            if let Some(counters) = &self.counters {
                counters.record_probe();
                if let Some(zones) = zones {
                    counters.record_pruned(u64::try_from(zones).unwrap_or(u64::MAX));
                }
            }
            if absent {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Cache unusable optional filters as well as decoded ones. Transport and
    /// cancellation errors propagate to the caller and leave the entry retryable.
    /// Concurrent windows on the same `(row_group_idx, leaf_idx)` coalesce via `FlightTable`.
    pub async fn get_or_load(
        &self,
        row_group_idx: usize,
        leaf_idx: usize,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<Sbbf>>> {
        let key = (row_group_idx, leaf_idx);
        if let Some(cached) = self.cache.read().get(&key).cloned() {
            return Ok(cached);
        }
        match self.flights.acquire(key) {
            FlightAcquire::Hit(val) => Ok(val),
            FlightAcquire::Leader(leader) => self.load_as_leader(key, leader, io).await,
            FlightAcquire::Joined(mut follower) => loop {
                match follower.poll() {
                    FlightPoll::Ready(Ok(val)) => return Ok(val),
                    FlightPoll::Ready(Err(err)) => {
                        return Err(vortex_err!("Parquet bloom filter load failed: {err}"));
                    }
                    FlightPoll::Promoted(leader) => {
                        return self.load_as_leader(key, leader, io).await;
                    }
                    FlightPoll::Pending(waiter) => {
                        waiter.wait().await;
                    }
                }
            },
        }
    }

    async fn load_as_leader(
        &self,
        key: (usize, usize),
        leader: FlightLeader<(usize, usize), Option<Arc<Sbbf>>>,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<Sbbf>>> {
        if let Some(cached) = self.cache.read().get(&key).cloned() {
            leader.complete_transient(Ok(cached.clone()));
            return Ok(cached);
        }
        let result = self.fetch_and_decode_bloom(key.0, key.1, io).await;
        match result {
            Ok(filter) => {
                let stored = self.cache.write().entry(key).or_insert(filter).clone();
                leader.complete_transient(Ok(stored.clone()));
                Ok(stored)
            }
            Err(err) => {
                let err_msg = err.to_string();
                leader.complete(Err(Arc::new(vortex_err!("{err_msg}"))));
                Err(err)
            }
        }
    }

    async fn fetch_and_decode_bloom(
        &self,
        row_group_idx: usize,
        leaf_idx: usize,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<Sbbf>>> {
        let chunk = self
            .metadata
            .column_chunk(row_group_idx, leaf_idx)
            .map_err(pq_err)?;
        let Some(budget) = Self::filter_bytes(chunk) else {
            return Ok(None);
        };
        let Ok(Some(decoder)) = SbbfPushDecoder::try_new(chunk) else {
            return Ok(None);
        };
        let object = self.object_id;
        let extent = io.scheduler().object_len(object);
        let tail = self.tail.clone();
        io.discover(move |_| BloomRead::start(object, extent, tail, budget as u64, decoder))
            .await
    }
}

struct BloomRead {
    object: ObjectId,
    extent: Option<u64>,
    tail: Option<(Range<u64>, Bytes)>,
    remaining: u64,
    decoder: SbbfPushDecoder,
    ranges: Vec<Range<u64>>,
    missing: Vec<Range<u64>>,
    targets: Vec<ReadTarget>,
}

impl BloomRead {
    fn start(
        object: ObjectId,
        extent: Option<u64>,
        tail: Option<(Range<u64>, Bytes)>,
        remaining: u64,
        decoder: SbbfPushDecoder,
    ) -> VortexResult<ControlFlow<Option<Arc<Sbbf>>, Self>> {
        Self {
            object,
            extent,
            tail,
            remaining,
            decoder,
            ranges: Vec::new(),
            missing: Vec::new(),
            targets: Vec::new(),
        }
        .advance()
    }

    fn tail_view(&self, ranges: &[Range<u64>]) -> RetainedTail {
        if let Some((tail_range, bytes)) = &self.tail
            && ranges.iter().all(|r| r.end <= tail_range.end)
        {
            return RetainedTail::new(self.object, tail_range.start, bytes.clone());
        }
        RetainedTail::new(self.object, u64::MAX, Bytes::new())
    }

    fn advance(mut self) -> VortexResult<ControlFlow<Option<Arc<Sbbf>>, Self>> {
        match self.decoder.try_decode() {
            Ok(DecodeResult::Data(filter)) => Ok(ControlFlow::Break(Some(Arc::new(filter)))),
            Ok(DecodeResult::NeedsData(ranges)) => {
                let requested = ranges.iter().try_fold(0_u64, |sum, range| {
                    sum.checked_add(range.end.checked_sub(range.start)?)
                });
                let Some(after) = requested.and_then(|bytes| self.remaining.checked_sub(bytes))
                else {
                    return Ok(ControlFlow::Break(None));
                };
                if let Some(len) = self.extent
                    && ranges.iter().any(|range| range.end > len)
                {
                    return Ok(ControlFlow::Break(None));
                }
                let tail = self.tail_view(&ranges);
                let mut missing = Vec::new();
                for range in &ranges {
                    let Ok(opt) = tail.missing_range(range.clone()) else {
                        return Ok(ControlFlow::Break(None));
                    };
                    if let Some(miss) = opt {
                        missing.push(miss);
                    }
                }
                self.targets = ParquetRangeSlicer::build_targets(self.object, &missing)?;
                self.remaining = after;
                self.ranges = ranges;
                self.missing = missing;
                Ok(ControlFlow::Continue(self))
            }
            Ok(DecodeResult::Finished) | Err(_) => Ok(ControlFlow::Break(None)),
        }
    }
}

impl FetchDecode for BloomRead {
    type Output = ControlFlow<Option<Arc<Sbbf>>, Self>;

    fn targets(&self) -> &[ReadTarget] {
        &self.targets
    }

    fn extent(&self) -> Option<(ObjectId, u64)> {
        Some((self.object, self.extent?))
    }

    fn priority(&self) -> FetchPriority {
        FetchPriority::Normal
    }

    fn decode(
        mut self,
        buffers: Vec<BufferHandle>,
        _: &ResidentBytes<'_>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Self::Output> {
        let fetched = ParquetRangeSlicer::slice_ranges(
            &self.missing,
            std::mem::take(&mut self.targets),
            buffers,
        )?;
        let tail = self.tail_view(&self.ranges);
        let mut fetched_handles = fetched
            .into_iter()
            .map(|bytes| BufferHandle::new_host(ByteBuffer::from(bytes)));
        let mut resolved = Vec::with_capacity(self.ranges.len());
        for range in &self.ranges {
            resolved.push(tail.resolve(range.clone(), &mut fetched_handles)?);
        }
        let ranges = std::mem::take(&mut self.ranges);
        self.missing.clear();
        self.decoder.push_ranges(ranges, resolved).map_err(pq_err)?;
        self.advance()
    }
}

#[cfg(test)]
mod tests;
