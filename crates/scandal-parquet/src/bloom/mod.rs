//! Parquet split-block Bloom filters. The footer advertises each filter.
//! Only a worker evaluating an admitted offer may fetch it.

use std::sync::Arc;

use arrow_schema::DataType;
use parking_lot::RwLock;
use parquet::DecodeResult;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::{BITSET_MAX_LENGTH, Sbbf, SbbfPushDecoder};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use scandal::compile::MembershipClause;
use scandal::format::IndexProbeCounters;
use scandal::io::{FetchPriority, ObjectId};
use scandal::plan::{EvidenceCost, FieldOrdinal, IoContext};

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

/// Scan-scoped thread-safe cache of decoded Parquet Split-Block Bloom Filters (`Sbbf`),
/// keyed by `(row_group_idx, parquet_leaf_idx)`.
#[derive(Debug)]
pub(crate) struct ParquetBloomStore {
    object_id: ObjectId,
    metadata: Arc<ParquetMetaData>,
    cache: RwLock<SbbfCacheMap>,
    counters: Option<Arc<IndexProbeCounters>>,
}

impl ParquetBloomStore {
    /// Creates a new `ParquetBloomStore` for `object_id` and `metadata`.
    #[must_use]
    pub fn new(object_id: ObjectId, metadata: Arc<ParquetMetaData>) -> Self {
        Self {
            object_id,
            metadata,
            cache: RwLock::new(FxHashMap::default()),
            counters: None,
        }
    }

    /// Count physical filter probes, including probes served from the decoded cache.
    #[must_use]
    pub fn with_counters(mut self, counters: Option<Arc<IndexProbeCounters>>) -> Self {
        self.counters = counters;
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

    pub(crate) fn index_cost(
        &self,
        group: usize,
        schema: &ParquetSchemaMap,
        predicate: &BoundExpression,
    ) -> Option<EvidenceCost> {
        let estimated_bytes = Self::probes(&self.metadata, group, schema, predicate)
            .filter_map(|probe| match self.cache.read().get(&(group, probe.leaf)) {
                Some(None) => None,
                Some(Some(_)) => Some(0),
                None => Some(probe.bytes),
            })
            .reduce(usize::saturating_add)?;
        Some(if estimated_bytes == 0 {
            EvidenceCost::InMemory
        } else {
            EvidenceCost::RequiresIo { estimated_bytes }
        })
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
        let probes = io
            .compute(move |_| {
                Ok(Self::probes(&metadata, group, &schema, &predicate).collect::<Vec<_>>())
            })
            .await?;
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
        let chunk = self
            .metadata
            .column_chunk(row_group_idx, leaf_idx)
            .map_err(pq_err)?;
        let Some(budget) = Self::filter_bytes(chunk) else {
            return Ok(None);
        };
        let mut remaining = budget as u64;
        let filter = if let Ok(Some(mut decoder)) = SbbfPushDecoder::try_new(chunk) {
            // Without input the decoder can only name its first range.
            // Every turn with bytes (including an older writer's header)
            // runs on compute. Only completed filters enter the cache.
            let mut step = decoder.try_decode();
            loop {
                match step {
                    Ok(DecodeResult::Data(filter)) => break Some(Arc::new(filter)),
                    Ok(DecodeResult::NeedsData(ranges)) => {
                        let requested = ranges.iter().try_fold(0_u64, |sum, range| {
                            sum.checked_add(range.end.checked_sub(range.start)?)
                        });
                        let Some(after) = requested.and_then(|bytes| remaining.checked_sub(bytes))
                        else {
                            break None;
                        };
                        remaining = after;
                        if let Some(len) = io.scheduler().object_len(self.object_id)
                            && ranges.iter().any(|range| range.end > len)
                        {
                            break None;
                        }
                        let bufs = ParquetRangeSlicer::fetch_ranges(
                            self.object_id,
                            &ranges,
                            FetchPriority::Normal,
                            io,
                        )
                        .await?;
                        (decoder, step) = io
                            .compute(move |_| {
                                decoder.push_ranges(ranges, bufs).map_err(pq_err)?;
                                let step = decoder.try_decode();
                                Ok((decoder, step))
                            })
                            .await?;
                    }
                    Ok(DecodeResult::Finished) | Err(_) => break None,
                }
            }
        } else {
            None
        };
        Ok(self.cache.write().entry(key).or_insert(filter).clone())
    }
}

#[cfg(test)]
mod tests;
