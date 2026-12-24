//! Host-provided membership filters with absolute table row coordinates.
use arrow_array::RecordBatch;
use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::future::BoxFuture;
use parquet::bloom_filter::Sbbf;
use rustc_hash::FxHashMap;
use scandal::compile::MembershipClause;
use scandal::format::{IndexProbeCounters, IndexProbeSnapshot};
use scandal::plan::{
    BoundExpression, BoundIndex, EvidenceCost, FieldOrdinal, IndexEvidence, IoContext, Plan,
    RootIndex, RowSet, SecondaryIndex,
};
use std::ops::Range;
use std::sync::{Arc, Weak};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

mod values;

use values::{all_vortex_scalars_absent, populate_sbbf_from_arrow};

/// Format-agnostic per-zone Split-Block Bloom Filter (`Sbbf`) secondary index, enabling
/// [`super::RuntimeBloomFilterPushdown`] to prune dead zones on non-monotonic equality /
/// `IN`-list / hash-join predicates where min-max zone maps span the entire key domain.
#[derive(Debug)]
pub struct ZoneBloomIndex {
    // Keep the allocation identity alive without retaining the table.
    snapshot: Weak<Plan>,
    zone_rows: u64,
    ranges: Vec<RangeBloomFilters>,
    fields: FxHashMap<FieldOrdinal, FieldRef>,
    simulated_io_cost: bool,
}

/// Backwards-compatible alias for [`ZoneBloomIndex`].
pub type VortexZoneBloomIndex = ZoneBloomIndex;

/// The filters of one range of the table's rows, its zones counted from the range's start.
#[derive(Debug)]
struct RangeBloomFilters {
    rows: Range<u64>,
    columns: FxHashMap<FieldOrdinal, Vec<Option<Arc<Sbbf>>>>,
    bytes_per_zone: FxHashMap<FieldOrdinal, u64>,
}

fn compatible_key_type(left: &DataType, right: &DataType) -> bool {
    left == right
        || (left.is_string() && right.is_string())
        || (left.is_binary() && right.is_binary())
}

impl crate::MembershipIndex for ZoneBloomIndex {
    fn compatible_with(&self, root: &Arc<Plan>, schema: &Schema) -> bool {
        self.snapshot.ptr_eq(&Arc::downgrade(root))
            && self.fields.iter().all(|(col, expected)| {
                schema.fields().get(col.0).is_some_and(|actual| {
                    actual.name() == expected.name()
                        && compatible_key_type(actual.data_type(), expected.data_type())
                })
            })
    }

    fn has_column(&self, col: FieldOrdinal) -> bool {
        self.ranges.iter().any(|r| r.columns.contains_key(&col))
    }

    fn bind(
        self: Arc<Self>,
        table: DType,
        counters: Arc<IndexProbeCounters>,
    ) -> Arc<dyn RootIndex> {
        Arc::new(BoundSidecar::new(self, table, counters))
    }
}

impl ZoneBloomIndex {
    /// Builds a [`ZoneBloomIndex`] across `file_batches`, consecutive ranges of the table's
    /// rows in row order (each file of a directory, say, or each data file of an Iceberg table),
    /// for `indexed_cols` at `zone_rows` granularity (`8_192` rows in standard Vortex
    /// `ZonedLayout`), zones counted from each range's start, and target false-positive
    /// probability `fpp` (e.g. `0.01`).
    ///
    /// The caller supplies batches from this immutable root, in physical
    /// row order before deletes. The batches may cover a prefix and may
    /// cross file boundaries. Reopening or reordering the table requires a
    /// new index even when the schema and row count remain unchanged.
    pub fn try_from_file_batches(
        root: &Arc<Plan>,
        schema: &Schema,
        file_batches: &[Vec<RecordBatch>],
        indexed_cols: &[usize],
        zone_rows: u64,
        fpp: f64,
    ) -> DFResult<Self> {
        let mut fields = FxHashMap::default();
        for &column in indexed_cols {
            let field = schema.fields().get(column).ok_or_else(|| {
                DataFusionError::Plan(format!("Missing Bloom index field {column}"))
            })?;
            fields.insert(FieldOrdinal(column), Arc::clone(field));
        }
        let z_rows = zone_rows.max(1);
        let z_rows_usize = usize::try_from(z_rows).unwrap_or(usize::MAX);
        let overflow = || DataFusionError::Plan("Bloom sidecar row offset overflow".into());
        let clamped_fpp = fpp.clamp(0.000_1, 0.25);
        let mut ranges = Vec::with_capacity(file_batches.len());
        let mut start = 0_u64;

        for batches in file_batches {
            let mut end = start;
            for batch in batches {
                if batch.schema().fields() != schema.fields() {
                    return Err(DataFusionError::Plan(
                        "Bloom input fields must match the table schema in order".into(),
                    ));
                }
                let count = u64::try_from(batch.num_rows()).map_err(|_| overflow())?;
                end = end.checked_add(count).ok_or_else(overflow)?;
            }
            // Concatenation and slicing use usize offsets inside a single range.
            let total_rows = usize::try_from(end - start).map_err(|_| overflow())?;
            let num_zones = total_rows.div_ceil(z_rows_usize);
            let mut columns: FxHashMap<FieldOrdinal, Vec<Option<Arc<Sbbf>>>> = FxHashMap::default();
            let mut bytes_per_zone: FxHashMap<FieldOrdinal, u64> = FxHashMap::default();

            if num_zones > 0 {
                let merged_opt = if batches.len() == 1 {
                    Some(batches[0].clone())
                } else if batches.is_empty() {
                    None
                } else {
                    Some(
                        arrow_select::concat::concat_batches(&Arc::new(schema.clone()), batches)
                            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
                    )
                };

                if let Some(full_batch) = merged_opt {
                    for &col_idx in indexed_cols {
                        let col_arr = full_batch.column(col_idx);
                        let mut zone_filters = Vec::with_capacity(num_zones);
                        let mut max_filter_bytes = 0_u64;
                        for z in 0..num_zones {
                            let start = z.saturating_mul(z_rows_usize);
                            if start >= full_batch.num_rows() {
                                zone_filters.push(None);
                                continue;
                            }
                            let len = z_rows_usize.min(full_batch.num_rows() - start);
                            let slice = col_arr.slice(start, len);
                            let ndv = u64::try_from(len.max(8)).unwrap_or(8);
                            let mut sbbf = Sbbf::new_with_ndv_fpp(ndv, clamped_fpp)
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                            if populate_sbbf_from_arrow(slice.as_ref(), &mut sbbf) {
                                // Simulate reading the filter bitset without serializing it.
                                let byte_len = u64::try_from(sbbf.num_blocks())
                                    .unwrap_or(u64::MAX)
                                    .saturating_mul(32);
                                max_filter_bytes = max_filter_bytes.max(byte_len);
                                zone_filters.push(Some(Arc::new(sbbf)));
                            } else {
                                zone_filters.push(None);
                            }
                        }
                        if zone_filters.iter().any(Option::is_some) {
                            columns.insert(FieldOrdinal(col_idx), zone_filters);
                            bytes_per_zone.insert(FieldOrdinal(col_idx), max_filter_bytes);
                        }
                    }
                }
            }

            ranges.push(RangeBloomFilters {
                rows: start..end,
                columns,
                bytes_per_zone,
            });
            start = end;
        }

        if root
            .row_domain()
            .exact_rows()
            .is_none_or(|rows| start > rows)
        {
            return Err(DataFusionError::Plan(
                "Bloom input needs a verified physical range in the supplied root".into(),
            ));
        }
        Ok(Self {
            snapshot: Arc::downgrade(root),
            zone_rows: z_rows,
            fields,
            ranges,
            simulated_io_cost: true,
        })
    }

    /// Reports simulated bitset I/O as [`EvidenceCost::RequiresIo`] by default, or
    /// [`EvidenceCost::InMemory`] (`false`).
    #[must_use]
    pub const fn with_io_roi_gate(mut self, enabled: bool) -> Self {
        self.simulated_io_cost = enabled;
        self
    }

    /// Whether some range overlapping the table's rows `rows` keeps filters.
    fn has_filters_over(&self, rows: Range<u64>) -> bool {
        self.overlapping(rows)
            .any(|range| !range.columns.is_empty())
    }

    /// The ranges overlapping the table's rows `rows`, in row order.
    fn overlapping(&self, rows: Range<u64>) -> impl Iterator<Item = &RangeBloomFilters> {
        let first = self
            .ranges
            .partition_point(|range| range.rows.end <= rows.start);
        self.ranges[first..]
            .iter()
            .take_while(move |range| range.rows.start < rows.end)
            .filter(|range| !range.rows.is_empty())
    }

    /// Cost and execution must count clipped edge zones the same way.
    fn zone_ranges(
        &self,
        rows: Range<u64>,
    ) -> impl Iterator<Item = (&RangeBloomFilters, Range<u64>)> {
        self.overlapping(rows.clone()).map(move |range| {
            let start = rows.start.max(range.rows.start) - range.rows.start;
            let end = rows.end.min(range.rows.end) - range.rows.start;
            (range, start / self.zone_rows..end.div_ceil(self.zone_rows))
        })
    }

    fn zones_over(&self, rows: Range<u64>) -> impl Iterator<Item = ZoneSegment<'_>> {
        let z_rows = self.zone_rows;
        self.zone_ranges(rows.clone())
            .flat_map(move |(range, zones)| {
                let start = rows.start.max(range.rows.start);
                let end = rows.end.min(range.rows.end);
                zones.map(move |zone| {
                    let zone_start = range.rows.start + zone * z_rows;
                    ZoneSegment {
                        range,
                        zone: usize::try_from(zone).unwrap_or(usize::MAX),
                        rows: zone_start.max(start)..zone_start.saturating_add(z_rows).min(end),
                    }
                })
            })
    }

    /// Configured zone row length.
    #[must_use]
    pub const fn zone_rows(&self) -> u64 {
        self.zone_rows
    }
}

/// One zone of a range's filters, clipped to the table rows a part covers.
struct ZoneSegment<'a> {
    range: &'a RangeBloomFilters,
    zone: usize,
    rows: Range<u64>,
}

impl ZoneSegment<'_> {
    /// Whether some clause's filter for this zone says every literal is absent.
    fn falsified_by(&self, clauses: &[(FieldOrdinal, MembershipClause)]) -> bool {
        clauses.iter().any(|(column, clause)| {
            self.range
                .columns
                .get(column)
                .and_then(|filters| filters.get(self.zone))
                .and_then(Option::as_ref)
                .is_some_and(|sbbf| {
                    all_vortex_scalars_absent(sbbf, &clause.literals, clause.float_order)
                })
        })
    }
}

/// The sidecar's table binding survives rebinding the query to physical file schemas.
#[derive(Debug)]
pub(crate) struct BoundSidecar {
    index: Arc<ZoneBloomIndex>,
    table: DType,
    counters: Arc<IndexProbeCounters>,
}

impl BoundSidecar {
    pub(crate) fn new(
        index: Arc<ZoneBloomIndex>,
        table: DType,
        counters: Arc<IndexProbeCounters>,
    ) -> Self {
        Self {
            index,
            table,
            counters,
        }
    }

    fn clauses(&self, predicate: &BoundExpression) -> Vec<(FieldOrdinal, MembershipClause)> {
        MembershipClause::extract_all(predicate)
            .into_iter()
            .filter_map(|clause| {
                let id = clause.resolve_column(&self.table)?;
                self.index.fields.contains_key(&id).then_some((id, clause))
            })
            .collect()
    }
}

impl RootIndex for BoundSidecar {
    fn bind_physical_rows(self: Arc<Self>, rows: Range<u64>) -> Option<Arc<dyn SecondaryIndex>> {
        if rows.is_empty() || !self.index.has_filters_over(rows.clone()) {
            return None;
        }
        Some(Arc::new(ZoneBloomEvidenceSource {
            sidecar: self,
            rows,
        }))
    }
}

#[derive(Debug)]
struct ZoneBloomEvidenceSource {
    sidecar: Arc<BoundSidecar>,
    rows: Range<u64>,
}

#[derive(Debug)]
struct BoundZoneBloom {
    sidecar: Arc<BoundSidecar>,
    rows: Range<u64>,
    clauses: Arc<[(FieldOrdinal, MembershipClause)]>,
    cost: EvidenceCost,
}

impl SecondaryIndex for ZoneBloomEvidenceSource {
    fn bind_index(&self, predicate: &BoundExpression) -> Option<Box<dyn BoundIndex>> {
        let clauses = self.sidecar.clauses(predicate);
        let mut filter_bytes = None::<u64>;
        for (range, zones) in self.sidecar.index.zone_ranges(self.rows.clone()) {
            for (column, _) in &clauses {
                if let Some(&unit) = range.bytes_per_zone.get(column) {
                    let bytes = unit.saturating_mul(zones.end - zones.start);
                    filter_bytes = Some(filter_bytes.unwrap_or(0).saturating_add(bytes));
                }
            }
        }
        let filter_bytes = filter_bytes?;
        let cost = if self.sidecar.index.simulated_io_cost {
            EvidenceCost::RequiresIo {
                estimated_bytes: usize::try_from(filter_bytes).unwrap_or(usize::MAX),
            }
        } else {
            EvidenceCost::InMemory
        };
        Some(Box::new(BoundZoneBloom {
            sidecar: Arc::clone(&self.sidecar),
            rows: self.rows.clone(),
            clauses: Arc::from(clauses),
            cost,
        }))
    }
}

impl BoundIndex for BoundZoneBloom {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(self.cost)
    }

    fn eval<'a>(
        &'a self,
        row_range: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        let start = self.rows.start;
        let request = start.saturating_add(row_range.start)
            ..start.saturating_add(row_range.end).min(self.rows.end);
        if request.is_empty() {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }
        let sidecar = Arc::clone(&self.sidecar);
        let clauses = Arc::clone(&self.clauses);
        let probe = io.compute(move |_| Ok(sidecar.probe_clauses(&clauses, start, request)));
        Box::pin(async move {
            let (evidence, counts) = probe.await?;
            self.sidecar.counters.record_probes(counts.probes);
            self.sidecar.counters.record_pruned(counts.zones_pruned);
            Ok(evidence)
        })
    }
}

impl BoundSidecar {
    /// Preserve gaps between covered zones and return child-local rows.
    fn probe_clauses(
        &self,
        clauses: &[(FieldOrdinal, MembershipClause)],
        start: u64,
        request: Range<u64>,
    ) -> (IndexEvidence, IndexProbeSnapshot) {
        let mut counts = IndexProbeSnapshot::default();
        let mut surviving = Vec::new();
        let mut next = request.start;
        for zone in self.index.zones_over(request.clone()) {
            if clauses
                .iter()
                .any(|(id, _)| zone.range.columns.contains_key(id))
            {
                counts.probes += 1;
            }
            if zone.falsified_by(clauses) {
                surviving.push(next - start..zone.rows.start - start);
                next = zone.rows.end;
                counts.zones_pruned += 1;
            }
        }
        surviving.push(next - start..request.end - start);

        let evidence = if counts.zones_pruned > 0 {
            surviving.retain(|rows| !rows.is_empty());
            IndexEvidence::Candidates(RowSet::from_ranges(surviving))
        } else {
            IndexEvidence::Unknown
        };
        (evidence, counts)
    }
}

#[cfg(test)]
mod tests;
