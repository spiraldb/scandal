//! Host-provided membership filters with absolute table row coordinates.
use arrow_array::RecordBatch;
use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::common::{DataFusionError, Result as DFResult};
use futures::future::BoxFuture;
use parquet::bloom_filter::Sbbf;
use rustc_hash::FxHashMap;
use scandal::ScanQuery;
use scandal::compile::MembershipClause;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::IndexProbeCounters;
use scandal::plan::{
    AggRequest, AggregateFnRef, BoundExpression, EvidenceCost, EvidenceSource, FieldId,
    IndexEvidence, IoCx, PartitionIndex, PartitionSource, Plan, RowSequence, RowSet, ZoneBounds,
    ZoneSelection, ZoneStatRequest,
};
use std::convert::Infallible;
use std::ops::Range;
use std::sync::Arc;
use vortex::mask::Mask;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

mod values;

use values::{all_vortex_scalars_absent, populate_sbbf_from_arrow};

/// Per-zone Split-Block Bloom Filter (`Sbbf`) secondary index for Vortex files, enabling
/// [`super::RuntimeBloomFilterPushdown`] to prune
/// dead Vortex zones on non-monotonic equality / `IN`-list / hash-join predicates where min-max
/// zone maps span the entire key domain.
#[derive(Debug)]
pub struct VortexZoneBloomIndex {
    zone_rows: u64,
    ranges: Vec<RangeBloomFilters>,
    fields: FxHashMap<FieldId, FieldRef>,
    simulated_io_cost: bool,
}

/// The filters of one range of the table's rows, its zones counted from the range's start.
#[derive(Debug)]
struct RangeBloomFilters {
    rows: Range<u64>,
    columns: FxHashMap<FieldId, Vec<Option<Arc<Sbbf>>>>,
    bytes_per_zone: FxHashMap<FieldId, u64>,
}

fn compatible_key_type(left: &DataType, right: &DataType) -> bool {
    left == right
        || (left.is_string() && right.is_string())
        || (left.is_binary() && right.is_binary())
}

impl VortexZoneBloomIndex {
    pub(crate) fn compatible_with(&self, schema: &Schema) -> bool {
        self.fields.iter().all(|(col, expected)| {
            schema.fields().get(col.0).is_some_and(|actual| {
                actual.name() == expected.name()
                    && compatible_key_type(actual.data_type(), expected.data_type())
            })
        })
    }

    pub(super) fn has_column(&self, col: FieldId) -> bool {
        self.ranges.iter().any(|r| r.columns.contains_key(&col))
    }

    /// Builds a [`VortexZoneBloomIndex`] across `file_batches`, consecutive ranges of the table's
    /// rows in row order (each file of a directory, say, or each data file of an Iceberg table),
    /// for `indexed_cols` at `zone_rows` granularity (`8_192` rows in standard Vortex
    /// `ZonedLayout`), zones counted from each range's start, and target false-positive
    /// probability `fpp` (e.g. `0.01`).
    ///
    /// The index is keyed by the table's rows alone: a part of the table plan uses the filters of
    /// every range it overlaps, however the table's files split its rows.
    pub fn try_from_file_batches(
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
            fields.insert(FieldId(column), Arc::clone(field));
        }
        let z_rows = zone_rows.max(1);
        let z_rows_usize = usize::try_from(z_rows).unwrap_or(8_192);
        let clamped_fpp = fpp.clamp(0.000_1, 0.25);
        let mut ranges = Vec::with_capacity(file_batches.len());
        let mut start = 0_u64;

        for batches in file_batches {
            for batch in batches {
                if batch.schema().fields() != schema.fields() {
                    return Err(DataFusionError::Plan(
                        "Bloom input fields must match the table schema in order".into(),
                    ));
                }
            }
            let total_rows: u64 = batches
                .iter()
                .map(|b| u64::try_from(b.num_rows()).unwrap_or(0))
                .sum();
            let num_zones = usize::try_from(total_rows.div_ceil(z_rows)).unwrap_or(0);
            let mut columns: FxHashMap<FieldId, Vec<Option<Arc<Sbbf>>>> = FxHashMap::default();
            let mut bytes_per_zone: FxHashMap<FieldId, u64> = FxHashMap::default();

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
                            columns.insert(FieldId(col_idx), zone_filters);
                            bytes_per_zone.insert(FieldId(col_idx), max_filter_bytes);
                        }
                    }
                }
            }

            ranges.push(RangeBloomFilters {
                rows: start..start + total_rows,
                columns,
                bytes_per_zone,
            });
            start += total_rows;
        }

        Ok(Self {
            zone_rows: z_rows,
            fields,
            ranges,
            simulated_io_cost: true,
        })
    }

    /// Reports simulated bitset I/O as [`EvidenceCost::IoIndex`] by default, or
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

    /// The zones overlapping the table's rows `rows`, in row order, each clipped to `rows`.
    fn zones_over(&self, rows: Range<u64>) -> impl Iterator<Item = ZoneSegment<'_>> {
        let z_rows = self.zone_rows;
        self.overlapping(rows.clone()).flat_map(move |range| {
            let start = rows.start.max(range.rows.start);
            let end = rows.end.min(range.rows.end);
            let first = (start - range.rows.start) / z_rows;
            let last = (end - 1 - range.rows.start) / z_rows;
            (first..=last).map(move |zone| {
                let zone_start = range.rows.start + zone * z_rows;
                ZoneSegment {
                    range,
                    zone: usize::try_from(zone).unwrap_or(usize::MAX),
                    rows: zone_start.max(start)..(zone_start + z_rows).min(end),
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
    fn falsified_by(&self, clauses: &[(FieldId, MembershipClause)]) -> bool {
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
    index: Arc<VortexZoneBloomIndex>,
    table: DType,
    counters: Arc<IndexProbeCounters>,
}

impl BoundSidecar {
    pub(crate) fn new(
        index: Arc<VortexZoneBloomIndex>,
        table: DType,
        counters: Arc<IndexProbeCounters>,
    ) -> Self {
        Self {
            index,
            table,
            counters,
        }
    }

    fn clauses(&self, predicate: &BoundExpression) -> Vec<(FieldId, MembershipClause)> {
        MembershipClause::extract_all(predicate)
            .into_iter()
            .filter_map(|clause| {
                let id = clause.resolve_column(&self.table)?;
                self.index.fields.contains_key(&id).then_some((id, clause))
            })
            .collect()
    }

    pub(crate) fn attach(self: &Arc<Self>, plan: Arc<Plan>, rows: &Range<u64>) -> Arc<Plan> {
        // A part that planned fewer rows has lost the table coordinates needed here.
        if plan.row_domain().exact_count() != Some(rows.end - rows.start)
            || !self.index.has_filters_over(rows.clone())
        {
            return plan;
        }
        self.wrap(&plan, rows.start)
    }

    /// `plan`, placed at the table's row `first_row`, its pieces wrapped.
    fn wrap(self: &Arc<Self>, plan: &Arc<Plan>, first_row: u64) -> Arc<Plan> {
        let Ok(wrapped) = plan
            .map_pieces(|piece, at| Ok::<_, Infallible>(self.wrap_piece(piece, first_row + at)));
        wrapped
    }

    fn wrap_piece(self: &Arc<Self>, piece: Arc<Plan>, first_row: u64) -> Arc<Plan> {
        match piece.as_ref() {
            Plan::RowSequence(RowSequence::OnDemand(seq)) => {
                Plan::from_partition_source(Arc::new(VortexBloomSequence {
                    inner: Arc::clone(seq),
                    first_row,
                    bloom: Arc::clone(self),
                }))
            }
            Plan::Deleted { data, deletes } => Arc::new(Plan::Deleted {
                data: self.wrap(data, first_row),
                deletes: Arc::clone(deletes),
            }),
            Plan::Indexed { data, evidence } => Arc::new(Plan::Indexed {
                data: Arc::clone(data),
                evidence: Arc::new(self.evidence(
                    Some(Arc::clone(evidence)),
                    evidence.zone_bounds(),
                    first_row..first_row + data.row_count(),
                )),
            }),
            Plan::Struct { row_count, .. } => {
                let bounds = ZoneBounds::Fixed {
                    zone_len: self.index.zone_rows,
                    row_count: *row_count,
                };
                let rows = first_row..first_row + row_count;
                Arc::new(Plan::Indexed {
                    evidence: Arc::new(self.evidence(None, bounds, rows)),
                    data: piece,
                })
            }
            _ => piece,
        }
    }

    fn evidence(
        self: &Arc<Self>,
        inner: Option<Arc<dyn EvidenceSource>>,
        fallback_bounds: ZoneBounds,
        rows: Range<u64>,
    ) -> VortexBloomEvidenceSource {
        VortexBloomEvidenceSource {
            inner,
            fallback_bounds,
            sidecar: Arc::clone(self),
            rows,
        }
    }
}

#[derive(Debug)]
struct VortexBloomSequence {
    inner: Arc<dyn PartitionSource>,
    /// The table row the sequence's first row sits at.
    first_row: u64,
    bloom: Arc<BoundSidecar>,
}

impl PartitionSource for VortexBloomSequence {
    fn partition_summaries(
        &self,
        request: &AggRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.inner.partition_summaries(request, ordinals)
    }

    fn may_open_files(&self) -> bool {
        self.inner.may_open_files()
    }

    fn region_count(&self) -> usize {
        self.inner.region_count()
    }

    fn positions(&self) -> Option<&dyn PartitionIndex> {
        self.inner.positions()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let child = self.inner.materialize(idx, query)?;
        let Some(positions) = self.positions() else {
            return Ok(child);
        };
        let rows = positions.child_row_range(idx);
        if child.row_domain().exact_count() != Some(rows.end - rows.start) {
            return Ok(child);
        }
        Ok(self.bloom.wrap(&child, self.first_row + rows.start))
    }
}

#[derive(Debug)]
struct VortexBloomEvidenceSource {
    inner: Option<Arc<dyn EvidenceSource>>,
    fallback_bounds: ZoneBounds,
    sidecar: Arc<BoundSidecar>,
    /// The table rows the evidence's data covers.
    rows: Range<u64>,
}

impl EvidenceSource for VortexBloomEvidenceSource {
    fn zone_bounds(&self) -> ZoneBounds {
        match &self.inner {
            Some(src) => src.zone_bounds(),
            None => self.fallback_bounds.clone(),
        }
    }

    fn visit_bounds(&self, req: &AggRequest, zones: &[usize]) -> Option<Vec<Option<Scalar>>> {
        self.inner.as_ref()?.visit_bounds(req, zones)
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        match &self.inner {
            Some(source) => source.resident_zone_facts(input),
            None => Ok(None),
        }
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        match &self.inner {
            Some(src) => src.bind_zone_stat(input, agg, stat_dtype, io),
            None => Box::pin(async { Ok(None) }),
        }
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        match &self.inner {
            Some(source) => source.bind_zone_stats(requests, io),
            None => Box::pin(async move { Ok(vec![None; requests.len()]) }),
        }
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        self.inner
            .as_ref()
            .and_then(|src| src.try_cached_proof(proof, bounds))
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut vortex_array::ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        self.inner
            .as_ref()
            .and_then(|src| src.eval_proof_cached(proof, bounds, io, ctx))
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        match &self.inner {
            Some(src) => src.eval_aggregate(req, live_zones, io),
            None => {
                let n = live_zones.selected_count();
                Box::pin(async move { Ok(vec![None; n]) })
            }
        }
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        zones: &'a ZoneSelection,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        match &self.inner {
            Some(source) => source.eval_aggregates(requests, zones, io),
            None => {
                Box::pin(
                    async move { Ok(vec![vec![None; zones.selected_count()]; requests.len()]) },
                )
            }
        }
    }

    fn zone_stat_cost(&self) -> EvidenceCost {
        self.inner
            .as_ref()
            .map_or(EvidenceCost::InMemory, |s| s.zone_stat_cost())
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        let clauses = self.sidecar.clauses(predicate);
        let mut filter_bytes = None::<u64>;
        for zone in self.sidecar.index.zones_over(self.rows.clone()) {
            for (column, _) in &clauses {
                if let Some(&bytes) = zone.range.bytes_per_zone.get(column) {
                    filter_bytes = Some(filter_bytes.unwrap_or(0).saturating_add(bytes));
                }
            }
        }
        let filter_bytes = filter_bytes?;
        Some(if self.sidecar.index.simulated_io_cost {
            EvidenceCost::IoIndex {
                estimated_bytes: usize::try_from(filter_bytes).unwrap_or(usize::MAX),
            }
        } else {
            EvidenceCost::InMemory
        })
    }

    fn eval_index(
        &self,
        conjunct: &BoundExpression,
        _row_range: Range<u64>,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
        let clauses = self.sidecar.clauses(conjunct);
        if clauses.is_empty() || self.rows.is_empty() {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }
        self.sidecar.counters.record_probe();

        // The data's rows that no zone's filters rule out, in the data's own rows; rows no range
        // covers survive.
        let start = self.rows.start;
        let mut surviving = Vec::new();
        let mut next = start;
        let mut pruned_zones = 0_u64;
        for zone in self.sidecar.index.zones_over(self.rows.clone()) {
            if zone.falsified_by(&clauses) {
                surviving.push(next - start..zone.rows.start - start);
                next = zone.rows.end;
                pruned_zones += 1;
            }
        }
        surviving.push(next - start..self.rows.end - start);

        let evidence = if pruned_zones > 0 {
            self.sidecar.counters.record_pruned(pruned_zones);
            surviving.retain(|rows| !rows.is_empty());
            IndexEvidence::Candidates(RowSet::from_ranges(surviving))
        } else {
            IndexEvidence::Unknown
        };
        Box::pin(async move { Ok(evidence) })
    }
}

#[cfg(test)]
mod tests;
