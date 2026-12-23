//! One decoded physical zone table per object and segment. Windows borrow
//! statistics from the shared table without caching their own copies.

use std::sync::Arc;

use crate::format::VortexZoneTable;
use crate::registry::DecodedTable;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_layout::layouts::flat::Flat;

use futures::future::BoxFuture;
use scandal::compile::ZoneStats;
use scandal::compile::evidence::{ZoneFacts, ZoneTable};
use scandal::io::{ByteRead, FormatBatch, ReadTarget};
use scandal::plan::{
    EvidenceCost, IoContext, MetadataRequest, ZoneBounds, ZoneSource, ZoneStatRequest,
};
use std::ops::Range;
use vortex_array::ArrayRef;
use vortex_array::{ExecutionCtx, dtype::DType};
use vortex_session::VortexSession;

use super::{VortexZoneSource, ZoneWindow};

use crate::stats::extract::align_stat_dtype;
use crate::stats::{await_zone_read_batch, decode_flat_stats_handle, stage_zone_read_batch};

impl ZoneTable for DecodedTable {
    fn zones(&self) -> usize {
        self.raw.len()
    }

    fn stats(&self, ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        self.stats(ctx)
    }

    fn proof_column(
        &self,
        agg: &AggregateFnRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        self.columns.proof_column(agg, ctx)
    }
}

/// A resident proof uses only the physical ordinals of this split. Keep
/// scalar materialization lazy even when many workers open the same table.
pub(super) struct WindowTable {
    pub(super) table: Arc<DecodedTable>,
    pub(super) window: super::ZoneWindow,
    pub(super) session: VortexSession,
}

impl ZoneTable for WindowTable {
    fn zones(&self) -> usize {
        self.window.ordinals.len()
    }

    fn stats(&self, _: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
        let mut ctx = self.session.create_execution_ctx();
        if self.window.rows == (0..self.window.full_rows) {
            return self.table.stats(&mut ctx);
        }
        if let Some(stats) = self.table.stats.get() {
            return Ok(self.window.projected_stats(stats).into());
        }
        // Independent workers must not each unpack the entire physical table
        // for a scalar fallback on their own split.
        (0..self.zones())
            .map(|zone| {
                let Some((idx, rows, physical)) = self.window.coverage(zone) else {
                    return Ok(None);
                };
                let stats = self.table.columns.stat_at(idx, &mut ctx)?;
                Ok(Some(stats.project_to_subrange(rows, physical)))
            })
            .collect()
    }

    fn proof_column(
        &self,
        agg: &AggregateFnRef,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        self.window
            .proof_column(&self.table, agg, &mut self.session.create_execution_ctx())
    }
}

pub(super) enum TableInput {
    Absent,
    Decoded(Arc<DecodedTable>),
    Encoded(BufferHandle),
}

pub(super) enum StagedTable<'s> {
    Resident(TableInput),
    Read(FormatBatch<'s>),
}

impl StagedTable<'_> {
    pub(super) async fn resolve(self) -> VortexResult<TableInput> {
        match self {
            Self::Resident(input) => Ok(input),
            Self::Read(batch) => Ok(TableInput::Encoded(await_zone_read_batch(batch).await?)),
        }
    }
}

impl VortexZoneSource {
    fn target(&self) -> Option<ReadTarget> {
        let spec = self
            .segment_map
            .get(usize::try_from(self.segment_id).ok()?)?;
        Some(ReadTarget::new(
            self.object_id,
            ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
        ))
    }

    pub(super) fn cost(&self) -> Option<EvidenceCost> {
        if self
            .shared_state
            .decoded_zone_stats()
            .contains_for_object(self.object_id, self.segment_id)
            || self
                .shared_state
                .get_preloaded_for_object(self.object_id, self.segment_id)
                .is_some()
        {
            return Some(EvidenceCost::InMemory);
        }
        let spec = self
            .segment_map
            .get(usize::try_from(self.segment_id).ok()?)?;
        Some(EvidenceCost::RequiresIo {
            estimated_bytes: usize::try_from(spec.length).unwrap_or(usize::MAX),
        })
    }

    fn decoded(&self) -> Option<Arc<DecodedTable>> {
        let table = self
            .shared_state
            .decoded_zone_stats()
            .table(self.object_id, self.segment_id)?;
        table
            .columns
            .matches(
                &self.col_dtype,
                self.window.zone_len,
                self.window.full_rows,
                &self.aggregate_fns,
            )
            .then_some(table)
    }

    fn decode(&self, handle: BufferHandle) -> VortexResult<Option<Arc<DecodedTable>>> {
        let Some(flat) = self.stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        let raw = decode_flat_stats_handle(&self.stats_layout, flat, handle, &self.session)?;
        let Some(table) = DecodedTable::new(
            raw,
            &self.col_dtype,
            self.window.zone_len,
            self.window.full_rows,
            Arc::clone(&self.aggregate_fns),
            &mut self.session.create_execution_ctx(),
        )?
        else {
            return Ok(None);
        };
        let inserted =
            self.shared_state
                .decoded_zone_stats()
                .insert(self.object_id, self.segment_id, table);
        Ok(inserted
            .columns
            .matches(
                &self.col_dtype,
                self.window.zone_len,
                self.window.full_rows,
                &self.aggregate_fns,
            )
            .then_some(inserted))
    }

    pub(super) fn resident_table(&self) -> Option<TableInput> {
        if let Some(table) = self.decoded() {
            return Some(TableInput::Decoded(table));
        }
        self.shared_state
            .get_preloaded_for_object(self.object_id, self.segment_id)
            .map(TableInput::Encoded)
    }

    pub(super) fn prepare_table<'s>(
        &self,
        input: Option<TableInput>,
        io: &mut IoContext<'s>,
    ) -> StagedTable<'s> {
        if let Some(input) = input {
            return StagedTable::Resident(input);
        }
        let Some(target) = self.target() else {
            return StagedTable::Resident(TableInput::Absent);
        };
        StagedTable::Read(stage_zone_read_batch(io, target, true))
    }

    pub(super) fn decode_table(
        &self,
        input: TableInput,
    ) -> VortexResult<Option<Arc<DecodedTable>>> {
        match input {
            TableInput::Absent => Ok(None),
            TableInput::Decoded(table) => Ok(Some(table)),
            // A sibling window may have completed the same acquisition.
            TableInput::Encoded(handle) => match self.decoded() {
                Some(table) => Ok(Some(table)),
                None => self.decode(handle),
            },
        }
    }

    pub(super) fn facts(
        &self,
        table: &DecodedTable,
        input: BoundExpression,
    ) -> VortexResult<ZoneFacts> {
        let stats = table.stats(&mut self.session.create_execution_ctx())?;
        if self.window.local == self.window.physical
            && self.window.rows == (0..self.window.full_rows)
        {
            ZoneFacts::shared_column(self.window.local.clone(), input, stats)
        } else {
            ZoneFacts::column(
                self.window.local.clone(),
                input,
                self.window.projected_stats(&stats),
            )
        }
    }

    /// Bind the same physical partition for ranking and for dynamic
    /// proofs over the parent struct, staying purely columnar without
    /// per-zone scalar extraction.
    pub(crate) async fn prepare_ranking(
        &self,
        field: BoundExpression,
        upper: bool,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<VortexRankedZoneSource>> {
        let input = self
            .prepare_table(self.resident_table(), io)
            .resolve()
            .await?;
        let source = self.clone();
        io.compute(move |_| {
            let Some(table) = source.decode_table(input)? else {
                return Ok(None);
            };
            // Pre-warm only the single requested directional bound column.
            let mut ctx = source.session.create_execution_ctx();
            let _ = table.columns.ranking_bound_column(upper, &mut ctx)?;
            Ok(Some(VortexRankedZoneSource {
                input: field,
                window: source.window,
                table,
                session: source.session,
            }))
        })
        .await
    }
}

/// Resident columnar [`ZoneSource`] bound to a single struct field for Top-K ranking and dynamic
/// cutoff pruning, avoiding eager per-zone scalar `ZoneStats` extraction.
#[derive(Clone, Debug)]
pub(crate) struct VortexRankedZoneSource {
    input: BoundExpression,
    window: ZoneWindow,
    table: Arc<DecodedTable>,
    session: VortexSession,
}

impl VortexRankedZoneSource {
    pub(crate) fn has_distinct_ranking_bounds(
        &self,
        windows: &[Range<u64>],
        upper: bool,
    ) -> VortexResult<bool> {
        let Some(zones) =
            self.window
                .local
                .ranking_zones(windows, self.window.ordinals.start, upper)
        else {
            return Ok(false);
        };
        let mut ctx = self.session.create_execution_ctx();
        let table = &self.table.columns;
        if let Some(column) = table.ranking_bound_column(upper, &mut ctx)? {
            return zones.should_split_column(column, &mut ctx);
        }
        // Mixed stored and bounded statistics require per-zone extraction.
        zones.should_split_scalars(|z| {
            let stats = table.stat_at(z, &mut ctx)?;
            Ok(if upper { stats.max } else { stats.min })
        })
    }
}

impl ZoneSource for VortexRankedZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.window.local.clone()
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }

    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        Some(Arc::new(self.clone()))
    }

    fn window(&self, rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        let base = self.window.rows.start;
        let local_len = self.window.rows.end.saturating_sub(base);
        if rows.is_empty() || rows.end > local_len {
            return None;
        }
        let window = ZoneWindow::new(
            self.window.zone_len,
            self.window.full_rows,
            base + rows.start..base + rows.end,
        )?;
        Some(Arc::new(Self {
            window,
            ..self.clone()
        }))
    }

    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        if req.input()? != &self.input {
            return None;
        }
        let mut ctx = self.session.create_execution_ctx();
        if let MetadataRequest::Bound(bound) = req
            && let Ok(Some(col)) = self
                .table
                .columns
                .ranking_bound_column(bound.upper, &mut ctx)
        {
            let mut out = Vec::with_capacity(zones.len());
            for &z in zones {
                let Some(phys) = self.window.ordinals.start.checked_add(z) else {
                    out.push(None);
                    continue;
                };
                if phys >= col.len() {
                    out.push(None);
                    continue;
                }
                let sc = col.execute_scalar(phys, &mut ctx).ok()?;
                out.push((!sc.is_null()).then_some(sc));
            }
            return Some(out);
        }
        let stats = self.table.stats(&mut ctx).ok()?;
        req.zone_ranking_hints(&self.window.local, zones, |z| {
            self.window.project(&stats, z)
        })
    }

    fn resident_zone_table(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
        if input != &self.input {
            return Ok(None);
        }
        Ok(Some(Arc::new(WindowTable {
            table: Arc::clone(&self.table),
            window: self.window.clone(),
            session: self.session.clone(),
        })))
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        if input != &self.input {
            return Ok(None);
        }
        let stats = self.table.stats(&mut self.session.create_execution_ctx())?;
        let facts = if self.window.local == self.window.physical
            && self.window.rows == (0..self.window.full_rows)
        {
            ZoneFacts::shared_column(self.window.local.clone(), input.clone(), stats)?
        } else {
            ZoneFacts::column(
                self.window.local.clone(),
                input.clone(),
                self.window.projected_stats(&stats),
            )?
        };
        Ok(Some(Arc::new(facts)))
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        if self.window.aligned()
            && requests.iter().all(|req| {
                req.input != &self.input
                    || self
                        .table
                        .columns
                        .cached_proof(req.agg)
                        .is_some_and(|col| col.dtype() == &req.stat_dtype.as_nullable())
            })
        {
            let window = &self.window.ordinals;
            let answer = requests
                .iter()
                .map(|req| {
                    if req.input != &self.input {
                        return Ok(None);
                    }
                    self.table
                        .columns
                        .cached_proof(req.agg)
                        .map(|col| col.slice(window.clone()))
                        .transpose()
                })
                .collect();
            return Box::pin(std::future::ready(answer));
        }
        let slots: Vec<_> = requests
            .iter()
            .map(|req| {
                (req.input == &self.input).then(|| (req.agg.clone(), req.stat_dtype.clone()))
            })
            .collect();
        let this = self.clone();
        Box::pin(async move {
            io.compute(move |_| {
                let mut ctx = this.session.create_execution_ctx();
                let mut projected = None;
                slots
                    .iter()
                    .map(|slot| {
                        let Some((agg, stat_dtype)) = slot else {
                            return Ok(None);
                        };
                        if let Some(arr) = this.window.proof_column(&this.table, agg, &mut ctx)? {
                            return align_stat_dtype(arr, stat_dtype).map(Some);
                        }
                        let projected = match &mut projected {
                            Some(zones) => zones,
                            slot @ None => {
                                let stats = this.table.stats(&mut ctx)?;
                                slot.insert(this.window.projected_stats(&stats))
                            }
                        };
                        ZoneStats::bind_stat_array(
                            projected,
                            &this.window.local,
                            this.input.dtype(),
                            agg,
                            stat_dtype,
                        )
                    })
                    .collect()
            })
            .await
        })
    }
}

impl DecodedTable {
    pub(crate) fn new(
        raw: StructArray,
        dtype: &DType,
        zone_len: u64,
        rows: u64,
        aggregates: Arc<[AggregateFnRef]>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        if zone_len == 0 || raw.len() as u64 != rows.div_ceil(zone_len) || !raw.all_valid(ctx)? {
            return Ok(None);
        }
        let columns = VortexZoneTable::new(&raw, zone_len, rows, dtype.clone(), aggregates);
        Ok(Some(Self {
            raw,
            columns,
            stats: Default::default(),
        }))
    }
}
