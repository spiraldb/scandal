//! Vortex zone tables. One source covers one physical column and one row window.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use crate::registry::DecodedTable;
use futures::future::BoxFuture;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_err};
use vortex_file::SegmentSpec;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;

use vortex_session::VortexSession;

use scandal::compile::ZoneStats;
use scandal::compile::evidence::{ZoneFacts, ZoneTable};
use scandal::io::ObjectId;
use scandal::plan::{
    AggRequest, EvidenceCost, IoContext, MetadataRequest, ResidentAggregates, ZoneBounds,
    ZoneSelection, ZoneSource, ZoneStatRequest,
};

use crate::registry::{VortexLowerCx, VortexSharedState};

use super::extract::{align_stat_dtype, exact_column};

mod aggregate;
mod file;
mod sums;
mod table;
#[cfg(test)]
mod tests;

pub use file::VortexFileZoneSource;
use table::TableInput;

/// The table remains in physical ordinals. A partial first zone shifts
/// every local cut. The last physical zone can itself be short.
#[derive(Clone, Debug)]
struct ZoneWindow {
    zone_len: u64,
    full_rows: u64,
    rows: Range<u64>,
    physical: ZoneBounds,
    local: ZoneBounds,
    ordinals: Range<usize>,
}

impl ZoneWindow {
    fn new(zone_len: u64, full_rows: u64, rows: Range<u64>) -> Option<Self> {
        let physical = ZoneBounds::Fixed {
            rows_per_zone: zone_len,
            row_count: full_rows,
        };
        if rows.is_empty() || rows.end > full_rows || !physical.covers(full_rows) {
            return None;
        }
        let local = if rows.start.is_multiple_of(zone_len) {
            ZoneBounds::Fixed {
                rows_per_zone: zone_len,
                row_count: rows.end - rows.start,
            }
        } else {
            physical.window(&rows)
        };
        let ordinals = physical.overlapping(rows.clone());
        Some(Self {
            zone_len,
            full_rows,
            rows,
            physical,
            local,
            ordinals,
        })
    }

    fn aligned(&self) -> bool {
        self.rows.start.is_multiple_of(self.zone_len)
            && (self.rows.end == self.full_rows || self.rows.end.is_multiple_of(self.zone_len))
    }

    fn proof_column(
        &self,
        table: &DecodedTable,
        agg: &AggregateFnRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        // Directional extrema still bound a subrange. Counts do not.
        if !self.aligned() && !matches!(Stat::from_aggregate_fn(agg), Some(Stat::Min | Stat::Max)) {
            return Ok(None);
        }
        table
            .columns
            .proof_column(agg, ctx)?
            .map(|column| column.slice(self.ordinals.clone()))
            .transpose()
    }

    fn coverage(&self, zone: usize) -> Option<(usize, u64, u64)> {
        let child = self.local.zone_row_range(zone)?;
        let idx = self.ordinals.start.checked_add(zone)?;
        let parent = self.physical.zone_row_range(idx)?;
        Some((idx, child.end - child.start, parent.end - parent.start))
    }

    /// Only whole zones authorize reading stored aggregate states.
    fn whole_index(&self, zone: usize) -> Option<usize> {
        let (idx, rows, physical) = self.coverage(zone)?;
        (rows == physical).then_some(idx)
    }

    fn project(&self, stats: &[Option<ZoneStats>], zone: usize) -> Option<ZoneStats> {
        let (idx, rows, physical) = self.coverage(zone)?;
        Some(
            stats
                .get(idx)?
                .as_ref()?
                .project_to_subrange(rows, physical),
        )
    }

    fn projected_stats(&self, stats: &[Option<ZoneStats>]) -> Vec<Option<ZoneStats>> {
        (0..self.local.len())
            .map(|z| self.project(stats, z))
            .collect()
    }
}

/// Column-level [`ZoneSource`] backed by a Vortex `ZonedLayout` stats table.
#[derive(Clone)]
pub struct VortexZoneSource {
    window: ZoneWindow,
    col_dtype: DType,
    aggregate_fns: Arc<[AggregateFnRef]>,
    stats_layout: LayoutRef,
    segment_id: u32,
    segment_map: Arc<[SegmentSpec]>,
    object_id: ObjectId,
    shared_state: Arc<VortexSharedState>,
    session: VortexSession,
}

impl fmt::Debug for VortexZoneSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexZoneSource")
            .field("zone_len", &self.window.zone_len)
            .field("rows", &self.window.rows)
            .field("segment_id", &self.segment_id)
            .finish_non_exhaustive()
    }
}

impl VortexZoneSource {
    /// A field probe and a lowered data child must expose the same partition.
    pub(crate) fn for_layout(layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Option<Self>> {
        let Some(zoned) = layout.as_opt::<Zoned>() else {
            return Ok(None);
        };
        let Some(spec) = zoned.zone_maps().first() else {
            return Ok(None);
        };
        let rows = layout.row_count();
        let window = cx.row_window().unwrap_or(0..rows);
        let Some(window) =
            ZoneWindow::new(u64::try_from(spec.zone_len()).unwrap_or(0), rows, window)
        else {
            return Ok(None);
        };
        let Some(stats_layout) = cx.shared_state().get_or_try_slot(layout, 1)? else {
            return Ok(None);
        };
        let Some(flat) = stats_layout.as_opt::<Flat>() else {
            return Ok(None);
        };
        if usize::try_from(stats_layout.row_count()).ok() != Some(window.physical.len()) {
            return Ok(None);
        }
        let id = flat.segment_id();
        Ok(Some(Self {
            window,
            col_dtype: layout.dtype().clone(),
            aggregate_fns: Arc::clone(spec.aggregate_fns()),
            stats_layout,
            segment_id: *id,
            segment_map: Arc::clone(cx.segment_map()),
            object_id: cx.object_id(),
            shared_state: Arc::clone(cx.shared_state()),
            session: cx.session().clone(),
        }))
    }

    pub(super) fn row_count(&self) -> u64 {
        self.window.rows.end - self.window.rows.start
    }

    // A zone table describes the column itself, even when the column is a
    // struct and a child's aggregate has exactly the same state type.
    fn describes(&self, input: &BoundExpression) -> bool {
        input.is_root() && input.dtype() == &self.col_dtype
    }
}

impl VortexZoneSource {
    fn bind_stat(
        &self,
        table: &DecodedTable,
        projected: &mut Option<Vec<Option<ZoneStats>>>,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let aligned = self.window.aligned();
        if let Some(arr) = self.window.proof_column(table, agg, ctx)? {
            return align_stat_dtype(arr, stat_dtype).map(Some);
        }
        // Dynamic proofs use the same weakened counts as resident proofs.
        let projected = match projected {
            Some(zones) => zones,
            None => {
                let stats = table.stats(ctx)?;
                projected.insert(self.window.projected_stats(&stats))
            }
        };
        if let Some(arr) = ZoneStats::bind_stat_array(
            projected,
            &self.window.local,
            &self.col_dtype,
            agg,
            stat_dtype,
        )? {
            return Ok(Some(arr));
        }
        // An arbitrary custom statistic has no subrange projection.
        if aligned && let Some(col) = exact_column(&table.raw, &self.aggregate_fns, agg) {
            return align_stat_dtype(col.slice(self.window.ordinals.clone())?, stat_dtype)
                .map(Some);
        }
        Ok(None)
    }
}

impl ZoneSource for VortexZoneSource {
    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        if !self.describes(req.input()?) {
            return None;
        }
        let table = self
            .shared_state
            .decoded_zone_stats()
            .try_table(self.object_id, self.segment_id)?;
        if !table.columns.matches(
            &self.col_dtype,
            self.window.zone_len,
            self.window.full_rows,
            &self.aggregate_fns,
        ) {
            return None;
        }
        let stats = table.stats.get()?;
        if stats.len() != self.window.physical.len() {
            return None;
        }
        req.zone_ranking_hints(&self.window.local, zones, |z| self.window.project(stats, z))
    }

    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        Some(self.zone_bounds())
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.window.local.clone()
    }

    fn window(&self, rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        if rows.is_empty() || rows.end > self.row_count() {
            return None;
        }
        let base = self.window.rows.start;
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

    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        self.cost()
    }

    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        self.decoded()?;
        Some(Arc::new(self.clone()))
    }

    fn resident_zone_table(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
        if !self.describes(input) {
            return Ok(None);
        }
        let Some(resident) = self.resident_table() else {
            return Ok(None);
        };
        Ok(self.decode_table(resident)?.map(|table| {
            Arc::new(table::WindowTable {
                table,
                window: self.window.clone(),
                session: self.session.clone(),
            }) as Arc<dyn ZoneTable>
        }))
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        if !self.describes(input) {
            return Ok(None);
        }
        let Some(table) = self.resident_table() else {
            return Ok(None);
        };
        self.decode_table(table)?
            .map(|table| self.facts(&table, input.clone()).map(Arc::new))
            .transpose()
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        Box::pin(async move {
            let request = ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            };
            Ok(self.bind_zone_stats(&[request], io).await?.pop().flatten())
        })
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let resident = self.resident_table();
        // Only slice proofs already prepared on compute. Ragged counts,
        // type conversion and first use still need the physical table.
        if let Some(TableInput::Decoded(table)) = &resident
            && self.window.aligned()
            && requests.iter().all(|req| {
                !self.describes(req.input)
                    || table
                        .columns
                        .cached_proof(req.agg)
                        .is_some_and(|col| col.dtype() == &req.stat_dtype.as_nullable())
            })
        {
            let window = &self.window.ordinals;
            let answer = requests
                .iter()
                .map(|req| {
                    if !self.describes(req.input) {
                        return Ok(None);
                    }
                    table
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
                self.describes(req.input)
                    .then(|| (req.agg.clone(), req.stat_dtype.clone()))
            })
            .collect();
        if slots.iter().all(Option::is_none) {
            return Box::pin(async move { Ok(vec![None; slots.len()]) });
        }
        let staged = self.prepare_table(resident, io);
        let source = self.clone();
        Box::pin(async move {
            let input = staged.resolve().await?;
            io.compute(move |_| {
                let Some(table) = source.decode_table(input)? else {
                    return Ok(vec![None; slots.len()]);
                };
                let mut projected = None;
                let mut ctx = source.session.create_execution_ctx();
                slots
                    .into_iter()
                    .map(|slot| match slot {
                        Some((agg, dtype)) => {
                            source.bind_stat(&table, &mut projected, &agg, &dtype, &mut ctx)
                        }
                        None => Ok(None),
                    })
                    .collect()
            })
            .await
        })
    }

    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        let input = self.aggregate_input(requests, live)?;
        let requests = requests.to_vec();
        let live = live.clone();
        Some(Box::new(move |_| {
            self.aggregate_columns(input, &requests, &live)
        }))
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        live: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let staged = self.prepare_table(self.aggregate_input(requests, live), io);
        let source = self.clone();
        let requests = requests.to_vec();
        let live = live.clone();
        Box::pin(async move {
            let input = staged.resolve().await?;
            io.compute(move |_| source.aggregate_columns(input, &requests, &live))
                .await
        })
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let batch = self.eval_aggregates(std::slice::from_ref(req), live, io);
        Box::pin(async move {
            batch
                .await?
                .pop()
                .ok_or_else(|| vortex_err!("missing zone aggregate column"))
        })
    }
}
