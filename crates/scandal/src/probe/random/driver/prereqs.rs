//! Wave prerequisite resolution (`DeleteSource::preloaded` / `fetch_deleted` and `ZoneSource`
//! `(min, max)` zone-bound extraction) for [`RandomProbe`].

use std::sync::Arc;

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use crate::plan::{
    AggRequest, FieldId, FieldMaskOps, IoCx, NodeTask, PreloadedDeletes, RowSet, ZoneBounds,
    ZoneSelection, ZoneSource,
};

use super::decode::unwrap_top_struct;
use super::key_match::{shift_row_set_left, shift_row_set_right, surviving_arg_from};
use super::{ChunkRequest, RandomProbe, RandomProbePhase, ResolvedWave};

#[derive(Debug)]
struct PerColumnStructZoneSource {
    bounds: ZoneBounds,
    cols: FxHashMap<FieldId, (DType, Arc<dyn ZoneSource>)>,
}

impl ZoneSource for PerColumnStructZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        mask: &'a ZoneSelection,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let Some(col_id) = req.top_field_id() else {
            return Box::pin(async move { Ok(vec![None; mask.selected_count()]) });
        };
        let Some((col_dtype, ev)) = self.cols.get(&col_id) else {
            return Box::pin(async move { Ok(vec![None; mask.selected_count()]) });
        };
        let root_req = AggRequest::root(col_dtype.clone(), req.func.clone());
        Box::pin(async move { ev.eval_aggregate(&root_req, mask, io).await })
    }
}

impl RandomProbe {
    pub(super) fn prepare_wave_prereqs(
        &mut self,
        wave: ResolvedWave,
    ) -> VortexResult<RandomProbePhase> {
        match &wave {
            ResolvedWave::Rows {
                wave_len,
                requests,
                next,
            } => {
                let mut next = *next;
                for group in requests[next..].chunk_by(ChunkRequest::same_chunk) {
                    next += group.len();
                    if let Some(state) = self.maybe_start_delete_fetch(
                        || ResolvedWave::Rows {
                            wave_len: *wave_len,
                            requests: Arc::clone(requests),
                            next,
                        },
                        group[0].file_idx,
                        group[0].chunk_idx,
                    ) {
                        return Ok(state);
                    }
                }
                self.start_row_id_wave(*wave_len, requests)
            }

            ResolvedWave::Keys(keys) => {
                let Some(ks) = &self.key_schema else {
                    vortex_bail!(
                        "RandomProbe::with_key_schema(...) must be configured before pushing RandomProbeWave::Keys"
                    );
                };
                let key_cols = ks.key_cols.clone();
                for fi in 0..self.files.len() {
                    for ci in 0..self.files[fi].chunks.len() {
                        let chunk = &mut self.files[fi].chunks[ci];
                        // A key field can have tighter bounds even when the
                        // chunk spans just one page of a larger footer zone.
                        // Choose before caching any source-relative ordinals.
                        if chunk.cached_col_bounds.is_empty()
                            && let Some(fields) = unwrap_top_struct(&chunk.plan)
                            && chunk.zones.last().is_none_or(|(source, offset)| {
                                let rows = chunk.local_range.end - chunk.local_range.start;
                                source
                                    .zone_bounds()
                                    .overlapping(*offset..*offset + rows)
                                    .len()
                                    == 1
                            })
                        {
                            let col_indices: Vec<usize> = key_cols.iter().map(|c| c.0).collect();
                            let masks =
                                FieldMaskOps::from_field_indices(fields.dtype(), &col_indices);
                            if let Ok(fetched) = fields.field_plans(&masks) {
                                let mut col_evs: FxHashMap<FieldId, (DType, Arc<dyn ZoneSource>)> =
                                    FxHashMap::default();
                                let mut common_bounds: Option<ZoneBounds> = None;
                                for (idx, child_plan) in fetched {
                                    if let Some((data, evidence)) = child_plan.zone_partition() {
                                        let b = evidence.zone_bounds();
                                        if b.covers_plan(&chunk.plan)
                                            && b.covers_plan(data)
                                            && common_bounds
                                                .as_ref()
                                                .is_none_or(|bounds| bounds == &b)
                                        {
                                            if common_bounds.is_none() {
                                                common_bounds = Some(b);
                                            }
                                            col_evs.insert(
                                                FieldId(idx),
                                                (data.dtype().clone(), Arc::clone(evidence)),
                                            );
                                        }
                                    }
                                }
                                if let Some(bounds) = common_bounds {
                                    let adapter = Arc::new(PerColumnStructZoneSource {
                                        bounds,
                                        cols: col_evs,
                                    });
                                    chunk.zones.push((adapter, 0));
                                }
                            }
                        }
                        if let Some((z_src, _)) = self.files[fi].chunks[ci].zones.last().cloned() {
                            let zone_idx_pos = self.files[fi].chunks[ci].zones.len() - 1;
                            let nzones = z_src.zone_bounds().len();
                            if nzones > 0 {
                                for (col_pos, &col_id) in key_cols.iter().enumerate() {
                                    if !self.files[fi].chunks[ci]
                                        .cached_col_bounds
                                        .contains_key(&col_id)
                                    {
                                        let chunk_dt = self.files[fi].chunks[ci].plan.dtype();
                                        let Ok(req) = AggRequest::top_field(
                                            chunk_dt,
                                            col_id,
                                            Min.bind(NumericalAggregateOpts::default()),
                                        ) else {
                                            self.files[fi].chunks[chunk_idx_identity(ci)]
                                                .cached_col_bounds
                                                .insert(col_id, vec![(None, None); nzones]);
                                            continue;
                                        };
                                        let mask = ZoneSelection::all(nzones);
                                        let task = NodeTask::new_in_scope(
                                            z_src,
                                            (req, mask),
                                            Arc::new(self.io_scope.child()),
                                            |z, (rq, mk), node_io| {
                                                z.eval_aggregate(rq, mk, node_io)
                                            },
                                        );
                                        return Ok(RandomProbePhase::ResolvingZoneBounds {
                                            pending_wave: wave,
                                            file_idx: fi,
                                            chunk_idx: ci,
                                            zone_src_idx: zone_idx_pos,
                                            col_pos,
                                            is_max: false,
                                            nzones,
                                            acc_mins: Vec::new(),
                                            task,
                                        });
                                    }
                                }
                            }
                        }
                        if let Some(del_state) =
                            self.maybe_start_delete_fetch(|| wave.clone(), fi, ci)
                        {
                            return Ok(del_state);
                        }
                    }
                }
                self.start_key_wave(keys)
            }
        }
    }

    pub(super) fn maybe_start_delete_fetch(
        &mut self,
        pending_wave: impl FnOnce() -> ResolvedWave,
        fi: usize,
        ci: usize,
    ) -> Option<RandomProbePhase> {
        let chunk = &self.files[fi].chunks[ci];
        if chunk.deletes.is_empty() || chunk.resolved_deleted.is_some() {
            return None;
        }
        let chunk_rows = chunk
            .local_range
            .end
            .saturating_sub(chunk.local_range.start);
        let surviving = RowSet::from_range(0..chunk_rows);
        self.advance_delete_chain(pending_wave, fi, ci, 0, surviving)
    }

    /// Resolves any synchronous [`DeleteSource::preloaded`] (`Excluded` or `Included`) in 0 I/O,
    /// pausing in `RandomProbePhase::ResolvingDeletes` only when [`PreloadedDeletes::Lazy`].
    pub(super) fn advance_delete_chain(
        &mut self,
        pending_wave: impl FnOnce() -> ResolvedWave,
        fi: usize,
        ci: usize,
        mut del_idx: usize,
        mut surviving: RowSet,
    ) -> Option<RandomProbePhase> {
        let chunk = &mut self.files[fi].chunks[ci];
        let chunk_rows = chunk
            .local_range
            .end
            .saturating_sub(chunk.local_range.start);
        while del_idx < chunk.deletes.len() && !surviving.is_empty() {
            let (d, delta) = &chunk.deletes[del_idx];
            let delta = *delta;
            let window_in_src = RowSet::from_range(delta..delta.saturating_add(chunk_rows));
            match d.preloaded() {
                PreloadedDeletes::Excluded(deleted_in_src) => {
                    let local_del =
                        shift_row_set_left(&deleted_in_src.intersect(&window_in_src), delta);
                    surviving = surviving.difference(&local_del);
                    del_idx += 1;
                    continue;
                }
                PreloadedDeletes::Included(keep_in_src) => {
                    let local_keep =
                        shift_row_set_left(&keep_in_src.intersect(&window_in_src), delta);
                    surviving = surviving.intersect(&local_keep);
                    del_idx += 1;
                    continue;
                }
                PreloadedDeletes::Lazy => {}
            }
            let next_del = Arc::clone(d);
            let surv_in_src = shift_row_set_right(&surviving, delta);
            let task = NodeTask::new_in_scope(
                next_del,
                surviving_arg_from(surv_in_src),
                Arc::new(self.io_scope.child()),
                |del_src, surv, node_io| del_src.fetch_deleted(surv, node_io),
            );
            return Some(RandomProbePhase::ResolvingDeletes {
                pending_wave: pending_wave(),
                file_idx: fi,
                chunk_idx: ci,
                del_idx,
                surviving,
                task,
            });
        }
        let full_local = RowSet::from_range(0..chunk_rows);
        chunk.resolved_deleted = Some(full_local.difference(&surviving));
        None
    }
}

#[inline]
const fn chunk_idx_identity(ci: usize) -> usize {
    ci
}
