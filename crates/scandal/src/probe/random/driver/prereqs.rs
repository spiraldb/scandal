//! Wave prerequisite resolution (`DeleteSource::preloaded` / `fetch_deleted` and `EvidenceSource`
//! `(min, max)` zone-bound extraction) for [`Probe`].

use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use crate::io::NodeTask;
use crate::plan::{
    AggRequest, EvidenceSource, FieldId, FieldMaskOps, IoCx, Plan, PreloadedDeletes, RowSet,
    ZoneBounds, ZoneMask,
};
use crate::probe::random::batch::ProbeWave;
use crate::sync::{WaitQueue, Waiter};

use super::decode::unwrap_top_struct;
use super::key_match::{shift_row_set_left, shift_row_set_right, surviving_arg_from};
use super::{Probe, WaveExecState};

/// A probe waits for its prerequisite even when the scheduler has no more reads to issue.
#[derive(Debug, Default)]
pub(super) struct PrereqWake(WaitQueue);

impl Wake for PrereqWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_all();
    }
}

impl PrereqWake {
    pub(super) fn poll<T: Send + 'static>(
        self: &Arc<Self>,
        task: &mut NodeTask<T>,
    ) -> (Poll<T>, Waiter) {
        // Snapshot before polling so even a wake during poll is visible to Waiter::register.
        let waiter = self.0.waiter();
        let waker = Waker::from(Arc::clone(self));
        (task.poll(&mut Context::from_waker(&waker)), waiter)
    }
}

#[derive(Debug)]
struct PerColumnStructZoneSource {
    bounds: ZoneBounds,
    cols: FxHashMap<FieldId, (DType, Arc<dyn EvidenceSource>)>,
}

impl EvidenceSource for PerColumnStructZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        mask: &'a ZoneMask,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        let Some(col_id) = req.top_field_id() else {
            return Box::pin(async { Ok(Vec::new()) });
        };
        let Some((col_dtype, ev)) = self.cols.get(&col_id) else {
            return Box::pin(async { Ok(Vec::new()) });
        };
        let root_req = AggRequest::root(col_dtype.clone(), req.func.clone());
        Box::pin(async move { ev.eval_aggregate(&root_req, mask, io).await })
    }
}

impl Probe {
    pub(super) fn prepare_wave_prereqs(
        &mut self,
        wave: ProbeWave,
    ) -> VortexResult<Option<WaveExecState>> {
        match &wave {
            ProbeWave::RowIds(addrs) => {
                let mut touched: Vec<(usize, usize)> = Vec::with_capacity(addrs.len());
                for &addr in addrs {
                    if let Some((fi, ci, _)) = self.resolve_row_address(addr) {
                        touched.push((fi, ci));
                    }
                }
                touched.sort_unstable();
                touched.dedup();
                for (fi, ci) in touched {
                    if let Some(del_state) = self.maybe_start_delete_fetch(&wave, fi, ci) {
                        return Ok(Some(del_state));
                    }
                }
                Ok(Some(self.start_row_id_wave(wave)?))
            }

            ProbeWave::Keys(_) => {
                let Some(ks) = &self.key_schema else {
                    vortex_bail!(
                        "Probe::with_key_schema(...) must be configured before pushing ProbeWave::Keys"
                    );
                };
                let key_cols = ks.key_cols.clone();
                for fi in 0..self.files.len() {
                    for ci in 0..self.files[fi].chunks.len() {
                        if self.files[fi].chunks[ci].zones.is_empty()
                            && let Some(fields) = unwrap_top_struct(&self.files[fi].chunks[ci].plan)
                        {
                            let col_indices: Vec<usize> = key_cols.iter().map(|c| c.0).collect();
                            let masks =
                                FieldMaskOps::from_field_indices(fields.dtype(), &col_indices);
                            if let Ok(fetched) = fields.fields(&masks) {
                                let mut col_evs: FxHashMap<
                                    FieldId,
                                    (DType, Arc<dyn EvidenceSource>),
                                > = FxHashMap::default();
                                let mut common_bounds: Option<ZoneBounds> = None;
                                for (idx, child_plan) in fetched {
                                    if let Plan::Indexed { data, evidence } = child_plan.as_ref() {
                                        let b = evidence.zone_bounds();
                                        if b.covers_plan(&self.files[fi].chunks[ci].plan)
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
                                    self.files[fi].chunks[ci].zones.push((adapter, 0));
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
                                        let mask = ZoneMask {
                                            live: vec![true; nzones],
                                        };
                                        let task = NodeTask::new_in_scope(
                                            z_src,
                                            (req, mask),
                                            Arc::new(self.io_scope.child()),
                                            |z, (rq, mk), io_cx| z.eval_aggregate(rq, mk, io_cx),
                                        );
                                        return Ok(Some(WaveExecState::ResolvingZoneBounds {
                                            pending_wave: wave,
                                            file_idx: fi,
                                            chunk_idx: ci,
                                            zone_src_idx: zone_idx_pos,
                                            col_pos,
                                            is_max: false,
                                            nzones,
                                            acc_mins: Vec::new(),
                                            task,
                                        }));
                                    }
                                }
                            }
                        }
                        if let Some(del_state) = self.maybe_start_delete_fetch(&wave, fi, ci) {
                            return Ok(Some(del_state));
                        }
                    }
                }
                Ok(Some(self.start_key_wave(wave)?))
            }
        }
    }

    pub(super) fn maybe_start_delete_fetch(
        &mut self,
        wave: &ProbeWave,
        fi: usize,
        ci: usize,
    ) -> Option<WaveExecState> {
        let chunk = &self.files[fi].chunks[ci];
        if chunk.deletes.is_empty() || chunk.resolved_deleted.is_some() {
            return None;
        }
        let chunk_rows = chunk
            .local_range
            .end
            .saturating_sub(chunk.local_range.start);
        let surviving = RowSet::from_range(0..chunk_rows);
        self.advance_delete_chain(wave, fi, ci, 0, surviving)
    }

    /// Resolves any synchronous [`DeleteSource::preloaded`] (`Excluded` or `Included`) in 0 I/O,
    /// pausing in `WaveExecState::ResolvingDeletes` only when [`PreloadedDeletes::Lazy`].
    pub(super) fn advance_delete_chain(
        &mut self,
        wave: &ProbeWave,
        fi: usize,
        ci: usize,
        mut del_idx: usize,
        mut surviving: RowSet,
    ) -> Option<WaveExecState> {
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
                |del_src, surv, io_cx| del_src.fetch_deleted(surv, io_cx),
            );
            return Some(WaveExecState::ResolvingDeletes {
                pending_wave: wave.clone(),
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
