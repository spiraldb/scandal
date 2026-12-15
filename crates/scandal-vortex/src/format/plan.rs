//! Planning one scan of an opened Vortex file: prune zones with the request's conjuncts, then
//! lower the surviving row windows independently of the fields’ statistics partitions.

use std::ops::Range;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock};

use scandal::io::ObjectId;
use scandal::plan::{IoCx, Plan};
use vortex_error::VortexResult;
use vortex_layout::segments::SegmentSource;

use super::{VortexFileNode, VortexScanParams};
use crate::stats::{PrunedWindows, VortexFileZoneSource, VortexZonePruner, VortexZoneSource};
use crate::{
    StructLowerer, UnreachableSegmentSource, VortexLowerCx, VortexLowererRegistry,
    VortexSharedState,
};

/// Rows a pruned zone stands for when counting dynamically pruned zones.
const ROWS_PER_PRUNED_ZONE: u64 = 8_192;

static BUILTIN_LOWERERS: LazyLock<VortexLowererRegistry> =
    LazyLock::new(VortexLowererRegistry::with_builtins);

impl VortexFileNode {
    /// Plans a scan laid out by `params`, returning the plan and the zones dynamic conjuncts
    /// pruned.
    pub async fn plan_scan(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<Plan>, u64)> {
        let shared_state = Arc::new(
            VortexSharedState::with_shared_segments(Arc::clone(&self.zone_segments))
                .with_zone_stats_cache(Arc::clone(&self.zone_stats))
                .with_defer_canonical(true)
                .with_expected_workers(params.expected_workers),
        );
        let (pruned, dyn_pruned, has_satisfiable) =
            self.prune(object, params, &shared_state, io).await?;
        if pruned.windows.is_empty() {
            return Ok((self.empty_plan(), dyn_pruned));
        }

        let skip_zone_evidence =
            params.can_skip_runtime_zones && !params.open_conjuncts.is_empty() && !has_satisfiable;
        let base_cx = self
            .lower_cx(object, params, shared_state, io)
            .with_skip_zone_evidence(skip_zone_evidence);
        let root = self.footer.layout();
        let key_rows = params.ordered_key.and_then(|key| self.zone_len(key));
        let ranking = if let Some(key) = params.ranking_key
            && root.encoding_id() == crate::layout_ids::struct_()
            && let Some(field) = self.field_layout(key)
            && field.row_count() == root.row_count()
            && let Some(source) = VortexZoneSource::for_layout(&field, &base_cx)?
        {
            source.prepare_stats(io).await?;
            Some((key, Arc::new(source) as Arc<dyn scandal::plan::ZoneSource>))
        } else {
            None
        };

        let file = self.clone();
        let deletes = params.deletes.cloned();
        let ordered = params.ordered_key.is_some() || params.ranking_key.is_some();
        let use_footer = ordered && params.static_conjuncts.is_empty();
        let target_rows = params.target_morsel_rows;
        let demand = params.demand.clone();
        let natural = params.prefer_natural_chunks;
        io.compute(move |_| {
            let root = file.footer.layout();
            let full_rows = root.row_count();
            if let Some((key, source)) = ranking {
                let children = pruned
                    .windows
                    .into_iter()
                    .map(|rows| {
                        let first = rows.start;
                        StructLowerer::ranked(root, &base_cx, rows, key, Arc::clone(&source))
                            .with_file_deletes(deletes.as_ref(), first)
                    })
                    .collect::<VortexResult<Vec<_>>>()?;
                return Ok((file.concat(children)?, dyn_pruned));
            }
            if key_rows.is_none()
                && pruned.windows.len() == 1
                && pruned.windows[0] == (0..full_rows)
            {
                let data = BUILTIN_LOWERERS
                    .lower(root, &base_cx)?
                    .with_file_deletes(deletes.as_ref(), 0)?;
                if use_footer {
                    let evidence = VortexFileZoneSource::new(
                        full_rows,
                        file.footer.statistics().cloned().map(Arc::new),
                        root.dtype().clone(),
                    );
                    return Ok((Arc::new(Plan::zoned(data, Arc::new(evidence))), dyn_pruned));
                }
                return Ok((data, dyn_pruned));
            }

            let morsels = if let Some(target) = key_rows {
                let mut morsels = Vec::new();
                for win in pruned.windows {
                    if target > 0 {
                        let mut pos = win.start;
                        while pos < win.end {
                            let next = pos.saturating_add(target - pos % target).min(win.end);
                            morsels.push(pos..next);
                            pos = next;
                        }
                    } else {
                        morsels.push(win);
                    }
                }
                morsels
            } else if !natural && pruned.rows <= 65_536 {
                pruned.windows
            } else {
                let split_target = if natural { None } else { target_rows };
                let chunks = crate::splits::compute_split_windows(
                    root,
                    split_target,
                    None,
                    demand.as_deref().map(|q| q.field_masks()),
                    base_cx.shared_state(),
                )?;
                split_along_natural_chunks(&pruned.windows, &chunks)
            };
            let children = morsels
                .into_iter()
                .map(|win| {
                    let first_row = win.start;
                    base_cx
                        .with_row_window(Some(win))
                        .with_partitioned_struct()
                        .lower(root)?
                        .with_file_deletes(deletes.as_ref(), first_row)
                })
                .collect::<VortexResult<Vec<_>>>()?;
            Ok((file.concat(children)?, dyn_pruned))
        })
        .await
    }

    /// Prunes zones with the open-time conjuncts, counting those the dynamic ones pruned.
    async fn prune(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        shared_state: &Arc<VortexSharedState>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(PrunedWindows, u64, bool)> {
        let full_rows = self.footer.layout().row_count();
        let has_dyn = params.has_open_dynamic_conjuncts;
        let static_rows = if !has_dyn || params.static_conjuncts.is_empty() {
            full_rows
        } else {
            VortexZonePruner::prune_for_scan_with_state::<false>(
                &self.footer,
                params.static_conjuncts,
                &self.zone_segments,
                Some(&self.zone_stats),
                shared_state,
                object,
                &self.session,
                io,
            )
            .await?
            .0
            .rows
        };
        let check_satisfiable = params.can_skip_runtime_zones
            && params
                .open_conjuncts
                .iter()
                .any(|c| c.satisfy_proof.is_some());
        let (pruned, has_satisfiable) = if params.open_conjuncts.is_empty() {
            (PrunedWindows::all(full_rows), false)
        } else if check_satisfiable {
            let (pruned, sat_cols) = VortexZonePruner::prune_for_scan_with_state::<true>(
                &self.footer,
                params.open_conjuncts,
                &self.zone_segments,
                Some(&self.zone_stats),
                shared_state,
                object,
                &self.session,
                io,
            )
            .await?;
            (pruned, !sat_cols.is_empty())
        } else {
            let (pruned, _) = VortexZonePruner::prune_for_scan_with_state::<false>(
                &self.footer,
                params.open_conjuncts,
                &self.zone_segments,
                Some(&self.zone_stats),
                shared_state,
                object,
                &self.session,
                io,
            )
            .await?;
            (pruned, false)
        };
        let dynamic_zones_pruned = if has_dyn && static_rows > pruned.rows {
            ((static_rows - pruned.rows) / ROWS_PER_PRUNED_ZONE).max(1)
        } else {
            0
        };
        Ok((pruned, dynamic_zones_pruned, has_satisfiable))
    }

    fn lower_cx(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        shared_state: Arc<VortexSharedState>,
        io: &IoCx<'_>,
    ) -> VortexLowerCx {
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegmentSource);
        VortexLowerCx::new(
            &BUILTIN_LOWERERS,
            segments,
            Arc::clone(self.footer.segment_map()),
            &self.session,
            object,
            Arc::new(AtomicU64::new(1)),
        )
        .with_object_identity(io.scheduler().object_identity(object))
        .with_target_morsel_rows(params.target_morsel_rows)
        .with_demand(params.demand.clone())
        .with_window_and_state(None, shared_state)
    }

    fn empty_plan(&self) -> Arc<Plan> {
        Arc::new(Plan::Empty {
            dtype: self.footer.layout().dtype().clone(),
        })
    }

    fn concat(&self, mut children: Vec<Arc<Plan>>) -> VortexResult<Arc<Plan>> {
        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return Ok(only);
        }
        Plan::try_from_partitions(self.footer.layout().dtype().clone(), children)
    }
}

/// Intersects each surviving window with the file's natural chunks.
pub(crate) fn split_along_natural_chunks(
    windows: &[Range<u64>],
    chunks: &[Range<u64>],
) -> Vec<Range<u64>> {
    let mut out = Vec::with_capacity(chunks.len());
    for win in windows {
        if win.start >= win.end {
            continue;
        }
        let mut idx = chunks.partition_point(|c| c.end <= win.start);
        while let Some(chunk) = chunks.get(idx) {
            if chunk.start >= win.end {
                break;
            }
            let lo = win.start.max(chunk.start);
            let hi = win.end.min(chunk.end);
            if lo < hi {
                out.push(lo..hi);
            }
            idx += 1;
        }
    }
    out
}
