//! Planning one scan of an opened Vortex file: prune zones with the request's conjuncts, then
//! lower the surviving row windows into morsels, attaching per-zone statistics where dynamic
//! filters need them.

use std::ops::Range;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock};

use rustc_hash::{FxHashMap, FxHashSet};
use scandal::io::ObjectId;
use scandal::plan::{ColMask, FieldId, FieldMaskOps, IoCx, Plan, ZoneBounds};
use vortex_error::VortexResult;
use vortex_layout::segments::SegmentSource;

use super::window::VortexWindowZoneStats;
use super::{VortexFileNode, VortexScanParams, VortexZoneStatEntry};
use crate::builder::EmptyVortexLeaf;
use crate::stats::{VortexFileZoneSource, VortexZonePruner};
use crate::{
    DEFAULT_VORTEX_MORSEL_ROWS, UnreachableSegmentSource, VortexLowerCx, VortexLowererRegistry,
    VortexPlanBuilder, VortexSharedState,
};

/// Rows a pruned zone stands for when counting dynamically pruned zones.
const ROWS_PER_PRUNED_ZONE: u64 = 8_192;

static BUILTIN_LOWERERS: LazyLock<VortexLowererRegistry> =
    LazyLock::new(VortexLowererRegistry::with_builtins);

/// A column's decoded zone statistics: its zone length and one entry per zone.
type ZoneStatColumn = (FieldId, u64, Arc<[VortexZoneStatEntry]>);

/// Per-zone statistics of each column, for one window.
type WindowZoneStats = (
    Vec<Range<u64>>,
    FxHashMap<FieldId, Arc<[VortexZoneStatEntry]>>,
);

/// The row windows that survive open-time pruning.
struct Pruned {
    windows: Vec<Range<u64>>,
    rows: u64,
    satisfiable_cols: FxHashSet<FieldId>,
    dynamic_zones_pruned: u64,
}

impl VortexFileNode {
    /// Plans a scan laid out by `params`, returning the plan and the zones dynamic conjuncts
    /// pruned.
    pub async fn plan_scan(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<Plan>, u64)> {
        if !params.dynamic_zone_cols.is_empty() {
            return self.plan_dynamic_zones(object, params, io).await;
        }
        let root = self.footer.layout();
        let full_rows = root.row_count();
        let pruned = self.prune(object, params, io).await?;
        let dyn_pruned = pruned.dynamic_zones_pruned;
        if pruned.windows.is_empty() {
            return Ok((self.empty_plan(), dyn_pruned));
        }

        let skip_zone_evidence = !params.one_zone_per_morsel
            && !params.static_conjuncts.is_empty()
            && pruned.satisfiable_cols.is_empty();
        let base_cx = self.lower_cx(object, params, skip_zone_evidence, true, io);

        if pruned.windows.len() == 1 && pruned.windows[0] == (0..full_rows) {
            let data = BUILTIN_LOWERERS
                .lower(root, &base_cx)?
                .with_file_deletes(params.deletes, 0);
            if params.one_zone_per_morsel && params.static_conjuncts.is_empty() {
                let evidence = VortexFileZoneSource::new(
                    full_rows,
                    self.footer.statistics().cloned().map(Arc::new),
                    root.dtype().clone(),
                );
                return Ok((
                    Arc::new(Plan::Indexed {
                        data,
                        evidence: Arc::new(evidence),
                    }),
                    dyn_pruned,
                ));
            }
            return Ok((data, dyn_pruned));
        }

        let morsels = if let Some(chunks) = self.natural_chunks(params)? {
            split_along_natural_chunks(&pruned.windows, &chunks)
        } else {
            let mut morsels = Vec::new();
            for win in pruned.windows {
                match params.target_morsel_rows {
                    Some(target) if target > 0 && pruned.rows > 65_536 => {
                        let mut pos = win.start;
                        while pos < win.end {
                            let next = (pos + target).min(win.end);
                            morsels.push(pos..next);
                            pos = next;
                        }
                    }
                    _ => morsels.push(win),
                }
            }
            morsels
        };
        let rows = window_rows(&morsels);
        let children = morsels
            .into_iter()
            .map(|win| {
                let first_row = win.start;
                Ok(base_cx
                    .with_row_window(Some(win))
                    .lower(root)?
                    .with_file_deletes(params.deletes, first_row))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        Ok((self.concat(children, rows), dyn_pruned))
    }

    /// Plans a scan whose morsels carry per-zone statistics of `params.dynamic_zone_cols`, so
    /// dynamic filters can skip zones as they tighten.
    pub(crate) async fn plan_dynamic_zones(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<Plan>, u64)> {
        let root = self.footer.layout();
        let pruned = self.prune(object, params, io).await?;
        let dyn_pruned = pruned.dynamic_zones_pruned;
        if pruned.windows.is_empty() {
            return Ok((self.empty_plan(), dyn_pruned));
        }

        let mut decoded: Vec<ZoneStatColumn> = Vec::new();
        for &col in params.dynamic_zone_cols {
            if let Some((zone_len, entries)) = self.zone_stat_column(col, object, io).await? {
                decoded.push((col, zone_len, entries));
            }
        }
        let all_decoded = decoded.len() == params.dynamic_zone_cols.len();
        let skip_zone_evidence =
            !params.one_zone_per_morsel && pruned.satisfiable_cols.is_empty() && all_decoded;
        let base_cx = self.lower_cx(object, params, skip_zone_evidence, false, io);

        let base_zl = decoded
            .iter()
            .map(|&(_, zl, _)| zl)
            .min()
            .unwrap_or(ROWS_PER_PRUNED_ZONE)
            .max(1);
        let morsel_step = if params.one_zone_per_morsel {
            base_zl
        } else {
            let raw = params
                .target_morsel_rows
                .unwrap_or(DEFAULT_VORTEX_MORSEL_ROWS)
                .max(1);
            if raw >= base_zl {
                (raw / base_zl).max(1).saturating_mul(base_zl)
            } else {
                raw
            }
        };
        let uniform_cols = decoded.iter().all(|&(_, zl, _)| zl == base_zl).then(|| {
            Arc::new(
                decoded
                    .iter()
                    .map(|(col, _, entries)| (*col, Arc::clone(entries)))
                    .collect::<FxHashMap<_, _>>(),
            )
        });

        let morsels = if let Some(chunks) = self.natural_chunks(params)? {
            split_along_natural_chunks(&pruned.windows, &chunks)
        } else if !params.one_zone_per_morsel && params.target_morsel_rows.is_none() {
            pruned.windows
        } else {
            let mut morsels = Vec::new();
            for win in pruned.windows {
                let mut pos = win.start;
                while pos < win.end {
                    let end = ((pos / morsel_step) + 1)
                        .saturating_mul(morsel_step)
                        .min(win.end);
                    morsels.push(pos..end);
                    pos = end;
                }
            }
            morsels
        };

        let total_rows = window_rows(&morsels);
        let mut children = Vec::with_capacity(morsels.len());
        for win in morsels {
            let (pos, end) = (win.start, win.end);
            let rows = end.saturating_sub(pos);
            if rows == 0 {
                continue;
            }
            let data = base_cx
                .with_row_window(Some(win))
                .lower(root)?
                .with_file_deletes(params.deletes, pos);
            if decoded.is_empty() {
                children.push(data);
                continue;
            }
            let zone_aligned = pos.is_multiple_of(base_zl);
            let whole_zones =
                zone_aligned && (end.is_multiple_of(base_zl) || end == root.row_count());
            let fixed = ZoneBounds::Fixed {
                zone_len: base_zl,
                row_count: rows,
            };
            let evidence = match &uniform_cols {
                Some(cols) if whole_zones => VortexWindowZoneStats {
                    projected: Default::default(),
                    bounds: fixed,
                    zone_offset: usize::try_from(pos / base_zl).unwrap_or(usize::MAX),
                    struct_dtype: root.dtype().clone(),
                    cols: Arc::clone(cols),
                },
                _ => {
                    let (sub_ranges, cols) =
                        window_zone_stats(&decoded, pos, end, base_zl, root.row_count());
                    VortexWindowZoneStats {
                        projected: Default::default(),
                        bounds: if zone_aligned {
                            fixed
                        } else {
                            ZoneBounds::Ragged(Arc::from(sub_ranges))
                        },
                        zone_offset: 0,
                        struct_dtype: root.dtype().clone(),
                        cols: Arc::new(cols),
                    }
                }
            };
            children.push(Arc::new(Plan::Indexed {
                data,
                evidence: Arc::new(evidence),
            }));
        }
        Ok((self.concat(children, total_rows), dyn_pruned))
    }

    /// Prunes zones with the open-time conjuncts, counting those the dynamic ones pruned.
    async fn prune(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Pruned> {
        let full_rows = self.footer.layout().row_count();
        let has_dyn = params.has_open_dynamic_conjuncts;
        let static_rows = if !has_dyn || params.static_conjuncts.is_empty() {
            full_rows
        } else {
            let (windows, _) = VortexZonePruner::prune_windows_cached(
                &self.footer,
                params.static_conjuncts,
                &self.zone_segments,
                Some(&self.zone_stats),
                object,
                &self.session,
                io,
            )
            .await?;
            window_rows(&windows)
        };
        let (windows, mut satisfiable_cols) = if params.open_conjuncts.is_empty() {
            (
                std::iter::once(0..full_rows).collect(),
                FxHashSet::default(),
            )
        } else {
            VortexZonePruner::prune_windows_with_satisfiable_cols(
                &self.footer,
                params.open_conjuncts,
                &self.zone_segments,
                Some(&self.zone_stats),
                object,
                &self.session,
                io,
            )
            .await?
        };
        if has_dyn {
            let static_cols: FxHashSet<FieldId> = params
                .static_conjuncts
                .iter()
                .filter_map(|c| c.filter_cols.indices())
                .flat_map(|ids| ids.iter().copied())
                .collect();
            satisfiable_cols.retain(|f| static_cols.contains(f));
        }
        let rows = window_rows(&windows);
        let dynamic_zones_pruned = if has_dyn && static_rows > rows {
            ((static_rows - rows) / ROWS_PER_PRUNED_ZONE).max(1)
        } else {
            0
        };
        Ok(Pruned {
            windows,
            rows,
            satisfiable_cols,
            dynamic_zones_pruned,
        })
    }

    fn lower_cx(
        &self,
        object: ObjectId,
        params: &VortexScanParams<'_>,
        skip_zone_evidence: bool,
        size_for_workers: bool,
        io: &IoCx<'_>,
    ) -> VortexLowerCx<'_> {
        let mut state = VortexSharedState::with_preloaded_segments((*self.zone_segments).clone())
            .with_zone_stats_cache(Arc::clone(&self.zone_stats))
            .with_skip_zone_evidence(skip_zone_evidence)
            .with_defer_canonical(true);
        if size_for_workers {
            state = state.with_expected_workers(params.expected_workers);
        }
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
        .with_scan_query(params.scan_query.clone())
        .with_window_and_state(None, Arc::new(state))
    }

    fn natural_chunks(
        &self,
        params: &VortexScanParams<'_>,
    ) -> VortexResult<Option<Vec<Range<u64>>>> {
        if !params.prefer_natural_chunks || params.one_zone_per_morsel {
            return Ok(None);
        }
        let root = self.footer.layout();
        let active_cols = params.scan_query.as_ref().map(|q| {
            let ids = FieldMaskOps::resolve_struct_indices(root.dtype(), &q.field_masks);
            ColMask::from_indices(ids.into_iter().map(FieldId).collect())
        });
        VortexPlanBuilder::natural_chunk_windows_for_cols(root, active_cols.as_ref())
    }

    fn empty_plan(&self) -> Arc<Plan> {
        Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
            dtype: self.footer.layout().dtype().clone(),
        })))
    }

    fn concat(&self, mut children: Vec<Arc<Plan>>, row_count: u64) -> Arc<Plan> {
        if children.len() == 1
            && let Some(only) = children.pop()
        {
            return only;
        }
        Arc::new(Plan::Concat {
            row_count,
            dtype: self.footer.layout().dtype().clone(),
            children,
        })
    }
}

/// Per-zone statistics of `decoded` columns for the window `pos..end`, split at `zone_len`
/// boundaries, with zones of coarser columns unioned to fit.
pub(super) fn window_zone_stats(
    decoded: &[ZoneStatColumn],
    pos: u64,
    end: u64,
    zone_len: u64,
    file_rows: u64,
) -> WindowZoneStats {
    let mut sub_ranges = Vec::new();
    let mut per_col: FxHashMap<FieldId, Vec<VortexZoneStatEntry>> = FxHashMap::default();
    let mut sub_pos = pos;
    while sub_pos < end {
        let sub_end = ((sub_pos / zone_len) + 1).saturating_mul(zone_len).min(end);
        sub_ranges.push((sub_pos - pos)..(sub_end - pos));
        for (col, col_zl, entries) in decoded {
            // The base zone is the shortest, so at most two source zones overlap.
            // Project each overlap before combining counts and bounds.
            let project = |start: u64, stop: u64| {
                let index = start / col_zl;
                let parent_rows = (*col_zl).min(file_rows - index * col_zl);
                let entry = entries.get(usize::try_from(index).ok()?)?;
                Some(entry.project_to_subrange(stop - start, parent_rows))
            };
            let boundary = sub_pos.saturating_add(col_zl - sub_pos % col_zl);
            let entry = if boundary >= sub_end {
                project(sub_pos, sub_end)
            } else {
                project(sub_pos, boundary)
                    .zip(project(boundary, sub_end))
                    .and_then(|(left, right)| VortexZoneStatEntry::union(&[left, right]))
            }
            .unwrap_or_else(VortexZoneStatEntry::unknown);
            per_col.entry(*col).or_default().push(entry);
        }
        sub_pos = sub_end;
    }
    let cols = per_col
        .into_iter()
        .map(|(col, entries)| (col, Arc::from(entries)))
        .collect();
    (sub_ranges, cols)
}

fn window_rows(windows: &[Range<u64>]) -> u64 {
    windows.iter().map(|w| w.end.saturating_sub(w.start)).sum()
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
