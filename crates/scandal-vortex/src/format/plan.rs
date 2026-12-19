//! Planning one scan of an opened Vortex file: prune zones with the request's conjuncts, then
//! lower the surviving row windows independently of the fields’ statistics partitions.

use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::{ExpandedFile, ExpansionRequest, SubtreeDemand};
use scandal::io::ObjectId;
use scandal::kernel::RowSet;
use scandal::plan::{BoundFieldExt, IoContext, MetadataRequest, Plan, RowRestriction, ValueBound};
use vortex_array::buffer::BufferHandle;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::layouts::struct_::Struct;

use super::VortexFileNode;
use crate::query_plan::global_next_share_id;
use crate::stats::{FileZoneMaps, VortexFileZoneSource, VortexZoneSource};
use crate::{
    DecodedSegmentCache, DecodedZoneStatsCache, StructLowerer, VortexLowerCx, VortexSharedState,
    builtin_lowerer_registry,
};

impl VortexFileNode {
    /// Bind this expansion to a previously registered object.
    pub(super) async fn plan_scan(
        &self,
        object: ObjectId,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<ExpandedFile> {
        // Decoded statistics can alias a fetched segment. Share those
        // aliases across pruning and lowering, but never keep a host's
        // reservation in the reusable file after its execution ends.
        let stats = if io
            .scheduler()
            .budget()
            .is_some_and(|b| b.accountant().is_some())
        {
            Arc::new(DecodedZoneStatsCache::new())
        } else {
            Arc::clone(&self.zone_stats)
        };
        let decoded_cache = request.scan_extension::<DecodedSegmentCache>();
        let state = VortexSharedState::with_shared_segments(Arc::clone(&self.resident_segments))
            .with_zone_stats_cache(stats)
            .with_decoded_segment_cache(decoded_cache)
            .with_defer_canonical(true)
            .with_expected_workers(request.hints().expected_workers);
        VortexLowerCx::with_state(
            builtin_lowerer_registry(),
            Arc::clone(self.footer.segment_map()),
            &self.session,
            object,
            global_next_share_id(),
            Arc::new(state),
        )
        .with_object_identity(io.scheduler().object_identity(object))
        .with_target_morsel_rows(request.hints().target_morsel_rows)
        .plan_file(
            self.footer.clone(),
            &self.resident_segments,
            request.demand_for(self.footer.dtype()),
            request,
            io,
        )
        .await
    }
}

impl VortexLowerCx {
    /// Both file adapters enter here with a complete built-in layout and its resident segments.
    pub(crate) async fn plan_file(
        self,
        footer: Footer,
        preloaded: &FxHashMap<u32, BufferHandle>,
        demand: Arc<SubtreeDemand>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<ExpandedFile> {
        let base_cx = self.with_demand(Some(Arc::clone(&demand)));
        let maps = FileZoneMaps {
            state: Some(base_cx.shared_state()),
            footer: &footer,
            preloaded,
            zone_cache: Some(base_cx.shared_state().decoded_zone_stats()),
            object_id: base_cx.object_id(),
            session: base_cx.session(),
        };
        let pruned = maps.evidence().prune(request, io).await?;
        let static_zones_pruned = pruned.static_zones;
        let dynamic_zones_pruned = pruned.dynamic_zones;
        let finish = move |plan| ExpandedFile {
            plan,
            static_zones_pruned,
            dynamic_zones_pruned,
        };
        if pruned.windows.is_empty() {
            return Ok(finish(Arc::new(Plan::Empty {
                dtype: footer.dtype().clone(),
            })));
        }

        let root = footer.layout();
        let ordered_key = request.requirements().ordered.map(|o| o.column);
        let ranking_key = request.ranking_column();
        let key_rows = ordered_key.and_then(|key| maps.zone_len(key));
        let ranking = if let Some(hint) = request
            .hints()
            .zone_order
            .filter(|_| request.ranking_column().is_some())
            && !root.dtype().is_nullable()
            && root.as_opt::<Struct>().is_some()
            && let Ok(bound) = ValueBound::top_field(root.dtype(), hint.column, hint.descending)
            && bound.input.physical_field(root.dtype()) == Some(hint.column)
            && let Some(field) = maps.field_layout(hint.column)
            && field.row_count() == root.row_count()
            && bound.input.dtype() == field.dtype()
            && let Some(source) = VortexZoneSource::for_layout(&field, &base_cx)?
        {
            source
                .prepare_stats(bound.input.clone(), io)
                .await?
                .map(|facts| (facts, bound))
        } else {
            None
        };

        let deletes = request.deletes().cloned();
        let ordered = ordered_key.is_some() || ranking_key.is_some();
        // Coordinate-preserving expansions leave rejection to the enclosing
        // consumer. Expose resident bounds so it can skip even the delete read.
        let use_footer = (!demand.aggregates().is_empty() && footer.statistics().is_some())
            || (ordered && request.static_conjuncts().next().is_none())
            || (!request.allows_open_pruning()
                && (ordered || (demand.needs_evidence() && footer.statistics().is_some())));
        let target_rows = base_cx.target_morsel_rows();
        let natural = target_rows.is_none() && ordered_key.is_none();
        io.compute(move |_| {
            let root = footer.layout();
            let full_rows = root.row_count();
            let concat = |mut children: Vec<Arc<Plan>>| {
                if children.len() == 1
                    && let Some(only) = children.pop()
                {
                    return Ok(only);
                }
                Plan::try_from_partitions(root.dtype().clone(), children)
            };
            if let Some((facts, bound)) = ranking {
                let subdivide_zones = has_distinct_ranking_bounds(&facts, &pruned.windows, &bound);
                // Bind one set of key facts above the children so a tighter dynamic
                // cutoff can still prune siblings before lowering them.
                let facts = Arc::new(facts);
                let children = pruned
                    .windows
                    .into_iter()
                    .map(|rows| {
                        let first = rows.start;
                        let is_full = rows == (0..full_rows);
                        let data = if subdivide_zones {
                            StructLowerer::ranked(
                                root,
                                &base_cx,
                                rows.clone(),
                                facts.bounds().clone(),
                            )
                        } else {
                            base_cx
                                .with_row_window((!is_full).then_some(rows.clone()))
                                .lower(root)?
                        }
                        .with_file_deletes(deletes.as_ref(), first)?;
                        let zones = if is_full {
                            Arc::clone(&facts)
                        } else {
                            Arc::new(facts.window(&rows))
                        };
                        Ok(Arc::new(Plan::zoned(data, zones)))
                    })
                    .collect::<VortexResult<Vec<_>>>()?;
                return Ok(finish(concat(children)?));
            }
            // Keep disjoint candidates in file coordinates. A rejected gap
            // does not split a physical chunk into independent readers.
            if natural && pruned.windows.len() > 1 && root.as_opt::<Struct>().is_some() {
                let data = base_cx
                    .with_demand(Some(Arc::new(
                        Arc::unwrap_or_clone(demand).with_row_restriction(),
                    )))
                    .lower(root)?
                    .with_file_deletes(deletes.as_ref(), 0)?;
                return Ok(finish(Arc::new(Plan::Selected {
                    data,
                    restriction: RowRestriction::Include(RowSet::from_ranges(pruned.windows)),
                })));
            }
            if key_rows.is_none() && pruned.windows.len() == 1 {
                let win = pruned.windows[0].clone();
                let is_full = win == (0..full_rows);
                let first_row = win.start;
                let data = base_cx
                    .with_row_window((!is_full).then_some(win))
                    .lower(root)?
                    .with_file_deletes(deletes.as_ref(), first_row)?;
                if is_full && use_footer {
                    let evidence = VortexFileZoneSource::new(
                        full_rows,
                        footer.statistics().cloned().map(Arc::new),
                        root.dtype().clone(),
                    );
                    return Ok(finish(Arc::new(Plan::zoned(data, Arc::new(evidence)))));
                }
                return Ok(finish(data));
            }

            let morsels = scandal::kernel::morsel::ChunkSplits::pruned(
                pruned.windows,
                pruned.rows,
                key_rows,
                natural,
                target_rows,
                |split_target| {
                    crate::splits::compute_split_windows(
                        root,
                        split_target,
                        None,
                        &crate::splits::SplitDemand::new(Some(&demand), root.dtype()),
                        base_cx.shared_state(),
                    )
                },
            )?;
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
            Ok(finish(concat(children)?))
        })
        .await
    }
}

/// Returns `true` when at least two surviving zones in this file have distinct leading ranking
/// bounds. When every surviving zone shares the exact same bound (e.g. `min == ""`), slicing
/// physical chunks into per-zone windows cannot reorder or selectively prune any zone inside
/// the file, so natural physical chunks stay intact under `Plan::zoned`.
fn has_distinct_ranking_bounds(
    facts: &ZoneFacts,
    windows: &[Range<u64>],
    bound: &ValueBound,
) -> bool {
    let bounds = facts.bounds();
    let mut zones = Vec::new();
    for win in windows {
        zones.extend(bounds.overlapping(win.clone()));
    }
    if zones.len() < 2 {
        return false;
    }
    let req = MetadataRequest::Bound(bound.clone());
    let Some(hints) = facts.zone_ranking_hints(&req, bounds, &zones) else {
        return false;
    };
    let mut first: Option<&Option<vortex_array::scalar::Scalar>> = None;
    for value in &hints {
        match first {
            None => first = Some(value),
            Some(prev) if prev != value => return true,
            Some(_) => {}
        }
    }
    false
}
