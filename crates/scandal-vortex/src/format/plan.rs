//! Planning one scan of an opened Vortex file: prune zones with the request's conjuncts, then
//! lower the surviving row windows independently of the fields’ statistics partitions.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::format::{ExpandedFile, ExpansionRequest, OpeningEvidence, SubtreeDemand};
use scandal::io::ObjectId;
use scandal::kernel::RowSet;
use scandal::plan::{FieldMaskExt, IoContext, Plan, RowRestriction};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::layouts::struct_::Struct;

use super::VortexFileNode;
use crate::query_plan::global_next_share_id;
use crate::stats::{FileZoneMaps, VortexFileZoneSource};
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
        // Share decoded statistics across pruning and lowering, but gate
        // cross-query retention on `allows_file_retention()`.
        let stats = if io
            .scheduler()
            .budget()
            .is_none_or(|b| b.allows_file_retention())
        {
            Arc::clone(&self.zone_stats)
        } else {
            Arc::new(DecodedZoneStatsCache::new())
        };
        let decoded_cache = request.shared_cache(io, |bytes| {
            DecodedSegmentCache::with_budgets(bytes / 2, bytes - bytes / 2)
        });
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
        .with_host_io_metered(
            io.scheduler()
                .budget()
                .is_some_and(|b| b.reserves_host_io()),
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
        let mut base_cx = self.with_demand(Some(Arc::clone(&demand)));
        let maps = FileZoneMaps {
            state: Some(base_cx.shared_state()),
            footer: &footer,
            preloaded,
            zone_cache: Some(base_cx.shared_state().decoded_zone_stats()),
            object_id: base_cx.object_id(),
            session: base_cx.session(),
        };
        // Open-time pruning (`OpeningEvidence::prune_checking_satisfaction`) always honors
        // `allows_open_pruning()`, `evidence_policy`, and `admission_width`. Only skip per-morsel
        // `VortexZoneSource` re-exposure when open-time static conjuncts were already evaluated
        // and no runtime zones (`!needs_runtime_zones()`), metadata aggregates, deferred optional
        // evidence, or satisfiable static zones remain. Unfiltered/pre-expanded plans keep zone
        // sources so downstream scans with dynamic filters can still prune zones at runtime.
        let check_sat = !request.needs_runtime_zones()
            && demand.aggregates().is_empty()
            && !request.open_conjuncts().is_empty()
            && request.evidence_policy()
                != scandal::operator::scan::EvidencePolicy::SkipOptionalEvidence;
        let (pruned, satisfiable) = maps
            .evidence()
            .prune_checking_satisfaction(request, check_sat, io)
            .await?;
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
        let skip_zone_evidence = check_sat && satisfiable.is_some_and(|sat| sat.is_empty());

        // Ranked windows use StructLowerer. A primitive root can also bind
        // field zero, but must keep its native layout and decoder.
        // `OpeningEvidence::ranking` is resident-only and never triggers cold I/O.
        let root = footer.layout();
        let ordered_key = request.requirements().ordered.map(|o| o.column);
        let key_rows = ordered_key.and_then(|key| maps.zone_len(key));
        let ranking = if request.ranking_column().is_some()
            && !root.dtype().is_nullable()
            && root.as_opt::<Struct>().is_some()
        {
            let live = RowSet::from_ranges(pruned.windows.clone());
            OpeningEvidence::new(root.row_count(), root.dtype(), None, &maps, maps.session)
                .ranking(request, &live, io)
                .await?
        } else {
            None
        };

        if skip_zone_evidence {
            base_cx = base_cx.with_skip_zone_evidence(true);
        }

        let deletes = request.deletes().cloned();
        let use_footer = request.needs_file_evidence(&demand, footer.statistics().is_some());
        let needs_runtime_zones = request.needs_runtime_zones();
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
                let subdivide_zones = facts.has_distinct_ranking_bounds(&pruned.windows, &bound);
                // Bind one set of key facts above the children so a tighter dynamic
                // cutoff can still prune siblings before lowering them.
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
                return Ok(finish(Arc::new(Plan::selected(
                    data,
                    RowRestriction::Include(RowSet::from_ranges(pruned.windows)),
                ))));
            }
            if key_rows.is_none() && pruned.windows.len() == 1 {
                const SMALL_SINGLE_WINDOW_ROWS: u64 = 8_192;
                let win = pruned.windows[0].clone();
                let is_full = win == (0..full_rows);
                let first_row = win.start;
                let win_rows = win.end.saturating_sub(win.start);
                let cap = SMALL_SINGLE_WINDOW_ROWS
                    .min(target_rows.unwrap_or(u64::MAX))
                    .min(base_cx.shared_state().max_morsel_rows().unwrap_or(u64::MAX));
                let mut cx = base_cx.with_row_window((!is_full).then_some(win));
                if !is_full
                    && !needs_runtime_zones
                    && win_rows <= cap
                    && !demand_includes_list(root.dtype(), &demand)
                {
                    cx = cx.with_partitioned_struct();
                }
                let data = cx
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

            let morsels = crate::splits::ChunkSplits::pruned(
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

fn demand_includes_list(root_dtype: &DType, demand: &SubtreeDemand) -> bool {
    let Some(sf) = root_dtype.as_struct_fields_opt() else {
        return matches!(root_dtype, DType::List(..) | DType::FixedSizeList(..));
    };
    demand
        .field_masks()
        .resolve_struct_indices(root_dtype)
        .into_iter()
        .any(|idx| {
            sf.field_by_index(idx)
                .is_some_and(|dt| dtype_contains_list(&dt))
        })
}

fn dtype_contains_list(dtype: &DType) -> bool {
    match dtype {
        DType::List(..) | DType::FixedSizeList(..) => true,
        DType::Struct(sf, _) => sf.fields().any(|f| dtype_contains_list(&f)),
        _ => false,
    }
}
