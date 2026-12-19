//! Planning one scan of an opened Vortex file: prune zones with the request's conjuncts, then
//! lower the surviving row windows independently of the fields’ statistics partitions.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::{ExpandedFile, ExpansionRequest, SubtreeDemand, ZoneRankingHint};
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
    DecodedZoneStatsCache, StructLowerer, VortexLowerCx, VortexSharedState,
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
        let state = VortexSharedState::with_shared_segments(Arc::clone(&self.resident_segments))
            .with_zone_stats_cache(stats)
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
                .map(|facts| (facts, bound, hint))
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
            if let Some((facts, bound, hint)) = ranking
                && ranking_bounds_discriminate(&facts, &pruned.windows, &bound, hint)
            {
                // Bind one set of key facts above the ranked children.
                // A tighter cutoff can reject siblings before lowering them.
                let facts = Arc::new(facts);
                let children = pruned
                    .windows
                    .into_iter()
                    .map(|rows| {
                        let first = rows.start;
                        let data = StructLowerer::ranked(
                            root,
                            &base_cx,
                            rows.clone(),
                            facts.bounds().clone(),
                        )
                        .with_file_deletes(deletes.as_ref(), first)?;
                        let zones = if rows == (0..full_rows) {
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

/// Returns `false` when surviving zone bounds cannot meaningfully discriminate
/// ranking order (e.g., fewer than 2 surviving zones, all bounds equal/unknown,
/// or the extremal bound shared by almost all surviving zones, such as `min == ""`
/// on sparse ClickBench `SearchPhrase`).
fn ranking_bounds_discriminate(
    facts: &ZoneFacts,
    windows: &[Range<u64>],
    bound: &ValueBound,
    hint: ZoneRankingHint,
) -> bool {
    let bounds = facts.bounds();
    let mut zones = Vec::new();
    for win in windows {
        zones.extend(bounds.overlapping(win.clone()));
    }
    if zones.len() < 2 {
        return false;
    }
    let req = MetadataRequest::Bound(ValueBound {
        input: bound.input.clone(),
        upper: hint.descending,
    });
    let Some(hints) = facts.zone_ranking_hints(&req, bounds, &zones) else {
        return false;
    };
    let mut best: Option<&vortex_array::scalar::Scalar> = None;
    let mut best_count: usize = 0;
    let mut known_count: usize = 0;
    let mut distinct_from_best = false;
    for value in hints.iter().flatten() {
        known_count += 1;
        match best {
            None => {
                best = Some(value);
                best_count = 1;
            }
            Some(cur) => {
                let ord = value.partial_cmp(cur).unwrap_or(Ordering::Equal);
                let cmp = if hint.descending { ord.reverse() } else { ord };
                match cmp {
                    Ordering::Less => {
                        best = Some(value);
                        best_count = 1;
                        distinct_from_best = true;
                    }
                    Ordering::Equal => {
                        best_count += 1;
                    }
                    Ordering::Greater => {
                        distinct_from_best = true;
                    }
                }
            }
        }
    }
    if known_count < 2 || !distinct_from_best {
        return false;
    }
    // If nearly all surviving zones tie at the leading bound (e.g. `min == ""`
    // across 90%+ of zones with `WHERE col <> ''`), slicing the file into
    // tiny ranked partitions destroys coalescing without pruning zones.
    best_count * 4 < known_count * 3
}

#[cfg(test)]
mod tests {
    use scandal::compile::ZoneStats;
    use scandal::compile::evidence::ZoneFacts;
    use scandal::format::ZoneRankingHint;
    use scandal::plan::{FieldOrdinal, ValueBound, ZoneBounds, col};
    use scandal::{LowerBound, UpperBound};
    use vortex_array::dtype::{DType, Nullability, StructFields};
    use vortex_array::scalar::Scalar;

    use super::ranking_bounds_discriminate;

    fn string_facts(mins: &[&str], maxs: &[&str]) -> (ZoneFacts, ValueBound) {
        let dtype = DType::Utf8(Nullability::NonNullable);
        let input = col("s")
            .bind(&DType::Struct(
                StructFields::new(["s"].into(), vec![dtype.clone()]),
                Nullability::NonNullable,
            ))
            .unwrap();
        let zones: Vec<_> = mins
            .iter()
            .zip(maxs.iter())
            .map(|(lo, hi)| {
                Some(ZoneStats::from_directional_bounds(
                    Some(LowerBound::Exact(Scalar::from(*lo))),
                    Some(UpperBound::Exact(Scalar::from(*hi))),
                    Some(0),
                    None,
                ))
            })
            .collect();
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 8192,
            row_count: (mins.len() as u64) * 8192,
        };
        let facts = ZoneFacts::column(bounds, input.clone(), zones).unwrap();
        let bound = ValueBound {
            input,
            upper: false,
        };
        (facts, bound)
    }

    #[test]
    fn degenerate_string_zone_bounds_skip_ranked_lowering() {
        let mins = vec![""; 100];
        let maxs = vec!["zzz"; 100];
        let (facts, bound) = string_facts(&mins, &maxs);
        let hint = ZoneRankingHint {
            column: FieldOrdinal(0),
            descending: false,
            nulls_first: false,
        };
        assert!(!ranking_bounds_discriminate(
            &facts,
            &[0..(100 * 8192)],
            &bound,
            hint,
        ));
    }

    #[test]
    fn mostly_tied_leading_string_bound_skips_ranked_lowering() {
        let mut mins = vec![""; 95];
        mins.extend(["a", "b", "c", "d", "e"]);
        let maxs = vec!["zzz"; 100];
        let (facts, bound) = string_facts(&mins, &maxs);
        let hint = ZoneRankingHint {
            column: FieldOrdinal(0),
            descending: false,
            nulls_first: false,
        };
        assert!(!ranking_bounds_discriminate(
            &facts,
            &[0..(100 * 8192)],
            &bound,
            hint,
        ));
    }

    #[test]
    fn discriminative_zone_bounds_use_ranked_lowering() {
        let mins = ["d", "a", "c", "b"];
        let maxs = ["z", "z", "z", "z"];
        let (facts, bound) = string_facts(&mins, &maxs);
        let hint = ZoneRankingHint {
            column: FieldOrdinal(0),
            descending: false,
            nulls_first: false,
        };
        assert!(ranking_bounds_discriminate(
            &facts,
            &[0..(4 * 8192)],
            &bound,
            hint,
        ));
    }

    #[test]
    fn descending_best_zone_unique_uses_ranked_lowering() {
        let mins = ["a", "a", "a"];
        let maxs = ["b", "b", "z"];
        let (facts, bound) = string_facts(&mins, &maxs);
        let hint = ZoneRankingHint {
            column: FieldOrdinal(0),
            descending: true,
            nulls_first: false,
        };
        assert!(ranking_bounds_discriminate(
            &facts,
            &[0..(3 * 8192)],
            &bound,
            hint,
        ));
    }
}
