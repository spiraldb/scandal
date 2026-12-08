//! Sans-IO $K$-way Vortex LSM `Merge` opener (`#[cfg(feature = "merge")]`).

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::FieldPath;
use vortex_array::scalar::PValue;
use vortex_array::stats::{Precision, Stat};
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_session::VortexSession;

use scandal::io::{IoScheduler, ObjectId, ReadTarget};
use scandal::kernel::{CompositeKeySpec, MergePolicy, RowKey, SortOrder, ZoneKeySpan};
use scandal::merge::{Merge, MergeKey, RunZoneSpanDecoder};
use scandal::plan::{ColMask, FieldId, Plan};

use crate::sorted_probe::{VortexSemiJoinZones, VortexZoneMetaSpec};

/// Descriptor for opening a sorted Vortex file run in [`VortexMergeExt::open_vortex_runs`].
#[derive(Clone, Debug)]
pub struct VortexMergeRun {
    pub footer: Footer,
    pub plan: Arc<Plan>,
    pub object_id: ObjectId,
    pub session: VortexSession,
}

/// Extension trait opening a sans-IO $K$-way [`Merge<K>`] over sorted Vortex file runs.
pub trait VortexMergeExt<K: MergeKey>: Sized {
    /// Opens a sans-IO $K$-way `Merge` over sorted Vortex files (`0..K`, oldest -> newest),
    /// coalescing all $K$ `ZonedLayout` statistics-table reads into a single `Priority::Pioneer` wave!
    fn open_vortex_runs(
        vortex_runs: Vec<VortexMergeRun>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl<K: MergeKey> VortexMergeExt<K> for Merge<K> {
    fn open_vortex_runs(
        vortex_runs: Vec<VortexMergeRun>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        type PlainRun<K> = (Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>);
        let plain_runs: Vec<PlainRun<K>> = vortex_runs
            .iter()
            .map(|vr| (Arc::clone(&vr.plan), None))
            .collect();
        let merge = Merge::open_runs(plain_runs, key_col, proj_cols, order, policy, scheduler);

        let mut fetches: Vec<(usize, ReadTarget, RunZoneSpanDecoder<K>)> = Vec::new();
        for (run_idx, vr) in vortex_runs.into_iter().enumerate() {
            let mut parts =
                prepare_vortex_merge_zone_specs(&vr.footer, key_col, vr.object_id, &vr.session)?;
            if parts.is_empty() {
                continue;
            }
            if parts.len() == 1
                && let Some((spec, force_has_nulls)) = parts.pop()
            {
                let target = spec.target;
                let decoder: RunZoneSpanDecoder<K> = Box::new(move |handle, ord| {
                    let mut spans_opt = VortexSemiJoinZones::decode_spec::<K>(&spec, handle, ord)?;
                    if force_has_nulls && let Some(ref mut spans) = spans_opt {
                        for (_, sp) in spans {
                            if let ZoneKeySpan::Bounded { has_nulls, .. } = sp {
                                *has_nulls = true;
                            }
                        }
                    }
                    Ok(spans_opt)
                });
                fetches.push((run_idx, target, decoder));
            } else {
                // Multi-group `ChunkedLayout` of `ZonedLayout` children (e.g. from L1->L2 compaction):
                // accumulate each group's decoded spans in a shared slot and emit the complete
                // ordered run spans once the final group's segment arrives!
                let total_parts = parts.len();
                let acc: Arc<parking_lot::Mutex<MultiSpecAcc<K>>> =
                    Arc::new(parking_lot::Mutex::new(MultiSpecAcc {
                        slots: (0..total_parts).map(|_| None).collect(),
                        remaining: total_parts,
                    }));
                for (part_idx, (spec, force_has_nulls)) in parts.into_iter().enumerate() {
                    let target = spec.target;
                    let acc_ref = Arc::clone(&acc);
                    let decoder: RunZoneSpanDecoder<K> = Box::new(move |handle, ord| {
                        let mut spans_opt =
                            VortexSemiJoinZones::decode_spec::<K>(&spec, handle, ord)?;
                        if force_has_nulls && let Some(ref mut spans) = spans_opt {
                            for (_, sp) in spans {
                                if let ZoneKeySpan::Bounded { has_nulls, .. } = sp {
                                    *has_nulls = true;
                                }
                            }
                        }
                        let mut g = acc_ref.lock();
                        if g.slots[part_idx].is_none() {
                            g.remaining = g.remaining.saturating_sub(1);
                        }
                        g.slots[part_idx] = Some(spans_opt);
                        if g.remaining == 0 {
                            let mut combined = Vec::new();
                            for slot in &mut g.slots {
                                let Some(Some(mut part_vec)) = slot.take() else {
                                    return Ok(None);
                                };
                                combined.append(&mut part_vec);
                            }
                            Ok(Some(combined))
                        } else {
                            Ok(None)
                        }
                    });
                    fetches.push((run_idx, target, decoder));
                }
            }
        }
        Ok(merge.with_pending_zone_fetches(fetches))
    }
}

/// Extension trait opening a sans-IO $K$-way [`Merge<RowKey>`] over sorted Vortex file runs ordered
/// by a multi-column (or complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
pub trait VortexCompositeMergeExt: Sized {
    /// Opens a sans-IO $K$-way `Merge<RowKey>` over sorted Vortex files (`0..K`, oldest -> newest)
    /// ordered by `key_spec`, coalescing all $K$ leading-column `ZonedLayout` statistics-table reads
    /// into a single `Priority::Pioneer` wave for sound zero-decode `PassthroughZone` emission!
    fn open_vortex_composite_runs(
        vortex_runs: Vec<VortexMergeRun>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl VortexCompositeMergeExt for Merge<RowKey> {
    fn open_vortex_composite_runs(
        vortex_runs: Vec<VortexMergeRun>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        type PlainRun = (Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<RowKey>)>>);
        let leading_col = key_spec.leading().field;
        let plain_runs: Vec<PlainRun> = vortex_runs
            .iter()
            .map(|vr| (Arc::clone(&vr.plan), None))
            .collect();
        let merge =
            Merge::open_composite_runs(plain_runs, key_spec.clone(), proj_cols, policy, scheduler);

        let mut fetches: Vec<(usize, ReadTarget, RunZoneSpanDecoder<RowKey>)> = Vec::new();
        for (run_idx, vr) in vortex_runs.into_iter().enumerate() {
            let mut parts = prepare_vortex_merge_zone_specs(
                &vr.footer,
                leading_col,
                vr.object_id,
                &vr.session,
            )?;
            if parts.is_empty() {
                continue;
            }
            if parts.len() == 1
                && let Some((spec, force_has_nulls)) = parts.pop()
            {
                let target = spec.target;
                let ks = key_spec.clone();
                let decoder: RunZoneSpanDecoder<RowKey> = Box::new(move |handle, _ord| {
                    let mut spans_opt =
                        VortexSemiJoinZones::decode_composite_leading_spec(&spec, handle, &ks)?;
                    if force_has_nulls && let Some(ref mut spans) = spans_opt {
                        for (_, sp) in spans {
                            if let ZoneKeySpan::Bounded { has_nulls, .. } = sp {
                                *has_nulls = true;
                            }
                        }
                    }
                    Ok(spans_opt)
                });
                fetches.push((run_idx, target, decoder));
            } else {
                let total_parts = parts.len();
                let acc: Arc<parking_lot::Mutex<MultiSpecAcc<RowKey>>> =
                    Arc::new(parking_lot::Mutex::new(MultiSpecAcc {
                        slots: (0..total_parts).map(|_| None).collect(),
                        remaining: total_parts,
                    }));
                for (part_idx, (spec, force_has_nulls)) in parts.into_iter().enumerate() {
                    let target = spec.target;
                    let acc_ref = Arc::clone(&acc);
                    let ks = key_spec.clone();
                    let decoder: RunZoneSpanDecoder<RowKey> = Box::new(move |handle, _ord| {
                        let mut spans_opt =
                            VortexSemiJoinZones::decode_composite_leading_spec(&spec, handle, &ks)?;
                        if force_has_nulls && let Some(ref mut spans) = spans_opt {
                            for (_, sp) in spans {
                                if let ZoneKeySpan::Bounded { has_nulls, .. } = sp {
                                    *has_nulls = true;
                                }
                            }
                        }
                        let mut g = acc_ref.lock();
                        if g.slots[part_idx].is_none() {
                            g.remaining = g.remaining.saturating_sub(1);
                        }
                        g.slots[part_idx] = Some(spans_opt);
                        if g.remaining == 0 {
                            let mut combined = Vec::new();
                            for slot in &mut g.slots {
                                let Some(Some(mut part_vec)) = slot.take() else {
                                    return Ok(None);
                                };
                                combined.append(&mut part_vec);
                            }
                            Ok(Some(combined))
                        } else {
                            Ok(None)
                        }
                    });
                    fetches.push((run_idx, target, decoder));
                }
            }
        }
        Ok(merge.with_pending_zone_fetches(fetches))
    }
}

type DecodedSpanOpt<K> = Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>;

struct MultiSpecAcc<K> {
    slots: Vec<Option<DecodedSpanOpt<K>>>,
    remaining: usize,
}

fn prepare_vortex_merge_zone_specs(
    footer: &Footer,
    key_col: FieldId,
    object_id: ObjectId,
    session: &VortexSession,
) -> VortexResult<Vec<(VortexZoneMetaSpec, bool)>> {
    let Some(specs) = VortexSemiJoinZones::resolve_specs(footer, key_col, object_id, session)?
    else {
        return Ok(Vec::new());
    };
    let root = footer.layout();
    let field_layout = if root.dtype().is_struct() {
        let Some(fl) = root.slot(key_col.0 + 1)? else {
            return Ok(Vec::new());
        };
        fl
    } else {
        Arc::clone(root)
    };

    let file_proven_zero_nulls = if !field_layout.dtype().is_nullable() {
        true
    } else if let Some(fs) = footer.statistics() {
        let fpath = if let Some(sf) = root.dtype().as_struct_fields_opt()
            && let Some(fname) = sf.field_name(key_col.0)
        {
            Some(FieldPath::from_name(fname.clone()))
        } else if key_col.0 == 0 {
            Some(FieldPath::root())
        } else {
            None
        };
        fpath
            .and_then(|p| fs.get_by_path(&p))
            .zip(Stat::NullCount.aggregate_fn())
            .is_some_and(|((agg_st, _), nc_fn)| match agg_st.get(&nc_fn) {
                Precision::Exact(sc) => sc
                    .as_primitive_opt()
                    .and_then(|ps| ps.pvalue())
                    .is_some_and(|pv| {
                        matches!(
                            pv,
                            PValue::U64(0) | PValue::U32(0) | PValue::I64(0) | PValue::I32(0)
                        )
                    }),
                _ => false,
            })
    } else {
        false
    };

    let mut out = Vec::with_capacity(specs.len());
    for spec in specs {
        let has_zone_nc_col = spec
            .stats_layout
            .dtype()
            .as_struct_fields_opt()
            .is_some_and(|sf| {
                (0..sf.nfields()).any(|i| {
                    sf.field_name(i).is_some_and(|n| {
                        let s = n.as_ref();
                        s == Stat::NullCount.name() || s.contains("null_count")
                    })
                })
            });
        let force_has_nulls =
            field_layout.dtype().is_nullable() && !has_zone_nc_col && !file_proven_zero_nulls;
        out.push((spec, force_has_nulls));
    }
    Ok(out)
}
