//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::sync::Arc;

use crate::expr::DynamicValue;
use arrow_schema::SortOptions;
use datafusion::common::{DataFusionError, Result as DFResult};
use rustc_hash::FxHashSet;
use scandal::compile::Blueprint;
use scandal::io::{IoIntent, IoRequest, IoScheduler, IoScope, ObjectId, ObjectIdentity};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, ColMask, Field, FieldId, FieldMask,
    FieldMaskOps, IoCx, LeafNode, NumericalAggregateOpts, Plan, ReadBuffers, RowSet, ScanQuery,
    SeekGranularity, ZoneMask,
};
use scandal_parquet::{ParquetLazyFileNode, ParquetMetadataLoader, ParquetPlanBuilder};
use scandal_tokio::SharedIoPump;
use scandal_vortex::{DEFAULT_VORTEX_MORSEL_ROWS, VortexLazyTableFile, VortexPlanBuilder};
use vortex_array::aggregate_fn::fns::{max::Max, min::Min, null_count::NullCount};
use vortex_array::dtype::DType;
use vortex_array::scalar::{PValue, Scalar};
use vortex_error::{VortexResult, vortex_err};
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_session::VortexSession;

use crate::provider::{ScandalFormat, drive_with_pump, vortex_to_df_err};

// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].

use super::*;

pub(crate) fn infer_plan_dtype(plan: &Plan) -> VortexResult<DType> {
    match plan {
        Plan::Leaf(l) => Ok(l.dtype().clone()),
        Plan::Struct { fields, .. } => Ok(fields.dtype().clone()),
        Plan::Concat { dtype, .. } => Ok(dtype.clone()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => infer_plan_dtype(data),
        Plan::Dict { values, .. } => infer_plan_dtype(values),
        Plan::Nested(node) => Ok(node.dtype().clone()),
        Plan::Sequence(seq) => Ok(seq.dtype().clone()),
        Plan::List { dtype, .. } => Ok(dtype.clone()),
        Plan::Lazy(_) => Err(vortex_err!("Plan::Lazy has no synchronous DType")),
        Plan::Empty { dtype } => Ok(dtype.clone()),
    }
}

pub(super) fn flatten_multi_file_morsels(
    file_plans: Vec<Arc<Plan>>,
    interleave_across_files: bool,
) -> Vec<Arc<Plan>> {
    let mut per_file: Vec<Vec<Arc<Plan>>> = Vec::with_capacity(file_plans.len());
    let mut total_morsels = 0usize;
    let mut max_morsels = 0usize;
    for fp in file_plans {
        let morsels = match fp.as_ref() {
            Plan::Concat { children, .. } if !children.is_empty() => children.clone(),
            _ => vec![fp],
        };
        total_morsels += morsels.len();
        max_morsels = max_morsels.max(morsels.len());
        per_file.push(morsels);
    }
    let mut out = Vec::with_capacity(total_morsels);
    if interleave_across_files {
        for m in 0..max_morsels {
            for morsels in &per_file {
                if let Some(child) = morsels.get(m) {
                    out.push(Arc::clone(child));
                }
            }
        }
    } else {
        for morsels in per_file {
            out.extend(morsels);
        }
    }
    out
}

pub(super) fn announce_generic_plan_reads(
    plan: &Plan,
    cols: &ColMask,
    scheduler: &IoScheduler,
    session: &mut scandal::io::IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    stage_generic_plan_reads(plan, cols, IoIntent::Announce, scheduler, session, scope)
}

pub(super) fn stage_generic_plan_reads(
    plan: &Plan,
    cols: &ColMask,
    intent: IoIntent,
    scheduler: &IoScheduler,
    session: &mut scandal::io::IoSession,
    scope: &IoScope,
) -> VortexResult<usize> {
    let mut reqs = Vec::new();
    collect_generic_plan_targets(plan, cols, &mut reqs)?;
    if reqs.is_empty() {
        return Ok(0);
    }
    let mut seen = FxHashSet::default();
    let mut staged = 0usize;
    for req in reqs {
        if seen.insert(req.target) {
            let _ = session.submit(req.target, intent);
            staged += 1;
        }
    }
    scheduler.flush(session, Some(scope));
    Ok(staged)
}

pub(super) fn collect_generic_plan_targets(
    plan: &Plan,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    let masks = infer_plan_dtype(plan)
        .ok()
        .map_or_else(|| vec![FieldMask::All], |dt| cols.to_field_masks(&dt));
    collect_generic_plan_targets_masks(plan, &masks, out)
}

pub(super) fn collect_generic_plan_targets_masks(
    plan: &Plan,
    masks: &[FieldMask],
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let n = leaf.row_count();
            if n > 0 {
                leaf.reads(&RowSet::from_range(0..n), out);
            }
            Ok(())
        }
        Plan::Sequence(_) => Ok(()),
        Plan::List {
            offsets,
            elements,
            validity,
            ..
        } => {
            collect_generic_plan_targets_masks(offsets, &[FieldMask::All], out)?;
            if let Some(val) = validity {
                collect_generic_plan_targets_masks(val, &[FieldMask::All], out)?;
            }
            let elem_masks = if masks.is_empty() || masks.iter().any(FieldMask::matches_all) {
                vec![FieldMask::All]
            } else {
                let stepped = FieldMaskOps::step(masks, &Field::ElementType);
                if stepped.is_empty() {
                    vec![FieldMask::All]
                } else {
                    stepped
                }
            };
            collect_generic_plan_targets_masks(elements, &elem_masks, out)
        }
        Plan::Dict { codes, values, .. } => {
            collect_generic_plan_targets_masks(values, &[FieldMask::All], out)?;
            collect_generic_plan_targets_masks(codes, &[FieldMask::All], out)
        }
        Plan::Struct { fields, .. } => {
            if fields.dtype().is_nullable()
                && let Some(val_plan) = fields.validity()?
            {
                collect_generic_plan_targets_masks(&val_plan, &[FieldMask::All], out)?;
            }
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = sf_opt.and_then(|sf| sf.field_name(idx)).map_or_else(
                    || vec![FieldMask::All],
                    |fname| FieldMaskOps::step(masks, &Field::Name(fname.clone())),
                );
                collect_generic_plan_targets_masks(&child, &sub_masks, out)?;
            }
            Ok(())
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_generic_plan_targets_masks(child, masks, out)?;
            }
            Ok(())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_generic_plan_targets_masks(data, masks, out)
        }
        Plan::Nested(_) | Plan::Lazy(_) | Plan::Empty { .. } => Ok(()),
    }
}

#[derive(Debug)]
pub(crate) struct UnreachableVortexSegSource;

impl SegmentSource for UnreachableVortexSegSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        Box::pin(async move { vortex_error::vortex_bail!("Unreachable SegmentSource for {id:?}") })
    }
}

#[derive(Debug)]
pub(super) struct EmptyVortexLeaf {
    pub(super) dtype: DType,
}

impl LeafNode for EmptyVortexLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut scandal::plan::EvalCx<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_array::Canonical::try_empty(&self.dtype).map(vortex_array::IntoArray::into_array)
    }
}

pub(super) fn scalar_to_u64_opt(s: &Scalar) -> Option<u64> {
    let prim = s.as_primitive_opt()?;
    match prim.pvalue()? {
        PValue::U8(v) => Some(u64::from(v)),
        PValue::U16(v) => Some(u64::from(v)),
        PValue::U32(v) => Some(u64::from(v)),
        PValue::U64(v) => Some(v),
        PValue::I8(v) => u64::try_from(v).ok(),
        PValue::I16(v) => u64::try_from(v).ok(),
        PValue::I32(v) => u64::try_from(v).ok(),
        PValue::I64(v) => u64::try_from(v).ok(),
        _ => None,
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) async fn expand_single_lazy_file(
    format: ScandalFormat,
    object_id: ObjectId,
    object_identity: ObjectIdentity,
    file_len: Option<u64>,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
    session: &VortexSession,
    blueprint: &Arc<Blueprint>,
    open_cols: &ColMask,
    zone_cols: &[FieldId],
    extra_dict_cols: &[FieldId],
    scan_query: Option<Arc<ScanQuery>>,
    cfg_morsel: Option<u64>,
    one_zone: bool,
    is_cloud_coalesced: bool,
    fallback_dtype: &DType,
) -> DFResult<Arc<Plan>> {
    let io_scope = scheduler.scope();
    let mut io_session = scheduler.session(&io_scope);
    let mut io_cx = IoCx::new(scheduler, &mut io_session, Some(&io_scope));
    match format {
        ScandalFormat::Parquet => {
            let len = file_len.unwrap_or(0);
            if zone_cols.is_empty()
                && extra_dict_cols.is_empty()
                && !one_zone
                && cfg_morsel.is_none()
                && !is_cloud_coalesced
            {
                let loader = ParquetMetadataLoader::new(object_id, len);
                let lazy_node = Plan::Lazy(Arc::new(
                    ParquetLazyFileNode::new(
                        loader,
                        1,
                        fallback_dtype.clone(),
                        Arc::from(blueprint.conjuncts.as_slice()),
                        session.clone(),
                    )
                    .with_object_identity(object_identity),
                ));
                let Plan::Lazy(ref node) = lazy_node else {
                    return Err(DataFusionError::Internal("expected Plan::Lazy".to_string()));
                };
                let open_masks = open_cols.to_field_masks(fallback_dtype);
                let open_query = ScanQuery::from_field_masks(open_masks);
                drive_with_pump(node.expand(&open_query, &mut io_cx), pump)
                    .await
                    .map_err(vortex_to_df_err)
            } else {
                let mut builder = ParquetPlanBuilder::new(session.clone(), object_id)
                    .with_object_identity(object_identity)
                    .with_projected_cols(open_cols.clone())
                    .with_dict_pushdown_cols(scandal_parquet::format::dict_pushdown_cols(
                        &blueprint.conjuncts,
                        extra_dict_cols,
                    ));
                if one_zone {
                    builder = builder.with_target_morsel_rows(Some(1));
                } else if let Some(rows) = cfg_morsel {
                    builder = builder.with_target_morsel_rows(Some(rows));
                } else if is_cloud_coalesced {
                    builder = builder.with_target_morsel_rows(None);
                }
                drive_with_pump(
                    builder.open_pruned(len, open_cols, &blueprint.conjuncts, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)
            }
        }
        ScandalFormat::Vortex => {
            let target_rows = match cfg_morsel {
                Some(rows) => Some(rows),
                None if is_cloud_coalesced => None,
                None => Some(DEFAULT_VORTEX_MORSEL_ROWS),
            };
            if zone_cols.is_empty()
                && scan_query.is_none()
                && blueprint.conjuncts.is_empty()
                && !one_zone
            {
                let qp = Arc::new(
                    scandal_vortex::VortexQueryPlan::compile_project_with_session(
                        None,
                        vortex_expr::root()
                            .bind(fallback_dtype)
                            .map_err(vortex_to_df_err)?,
                        fallback_dtype,
                        session,
                    ),
                );
                let lazy_node = Plan::Lazy(Arc::new(
                    VortexLazyTableFile::new(
                        object_id,
                        fallback_dtype.clone(),
                        session.clone(),
                        qp,
                    )
                    .with_object_identity(object_identity),
                ));
                let Plan::Lazy(ref node) = lazy_node else {
                    return Err(DataFusionError::Internal("expected Plan::Lazy".to_string()));
                };
                let open_masks = open_cols.to_field_masks(fallback_dtype);
                let open_query = ScanQuery::from_field_masks(open_masks);
                drive_with_pump(node.expand(&open_query, &mut io_cx), pump)
                    .await
                    .map_err(vortex_to_df_err)
            } else {
                let builder = VortexPlanBuilder::new(session.clone(), object_id)
                    .with_object_identity(object_identity.clone())
                    .with_target_morsel_rows(target_rows)
                    .with_scan_query(scan_query.clone());
                let (footer, static_plan) = drive_with_pump(
                    builder.open_pruned_sans_io(file_len, &blueprint.conjuncts, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)?;
                if (zone_cols.is_empty() && !one_zone) || static_plan.row_count() == 0 {
                    return Ok(static_plan);
                }
                let params = VortexScanParams {
                    static_conjuncts: &blueprint.conjuncts,
                    open_conjuncts: &blueprint.conjuncts,
                    has_open_dynamic_conjuncts: false,
                    dynamic_zone_cols: zone_cols,
                    scan_query,
                    target_morsel_rows: target_rows,
                    prefer_natural_chunks: cfg_morsel.is_none(),
                    one_zone_per_morsel: one_zone,
                    exact_morsels: false,
                    expected_workers: 0,
                };
                let file = VortexFileMetadata::from_footer(footer, session.clone());
                let (plan, _) = drive_with_pump(
                    file.plan_dynamic_zones(object_id, &params, &mut io_cx),
                    pump,
                )
                .await
                .map_err(vortex_to_df_err)?;
                Ok(plan)
            }
        }
        other => Err(DataFusionError::Plan(format!(
            "Unsupported lazy file format: {other:?}"
        ))),
    }
}

#[derive(Clone, Debug)]
enum TopKZoneBound {
    Known(DynamicValue),
    Float(f64),
    AllNull,
}

fn cmp_topk_zone_bound(
    a: &TopKZoneBound,
    b: &TopKZoneBound,
    opts: SortOptions,
) -> std::cmp::Ordering {
    match (a, b) {
        (TopKZoneBound::AllNull, TopKZoneBound::AllNull) => std::cmp::Ordering::Equal,
        // Under NULLS LAST (`!opts.nulls_first`), proven all-NULL zones belong strictly after
        // every zone containing non-null candidates!
        (TopKZoneBound::AllNull, _) => {
            if opts.nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (_, TopKZoneBound::AllNull) => {
            if opts.nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (TopKZoneBound::Float(fa), TopKZoneBound::Float(fb)) => {
            let cmp = fa.total_cmp(fb);
            if opts.descending { cmp.reverse() } else { cmp }
        }
        (TopKZoneBound::Known(va), TopKZoneBound::Known(vb)) => {
            let cmp = va
                .partial_cmp_value(vb)
                .unwrap_or(std::cmp::Ordering::Equal);
            if opts.descending { cmp.reverse() } else { cmp }
        }
        _ => std::cmp::Ordering::Equal,
    }
}

fn topk_bound_from_scalar(sc: &Scalar) -> Option<TopKZoneBound> {
    if sc.is_null() {
        return Some(TopKZoneBound::AllNull);
    }
    let storage = sc
        .as_extension_opt()
        .map(|e| e.to_storage_scalar())
        .unwrap_or_else(|| sc.clone());
    if storage.dtype().is_float()
        && let Some(p) = storage.as_primitive_opt()
        && let Some(v) = p.as_::<f64>()
    {
        return Some(TopKZoneBound::Float(v));
    }
    DynamicValue::from_scalar(&storage).map(TopKZoneBound::Known)
}

pub(super) async fn reorder_plan_zones_for_topk(
    plan: Arc<Plan>,
    sort_col: FieldId,
    opts: SortOptions,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<SharedIoPump>,
) -> Arc<Plan> {
    fn collect_leaf_plans(p: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
        match p.as_ref() {
            Plan::Concat { children, .. } => {
                for c in children {
                    collect_leaf_plans(c, out);
                }
            }
            Plan::Sequence(seq) => {
                for idx in 0..seq.len() {
                    if let Ok(child) = seq.materialize(idx, None) {
                        collect_leaf_plans(&child, out);
                    }
                }
            }
            _ => out.push(Arc::clone(p)),
        }
    }

    let mut units = Vec::new();
    collect_leaf_plans(&plan, &mut units);
    if units.len() <= 1 {
        return plan;
    }

    let scope = scheduler.scope();
    let mut sess = scheduler.session(&scope);
    let mut io_cx = IoCx::new(scheduler, &mut sess, Some(&scope));

    let root_dtype = infer_plan_dtype(&plan).unwrap_or(DType::Null);
    let bound_fn = if opts.descending {
        Max.bind(NumericalAggregateOpts::default())
    } else {
        Min.bind(NumericalAggregateOpts::default())
    };
    let cached_bound_req = AggRequest::top_field(&root_dtype, sort_col, bound_fn.clone()).ok();
    let sort_col_nullable = root_dtype
        .as_struct_fields_opt()
        .and_then(|sf| sf.field_by_index(sort_col.0))
        .is_none_or(|dt| dt.is_nullable());
    let cached_nc_req = (opts.nulls_first && sort_col_nullable)
        .then(|| {
            AggRequest::top_field(&root_dtype, sort_col, NullCount.bind(AggregateEmptyOptions)).ok()
        })
        .flatten();

    let mut keyed: Vec<(Option<TopKZoneBound>, bool, usize, Arc<Plan>)> =
        Vec::with_capacity(units.len());
    for (orig_idx, unit) in units.into_iter().enumerate() {
        let mut extreme: Option<TopKZoneBound> = None;
        let mut may_have_null = false;
        if let Plan::Indexed { data, evidence } = unit.as_ref() {
            let nzones = evidence.zone_bounds().len();
            if nzones > 0 {
                let mask = ZoneMask {
                    live: vec![true; nzones],
                };
                let unit_dtype_opt = (cached_bound_req.is_none()
                    || (opts.nulls_first && sort_col_nullable && cached_nc_req.is_none()))
                .then(|| infer_plan_dtype(data).unwrap_or(DType::Null));
                let bound_req_owned = if cached_bound_req.is_some() {
                    None
                } else {
                    unit_dtype_opt
                        .as_ref()
                        .and_then(|dt| AggRequest::top_field(dt, sort_col, bound_fn.clone()).ok())
                };
                if let Some(req) = cached_bound_req.as_ref().or(bound_req_owned.as_ref()) {
                    let mut fut = evidence.eval_aggregate(req, &mask, &mut io_cx);
                    let first_poll = {
                        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                        fut.as_mut().poll(&mut cx)
                    };
                    let partials_res = match first_poll {
                        std::task::Poll::Ready(res) => res,
                        std::task::Poll::Pending => drive_with_pump(fut, pump).await,
                    };
                    if let Ok(partials) = partials_res {
                        let mut all_zones_known = partials.len() == nzones;
                        for part_opt in partials {
                            let Some(sc) = part_opt else {
                                all_zones_known = false;
                                break;
                            };
                            let Some(cand) = topk_bound_from_scalar(&sc) else {
                                all_zones_known = false;
                                break;
                            };
                            extreme = Some(match extreme {
                                None => cand,
                                Some(cur) => {
                                    if cmp_topk_zone_bound(&cand, &cur, opts)
                                        == std::cmp::Ordering::Less
                                    {
                                        cand
                                    } else {
                                        cur
                                    }
                                }
                            });
                        }
                        if !all_zones_known {
                            extreme = None;
                        }
                    }
                }
                if opts.nulls_first && sort_col_nullable {
                    let nc_req_owned = if cached_nc_req.is_some() {
                        None
                    } else {
                        unit_dtype_opt.as_ref().and_then(|dt| {
                            AggRequest::top_field(
                                dt,
                                sort_col,
                                NullCount.bind(AggregateEmptyOptions),
                            )
                            .ok()
                        })
                    };
                    if let Some(nc_req) = cached_nc_req.as_ref().or(nc_req_owned.as_ref()) {
                        let mut fut = evidence.eval_aggregate(nc_req, &mask, &mut io_cx);
                        let first_poll = {
                            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                            fut.as_mut().poll(&mut cx)
                        };
                        let cnts_res = match first_poll {
                            std::task::Poll::Ready(res) => res,
                            std::task::Poll::Pending => drive_with_pump(fut, pump).await,
                        };
                        if let Ok(cnts) = cnts_res {
                            for cs in &cnts {
                                match cs {
                                    Some(sc) => {
                                        if scalar_to_u64_opt(sc) != Some(0) {
                                            may_have_null = true;
                                        }
                                    }
                                    None => may_have_null = true,
                                }
                            }
                        } else {
                            may_have_null = true;
                        }
                    } else {
                        may_have_null = true;
                    }
                }
            }
        }
        keyed.push((extreme, may_have_null, orig_idx, unit));
    }

    keyed.sort_by(|a, b| {
        if opts.nulls_first && a.1 != b.1 {
            return if a.1 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
        }
        match (&a.0, &b.0) {
            // Zones with unknown bounds must come first so we never skip potential TopK winners!
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (None, None) => a.2.cmp(&b.2),
            (Some(va), Some(vb)) => cmp_topk_zone_bound(va, vb, opts).then_with(|| a.2.cmp(&b.2)),
        }
    });

    let sorted_children: Vec<Arc<Plan>> = keyed.into_iter().map(|(_, _, _, u)| u).collect();
    let total_rows: u64 = sorted_children.iter().map(|c| c.row_count()).sum();
    let dtype = infer_plan_dtype(&plan).unwrap_or(DType::Null);
    Arc::new(Plan::Concat {
        row_count: total_rows,
        dtype,
        children: sorted_children,
    })
}
