//! `ListLowerer` and `ListViewLowerer` lowering Vortex `List` (`vortex.list`) and
//! `ListView` (`vortex.listview`) layouts into `scandal::Plan`.

use std::future::poll_fn;
use vortex_array::arrays::bool::BoolArrayExt;
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;

use futures::future::BoxFuture;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    BoolArray, ChunkedArray, DictArray, ListArray, ListViewArray, PrimitiveArray, StructArray,
};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_layout::{LayoutId, LayoutRef};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::io::{
    IoRequest, MemoryPlacement, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::kernel::{ObjectLatencyProfile, RowSet};
use scandal::morsel::{CanonicalSlots, ColumnCache};
use scandal::plan::{EvalCx, Field, FieldMask, FieldMaskOps, IoCx, NestedNode, Plan, ReadBuffers};

use super::registry::{VortexLayoutLowerer, VortexLowerCx};

/// `VortexLayoutLowerer` for Vortex `ListLayout` (`vortex.list`).
#[derive(Debug, Default)]
pub struct ListLowerer;

impl VortexLayoutLowerer for ListLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::list()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_list_layout(layout, cx)
    }
}

/// `VortexLayoutLowerer` for `"vortex.listview"` layouts (`[elements, offsets, sizes, validity?]`).
///
/// Lowers `"vortex.listview"` into [`Plan::Nested`] backed by [`VortexListViewNestedNode`] so
/// out-of-order, overlapping, zero-length, and nullable views over `N`-length `offsets` and
/// `sizes` buffers decode with exact `ListViewArray` semantics instead of corrupting boundaries
/// under `Plan::List`'s `N + 1` monotonic-offset contract.
#[derive(Debug, Default)]
pub struct ListViewLowerer;

impl VortexLayoutLowerer for ListViewLowerer {
    fn id(&self) -> LayoutId {
        crate::layout_ids::listview()
    }

    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
        lower_listview_layout(layout, cx)
    }
}

fn lower_list_layout(layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
    let full_rows = layout.row_count();
    let window = cx
        .row_window()
        .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
        .unwrap_or(0..full_rows);
    let row_count = window.end.saturating_sub(window.start);

    let Some(elements_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
        vortex_bail!("ListLayout missing elements child slot 0");
    };
    let Some(offsets_layout) = cx.shared_state().get_or_try_slot(layout, 1)? else {
        vortex_bail!("ListLayout missing offsets child slot 1");
    };
    let validity_layout = cx.shared_state().get_or_try_slot(layout, 2)?;

    let offsets_window = if row_count == 0 {
        0..0
    } else {
        window.start..(window.end + 1)
    };
    let child_cx = cx
        .with_row_window(None)
        .with_partitioned_struct()
        .with_skip_zone_evidence(true)
        .with_uses_zone_aggregates(false)
        .with_scan_query(None)
        .with_object_identity(None);
    let offsets = child_cx
        .with_row_window(Some(offsets_window))
        .lower(&offsets_layout)?;
    // Elements live in element-row space `0..elements_layout.row_count()`, NOT parent row space!
    // Element-level aggregate pushdown (`ListSum -> Sum`) is sound ONLY on non-nullable `vortex.list`
    // covering all outer list rows (`0..full_rows`, either unsplit or via an exhaustive disjoint
    // morsel split where every element in `0..elements_layout.row_count()` is visited once across
    // morsels). Partial external `row_range`s, `SelectionDeletes`, `ListView`, or nullable lists
    // suppress element-level aggregate pushdown.
    let covers_all_list_rows =
        (window.start == 0 && window.end == full_rows) || cx.is_exhaustive_morsel_split();
    let allow_elem_agg_pushdown = !layout.dtype().is_nullable() && covers_all_list_rows;
    let elem_scan_query = cx.scan_query().map(|req| {
        Arc::new(
            req.narrow_list_elements_for_layout(elements_layout.dtype(), allow_elem_agg_pushdown),
        )
    });
    let elem_uses_zone_aggs = cx.uses_zone_aggregates() && allow_elem_agg_pushdown;
    // Do NOT unconditionally pin flat `ListLayout::elements` into `DecodedSegmentCache::pinned`:
    // multi-megabyte list element segments belong in the bounded evictable transient tier!
    let elements = cx
        .shared_state()
        .get_or_try_insert_list_elements_with_query(
            &elements_layout,
            cx.object_id(),
            elem_scan_query.as_ref(),
            || {
                let elem_cx = child_cx
                    .with_row_window(None)
                    .with_exhaustive_morsel_split(false)
                    .with_skip_zone_evidence(cx.skip_zone_evidence_override())
                    .with_uses_zone_aggregates(elem_uses_zone_aggs)
                    .with_in_list_elements()
                    .with_scan_query(elem_scan_query.clone());
                elem_cx.lower(&elements_layout)
            },
        )?;
    let validity = match validity_layout {
        Some(v_layout) => Some(child_cx.with_row_window(Some(window)).lower(&v_layout)?),
        None => None,
    };

    Ok(Arc::new(Plan::List {
        row_count,
        dtype: layout.dtype().clone(),
        offsets,
        elements,
        validity,
    }))
}

fn lower_listview_layout(layout: &LayoutRef, cx: &VortexLowerCx<'_>) -> VortexResult<Arc<Plan>> {
    vortex_ensure!(
        matches!(layout.dtype(), DType::List(..)),
        "vortex.listview layout requires DType::List, got {}",
        layout.dtype()
    );
    let full_rows = layout.row_count();
    let window = cx
        .row_window()
        .map(|w| w.start.min(full_rows)..w.end.min(full_rows))
        .unwrap_or(0..full_rows);
    let row_count = window.end.saturating_sub(window.start);

    let Some(elements_layout) = cx.shared_state().get_or_try_slot(layout, 0)? else {
        vortex_bail!("ListViewLayout missing elements child slot 0");
    };
    let Some(offsets_layout) = cx.shared_state().get_or_try_slot(layout, 1)? else {
        vortex_bail!("ListViewLayout missing offsets child slot 1");
    };
    let Some(sizes_layout) = cx.shared_state().get_or_try_slot(layout, 2)? else {
        vortex_bail!("ListViewLayout missing sizes child slot 2");
    };
    let validity_layout = if layout.dtype().is_nullable() {
        cx.shared_state().get_or_try_slot(layout, 3)?
    } else {
        None
    };

    let child_cx = cx
        .with_row_window(None)
        .with_partitioned_struct()
        .with_skip_zone_evidence(true)
        .with_uses_zone_aggregates(false)
        .with_scan_query(None)
        .with_object_identity(None);

    let offsets = child_cx
        .with_row_window(Some(window.clone()))
        .lower(&offsets_layout)?;
    let sizes = child_cx
        .with_row_window(Some(window.clone()))
        .lower(&sizes_layout)?;
    let validity = match validity_layout {
        Some(v_layout) => Some(child_cx.with_row_window(Some(window)).lower(&v_layout)?),
        None => None,
    };

    // `ListView` views may overlap, skip elements, or appear out-of-order, so element-level
    // aggregate pushdown is always disabled (`allow_elem_agg_pushdown = false`).
    let elem_scan_query = cx
        .scan_query()
        .map(|req| Arc::new(req.narrow_list_elements_for_layout(elements_layout.dtype(), false)));
    let elements = cx
        .shared_state()
        .get_or_try_insert_list_elements_with_query(
            &elements_layout,
            cx.object_id(),
            elem_scan_query.as_ref(),
            || {
                let elem_cx = child_cx
                    .with_row_window(None)
                    .with_exhaustive_morsel_split(false)
                    .with_skip_zone_evidence(cx.skip_zone_evidence_override())
                    .with_uses_zone_aggregates(false)
                    .with_in_list_elements()
                    .with_scan_query(elem_scan_query.clone());
                elem_cx.lower(&elements_layout)
            },
        )?;

    let node = VortexListViewNestedNode {
        row_count,
        dtype: layout.dtype().clone(),
        elements,
        offsets,
        sizes,
        validity,
        session: cx.session().clone(),
    };
    Ok(Arc::new(Plan::Nested(Arc::new(node))))
}

/// Sans-IO [`NestedNode`] executing a Vortex `"vortex.listview"` layout (`[elements, offsets, sizes, validity?]`).
///
/// Decodes only the active parent rows from `offsets`, `sizes`, and `validity`, unions the valid
/// `[offset .. offset + size)` spans into coalesced element runs so unread gaps and garbage ranges
/// under null rows are never fetched, and constructs a validated [`ListViewArray`] preserving
/// out-of-order and overlapping views.
#[derive(Debug)]
pub struct VortexListViewNestedNode {
    row_count: u64,
    dtype: DType,
    elements: Arc<Plan>,
    offsets: Arc<Plan>,
    sizes: Arc<Plan>,
    validity: Option<Arc<Plan>>,
    session: VortexSession,
}

impl NestedNode for VortexListViewNestedNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        rows: &RowSet,
        masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let rows = rows.intersect(&RowSet::from_range(0..self.row_count));
        let masks_owned = masks.to_vec();
        let elem_masks = step_element_masks(masks);
        let scheduler = Arc::clone(io.scheduler());
        let late_mat_gate = io.late_mat_gate();
        Box::pin(async move {
            let projected_dtype = FieldMaskOps::project_dtype(&self.dtype, &masks_owned);
            let DType::List(elem_dtype, nullability) = &projected_dtype else {
                vortex_bail!(
                    "VortexListViewNestedNode expected projected DType::List, got {projected_dtype}"
                );
            };
            if rows.is_empty() {
                return Canonical::try_empty(&projected_dtype).map(IntoArray::into_array);
            }

            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            sub_io.set_late_mat_gate(late_mat_gate);

            let all_masks = [FieldMask::All];
            // Batch Wave-1 reads (`offsets` + `sizes` + `validity`) into ONE `ReadBatch` wave
            // instead of 3 sequential RTTs, and speculatively include `elements` in the same
            // Wave-1 batch when the active `LateMatCostGate` approves on high-RTT storage.
            let mut wave1_reqs = Vec::new();
            collect_subplan_leaf_reads(&self.offsets, &rows, &all_masks, false, &mut wave1_reqs)?;
            collect_subplan_leaf_reads(&self.sizes, &rows, &all_masks, false, &mut wave1_reqs)?;
            if let Some(val_plan) = &self.validity {
                collect_subplan_leaf_reads(val_plan, &rows, &all_masks, false, &mut wave1_reqs)?;
            }
            let total_elems = self.elements.row_count();
            if total_elems > 0 {
                let all_elem_rows = RowSet::from_range(0..total_elems);
                let mut elem_reqs = Vec::new();
                collect_subplan_leaf_reads(
                    &self.elements,
                    &all_elem_rows,
                    &elem_masks,
                    true,
                    &mut elem_reqs,
                )?;
                let mut unique_elem_reqs: Vec<IoRequest> = Vec::new();
                for req in elem_reqs {
                    let placement = req.placement();
                    if let Some(existing) = wave1_reqs
                        .iter_mut()
                        .chain(unique_elem_reqs.iter_mut())
                        .find(|r| r.target == req.target && r.placement() == placement)
                    {
                        if req.alignment() > existing.alignment() {
                            *existing = existing.with_alignment(req.alignment());
                        }
                        if req.scope_retain() && !existing.scope_retain() {
                            *existing = existing.with_scope_retain(true);
                        }
                        continue;
                    }
                    unique_elem_reqs.push(req);
                }
                if !unique_elem_reqs.is_empty() {
                    let elem_bytes: u64 = unique_elem_reqs
                        .iter()
                        .map(|r| r.target.read.len() as u64)
                        .fold(0_u64, u64::saturating_add);
                    let obj_id = unique_elem_reqs[0].target.object;
                    let profile = scheduler
                        .latency_profile(obj_id)
                        .unwrap_or_else(ObjectLatencyProfile::in_memory);
                    let headroom = scheduler.prefetch_headroom_bytes() as u64;
                    let single_seg =
                        is_single_segment_subplan(&self.elements, &all_elem_rows, &elem_masks);
                    if late_mat_gate
                        .evaluate_list_elements_prefetch(
                            profile,
                            elem_bytes,
                            rows.len(),
                            self.row_count,
                            single_seg,
                            headroom,
                            1,
                        )
                        .should_fuse()
                    {
                        wave1_reqs.extend(unique_elem_reqs);
                    }
                }
            }
            let wave1_bufs = fetch_leaf_buffers(&wave1_reqs, &mut sub_io).await?;

            let offsets_arr = execute_subplan_with_bufs(
                &self.offsets,
                &rows,
                &all_masks,
                &self.session,
                &wave1_bufs,
                &mut sub_io,
            )
            .await?;
            let sizes_arr = execute_subplan_with_bufs(
                &self.sizes,
                &rows,
                &all_masks,
                &self.session,
                &wave1_bufs,
                &mut sub_io,
            )
            .await?;
            let validity_arr = match &self.validity {
                Some(val_plan) => Some(
                    execute_subplan_with_bufs(
                        val_plan,
                        &rows,
                        &all_masks,
                        &self.session,
                        &wave1_bufs,
                        &mut sub_io,
                    )
                    .await?,
                ),
                None => None,
            };

            let mut ctx = self.session.create_execution_ctx();
            let offsets_u64 =
                decode_nonnegative_int_u64(&offsets_arr, "ListView offsets", &mut ctx)?;
            let sizes_u64 = decode_nonnegative_int_u64(&sizes_arr, "ListView sizes", &mut ctx)?;
            vortex_ensure!(
                offsets_u64.len() == sizes_u64.len(),
                "ListView offsets length {} != sizes length {}",
                offsets_u64.len(),
                sizes_u64.len()
            );
            let n = offsets_u64.len();

            let (validity, valid_mask) = match (nullability, validity_arr) {
                (Nullability::NonNullable, _) => (Validity::NonNullable, Mask::new_true(n)),
                (Nullability::Nullable, None) => (Validity::AllValid, Mask::new_true(n)),
                (Nullability::Nullable, Some(v_arr)) => {
                    let v_bool = v_arr.execute::<BoolArray>(&mut ctx)?;
                    vortex_ensure!(
                        v_bool.len() == n,
                        "ListView validity length {} != row count {n}",
                        v_bool.len()
                    );
                    let mask = Mask::from_buffer(v_bool.clone().into_bit_buffer());
                    (Validity::Array(v_bool.into_array()), mask)
                }
            };

            let total_elems = self.elements.row_count();
            let mut raw_ranges: Vec<Range<u64>> = Vec::new();
            for i in 0..n {
                if !valid_mask.value(i) {
                    continue;
                }
                let off = offsets_u64[i];
                let sz = sizes_u64[i];
                let end = off.checked_add(sz).ok_or_else(|| {
                    vortex_err!("ListView offset ({off}) + size ({sz}) overflowed u64 at row {i}")
                })?;
                vortex_ensure!(
                    end <= total_elems,
                    "ListView slice {off}..{end} exceeds elements row_count {total_elems} at row {i}"
                );
                if sz > 0 {
                    raw_ranges.push(off..end);
                }
            }

            let elem_rows = RowSet::from_ranges(raw_ranges);
            let runs = elem_rows.to_runs_vec();
            let mut compacted_bases = Vec::with_capacity(runs.len());
            let mut acc = 0_u64;
            for r in &runs {
                compacted_bases.push(acc);
                acc = acc.saturating_add(r.end.saturating_sub(r.start));
            }

            let elements_arr = if elem_rows.is_empty() {
                Canonical::try_empty(elem_dtype.as_ref())?.into_array()
            } else {
                // Batch any non-speculative Wave-2 element leaf reads not already satisfied by
                // Wave 1 into ONE Wave-2 RTT (without over-fetching inner `Plan::List` elements
                // when Wave 1's cost gate declined speculative prefetch).
                let mut elem_reqs = Vec::new();
                collect_subplan_leaf_reads(
                    &self.elements,
                    &elem_rows,
                    &elem_masks,
                    false,
                    &mut elem_reqs,
                )?;
                let missing_elem_reqs: Vec<IoRequest> = elem_reqs
                    .into_iter()
                    .filter(|r| wave1_bufs.get_request(r).is_none())
                    .collect();
                let elem_bufs = if missing_elem_reqs.is_empty() {
                    wave1_bufs
                } else {
                    let fetched = fetch_leaf_buffers(&missing_elem_reqs, &mut sub_io).await?;
                    wave1_bufs.merged(fetched)
                };
                execute_subplan_with_bufs(
                    &self.elements,
                    &elem_rows,
                    &elem_masks,
                    &self.session,
                    &elem_bufs,
                    &mut sub_io,
                )
                .await?
            };

            let mut remapped_offsets = Vec::with_capacity(n);
            let mut remapped_sizes = Vec::with_capacity(n);
            for i in 0..n {
                if !valid_mask.value(i) || sizes_u64[i] == 0 {
                    remapped_offsets.push(0_u64);
                    remapped_sizes.push(0_u64);
                    continue;
                }
                let off = offsets_u64[i];
                let sz = sizes_u64[i];
                let run_idx = runs.partition_point(|r| r.end <= off);
                let run = runs.get(run_idx).ok_or_else(|| {
                    vortex_err!("ListView offset {off} missing from coalesced element runs")
                })?;
                vortex_ensure!(
                    off >= run.start && off.saturating_add(sz) <= run.end,
                    "ListView slice {off}..{} straddled run {:?}",
                    off.saturating_add(sz),
                    run
                );
                let new_off = compacted_bases[run_idx].saturating_add(off - run.start);
                remapped_offsets.push(new_off);
                remapped_sizes.push(sz);
            }

            let new_offsets_arr =
                encode_unsigned_or_signed_indices(&remapped_offsets, offsets_arr.dtype())?;
            let new_sizes_arr =
                encode_unsigned_or_signed_indices(&remapped_sizes, sizes_arr.dtype())?;

            ListViewArray::try_new(
                elements_arr,
                new_offsets_arr,
                new_sizes_arr,
                validity,
                &mut ctx,
            )
            .map(IntoArray::into_array)
        })
    }
}

fn step_element_masks(masks: &[FieldMask]) -> Vec<FieldMask> {
    if masks.is_empty() || masks.iter().any(FieldMask::matches_all) {
        return vec![FieldMask::All];
    }
    let stepped = FieldMaskOps::step(masks, &Field::ElementType);
    if stepped.is_empty() {
        vec![FieldMask::All]
    } else {
        stepped
    }
}

fn decode_nonnegative_int_u64(
    arr: &ArrayRef,
    label: &str,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<u64>> {
    vortex_ensure!(
        arr.dtype().is_int() && !arr.dtype().is_nullable(),
        "{label} must be a non-nullable integer array, got {}",
        arr.dtype()
    );
    let prim = arr.clone().execute::<PrimitiveArray>(ctx)?;
    let n = prim.len();
    let mut out = Vec::with_capacity(n);
    match prim.ptype() {
        PType::U8 => out.extend(prim.as_slice::<u8>().iter().map(|&v| u64::from(v))),
        PType::U16 => out.extend(prim.as_slice::<u16>().iter().map(|&v| u64::from(v))),
        PType::U32 => out.extend(prim.as_slice::<u32>().iter().map(|&v| u64::from(v))),
        PType::U64 => out.extend_from_slice(prim.as_slice::<u64>()),
        PType::I8 => {
            for &v in prim.as_slice::<i8>() {
                out.push(
                    u64::try_from(v)
                        .map_err(|_| vortex_err!("{label} contains negative value {v}"))?,
                );
            }
        }
        PType::I16 => {
            for &v in prim.as_slice::<i16>() {
                out.push(
                    u64::try_from(v)
                        .map_err(|_| vortex_err!("{label} contains negative value {v}"))?,
                );
            }
        }
        PType::I32 => {
            for &v in prim.as_slice::<i32>() {
                out.push(
                    u64::try_from(v)
                        .map_err(|_| vortex_err!("{label} contains negative value {v}"))?,
                );
            }
        }
        PType::I64 => {
            for &v in prim.as_slice::<i64>() {
                out.push(
                    u64::try_from(v)
                        .map_err(|_| vortex_err!("{label} contains negative value {v}"))?,
                );
            }
        }
        other => vortex_bail!("unsupported {label} PType {other}"),
    }
    Ok(out)
}

fn encode_unsigned_or_signed_indices(values: &[u64], orig_dtype: &DType) -> VortexResult<ArrayRef> {
    let ptype = match orig_dtype {
        DType::Primitive(pt, _) if pt.is_int() => *pt,
        _ => PType::U64,
    };
    let max_val = values.iter().copied().max().unwrap_or(0);
    // Preserve the layout's integer width whenever compacted indices fit (compacted offsets/sizes
    // are always <= original offsets/sizes); widen to U64 only if needed.
    match ptype {
        PType::U8 if u8::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<u8>::from_iter(values.iter().map(|&v| v as u8)),
            Validity::NonNullable,
        )
        .into_array()),
        PType::U16 if u16::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<u16>::from_iter(values.iter().map(|&v| v as u16)),
            Validity::NonNullable,
        )
        .into_array()),
        PType::U32 if u32::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<u32>::from_iter(values.iter().map(|&v| v as u32)),
            Validity::NonNullable,
        )
        .into_array()),
        PType::I8 if i8::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<i8>::from_iter(values.iter().map(|&v| v as i8)),
            Validity::NonNullable,
        )
        .into_array()),
        PType::I16 if i16::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<i16>::from_iter(values.iter().map(|&v| v as i16)),
            Validity::NonNullable,
        )
        .into_array()),
        PType::I32 if i32::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<i32>::from_iter(values.iter().map(|&v| v as i32)),
            Validity::NonNullable,
        )
        .into_array()),
        PType::I64 if i64::try_from(max_val).is_ok() => Ok(PrimitiveArray::new(
            Buffer::<i64>::from_iter(values.iter().map(|&v| v as i64)),
            Validity::NonNullable,
        )
        .into_array()),
        _ => Ok(PrimitiveArray::new(
            Buffer::<u64>::from_iter(values.iter().copied()),
            Validity::NonNullable,
        )
        .into_array()),
    }
}

fn shift_row_set(rows: &RowSet, start: u64, end: u64) -> RowSet {
    let clipped = rows.intersect(&RowSet::from_range(start..end));
    if clipped.is_empty() {
        return RowSet::empty();
    }
    if start == 0 {
        return clipped;
    }
    let shifted: Vec<Range<u64>> = clipped
        .to_runs_vec()
        .into_iter()
        .map(|r| (r.start - start)..(r.end - start))
        .collect();
    RowSet::from_ranges(shifted)
}

pub(crate) async fn fetch_leaf_buffers(
    reqs: &[IoRequest],
    io: &mut IoCx<'_>,
) -> VortexResult<ReadBuffers> {
    if reqs.is_empty() {
        return Ok(ReadBuffers::empty());
    }
    let mut unique: Vec<(ReadTarget, MemoryPlacement, bool)> = Vec::with_capacity(reqs.len());
    for req in reqs {
        if let Some(existing) = unique
            .iter_mut()
            .find(|(t, p, _)| *t == req.target && *p == req.placement())
        {
            existing.2 |= req.scope_retain();
        } else {
            unique.push((req.target, req.placement(), req.scope_retain()));
        }
    }
    let mut builder = ReadBatchBuilder::with_capacity(unique.len());
    for &(target, placement, retain) in &unique {
        builder.add_fetch_placed_opts(target, placement, retain);
    }
    let batch = builder.submit_into(io.session_mut(), Priority::Demand);
    io.flush();
    let handles = poll_fn(|cx| {
        loop {
            match batch.poll() {
                ReadBatchStep::Ready(Ok(bufs)) => return Poll::Ready(Ok(bufs)),
                ReadBatchStep::Ready(Err(err)) => {
                    return Poll::Ready(Err(vortex_err!("{err}")));
                }
                ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return Poll::Pending;
                }
            }
        }
    })
    .await?;
    vortex_ensure!(
        handles.len() == unique.len(),
        "ReadBatch returned {} buffers for {} unique targets",
        handles.len(),
        unique.len()
    );
    let entries = unique
        .into_iter()
        .zip(handles)
        .map(|((t, p, _), h)| ((t, p), h))
        .collect();
    Ok(ReadBuffers::from_placed_entries(entries))
}

fn project_array_to_dtype(
    arr: ArrayRef,
    target_dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    if arr.dtype() == target_dtype {
        return Ok(arr);
    }
    let DType::Struct(target_sf, _) = target_dtype else {
        return Ok(arr);
    };
    if !arr.dtype().is_struct() {
        return Ok(arr);
    }
    let mut ctx = session.create_execution_ctx();
    let st = arr.execute::<StructArray>(&mut ctx)?;
    let orig_sf = st.struct_fields();
    let mut projected_cols = Vec::with_capacity(target_sf.nfields());
    for (idx, fname) in target_sf.names().iter().enumerate() {
        let orig_idx = orig_sf.find(fname).ok_or_else(|| {
            vortex_err!("projected struct field '{fname}' missing from leaf StructArray")
        })?;
        let child_target = target_sf
            .field_by_index(idx)
            .ok_or_else(|| vortex_err!("projected struct field index {idx} out of bounds"))?;
        let child_arr = st.unmasked_field(orig_idx).clone();
        projected_cols.push(project_array_to_dtype(child_arr, &child_target, session)?);
    }
    StructArray::try_new(
        target_sf.names().clone(),
        projected_cols,
        st.len(),
        st.validity()?,
    )
    .map(IntoArray::into_array)
}

fn concat_chunk_arrays(
    mut chunks: Vec<ArrayRef>,
    dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    if chunks.is_empty() {
        return Canonical::try_empty(dtype).map(IntoArray::into_array);
    }
    if chunks.len() == 1
        && let Some(only) = chunks.pop()
    {
        return Ok(only);
    }
    let chunked = ChunkedArray::try_new(chunks, dtype.clone())?;
    if dtype.is_variant() {
        return Ok(chunked.into_array());
    }
    let mut ctx = session.create_execution_ctx();
    chunked
        .into_array()
        .execute::<Canonical>(&mut ctx)
        .map(IntoArray::into_array)
}

pub(crate) fn collect_subplan_leaf_reads(
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    speculate_list_elements: bool,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    if masks.is_empty() || rows.is_empty() {
        return Ok(());
    }
    let clipped = rows.intersect(&RowSet::from_range(0..plan.row_count()));
    if clipped.is_empty() {
        return Ok(());
    }
    match plan {
        Plan::Leaf(leaf) => {
            leaf.reads(&clipped, out);
            Ok(())
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_subplan_leaf_reads(data, &clipped, masks, speculate_list_elements, out)
        }
        Plan::Dict { codes, values, .. } => {
            collect_subplan_leaf_reads(
                codes,
                &clipped,
                &[FieldMask::All],
                speculate_list_elements,
                out,
            )?;
            let all_vals = RowSet::from_range(0..values.row_count());
            collect_subplan_leaf_reads(values, &all_vals, masks, speculate_list_elements, out)
        }
        Plan::Concat { children, .. } => {
            let mut cur = 0_u64;
            for child in children {
                let c_end = cur.saturating_add(child.row_count());
                let sub_rows = shift_row_set(&clipped, cur, c_end);
                if !sub_rows.is_empty() {
                    collect_subplan_leaf_reads(
                        child,
                        &sub_rows,
                        masks,
                        speculate_list_elements,
                        out,
                    )?;
                }
                cur = c_end;
            }
            Ok(())
        }
        Plan::Sequence(seq) => {
            for idx in 0..seq.len() {
                let range = seq.child_row_range(idx);
                let sub_rows = shift_row_set(&clipped, range.start, range.end);
                if !sub_rows.is_empty() {
                    let child = seq.materialize(idx, None)?;
                    collect_subplan_leaf_reads(
                        &child,
                        &sub_rows,
                        masks,
                        speculate_list_elements,
                        out,
                    )?;
                }
            }
            Ok(())
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (f_idx, f_plan) in fields.fields(masks)? {
                let sub_masks = match sf_opt.and_then(|sf| sf.field_name(f_idx)) {
                    Some(fname) if !masks.iter().any(FieldMask::matches_all) => {
                        let stepped = FieldMaskOps::step(masks, &Field::Name(fname.clone()));
                        if stepped.is_empty() {
                            vec![FieldMask::All]
                        } else {
                            stepped
                        }
                    }
                    _ => vec![FieldMask::All],
                };
                collect_subplan_leaf_reads(
                    &f_plan,
                    &clipped,
                    &sub_masks,
                    speculate_list_elements,
                    out,
                )?;
            }
            if fields.dtype().is_nullable()
                && let Some(v_plan) = fields.validity()?
            {
                collect_subplan_leaf_reads(
                    &v_plan,
                    &clipped,
                    &[FieldMask::All],
                    speculate_list_elements,
                    out,
                )?;
            }
            Ok(())
        }
        Plan::List {
            offsets,
            elements,
            validity,
            ..
        } => {
            let runs = clipped.to_runs_vec();
            let mut off_ranges = Vec::with_capacity(runs.len());
            for r in &runs {
                if r.start < r.end {
                    off_ranges.push(r.start..(r.end + 1));
                }
            }
            let off_rows = RowSet::from_ranges(off_ranges);
            collect_subplan_leaf_reads(
                offsets,
                &off_rows,
                &[FieldMask::All],
                speculate_list_elements,
                out,
            )?;
            if let Some(vp) = validity {
                collect_subplan_leaf_reads(
                    vp,
                    &clipped,
                    &[FieldMask::All],
                    speculate_list_elements,
                    out,
                )?;
            }
            if speculate_list_elements {
                let elem_total = elements.row_count();
                if elem_total > 0 {
                    let inner_masks = step_element_masks(masks);
                    let all_elems = RowSet::from_range(0..elem_total);
                    collect_subplan_leaf_reads(elements, &all_elems, &inner_masks, true, out)?;
                }
            }
            Ok(())
        }
        Plan::Nested(nested) => {
            nested.collect_reads(&clipped, masks, out)?;
            Ok(())
        }
        Plan::Lazy(_) => Ok(()),
    }
}

fn is_single_segment_subplan(plan: &Plan, rows: &RowSet, masks: &[FieldMask]) -> bool {
    match plan {
        Plan::Leaf(leaf) => {
            let mut probe = Vec::new();
            leaf.reads(rows, &mut probe);
            probe.len() <= 1
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            is_single_segment_subplan(data, rows, masks)
        }
        Plan::Concat { children, .. } => {
            children.len() <= 1
                && children
                    .first()
                    .is_none_or(|c| is_single_segment_subplan(c, rows, masks))
        }
        Plan::Sequence(seq) => {
            seq.is_empty()
                || (seq.len() == 1
                    && seq
                        .materialize(0, None)
                        .is_ok_and(|c| is_single_segment_subplan(&c, rows, masks)))
        }
        Plan::Dict { codes, values, .. } => {
            let val_rows = RowSet::from_range(0..values.row_count());
            is_single_segment_subplan(codes, rows, &[FieldMask::All])
                && is_single_segment_subplan(values, &val_rows, masks)
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            fields.fields(masks).is_ok_and(|cols| {
                cols.into_iter().all(|(f_idx, f_plan)| {
                    let sub_masks = match sf_opt.and_then(|sf| sf.field_name(f_idx)) {
                        Some(fname) if !masks.iter().any(FieldMask::matches_all) => {
                            let stepped = FieldMaskOps::step(masks, &Field::Name(fname.clone()));
                            if stepped.is_empty() {
                                vec![FieldMask::All]
                            } else {
                                stepped
                            }
                        }
                        _ => vec![FieldMask::All],
                    };
                    is_single_segment_subplan(&f_plan, rows, &sub_masks)
                })
            })
        }
        Plan::List {
            row_count,
            offsets,
            elements,
            ..
        } => {
            let off_rows = RowSet::from_range(0..row_count.saturating_add(1));
            let elem_rows = RowSet::from_range(0..elements.row_count());
            let inner_masks = step_element_masks(masks);
            is_single_segment_subplan(offsets, &off_rows, &[FieldMask::All])
                && is_single_segment_subplan(elements, &elem_rows, &inner_masks)
        }
        Plan::Nested(_) | Plan::Lazy(_) => false,
    }
}

pub(crate) fn execute_subplan_with_bufs<'a>(
    plan: &'a Plan,
    rows: &'a RowSet,
    masks: &'a [FieldMask],
    session: &'a VortexSession,
    preloaded: &'a ReadBuffers,
    io: &'a mut IoCx<'_>,
) -> BoxFuture<'a, VortexResult<ArrayRef>> {
    Box::pin(async move {
        let projected_dt = FieldMaskOps::project_dtype(plan.dtype(), masks);
        let clipped = rows.intersect(&RowSet::from_range(0..plan.row_count()));
        if clipped.is_empty() {
            return Canonical::try_empty(&projected_dt).map(IntoArray::into_array);
        }

        match plan {
            Plan::Leaf(leaf) => {
                let mut reqs = Vec::new();
                leaf.reads(&clipped, &mut reqs);
                let missing: Vec<IoRequest> = reqs
                    .into_iter()
                    .filter(|r| preloaded.get_request(r).is_none())
                    .collect();
                let owned_bufs;
                let bufs: &ReadBuffers = if missing.is_empty() {
                    preloaded
                } else {
                    let fetched = fetch_leaf_buffers(&missing, io).await?;
                    owned_bufs = preloaded.clone().merged(fetched);
                    &owned_bufs
                };
                let slots = CanonicalSlots::new();
                let mut col_cache = ColumnCache::new();
                let mut eval_cx = EvalCx::new(&slots, &mut col_cache);
                let decoded = leaf.decode(&clipped, bufs, &mut eval_cx)?;
                project_array_to_dtype(decoded, &projected_dt, session)
            }
            Plan::Indexed { data, .. } => {
                execute_subplan_with_bufs(data, &clipped, masks, session, preloaded, io).await
            }
            Plan::Deleted { data, deletes } => {
                let mut live = clipped;
                if let Some(keep) = deletes.initial_keep() {
                    live = live.intersect(keep);
                }
                if let Some(del) = deletes.initial_mask() {
                    live = live.difference(del);
                }
                if !live.is_empty()
                    && deletes.initial_mask().is_none()
                    && deletes.initial_keep().is_none()
                {
                    let fetched = deletes.fetch_deleted(&live, io).await?;
                    live = live.difference(&fetched);
                }
                if live.is_empty() {
                    return Canonical::try_empty(&projected_dt).map(IntoArray::into_array);
                }
                execute_subplan_with_bufs(data, &live, masks, session, preloaded, io).await
            }
            Plan::Lazy(lazy) => {
                let expanded = lazy.expand(masks, io).await?;
                execute_subplan_with_bufs(&expanded, &clipped, masks, session, preloaded, io).await
            }
            Plan::Nested(nested) => {
                if let Some(arr) = nested.decode_preloaded(&clipped, masks, preloaded)? {
                    Ok(arr)
                } else {
                    nested.execute(&clipped, masks, io).await
                }
            }
            Plan::Dict { codes, values, .. } => {
                let all_masks = [FieldMask::All];
                let codes_arr =
                    execute_subplan_with_bufs(codes, &clipped, &all_masks, session, preloaded, io)
                        .await?;
                let all_vals = RowSet::from_range(0..values.row_count());
                let vals_arr =
                    execute_subplan_with_bufs(values, &all_vals, masks, session, preloaded, io)
                        .await?;
                DictArray::try_new(codes_arr, vals_arr).map(IntoArray::into_array)
            }
            Plan::Concat { children, .. } => {
                let mut chunks = Vec::new();
                let mut cur = 0_u64;
                for child in children {
                    let c_rows = child.row_count();
                    let c_end = cur.saturating_add(c_rows);
                    let sub_rows = shift_row_set(&clipped, cur, c_end);
                    if !sub_rows.is_empty() {
                        chunks.push(
                            execute_subplan_with_bufs(
                                child, &sub_rows, masks, session, preloaded, io,
                            )
                            .await?,
                        );
                    }
                    cur = c_end;
                }
                concat_chunk_arrays(chunks, &projected_dt, session)
            }
            Plan::Sequence(seq) => {
                let mut chunks = Vec::new();
                for idx in 0..seq.len() {
                    let range = seq.child_row_range(idx);
                    let sub_rows = shift_row_set(&clipped, range.start, range.end);
                    if !sub_rows.is_empty() {
                        let child = seq.materialize(idx, None)?;
                        chunks.push(
                            execute_subplan_with_bufs(
                                &child, &sub_rows, masks, session, preloaded, io,
                            )
                            .await?,
                        );
                    }
                }
                concat_chunk_arrays(chunks, &projected_dt, session)
            }
            Plan::Struct { fields, .. } => {
                let DType::Struct(proj_sf, struct_nullability) = &projected_dt else {
                    vortex_bail!("Plan::Struct projected to non-struct dtype {projected_dt}");
                };
                let orig_sf = fields
                    .dtype()
                    .as_struct_fields_opt()
                    .ok_or_else(|| vortex_err!("FieldTable dtype is not DType::Struct"))?;
                let field_plans = fields.fields(masks)?;
                let mut cols = Vec::with_capacity(field_plans.len());
                let mut names = Vec::with_capacity(field_plans.len());
                for (f_idx, f_plan) in field_plans {
                    let fname = orig_sf
                        .field_name(f_idx)
                        .ok_or_else(|| vortex_err!("FieldTable index {f_idx} out of bounds"))?
                        .clone();
                    if proj_sf.find(&fname).is_none() {
                        continue;
                    }
                    let sub_masks = if masks.is_empty() || masks.iter().any(FieldMask::matches_all)
                    {
                        vec![FieldMask::All]
                    } else {
                        let stepped = FieldMaskOps::step(masks, &Field::Name(fname.clone()));
                        if stepped.is_empty() {
                            vec![FieldMask::All]
                        } else {
                            stepped
                        }
                    };
                    let col_arr = execute_subplan_with_bufs(
                        &f_plan, &clipped, &sub_masks, session, preloaded, io,
                    )
                    .await?;
                    names.push(fname);
                    cols.push(col_arr);
                }
                let _ = proj_sf;
                let out_len = usize::try_from(clipped.len())
                    .map_err(|e| vortex_err!("Struct row count overflow: {e}"))?;
                let validity = match (struct_nullability, fields.validity()?) {
                    (Nullability::NonNullable, _) => Validity::NonNullable,
                    (Nullability::Nullable, None) => Validity::AllValid,
                    (Nullability::Nullable, Some(v_plan)) => {
                        let all_masks = [FieldMask::All];
                        let v_arr = execute_subplan_with_bufs(
                            &v_plan, &clipped, &all_masks, session, preloaded, io,
                        )
                        .await?;
                        Validity::Array(v_arr)
                    }
                };
                StructArray::try_new(names.into_iter().collect(), cols, out_len, validity)
                    .map(IntoArray::into_array)
            }
            Plan::List {
                offsets,
                elements,
                validity,
                ..
            } => {
                let DType::List(inner_elem_dt, list_nullability) = &projected_dt else {
                    vortex_bail!("Plan::List projected to non-list dtype {projected_dt}");
                };
                let runs = clipped.to_runs_vec();
                let mut off_ranges = Vec::with_capacity(runs.len());
                for r in &runs {
                    if r.start < r.end {
                        off_ranges.push(r.start..(r.end + 1));
                    }
                }
                let off_rows = RowSet::from_ranges(off_ranges);
                let all_masks = [FieldMask::All];
                let off_arr = execute_subplan_with_bufs(
                    offsets, &off_rows, &all_masks, session, preloaded, io,
                )
                .await?;
                let val_arr = match validity {
                    Some(vp) => Some(
                        execute_subplan_with_bufs(vp, &clipped, &all_masks, session, preloaded, io)
                            .await?,
                    ),
                    None => None,
                };
                let mut ctx = session.create_execution_ctx();
                let off_vals = decode_nonnegative_int_u64(&off_arr, "List offsets", &mut ctx)?;
                let n_out = usize::try_from(clipped.len())
                    .map_err(|e| vortex_err!("List row count overflow: {e}"))?;
                let (list_validity, valid_mask) = match (list_nullability, val_arr) {
                    (Nullability::NonNullable, _) => (Validity::NonNullable, Mask::new_true(n_out)),
                    (Nullability::Nullable, None) => (Validity::AllValid, Mask::new_true(n_out)),
                    (Nullability::Nullable, Some(va)) => {
                        let vb = va.execute::<BoolArray>(&mut ctx)?;
                        let m = Mask::from_buffer(vb.clone().into_bit_buffer());
                        (Validity::Array(vb.into_array()), m)
                    }
                };
                let mut pairs: Vec<(u64, u64)> = Vec::with_capacity(n_out);
                let mut elem_ranges: Vec<Range<u64>> = Vec::new();
                let mut off_cursor = 0usize;
                let mut row_cursor = 0usize;
                for r in &runs {
                    let run_len = usize::try_from(r.end - r.start)
                        .map_err(|e| vortex_err!("List run overflow: {e}"))?;
                    for k in 0..run_len {
                        let lo = off_vals[off_cursor + k];
                        let hi = off_vals[off_cursor + k + 1];
                        vortex_ensure!(hi >= lo, "List offsets non-monotonic: {lo} > {hi}");
                        pairs.push((lo, hi));
                        if valid_mask.value(row_cursor) && lo < hi {
                            elem_ranges.push(lo..hi);
                        }
                        row_cursor += 1;
                    }
                    off_cursor += run_len + 1;
                }
                let inner_elem_rows = RowSet::from_ranges(elem_ranges);
                let inner_masks = step_element_masks(masks);
                let inner_elems = if inner_elem_rows.is_empty() {
                    Canonical::try_empty(inner_elem_dt.as_ref())?.into_array()
                } else {
                    execute_subplan_with_bufs(
                        elements,
                        &inner_elem_rows,
                        &inner_masks,
                        session,
                        preloaded,
                        io,
                    )
                    .await?
                };
                let mut rebuilt_offsets = Vec::with_capacity(n_out + 1);
                let mut cur_elem = 0_u64;
                rebuilt_offsets.push(0_u64);
                for (i, &(lo, hi)) in pairs.iter().enumerate() {
                    if valid_mask.value(i) && hi > lo {
                        cur_elem = cur_elem.saturating_add(hi - lo);
                    }
                    rebuilt_offsets.push(cur_elem);
                }
                let rebuilt_off_arr =
                    encode_unsigned_or_signed_indices(&rebuilt_offsets, offsets.dtype())?;
                ListArray::try_new(inner_elems, rebuilt_off_arr, list_validity, &mut ctx)
                    .map(IntoArray::into_array)
            }
        }
    })
}

/// Synchronous subplan decode using pre-fetched [`ReadBuffers`] (returns `Ok(None)` if any
/// leaf buffer is missing or a node requires async I/O).
pub(crate) fn decode_subplan_sync(
    plan: &Plan,
    rows: &RowSet,
    masks: &[FieldMask],
    session: &VortexSession,
    preloaded: &ReadBuffers,
) -> VortexResult<Option<ArrayRef>> {
    let projected_dt = FieldMaskOps::project_dtype(plan.dtype(), masks);
    let clipped = rows.intersect(&RowSet::from_range(0..plan.row_count()));
    if clipped.is_empty() {
        return Ok(Some(Canonical::try_empty(&projected_dt)?.into_array()));
    }

    match plan {
        Plan::Leaf(leaf) => {
            let mut reqs = Vec::new();
            leaf.reads(&clipped, &mut reqs);
            if reqs.iter().any(|r| preloaded.get_request(r).is_none()) {
                return Ok(None);
            }
            let slots = CanonicalSlots::new();
            let mut col_cache = ColumnCache::new();
            let mut eval_cx = EvalCx::new(&slots, &mut col_cache);
            let decoded = leaf.decode(&clipped, preloaded, &mut eval_cx)?;
            Ok(Some(project_array_to_dtype(
                decoded,
                &projected_dt,
                session,
            )?))
        }
        Plan::Indexed { data, .. } => {
            decode_subplan_sync(data, &clipped, masks, session, preloaded)
        }
        Plan::Deleted { data, deletes } => {
            let mut live = clipped;
            if let Some(keep) = deletes.initial_keep() {
                live = live.intersect(keep);
            }
            if let Some(del) = deletes.initial_mask() {
                live = live.difference(del);
            }
            if !live.is_empty()
                && deletes.initial_mask().is_none()
                && deletes.initial_keep().is_none()
            {
                return Ok(None);
            }
            if live.is_empty() {
                return Ok(Some(Canonical::try_empty(&projected_dt)?.into_array()));
            }
            decode_subplan_sync(data, &live, masks, session, preloaded)
        }
        Plan::Nested(nested) => nested.decode_preloaded(&clipped, masks, preloaded),
        Plan::Dict { codes, values, .. } => {
            let all_masks = [FieldMask::All];
            let Some(codes_arr) =
                decode_subplan_sync(codes, &clipped, &all_masks, session, preloaded)?
            else {
                return Ok(None);
            };
            let clipped_len = usize::try_from(clipped.len()).unwrap_or(0);
            if clipped_len <= 64 && values.row_count() > (clipped_len as u64).saturating_mul(4) {
                let mut exec_ctx = session.create_execution_ctx();
                let prim = codes_arr.clone().execute::<vortex_array::arrays::PrimitiveArray>(&mut exec_ctx)?;
                let valid_mask = prim.as_ref().validity()?.execute_mask(prim.len(), &mut exec_ctx)?;
                let mut unique_codes: Vec<u64> = Vec::with_capacity(clipped_len);
                let mut row_codes: Vec<Option<u64>> = Vec::with_capacity(clipped_len);
                vortex_array::match_each_integer_ptype!(prim.ptype(), |T| {
                    let sl = prim.as_slice::<T>();
                    for (i, &raw) in sl.iter().enumerate().take(clipped_len) {
                        if valid_mask.value(i) {
                            #[expect(clippy::unnecessary_cast)]
                            let c = raw as u64;
                            row_codes.push(Some(c));
                            unique_codes.push(c);
                        } else {
                            row_codes.push(None);
                        }
                    }
                });
                unique_codes.sort_unstable();
                unique_codes.dedup();
                if unique_codes.is_empty() {
                    let null_scalar = vortex_array::scalar::Scalar::null(projected_dt.clone());
                    return Ok(Some(
                        vortex_array::arrays::ConstantArray::new(null_scalar, clipped_len)
                            .into_array(),
                    ));
                }
                let val_rows = RowSet::from_sorted_unique_indices(unique_codes.clone());
                let Some(compact_vals) =
                    decode_subplan_sync(values, &val_rows, masks, session, preloaded)?
                else {
                    return Ok(None);
                };
                let mut new_codes: Vec<u32> = Vec::with_capacity(clipped_len);
                for rc in &row_codes {
                    match rc {
                        Some(c) => {
                            let pos = unique_codes.binary_search(c).unwrap_or(0);
                            new_codes.push(u32::try_from(pos).unwrap_or(0));
                        }
                        None => new_codes.push(0),
                    }
                }
                let new_codes_arr = vortex_array::arrays::PrimitiveArray::new(
                    vortex_buffer::Buffer::from(new_codes),
                    prim.validity()?.clone(),
                )
                .into_array();
                return Ok(Some(
                    DictArray::try_new(new_codes_arr, compact_vals)?.into_array(),
                ));
            }
            let all_vals = RowSet::from_range(0..values.row_count());
            let Some(vals_arr) =
                decode_subplan_sync(values, &all_vals, masks, session, preloaded)?
            else {
                return Ok(None);
            };
            Ok(Some(DictArray::try_new(codes_arr, vals_arr)?.into_array()))
        }
        Plan::Concat { children, .. } => {
            let mut chunks = Vec::new();
            let mut cur = 0_u64;
            for child in children {
                let c_rows = child.row_count();
                let c_end = cur.saturating_add(c_rows);
                let sub_rows = shift_row_set(&clipped, cur, c_end);
                if !sub_rows.is_empty() {
                    let Some(chunk) =
                        decode_subplan_sync(child, &sub_rows, masks, session, preloaded)?
                    else {
                        return Ok(None);
                    };
                    chunks.push(chunk);
                }
                cur = c_end;
            }
            Ok(Some(concat_chunk_arrays(chunks, &projected_dt, session)?))
        }
        Plan::Sequence(seq) => {
            let mut chunks = Vec::new();
            for idx in 0..seq.len() {
                let range = seq.child_row_range(idx);
                let sub_rows = shift_row_set(&clipped, range.start, range.end);
                if !sub_rows.is_empty() {
                    let child = seq.materialize(idx, None)?;
                    let Some(chunk) =
                        decode_subplan_sync(&child, &sub_rows, masks, session, preloaded)?
                    else {
                        return Ok(None);
                    };
                    chunks.push(chunk);
                }
            }
            Ok(Some(concat_chunk_arrays(chunks, &projected_dt, session)?))
        }
        Plan::Struct { fields, .. } => {
            let DType::Struct(proj_sf, struct_nullability) = &projected_dt else {
                vortex_bail!("Plan::Struct projected to non-struct dtype {projected_dt}");
            };
            let out_len = usize::try_from(clipped.len())
                .map_err(|e| vortex_err!("Struct row count overflow: {e}"))?;
            let validity = match (struct_nullability, fields.validity()?) {
                (Nullability::NonNullable, _) => Validity::NonNullable,
                (Nullability::Nullable, None) => Validity::AllValid,
                (Nullability::Nullable, Some(v_plan)) => {
                    let all_masks = [FieldMask::All];
                    let Some(v_arr) =
                        decode_subplan_sync(&v_plan, &clipped, &all_masks, session, preloaded)?
                    else {
                        return Ok(None);
                    };
                    if out_len <= 64 {
                        let mut exec_ctx = session.create_execution_ctx();
                        let v_mask = v_arr
                            .clone()
                            .execute::<vortex_array::arrays::BoolArray>(&mut exec_ctx)?
                            .to_mask_fill_null_false(&mut exec_ctx)?;
                        if v_mask.all_false() {
                            return Ok(Some(
                                vortex_array::arrays::ConstantArray::new(
                                    vortex_array::scalar::Scalar::null(projected_dt.clone()),
                                    out_len,
                                )
                                .into_array(),
                            ));
                        }
                    }
                    Validity::Array(v_arr)
                }
            };
            let orig_sf = fields
                .dtype()
                .as_struct_fields_opt()
                .ok_or_else(|| vortex_err!("FieldTable dtype is not DType::Struct"))?;
            let field_plans = fields.fields(masks)?;
            let mut cols = Vec::with_capacity(field_plans.len());
            let mut names = Vec::with_capacity(field_plans.len());
            for (f_idx, f_plan) in field_plans {
                let fname = orig_sf
                    .field_name(f_idx)
                    .ok_or_else(|| vortex_err!("FieldTable index {f_idx} out of bounds"))?
                    .clone();
                if proj_sf.find(&fname).is_none() {
                    continue;
                }
                let sub_masks = if masks.is_empty() || masks.iter().any(FieldMask::matches_all) {
                    vec![FieldMask::All]
                } else {
                    let stepped = FieldMaskOps::step(masks, &Field::Name(fname.clone()));
                    if stepped.is_empty() {
                        vec![FieldMask::All]
                    } else {
                        stepped
                    }
                };
                let Some(col_arr) =
                    decode_subplan_sync(&f_plan, &clipped, &sub_masks, session, preloaded)?
                else {
                    return Ok(None);
                };
                names.push(fname);
                cols.push(col_arr);
            }
            Ok(Some(
                StructArray::try_new(names.into_iter().collect(), cols, out_len, validity)?
                    .into_array(),
            ))
        }
        Plan::Lazy(_) | Plan::List { .. } => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;

    use futures::FutureExt;
    use rustc_hash::FxHashMap;
    use vortex_array::ArrayContext;
    use vortex_array::arrays::listview::ListViewArrayExt;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{BoolArray, ListViewArray, PrimitiveArray, StructArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, Field, FieldMask, FieldPath, Nullability, PType};
    use vortex_array::serde::SerializeOptions;
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
    use vortex_buffer::{Alignment, ByteBufferMut};
    use vortex_error::{VortexResult, vortex_bail, vortex_err};
    use vortex_file::SegmentSpec;
    use vortex_layout::layouts::flat::FlatLayout;
    use vortex_layout::segments::{SegmentId, SegmentSource};
    use vortex_layout::{
        Layout, LayoutChildType, LayoutId, LayoutParts, LayoutReaderContext, LayoutReaderRef,
        LayoutRef, VTable, layout_children,
    };
    use vortex_session::VortexSession;
    use vortex_session::registry::{CachedId, ReadContext};

    use scandal::compile::Blueprint;
    use scandal::io::{IoLimits, IoScheduler, ObjectId};
    use scandal::kernel::RowSet;
    use scandal::plan::{IoCx, Plan};
    use scandal::scan::{OrderMode, Progress, Scan};

    use crate::{
        UnreachableSegmentSource, VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder,
        VortexSharedState,
    };

    #[derive(Clone, Debug)]
    struct TestListViewLayout;

    #[derive(Clone, Debug)]
    struct EmptyData;

    impl fmt::Display for EmptyData {
        fn fmt(&self, _f: &mut fmt::Formatter<'_>) -> fmt::Result {
            Ok(())
        }
    }

    impl VTable for TestListViewLayout {
        type LayoutData = EmptyData;

        fn id(&self) -> LayoutId {
            static ID: CachedId = CachedId::new("vortex.listview");
            *ID
        }

        fn nslots(_layout: &Layout<Self>) -> usize {
            4
        }

        fn slot_to_child(layout: &Layout<Self>, slot: usize) -> Option<usize> {
            match slot {
                0..=2 => Some(slot),
                3 => layout.dtype().is_nullable().then_some(3),
                _ => None,
            }
        }

        fn child_dtype(layout: &Layout<Self>, slot: usize) -> VortexResult<DType> {
            match slot {
                0 => layout
                    .dtype()
                    .as_list_element_opt()
                    .map(|dt| dt.as_ref().clone())
                    .ok_or_else(|| vortex_err!("expected DType::List")),
                1 | 2 => Ok(DType::Primitive(PType::U32, Nullability::NonNullable)),
                3 if layout.dtype().is_nullable() => Ok(DType::Bool(Nullability::NonNullable)),
                _ => vortex_bail!("invalid TestListViewLayout slot {slot}"),
            }
        }

        fn child_type(_layout: &Layout<Self>, slot: usize) -> LayoutChildType {
            match slot {
                0 => LayoutChildType::Auxiliary("elements".into()),
                1 => LayoutChildType::Auxiliary("offsets".into()),
                2 => LayoutChildType::Auxiliary("sizes".into()),
                _ => LayoutChildType::Auxiliary("validity".into()),
            }
        }

        fn new_reader(
            _layout: &Layout<Self>,
            _name: Arc<str>,
            _segment_source: Arc<dyn SegmentSource>,
            _session: &VortexSession,
            _ctx: &LayoutReaderContext,
        ) -> VortexResult<LayoutReaderRef> {
            vortex_bail!("TestListViewLayout uses Scandal VortexPlanBuilder lowering")
        }
    }

    fn make_preloaded_flat_layout(
        arr: &ArrayRef,
        seg_idx: u32,
        session: &VortexSession,
        preloaded: &mut FxHashMap<u32, BufferHandle>,
        specs: &mut Vec<SegmentSpec>,
    ) -> VortexResult<LayoutRef> {
        let array_ctx = ArrayContext::empty();
        let chunks = arr.serialize(&array_ctx, session, &SerializeOptions::default())?;
        let total_len: usize = chunks.iter().map(|b| b.len()).sum();
        let mut combined = ByteBufferMut::with_capacity(total_len);
        for chunk in chunks {
            combined.extend_from_slice(chunk.as_ref());
        }
        let bytes = combined.freeze();
        let len = u32::try_from(bytes.len()).unwrap_or(0);
        specs.push(SegmentSpec {
            offset: 0,
            length: len,
            alignment: Alignment::none(),
        });
        preloaded.insert(seg_idx, BufferHandle::new_host(bytes));
        let read_ctx = ReadContext::new(array_ctx.to_ids());
        Ok(FlatLayout::new(
            arr.len() as u64,
            arr.dtype().clone(),
            SegmentId::from(seg_idx),
            read_ctx,
        )
        .into_layout())
    }

    #[test]
    fn listview_lowering_preserves_out_of_order_overlapping_and_nullable_views() -> VortexResult<()>
    {
        let session = crate::tests::make_vortex_session();
        let mut ctx = session.create_execution_ctx();

        // Elements: 8 structs `{ x: i32, y: i32 }`, with unreferenced gap at [3..5) and garbage
        // masked range on null row 2 (`offset = 3, size = 4`).
        let elem_x = PrimitiveArray::from_iter([10_i32, 20, 30, 999, 888, 50, 60, 70]).into_array();
        let elem_y =
            PrimitiveArray::from_iter([100_i32, 200, 300, 9990, 8880, 500, 600, 700]).into_array();
        let elements = StructArray::from_fields(&[("x", elem_x), ("y", elem_y)])?.into_array();

        // 5 parent rows:
        //   row 0 (valid): offset=5, size=2 -> [50, 60] (out-of-order: starts near end!)
        //   row 1 (valid): offset=0, size=2 -> [10, 20]
        //   row 2 (NULL):  offset=3, size=4 -> NULL (non-zero masked offset/size!)
        //   row 3 (valid): offset=1, size=2 -> [20, 30] (overlaps row 1 at element 1!)
        //   row 4 (valid): offset=7, size=0 -> [] (zero-length view at tail)
        let offsets = PrimitiveArray::from_iter([5_u32, 0, 3, 1, 7]).into_array();
        let sizes = PrimitiveArray::from_iter([2_u32, 2, 4, 2, 0]).into_array();
        let validity_arr = BoolArray::from_iter([true, true, false, true, true]).into_array();

        let mut preloaded = FxHashMap::default();
        let mut specs = Vec::new();
        let elem_layout =
            make_preloaded_flat_layout(&elements, 0, &session, &mut preloaded, &mut specs)?;
        let off_layout =
            make_preloaded_flat_layout(&offsets, 1, &session, &mut preloaded, &mut specs)?;
        let size_layout =
            make_preloaded_flat_layout(&sizes, 2, &session, &mut preloaded, &mut specs)?;
        let val_layout =
            make_preloaded_flat_layout(&validity_arr, 3, &session, &mut preloaded, &mut specs)?;

        let list_dtype = DType::List(Arc::new(elements.dtype().clone()), Nullability::Nullable);
        let lv_layout: LayoutRef = LayoutParts::new(
            TestListViewLayout,
            list_dtype.clone(),
            5,
            Vec::new(),
            layout_children(vec![elem_layout, off_layout, size_layout, val_layout]),
            EmptyData,
        )
        .into_layout();

        let registry = VortexLowererRegistry::with_builtins();
        let shared_state = Arc::new(VortexSharedState::with_preloaded_segments(preloaded));
        let cx = VortexLowerCx::new(
            &registry,
            Arc::new(UnreachableSegmentSource),
            Arc::from(specs),
            &session,
            ObjectId(0),
            Arc::new(AtomicU64::new(1)),
        )
        .with_window_and_state(None, shared_state);
        let plan = registry.lower(&lv_layout, &cx)?;
        let Plan::Nested(nested) = plan.as_ref() else {
            vortex_bail!("expected Plan::Nested for vortex.listview, got {plan:?}");
        };

        // 1. Direct `NestedNode::execute` with sparse parent RowSet `{0, 2, 3, 4}` and element
        //    subfield mask `ElementType.x` (verifying unreferenced gap `[3..5)` is skipped and
        //    only `x` is projected).
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = sched.scope();
        let mut io_sess = sched.session(&scope);
        let mut io_cx = IoCx::new(&sched, &mut io_sess, Some(&scope));
        let mask_x = FieldMask::Exact(
            FieldPath::root()
                .push(Field::ElementType)
                .push(Field::from("x")),
        );
        let sparse_rows = RowSet::from_indices(vec![0, 2, 3, 4]);
        let out_arr = nested
            .execute(&sparse_rows, &[mask_x], &mut io_cx)
            .now_or_never()
            .ok_or_else(|| vortex_err!("preloaded ListView execute blocked"))??;
        let lv = out_arr.execute::<ListViewArray>(&mut ctx)?;
        assert_eq!(lv.len(), 4);
        let val_mask = lv.validity()?.execute_mask(4, &mut ctx)?;
        assert!(val_mask.value(0));
        assert!(!val_mask.value(1)); // parent row 2 -> NULL
        assert!(val_mask.value(2)); // parent row 3
        assert!(val_mask.value(3)); // parent row 4

        let extract_row_x = |row_idx: usize, ctx: &mut ExecutionCtx| -> VortexResult<Vec<i32>> {
            let sub = lv.list_elements_at(row_idx, ctx)?;
            let st = sub.execute::<StructArray>(ctx)?;
            assert_eq!(st.struct_fields().nfields(), 1);
            let p = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(ctx)?;
            Ok(p.as_slice::<i32>().to_vec())
        };
        assert_eq!(extract_row_x(0, &mut ctx)?, vec![50, 60]);
        assert_eq!(extract_row_x(2, &mut ctx)?, vec![20, 30]);
        assert_eq!(extract_row_x(3, &mut ctx)?, Vec::<i32>::new());

        // 2. Full `Scan` round-trip over all 5 rows.
        let bp = Arc::new(Blueprint::project_all(&list_dtype, None));
        let scan = Scan::open_with_scheduler(plan, bp, sched, OrderMode::RowOrdered)
            .with_session(session.clone());
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                Progress::Batch(b) => batches.push(b),
                Progress::Done => break,
                Progress::Yield | Progress::Blocked(_) => {}
            }
        }
        assert_eq!(batches.len(), 1);
        let full_lv = batches[0].clone().execute::<ListViewArray>(&mut ctx)?;
        assert_eq!(full_lv.len(), 5);
        let full_val = full_lv.validity()?.execute_mask(5, &mut ctx)?;
        assert_eq!(
            (0..5).map(|i| full_val.value(i)).collect::<Vec<_>>(),
            vec![true, true, false, true, true]
        );
        let row_vals = |idx: usize, ctx: &mut ExecutionCtx| -> VortexResult<Vec<(i32, i32)>> {
            let sub = full_lv.list_elements_at(idx, ctx)?;
            let st = sub.execute::<StructArray>(ctx)?;
            let xs = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(ctx)?;
            let ys = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(ctx)?;
            Ok(xs
                .as_slice::<i32>()
                .iter()
                .copied()
                .zip(ys.as_slice::<i32>().iter().copied())
                .collect())
        };
        assert_eq!(row_vals(0, &mut ctx)?, vec![(50, 500), (60, 600)]);
        assert_eq!(row_vals(1, &mut ctx)?, vec![(10, 100), (20, 200)]);
        assert_eq!(row_vals(3, &mut ctx)?, vec![(20, 200), (30, 300)]);
        assert_eq!(row_vals(4, &mut ctx)?, Vec::<(i32, i32)>::new());

        let _ = VortexPlanBuilder::new(session, ObjectId(0));
        Ok(())
    }

    #[test]
    fn listview_s3_batches_metadata_and_speculatively_prefetches_elements_in_one_wave()
    -> VortexResult<()> {
        let session = crate::tests::make_vortex_session();
        let elems = PrimitiveArray::from_iter([10_i32, 20, 30, 40, 50, 60]).into_array();
        let offsets = PrimitiveArray::from_iter([4_u32, 0, 0, 1, 0]).into_array();
        let sizes = PrimitiveArray::from_iter([2_u32, 2, 0, 2, 0]).into_array();
        let val = BoolArray::from_iter([true, true, false, true, true]).into_array();

        // Build 4 flat segments placed > 2 MiB apart (no coalescing, NOT preloaded in shared_state)
        // so every segment must flow through `IoScheduler` physical reads.
        let mut preloaded = FxHashMap::default();
        let mut raw_specs = Vec::new();
        let elem_layout =
            make_preloaded_flat_layout(&elems, 0, &session, &mut preloaded, &mut raw_specs)?;
        let off_layout =
            make_preloaded_flat_layout(&offsets, 1, &session, &mut preloaded, &mut raw_specs)?;
        let sz_layout =
            make_preloaded_flat_layout(&sizes, 2, &session, &mut preloaded, &mut raw_specs)?;
        let val_layout =
            make_preloaded_flat_layout(&val, 3, &session, &mut preloaded, &mut raw_specs)?;

        let mut seg_specs = Vec::with_capacity(4);
        let mut by_offset = FxHashMap::default();
        for (i, spec) in raw_specs.into_iter().enumerate() {
            let off = (i as u64) * 4 * 1024 * 1024;
            let seg_id = SegmentId::from(u32::try_from(i).unwrap_or(0));
            let bytes = preloaded
                .remove(&seg_id)
                .ok_or_else(|| vortex_err!("missing serialized segment {i}"))?;
            seg_specs.push(SegmentSpec {
                offset: off,
                length: spec.length,
                alignment: spec.alignment,
            });
            by_offset.insert(off, bytes);
        }
        let seg_specs: Arc<[SegmentSpec]> = Arc::from(seg_specs);

        let list_dtype = DType::List(Arc::new(elems.dtype().clone()), Nullability::Nullable);
        let lv_layout: LayoutRef = LayoutParts::new(
            TestListViewLayout,
            list_dtype.clone(),
            5,
            Vec::new(),
            layout_children(vec![elem_layout, off_layout, sz_layout, val_layout]),
            EmptyData,
        )
        .into_layout();

        let drive_lv =
            |mode: scandal::kernel::LateMaterializationMode| -> VortexResult<(usize, usize)> {
                let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
                let obj = sched.register(scandal::io::ObjectSpec::object_storage(
                    "s3://bucket/lv-test.vortex",
                    None,
                ));
                let registry = VortexLowererRegistry::with_builtins();
                let lower_cx = VortexLowerCx::new(
                    &registry,
                    Arc::new(UnreachableSegmentSource),
                    Arc::clone(&seg_specs),
                    &session,
                    obj,
                    Arc::new(AtomicU64::new(1)),
                );
                let plan = registry.lower(&lv_layout, &lower_cx)?;
                let bp = Arc::new(Blueprint::project_all(&list_dtype, None));
                let scan =
                    Scan::open_with_scheduler(plan, bp, Arc::clone(&sched), OrderMode::RowOrdered)
                        .with_session(session.clone())
                        .with_options(
                            scandal::ScanOptions::new().with_late_materialization_mode(mode),
                        );
                let mut worker = scan.worker();
                let mut waves = 0usize;
                let mut total_rows = 0usize;
                let mut reqs = Vec::new();
                loop {
                    match worker.step()? {
                        Progress::Batch(b) => total_rows += b.len(),
                        Progress::Done => break,
                        Progress::Yield => {}
                        Progress::Blocked(_) => {
                            reqs.clear();
                            sched.take_reads(64, &mut reqs);
                            if !reqs.is_empty() {
                                waves += 1;
                                for pr in reqs.drain(..) {
                                    let start = match pr.read {
                                        scandal::io::ByteRead::Range { offset, .. } => offset,
                                        scandal::io::ByteRead::Suffix { .. } => 0,
                                    };
                                    let data = by_offset
                                        .get(&start)
                                        .cloned()
                                        .ok_or_else(|| vortex_err!("missing segment at {start}"))?;
                                    sched.complete(
                                        pr.id,
                                        Ok(scandal::io::ReadResult::new(data, None)),
                                    );
                                }
                            }
                        }
                    }
                }
                Ok((total_rows, waves))
            };

        // 1. Adaptive S3: batches offsets + sizes + validity + elements into 1 single RTT wave!
        let (rows_adap, waves_adap) = drive_lv(scandal::kernel::LateMaterializationMode::Adaptive)?;
        assert_eq!(rows_adap, 5);
        assert_eq!(
            waves_adap, 1,
            "Adaptive S3 ListView must fetch offsets+sizes+validity+elements in 1 RTT wave"
        );

        // 2. AlwaysLate S3: batches offsets+sizes+validity in Wave 1 and elements in Wave 2 (2 RTTs,
        //    strictly respecting LateMaterializationMode::AlwaysLate while still eliminating the old
        //    4-RTT serial offsets -> sizes -> validity -> elements chain!).
        let (rows_late, waves_late) =
            drive_lv(scandal::kernel::LateMaterializationMode::AlwaysLate)?;
        assert_eq!(rows_late, 5);
        assert_eq!(
            waves_late, 2,
            "AlwaysLate S3 ListView must batch metadata in Wave 1 and fetch elements in Wave 2"
        );
        Ok(())
    }
}
