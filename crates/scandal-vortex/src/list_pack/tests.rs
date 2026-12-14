use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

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

use scandal::compile::ScanProgram;
use scandal::io::{IoLimits, IoScheduler, ObjectId};
use scandal::kernel::{LateMaterializationMode, RowSet};
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ListMapping, Plan};

use crate::{
    UnreachableSegmentSource, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
    WindowSelection,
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
fn listview_lowering_preserves_out_of_order_overlapping_and_nullable_views() -> VortexResult<()> {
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
    let off_layout = make_preloaded_flat_layout(&offsets, 1, &session, &mut preloaded, &mut specs)?;
    let size_layout = make_preloaded_flat_layout(&sizes, 2, &session, &mut preloaded, &mut specs)?;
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
    let segment_map: Arc<[SegmentSpec]> = Arc::from(specs);
    let scan_views = |program: ScanProgram, selection| -> VortexResult<ArrayRef> {
        let program = Arc::new(program);
        let request = scandal::operator::scan::ScanRequest::from(program);
        let plan = VortexLowerCx::new(
            &registry,
            Arc::new(UnreachableSegmentSource),
            Arc::clone(&segment_map),
            &session,
            ObjectId(0),
            crate::query_plan::global_next_share_id(),
        )
        .lower_selected(
            &lv_layout,
            request
                .for_expansion(scandal::compile::EvidenceEvaluator::default_session())
                .demand_for(lv_layout.dtype()),
            None,
            selection,
            Arc::clone(&shared_state),
        )?;
        let scan = Scan::builder_with_scheduler(
            plan,
            request,
            Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
            ScanOrder::RowOrdered,
        )?
        .with_session(session.clone())
        .start();
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute()?)?;
                    continue;
                }
                ScanWorkerProgress::Batch(b) => batches.push(b),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => vortex_bail!("preloaded ListView scan blocked"),
            }
        }
        assert_eq!(batches.len(), 1);
        Ok(batches.remove(0))
    };

    // Project only x from packed structs after selecting sparse parent rows.
    let mask_x = FieldMask::Exact(
        FieldPath::root()
            .push(Field::ElementType)
            .push(Field::from("x")),
    );
    let sparse_rows = RowSet::from_indices(vec![0, 2, 3, 4]);
    let out_arr = scan_views(
        ScanProgram::compile_masks(&list_dtype, None, &[mask_x])?,
        WindowSelection::Restricted(scandal::RowRestriction::Include(sparse_rows)),
    )?;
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

    // Reuse the layout and caches with a different projection over all five rows.
    let full_lv = scan_views(
        ScanProgram::project_all(&list_dtype, None),
        WindowSelection::All,
    )?
    .execute::<ListViewArray>(&mut ctx)?;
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

    Ok(())
}

#[test]
fn listview_s3_batches_metadata_and_speculatively_prefetches_elements_in_one_wave()
-> VortexResult<()> {
    const SEGMENT_STRIDE: u64 = 4 * 1024 * 1024;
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
    let val_layout = make_preloaded_flat_layout(&val, 3, &session, &mut preloaded, &mut raw_specs)?;

    let mut seg_specs = Vec::with_capacity(4);
    let mut by_offset = FxHashMap::default();
    for (i, spec) in raw_specs.into_iter().enumerate() {
        let off = (i as u64) * SEGMENT_STRIDE;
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

    let drive_lv = |mode: LateMaterializationMode| -> VortexResult<Vec<Vec<u64>>> {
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
        assert!(matches!(
            plan.as_ref(),
            Plan::List {
                mapping: ListMapping::Views { .. },
                ..
            }
        ));
        let program = Arc::new(ScanProgram::project_all(&list_dtype, None));
        let scan = Scan::builder_with_scheduler(
            plan,
            scandal::operator::scan::ScanRequest::from(program),
            Arc::clone(&sched),
            ScanOrder::RowOrdered,
        )?
        .with_session(session.clone())
        .with_late_materialization_mode(mode)
        .start();
        let mut worker = scan.worker();
        let mut waves = Vec::new();
        let mut total_rows = 0usize;
        let mut reqs = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute()?)?;
                    continue;
                }
                ScanWorkerProgress::Batch(b) => total_rows += b.len(),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    reqs.clear();
                    sched.take_reads(64, &mut reqs);
                    if reqs.is_empty() {
                        vortex_bail!("ListView scan blocked without outstanding reads");
                    }
                    let mut wave = Vec::new();
                    for pr in reqs.drain(..) {
                        let scandal::io::ByteRead::Range {
                            byte_offset: offset,
                            ..
                        } = pr.read
                        else {
                            vortex_bail!("expected a segment range");
                        };
                        let data = by_offset
                            .get(&offset)
                            .cloned()
                            .ok_or_else(|| vortex_err!("missing segment at {offset}"))?;
                        wave.push(offset / SEGMENT_STRIDE);
                        sched.complete(pr.id, Ok(scandal::io::PhysicalReadResult::new(data, None)));
                    }
                    wave.sort_unstable();
                    waves.push(wave);
                }
            }
        }
        assert_eq!(total_rows, 5);
        Ok(waves)
    };

    // Segment 0 contains the payload. The other three describe the views.
    assert_eq!(
        drive_lv(LateMaterializationMode::Adaptive)?,
        vec![vec![0, 1, 2, 3]]
    );
    assert_eq!(
        drive_lv(LateMaterializationMode::AlwaysLate)?,
        vec![vec![1, 2, 3], vec![0]]
    );
    Ok(())
}
