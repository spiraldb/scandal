mod custom_vortex_layout;
mod decoded_cache;
mod late_mat_s3_e2e;
#[cfg(feature = "merge")]
mod merge_e2e;
mod nested;
mod partial_satisfaction_e2e;
#[cfg(feature = "merge")]
mod passthrough_writer_e2e;
mod perf_regressions;
#[cfg(feature = "probe")]
mod runend_probe;
#[cfg(feature = "probe")]
mod sorted_probe_e2e;
mod splits;
mod subtree_expr_pushdown_e2e;
mod vortex_custom_agg_e2e;

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use futures::FutureExt;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::list::ListArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{List, ListArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::builders::dict::{DictConstraints, dict_encode_by_frequency_with_constraints};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{FieldNames, FieldPath};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{ByteBuffer, ByteBufferMut, buffer};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_expr::{and, col, gt_eq, initialize as init_expr, lit, lt};
use vortex_file::{
    OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings,
};
use vortex_functions::initialize as init_functions;
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::compressed::CompressorPlugin;
use vortex_layout::layouts::dict::writer::{DictLayoutOptions, DictStrategy};
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::list::writer::ListLayoutStrategy;
use vortex_layout::session::LayoutSession;
use vortex_layout::{LayoutId, LayoutRef, LayoutStrategy, initialize as init_layout};
use vortex_scan::initialize as init_scan;
use vortex_session::VortexSession;

use scandal::budget::SegmentBudget;
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::kernel::RowSet;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, ColumnSelection, CompareOperator, FieldOrdinal, FloatOrder, IoContext,
    NumericalAggregateOpts, Plan, ScalarCompareMode, bound,
};
use scandal::split::ResolvedDeleteSource;

use crate::{
    DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES, DecodedSegmentCache, DecodedZoneStatsCache,
    VortexFileNode, VortexLayoutLowerer, VortexLowerCx, VortexLowererRegistry, VortexPlanBuilder,
    VortexZonePruner,
};
use scandal::operator::scan::ScanRequest;

/// In-memory `IoScheduler` test pump helper for unit tests.
#[derive(Debug, Default)]
pub(crate) struct ObjectStoreIoPump;

impl ObjectStoreIoPump {
    /// Synchronously satisfies all queued `PhysicalRead`s in `scheduler` from an in-memory `ByteBuffer`.
    pub(crate) fn pump_in_memory(scheduler: &IoScheduler, file_bytes: &ByteBuffer) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(usize::MAX, &mut reads);
        let count = reads.len();
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);
        for read in reads {
            let res = slice_in_memory_read(file_bytes, total_len, &read.read);
            scheduler.complete(read.id, res);
        }
        count
    }
}

pub(super) fn slice_in_memory_read(
    file_bytes: &ByteBuffer,
    total_len: u64,
    read: &ByteRead,
) -> Result<PhysicalReadResult, Arc<VortexError>> {
    let (start, end, align) = match *read {
        ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } => (offset, offset.saturating_add(u64::from(len)), alignment),
        ByteRead::Suffix { len_bytes: len } => {
            let actual = u64::from(len).min(total_len);
            (total_len - actual, total_len, read.alignment())
        }
    };
    let s = usize::try_from(start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    let e = usize::try_from(end).map_err(|e| Arc::new(vortex_err!("{e}")))?;
    if e > file_bytes.len() || s > e {
        return Err(Arc::new(vortex_err!(
            "out-of-bounds Vortex read {s}..{e} (len={})",
            file_bytes.len()
        )));
    }
    let sliced = file_bytes.slice(s..e).aligned(align);
    Ok(PhysicalReadResult::new(
        BufferHandle::new_host(sliced),
        Some(total_len),
    ))
}

#[derive(Debug)]
struct CustomTestLowerer;

impl VortexLayoutLowerer for CustomTestLowerer {
    fn id(&self) -> LayoutId {
        LayoutId::new("custom.test_layout")
    }

    fn lower(&self, _layout: &LayoutRef, _cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        vortex_bail!("custom test lowerer invoked")
    }
}

pub(crate) fn make_vortex_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<StatsSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<RuntimeSession>();
    init_expr(&session);
    init_functions(&session);
    init_layout(&session);
    init_scan(&session);
    register_default_encodings(&session);
    session
}

fn drive_scan_in_memory(
    plan: Arc<Plan>,
    proj: ColumnSelection,
    scheduler: Arc<IoScheduler>,
    file_bytes: &ByteBuffer,
) -> VortexResult<Vec<ArrayRef>> {
    let request = ScanRequest::project_columns(plan.dtype(), None, proj)?;
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    for _ in 0..4096_u64 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, file_bytes);
                if pumped == 0 {
                    vortex_bail!("worker blocked with 0 queued PhysicalReads");
                }
            }
            ScanWorkerProgress::Done => return Ok(batches),
        }
    }
    vortex_bail!("Scan did not finish within 4096 steps")
}

#[test]
fn registry_has_builtins_and_accepts_custom_lowerer() {
    let mut reg = VortexLowererRegistry::with_builtins();
    assert!(reg.get(&crate::layout_ids::flat()).is_some());
    assert!(reg.get(&crate::layout_ids::struct_()).is_some());
    assert!(reg.get(&crate::layout_ids::chunked()).is_some());
    assert!(reg.get(&crate::layout_ids::dict()).is_some());
    assert!(reg.get(&crate::layout_ids::list()).is_some());
    assert!(reg.get(&crate::layout_ids::listview()).is_some());
    assert!(reg.get(&crate::layout_ids::zoned()).is_some());
    assert!(reg.get(&crate::layout_ids::stats()).is_some());
    assert!(reg.get(&crate::layout_ids::indexed()).is_some());

    reg.register(Arc::new(CustomTestLowerer));
    assert!(reg.get(&LayoutId::new("custom.test_layout")).is_some());
}

#[test]
fn e2e_scan_real_vortex_file_with_lazy_projection() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let a = PrimitiveArray::new(buffer![1i32, 2, 3, 4], Validity::NonNullable).into_array();
        let b = PrimitiveArray::new(buffer![10i64, 20, 30, 40], Validity::NonNullable).into_array();
        let c =
            PrimitiveArray::new(buffer![100u32, 200, 300, 400], Validity::NonNullable).into_array();
        let struct_arr = StructArray::from_fields(&[("a", a), ("b", b), ("c", c)])?.into_array();

        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()))
            .write(&mut out, struct_arr.to_array_stream())
            .await?;
        let file_bytes = out.freeze();

        let vxf = session.open_options().open_buffer(file_bytes.clone())?;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::nvme(
            "vx-proj-e2e",
            Some(file_bytes.len() as u64),
        ));

        let layout = Arc::clone(vxf.footer().layout());
        let segment_map = Arc::clone(vxf.footer().segment_map());

        // Write with default TableStrategy too to test StructLayout + ZonedLayout + FlatLayout!
        let mut tbl_out = ByteBufferMut::empty();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(2)
            .with_data_block_target_bytes(None)
            .build();
        let a2 = PrimitiveArray::new(buffer![1i32, 2, 3, 4], Validity::NonNullable).into_array();
        let b2 =
            PrimitiveArray::new(buffer![10i64, 20, 30, 40], Validity::NonNullable).into_array();
        let c2 =
            PrimitiveArray::new(buffer![100u32, 200, 300, 400], Validity::NonNullable).into_array();
        let struct_arr2 =
            StructArray::from_fields(&[("a", a2), ("b", b2), ("c", c2)])?.into_array();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut tbl_out, struct_arr2.to_array_stream())
            .await?;
        let tbl_bytes = tbl_out.freeze();
        let tbl_vxf = session.open_options().open_buffer(tbl_bytes.clone())?;
        let tbl_obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("vx-table-e2e"),
            16,
            Some(CoalesceConfig::nvme()),
            Some(tbl_bytes.len() as u64),
        ));

        let _flat_plan =
            VortexPlanBuilder::new(session.clone(), obj_id).build(&layout, segment_map)?;

        let tbl_plan = VortexPlanBuilder::new(session.clone(), tbl_obj).build(
            tbl_vxf.footer().layout(),
            Arc::clone(tbl_vxf.footer().segment_map()),
        )?;
        assert_eq!(tbl_plan.row_domain().estimated_rows(), 4);

        // Project ONLY columns 0 ("a") and 2 ("c"), skipping column 1 ("b")!
        let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(2)]);
        let batches = drive_scan_in_memory(tbl_plan, proj, Arc::clone(&scheduler), &tbl_bytes)?;
        assert_eq!(batches.len(), 1);
        let mut exec_ctx = session.create_execution_ctx();
        let st = batches[0].clone().execute::<StructArray>(&mut exec_ctx)?;
        assert_eq!(st.len(), 4);
        assert_eq!(st.struct_fields().nfields(), 2);
        let col_a = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        let col_c = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        assert_eq!(col_a.as_slice::<i32>(), &[1, 2, 3, 4]);
        assert_eq!(col_c.as_slice::<u32>(), &[100, 200, 300, 400]);

        Ok(())
    })
}

#[test]
fn e2e_scan_vortex_dict_and_list_layouts() -> VortexResult<()> {
    #[derive(Clone, Debug)]
    struct DictProbeCompressor;
    impl CompressorPlugin for DictProbeCompressor {
        fn compress_chunk(
            &self,
            chunk: &ArrayRef,
            ctx: &mut ExecutionCtx,
        ) -> VortexResult<ArrayRef> {
            let encoded = dict_encode_by_frequency_with_constraints(
                chunk,
                &DictConstraints {
                    max_bytes: 2 * 1024 * 1024,
                    max_len: 1024,
                },
                ctx,
            )?;
            Ok(encoded.map_or_else(|| chunk.clone(), IntoArray::into_array))
        }
    }
    #[derive(Clone, Debug)]
    struct NoopCompressor;
    impl CompressorPlugin for NoopCompressor {
        fn compress_chunk(
            &self,
            chunk: &ArrayRef,
            _ctx: &mut ExecutionCtx,
        ) -> VortexResult<ArrayRef> {
            Ok(chunk.clone())
        }
    }

    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);

        // 1. Real DictLayout file (`vortex.dict` with slot 0 = values, slot 1 = codes)
        let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
        let dict_strat = Arc::new(DictStrategy::new(
            ChunkedLayoutStrategy::new(Arc::clone(&flat)),
            Arc::clone(&flat),
            ChunkedLayoutStrategy::new(Arc::clone(&flat)),
            DictLayoutOptions::default(),
            Arc::new(DictProbeCompressor),
        ));
        let s_arr = VarBinViewArray::from_iter_str([
            "alpha", "beta", "alpha", "gamma", "beta", "alpha", "alpha", "beta",
        ])
        .into_array();
        let dict_struct = StructArray::from_fields(&[("tag", s_arr)])?.into_array();
        let mut dict_buf = ByteBufferMut::empty();
        let strat = WriteStrategyBuilder::from_session(&session)
            .with_compressor(NoopCompressor)
            .with_field_writer(FieldPath::from_name("tag"), dict_strat)
            .with_row_block_size(8)
            .with_data_block_target_bytes(None)
            .build();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strat)
            .write(&mut dict_buf, dict_struct.to_array_stream())
            .await?;
        let dict_bytes = dict_buf.freeze();
        let dict_vxf = session.open_options().open_buffer(dict_bytes.clone())?;

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let dict_obj = scheduler.register(ObjectSpec::nvme(
            "vx-dict-e2e",
            Some(dict_bytes.len() as u64),
        ));
        let dict_plan = VortexPlanBuilder::new(session.clone(), dict_obj).build(
            dict_vxf.footer().layout(),
            Arc::clone(dict_vxf.footer().segment_map()),
        )?;
        let dict_batches = drive_scan_in_memory(
            dict_plan,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
            Arc::clone(&scheduler),
            &dict_bytes,
        )?;
        let mut exec_ctx = session.create_execution_ctx();
        let decoded_dict = dict_batches[0]
            .clone()
            .execute::<StructArray>(&mut exec_ctx)?;
        let tag_col = decoded_dict
            .unmasked_field(0)
            .clone()
            .execute::<VarBinViewArray>(&mut exec_ctx)?;
        assert_eq!(tag_col.len(), 8);
        assert_eq!(
            dict_vxf.footer().layout().slot(1)?.map(|l| l.encoding_id()),
            Some(crate::layout_ids::dict()),
            "expected DictStrategy to produce vortex.dict layout"
        );

        // 2. Real ListLayout file (`vortex.list` with elements, offsets, validity)
        let elems =
            PrimitiveArray::new(buffer![10i32, 20, 30, 40, 50], Validity::NonNullable).into_array();
        let offsets =
            PrimitiveArray::new(buffer![0u32, 2, 2, 5], Validity::NonNullable).into_array();
        let list_arr =
            ListArray::try_new(elems, offsets, Validity::NonNullable, &mut exec_ctx)?.into_array();
        let list_struct = StructArray::from_fields(&[("vals", list_arr)])?.into_array();

        let list_strat = Arc::new(ListLayoutStrategy::default());
        let tbl_list_strat = WriteStrategyBuilder::from_session(&session)
            .with_compressor(NoopCompressor)
            .with_field_writer(FieldPath::from_name("vals"), list_strat)
            .with_row_block_size(8)
            .with_data_block_target_bytes(None)
            .build();
        let mut list_buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(tbl_list_strat)
            .write(&mut list_buf, list_struct.to_array_stream())
            .await?;
        let list_bytes = list_buf.freeze();
        let list_vxf = session.open_options().open_buffer(list_bytes.clone())?;

        let list_obj = scheduler.register(ObjectSpec::nvme(
            "vx-list-e2e",
            Some(list_bytes.len() as u64),
        ));
        let list_plan = VortexPlanBuilder::new(session.clone(), list_obj).build(
            list_vxf.footer().layout(),
            Arc::clone(list_vxf.footer().segment_map()),
        )?;
        let list_batches = drive_scan_in_memory(
            list_plan,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
            Arc::clone(&scheduler),
            &list_bytes,
        )?;
        let decoded_list_st = list_batches[0]
            .clone()
            .execute::<StructArray>(&mut exec_ctx)?;
        let vals_col = decoded_list_st.unmasked_field(0);
        let list_view = vals_col
            .as_opt::<List>()
            .ok_or_else(|| vortex_err!("expected ListArray"))?;
        assert_eq!(list_view.len(), 3);
        let first = list_view
            .list_elements_at(0, &mut exec_ctx)?
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        let third = list_view
            .list_elements_at(2, &mut exec_ctx)?
            .execute::<PrimitiveArray>(&mut exec_ctx)?;
        assert_eq!(first.as_slice::<i32>(), &[10, 20]);
        assert_eq!(third.as_slice::<i32>(), &[30, 40, 50]);

        Ok(())
    })
}

#[test]
fn open_sans_io_preloads_tail_and_announces_coalesced_reads() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let col_a = PrimitiveArray::from_iter(0..2048_i64).into_array();
        let col_b = PrimitiveArray::from_iter((0..2048_i64).map(|x| x * 3)).into_array();
        let st = StructArray::from_fields(&[("a", col_a), ("b", col_b)])?.into_array();

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, st.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();

        // Small sub-1-MiB cloud object: `Suffix(1 MiB)` covers the entire file in 1 GET,
        // and `Scan` executes in 0 additional physical reads!
        let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let obj_id = scheduler.register(ObjectSpec::object_storage("s3://bucket/small.vx", None));
        let builder = VortexPlanBuilder::new(session.clone(), obj_id).with_target_morsel_rows(None);

        let open_scope = scheduler.scope();
        let mut open_sess = open_scope.session();
        let mut open_gets = 0usize;
        let plan = {
            let mut open_fut = Box::pin(async {
                let mut node_io = IoContext::new(&open_scope, &mut open_sess);
                builder.open_sans_io(None, &mut node_io).await
            });
            loop {
                let poll_res = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = poll_res {
                    break res?.1;
                }
                open_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
            }
        };
        assert_eq!(
            open_gets, 1,
            "sub-1-MiB cloud file must open in 1 Suffix GET"
        );

        let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]);
        let request = ScanRequest::project_columns(plan.dtype(), None, proj)?;
        let scan =
            Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        let mut scan_gets = 0usize;
        let mut rows = 0usize;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => rows += arr.len(),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    scan_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(rows, 2048);
        assert_eq!(
            scan_gets, 0,
            "tail-preloaded scan must issue 0 additional GETs"
        );
        Ok(())
    })
}

#[test]
fn reserved_footer_reads_release_each_extent_before_the_next_one() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let column = PrimitiveArray::from_iter(0..2048_i64).into_array();
        let st = StructArray::from_fields(&[("id", column)])?.into_array();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, st.to_array_stream())
            .await?;
        let file = buf.freeze();
        let len = file.len() as u64;
        for initial in [512, file.len() as u32] {
            let budget = SegmentBudget::new(file.len());
            let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
            let id = scheduler.register(ObjectSpec::nvme("file", Some(len)));
            let scope = scheduler.scope();
            let mut sess = scope.session();
            let session_id = sess.id();
            let mut io = IoContext::new(&scope, &mut sess);
            let mut open = Box::pin(crate::open_footer_sans_io(
                id,
                Some(len),
                Some(initial),
                &session,
                &mut io,
            ));
            let mut reads = 0;
            let (footer, preloaded) = poll_fn(|cx| {
                if let Poll::Ready(result) = open.as_mut().poll(cx) {
                    return Poll::Ready(result);
                }
                assert_eq!(budget.total_bytes(), 0, "a previous extent is still pinned");
                let (read, ack) = scheduler
                    .issue_reads(Some(session_id), 1)
                    .next()
                    .expect("footer request");
                reads += 1;
                assert!(reads <= 2);
                assert_eq!(budget.total_bytes(), read.read.len());
                ack.complete(slice_in_memory_read(&file, len, &read.read));
                Poll::Pending
            })
            .await?;
            assert_eq!(reads, if initial == 512 { 2 } else { 1 });
            assert_eq!(footer.layout().row_count(), 2048);
            assert!(!footer.segment_map().is_empty());
            if initial == 512 {
                assert!(preloaded.is_empty());
            } else {
                // Full-file tail transfer detaches covered segments for reuse without
                // holding any `SegmentBudget` grant past open.
                assert!(!preloaded.is_empty());
            }
            assert_eq!(budget.total_bytes(), 0);
        }
        Ok(())
    })
}

#[test]
fn vortex_zero_io_aggregates_and_zoned_pruning() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 32_768_i32;
        let shipdate = PrimitiveArray::from_iter((0..n).map(|i| 8_000 + i)).into_array();
        let discount =
            PrimitiveArray::from_iter((0..n).map(|i| f64::from(i % 10) * 0.01)).into_array();
        let st = StructArray::from_fields(&[("l_shipdate", shipdate), ("l_discount", discount)])?
            .into_array();

        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, st.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();

        // 1. 0-I/O Pushdown Aggregates (`COUNT(*)`, `MIN(l_shipdate)`, `MAX(l_shipdate)`):
        // force tiny 4 KiB initial tail so data segments are NOT preloaded, proving 0 data GETs!
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::nvme("vx-agg", Some(file_bytes.len() as u64)));
        let builder = VortexPlanBuilder::new(session.clone(), obj_id).with_initial_read_size(4096);
        let open_scope = scheduler.scope();
        let mut open_sess = open_scope.session();
        let plan = {
            let mut fut = Box::pin(async {
                let mut node_io = IoContext::new(&open_scope, &mut open_sess);
                builder
                    .open_sans_io(Some(file_bytes.len() as u64), &mut node_io)
                    .await
            });
            loop {
                let poll_res = poll_fn(|cx| match fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = poll_res {
                    break res?.1;
                }
                let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
            }
        };

        let root_dt = plan.dtype().clone();
        let aggs = vec![
            AggRequest::row_count(),
            AggRequest::top_field(
                &root_dt,
                FieldOrdinal(0),
                Min.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::top_field(
                &root_dt,
                FieldOrdinal(0),
                Max.bind(NumericalAggregateOpts::default()),
            )?,
        ];
        let request = ScanRequest::new(None, scandal::plan::Emit::scalar_aggregate(aggs));
        let scan =
            Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        let mut data_gets = 0usize;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(_) | ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    data_gets += ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(
            data_gets, 0,
            "0-I/O aggregate pushdown must issue 0 data GETs!"
        );
        let scalars = worker.finish_aggregates()?;
        assert_eq!(scalars[0], Scalar::from(32_768_u64));
        assert_eq!(scalars[1], Scalar::from(Some(8_000_i32)));
        assert_eq!(scalars[2], Scalar::from(Some(40_767_i32)));

        // 2. Per-zone `ZonedLayout` pruning (`l_shipdate >= 35_000 AND l_discount < 0.03`):
        // prunes the first 3 of 4 8,192-row zones (`0..24_576`) before lowering!
        let pred = bound::and(
            bound::gt_eq(
                bound::col("l_shipdate", root_dt.clone()),
                bound::lit(35_000_i32),
            ),
            bound::compare_with_mode(
                CompareOperator::Lt,
                ScalarCompareMode::new(FloatOrder::Ieee754),
                bound::col("l_discount", root_dt.clone()),
                bound::lit(0.03_f64),
            ),
        );
        let request_flt = ScanRequest::project_columns(
            &root_dt,
            Some(pred),
            ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
        )?;
        let pruned_plan = {
            let mut fut = Box::pin(async {
                let mut node_io = IoContext::new(&open_scope, &mut open_sess);
                builder
                    .open_for(
                        Some(file_bytes.len() as u64),
                        Some(&request_flt.for_expansion(&session)),
                        &mut node_io,
                    )
                    .await
            });
            loop {
                let poll_res = poll_fn(|cx| match fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = poll_res {
                    break res?.1;
                }
                let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
            }
        };
        assert!(
            pruned_plan.row_domain().estimated_rows() <= 8_192,
            "expected 3 of 4 zones pruned, got row_count={}",
            pruned_plan.row_domain().estimated_rows()
        );
        let scan_flt = Scan::open_with_scheduler(
            pruned_plan,
            request_flt,
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )?;
        let mut w_flt = scan_flt.worker();
        let mut surv_rows = 0usize;
        loop {
            match w_flt.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w_flt.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => surv_rows += arr.len(),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    let _ = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
                ScanWorkerProgress::Done => break,
            }
        }
        let expected = (0..n)
            .filter(|&i| (8_000 + i) >= 35_000 && (f64::from(i % 10) * 0.01) < 0.03)
            .count();
        assert_eq!(surv_rows, expected);
        Ok(())
    })
}

#[test]
fn file_pruner_attributes_satisfaction_only_on_live_rows() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        // Only the first zone satisfies v < 50. The other two are mixed.
        let n = 24_576_i32;
        let k_arr = PrimitiveArray::from_iter(0..n).into_array();
        let v_arr = PrimitiveArray::from_iter((0..n).map(|i| {
            if i < 8192 || i % 2 == 0 {
                0_i32
            } else {
                100_i32
            }
        }))
        .into_array();
        let st = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![k_arr, v_arr],
            usize::try_from(n).unwrap_or(0),
            Validity::NonNullable,
        )?
        .into_array();

        let strategy = WriteStrategyBuilder::from_session(&session).build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut buf, st.to_array_stream())
            .await?;
        let bytes = buf.freeze();
        let vxf = session.open_options().open_buffer(bytes.clone())?;

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("vx-prebuilt-sat-cols"),
            16,
            None,
            Some(bytes.len() as u64),
        ));
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut io_sess);

        // The first zone is rejected by k, so v cannot claim satisfaction.
        let root_dt = vxf.footer().layout().dtype().clone();
        let pred =
            and(gt_eq(col("k"), lit(8_192_i32)), lt(col("v"), lit(50_i32))).bind(&root_dt)?;
        let request = ScanRequest::project_columns(&root_dt, Some(pred), ColumnSelection::all())?;

        let mut preloaded = FxHashMap::default();
        for (idx, spec) in vxf.footer().segment_map().iter().enumerate() {
            let s = usize::try_from(spec.offset).unwrap_or(0);
            let e = s + usize::try_from(spec.length).unwrap_or(0);
            let slice = bytes.slice(s..e).aligned(spec.alignment);
            preloaded.insert(
                u32::try_from(idx).unwrap_or(0),
                BufferHandle::new_host(slice),
            );
        }
        let decoded = DecodedZoneStatsCache::new();
        let tables = DecodedZoneStatsCache::new();
        let expansion = request.for_expansion(&session);
        for cache in [&decoded, &tables] {
            let (surviving, sat_cols) = VortexZonePruner::prune_windows_with_satisfiable_cols(
                vxf.footer(),
                expansion.open_conjuncts(),
                &preloaded,
                Some(cache),
                obj_id,
                &session,
                &mut node_io,
            )
            .now_or_never()
            .expect("preloaded or decoded statistics require no I/O")?;
            assert_eq!(surviving, vec![8_192..24_576]);
            assert!(sat_cols.contains(&FieldOrdinal(0)));
            assert!(!sat_cols.contains(&FieldOrdinal(1)));

            // Reopen with the runtime source's cache shape, a decoded table
            // and prebuilt columns but no scalar facts or raw buffers.
            for (id, _) in preloaded.drain() {
                if let Some(table) = decoded.table(obj_id, id) {
                    assert!(table.stats.get().is_none(), "opening unpacked scalar facts");
                    tables.insert(
                        obj_id,
                        id,
                        crate::registry::DecodedTable {
                            raw: table.raw.clone(),
                            columns: table.columns.clone(),
                            stats: Default::default(),
                        },
                    );
                }
            }
        }

        // The count used for open-time attribution must exclude the gap
        // between the two surviving runs, even on a decoded cache hit.
        let disjoint = vortex_expr::or(
            lt(col("k"), lit(8_192_i32)),
            gt_eq(col("k"), lit(16_384_i32)),
        )
        .bind(&root_dt)?;
        let request =
            ScanRequest::project_columns(&root_dt, Some(disjoint.clone()), ColumnSelection::all())?;
        let pruned = VortexZonePruner::prune_for_scan(
            vxf.footer(),
            request.for_expansion(&session).open_conjuncts(),
            &preloaded,
            Some(&tables),
            obj_id,
            &session,
            &mut node_io,
        )
        .now_or_never()
        .expect("decoded zone tables require no I/O")?;
        assert_eq!(pruned.windows, vec![0..8_192, 16_384..24_576]);
        assert_eq!(pruned.rows, 16_384);

        // Lower both runs through the same physical reader. Only the first
        // is fully satisfied, so the final run still needs row evaluation.
        let filter = bound::and(disjoint, lt(col("v"), lit(50_i32)).bind(&root_dt)?);
        // One deletion belongs to the gap, one to the proven zone and
        // one to an even (matching) row in the last zone.
        let deleted = RowSet::from_indices(vec![4, 9_000, 16_392])?;
        let request = ScanRequest::new(
            Some(filter),
            scandal::plan::Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        )
        .with_deletes(Arc::new(ResolvedDeleteSource::new(deleted)));
        let spec = ObjectSpec::new(
            ObjectIdentity::unique("disjoint-count"),
            16,
            None,
            Some(bytes.len() as u64),
        );
        let mut opening = Box::pin(VortexFileNode::open(&spec, session.clone(), &mut node_io));
        let file = loop {
            if let Some(file) = opening.as_mut().now_or_never() {
                break file?;
            }
            assert_ne!(ObjectStoreIoPump::pump_in_memory(&scheduler, &bytes), 0);
        };
        drop(opening);
        let scan = Scan::open_with_scheduler(
            Arc::new(Plan::Lazy(Arc::new(file))),
            request,
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut worker = scan.worker();
        for _ in 0..512 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Blocked(_) => {
                    ObjectStoreIoPump::pump_in_memory(&scheduler, &bytes);
                }
                ScanWorkerProgress::Batch(_) => vortex_bail!("unexpected scalar count batch"),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(
            u64::try_from(&worker.finish_aggregates()?[0])?,
            8_192 + 4_096 - 2
        );

        // Two separate proofs on k reject complementary zones. Stop before
        // requesting v, even though the footer cannot reject either bound.
        let reject = and(
            and(
                gt_eq(col("k"), lit(8_192_i32)),
                lt(col("k"), lit(8_192_i32)),
            ),
            lt(col("v"), lit(50_i32)),
        )
        .bind(&root_dt)?;
        let reject = ScanRequest::new(Some(reject), scandal::plan::Emit::project_all(&root_dt));
        let first = DecodedZoneStatsCache::new();
        let k = vxf.footer().layout().slot(1)?.expect("k layout");
        let map = k.slot(1)?.expect("k zone map");
        let id = *map.segment_ids()[0];
        let table = decoded.table(obj_id, id).expect("k stats");
        let cached = tables.table(obj_id, id).expect("cached k stats");
        assert!(
            cached.stats.get().is_none(),
            "cache hit unpacked scalar facts"
        );
        first.insert(
            obj_id,
            id,
            crate::registry::DecodedTable {
                raw: table.raw.clone(),
                columns: table.columns.clone(),
                stats: Default::default(),
            },
        );
        let (surviving, sat_cols) = VortexZonePruner::prune_windows_with_satisfiable_cols(
            vxf.footer(),
            reject.for_expansion(&session).open_conjuncts(),
            &preloaded,
            Some(&first),
            obj_id,
            &session,
            &mut node_io,
        )
        .now_or_never()
        .expect("no pending read for v after rejecting all rows")?;
        assert!(surviving.is_empty() && sat_cols.is_empty());
        Ok(())
    })
}

#[test]
fn decoded_segment_cache_evicts_transient_entries_and_retains_pinned() -> VortexResult<()> {
    // 1. Default 64 MiB byte-budgeted cache retains > 128 transient entries simultaneously
    //    (e.g. `18 workers * 12 list subfields = 216` active segments on `tpch-nested Q1`)
    //    without thrashing on a 4-per-shard entry cap!
    let default_cache = DecodedSegmentCache::new();
    assert_eq!(
        default_cache.transient_budget_bytes(),
        DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES
    );
    for seg_id in 0..256_u32 {
        default_cache.get_or_try_insert_with(seg_id, || {
            Ok(PrimitiveArray::from_iter([i32::try_from(seg_id).unwrap_or(0); 16]).into_array())
        })?;
    }
    assert_eq!(default_cache.transient_len(), 256);
    assert!(default_cache.transient_bytes() <= default_cache.transient_budget_bytes());
    for seg_id in 0..256_u32 {
        assert!(
            default_cache.get(seg_id).is_some(),
            "transient segment {seg_id} should not thrash under 64 MiB budget"
        );
    }

    // 2. Byte-budgeted FIFO eviction (64-byte budget = four 16-byte `[i32; 4]` arrays):
    //    preserves pinned entries, evicts oldest transient entry within/across shards,
    //    subtracts exact bytes on `transient -> pinned` promotion, and bypasses oversized entries.
    let cache = DecodedSegmentCache::with_transient_budget_bytes(64);
    let shard0_ids: Vec<u32> = (0_u32..)
        .filter(|id| ((id.wrapping_mul(0x9E37_79B9)) >> 26) == 0)
        .take(6)
        .collect();
    let shard1_id = (0_u32..)
        .find(|id| ((id.wrapping_mul(0x9E37_79B9)) >> 26) == 1)
        .expect("shard 1 id");

    let pinned_id = shard0_ids[0];
    cache.get_or_try_insert_opts(pinned_id, true, || {
        Ok(PrimitiveArray::from_iter([99_i32; 4]).into_array())
    })?;
    assert_eq!(cache.transient_bytes(), 0);

    for &seg_id in &shard0_ids[1..6] {
        let v = i32::try_from(seg_id).unwrap_or(0);
        cache.get_or_try_insert_with(seg_id, || {
            Ok(PrimitiveArray::from_iter([v; 4]).into_array())
        })?;
    }
    assert_eq!(cache.transient_len(), 4);
    assert_eq!(cache.transient_bytes(), 64);
    assert!(cache.get_pinned(pinned_id).is_some());
    assert!(cache.get(shard0_ids[1]).is_none());
    for &seg_id in &shard0_ids[2..6] {
        assert!(cache.get(seg_id).is_some());
        assert!(cache.get_pinned(seg_id).is_none());
    }

    // Cross-shard overflow eviction: inserting 16 bytes into shard 1 evicts from shard 0 so
    // total `transient_bytes` across all shards stays <= 64.
    cache.get_or_try_insert_with(shard1_id, || {
        Ok(PrimitiveArray::from_iter([77_i32; 4]).into_array())
    })?;
    assert_eq!(cache.transient_len(), 4);
    assert_eq!(cache.transient_bytes(), 64);
    assert!(cache.get(shard1_id).is_some());
    assert!(cache.get(shard0_ids[2]).is_none());

    // Promoting an existing transient entry (`shard0_ids[3]`) to `pinned` subtracts its 16 bytes.
    cache.get_or_try_insert_opts(shard0_ids[3], true, || {
        vortex_bail!("already cached; decode_fn must not run on promotion")
    })?;
    assert!(cache.get_pinned(shard0_ids[3]).is_some());
    assert_eq!(cache.transient_len(), 3);
    assert_eq!(cache.transient_bytes(), 48);

    // Oversized transient entry (`128 bytes > 64-byte budget`) returns decoded array cleanly
    // without exceeding `transient_budget_bytes`.
    let oversized_id = 999_999_u32;
    let oversized = cache.get_or_try_insert_with(oversized_id, || {
        Ok(PrimitiveArray::from_iter([5_i32; 32]).into_array())
    })?;
    assert_eq!(oversized.len(), 32);
    assert!(cache.get(oversized_id).is_none());
    assert!(cache.transient_bytes() <= cache.transient_budget_bytes());
    Ok(())
}
