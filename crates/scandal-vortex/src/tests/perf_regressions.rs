//! High-signal regression tests for Vortex declarative capabilities, zero-copy detachment,
//! bounded-memory metadata/footer reuse, decoded-cache eviction, and ranking-bound heuristics.

use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use futures::FutureExt as _;
use scandal::budget::{HostMemoryAccountant, SegmentBudget};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectSpec};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, ColumnSelection, DecodeContext, Emit, FieldMask, FieldOrdinal, IoContext, LazyNode,
    Plan, ReadBuffers, ReadPreview, RowSet, ZoneSelection, ZoneSource, col, gt, lit, root,
};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, DictArray, PrimitiveArray, StructArray, VarBinArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::{Buffer, ByteBuffer, ByteBufferMut};
use vortex_error::VortexResult;
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_scan::selection::Selection;
use vortex_scan::strict_sorted_buffer::StrictSortedBuffer;

use crate::format::VortexZoneTable;
use crate::tests::{ObjectStoreIoPump, make_vortex_session, slice_in_memory_read};
use crate::{
    DecodedSegmentCache, VortexFileNode, VortexLazyTableFile, VortexLowerCx, VortexSharedState,
    builtin_lowerer_registry,
};

#[derive(Debug, Default)]
struct TrackingAccountant {
    current: AtomicUsize,
    peak: AtomicUsize,
}

impl HostMemoryAccountant for TrackingAccountant {
    fn try_grow(&self, delta: usize) -> VortexResult<()> {
        let next = self.current.fetch_add(delta, Ordering::AcqRel) + delta;
        self.peak.fetch_max(next, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, delta: usize) {
        self.current.fetch_sub(delta, Ordering::AcqRel);
    }
}

#[test]
fn vortex_flat_leaf_has_fixed_inputs_and_skips_copy_when_unmetered_and_tight() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        // Use pseudo-random i64 values so the flat segment stores a real byte buffer (not Sequence).
        let values = PrimitiveArray::from_iter(
            (0..4096_i64).map(|i| i.wrapping_mul(0x517C_C1B7) ^ (i << 7)),
        )
        .into_array();
        let batch = StructArray::from_fields(&[("a", values)])?.into_array();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, batch.to_array_stream())
            .await?;
        let file_bytes = buf.freeze();
        let footer = session
            .open_options()
            .open_buffer(file_bytes.clone())?
            .footer()
            .clone();

        // Lower a sliced flat leaf with `host_io_metered = false` so `should_cache_segment == true`.
        let cache = Arc::new(DecodedSegmentCache::new());
        let state = Arc::new(
            VortexSharedState::new()
                .with_decoded_segment_cache(Arc::clone(&cache))
                .with_defer_canonical(true),
        );
        let cx = VortexLowerCx::with_state(
            builtin_lowerer_registry(),
            Arc::clone(footer.segment_map()),
            &session,
            ObjectId(7),
            Arc::new(std::sync::atomic::AtomicU64::new(1)),
            Arc::clone(&state),
        )
        .with_host_io_metered(false)
        .with_row_window(Some(0..1024));
        let struct_plan = cx.lower(footer.layout())?;
        let Plan::Struct { fields, .. } = struct_plan.as_ref() else {
            panic!("expected Plan::Struct");
        };
        let field_plans = fields.field_plans(&[FieldMask::All])?;
        let mut leaf_plan = field_plans[0].1.as_ref();
        while let Plan::Zoned { data, .. } | Plan::Indexed { data, .. } = leaf_plan {
            leaf_plan = data.as_ref();
        }
        let Plan::Leaf(leaf) = leaf_plan else {
            panic!("expected VortexFlatLeaf");
        };
        assert!(leaf.has_fixed_inputs());

        // Tightly-sized host buffer must NOT be memcpy-detached when unmetered.
        let mut reqs = Vec::new();
        let rows = RowSet::from_range(0..1024);
        leaf.reads(&rows, &scandal::plan::ReadBuffers::empty(), &mut reqs)
            .expect("leaf reads");
        assert_eq!(reqs.len(), 1);
        let target = reqs[0].target;
        let seg_slice = slice_in_memory_read(&file_bytes, file_bytes.len() as u64, &target.read)
            .expect("in-memory segment read");
        let tight_buf = ByteBuffer::copy_from_aligned(
            seg_slice.bytes.as_host().as_slice(),
            target.read.alignment(),
        );
        let tight_ptr_range =
            tight_buf.as_ptr() as usize..tight_buf.as_ptr() as usize + tight_buf.len();
        let bufs = scandal::plan::ReadBuffers::from_entries(vec![(
            target,
            BufferHandle::new_host(tight_buf),
        )]);
        let mut col_cache = scandal::morsel::ColumnCache::default();
        let mut decode_cx = scandal::plan::DecodeContext::new(&mut col_cache);
        let decoded = leaf.decode(&rows, &bufs, &mut decode_cx)?;
        assert_eq!(decoded.len(), 1024);
        // Cached decoded array retains a zero-copy view inside `tight_buf`.
        let cached = cache.get_for_object(ObjectId(7), 0).expect("cached");
        let mut found_ptr = None;
        let mut stack = vec![cached];
        while let Some(arr) = stack.pop() {
            if let Some(b) = arr.buffers().into_iter().next() {
                found_ptr = Some(b.as_slice().as_ptr() as usize);
                break;
            }
            stack.extend(arr.children());
        }
        let cached_ptr = found_ptr.expect("cached decoded array should hold a segment buffer");
        assert!(
            tight_ptr_range.contains(&cached_ptr),
            "tight unmetered segment was unexpectedly copied"
        );

        assert!(matches!(
            fields.preview_reads(FieldOrdinal(0), 1024, &rows),
            Some(ReadPreview::Estimate(reads)) if reads.is_empty()
        ));

        // Subsequent `reads()` on a fresh leaf sharing the same `DecodedSegmentCache` observes
        // the transient hit, emits 0 IoRequests, and survives subsequent cache eviction.
        let leaf2 = leaf.slice_window(0..512).expect("slice_window");
        let mut reqs2 = Vec::new();
        leaf2
            .reads(
                &RowSet::from_range(0..512),
                &scandal::plan::ReadBuffers::empty(),
                &mut reqs2,
            )
            .expect("leaf reads");
        assert!(reqs2.is_empty(), "transient cache hit should suppress I/O");
        // Charge a second segment for the full transient budget between reads and decode.
        cache.decode_segment(
            ObjectId(7),
            1,
            false,
            cache.transient_budget_bytes(),
            || Ok(PrimitiveArray::from_iter([42_i64]).into_array()),
        )?;
        assert!(cache.get_for_object(ObjectId(7), 0).is_none());
        let decoded2 = leaf2.decode(
            &RowSet::from_range(0..512),
            &scandal::plan::ReadBuffers::empty(),
            &mut decode_cx,
        )?;
        assert_eq!(decoded2.len(), 512);
        Ok(())
    })
}

#[test]
fn bounded_vortex_file_reuses_zone_stats_and_footer_tail_with_zero_accountant_leak()
-> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 16_384_i64;
        let col_a = PrimitiveArray::from_iter(0..n).into_array();
        let batch = StructArray::from_fields(&[("a", col_a)])?.into_array();
        let dtype = batch.dtype().clone();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, batch.to_array_stream())
            .await?;
        let bytes = buf.freeze();
        let file_len = bytes.len() as u64;

        // Open with a bounded SegmentBudget + HostMemoryAccountant.
        let accountant = Arc::new(TrackingAccountant::default());
        let open_budget = SegmentBudget::new(4 * 1024 * 1024)
            .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>);
        let open_sched = Arc::new(IoScheduler::new(
            IoLimits::object_storage(),
            Some(open_budget.clone()),
        ));
        let spec = ObjectSpec::object_storage("s3://bucket/bounded.vx", Some(file_len));
        let node = {
            let scope = open_sched.scope();
            let mut io_sess = scope.session();
            let mut io = IoContext::new(&scope, &mut io_sess);
            let mut open_fut = Box::pin(VortexFileNode::open(&spec, session.clone(), &mut io));
            loop {
                let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = step {
                    break Arc::new(res?);
                }
                ObjectStoreIoPump::pump_in_memory(&open_sched, &bytes);
            }
        };
        // Bounded open with a HostMemoryAccountant must NEVER retain arbitrary data segments
        // unmetered in `resident_segments`, and must release its footer transfer grant immediately.
        assert_eq!(open_budget.total_bytes(), 0);
        assert_eq!(accountant.current.load(Ordering::Acquire), 0);
        // Declarative capabilities on `VortexFileNode`: data segments are not resident under
        // an active accountant, so `preview_reads` returns `None` instead of claiming 0 reads.
        assert!(node.proves_all_rows_visible());
        assert!(
            node.preview_reads(FieldOrdinal(0), n as u64, &RowSet::from_range(0..10))
                .is_none()
        );

        // Cold-open `VortexFileNode::from_footer` also has no resident segments.
        let cold_node = Arc::new(VortexFileNode::from_footer(
            spec.clone(),
            node.footer().clone(),
            session.clone(),
        ));
        assert!(cold_node.proves_all_rows_visible());
        assert!(
            cold_node
                .preview_reads(FieldOrdinal(0), n as u64, &RowSet::from_range(0..10))
                .is_none()
        );

        // Unmetered open retains covered tail segments and advertises 0-read preview.
        let free_sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let free_node = {
            let scope = free_sched.scope();
            let mut io_sess = scope.session();
            let mut io = IoContext::new(&scope, &mut io_sess);
            let mut fut = Box::pin(VortexFileNode::open(&spec, session.clone(), &mut io));
            loop {
                let step = futures::future::poll_fn(|cx| {
                    Poll::Ready(match fut.as_mut().poll(cx) {
                        Poll::Ready(r) => Some(r),
                        Poll::Pending => None,
                    })
                })
                .await;
                if let Some(res) = step {
                    break Arc::new(res?);
                }
                ObjectStoreIoPump::pump_in_memory(&free_sched, &bytes);
            }
        };
        assert!(!free_node.resident_segments().is_empty());
        assert!(matches!(
            free_node.preview_reads(FieldOrdinal(0), n as u64, &RowSet::from_range(0..10)),
            Some(ReadPreview::Estimate(ref reads)) if reads.is_empty()
        ));

        let mut query_gets = Vec::new();
        for _ in 0..2 {
            let q_acc = Arc::new(TrackingAccountant::default());
            let q_budget = SegmentBudget::new(4 * 1024 * 1024)
                .with_accountant(Arc::clone(&q_acc) as Arc<dyn HostMemoryAccountant>);
            let q_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(q_budget.clone())));
            let filter = gt(col("a"), lit(n + 100)).bind(&dtype)?;
            let req = ScanRequest::new(Some(filter), Emit::project_all(&dtype));
            let scan = Scan::builder_with_scheduler(
                Arc::new(Plan::Lazy(Arc::clone(&cold_node) as Arc<dyn LazyNode>)),
                req,
                Arc::clone(&q_sched),
                ScanOrder::Unordered,
            )?
            .with_session(session.clone())
            .start();
            let mut worker = scan.worker();
            let mut gets = 0usize;
            let mut rows = 0usize;
            loop {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                    ScanWorkerProgress::Batch(b) => rows += b.len(),
                    ScanWorkerProgress::Yield => {}
                    ScanWorkerProgress::Blocked(_) => {
                        gets += ObjectStoreIoPump::pump_in_memory(&q_sched, &bytes);
                    }
                    ScanWorkerProgress::Done => break,
                }
            }
            assert_eq!(rows, 0);
            drop(worker);
            drop(scan);
            assert_eq!(q_budget.total_bytes(), 0);
            assert_eq!(q_acc.current.load(Ordering::Acquire), 0);
            query_gets.push(gets);
        }
        // Query 1 may fetch `zones_0` (or answer from footer stats), Query 2 must never exceed
        // Query 1 and must reuse `self.zone_stats` (0 GETs on warm query).
        assert_eq!(
            query_gets[1], 0,
            "warm bounded query should reuse cached zone_stats (gets={query_gets:?})"
        );
        Ok(())
    })
}

#[test]
fn preview_reads_and_visibility_on_field_source_and_lazy_table_file() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let col_a = PrimitiveArray::from_iter(0..2048_i64).into_array();
        let batch = StructArray::from_fields(&[("a", col_a)])?.into_array();
        let dtype = batch.dtype().clone();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .write(&mut buf, batch.to_array_stream())
            .await?;
        let bytes = buf.freeze();
        let footer = session.open_options().open_buffer(bytes)?.footer().clone();

        let lazy_all = VortexLazyTableFile::new(ObjectId(3), dtype.clone(), session.clone())
            .with_cached_footer(footer.clone());
        assert!(lazy_all.proves_all_rows_visible());
        let preview = lazy_all
            .preview_reads(FieldOrdinal(0), 2048, &RowSet::from_range(0..64))
            .expect("cached footer preview");
        let ReadPreview::Estimate(reads) = preview else {
            panic!("expected ReadPreview::Estimate on unexpanded lazy file");
        };
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].target.object, ObjectId(3));

        let custom = lazy_all
            .clone()
            .with_registry(crate::VortexLowererRegistry::new());
        assert!(!custom.proves_all_rows_visible());
        assert!(
            custom
                .preview_reads(FieldOrdinal(0), 2048, &RowSet::from_range(0..64))
                .is_none()
        );

        let indices = StrictSortedBuffer::try_new(Buffer::from_iter([0_u64, 1]))?;
        let lazy_filtered = lazy_all.with_row_filter(None, Selection::IncludeByIndex(indices));
        assert!(!lazy_filtered.proves_all_rows_visible());

        // Expanded `VortexFieldSource` exposes exact preview for flat columns.
        let cx = VortexLowerCx::for_footer(&footer, &session, ObjectId(9));
        let plan = cx.lower(footer.layout())?;
        let Plan::Struct { fields, row_count } = plan.as_ref() else {
            panic!("expected Plan::Struct");
        };
        assert_eq!(fields.object_ids(), Some(vec![ObjectId(9)]));
        let field_preview = fields
            .preview_reads(FieldOrdinal(0), *row_count, &RowSet::from_range(0..128))
            .expect("field source preview");
        let ReadPreview::Exact(field_reads) = field_preview else {
            panic!("expected ReadPreview::Exact for flat column");
        };
        assert_eq!(field_reads.len(), 1);
        assert_eq!(field_reads[0].target.object, ObjectId(9));
        assert!(
            fields
                .preview_reads(FieldOrdinal(0), *row_count - 1, &RowSet::from_range(0..128))
                .is_none()
        );
        Ok(())
    })
}

#[test]
fn ranking_bounds_avoids_shattering_when_most_zones_share_leading_bound() -> VortexResult<()> {
    let session = make_vortex_session();
    let mut ctx = session.create_execution_ctx();
    let dtype = DType::Utf8(Nullability::NonNullable);

    // 121 zones have min == "", only 2 zones have distinct bounds -> must NOT shatter.
    let mut skewed_mins = vec![""; 121];
    skewed_mins.push("alpha");
    skewed_mins.push("beta");
    let skewed_arr =
        VarBinArray::from_iter(skewed_mins.iter().map(|&s| Some(s)), dtype.clone()).into_array();
    let skewed_struct = StructArray::from_fields(&[(Stat::Min.name(), skewed_arr)])?;
    let skewed_table = VortexZoneTable::new(
        &skewed_struct,
        8_192,
        123 * 8_192,
        dtype.clone(),
        Arc::from([]),
    );
    let all_zones: Vec<usize> = (0..123).collect();
    assert!(!skewed_table.has_distinct_ranking_bounds(false, &all_zones, &mut ctx)?);

    // Clustered/sorted bounds: 120 of 123 zones strictly worse than leading bound -> MUST subdivide.
    let sorted_mins: Vec<String> = (0..123).map(|i| format!("k{i:03}")).collect();
    let sorted_arr =
        VarBinArray::from_iter(sorted_mins.iter().map(|s| Some(s.as_str())), dtype.clone())
            .into_array();
    let sorted_struct = StructArray::from_fields(&[(Stat::Min.name(), sorted_arr)])?;
    let sorted_table =
        VortexZoneTable::new(&sorted_struct, 8_192, 123 * 8_192, dtype, Arc::from([]));
    assert!(sorted_table.has_distinct_ranking_bounds(false, &all_zones, &mut ctx)?);
    Ok(())
}

#[test]
fn resident_snapshot_prelower_and_nullable_zero_null_ordering() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        let n = 16_384_i64;
        // Nullable sorted column with 0 actual nulls -> physical_ordering must detect it.
        let sorted_no_nulls =
            PrimitiveArray::new(Buffer::from_iter(0..n), Validity::AllValid).into_array();
        let unsorted = PrimitiveArray::from_iter((0..n).rev()).into_array();
        let batch =
            StructArray::from_fields(&[("k", sorted_no_nulls), ("v", unsorted)])?.into_array();
        let dtype = batch.dtype().clone();

        let file_stats = vec![
            Stat::NullCount.aggregate_fn().unwrap(),
            Stat::Sum.aggregate_fn().unwrap(),
            vortex_array::aggregate_fn::AggregateFnVTableExt::bind(
                &vortex_array::aggregate_fn::fns::is_sorted::IsSorted,
                vortex_array::aggregate_fn::fns::is_sorted::IsSortedOptions { strict: false },
            ),
        ];
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .include_nested_statistics()
            .with_file_statistics(file_stats.clone())
            .write(&mut buf, batch.to_array_stream())
            .await?;
        let bytes = buf.freeze();
        let footer = session
            .open_options()
            .open_buffer(bytes.clone())?
            .footer()
            .clone();

        let node = VortexFileNode::from_footer(
            ObjectSpec::nvme("sorted-nullable", Some(bytes.len() as u64)),
            footer.clone(),
            session.clone(),
        );
        let ordering = node
            .physical_ordering()
            .expect("nullable sorted column with NullCount == 0 must expose physical ordering");
        assert_eq!(ordering[0].column, "k");

        // Nullable sorted column with an actual null must NOT claim non-null physical ordering.
        let with_null =
            PrimitiveArray::from_option_iter([None, Some(1_i64), Some(2), Some(3)]).into_array();
        let null_batch = StructArray::from_fields(&[("k", with_null)])?.into_array();
        let mut null_buf = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .include_nested_statistics()
            .with_file_statistics(file_stats)
            .write(&mut null_buf, null_batch.to_array_stream())
            .await?;
        let null_bytes = null_buf.freeze();
        let null_footer = session
            .open_options()
            .open_buffer(null_bytes.clone())?
            .footer()
            .clone();
        let null_node = VortexFileNode::from_footer(
            ObjectSpec::nvme("sorted-with-null", Some(null_bytes.len() as u64)),
            null_footer,
            session.clone(),
        );
        assert!(null_node.physical_ordering().is_none());

        // VortexFileZoneSource exposes resident_snapshot() AND its eval_aggregates()
        // override resolves stored Sum partials immediately (Ready, not deferred through ZoneFacts).
        let file_zone = crate::VortexFileZoneSource::new(
            footer.row_count(),
            footer.statistics().cloned().map(Arc::new),
            footer.dtype().clone(),
        );
        assert!(file_zone.resident_snapshot().is_some());
        let sum_req =
            AggRequest::top_field(&dtype, FieldOrdinal(0), Stat::Sum.aggregate_fn().unwrap())?;
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = sched.scope();
        let mut io_sess = scope.session();
        let mut io = IoContext::new(&scope, &mut io_sess);
        let live = ZoneSelection::all(1);
        let agg_cols = file_zone
            .eval_aggregates(&[sum_req], &live, &mut io)
            .now_or_never()
            .expect("VortexFileZoneSource::eval_aggregates must resolve immediately")?;
        let expected_sum: i64 = (0..n).sum();
        assert_eq!(
            agg_cols[0][0]
                .as_ref()
                .and_then(|s| s.as_primitive_opt()?.as_::<i64>()),
            Some(expected_sum)
        );

        // VortexZoneSource exposes resident_snapshot() only after its stats table is decoded
        // (never for cold or raw-preloaded-only tables that still need compute-thread decoding).
        let cold_cx = VortexLowerCx::for_footer(&footer, &session, ObjectId(1));
        let col_k = footer.layout().slot(1)?.expect("k layout");
        let cold_zone =
            crate::stats::VortexZoneSource::for_layout(&col_k, &cold_cx)?.expect("zoned column k");
        assert!(cold_zone.resident_snapshot().is_none());

        let mut preloaded = rustc_hash::FxHashMap::default();
        for (idx, spec) in footer.segment_map().iter().enumerate() {
            let start = usize::try_from(spec.offset).unwrap();
            let end = start + spec.length as usize;
            preloaded.insert(
                u32::try_from(idx).unwrap(),
                BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                    &bytes.as_slice()[start..end],
                    spec.alignment,
                )),
            );
        }
        let warm_state = Arc::new(VortexSharedState::with_preloaded_segments(preloaded));
        let warm_cx = VortexLowerCx::with_state(
            builtin_lowerer_registry(),
            Arc::clone(footer.segment_map()),
            &session,
            ObjectId(2),
            Arc::new(std::sync::atomic::AtomicU64::new(1)),
            warm_state,
        );
        let warm_zone = crate::stats::VortexZoneSource::for_layout(&col_k, &warm_cx)?
            .expect("warm zoned column k");
        assert!(
            warm_zone.resident_snapshot().is_none(),
            "undecoded preloaded zone stats must not expose driver-thread resident_snapshot"
        );
        let root_k = root().bind(col_k.dtype())?;
        assert!(warm_zone.resident_proof_column(Some(&root_k))?.is_some());
        assert!(
            warm_zone.resident_snapshot().is_some(),
            "decoded zone stats must expose resident_snapshot"
        );

        // Small demanded column set pre-lowers eagerly into `resident_field_plan`.
        let req = ScanRequest::project_columns(
            &dtype,
            None,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?;
        let demand = req.for_expansion(&session).demand_for(&dtype);
        let plan = warm_cx
            .with_partitioned_struct()
            .with_demand(Some(demand))
            .lower(footer.layout())?;
        let Plan::Struct { fields, .. } = plan.as_ref() else {
            panic!("expected Plan::Struct");
        };
        assert!(
            fields.resident_field_plan(FieldOrdinal(0)).is_some(),
            "demanded column 0 must be pre-lowered into resident_field_plan"
        );
        assert!(
            fields.resident_field_plan(FieldOrdinal(1)).is_none(),
            "undemanded column 1 must remain lazy"
        );
        Ok(())
    })
}

#[test]
fn embedded_dict_on_subwindowed_flat_leaf_wraps_values_in_shared() -> VortexResult<()> {
    vx_block_on(|handle| async {
        let session = make_vortex_session().with_handle(handle);
        // Build an embedded DictArray with non-canonical (VarBin, not VarBinView) values.
        let dict_vals = VarBinArray::from_iter(
            [
                "alpha_long_prefix_0",
                "beta_long_prefix_1",
                "gamma_long_prefix_2",
            ]
            .into_iter()
            .map(Some),
            DType::Utf8(Nullability::NonNullable),
        )
        .into_array();
        assert!(!dict_vals.is_canonical());
        let codes = PrimitiveArray::from_iter((0..256_u32).map(|i| i % 3)).into_array();
        let dict = DictArray::try_new(codes, dict_vals)?.into_array();

        let ctx = vortex_array::ArrayContext::empty();
        let serialized = dict.serialize(&ctx, &session, &Default::default())?;
        let mut flat_buf = ByteBufferMut::empty();
        for buf in serialized {
            flat_buf.extend_from_slice(buf.as_slice());
        }
        let seg_bytes = flat_buf.freeze();
        let seg_len = u32::try_from(seg_bytes.len()).unwrap();
        let seg_spec = vortex_file::SegmentSpec {
            offset: 0,
            length: seg_len,
            alignment: vortex_buffer::Alignment::new(1),
        };
        let array_ctx = vortex_session::registry::ReadContext::new(ctx.to_ids());
        let flat_layout = vortex_layout::layouts::flat::FlatLayout::new(
            256,
            dict.dtype().clone(),
            vortex_layout::segments::SegmentId::from(0_u32),
            array_ctx,
        )
        .into_layout();

        let mut preloaded = rustc_hash::FxHashMap::default();
        preloaded.insert(0_u32, BufferHandle::new_host(seg_bytes));
        let state = Arc::new(
            VortexSharedState::with_preloaded_segments(preloaded).with_defer_canonical(true),
        );
        let cx = VortexLowerCx::with_state(
            builtin_lowerer_registry(),
            Arc::from([seg_spec]),
            &session,
            ObjectId(7),
            Arc::new(std::sync::atomic::AtomicU64::new(1)),
            state,
        );
        let plan = cx.lower(&flat_layout)?;
        let Plan::Leaf(leaf) = plan.as_ref() else {
            panic!("expected Plan::Leaf");
        };

        // Slice into two sibling morsel windows so `DecodedSegmentCache` caches the segment.
        let left = leaf.slice_window(0..128).expect("left slice");
        let right = leaf.slice_window(128..256).expect("right slice");
        let bufs = ReadBuffers::default();
        let mut col_cache = scandal::morsel::ColumnCache::default();
        let mut dcx = DecodeContext::new(&mut col_cache);
        let arr_left = left.decode(&RowSet::from_range(0..128), &bufs, &mut dcx)?;
        let arr_right = right.decode(&RowSet::from_range(0..128), &bufs, &mut dcx)?;

        let left_dict = arr_left.as_opt::<Dict>().expect("left DictArray");
        let right_dict = arr_right.as_opt::<Dict>().expect("right DictArray");
        assert!(
            left_dict.values().is::<scandal::morsel::Shared>(),
            "embedded non-canonical DictArray values must be wrapped in Shared"
        );
        assert!(
            vortex_array::ArrayRef::ptr_eq(left_dict.values(), right_dict.values()),
            "sibling morsels must share the same Shared values ArrayRef"
        );
        Ok(())
    })
}
