//! High-signal regression tests for Vortex declarative capabilities, zero-copy detachment,
//! bounded-memory metadata/footer reuse, decoded-cache eviction, and ranking-bound heuristics.

use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use scandal::budget::{HostMemoryAccountant, SegmentBudget};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectSpec};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{
    Emit, FieldMask, FieldOrdinal, IoContext, LazyNode, Plan, ReadPreview, RowSet, col, gt, lit,
};
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::stats::Stat;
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
        leaf.reads(&rows, &mut reqs);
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
        let canonical_slots = scandal::morsel::CanonicalSlots::default();
        let mut col_cache = scandal::morsel::ColumnCache::default();
        let mut decode_cx = scandal::plan::DecodeContext::new(&canonical_slots, &mut col_cache);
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
        leaf2.reads(&RowSet::from_range(0..512), &mut reqs2);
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
