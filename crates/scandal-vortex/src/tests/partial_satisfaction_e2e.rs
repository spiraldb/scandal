//! Slice 4A E2E Proof #1 (Vortex): 10-zone partial-morsel satisfaction (`ConjunctSatisfaction::Partial`)
//! and projected-filter coalescing over a real multi-zone Vortex `ZonedLayout` file.
//!
//! Layout (`1` single 10-zone morsel `0..2560`, `ZONES = 10`, `ZONE_ROWS = 256`):
//! - Zones `0..9` (`0..2304`): `filter_col` in `100..356` (`min >= 100 >= 50` -> 100% satisfied!).
//! - Zone `9` (`2304..2560`): `filter_col` in `0..256` (`0..50` fails, `50..256` matches -> boundary!).
//!
//! Verifies:
//! 1. Unprojected filter column (`SELECT payload_col WHERE filter_col >= 50`):
//!    `ConjunctSatisfaction::Partial(0..2304)` skips physical I/O and decode on ALL 9 interior
//!    `filter_col` data segments (`0` overlaps with zones `0..9`) and reads ONLY zone `9`!
//! 2. Projected-filter coalescing (`SELECT filter_col, payload_col WHERE filter_col >= 50`):
//!    `filter_col` is read & cached ONCE across `active_rows` (`10` segment GETs total, `1` GET on
//!    boundary zone `9`, never double-fetched for filter + projection) and sliced in-memory for
//!    boundary predicate evaluation.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::ops::Range;
use std::sync::Arc;

use crate::VortexPlanBuilder;
use bytes::Bytes;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalRead};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, bound};
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure};
use vortex_expr::stats::StatsSession;
use vortex_file::{
    Footer, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings,
};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::flat::Flat;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

const ZONES: usize = 10;
const ZONE_ROWS: usize = 256;
const TOTAL_ROWS: usize = ZONES * ZONE_ROWS;

fn make_vortex_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<MemorySession>()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<AggregateFnSession>()
        .with::<StatsSession>()
        .with::<KernelSession>()
        .with::<RuntimeSession>();
    register_default_encodings(&session);
    session
}

fn ranges_overlap(a: &Range<u64>, b: &Range<u64>) -> bool {
    a.start < b.end && b.start < a.end
}

fn extract_filter_col_zone_segment_ranges(footer: &Footer) -> VortexResult<Vec<Range<u64>>> {
    let root = footer.layout();
    let filter_layout = root.children()?[0].clone();
    vortex_ensure!(
        filter_layout.as_opt::<Zoned>().is_some(),
        "expected Zoned layout on filter_col"
    );
    let data_child = filter_layout.children()?[0].clone();
    let seg_map = footer.segment_map();

    let mut zone_ranges = Vec::new();
    if data_child.as_opt::<Chunked>().is_some() {
        for ch in data_child.children()? {
            let flat = ch
                .as_opt::<Flat>()
                .ok_or_else(|| vortex_error::vortex_err!("expected Flat zone child"))?;
            let seg_idx = usize::try_from(*flat.segment_id()).unwrap_or(usize::MAX);
            let spec = seg_map
                .get(seg_idx)
                .ok_or_else(|| vortex_error::vortex_err!("missing segment {seg_idx}"))?;
            zone_ranges.push(spec.offset..(spec.offset + u64::from(spec.length)));
        }
    } else {
        vortex_bail!("expected Chunked layout of 10 Flat zones under ZonedLayout");
    }
    Ok(zone_ranges)
}

#[test]
fn ten_zone_vortex_partial_satisfaction_skips_9_interior_zones_and_coalesces_projected_filter()
-> VortexResult<()> {
    let session = make_vortex_session();

    let mut chunks = Vec::with_capacity(ZONES);
    let mut expected_filter = Vec::new();
    let mut expected_payload = Vec::new();
    for z in 0..ZONES {
        let mut f_vals = Vec::with_capacity(ZONE_ROWS);
        let mut p_vals = Vec::with_capacity(ZONE_ROWS);
        for r in 0..ZONE_ROWS {
            let global_row = i64::try_from(z * ZONE_ROWS + r).unwrap_or(0);
            let f_val = if z < 9 {
                100 + i64::try_from(r).unwrap_or(0)
            } else {
                i64::try_from(r).unwrap_or(0)
            };
            let p_val = global_row * 10;
            f_vals.push(f_val);
            p_vals.push(p_val);
            if f_val >= 50 {
                expected_filter.push(f_val);
                expected_payload.push(p_val);
            }
        }
        chunks.push(
            StructArray::try_new(
                FieldNames::from(["filter_col", "payload_col"]),
                vec![
                    PrimitiveArray::from_iter(f_vals).into_array(),
                    PrimitiveArray::from_iter(p_vals).into_array(),
                ],
                ZONE_ROWS,
                Validity::NonNullable,
            )?
            .into_array(),
        );
    }
    assert_eq!(expected_payload.len(), 2_510);

    let schema_dt: DType = chunks[0].dtype().clone();
    let chunked = ChunkedArray::try_new(chunks, schema_dt.clone())?.into_array();

    let sess_w = session.clone();
    let vx_bytes = vx_block_on(|handle| async move {
        let sess = sess_w.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(ZONE_ROWS)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, chunked.to_array_stream())
            .await?;
        Ok::<_, vortex_error::VortexError>(Bytes::copy_from_slice(out.freeze().as_slice()))
    })?;

    // =========================================================================
    // Case 1: Unprojected filter column (`SELECT payload_col WHERE filter_col >= 50`)
    // Single 10-zone morsel (`target_morsel_rows = TOTAL_ROWS = 2560`)!
    // =========================================================================
    let pred_unproj = bound::gt_eq(
        bound::col("filter_col", schema_dt.clone()),
        bound::lit(50_i64),
    );
    let request_unproj = ScanRequest::project_columns(
        &schema_dt,
        Some(pred_unproj),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;

    let sched1 = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj1 = sched1.register(ObjectSpec::new(
        ObjectIdentity::named("ten_zone_unproj.vortex"),
        16,
        None,
        Some(vx_bytes.len() as u64),
    ));
    let drv1 = MemoryObjectDriver::new();
    drv1.insert(obj1, vx_bytes.clone());

    let (footer1, plan1) = {
        let scope = sched1.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        let builder = VortexPlanBuilder::new(session.clone(), obj1)
            .with_initial_read_size(256)
            .with_target_morsel_rows(Some(TOTAL_ROWS as u64));
        let expansion = request_unproj.for_expansion(&session);
        let mut fut = std::pin::pin!(builder.open_pruned_sans_io(
            Some(vx_bytes.len() as u64),
            expansion.open_conjuncts(),
            &mut node_io,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
                break res?;
            }
            let mut prs: Vec<PhysicalRead> = Vec::new();
            sched1.take_reads(32, &mut prs);
            for pr in prs {
                let id = pr.id;
                if let Some(r) = drv1.execute_read_sync(pr) {
                    sched1.complete(id, r);
                }
            }
        }
    };

    let filter_zone_ranges = extract_filter_col_zone_segment_ranges(&footer1)?;
    vortex_ensure!(
        filter_zone_ranges.len() == ZONES,
        "expected {ZONES} filter_col data segments, got {}",
        filter_zone_ranges.len()
    );
    let interior_filter_ranges = &filter_zone_ranges[0..9];
    let boundary_filter_range = &filter_zone_ranges[9];

    let scan1 = Scan::builder_with_scheduler(
        plan1,
        request_unproj,
        Arc::clone(&sched1),
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();
    let mut worker1 = scan1.worker();
    let mut scan1_read_ranges: Vec<Range<u64>> = Vec::new();
    let mut scan1_batches = Vec::new();
    loop {
        match worker1.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker1.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => scan1_batches.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        let mut prs: Vec<PhysicalRead> = Vec::new();
        sched1.take_reads(32, &mut prs);
        for pr in prs {
            if let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } = pr.read
            {
                scan1_read_ranges.push(offset..(offset + u64::from(len)));
            }
            let id = pr.id;
            if let Some(r) = drv1.execute_read_sync(pr) {
                sched1.complete(id, r);
            }
        }
    }

    for (z, forbidden) in interior_filter_ranges.iter().enumerate() {
        let hit = scan1_read_ranges
            .iter()
            .any(|rr| ranges_overlap(rr, forbidden));
        assert!(
            !hit,
            "Unprojected filter_col interior zone {z} ({forbidden:?}) MUST NOT be read! Reads: {scan1_read_ranges:?}"
        );
    }
    let boundary_reads1 = scan1_read_ranges
        .iter()
        .filter(|rr| ranges_overlap(rr, boundary_filter_range))
        .count();
    assert_eq!(
        boundary_reads1, 1,
        "Boundary zone 9 of filter_col must be read exactly once!"
    );

    let mut ctx = ExecutionCtx::new(session.clone());
    let mut got_payload1 = Vec::new();
    for b in scan1_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let p = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        got_payload1.extend_from_slice(p.as_slice::<i64>());
    }
    assert_eq!(got_payload1, expected_payload);

    // =========================================================================
    // Case 2: Projected-filter coalescing (`SELECT filter_col, payload_col WHERE filter_col >= 50`)
    // `filter_col` IS projected -> read ONCE across `active_rows` (`10` segment GETs, `1` on zone 9,
    // NEVER fetched twice for filter + projection!) and sliced in-memory for zone 9 evaluation!
    // =========================================================================
    let pred_proj = bound::gt_eq(
        bound::col("filter_col", schema_dt.clone()),
        bound::lit(50_i64),
    );
    let request_proj = ScanRequest::project_columns(
        &schema_dt,
        Some(pred_proj),
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1)]),
    )?;

    let sched2 = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj2 = sched2.register(ObjectSpec::new(
        ObjectIdentity::named("ten_zone_proj.vortex"),
        16,
        None,
        Some(vx_bytes.len() as u64),
    ));
    let drv2 = MemoryObjectDriver::new();
    drv2.insert(obj2, vx_bytes);

    let (_, plan2) = {
        let scope = sched2.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        let builder = VortexPlanBuilder::new(session.clone(), obj2)
            .with_initial_read_size(256)
            .with_target_morsel_rows(Some(TOTAL_ROWS as u64));
        let expansion = request_proj.for_expansion(&session);
        let mut fut = std::pin::pin!(builder.open_pruned_sans_io(
            None,
            expansion.open_conjuncts(),
            &mut node_io,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
                break res?;
            }
            let mut prs: Vec<PhysicalRead> = Vec::new();
            sched2.take_reads(32, &mut prs);
            for pr in prs {
                let id = pr.id;
                if let Some(r) = drv2.execute_read_sync(pr) {
                    sched2.complete(id, r);
                }
            }
        }
    };

    let scan2 = Scan::builder_with_scheduler(
        plan2,
        request_proj,
        Arc::clone(&sched2),
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();
    let mut worker2 = scan2.worker();
    let mut scan2_read_ranges: Vec<Range<u64>> = Vec::new();
    let mut scan2_batches = Vec::new();
    loop {
        match worker2.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker2.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => scan2_batches.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        let mut prs: Vec<PhysicalRead> = Vec::new();
        sched2.take_reads(32, &mut prs);
        for pr in prs {
            if let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } = pr.read
            {
                scan2_read_ranges.push(offset..(offset + u64::from(len)));
            }
            let id = pr.id;
            if let Some(r) = drv2.execute_read_sync(pr) {
                sched2.complete(id, r);
            }
        }
    }

    for (z, z_range) in filter_zone_ranges.iter().enumerate() {
        let count = scan2_read_ranges
            .iter()
            .filter(|rr| ranges_overlap(rr, z_range))
            .count();
        assert_eq!(
            count, 1,
            "Projected-filter coalescing must read filter_col zone {z} ONCE (not twice!), got {count}"
        );
    }

    let mut got_filter2 = Vec::new();
    let mut got_payload2 = Vec::new();
    for b in scan2_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let f = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let p = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        got_filter2.extend_from_slice(f.as_slice::<i64>());
        got_payload2.extend_from_slice(p.as_slice::<i64>());
    }
    assert_eq!(got_filter2, expected_filter);
    assert_eq!(got_payload2, expected_payload);

    Ok(())
}

/// `#542` Regression: Staggered zone boundaries across columns (`col a` has 1 zone `[0..100)` with
/// `50` nulls + `50` non-nulls -> `null_count = 50`; `col b` has 2 staggered zones `[0..50)` and
/// `[50..100)`). `VortexZonePruner::prune_windows` MUST project `null_count` via `project_to_subrange`
/// (`None` on strict sub-spans!) so `WHERE a IS NOT NULL` NEVER falsely treats `null_count == 50 == z_rows`!
#[test]
fn staggered_zone_partial_null_never_false_prunes_is_not_null() -> VortexResult<()> {
    use scandal::plan::AggregateFnVTableExt;
    use std::num::NonZeroUsize;
    use vortex_array::aggregate_fn::fns::{max::Max, min::Min, null_count::NullCount};
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::collect::CollectStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};

    let session = make_vortex_session();
    let one = NonZeroUsize::new(1).expect("non-zero");
    let block_100 = NonZeroUsize::new(100).expect("100");
    let block_50 = NonZeroUsize::new(50).expect("50");

    let agg_fns = Arc::from([
        Min.bind(scandal::plan::NumericalAggregateOpts::default()),
        Max.bind(scandal::plan::NumericalAggregateOpts::default()),
        NullCount.bind(scandal::plan::AggregateEmptyOptions),
    ]);
    let writer_a = Arc::new(ZonedStrategy::new(
        ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
        CollectStrategy::new(FlatLayoutStrategy::default()),
        ZonedLayoutOptions {
            block_size: block_100,
            aggregate_fns: Some(Arc::clone(&agg_fns)),
            concurrency: one,
        },
    ));
    let writer_b = Arc::new(ZonedStrategy::new(
        ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
        CollectStrategy::new(FlatLayoutStrategy::default()),
        ZonedLayoutOptions {
            block_size: block_50,
            aggregate_fns: Some(agg_fns),
            concurrency: one,
        },
    ));

    // 100 rows: rows `0..50` have `a = NULL`, rows `50..100` have `a = Some(1000 + i)`!
    let a_vals: Vec<Option<i64>> = (0..100_i64)
        .map(|i| if i < 50 { None } else { Some(1_000 + i) })
        .collect();
    let b_vals: Vec<i64> = (0..100_i64).collect();
    let st_arr = StructArray::try_new(
        FieldNames::from(["a", "b"]),
        vec![
            PrimitiveArray::from_option_iter(a_vals).into_array(),
            PrimitiveArray::from_iter(b_vals).into_array(),
        ],
        100,
        Validity::NonNullable,
    )?
    .into_array();
    let schema_dt = st_arr.dtype().clone();

    let sess_w = session.clone();
    let vx_bytes = vx_block_on(|handle| async move {
        let sess = sess_w.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(50)
            .with_data_block_target_bytes(None)
            .with_field_writer(scandal::plan::FieldPath::from_name("a"), writer_a)
            .with_field_writer(scandal::plan::FieldPath::from_name("b"), writer_b)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, st_arr.to_array_stream())
            .await?;
        Ok::<_, vortex_error::VortexError>(Bytes::copy_from_slice(out.freeze().as_slice()))
    })?;

    // `WHERE a IS NOT NULL AND b >= 0` touches BOTH columns `a` and `b` so `VortexZonePruner::prune_windows`
    // builds elementary spans `[0..50)` and `[50..100)` across staggered `ZonedLayout`s!
    let pred = scandal::plan::and(
        scandal::plan::not(scandal::plan::is_null(scandal::plan::col("a"))),
        scandal::plan::gt_eq(scandal::plan::col("b"), scandal::plan::lit(0_i64)),
    )
    .bind(&schema_dt)?;
    let request = ScanRequest::project_columns(
        &schema_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("staggered_zones.vortex"),
        16,
        None,
        Some(vx_bytes.len() as u64),
    ));
    let drv = MemoryObjectDriver::new();
    drv.insert(obj, vx_bytes.clone());

    let (_, plan) = {
        let scope = sched.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        let builder = VortexPlanBuilder::new(session.clone(), obj);
        let expansion = request.for_expansion(&session);
        let mut fut = std::pin::pin!(builder.open_pruned_sans_io(
            Some(vx_bytes.len() as u64),
            expansion.open_conjuncts(),
            &mut node_io,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        loop {
            if let std::task::Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
                break res?;
            }
            let mut prs: Vec<PhysicalRead> = Vec::new();
            sched.take_reads(32, &mut prs);
            for pr in prs {
                let id = pr.id;
                if let Some(r) = drv.execute_read_sync(pr) {
                    sched.complete(id, r);
                }
            }
        }
    };

    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?
            .with_session(session.clone())
            .start();
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        let mut prs: Vec<PhysicalRead> = Vec::new();
        sched.take_reads(32, &mut prs);
        for pr in prs {
            let id = pr.id;
            if let Some(r) = drv.execute_read_sync(pr) {
                sched.complete(id, r);
            }
        }
    }

    let mut ctx = ExecutionCtx::new(session);
    let mut got_a = Vec::new();
    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let a_col = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        got_a.extend_from_slice(a_col.as_slice::<i64>());
    }
    let expected_a: Vec<i64> = (50..100_i64).map(|i| 1_000 + i).collect();
    assert_eq!(
        got_a, expected_a,
        "Staggered Vortex zones MUST NOT falsely prune 50 non-null rows under WHERE a IS NOT NULL!"
    );
    Ok(())
}
