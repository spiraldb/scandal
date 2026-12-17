//! End-to-end zero-recompression `VortexPassthroughWriter` LSM compaction tests.
//!
//! Compacts 4 overlapping sorted Vortex SSTs (`512`-row zones, ~60% disjoint cold zones + ~40%
//! overlapping hot-key zones) containing:
//! - `key: i64` (`FoR` + `FastLanes` bit-packing),
//! - `seq: i64` (`FoR` + `FastLanes` bit-packing),
//! - `metric: f64` (`ALP` lossless decimal floating-point compression),
//! - `payload: Utf8` (`FSST` / `Zstd` string compression),
//! - plus `ZonedLayout` per-zone statistics (`Min`, `Max`, `NanCount`, `NullCount`)!
//!
//! Verifies all 3 `DuplicateKeyPolicy` modes (`KeepAll`, `LastWriteWins`, `Combine(SumNumeric)`):
//! 1. Writes a real `.vortex` file to disk (`tempfile::NamedTempFile` / `TempDir`).
//! 2. Reads the compacted `.vortex` file unmodified with **upstream `vortex-file`** (`open_options().open_path(...)`
//!    including filtered `ZonedLayout` predicate pushdown!).
//! 3. Reads the compacted `.vortex` file with **`scandal-vortex`** (`VortexPlanBuilder` + `Scan`
//!    AND zone-pruned `VortexZonePruner` filter scan!).
//! 4. Asserts **100% bit-exact row & value parity** against an in-memory reference oracle AND
//!    asserts `write_stats.passthrough_zones > 0` and **`write_stats.passthrough_bytes_copied > 0`**!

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

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::io;
use std::sync::Arc;
use std::task::Poll;

use bytes::Bytes;
use futures::TryStreamExt;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ChunkedArray, DictArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames, Nullability};
use vortex_array::memory::{BufferAllocatorRef, MemorySession};
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{BufferMut, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_expr::{gt_eq, lt_eq, root};
use vortex_file::{
    OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings,
};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_io::{IoBuf, VortexWrite};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::Chunked;
use vortex_layout::layouts::dict::Dict;
use vortex_layout::layouts::zoned::Zoned;
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use crate::{VortexMergeExt, VortexPassthroughWriter, VortexPlanBuilder};
use scandal::host::{HostIoDriver, LocalFileDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::{DuplicateKeyPolicy, SortOrder, ZoneKeySpan};
use scandal::operator::merge::{Merge, MergeStats, PayloadCombineMode};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, bound};

const ZONE_ROWS: usize = 512;

#[derive(Default)]
struct RecordingSink {
    bytes: ByteBufferMut,
    ends: Vec<u64>,
    fail_first: bool,
    fail_shutdown: bool,
    flushed: bool,
    finalized: bool,
}

impl VortexWrite for RecordingSink {
    async fn write_all<B: IoBuf>(&mut self, buffer: B) -> io::Result<B> {
        self.bytes.extend_from_slice(buffer.as_slice());
        self.ends.push(self.bytes.len() as u64);
        if self.fail_first && self.ends.len() == 1 {
            return Err(io::Error::other("injected first write failure"));
        }
        Ok(buffer)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.flushed = true;
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        assert!(self.flushed && !self.finalized);
        if self.fail_shutdown {
            return Err(io::Error::other("injected upload commit failure"));
        }
        self.finalized = true;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
struct CompactRow {
    key: i64,
    seq: i64,
    /// Decimal float (`(k % 1000) as f64 * 0.25`) exercising Vortex `ALP` compression!
    metric_bits: u64,
    /// Structured high-entropy URL/log string exercising Vortex `FSST` / `Zstd` compression!
    payload: String,
}

impl Eq for CompactRow {}

fn make_session() -> VortexSession {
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
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_layout::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session
}

fn build_struct_array(rows: &[CompactRow]) -> VortexResult<StructArray> {
    let n = rows.len();
    let mut keys = BufferMut::<i64>::with_capacity(n);
    let mut seqs = BufferMut::<i64>::with_capacity(n);
    let mut metrics = BufferMut::<f64>::with_capacity(n);
    let mut payloads = VarBinViewBuilder::with_capacity_in(
        DType::Utf8(Nullability::NonNullable),
        n,
        BufferAllocatorRef::static_ref().clone(),
    );

    for r in rows {
        keys.push(r.key);
        seqs.push(r.seq);
        metrics.push(f64::from_bits(r.metric_bits));
        payloads.append_value(r.payload.as_bytes());
    }

    let names: FieldNames = ["key", "seq", "metric", "payload"].into_iter().collect();
    let cols: Vec<ArrayRef> = vec![
        PrimitiveArray::new(keys.freeze(), Validity::NonNullable).into_array(),
        PrimitiveArray::new(seqs.freeze(), Validity::NonNullable).into_array(),
        PrimitiveArray::new(metrics.freeze(), Validity::NonNullable).into_array(),
        payloads.finish(),
    ];
    StructArray::try_new(names, cols, n, Validity::NonNullable)
}

async fn write_sst_bytes(
    session: &VortexSession,
    rows: &[CompactRow],
    dict_payload: bool,
) -> VortexResult<ByteBuffer> {
    let arr = build_struct_array(rows)?;
    let strategy = WriteStrategyBuilder::from_session(session)
        .with_row_block_size(ZONE_ROWS)
        .with_data_block_target_bytes(None)
        // Control the layout explicitly. The probe only selects the strategy,
        // so identity codes suffice even when the compressor prefers FSST.
        .with_probe_compressor(move |sample: &ArrayRef, _: &mut ExecutionCtx| {
            if dict_payload && matches!(sample.dtype(), DType::Utf8(_)) {
                let codes = PrimitiveArray::from_iter(0..sample.len() as u64).into_array();
                return DictArray::try_new(codes, sample.clone()).map(IntoArray::into_array);
            }
            Ok(sample.clone())
        })
        .build();
    let mut out = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .with_strategy(strategy)
        .write(&mut out, arr.into_array().to_array_stream())
        .await?;
    Ok(out.freeze())
}

fn decode_compact_rows(arr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<CompactRow>> {
    let st = arr.clone().execute::<StructArray>(ctx)?;
    let n = st.len();
    let k_prim = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let s_prim = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let m_prim = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    let p_vbv = st
        .unmasked_field(3)
        .clone()
        .execute::<VarBinViewArray>(ctx)?;

    let k_slice = k_prim.as_slice::<i64>();
    let s_slice = s_prim.as_slice::<i64>();
    let m_slice = m_prim.as_slice::<f64>();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let b = p_vbv.bytes_at(i);
        let payload = std::str::from_utf8(b.as_slice())
            .map_err(|e| vortex_err!("{e}"))?
            .to_owned();
        out.push(CompactRow {
            key: k_slice[i],
            seq: s_slice[i],
            metric_bits: m_slice[i].to_bits(),
            payload,
        });
    }
    Ok(out)
}

fn make_zone_rows(base_key: i64, stride: i64, run_id: i64) -> Vec<CompactRow> {
    (0..ZONE_ROWS as i64)
        .map(|i| {
            let k = base_key + i * stride;
            let metric = ((k % 1_000) as f64) * 0.25 + (run_id as f64) * 1.5;
            // Unique structured URL+UUID-like strings with shared prefixes so Vortex chooses FSST!
            let payload = format!(
                "https://lsm.scandal.example/v2/tenant-{:04}/sst-run-{run_id}/obj-{k:08}/hash-{:016x}",
                (k * 31 + run_id) % 4096,
                (k as u64)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(run_id as u64)
            );
            CompactRow {
                key: k,
                seq: run_id * 1_000_000 + i,
                metric_bits: metric.to_bits(),
                payload,
            }
        })
        .collect()
}

fn oracle_compact(
    runs: &[Vec<CompactRow>],
    duplicate_key_policy: DuplicateKeyPolicy,
) -> Vec<CompactRow> {
    match duplicate_key_policy {
        DuplicateKeyPolicy::KeepAll => {
            let mut tagged: Vec<(i64, usize, CompactRow)> = Vec::new();
            for (r_idx, rows) in runs.iter().enumerate() {
                for r in rows {
                    tagged.push((r.key, r_idx, r.clone()));
                }
            }
            tagged.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            tagged.into_iter().map(|(_, _, r)| r).collect()
        }
        DuplicateKeyPolicy::LastWriteWins => {
            let mut map: BTreeMap<i64, CompactRow> = BTreeMap::new();
            for rows in runs {
                for r in rows {
                    map.insert(r.key, r.clone());
                }
            }
            map.into_values().collect()
        }
        DuplicateKeyPolicy::Combine => {
            let mut map: BTreeMap<i64, CompactRow> = BTreeMap::new();
            for rows in runs {
                for r in rows {
                    map.entry(r.key)
                        .and_modify(|cur| {
                            cur.seq += r.seq;
                            let sum_m =
                                f64::from_bits(cur.metric_bits) + f64::from_bits(r.metric_bits);
                            cur.metric_bits = sum_m.to_bits();
                            cur.payload.clone_from(&r.payload);
                        })
                        .or_insert_with(|| r.clone());
                }
            }
            map.into_values().collect()
        }
    }
}

async fn read_with_upstream_vortex_file(
    session: &VortexSession,
    path: &std::path::Path,
) -> VortexResult<Vec<CompactRow>> {
    let vxf = session.open_options().open_path(path).await?;
    let chunks: Vec<ArrayRef> = vxf.scan()?.into_array_stream()?.try_collect().await?;
    let mut ctx = session.create_execution_ctx();
    if chunks.is_empty() {
        return Ok(Vec::new());
    }
    let dt = chunks[0].dtype().clone();
    let arr = ChunkedArray::try_new(chunks, dt)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_array();
    decode_compact_rows(&arr, &mut ctx)
}

async fn read_filtered_with_upstream_vortex_file(
    session: &VortexSession,
    path: &std::path::Path,
    lo_key: i64,
    hi_key: i64,
) -> VortexResult<Vec<CompactRow>> {
    let vxf = session.open_options().open_path(path).await?;
    let filter_expr = vortex_expr::and(
        gt_eq(
            vortex_expr::get_item("key", root()),
            vortex_expr::lit(lo_key),
        ),
        lt_eq(
            vortex_expr::get_item("key", root()),
            vortex_expr::lit(hi_key),
        ),
    )
    .bind(vxf.dtype())?;
    let chunks: Vec<ArrayRef> = vxf
        .scan()?
        .with_filter(filter_expr)
        .into_array_stream()?
        .try_collect()
        .await?;
    let mut ctx = session.create_execution_ctx();
    if chunks.is_empty() {
        return Ok(Vec::new());
    }
    let dt = chunks[0].dtype().clone();
    let arr = ChunkedArray::try_new(chunks, dt)?
        .into_array()
        .execute::<Canonical>(&mut ctx)?
        .into_array();
    decode_compact_rows(&arr, &mut ctx)
}

async fn read_with_scandal_vortex(
    session: &VortexSession,
    path: &std::path::Path,
    key_filter: Option<(i64, i64)>,
) -> VortexResult<(Vec<CompactRow>, usize)> {
    let file_len = std::fs::metadata(path)
        .map_err(|e| vortex_err!("stat failed: {e}"))?
        .len();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let oid = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique(path.to_string_lossy().as_ref()),
        64,
        None,
        Some(file_len),
    ));
    let driver = LocalFileDriver::new();
    driver
        .register_file(oid, path)
        .map_err(|e| vortex_err!("register_file failed: {e}"))?;

    let root_dt = DType::Struct(
        vortex_array::dtype::StructFields::new(
            ["key", "seq", "metric", "payload"].into_iter().collect(),
            vec![
                DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
                DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
                DType::Primitive(vortex_array::dtype::PType::F64, Nullability::NonNullable),
                DType::Utf8(Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let pred = key_filter.map(|(lo, hi)| {
        bound::and(
            bound::gt_eq(bound::col("key", root_dt.clone()), bound::lit(lo)),
            bound::lt_eq(bound::col("key", root_dt.clone()), bound::lit(hi)),
        )
    });
    let request = ScanRequest::project_columns(&root_dt, pred, ColumnSelection::all())?;

    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let builder = VortexPlanBuilder::new(session.clone(), oid)
        .with_initial_read_size(1_024)
        .with_target_morsel_rows(Some(ZONE_ROWS as u64));
    let mut open_fut = Box::pin(async {
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        builder
            .open_for(
                Some(file_len),
                Some(&request.for_expansion(session)),
                &mut node_io,
            )
            .await
    });
    let (_footer, plan) = loop {
        let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
            Poll::Ready(r) => Poll::Ready(Some(r)),
            Poll::Pending => Poll::Ready(None),
        })
        .await;
        if let Some(res) = step {
            break res?;
        }
        driver
            .drive_sync(&scheduler, 64)
            .expect("compatible scheduler");
    };
    drop(open_fut);

    let gets_after_open = driver.total_gets();
    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?
            .with_session(session.clone())
            .start(),
    );
    let mut w = scan.worker();
    let mut ctx = session.create_execution_ctx();
    let mut rows = Vec::new();
    loop {
        match w.step()? {
            ScanWorkerProgress::Compute(work) => {
                w.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => rows.extend(decode_compact_rows(&arr, &mut ctx)?),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                driver
                    .drive_sync(&scheduler, 64)
                    .expect("compatible scheduler");
            }
            ScanWorkerProgress::Done => break,
        }
    }
    let data_gets = driver.total_gets().saturating_sub(gets_after_open);
    Ok((rows, data_gets))
}

async fn run_four_sst_compaction_suite(session: &VortexSession) -> VortexResult<()> {
    let temp_dir = tempfile::tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;

    // Construct 4 sorted SST runs (`15` zones total = `7,680` input rows; `9 / 15 = 60%` disjoint
    // cold zones + `6 / 15 = 40%` overlapping hot zones across runs 0..3):
    // - Run 0 (oldest, 4 zones): [0..512), [1_000..1_512), [10_000..10_512) (overlap), [30_000..30_512)
    // - Run 1 (4 zones):         [2_000..2_512), [10_128..10_640) (overlap), [20_000..20_512) (overlap), [40_000..40_512)
    // - Run 2 (4 zones):         [3_000..3_512), [10_256..10_768) (overlap), [20_200..20_712) (overlap), [50_000..50_512)
    // - Run 3 (newest, 3 zones): [4_000..4_512), [10_384..10_896) (overlap), [60_000..60_512)
    let mut run0 = Vec::new();
    run0.extend(make_zone_rows(0, 1, 0));
    run0.extend(make_zone_rows(1_000, 1, 0));
    run0.extend(make_zone_rows(10_000, 1, 0));
    run0.extend(make_zone_rows(30_000, 1, 0));

    let mut run1 = Vec::new();
    run1.extend(make_zone_rows(2_000, 1, 1));
    run1.extend(make_zone_rows(10_128, 1, 1));
    run1.extend(make_zone_rows(20_000, 1, 1));
    run1.extend(make_zone_rows(40_000, 1, 1));

    let mut run2 = Vec::new();
    run2.extend(make_zone_rows(3_000, 1, 2));
    run2.extend(make_zone_rows(10_256, 1, 2));
    run2.extend(make_zone_rows(20_200, 1, 2));
    run2.extend(make_zone_rows(50_000, 1, 2));

    let mut run3 = Vec::new();
    run3.extend(make_zone_rows(4_000, 1, 3));
    run3.extend(make_zone_rows(10_384, 1, 3));
    run3.extend(make_zone_rows(60_000, 1, 3));

    let raw_runs = [run0, run1, run2, run3];
    let mut sst_buffers = Vec::with_capacity(4);
    for r in &raw_runs {
        sst_buffers.push(write_sst_bytes(session, r, false).await?);
    }

    let sort_order = SortOrder::ascending_sql();

    for (label, duplicate_key_policy) in [
        ("keep_all", DuplicateKeyPolicy::KeepAll),
        ("last_write_wins", DuplicateKeyPolicy::LastWriteWins),
        ("combine_sum", DuplicateKeyPolicy::Combine),
    ] {
        let expected = oracle_compact(&raw_runs, duplicate_key_policy);

        // Register all 4 SSTs on a sans-IO `IoScheduler` + `MemoryObjectDriver` (`coalesce: None`
        // + small 512B initial read so segment fetches are tracked with 100% precision).
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let mem_driver = MemoryObjectDriver::new();
        let mut merge_runs = Vec::with_capacity(4);

        for (idx, sst_buf) in sst_buffers.iter().enumerate() {
            let name = format!("sst_{label}_{idx}.vortex");
            let sz = u64::try_from(sst_buf.len()).unwrap_or(0);
            let oid = scheduler.register(ObjectSpec::new(
                ObjectIdentity::named(name),
                64,
                None,
                Some(sz),
            ));
            mem_driver.insert(oid, Bytes::copy_from_slice(sst_buf.as_slice()));

            let scope = scheduler.scope();
            let mut io_sess = scope.session();
            let builder = VortexPlanBuilder::new(session.clone(), oid)
                .with_initial_read_size(512)
                .with_target_morsel_rows(None);
            let mut open_fut = Box::pin(async {
                let mut node_io = IoContext::new(&scope, &mut io_sess);
                builder.open_run(&mut node_io).await
            });
            let vmr = loop {
                let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                    Poll::Ready(r) => Poll::Ready(Some(r)),
                    Poll::Pending => Poll::Ready(None),
                })
                .await;
                if let Some(res) = step {
                    break res?;
                }
                mem_driver
                    .drive_sync(&scheduler, 64)
                    .expect("compatible scheduler");
            };
            merge_runs.push(vmr);
        }

        let file_dtype = merge_runs[0].footer().dtype().clone();
        let mut merge = Merge::<i64>::builder_vortex_runs(
            merge_runs.clone(),
            FieldOrdinal(0),
            ColumnSelection::all(),
            sort_order,
            duplicate_key_policy,
            Arc::clone(&scheduler),
        )?
        .with_payload_combine_mode(PayloadCombineMode::SumNumeric);
        // Deliberately split overlap groups across unaligned physical pages.
        if duplicate_key_policy == DuplicateKeyPolicy::Combine {
            merge = merge.with_window_rows(193);
        }
        let mut merge = merge.start()?;

        if duplicate_key_policy == DuplicateKeyPolicy::KeepAll {
            // A single disjoint run would otherwise splice all four columns
            // even though the merge only requested the key.
            let run = merge_runs[0].clone();
            let plan = run.plan_on(&scheduler)?;
            let spans = vec![(
                0..plan.row_domain().estimated_rows(),
                ZoneKeySpan::Bounded {
                    min: i64::MIN,
                    max: i64::MAX,
                    has_nulls: false,
                },
            )];
            let mut partial = Merge::<i64>::open_runs(
                vec![(plan, Some(spans))],
                FieldOrdinal(0),
                ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
                sort_order,
                duplicate_key_policy,
                Arc::clone(&scheduler),
            )?;
            let partial_writer = VortexPassthroughWriter::try_with_zone_block_rows(
                session.clone(),
                vec![run],
                file_dtype.clone(),
                ZONE_ROWS,
            )?;
            let mut sink = ByteBufferMut::empty();
            let gets_before = mem_driver.total_gets();
            let result = partial_writer
                .compact(&mut partial, &mem_driver, &mut sink)
                .await;
            assert!(matches!(result, Err(e) if e.to_string().contains("full merge projection")));
            assert!(sink.is_empty());
            assert_eq!(mem_driver.total_gets(), gets_before);
            assert_eq!(partial.stats(), MergeStats::default());

            // Files 0 and 1 have identical schemas and lengths but different keys.
            // A rejected binding must leave this same merge usable below.
            let mut swapped = merge_runs.clone();
            swapped.swap(0, 1);
            let wrong_writer = VortexPassthroughWriter::try_with_zone_block_rows(
                session.clone(),
                swapped,
                file_dtype.clone(),
                ZONE_ROWS,
            )?;
            let gets_before = mem_driver.total_gets();
            let mut sink = ByteBufferMut::empty();
            let result = wrong_writer
                .compact(&mut merge, &mem_driver, &mut sink)
                .await;
            assert!(result.is_err());
            assert!(sink.is_empty());
            assert_eq!(mem_driver.total_gets(), gets_before);

            // A failed first write stops the merge before the second disjoint
            // zone. Resuming that merge would silently drop the first zone.
            let mut interrupted = Merge::<i64>::builder_vortex_runs(
                merge_runs.clone(),
                FieldOrdinal(0),
                ColumnSelection::all(),
                sort_order,
                duplicate_key_policy,
                Arc::clone(&scheduler),
            )?
            .start()?;
            let make_writer = || {
                VortexPassthroughWriter::try_with_zone_block_rows(
                    session.clone(),
                    merge_runs.clone(),
                    file_dtype.clone(),
                    ZONE_ROWS,
                )
            };
            let mut failing = RecordingSink {
                fail_first: true,
                ..RecordingSink::default()
            };
            let failed = make_writer()?
                .compact(&mut interrupted, &mem_driver, &mut failing)
                .await;
            assert!(matches!(failed, Err(e) if e.to_string().contains("injected first write")));
            assert_eq!(interrupted.stats().passthrough_zones, 1);
            assert_eq!(failing.ends.len(), 1);
            assert!(!failing.finalized);
            let retry = make_writer()?
                .compact(&mut interrupted, &mem_driver, &mut sink)
                .await;
            assert!(matches!(retry, Err(e) if e.to_string().contains("fresh merge")));
            assert!(sink.is_empty());

            let mut commit_failure = RecordingSink {
                fail_shutdown: true,
                ..RecordingSink::default()
            };
            let mut fresh = Merge::<i64>::builder_vortex_runs(
                merge_runs.clone(),
                FieldOrdinal(0),
                ColumnSelection::all(),
                sort_order,
                duplicate_key_policy,
                Arc::clone(&scheduler),
            )?
            .start()?;
            let result = make_writer()?
                .compact(&mut fresh, &mem_driver, &mut commit_failure)
                .await;
            assert!(
                matches!(result,Err(e) if e.to_string().contains("injected upload commit failure"))
            );
            assert!(commit_failure.flushed && !commit_failure.finalized);
        }

        let writer = VortexPassthroughWriter::try_with_zone_block_rows(
            session.clone(),
            merge_runs,
            file_dtype,
            ZONE_ROWS,
        )?;

        let out_path = temp_dir.path().join(format!("compacted_{label}.vortex"));
        let mut out_bytes = RecordingSink::default();
        let res = writer
            .compact(&mut merge, &mem_driver, &mut out_bytes)
            .await?;
        assert!(out_bytes.finalized);
        let statistics = res
            .footer
            .statistics()
            .expect("compaction preserves file summaries");
        let key = statistics
            .get_by_path(&vortex_array::dtype::FieldPath::from_name("key"))
            .expect("key summary")
            .0;
        let min = key.get(&vortex_array::stats::Stat::Min.aggregate_fn().unwrap());
        assert_eq!(i64::try_from(&min.as_exact().unwrap())?, expected[0].key);
        let specs = res.footer.segment_map();
        let mut segment_ends = Vec::new();
        for spec in specs.iter() {
            assert!(spec.offset.is_multiple_of(spec.alignment.as_usize() as u64));
            segment_ends.push(spec.offset + u64::from(spec.length));
        }
        let body_end = *segment_ends.last().expect("compacted file has segments");
        let body_writes = out_bytes.ends.partition_point(|&end| end <= body_end);
        assert!(body_writes >= 3, "expected multiple drains before footer");
        for end in &out_bytes.ends[..body_writes] {
            assert!(segment_ends.contains(end), "drain split a segment");
        }
        let compacted_blob = out_bytes.bytes.freeze();
        std::fs::write(&out_path, compacted_blob.as_slice())
            .map_err(|e| vortex_err!("write compacted file: {e}"))?;

        // 1. Verify verbatim zero-recompression passthrough telemetry (`9` disjoint zones = `4,608` rows!).
        vortex_ensure!(
            res.write_stats.passthrough_zones == 9,
            "[{label}] expected 9 passthrough zones (60% of 15 zones), got {}",
            res.write_stats.passthrough_zones
        );
        vortex_ensure!(
            res.write_stats.passthrough_rows == 9 * (ZONE_ROWS as u64),
            "[{label}] expected {} passthrough rows, got {}",
            9 * ZONE_ROWS,
            res.write_stats.passthrough_rows
        );
        vortex_ensure!(
            res.write_stats.passthrough_bytes_copied > 100_000,
            "[{label}] expected > 100 KB verbatim passthrough bytes copied, got {}",
            res.write_stats.passthrough_bytes_copied
        );
        vortex_ensure!(
            if duplicate_key_policy == DuplicateKeyPolicy::Combine {
                res.write_stats.recompressed_batches > 2
                    && merge.stats().peak_buffered_rows <= 4 * 193
            } else {
                res.write_stats.recompressed_batches == 2
            },
            "[{label}] unexpected overlap batch count {}",
            res.write_stats.recompressed_batches
        );
        vortex_ensure!(
            res.write_stats.output_bytes == u64::try_from(compacted_blob.len()).unwrap_or(0),
            "[{label}] output_bytes telemetry mismatch"
        );

        // 2. Open & read full compacted file with UPSTREAM `vortex-file` — assert 100% bit-exact parity!
        let upstream_rows = read_with_upstream_vortex_file(session, &out_path).await?;
        assert_eq!(
            upstream_rows.len(),
            expected.len(),
            "[{label}] upstream vortex-file row count mismatch"
        );
        assert_eq!(
            upstream_rows, expected,
            "[{label}] upstream vortex-file bit-exact value mismatch!"
        );

        // 3. Open & read full compacted file with `scandal-vortex` — assert 100% bit-exact parity!
        let (scandal_rows, full_data_gets) =
            read_with_scandal_vortex(session, &out_path, None).await?;
        assert_eq!(
            scandal_rows, expected,
            "[{label}] scandal-vortex bit-exact value mismatch!"
        );

        // 4. Verify output `ZonedLayout` statistics are present on ALL 4 columns for ALL 3
        //    policies (`KeepAll` single top-level `ZonedLayout`, and `LastWriteWins` / `Combine`
        //    per-group `ZonedLayout`s across deduplicated non-512-multiple batch boundaries!),
        //    and prune `key BETWEEN 50_000 AND 50_200` down to ONLY the single matching 512-row
        //    zone (`<= 4` segment GETs across 4 columns vs `>= 40` full-scan GETs — proving true
        //    `ZonedLayout` pruning, not just late materialization!).
        let out_root = res.footer.layout();
        for col_slot in 1..=4 {
            let col_layout = out_root
                .slot(col_slot)?
                .ok_or_else(|| vortex_err!("missing output column slot {col_slot}"))?;
            vortex_ensure!(
                layout_fully_zoned_covered(&col_layout)?,
                "[{label}] column slot {col_slot} missing ZonedLayout coverage: {}",
                col_layout.encoding_id()
            );
        }

        let expected_filtered: Vec<CompactRow> = expected
            .iter()
            .filter(|r| (50_000..=50_200).contains(&r.key))
            .cloned()
            .collect();
        assert_eq!(expected_filtered.len(), 201);

        let upstream_filtered =
            read_filtered_with_upstream_vortex_file(session, &out_path, 50_000, 50_200).await?;
        assert_eq!(
            upstream_filtered, expected_filtered,
            "[{label}] upstream vortex-file zoned filter mismatch!"
        );

        let (scandal_filtered, pruned_data_gets) =
            read_with_scandal_vortex(session, &out_path, Some((50_000, 50_200))).await?;
        assert_eq!(
            scandal_filtered, expected_filtered,
            "[{label}] scandal-vortex zoned filter mismatch!"
        );
        assert!(
            pruned_data_gets <= 6 && pruned_data_gets * 6 < full_data_gets,
            "[{label}] expected exact ZonedLayout pruning to touch only 1 zone (<= 6 GETs vs >= 40 full GETs): pruned_gets={pruned_data_gets} vs full_gets={full_data_gets}"
        );
    }

    // 4b. Verify L1 -> L2 multi-level compaction: feed the `last_write_wins` L1 output (which uses
    //     per-group `ZonedLayout`s inside `ChunkedLayout` around unaligned deduplicated batches!)
    //     together with a fresh L1 delta SST into a second `VortexPassthroughWriter` pass, proving
    //     L2 still zero-decode splices disjoint zones AND preserves full `ZonedLayout` coverage!
    let l1_lww_path = temp_dir.path().join("compacted_last_write_wins.vortex");
    let l1_lww_bytes = ByteBuffer::from(
        std::fs::read(&l1_lww_path).map_err(|e| vortex_err!("read l1 lww file: {e}"))?,
    );
    let delta_rows = make_zone_rows(70_000, 1, 9);
    let delta_sst = write_sst_bytes(session, &delta_rows, false).await?;
    let l2_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let l2_drv = MemoryObjectDriver::new();
    let mut l2_merge_runs = Vec::with_capacity(2);
    for (idx, buf) in [&l1_lww_bytes, &delta_sst].into_iter().enumerate() {
        let sz = u64::try_from(buf.len()).unwrap_or(0);
        let oid = l2_sched.register(ObjectSpec::new(
            ObjectIdentity::named(format!("l2_in_{idx}.vortex")),
            64,
            None,
            Some(sz),
        ));
        l2_drv.insert(oid, Bytes::copy_from_slice(buf.as_slice()));
        let scope = l2_sched.scope();
        let mut io_sess = scope.session();
        let builder = VortexPlanBuilder::new(session.clone(), oid)
            .with_initial_read_size(512)
            .with_target_morsel_rows(None);
        let mut open_fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut io_sess);
            builder.open_run(&mut node_io).await
        });
        let vmr = loop {
            let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                Poll::Ready(r) => Poll::Ready(Some(r)),
                Poll::Pending => Poll::Ready(None),
            })
            .await;
            if let Some(res) = step {
                break res?;
            }
            l2_drv
                .drive_sync(&l2_sched, 64)
                .expect("compatible scheduler");
        };
        l2_merge_runs.push(vmr);
    }
    let l2_dtype = l2_merge_runs[0].footer().dtype().clone();
    let mut l2_merge = Merge::<i64>::builder_vortex_runs(
        l2_merge_runs.clone(),
        FieldOrdinal(0),
        ColumnSelection::all(),
        sort_order,
        DuplicateKeyPolicy::LastWriteWins,
        Arc::clone(&l2_sched),
    )?
    .start()?;
    let l2_writer = VortexPassthroughWriter::try_with_zone_block_rows(
        session.clone(),
        l2_merge_runs,
        l2_dtype,
        ZONE_ROWS,
    )?;
    let l2_out_path = temp_dir.path().join("compacted_l2.vortex");
    let mut l2_out_bytes = ByteBufferMut::empty();
    let l2_res = l2_writer
        .compact(&mut l2_merge, &l2_drv, &mut l2_out_bytes)
        .await?;
    std::fs::write(&l2_out_path, l2_out_bytes.freeze().as_slice())
        .map_err(|e| vortex_err!("write l2 file: {e}"))?;
    assert!(
        l2_res.write_stats.passthrough_zones >= 2
            && l2_res.write_stats.passthrough_bytes_copied > 100_000,
        "expected L1->L2 compaction to zero-decode splice disjoint L1 + delta zones: {:?}",
        l2_res.write_stats
    );
    for col_slot in 1..=4 {
        let col_layout = l2_res
            .footer
            .layout()
            .slot(col_slot)?
            .ok_or_else(|| vortex_err!("missing L2 slot {col_slot}"))?;
        assert!(layout_fully_zoned_covered(&col_layout)?);
    }
    let mut expected_l2 = oracle_compact(&raw_runs, DuplicateKeyPolicy::LastWriteWins);
    expected_l2.extend(delta_rows);
    assert_eq!(
        read_with_upstream_vortex_file(session, &l2_out_path).await?,
        expected_l2
    );

    // 5. Also verify SSTs where `payload` is low-cardinality
    //    (triggering cross-zone `DictLayout` on `payload` while `key`/`seq`/`metric` remain
    //    zero-decode `FlatLayout` passthrough!).
    let make_dict_zone = |base_key: i64, run_id: i64| -> Vec<CompactRow> {
        (0..ZONE_ROWS as i64)
            .map(|i| {
                let k = base_key + i;
                let metric = ((k % 500) as f64) * 0.5;
                CompactRow {
                    key: k,
                    seq: run_id * 10_000 + i,
                    metric_bits: metric.to_bits(),
                    payload: format!("tier-bucket-{:02}-sst-{run_id}", k % 8),
                }
            })
            .collect()
    };
    let mut d0 = make_dict_zone(0, 0);
    d0.extend(make_dict_zone(5_000, 0));
    let mut d1 = make_dict_zone(2_000, 1);
    d1.extend(make_dict_zone(5_200, 1));
    let dict_runs = [d0, d1];
    let dict_sst0 = write_sst_bytes(session, &dict_runs[0], true).await?;
    let dict_sst1 = write_sst_bytes(session, &dict_runs[1], true).await?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mem_driver = MemoryObjectDriver::new();
    let mut merge_runs = Vec::with_capacity(2);
    for (idx, sst_buf) in [&dict_sst0, &dict_sst1].into_iter().enumerate() {
        let sz = u64::try_from(sst_buf.len()).unwrap_or(0);
        let oid = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(format!("dict_sst_{idx}.vortex")),
            64,
            None,
            Some(sz),
        ));
        mem_driver.insert(oid, Bytes::copy_from_slice(sst_buf.as_slice()));
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let builder = VortexPlanBuilder::new(session.clone(), oid)
            .with_initial_read_size(512)
            .with_target_morsel_rows(None);
        let mut open_fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut io_sess);
            builder.open_run(&mut node_io).await
        });
        let vmr = loop {
            let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                Poll::Ready(r) => Poll::Ready(Some(r)),
                Poll::Pending => Poll::Ready(None),
            })
            .await;
            if let Some(res) = step {
                break res?;
            }
            mem_driver
                .drive_sync(&scheduler, 64)
                .expect("compatible scheduler");
        };
        let payload = vmr
            .footer()
            .layout()
            .slot(4)?
            .ok_or_else(|| vortex_err!("missing payload"))?;
        assert!(
            payload
                .depth_first_traversal()
                .collect::<VortexResult<Vec<_>>>()?
                .iter()
                .any(|node| node.is::<Dict>()),
            "fixture must exercise external dictionary layouts"
        );
        merge_runs.push(vmr);
    }

    let dict_dtype = merge_runs[0].footer().dtype().clone();
    let mut dict_merge = Merge::<i64>::builder_vortex_runs(
        merge_runs.clone(),
        FieldOrdinal(0),
        ColumnSelection::all(),
        sort_order,
        DuplicateKeyPolicy::LastWriteWins,
        Arc::clone(&scheduler),
    )?
    .start()?;
    let dict_writer = VortexPassthroughWriter::try_with_zone_block_rows(
        session.clone(),
        merge_runs,
        dict_dtype,
        ZONE_ROWS,
    )?;
    let dict_out_path = temp_dir.path().join("compacted_dict_hybrid.vortex");
    let mut dict_out_bytes = ByteBufferMut::empty();
    let dict_res = dict_writer
        .compact(&mut dict_merge, &mem_driver, &mut dict_out_bytes)
        .await?;
    std::fs::write(&dict_out_path, dict_out_bytes.freeze().as_slice())
        .map_err(|e| vortex_err!("write dict compacted file: {e}"))?;

    vortex_ensure!(
        dict_res.write_stats.passthrough_zones == 2
            && dict_res.write_stats.passthrough_bytes_copied > 0,
        "expected hybrid DictLayout SST passthrough to copy primitive/ALP columns verbatim: {:?}",
        dict_res.write_stats
    );
    let expected_dict = oracle_compact(&dict_runs, DuplicateKeyPolicy::LastWriteWins);
    let upstream_dict = read_with_upstream_vortex_file(session, &dict_out_path).await?;
    assert_eq!(upstream_dict, expected_dict);
    let (scandal_dict, _) = read_with_scandal_vortex(session, &dict_out_path, None).await?;
    assert_eq!(scandal_dict, expected_dict);

    Ok(())
}

/// Returns `true` iff `layout` is either a `ZonedLayout` (`vortex.zoned`) or a non-empty
/// `ChunkedLayout` whose every child is `ZonedLayout`-covered.
fn layout_fully_zoned_covered(layout: &LayoutRef) -> VortexResult<bool> {
    if layout.is::<Zoned>() {
        return Ok(true);
    }
    if layout.is::<Chunked>() {
        let children = layout.children()?;
        if children.is_empty() {
            return Ok(false);
        }
        for c in children {
            if !layout_fully_zoned_covered(&c)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    use vortex_array::arrays::ListArray;
    use vortex_buffer::BitBuffer;

    #[test]
    fn direct_blocks_preserve_nullable_rows_across_batches() -> VortexResult<()> {
        vx_block_on(|handle| async move {
            let session = make_session().with_handle(handle);
            let mut ctx = session.create_execution_ctx();
            let lists = ListArray::try_new(
                PrimitiveArray::from_iter(0..12_i64).into_array(),
                PrimitiveArray::from_iter([0u32, 2, 3, 3, 4, 6, 7, 10, 11, 12]).into_array(),
                Validity::NonNullable,
                &mut ctx,
            )?;
            let rows = StructArray::try_new(
                FieldNames::from(["key", "values"]),
                vec![
                    PrimitiveArray::from_iter([1_i64, 999, 3, 4, 5, 6, 7, 8, 9]).into_array(),
                    lists.into_array(),
                ],
                9,
                Validity::from(BitBuffer::from_iter((0..9).map(|i| i != 1 && i != 8))),
            )?
            .into_array();
            let mut writer = VortexPassthroughWriter::try_with_zone_block_rows(
                session.clone(),
                vec![],
                rows.dtype().clone(),
                4,
            )?;
            writer.write_recompressed_batch(rows.clone()).await?;
            writer.write_recompressed_batch(rows.slice(2..7)?).await?;
            let mut bytes = ByteBufferMut::empty();
            writer.finish(&mut bytes).await?;

            let file = session.open_options().open_buffer(bytes.freeze())?;
            let chunks: Vec<_> = file.scan()?.into_array_stream()?.try_collect().await?;
            let actual = ChunkedArray::try_new(chunks, rows.dtype().clone())?.into_array();
            assert_eq!(actual.len(), 14);
            for (out, source) in (0..9).chain(2..7).enumerate() {
                assert_eq!(
                    actual.execute_scalar(out, &mut ctx)?,
                    rows.execute_scalar(source, &mut ctx)?
                );
            }
            Ok(())
        })
    }

    #[test]
    fn four_sst_passthrough_compaction_keep_all_lww_and_combine_parity() -> VortexResult<()> {
        vx_block_on(|handle| async move {
            let session = make_session().with_handle(handle);
            run_four_sst_compaction_suite(&session).await
        })
    }
}
