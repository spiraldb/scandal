//! End-to-end `RandomProbe` integration tests over real Vortex and Parquet files:
//! 1. **Unsorted streaming `_row_id` waves (`RandomProbeWave::RowIds`)** across multi-file Vortex + Parquet
//!    plans (including `Plan::Deleted` row filtering): verifies exact caller `request_idx` scatter
//!    ordering, duplicate `_row_id` handling, missing/deleted/out-of-bounds `found: Mask == false`,
//!    zero sequential `IoIntent::Hint(ReadHint::Prefetch)` read-ahead, and tight `CoalesceConfig::point_probe()` GET savings!
//! 2. **Unsorted streaming Composite-Key waves (`RandomProbeWave::Keys`)** over real Vortex (`ZonedLayout`
//!    + `LeafNode::probe_sorted`) and Parquet (`PageIndex` `ParquetZoneSource` + dictionary payload):
//!    verifies zone pruning (`zones_pruned > 0`), 2-stage late materialization, exact caller-order
//!    scatter, and **Zipfian (`skew = 1.1`) multi-wave `S3FifoCache` warming (`>= 80%` hit rate in
//!    waves 2..=6 and dramatically fewer physical GETs!)** while surviving cold one-hit-wonder bursts!

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::doc_lazy_continuation,
    clippy::expect_used,
    clippy::tests_outside_test_module,
    clippy::unwrap_used
)]

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::FieldNames;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

use scandal::format::{FileFormat, ScanHints, ScanRequirements};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    PhysicalReadResult,
};
use scandal::kernel::SortOrder;
use scandal::operator::probe::ProbeCache;
use scandal::operator::probe::{
    CompositeKey, KeySchema, RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeWave,
    RowAddress,
};
use scandal::plan::{ColumnSelection, DeleteSource, FieldOrdinal, IoContext, Plan, RowSet};
use scandal_bench::open::{full_request, open_planned};
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_vortex::VortexFormat;

const ZONE_ROWS: usize = 512;
const NUM_ZONES: usize = 16;
const TOTAL_ROWS: usize = ZONE_ROWS * NUM_ZONES; // 8,192 rows

#[derive(Copy, Clone, Debug, Default)]
struct PumpStats {
    gets: usize,
    bytes: u64,
}

fn pump_multi_objects(scheduler: &IoScheduler, objects: &FxHashMap<ObjectId, Bytes>) -> PumpStats {
    let mut reads = Vec::new();
    scheduler.take_reads(usize::MAX, &mut reads);
    let mut st = PumpStats::default();
    for pr in reads {
        st.gets += 1;
        let res: Result<PhysicalReadResult, Arc<VortexError>> = match objects.get(&pr.object) {
            Some(raw) => {
                let total_len = u64::try_from(raw.len()).unwrap_or(u64::MAX);
                match pr.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        alignment,
                    } => {
                        st.bytes += u64::from(len);
                        let s = usize::try_from(offset).unwrap_or(usize::MAX);
                        let e = s.saturating_add(usize::try_from(len).unwrap_or(0));
                        if e <= raw.len() {
                            let buf = ByteBuffer::copy_from_aligned(&raw[s..e], alignment);
                            Ok(PhysicalReadResult::new(
                                BufferHandle::new_host(buf),
                                Some(total_len),
                            ))
                        } else {
                            Err(Arc::new(vortex_err!("range {s}..{e} out of bounds")))
                        }
                    }
                    ByteRead::Suffix { len_bytes: len } => {
                        let take = usize::try_from(len).unwrap_or(0).min(raw.len());
                        st.bytes += take as u64;
                        let s = raw.len() - take;
                        let buf =
                            ByteBuffer::copy_from_aligned(&raw[s..raw.len()], pr.read.alignment());
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(buf),
                            Some(total_len),
                        ))
                    }
                }
            }
            None => Err(Arc::new(vortex_err!("unknown ObjectId {:?}", pr.object))),
        };
        scheduler.complete(pr.id, res);
    }
    st
}

fn drive_probe_wave(
    probe: &mut RandomProbe,
    objects: &FxHashMap<ObjectId, Bytes>,
) -> VortexResult<(RandomProbeBatch, PumpStats)> {
    let mut ctx = ExecutionCtx::new(make_vortex_session());
    let mut io = PumpStats::default();
    for _ in 0..1_024 {
        match probe.step(&mut ctx)? {
            RandomProbeProgress::Batch(b) => return Ok((b, io)),
            RandomProbeProgress::Yield => {}
            RandomProbeProgress::Blocked(_) => {
                let pump_stats = pump_multi_objects(probe.scheduler(), objects);
                io.gets += pump_stats.gets;
                io.bytes += pump_stats.bytes;
            }
            other => vortex_bail!("unexpected RandomProbe progress while driving wave: {other:?}"),
        }
    }
    vortex_bail!("RandomProbe wave did not complete within 1024 steps")
}

fn make_vortex_session() -> VortexSession {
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

/// Builds a `TOTAL_ROWS` (`8,192` rows, 16 zones of 512 rows) table with:
/// - `tenant_id: i64` (`row_idx * 10`, sorted ascending)
/// - `sub_id: i64` (`(row_idx % 7) * 100`)
/// - `tier: Utf8` (low-cardinality dictionary string `"tier_0".."tier_7"`)
/// - `payload: i64` (`row_idx * 1_000 + 42`)
fn build_vortex_table_bytes(session: &VortexSession) -> VortexResult<Bytes> {
    let tenants: Vec<i64> = (0..TOTAL_ROWS).map(|r| (r as i64) * 10).collect();
    let subs: Vec<i64> = (0..TOTAL_ROWS).map(|r| ((r % 7) as i64) * 100).collect();
    let tiers: Vec<String> = (0..TOTAL_ROWS).map(|r| format!("tier_{}", r % 8)).collect();
    let payloads: Vec<i64> = (0..TOTAL_ROWS).map(|r| (r as i64) * 1_000 + 42).collect();

    let c0 = PrimitiveArray::from_iter(tenants).into_array();
    let c1 = PrimitiveArray::from_iter(subs).into_array();
    let c2 = VarBinViewArray::from_iter_str(tiers).into_array();
    let c3 = PrimitiveArray::from_iter(payloads).into_array();

    let st = StructArray::try_new(
        FieldNames::from(["tenant_id", "sub_id", "tier", "payload"]),
        vec![c0, c1, c2, c3],
        TOTAL_ROWS,
        Validity::NonNullable,
    )?;

    let sess = session.clone();
    let frozen = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(ZONE_ROWS)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, st.into_array().to_array_stream())
            .await?;
        Ok::<_, VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(frozen.as_slice()))
}

fn build_parquet_table_bytes() -> VortexResult<Bytes> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Int64, false),
        Field::new("sub_id", DataType::Int64, false),
        Field::new("tier", DataType::Utf8, false),
        Field::new("payload", DataType::Int64, false),
    ]));

    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(Default::default()))
        .set_dictionary_enabled(true)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(ZONE_ROWS * 4))
        .set_data_page_row_count_limit(ZONE_ROWS)
        .set_write_batch_size(ZONE_ROWS)
        .build();

    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, Arc::clone(&schema), Some(props))
        .map_err(|e| vortex_err!("ArrowWriter init failed: {e}"))?;

    for z in 0..NUM_ZONES {
        let base = z * ZONE_ROWS;
        let tenants: Vec<i64> = (base..base + ZONE_ROWS).map(|r| (r as i64) * 10).collect();
        let subs: Vec<i64> = (base..base + ZONE_ROWS)
            .map(|r| ((r % 7) as i64) * 100)
            .collect();
        let tiers: Vec<String> = (base..base + ZONE_ROWS)
            .map(|r| format!("tier_{}", r % 8))
            .collect();
        let payloads: Vec<i64> = (base..base + ZONE_ROWS)
            .map(|r| (r as i64) * 1_000 + 42)
            .collect();

        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(tenants)) as ArrowArrayRef,
                Arc::new(Int64Array::from(subs)) as ArrowArrayRef,
                Arc::new(StringArray::from(tiers)) as ArrowArrayRef,
                Arc::new(Int64Array::from(payloads)) as ArrowArrayRef,
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&rb).map_err(|e| vortex_err!("{e}"))?;
    }
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(raw))
}

/// Opens `obj_id` (`file_bytes`) through `format` and plans every row for `needs` and `tuning`,
/// serving its reads from memory.
fn open_plan(
    session: &VortexSession,
    format: &dyn FileFormat,
    scheduler: &Arc<IoScheduler>,
    obj_id: ObjectId,
    file_bytes: &Bytes,
    requirements: ScanRequirements,
    hints: ScanHints,
) -> VortexResult<Arc<Plan>> {
    let mut objs = FxHashMap::default();
    objs.insert(obj_id, file_bytes.clone());
    let spec = scheduler
        .object_spec(obj_id)
        .ok_or_else(|| vortex_err!("object {obj_id:?} is not registered"))?;
    let (_, plan, _) = futures::executor::block_on(async {
        let scope = scheduler.scope();
        let mut io_sess = scope.session();
        let mut fut = Box::pin(async {
            let mut node_io = IoContext::new(&scope, &mut io_sess);
            open_planned(
                session,
                format,
                &spec,
                |dtype| {
                    Ok(full_request(dtype)?
                        .with_requirements(requirements)
                        .with_hints(hints))
                },
                &mut node_io,
            )
            .await
        });
        loop {
            let done = poll_fn(|cx| match fut.as_mut().poll(cx) {
                Poll::Ready(r) => Poll::Ready(Some(r)),
                Poll::Pending => Poll::Ready(None),
            })
            .await;
            if let Some(res) = done {
                break res;
            }
            let _ = pump_multi_objects(scheduler, &objs);
        }
    })?;
    Ok(plan)
}

/// Opens the Vortex file with per-zone evidence on `indexed_cols`, the key columns the probes
/// prune zones by.
fn open_vortex_zoned_plan(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    obj_id: ObjectId,
    file_bytes: &Bytes,
    indexed_cols: &[FieldOrdinal],
) -> VortexResult<Arc<Plan>> {
    open_plan(
        session,
        &VortexFormat::new(session.clone()),
        scheduler,
        obj_id,
        file_bytes,
        ScanRequirements {
            dynamic_zone_cols: indexed_cols.to_vec(),
            ..ScanRequirements::default()
        },
        ScanHints::default(),
    )
}

/// Requests page-sized morsels and evidence for the probe keys.
fn open_parquet_plan(
    pq_session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    obj_id: ObjectId,
    file_bytes: &Bytes,
) -> VortexResult<Arc<Plan>> {
    open_plan(
        pq_session,
        &ParquetFormat::new(pq_session.clone()),
        scheduler,
        obj_id,
        file_bytes,
        ScanRequirements {
            dynamic_zone_cols: vec![FieldOrdinal(0), FieldOrdinal(1)],
            ..ScanRequirements::default()
        },
        ScanHints {
            target_morsel_rows: Some(ZONE_ROWS as u64),
            ..ScanHints::default()
        },
    )
}

#[derive(Debug)]
struct StaticDeleteRow {
    deleted: RowSet,
}

impl DeleteSource for StaticDeleteRow {
    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoContext<'_>,
    ) -> futures::future::BoxFuture<'_, VortexResult<RowSet>> {
        let d = surviving.intersect(&self.deleted);
        Box::pin(async move { Ok(d) })
    }
}

#[test]
fn unsorted_multi_file_row_id_probe_vortex_and_parquet_with_deletes_and_coalescing()
-> VortexResult<()> {
    let vx_sess = make_vortex_session();
    let pq_sess = ParquetSession::new();
    let vx_bytes = build_vortex_table_bytes(&vx_sess)?;
    let pq_bytes = build_parquet_table_bytes()?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let vx_obj = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("part0.vortex"),
        128,
        Some(CoalesceConfig::point_probe()),
        Some(vx_bytes.len() as u64),
    ));
    let pq_obj = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("part1.parquet"),
        128,
        Some(CoalesceConfig::point_probe()),
        Some(pq_bytes.len() as u64),
    ));

    let mut objects = FxHashMap::default();
    objects.insert(vx_obj, vx_bytes.clone());
    objects.insert(pq_obj, pq_bytes.clone());

    let proj = ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(3)]); // (tenant_id, payload)
    let vx_plan =
        open_vortex_zoned_plan(&vx_sess, &scheduler, vx_obj, &vx_bytes, &[FieldOrdinal(0)])?;
    // Mark row 500 in Vortex file 0 as deleted via `Plan::Deleted`!
    let vx_deleted = Arc::new(Plan::deleted(
        vx_plan,
        Arc::new(StaticDeleteRow {
            deleted: RowSet::from_indices(vec![500])?,
        }),
    ));
    let pq_plan = open_parquet_plan(&pq_sess, &scheduler, pq_obj, &pq_bytes)?;
    // Wrap multi-RowGroup `pq_plan` (`RG_ROWS = 2,048`) in `Plan::Deleted` with a deleted row in
    // RG 1 (`file_row = 2_500`, chunk-local offset `452` inside `2048..2560`), while keeping the
    // SAME chunk-local offset `452` in RG 0 (`file_row = 452`) LIVE!
    let pq_deleted = Arc::new(Plan::deleted(
        pq_plan,
        Arc::new(StaticDeleteRow {
            deleted: RowSet::from_indices(vec![2_500])?,
        }),
    ));

    let cache = ProbeCache::new(&scheduler, 8 << 20, 2 << 20);
    let mut probe = RandomProbe::open_files_with_cache(
        vec![vx_deleted, pq_deleted],
        proj,
        None,
        Arc::clone(&scheduler),
        cache,
    )?;

    // Unsorted `_row_id` wave mixing File 1 (Parquet), File 0 (Vortex), deleted rows (Vortex 500
    // and Parquet RG 1 row 2_500), live Parquet RG 0 row 452 (same local offset as 2_500 - 2_048!),
    // out-of-bounds row 99_999, duplicate request for Parquet row 17, and global `_row_id`!
    let wave = RandomProbeWave::from_row_ids(vec![
        RowAddress::file(1, 7_777),                  // req 0 -> Parquet row 7777
        RowAddress::file(0, 500),                    // req 1 -> Deleted in Vortex! (missing)
        RowAddress::file(0, 42),                     // req 2 -> Vortex row 42
        RowAddress::file(1, 17),                     // req 3 -> Parquet row 17
        RowAddress::file(0, 99_999),                 // req 4 -> Out of bounds! (missing)
        RowAddress::file(1, 17),                     // req 5 -> Duplicate Parquet row 17
        RowAddress::global((TOTAL_ROWS + 9) as u64), // req 6 -> Global _row_id = File 1 row 9!
        RowAddress::file(1, 2_500),                  // req 7 -> Deleted in Parquet RG 1! (missing)
        RowAddress::file(1, 452), // req 8 -> Live in Parquet RG 0 (same local offset 452!)
    ]);
    probe.push_input(wave)?;
    probe.finish_input();

    let (res, io_stats) = drive_probe_wave(&mut probe, &objects)?;
    assert!(matches!(
        probe.step(&mut ExecutionCtx::new(vx_sess.clone()))?,
        RandomProbeProgress::Done
    ));

    // Verify exact `found` bitmask (`req 1`, `req 4`, `req 7` are `false`; `req 8` is `true`!)
    assert_eq!(res.wave_len, 9);
    let expected_found = [true, false, true, true, false, true, true, false, true];
    for (i, &exp) in expected_found.iter().enumerate() {
        assert_eq!(res.found.value(i), exp, "mismatch at found[{i}]");
    }
    assert_eq!(res.request_indices, vec![0, 2, 3, 5, 6, 8]);

    // Verify decoded `(tenant_id, payload)` values appear in exact caller `request_idx` order!
    let mut exec_ctx = vx_sess.create_execution_ctx();
    let st = res.batch.execute::<StructArray>(&mut exec_ctx)?;
    let tenants = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut exec_ctx)?;
    let payloads = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut exec_ctx)?;

    let expected_rows: &[i64] = &[7_777, 42, 17, 17, 9, 452];
    let exp_tenants: Vec<i64> = expected_rows.iter().map(|&r| r * 10).collect();
    let exp_payloads: Vec<i64> = expected_rows.iter().map(|&r| r * 1_000 + 42).collect();
    assert_eq!(tenants.as_slice::<i64>(), exp_tenants.as_slice());
    assert_eq!(payloads.as_slice::<i64>(), exp_payloads.as_slice());

    // Zero sequential read-ahead: total bytes read must be tiny fraction of both files!
    let combined_file_bytes = (vx_bytes.len() + pq_bytes.len()) as u64;
    assert!(
        io_stats.bytes < combined_file_bytes / 2,
        "Expected point-probe to read <50% of 2-file bytes without sequential prefetch: read={} vs total={combined_file_bytes}",
        io_stats.bytes
    );
    Ok(())
}

#[test]
fn composite_key_waves_prune_zones_and_warm_s3_fifo_under_zipf_and_cold_bursts() -> VortexResult<()>
{
    let vx_sess = make_vortex_session();
    let pq_sess = ParquetSession::new();
    let vx_bytes = build_vortex_table_bytes(&vx_sess)?;
    let pq_bytes = build_parquet_table_bytes()?;

    let proj =
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(2), FieldOrdinal(3)]); // (tenant_id, tier, payload)
    let key_schema = KeySchema::composite(
        vec![FieldOrdinal(0), FieldOrdinal(1)],
        Some(SortOrder::ascending_sql()),
    );

    // Test BOTH Vortex and Parquet with the exact same unsorted composite-key Zipfian workload!
    for is_parquet in [false, true] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let raw = if is_parquet { &pq_bytes } else { &vx_bytes };
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(if is_parquet {
                "tbl.parquet"
            } else {
                "tbl.vortex"
            }),
            128,
            None, // Uncoalesced so we count exact physical segment/page GETs saved by S3FifoCache!
            Some(raw.len() as u64),
        ));
        let mut objects = FxHashMap::default();
        objects.insert(obj, raw.clone());

        let plan = if is_parquet {
            open_parquet_plan(&pq_sess, &scheduler, obj, raw)?
        } else {
            open_vortex_zoned_plan(
                &vx_sess,
                &scheduler,
                obj,
                raw,
                &[FieldOrdinal(0), FieldOrdinal(1)],
            )?
        };

        let cache = ProbeCache::new(&scheduler, 512 * 1024, 256 * 1024);
        let mut probe = RandomProbe::open_files_with_cache(
            vec![plan],
            proj.clone(),
            Some(key_schema.clone()),
            Arc::clone(&scheduler),
            cache.clone(),
        )?;

        // Hot working set: 12 keys concentrated in Zones 2 & 11, mixed with deliberate misses
        // (`sub_id = 999` where primary `tenant_id` matches -> tests composite secondary column!)
        let hot_rows: [usize; 12] = [
            1_030, 1_045, 1_100, 1_210, 1_305, 1_490, 5_640, 5_700, 5_812, 5_900, 6_010, 6_120,
        ];

        let build_hot_wave = |wave_seed: usize| -> (RandomProbeWave, Vec<Option<usize>>) {
            let mut keys = Vec::with_capacity(24);
            let mut expected = Vec::with_capacity(24);
            // Permute order on every wave so requests are strictly unsorted!
            for i in 0..24 {
                if i % 6 == 5 {
                    // Composite secondary-key mismatch (`tenant_id` exists, `sub_id` wrong!)
                    let r = hot_rows[(i + wave_seed) % hot_rows.len()];
                    keys.push(CompositeKey::new(vec![
                        ((r as i64) * 10).into(),
                        999_i64.into(),
                    ]));
                    expected.push(None);
                } else {
                    let r = hot_rows[(i * 5 + wave_seed) % hot_rows.len()];
                    let sub = ((r % 7) as i64) * 100;
                    keys.push(CompositeKey::new(vec![
                        ((r as i64) * 10).into(),
                        sub.into(),
                    ]));
                    expected.push(Some(r));
                }
            }
            (RandomProbeWave::from_composite_keys(keys), expected)
        };

        // Wave 1 (Cold): populates `S3FifoCache` (Small -> Main on subsequent waves + Pinned DictValues)
        let (w1, exp1) = build_hot_wave(1);
        probe.push_input(w1)?;
        let (b1, io_wave1) = drive_probe_wave(&mut probe, &objects)?;
        verify_composite_batch(&b1, &exp1, &vx_sess)?;
        assert!(
            probe.stats().zones_pruned >= 10,
            "Expected >=10/16 zones pruned on Wave 1 (format parquet={is_parquet}), got {}",
            probe.stats().zones_pruned
        );

        // Wave 2: promotes hot zones into `S3FifoCache` Main queue (`0` new GETs!)
        let (w2, exp2) = build_hot_wave(2);
        probe.push_input(w2)?;
        let (b2, io_wave2) = drive_probe_wave(&mut probe, &objects)?;
        verify_composite_batch(&b2, &exp2, &vx_sess)?;
        assert_eq!(io_wave2.gets, 0, "Wave 2 should hit 100% resident segments");

        // Inject a cold one-hit-wonder scan-like burst across other zones (`Zones 0, 4, 7, 14`)
        let cold_keys: Vec<CompositeKey> = [15_usize, 2_100, 3_650, 7_200]
            .into_iter()
            .map(|r| {
                CompositeKey::new(vec![
                    ((r as i64) * 10).into(),
                    (((r % 7) as i64) * 100).into(),
                ])
            })
            .collect();
        probe.push_input(RandomProbeWave::from_composite_keys(cold_keys))?;
        let _ = drive_probe_wave(&mut probe, &objects)?;

        // Waves 3..=6: Hot working set MUST stay >= 80% cache hit rate with 0 physical GETs!
        let pre_hits = cache.stats().hits;
        let pre_misses = cache.stats().misses;
        let mut warm_gets = 0usize;
        for seed in 3..=6 {
            let (w, exp) = build_hot_wave(seed);
            probe.push_input(w)?;
            let (b, io_w) = drive_probe_wave(&mut probe, &objects)?;
            verify_composite_batch(&b, &exp, &vx_sess)?;
            warm_gets += io_w.gets;
        }
        probe.finish_input();
        assert!(matches!(
            probe.step(&mut ExecutionCtx::new(vx_sess.clone()))?,
            RandomProbeProgress::Done
        ));

        let delta_hits = cache.stats().hits - pre_hits;
        let delta_misses = cache.stats().misses - pre_misses;
        let warm_hit_rate = (delta_hits as f64) / ((delta_hits + delta_misses).max(1) as f64);

        assert!(
            io_wave1.gets > 0 && warm_gets == 0 && warm_hit_rate >= 0.90,
            "Expected warm Zipf waves (parquet={is_parquet}) to achieve >=90% cache hit rate & 0 GETs: wave1_gets={}, warm_gets={warm_gets}, hit_rate={warm_hit_rate:.3}",
            io_wave1.gets
        );
    }
    Ok(())
}

fn verify_composite_batch(
    res: &RandomProbeBatch,
    expected: &[Option<usize>],
    vx_sess: &VortexSession,
) -> VortexResult<()> {
    assert_eq!(res.wave_len, expected.len());
    let mut exp_req_indices = Vec::new();
    let mut exp_tenants = Vec::new();
    let mut exp_tiers = Vec::new();
    let mut exp_payloads = Vec::new();

    for (req_i, &opt_r) in expected.iter().enumerate() {
        assert_eq!(res.found.value(req_i), opt_r.is_some());
        if let Some(r) = opt_r {
            exp_req_indices.push(req_i as u32);
            exp_tenants.push((r as i64) * 10);
            exp_tiers.push(format!("tier_{}", r % 8));
            exp_payloads.push((r as i64) * 1_000 + 42);
        }
    }
    assert_eq!(res.request_indices, exp_req_indices);

    let mut ctx = vx_sess.create_execution_ctx();
    let st = res.batch.clone().execute::<StructArray>(&mut ctx)?;
    let c_ten = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let c_tier = st
        .unmasked_field(1)
        .clone()
        .execute::<VarBinViewArray>(&mut ctx)?;
    let c_pay = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;

    assert_eq!(c_ten.as_slice::<i64>(), exp_tenants.as_slice());
    assert_eq!(c_pay.as_slice::<i64>(), exp_payloads.as_slice());
    for (i, exp_s) in exp_tiers.iter().enumerate() {
        assert_eq!(c_tier.bytes_at(i).as_slice(), exp_s.as_bytes());
    }
    Ok(())
}

#[test]
fn non_ascending_composite_key_schema_and_deleted_key_filtering() -> VortexResult<()> {
    let vx_sess = make_vortex_session();
    let pq_sess = ParquetSession::new();
    let pq_bytes = build_parquet_table_bytes()?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let obj = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("rev_key.parquet"),
        64,
        Some(CoalesceConfig::point_probe()),
        Some(pq_bytes.len() as u64),
    ));
    let mut objects = FxHashMap::default();
    objects.insert(obj, pq_bytes.clone());

    let pq_plan = open_parquet_plan(&pq_sess, &scheduler, obj, &pq_bytes)?;
    // Delete row `3_000` (in RG 1: `sub_id = (3000 % 7) * 100 = 400, tenant_id = 30_000`) while
    // keeping row `952` (`3000 - 2048 = 952`, same local offset in RG 0!) live!
    let deleted_plan = Arc::new(Plan::deleted(
        pq_plan,
        Arc::new(StaticDeleteRow {
            deleted: RowSet::from_indices(vec![3_000])?,
        }),
    ));

    // Non-ascending composite key schema: `[FieldOrdinal(1) (sub_id), FieldOrdinal(0) (tenant_id)]`!
    let rev_schema = KeySchema::composite(vec![FieldOrdinal(1), FieldOrdinal(0)], None);
    let mut probe = RandomProbe::builder(
        deleted_plan,
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(3)]),
        Arc::clone(&scheduler),
    )
    .with_key_schema(rev_schema)
    .start()?;

    let wave = RandomProbeWave::from_composite_keys(vec![
        // req 0: row 5_123 -> `(sub_id = (5123 % 7)*100 = 600, tenant_id = 51_230)` -> LIVE!
        CompositeKey::new(vec![(((5_123 % 7) as i64) * 100).into(), 51_230_i64.into()]),
        // req 1: deleted row 3_000 in RG 1 -> MUST be filtered out!
        CompositeKey::new(vec![(((3_000 % 7) as i64) * 100).into(), 30_000_i64.into()]),
        // req 2: live row 952 in RG 0 (same chunk-local offset as 3_000 - 2_048!) -> LIVE!
        CompositeKey::new(vec![(((952 % 7) as i64) * 100).into(), 9_520_i64.into()]),
        // req 3: swapped key components `(51_230, 600)` -> MUST NOT falsely match row 5_123!
        CompositeKey::new(vec![51_230_i64.into(), (((5_123 % 7) as i64) * 100).into()]),
    ]);
    probe.push_input(wave)?;
    probe.finish_input();

    let (res, _) = drive_probe_wave(&mut probe, &objects)?;
    assert_eq!(res.wave_len, 4);
    assert!(res.found.value(0));
    assert!(
        !res.found.value(1),
        "Deleted row 3_000 in RG 1 must be excluded"
    );
    assert!(res.found.value(2), "Row 952 in RG 0 must stay live");
    assert!(
        !res.found.value(3),
        "Swapped composite fields must not match"
    );
    assert_eq!(res.request_indices, vec![0, 2]);

    let mut ctx = vx_sess.create_execution_ctx();
    let st = res.batch.execute::<StructArray>(&mut ctx)?;
    let tenants = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(tenants.as_slice::<i64>(), &[51_230, 9_520]);
    Ok(())
}

/// A projected page can exceed the capacity of a single shard even when the
/// probe's data budget easily holds it. Exercise the same address-only request
/// as remote Top-K hydration, without filters that would also load indexes.
#[test]
fn repeated_remote_addresses_read_one_large_parquet_page_once() -> VortexResult<()> {
    for dictionary in [false, true] {
        check_repeated_page(dictionary)?;
    }
    Ok(())
}

fn check_repeated_page(dictionary: bool) -> VortexResult<()> {
    const PAGE_ROWS: usize = 32_768;
    let batch = RecordBatch::try_from_iter([(
        "payload",
        Arc::new(Int64Array::from_iter_values(0..(2 * PAGE_ROWS) as i64)) as ArrowArrayRef,
    )])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_dictionary_enabled(dictionary)
        .set_compression(Compression::UNCOMPRESSED)
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, batch.schema(), Some(props))
        .map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    let bytes = Bytes::from(raw);
    let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let object = scheduler.register(ObjectSpec::object_storage(
        "payload.parquet",
        Some(bytes.len() as u64),
    ));
    let session = ParquetSession::new();
    let plan = open_plan(
        &session,
        &ParquetFormat::new(session.clone()),
        &scheduler,
        object,
        &bytes,
        ScanRequirements::default(),
        ScanHints {
            random_access: true,
            ..ScanHints::default()
        },
    )?;
    let mut objects = FxHashMap::default();
    objects.insert(object, bytes);
    let cache = ProbeCache::new(&scheduler, 6 << 20, 2 << 20);
    let mut probe = RandomProbe::open_files_with_cache(
        vec![plan],
        ColumnSelection::all(),
        None,
        scheduler,
        cache,
    )?;
    for (row, expected_reads) in [(17, 1), (18, 0)] {
        probe.push_input(RandomProbeWave::from_global_row_ids([row]))?;
        let (result, io) = drive_probe_wave(&mut probe, &objects)?;
        assert_eq!(io.gets, expected_reads);
        if expected_reads == 1 {
            assert!(io.bytes > 192 << 10);
            if !dictionary {
                assert!(io.bytes < 2 * PAGE_ROWS as u64 * 8);
            }
        }
        // Dictionary and page zero are separate logical targets, even
        // when coalesced. Only the data page remains on the second lookup.
        assert_eq!(probe.cache().stats().misses, if dictionary { 2 } else { 1 });
        let mut ctx = session.create_execution_ctx();
        let data = result.batch.execute::<StructArray>(&mut ctx)?;
        let values = data
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(values.as_slice::<i64>(), &[row as i64]);
    }
    Ok(())
}
