//! End-to-End integration tests for `Scan::splitter` (`Splitter` distributed partitioning, `DESIGN.md` §1):
//! 1. Balanced splitting across skewed multi-file lazy Vortex + Parquet plans, executing every
//!    `Split` independently via `Scan` and proving bit-identical union with an unsplit `Scan`.
//! 2. `Blueprint`-guided file & zone pruning during split expansion (0 splits wasted on dead files,
//!    0 data GETs on pruned files).
//! 3. Wire roundtrip of `SplitDescriptor { source_id, row_range, prefetched_meta }` + remote worker
//!    execution on fresh `IoScheduler`s with **0 redundant metadata/footer GETs**.
//! 4. `Plan::Deleted` integration: data min/max pruning runs *before* `DeleteSource::fetch_deleted`
//!    (`0` delete GETs on pruned files, `R7`), 100%-deleted files are skipped, and surviving splits
//!    balance by exact post-delete `estimated_rows` with 0 worker delete I/O.
//! 5. `LazyExpansion::MinimalHierarchy` stops after expanding a top-level manifest `LazyNode`
//!    without expanding child shard/file `LazyNode`s once `target_splits` can already balance.

#![cfg(all(feature = "vortex", feature = "parquet"))]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use rustc_hash::FxHashMap;
use scandal::compile::{Blueprint, CompareMode, CompareOp, PredicateExpr};
use scandal::formats::parquet::{
    ParquetLazyFileNode, ParquetMetadataLoader, ParquetPlanBuilder, ParquetSession,
};
use scandal::formats::vortex::{VortexLazyFileNode, VortexPlanBuilder};
use scandal::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    ReadResult,
};
use scandal::kernel::RowSet;
use scandal::plan::{ColMask, DeleteSource, FieldId, IoCx, LazyNode, Plan, RowSpace};
use scandal::split::{
    LazyExpansion, PrefetchedMetaStore, Split, SplitDescriptor, SplitProgress, SplitState,
    WindowedPlan,
};
use scandal::{OrderMode, Progress, Scan};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{Canonical, IntoArray};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexError, VortexResult};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::runtime::single::block_on as vx_block_on;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

fn make_session() -> VortexSession {
    let session = ParquetSession::new();
    let session = session.with::<vortex_layout::session::LayoutSession>();
    vortex_file::register_default_encodings(&session);
    session
}

fn table_dtype() -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "category", "score"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    )
}

fn generate_rows(id_range: Range<i64>) -> (Vec<i64>, Vec<String>, Vec<f64>) {
    let len = usize::try_from(id_range.end - id_range.start).unwrap_or(0);
    let mut ids = Vec::with_capacity(len);
    let mut cats = Vec::with_capacity(len);
    let mut scores = Vec::with_capacity(len);
    for id in id_range {
        ids.push(id);
        cats.push(format!("cat_{:02}_grp_{:04}", id.rem_euclid(16), id / 64));
        scores.push((id as f64) * 0.25 + ((id % 7) as f64));
    }
    (ids, cats, scores)
}

fn write_vortex_file(
    session: &VortexSession,
    id_range: Range<i64>,
    block_rows: usize,
) -> VortexResult<Bytes> {
    let (ids, cats, scores) = generate_rows(id_range);
    let n = ids.len();
    let st = StructArray::try_new(
        FieldNames::from(["id", "category", "score"]),
        vec![
            PrimitiveArray::from_iter(ids).into_array(),
            VarBinViewArray::from_iter_str(cats.iter().map(String::as_str)).into_array(),
            PrimitiveArray::from_iter(scores).into_array(),
        ],
        n,
        Validity::NonNullable,
    )?;

    let sess = session.clone();
    let buf = vx_block_on(|handle| async move {
        let sess = sess.with_handle(handle);
        let strategy = WriteStrategyBuilder::from_session(&sess)
            .with_row_block_size(block_rows)
            .with_data_block_target_bytes(None)
            .build();
        let mut out = ByteBufferMut::empty();
        sess.write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, st.into_array().to_array_stream())
            .await?;
        Ok::<ByteBuffer, VortexError>(out.freeze())
    })?;
    Ok(Bytes::copy_from_slice(buf.as_slice()))
}

fn write_parquet_file(
    id_range: Range<i64>,
    rg_rows: usize,
    page_rows: usize,
) -> VortexResult<Bytes> {
    let (ids, cats, scores) = generate_rows(id_range);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8View, false),
        Field::new("score", DataType::Float64, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rg_rows))
        .set_data_page_row_count_limit(page_rows)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(arrow_array::StringViewArray::from(cats)),
            Arc::new(Float64Array::from(scores)),
        ],
    )
    .map_err(|e| vortex_error::vortex_err!("{e}"))?;

    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;
        writer
            .write(&batch)
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;
        writer
            .close()
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;
    }
    Ok(Bytes::from(out))
}

#[derive(Default)]
struct InMemStore {
    by_id: FxHashMap<ObjectId, Bytes>,
    by_name: FxHashMap<Arc<str>, Bytes>,
    gets_by_name: FxHashMap<Arc<str>, usize>,
}

impl InMemStore {
    fn register_object(
        &mut self,
        scheduler: &IoScheduler,
        name: &str,
        bytes: Bytes,
        coalesce: Option<CoalesceConfig>,
    ) -> ObjectId {
        let loc: Arc<str> = Arc::from(name);
        let id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(Arc::clone(&loc)),
            64,
            coalesce,
            Some(bytes.len() as u64),
        ));
        self.by_id.insert(id, bytes.clone());
        self.by_name.insert(loc, bytes);
        id
    }

    fn pump(&mut self, scheduler: &IoScheduler, meta_store: Option<&PrefetchedMetaStore>) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(usize::MAX, &mut reads);
        let n = reads.len();
        for pr in reads {
            let Some(data) = self.by_id.get(&pr.object) else {
                continue;
            };
            *self
                .gets_by_name
                .entry(Arc::clone(&pr.identity.location))
                .or_insert(0) += 1;
            let total_len = data.len() as u64;
            let res = match pr.read {
                ByteRead::Range {
                    offset,
                    len,
                    alignment,
                } => {
                    let s = usize::try_from(offset).unwrap_or(0).min(data.len());
                    let e = s.saturating_add(len as usize).min(data.len());
                    let aligned = ByteBuffer::from(data.slice(s..e)).aligned(alignment);
                    ReadResult::new(BufferHandle::new_host(aligned), Some(total_len))
                }
                ByteRead::Suffix { len } => {
                    let l = (len as usize).min(data.len());
                    let aligned =
                        ByteBuffer::from(data.slice(data.len() - l..)).aligned(pr.read.alignment());
                    ReadResult::new(BufferHandle::new_host(aligned), Some(total_len))
                }
            };
            if let Some(ms) = meta_store {
                ms.record_physical_read(&pr, &res);
            }
            scheduler.complete(pr.id, Ok(res));
        }
        n
    }
}

fn drive_splitter(
    splitter: &mut scandal::Splitter,
    store: &mut InMemStore,
    meta_store: Option<&PrefetchedMetaStore>,
) -> VortexResult<(Vec<Split>, usize)> {
    let mut blocked_waves = 0usize;
    loop {
        match splitter.step()? {
            SplitProgress::Blocked(waiter) => {
                blocked_waves += 1;
                let pumped = store.pump(splitter.scheduler(), meta_store);
                assert!(
                    pumped > 0 || waiter.has_advanced(),
                    "Splitter returned Blocked without pending reads or advanced epoch"
                );
            }
            SplitProgress::Done(splits) => return Ok((splits, blocked_waves)),
        }
    }
}

fn execute_scan_rows(
    session: &VortexSession,
    plan: Arc<Plan>,
    blueprint: Arc<Blueprint>,
    scheduler: Arc<IoScheduler>,
    store: &mut InMemStore,
    num_workers: usize,
) -> VortexResult<Vec<(i64, String, f64)>> {
    let scan = Scan::open_with_scheduler(plan, blueprint, scheduler, OrderMode::RowOrdered);
    let mut workers: Vec<_> = (0..num_workers.max(1)).map(|_| scan.worker()).collect();
    let mut batches = Vec::new();
    let mut now_ns = 1_000u64;

    loop {
        let mut all_done = true;
        let mut any_blocked = false;
        for w in &mut workers {
            now_ns += 100;
            match w.step(now_ns)? {
                Progress::Batch(arr) => {
                    all_done = false;
                    batches.push(arr);
                }
                Progress::Yield => {
                    all_done = false;
                }
                Progress::Blocked(_) => {
                    all_done = false;
                    any_blocked = true;
                }
                Progress::Done => {}
            }
        }
        if all_done {
            break;
        }
        if any_blocked {
            let _ = store.pump(scan.scheduler(), None);
        }
    }

    let mut ctx = session.create_execution_ctx();
    let mut rows = Vec::new();
    for b in batches {
        let canon = b.execute::<Canonical>(&mut ctx)?.into_array();
        let st = canon.execute::<StructArray>(&mut ctx)?;
        let ids = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let cats = st
            .unmasked_field(1)
            .clone()
            .execute::<VarBinViewArray>(&mut ctx)?;
        let scores = st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        let id_slice = ids.as_slice::<i64>();
        let score_slice = scores.as_slice::<f64>();
        for i in 0..st.len() {
            let s_sc = cats.execute_scalar(i, &mut ctx)?;
            let s_val = s_sc
                .as_utf8_opt()
                .and_then(|u| u.value())
                .map_or_else(String::new, |v| v.as_str().to_owned());
            rows.push((id_slice[i], s_val, score_slice[i]));
        }
    }
    Ok(rows)
}

fn open_eager_multi_file_plan(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    store: &mut InMemStore,
    specs: &[(&str, bool, u64, Bytes)],
) -> VortexResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut io_sess = scheduler.session(&scope);
    let mut children = Vec::with_capacity(specs.len());
    let mut total_rows = 0u64;

    for (name, is_vortex, rows, data) in specs {
        total_rows += *rows;
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(*name),
            64,
            None,
            Some(data.len() as u64),
        ));
        store.by_id.insert(obj_id, data.clone());
        store.by_name.insert(Arc::from(*name), data.clone());

        let child = if *is_vortex {
            let builder = VortexPlanBuilder::new(session.clone(), obj_id)
                .with_target_morsel_rows(Some(512))
                .with_initial_read_size(512);
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(scheduler, &mut io_sess, Some(&scope));
                builder
                    .open_sans_io(Some(data.len() as u64), &mut io_cx)
                    .await
            });
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            loop {
                match fut.as_mut().poll(&mut cx) {
                    std::task::Poll::Ready(res) => break res?.1,
                    std::task::Poll::Pending => {
                        let _ = store.pump(scheduler, None);
                    }
                }
            }
        } else {
            let builder = ParquetPlanBuilder::new(session.clone(), obj_id)
                .with_file_len(data.len() as u64)
                .with_target_morsel_rows(Some(512));
            let cols = ColMask::all();
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(scheduler, &mut io_sess, Some(&scope));
                builder
                    .open_pruned(data.len() as u64, &cols, &[], &mut io_cx)
                    .await
            });
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            loop {
                match fut.as_mut().poll(&mut cx) {
                    std::task::Poll::Ready(res) => break res?,
                    std::task::Poll::Pending => {
                        let _ = store.pump(scheduler, None);
                    }
                }
            }
        };
        children.push(child);
    }

    Ok(Arc::new(Plan::Concat {
        row_count: total_rows,
        row_space: RowSpace::Dense,
        dtype: table_dtype(),
        children,
    }))
}

#[test]
fn splitter_balanced_mixed_lazy_vortex_and_parquet_bit_identical_to_unsplit_scan()
-> VortexResult<()> {
    let session = make_session();

    // Skewed 4-file mixed Vortex + Parquet dataset totaling 8,000 rows (`600`, `2,400`, `1,500`, `3,500`).
    let vx_0 = write_vortex_file(&session, 0..600, 256)?;
    let pq_1 = write_parquet_file(600..3_000, 800, 200)?;
    let vx_2 = write_vortex_file(&session, 3_000..4_500, 500)?;
    let pq_3 = write_parquet_file(4_500..8_000, 1_000, 250)?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut store = InMemStore::default();
    let id_0 = store.register_object(&scheduler, "s3://lake/part-0.vortex", vx_0.clone(), None);
    let id_1 = store.register_object(&scheduler, "s3://lake/part-1.parquet", pq_1.clone(), None);
    let id_2 = store.register_object(&scheduler, "s3://lake/part-2.vortex", vx_2.clone(), None);
    let id_3 = store.register_object(&scheduler, "s3://lake/part-3.parquet", pq_3.clone(), None);

    let dt = table_dtype();
    let lazy_children: Vec<Arc<Plan>> = vec![
        Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
            VortexPlanBuilder::new(session.clone(), id_0)
                .with_target_morsel_rows(Some(512))
                .with_initial_read_size(512),
            600,
            dt.clone(),
            Some(vx_0.len() as u64),
        )))),
        Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
            ParquetMetadataLoader::new(id_1, pq_1.len() as u64),
            2_400,
            dt.clone(),
            Arc::from([]),
            session.clone(),
        )))),
        Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
            VortexPlanBuilder::new(session.clone(), id_2)
                .with_target_morsel_rows(Some(512))
                .with_initial_read_size(512),
            1_500,
            dt.clone(),
            Some(vx_2.len() as u64),
        )))),
        Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
            ParquetMetadataLoader::new(id_3, pq_3.len() as u64),
            3_500,
            dt.clone(),
            Arc::from([]),
            session.clone(),
        )))),
    ];
    let root_lazy_plan = Arc::new(Plan::Concat {
        row_count: 8_000,
        row_space: RowSpace::Dense,
        dtype: dt,
        children: lazy_children,
    });

    let meta_store = PrefetchedMetaStore::new();
    let mut splitter = Scan::splitter(root_lazy_plan, 4)
        .with_scheduler(Arc::clone(&scheduler))
        .with_meta_store(Arc::clone(&meta_store))
        .with_child_sources([
            "s3://lake/part-0.vortex",
            "s3://lake/part-1.parquet",
            "s3://lake/part-2.vortex",
            "s3://lake/part-3.parquet",
        ]);
    assert_eq!(splitter.state(), SplitState::Pending);

    let (splits, waves) = drive_splitter(&mut splitter, &mut store, Some(&meta_store))?;
    assert_eq!(splitter.state(), SplitState::Done);
    assert!(waves >= 1, "expected async sans-IO footer fetch wave");
    assert_eq!(splitter.stats().lazy_expansions, 4);
    assert_eq!(splits.len(), 4);

    // Despite 5.8x input file size skew (600..3,500), every split gets an exact 2,000-row share!
    let expected_ranges = [0..2_000_u64, 2_000..4_000, 4_000..6_000, 6_000..8_000];
    for (i, sp) in splits.iter().enumerate() {
        assert_eq!(sp.row_range, expected_ranges[i], "split {i} global range");
        assert_eq!(sp.estimated_rows, 2_000, "split {i} estimated_rows");
        assert_eq!(sp.plan.row_count(), 2_000, "split {i} plan.row_count()");
        assert!(!sp.descriptors.is_empty());
        for d in &sp.descriptors {
            assert!(
                d.prefetched_meta.is_some(),
                "descriptor {d:?} missing prefetched footer bytes"
            );
        }
    }

    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));

    // Execute every `Split` independently via 2-worker `RowOrdered` `Scan`!
    let mut union_rows = Vec::with_capacity(8_000);
    for sp in &splits {
        let part_rows = execute_scan_rows(
            &session,
            Arc::clone(&sp.plan),
            Arc::clone(&bp),
            Arc::clone(&scheduler),
            &mut store,
            2,
        )?;
        assert_eq!(part_rows.len(), 2_000);
        union_rows.extend(part_rows);
    }

    // Compare against unsplit `Scan` over the full 4-file mixed plan!
    let unsplit_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut unsplit_store = InMemStore::default();
    let unsplit_plan = open_eager_multi_file_plan(
        &session,
        &unsplit_sched,
        &mut unsplit_store,
        &[
            ("s3://lake/part-0.vortex", true, 600, vx_0),
            ("s3://lake/part-1.parquet", false, 2_400, pq_1),
            ("s3://lake/part-2.vortex", true, 1_500, vx_2),
            ("s3://lake/part-3.parquet", false, 3_500, pq_3),
        ],
    )?;
    let unsplit_rows = execute_scan_rows(
        &session,
        unsplit_plan,
        bp,
        unsplit_sched,
        &mut unsplit_store,
        4,
    )?;

    assert_eq!(union_rows.len(), 8_000);
    assert_eq!(
        union_rows, unsplit_rows,
        "Union of independent Split scans must be 100% bit-identical to unsplit Scan!"
    );
    Ok(())
}

#[test]
fn splitter_prunes_dead_vortex_and_parquet_files_before_balancing() -> VortexResult<()> {
    let session = make_session();

    // 6 alternating Vortex + Parquet files (`1,000` rows each = `6,000` rows total).
    let f0_vx = write_vortex_file(&session, 0..1_000, 500)?;
    let f1_pq = write_parquet_file(1_000..2_000, 500, 250)?;
    let f2_vx = write_vortex_file(&session, 2_000..3_000, 500)?;
    let f3_pq = write_parquet_file(3_000..4_000, 500, 250)?;
    let f4_vx = write_vortex_file(&session, 4_000..5_000, 500)?;
    let f5_pq = write_parquet_file(5_000..6_000, 500, 250)?;

    // Filter: `id >= 3_500 AND id < 5_500`!
    // Prunes 100% of files 0, 1, 2 (`0..3000`), RowGroup 0 of f3_pq (`3000..3500`),
    // and RowGroup 1 of f5_pq (`5500..6000`), leaving exactly `2,000` surviving rows (`3500..5500`)!
    let pred = PredicateExpr::And(vec![
        PredicateExpr::Compare {
            op: CompareOp::Gte,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(3_500_i64),
        },
        PredicateExpr::Compare {
            op: CompareOp::Lt,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(5_500_i64),
        },
    ]);
    let bp = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut store = InMemStore::default();
    let id0 = store.register_object(&scheduler, "f0.vortex", f0_vx.clone(), None);
    let id1 = store.register_object(&scheduler, "f1.parquet", f1_pq.clone(), None);
    let id2 = store.register_object(&scheduler, "f2.vortex", f2_vx.clone(), None);
    let id3 = store.register_object(&scheduler, "f3.parquet", f3_pq.clone(), None);
    let id4 = store.register_object(&scheduler, "f4.vortex", f4_vx.clone(), None);
    let id5 = store.register_object(&scheduler, "f5.parquet", f5_pq.clone(), None);

    let dt = table_dtype();
    let conj_arc: Arc<[_]> = Arc::from(bp.conjuncts.clone());
    let plan = Arc::new(Plan::Concat {
        row_count: 6_000,
        row_space: RowSpace::Dense,
        dtype: dt.clone(),
        children: vec![
            Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                VortexPlanBuilder::new(session.clone(), id0).with_initial_read_size(512),
                1_000,
                dt.clone(),
                Some(f0_vx.len() as u64),
            )))),
            Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                ParquetMetadataLoader::new(id1, f1_pq.len() as u64),
                1_000,
                dt.clone(),
                Arc::clone(&conj_arc),
                session.clone(),
            )))),
            Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                VortexPlanBuilder::new(session.clone(), id2).with_initial_read_size(512),
                1_000,
                dt.clone(),
                Some(f2_vx.len() as u64),
            )))),
            Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                ParquetMetadataLoader::new(id3, f3_pq.len() as u64),
                1_000,
                dt.clone(),
                Arc::clone(&conj_arc),
                session.clone(),
            )))),
            Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                VortexPlanBuilder::new(session.clone(), id4).with_initial_read_size(512),
                1_000,
                dt.clone(),
                Some(f4_vx.len() as u64),
            )))),
            Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                ParquetMetadataLoader::new(id5, f5_pq.len() as u64),
                1_000,
                dt,
                conj_arc,
                session.clone(),
            )))),
        ],
    });

    let mut splitter = Scan::splitter(plan, 4)
        .with_scheduler(Arc::clone(&scheduler))
        .with_blueprint(Arc::clone(&bp))
        .with_child_sources([
            "f0.vortex",
            "f1.parquet",
            "f2.vortex",
            "f3.parquet",
            "f4.vortex",
            "f5.parquet",
        ]);

    let (splits, _) = drive_splitter(&mut splitter, &mut store, None)?;
    let st = splitter.stats();
    assert_eq!(
        st.segments_pruned, 3,
        "all 3 dead files (f0, f1, f2) must be pruned completely: {st:?}"
    );
    assert!(
        st.pruned_rows >= 4_000,
        "expected >= 4,000 pruned rows (3 dead files + 2 dead RowGroups), got {st:?}"
    );
    assert_eq!(splits.len(), 4);

    // Every one of the 4 splits gets an exact 500-row slice of the 2,000 surviving rows,
    // and NONE of the splits reference `f0.vortex`, `f1.parquet`, or `f2.vortex`!
    let gets_before_scan_f0 = store.gets_by_name.get("f0.vortex").copied().unwrap_or(0);
    let gets_before_scan_f1 = store.gets_by_name.get("f1.parquet").copied().unwrap_or(0);
    let gets_before_scan_f2 = store.gets_by_name.get("f2.vortex").copied().unwrap_or(0);

    let mut split_union = Vec::new();
    for sp in &splits {
        assert_eq!(sp.estimated_rows, 500);
        for d in &sp.descriptors {
            assert!(
                !matches!(
                    d.source_id.as_ref(),
                    "f0.vortex" | "f1.parquet" | "f2.vortex"
                ),
                "pruned file leaked into SplitDescriptor: {d:?}"
            );
        }
        let rows = execute_scan_rows(
            &session,
            Arc::clone(&sp.plan),
            Arc::clone(&bp),
            Arc::clone(&scheduler),
            &mut store,
            2,
        )?;
        split_union.extend(rows);
    }

    // Zero data GETs issued on pruned files during split execution!
    assert_eq!(
        store.gets_by_name.get("f0.vortex").copied().unwrap_or(0),
        gets_before_scan_f0
    );
    assert_eq!(
        store.gets_by_name.get("f1.parquet").copied().unwrap_or(0),
        gets_before_scan_f1
    );
    assert_eq!(
        store.gets_by_name.get("f2.vortex").copied().unwrap_or(0),
        gets_before_scan_f2
    );

    // Verify bit-identical output against unsplit filtered scan!
    let unsplit_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut unsplit_store = InMemStore::default();
    let unsplit_plan = open_eager_multi_file_plan(
        &session,
        &unsplit_sched,
        &mut unsplit_store,
        &[
            ("f0.vortex", true, 1_000, f0_vx),
            ("f1.parquet", false, 1_000, f1_pq),
            ("f2.vortex", true, 1_000, f2_vx),
            ("f3.parquet", false, 1_000, f3_pq),
            ("f4.vortex", true, 1_000, f4_vx),
            ("f5.parquet", false, 1_000, f5_pq),
        ],
    )?;
    let unsplit_rows = execute_scan_rows(
        &session,
        unsplit_plan,
        bp,
        unsplit_sched,
        &mut unsplit_store,
        4,
    )?;

    assert_eq!(split_union.len(), 2_000);
    assert_eq!(split_union, unsplit_rows);
    Ok(())
}

#[test]
fn splitter_descriptor_wire_roundtrip_and_zero_metadata_gets_on_remote_workers() -> VortexResult<()>
{
    let session = make_session();

    // Write slightly larger Vortex + Parquet files so data segments sit before the footer tail!
    let vx_bytes = write_vortex_file(&session, 0..2_000, 500)?;
    let pq_bytes = write_parquet_file(2_000..4_000, 1_000, 250)?;

    // Coordinator splits into 4 partitions and captures footer bytes via `PrefetchedMetaStore`.
    let coord_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut coord_store = InMemStore::default();
    let vx_id = coord_store.register_object(
        &coord_sched,
        "s3://dist/shard-a.vortex",
        vx_bytes.clone(),
        None,
    );
    let pq_id = coord_store.register_object(
        &coord_sched,
        "s3://dist/shard-b.parquet",
        pq_bytes.clone(),
        None,
    );

    let dt = table_dtype();
    let coord_plan = Arc::new(Plan::Concat {
        row_count: 4_000,
        row_space: RowSpace::Dense,
        dtype: dt.clone(),
        children: vec![
            Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                VortexPlanBuilder::new(session.clone(), vx_id).with_initial_read_size(4_096),
                2_000,
                dt.clone(),
                Some(vx_bytes.len() as u64),
            )))),
            Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                ParquetMetadataLoader::new(pq_id, pq_bytes.len() as u64),
                2_000,
                dt,
                Arc::from([]),
                session.clone(),
            )))),
        ],
    });

    let meta_store = PrefetchedMetaStore::new();
    let mut splitter = Scan::splitter(coord_plan, 4)
        .with_scheduler(Arc::clone(&coord_sched))
        .with_meta_store(Arc::clone(&meta_store))
        .with_child_sources(["s3://dist/shard-a.vortex", "s3://dist/shard-b.parquet"]);
    let (splits, _) = drive_splitter(&mut splitter, &mut coord_store, Some(&meta_store))?;
    assert_eq!(splits.len(), 4);

    // Serialize ONLY the wire `SplitDescriptor`s (`Bytes`) to simulate RPC dispatch to 4 stateless remote workers!
    let wire_payloads: Vec<Bytes> = splits
        .iter()
        .map(|sp| SplitDescriptor::encode_batch(&sp.descriptors))
        .collect();

    let bp = Arc::new(Blueprint::compile(
        None,
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let mut remote_union_rows = Vec::with_capacity(4_000);
    let mut remote_metadata_gets = 0usize;

    for wire in wire_payloads {
        let decoded = SplitDescriptor::decode_batch(wire)?;
        assert_eq!(decoded.len(), 1);
        let desc = &decoded[0];
        assert!(desc.prefetched_meta.is_some());

        // Single-descriptor roundtrip check as well:
        let single_rt = SplitDescriptor::from_bytes(desc.to_bytes())?;
        assert_eq!(&single_rt, desc);

        // Spin up a completely isolated remote worker `IoScheduler`!
        let worker_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let is_vortex = desc.source_id.ends_with(".vortex");
        let raw_file = if is_vortex { &vx_bytes } else { &pq_bytes };
        let file_len = raw_file.len() as u64;
        let obj_id = worker_sched.register(ObjectSpec::new(
            ObjectIdentity::named(Arc::clone(&desc.source_id)),
            64,
            None,
            Some(file_len),
        ));

        let open_scope = worker_sched.scope();
        let mut open_sess = worker_sched.session(&open_scope);
        let _ = desc.seed_tail_in_scheduler(&worker_sched, obj_id, file_len, &open_scope);

        // Open the remote file plan using `desc.satisfy_tail_read(...)` — assert ZERO storage GETs during open!
        let full_file_plan = if is_vortex {
            let builder =
                VortexPlanBuilder::new(session.clone(), obj_id).with_initial_read_size(4_096);
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&worker_sched, &mut open_sess, Some(&open_scope));
                builder.open_sans_io(Some(file_len), &mut io_cx).await
            });
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            loop {
                match fut.as_mut().poll(&mut cx) {
                    std::task::Poll::Ready(res) => break res?.1,
                    std::task::Poll::Pending => {
                        let mut pending = Vec::new();
                        worker_sched.take_reads(usize::MAX, &mut pending);
                        for pr in pending {
                            if let Some(hit) = desc.satisfy_tail_read(file_len, &pr.read) {
                                worker_sched.complete(pr.id, Ok(hit));
                            } else {
                                remote_metadata_gets += 1;
                            }
                        }
                    }
                }
            }
        } else {
            let builder = ParquetPlanBuilder::new(session.clone(), obj_id).with_file_len(file_len);
            let cols = ColMask::all();
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&worker_sched, &mut open_sess, Some(&open_scope));
                builder.open_pruned(file_len, &cols, &[], &mut io_cx).await
            });
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            loop {
                match fut.as_mut().poll(&mut cx) {
                    std::task::Poll::Ready(res) => break res?,
                    std::task::Poll::Pending => {
                        let mut pending = Vec::new();
                        worker_sched.take_reads(usize::MAX, &mut pending);
                        for pr in pending {
                            if let Some(hit) = desc.satisfy_tail_read(file_len, &pr.read) {
                                worker_sched.complete(pr.id, Ok(hit));
                            } else {
                                remote_metadata_gets += 1;
                            }
                        }
                    }
                }
            }
        };

        let sliced_remote_plan = WindowedPlan::slice(&full_file_plan, desc.row_range.clone());
        let mut worker_store = InMemStore::default();
        worker_store.by_id.insert(obj_id, raw_file.clone());
        worker_store
            .by_name
            .insert(Arc::clone(&desc.source_id), raw_file.clone());

        let rows = execute_scan_rows(
            &session,
            sliced_remote_plan,
            Arc::clone(&bp),
            worker_sched,
            &mut worker_store,
            2,
        )?;
        assert_eq!(rows.len(), 1_000);
        remote_union_rows.extend(rows);
    }

    assert_eq!(
        remote_metadata_gets, 0,
        "Remote workers must issue 0 redundant metadata/footer GETs when prefetched_meta is shipped!"
    );
    let expected_ids: Vec<i64> = (0..4_000).collect();
    let got_ids: Vec<i64> = remote_union_rows.iter().map(|(id, _, _)| *id).collect();
    assert_eq!(got_ids, expected_ids);
    Ok(())
}

#[derive(Debug)]
struct CountingDeleteSource {
    deleted: RowSet,
    fetch_calls: Arc<AtomicUsize>,
}

impl DeleteSource for CountingDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        None
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        self.fetch_calls.fetch_add(1, Ordering::SeqCst);
        let out = surviving.intersect(&self.deleted);
        Box::pin(async move { Ok(out) })
    }
}

#[test]
fn splitter_deleted_files_prune_before_delete_io_and_balance_live_rows() -> VortexResult<()> {
    let session = make_session();

    let f0_pruned = write_vortex_file(&session, 0..1_000, 500)?;
    let f1_all_deleted = write_parquet_file(1_000..2_000, 500, 250)?;
    let f2_vx = write_vortex_file(&session, 2_000..3_000, 500)?;
    let f3_pq = write_parquet_file(3_000..4_000, 500, 250)?;

    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut store = InMemStore::default();
    let id0 = store.register_object(&scheduler, "del-0.vortex", f0_pruned.clone(), None);
    let id1 = store.register_object(&scheduler, "del-1.parquet", f1_all_deleted.clone(), None);
    let id2 = store.register_object(&scheduler, "del-2.vortex", f2_vx.clone(), None);
    let id3 = store.register_object(&scheduler, "del-3.parquet", f3_pq.clone(), None);

    let pred = PredicateExpr::Compare {
        op: CompareOp::Gte,
        mode: CompareMode::TotalOrder,
        col: FieldId(0),
        lit: Scalar::from(1_000_i64),
    };
    let bp = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));

    let calls_pruned = Arc::new(AtomicUsize::new(0));
    let calls_all_del = Arc::new(AtomicUsize::new(0));
    let calls_f2 = Arc::new(AtomicUsize::new(0));
    let calls_f3 = Arc::new(AtomicUsize::new(0));

    let every_4th: Vec<u64> = (0..1_000_u64).filter(|r| r % 4 == 0).collect();
    let del_quarter = RowSet::from_indices(every_4th);

    let dt = table_dtype();
    let conj_arc: Arc<[_]> = Arc::from(bp.conjuncts.clone());
    let plan = Arc::new(Plan::Concat {
        row_count: 4_000,
        row_space: RowSpace::Dense,
        dtype: dt.clone(),
        children: vec![
            // File 0 (`0..1000`): Pruned by `id >= 1000` -> `CountingDeleteSource` MUST NOT be called!
            Arc::new(Plan::Deleted {
                data: Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                    VortexPlanBuilder::new(session.clone(), id0).with_initial_read_size(512),
                    1_000,
                    dt.clone(),
                    Some(f0_pruned.len() as u64),
                )))),
                deletes: Arc::new(CountingDeleteSource {
                    deleted: del_quarter.clone(),
                    fetch_calls: Arc::clone(&calls_pruned),
                }),
            }),
            // File 1 (`1000..2000`): 100% deleted -> dropped from `Vec<Split>`!
            Arc::new(Plan::Deleted {
                data: Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                    ParquetMetadataLoader::new(id1, f1_all_deleted.len() as u64),
                    1_000,
                    dt.clone(),
                    Arc::clone(&conj_arc),
                    session.clone(),
                )))),
                deletes: Arc::new(CountingDeleteSource {
                    deleted: RowSet::from_range(0..1_000),
                    fetch_calls: Arc::clone(&calls_all_del),
                }),
            }),
            // File 2 (`2000..3000`): 250 deleted -> 750 live!
            Arc::new(Plan::Deleted {
                data: Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                    VortexPlanBuilder::new(session.clone(), id2).with_initial_read_size(512),
                    1_000,
                    dt.clone(),
                    Some(f2_vx.len() as u64),
                )))),
                deletes: Arc::new(CountingDeleteSource {
                    deleted: del_quarter.clone(),
                    fetch_calls: Arc::clone(&calls_f2),
                }),
            }),
            // File 3 (`3000..4000`): 250 deleted -> 750 live!
            Arc::new(Plan::Deleted {
                data: Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
                    ParquetMetadataLoader::new(id3, f3_pq.len() as u64),
                    1_000,
                    dt,
                    conj_arc,
                    session.clone(),
                )))),
                deletes: Arc::new(CountingDeleteSource {
                    deleted: del_quarter,
                    fetch_calls: Arc::clone(&calls_f3),
                }),
            }),
        ],
    });

    let mut splitter = Scan::splitter(plan, 3)
        .with_scheduler(Arc::clone(&scheduler))
        .with_blueprint(Arc::clone(&bp));
    let (splits, _) = drive_splitter(&mut splitter, &mut store, None)?;

    assert_eq!(
        calls_pruned.load(Ordering::SeqCst),
        0,
        "Data min/max pruning MUST run before DeleteSource::fetch_deleted (`R7`)!"
    );
    assert_eq!(calls_all_del.load(Ordering::SeqCst), 1);
    assert_eq!(calls_f2.load(Ordering::SeqCst), 1);
    assert_eq!(calls_f3.load(Ordering::SeqCst), 1);

    // 750 + 750 = 1,500 live rows partitioned into 3 balanced splits of 500 live rows each!
    assert_eq!(splits.len(), 3);
    let mut split_ids = Vec::new();
    for sp in &splits {
        assert_eq!(sp.estimated_rows, 500);
        let rows = execute_scan_rows(
            &session,
            Arc::clone(&sp.plan),
            Arc::clone(&bp),
            Arc::clone(&scheduler),
            &mut store,
            2,
        )?;
        assert_eq!(rows.len(), 500);
        split_ids.extend(rows.into_iter().map(|(id, _, _)| id));
    }

    // Confirm workers hit `ResolvedDeleteSource::initial_mask()` with 0 extra `fetch_deleted` calls!
    assert_eq!(calls_f2.load(Ordering::SeqCst), 1);
    assert_eq!(calls_f3.load(Ordering::SeqCst), 1);

    let expected_ids: Vec<i64> = (2_000..4_000_i64)
        .filter(|&id| ((id - 2_000) % 1_000) % 4 != 0)
        .collect();
    assert_eq!(split_ids, expected_ids);
    Ok(())
}

#[derive(Debug)]
struct CountingManifestNode {
    dtype: DType,
    children: Vec<Arc<Plan>>,
    row_count: u64,
    expansions: Arc<AtomicUsize>,
}

impl LazyNode for CountingManifestNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand(
        &self,
        _cols: &ColMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        self.expansions.fetch_add(1, Ordering::SeqCst);
        let plan = Arc::new(Plan::Concat {
            row_count: self.row_count,
            row_space: RowSpace::Dense,
            dtype: self.dtype.clone(),
            children: self.children.clone(),
        });
        Box::pin(async move { Ok(plan) })
    }
}

#[test]
fn splitter_minimal_hierarchy_stops_at_manifest_level_without_file_footer_io() -> VortexResult<()> {
    let dt = table_dtype();
    let manifest_expansions = Arc::new(AtomicUsize::new(0));
    let shard_expansions = Arc::new(AtomicUsize::new(0));

    // 8 child shard `LazyNode`s of `1,000` rows each under 1 root manifest `LazyNode` (`8,000` rows).
    let shards: Vec<Arc<Plan>> = (0..8)
        .map(|_| {
            Arc::new(Plan::Lazy(Arc::new(CountingManifestNode {
                dtype: dt.clone(),
                children: Vec::new(),
                row_count: 1_000,
                expansions: Arc::clone(&shard_expansions),
            })))
        })
        .collect();

    let root = Arc::new(Plan::Lazy(Arc::new(CountingManifestNode {
        dtype: dt,
        children: shards,
        row_count: 8_000,
        expansions: Arc::clone(&manifest_expansions),
    })));

    let mut splitter = Scan::splitter(root, 4).with_lazy_expansion(LazyExpansion::MinimalHierarchy);
    let splits = match splitter.step()? {
        SplitProgress::Done(s) => s,
        SplitProgress::Blocked(_) => {
            vortex_error::vortex_bail!("in-memory manifest should expand synchronously")
        }
    };

    assert_eq!(manifest_expansions.load(Ordering::SeqCst), 1);
    assert_eq!(
        shard_expansions.load(Ordering::SeqCst),
        0,
        "MinimalHierarchy must NOT expand child LazyNodes once 8 balanced shards >= target_splits=4!"
    );
    assert_eq!(splitter.stats().lazy_expansions, 1);
    assert_eq!(splits.len(), 4);
    for (idx, sp) in splits.iter().enumerate() {
        let start = (idx as u64) * 2_000;
        assert_eq!(sp.row_range, start..(start + 2_000));
        assert_eq!(sp.estimated_rows, 2_000);
    }
    Ok(())
}

#[derive(Debug)]
struct MultiZoneSource {
    zone_len: u64,
    row_count: u64,
    mins: Vec<i64>,
    maxs: Vec<i64>,
}

impl scandal::plan::ZoneSource for MultiZoneSource {
    fn zone_bounds(&self) -> scandal::plan::ZoneBounds {
        scandal::plan::ZoneBounds::Fixed {
            zone_len: self.zone_len,
            row_count: self.row_count,
        }
    }

    fn eval_stat_expr(
        &self,
        _expr: &scandal::plan::StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<scandal::plan::ZoneMask>> {
        let n = self.mins.len();
        Box::pin(async move {
            Ok(scandal::plan::ZoneMask {
                live: vec![true; n],
            })
        })
    }

    fn eval_aggregate(
        &self,
        agg: &scandal::plan::AggSpec,
        _live_zones: &scandal::plan::ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<scandal::plan::Summary>>> {
        let out: Vec<scandal::plan::Summary> = match agg.op {
            scandal::plan::AggOp::Min => self
                .mins
                .iter()
                .map(|&v| scandal::plan::Summary::Scalar(Scalar::from(v as f64)))
                .collect(),
            scandal::plan::AggOp::Max => self
                .maxs
                .iter()
                .map(|&v| scandal::plan::Summary::Scalar(Scalar::from(v as f64)))
                .collect(),
            scandal::plan::AggOp::Count => (0..self.mins.len())
                .map(|_| scandal::plan::Summary::ExactCount(self.zone_len))
                .collect(),
            scandal::plan::AggOp::Sum => vec![scandal::plan::Summary::Fallback; self.mins.len()],
        };
        Box::pin(async move { Ok(out) })
    }
}

#[test]
fn splitter_partial_zone_pruning_rowgroup_granularity_and_io_error_propagation() -> VortexResult<()>
{
    let session = make_session();

    // 1. Partial zone pruning inside a 3-zone Vortex file (`0..500`, `500..1000`, `1000..1500`)
    // where zone 1 (`500..1000`) is falsified by `(id < 500 OR id >= 1000)`!
    let vx_bytes = write_vortex_file(&session, 0..1_500, 500)?;
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut store = InMemStore::default();
    let vx_plan_raw = open_eager_multi_file_plan(
        &session,
        &sched,
        &mut store,
        &[("zoned.vortex", true, 1_500, vx_bytes)],
    )?;
    let zoned_plan = Arc::new(Plan::Zoned {
        data: vx_plan_raw,
        zones: Arc::new(MultiZoneSource {
            zone_len: 500,
            row_count: 1_500,
            mins: vec![0, 500, 1_000],
            maxs: vec![499, 999, 1_499],
        }),
    });

    let pred = PredicateExpr::Or(
        Box::new(PredicateExpr::Compare {
            op: CompareOp::Lt,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(500_i64),
        }),
        Box::new(PredicateExpr::Compare {
            op: CompareOp::Gte,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(1_000_i64),
        }),
    );
    let bp = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));

    let mut splitter = Scan::splitter(zoned_plan, 4)
        .with_scheduler(Arc::clone(&sched))
        .with_blueprint(Arc::clone(&bp));
    let (splits, _) = drive_splitter(&mut splitter, &mut store, None)?;
    assert_eq!(splitter.stats().pruned_rows, 500);
    assert_eq!(splits.len(), 4);
    let mut ids_got = Vec::new();
    for sp in &splits {
        assert_eq!(sp.estimated_rows, 250);
        let part = execute_scan_rows(
            &session,
            Arc::clone(&sp.plan),
            Arc::clone(&bp),
            Arc::clone(&sched),
            &mut store,
            1,
        )?;
        ids_got.extend(part.into_iter().map(|(id, _, _)| id));
    }
    let expected_ids: Vec<i64> = (0..500).chain(1_000..1_500).collect();
    assert_eq!(ids_got, expected_ids);

    // 2. Non-indexed Parquet file (`SeekGranularity::RowGroup`, `write_page_index` disabled):
    // 2 RowGroups of 500 rows with `target_splits = 4` stays cleanly at 2 indivisible RowGroup splits!
    let (p_ids, p_cats, p_scores) = generate_rows(0..1_000);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8View, false),
        Field::new("score", DataType::Float64, false),
    ]));
    let props_no_idx = WriterProperties::builder()
        .set_max_row_group_row_count(Some(500))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(true)
        .build();
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(p_ids)),
            Arc::new(arrow_array::StringViewArray::from(p_cats)),
            Arc::new(Float64Array::from(p_scores)),
        ],
    )
    .map_err(|e| vortex_error::vortex_err!("{e}"))?;
    let mut pq_v1_out = Vec::new();
    {
        let mut w = ArrowWriter::try_new(&mut pq_v1_out, schema, Some(props_no_idx))
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;
        w.write(&rb).map_err(|e| vortex_error::vortex_err!("{e}"))?;
        w.close().map_err(|e| vortex_error::vortex_err!("{e}"))?;
    }
    let pq_v1_bytes = Bytes::from(pq_v1_out);
    let rg_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut rg_store = InMemStore::default();
    let rg_id = rg_store.register_object(&rg_sched, "legacy_v1.parquet", pq_v1_bytes.clone(), None);
    let rg_lazy = Arc::new(Plan::Lazy(Arc::new(ParquetLazyFileNode::new(
        ParquetMetadataLoader::new(rg_id, pq_v1_bytes.len() as u64),
        1_000,
        table_dtype(),
        Arc::from([]),
        session.clone(),
    ))));
    let mut rg_splitter = Scan::splitter(rg_lazy, 4).with_scheduler(Arc::clone(&rg_sched));
    let (rg_splits, _) = drive_splitter(&mut rg_splitter, &mut rg_store, None)?;
    assert_eq!(
        rg_splits.len(),
        2,
        "Non-indexed RowGroup-granularity Parquet chunks must stay RowGroup-aligned!"
    );
    assert_eq!(rg_splits[0].estimated_rows, 500);
    assert_eq!(rg_splits[1].estimated_rows, 500);

    // 3. Sans-IO error propagation when backing storage fails during `LazyNode::expand`:
    let err_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let bad_id = err_sched.register(ObjectSpec::nvme("broken.vortex", Some(4_096)));
    let bad_lazy = Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
        VortexPlanBuilder::new(session, bad_id).with_initial_read_size(512),
        1_000,
        table_dtype(),
        Some(4_096),
    ))));
    let mut bad_splitter = Scan::splitter(bad_lazy, 2).with_scheduler(Arc::clone(&err_sched));
    match bad_splitter.step()? {
        SplitProgress::Blocked(_) => {
            let mut pending = Vec::new();
            err_sched.take_reads(usize::MAX, &mut pending);
            for pr in pending {
                err_sched.complete(
                    pr.id,
                    Err(Arc::new(vortex_error::vortex_err!("simulated S3 503"))),
                );
            }
            let err_res = bad_splitter.step();
            assert!(
                err_res.is_err(),
                "expected I/O failure to propagate from Splitter::step"
            );
            assert_eq!(bad_splitter.state(), SplitState::Done);
        }
        SplitProgress::Done(_) => {
            vortex_error::vortex_bail!("expected Blocked before completing simulated I/O error")
        }
    }
    Ok(())
}

#[derive(Copy, Clone)]
struct TestSendConstPtr<T>(*const T);
// SAFETY: Used strictly inside `TwoRttLazyNode` to verify `PinnedNodeFuture` keeps `Arg` (`ColMask`)
// heap-resident across `Splitter::step()` yields.
unsafe impl<T: Sync> Send for TestSendConstPtr<T> {}
impl<T> TestSendConstPtr<T> {
    const fn get(self) -> *const T {
        self.0
    }
}

#[derive(Copy, Clone)]
struct TestSendMutPtr<T>(*mut T);
// SAFETY: Used strictly inside `TwoRttLazyNode` to verify `PinnedNodeFuture` keeps its dedicated
// heap `IoCx` + `IoSession` alive and unaliased across `Splitter::step()` yields.
unsafe impl<T: Send> Send for TestSendMutPtr<T> {}
impl<T> TestSendMutPtr<T> {
    const fn get(self) -> *mut T {
        self.0
    }
}

#[derive(Debug)]
struct TwoRttLazyNode {
    object_id: ObjectId,
    resolved_plan: Arc<Plan>,
    expected_col_check: FieldId,
}

impl LazyNode for TwoRttLazyNode {
    fn row_count(&self) -> u64 {
        self.resolved_plan.row_count()
    }

    fn dtype(&self) -> &DType {
        plan_dtype_ref(&self.resolved_plan)
    }

    fn expand(&self, cols: &ColMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let mut b1 = scandal::io::ReadBatchBuilder::with_capacity(1);
        b1.add_fetch(scandal::io::ReadTarget::new(
            self.object_id,
            ByteRead::range(0, 8),
        ));
        let batch1 = io
            .session_mut()
            .submit_batch(b1, scandal::io::Priority::Pioneer);
        let sched_1 = Arc::clone(io.scheduler());
        sched_1.flush(io.session_mut(), None);

        let cols_ptr = TestSendConstPtr(std::ptr::from_ref(cols));
        let io_ptr = TestSendMutPtr(std::ptr::from_mut(io).cast::<IoCx<'static>>());

        Box::pin(async move {
            // RTT 1: yields `Poll::Pending` -> `Splitter::step()` #1 returns `SplitProgress::Blocked`
            // and pops the entire `step()` #1 stack frame!
            std::future::poll_fn(|cx| match batch1.poll() {
                scandal::io::ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                scandal::io::ReadBatchStep::Blocked(w) => {
                    if w.register(cx.waker().clone()) {
                        match batch1.poll() {
                            scandal::io::ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                            scandal::io::ReadBatchStep::Blocked(_) => std::task::Poll::Pending,
                        }
                    } else {
                        std::task::Poll::Pending
                    }
                }
            })
            .await
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;

            // RTT 2 AFTER `.await` #1 on `Splitter::step()` #2: directly dereferences `cols` and
            // `io.session_mut()` from `PinnedNodeFuture`'s heap `TaskStorage` + `Box<IoCx>`!
            let cols_ref = unsafe { &*cols_ptr.get() };
            if !cols_ref.contains(self.expected_col_check) {
                vortex_error::vortex_bail!("missing expected projected column after first await");
            }
            let io_ref = unsafe { &mut *io_ptr.get() };
            let sched_2 = Arc::clone(io_ref.scheduler());
            let mut b2 = scandal::io::ReadBatchBuilder::with_capacity(1);
            b2.add_fetch(scandal::io::ReadTarget::new(
                self.object_id,
                ByteRead::range(8, 8),
            ));
            let batch2 = io_ref
                .session_mut()
                .submit_batch(b2, scandal::io::Priority::Pioneer);
            sched_2.flush(io_ref.session_mut(), None);

            std::future::poll_fn(|cx| match batch2.poll() {
                scandal::io::ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                scandal::io::ReadBatchStep::Blocked(w) => {
                    if w.register(cx.waker().clone()) {
                        match batch2.poll() {
                            scandal::io::ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                            scandal::io::ReadBatchStep::Blocked(_) => std::task::Poll::Pending,
                        }
                    } else {
                        std::task::Poll::Pending
                    }
                }
            })
            .await
            .map_err(|e| vortex_error::vortex_err!("{e}"))?;

            Ok(Arc::clone(&self.resolved_plan))
        })
    }
}

fn plan_dtype_ref(plan: &Plan) -> &DType {
    match plan {
        Plan::Concat { dtype, .. } => dtype,
        Plan::Struct { fields, .. } => fields.dtype(),
        Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => plan_dtype_ref(data),
        Plan::Dict { values, .. } => plan_dtype_ref(values),
        Plan::Nested(n) => n.dtype(),
        Plan::Lazy(n) => n.dtype(),
        Plan::Leaf(n) => n.dtype(),
    }
}

#[derive(Debug)]
struct FloatZeroZoneSource {
    row_count: u64,
    min: f64,
    max: f64,
}

impl scandal::plan::ZoneSource for FloatZeroZoneSource {
    fn zone_bounds(&self) -> scandal::plan::ZoneBounds {
        scandal::plan::ZoneBounds::Fixed {
            zone_len: self.row_count,
            row_count: self.row_count,
        }
    }

    fn eval_stat_expr(
        &self,
        _expr: &scandal::plan::StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<scandal::plan::ZoneMask>> {
        Box::pin(async move { Ok(scandal::plan::ZoneMask { live: vec![true] }) })
    }

    fn eval_aggregate(
        &self,
        agg: &scandal::plan::AggSpec,
        _live_zones: &scandal::plan::ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<scandal::plan::Summary>>> {
        let s = match agg.op {
            scandal::plan::AggOp::Min => scandal::plan::Summary::Scalar(Scalar::from(self.min)),
            scandal::plan::AggOp::Max => scandal::plan::Summary::Scalar(Scalar::from(self.max)),
            scandal::plan::AggOp::Count => scandal::plan::Summary::ExactCount(self.row_count),
            scandal::plan::AggOp::Sum => scandal::plan::Summary::Fallback,
        };
        Box::pin(async move { Ok(vec![s]) })
    }
}

#[test]
fn splitter_multi_rtt_concurrent_lazy_nodes_and_r6_float_zero_nan_soundness() -> VortexResult<()> {
    let session = make_session();
    let vx_a = write_vortex_file(&session, 0..1_000, 500)?;
    let vx_b = write_vortex_file(&session, 1_000..2_000, 500)?;

    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let mut store = InMemStore::default();
    let plan_a = open_eager_multi_file_plan(
        &session,
        &sched,
        &mut store,
        &[("rtt-a.vortex", true, 1_000, vx_a.clone())],
    )?;
    let plan_b = open_eager_multi_file_plan(
        &session,
        &sched,
        &mut store,
        &[("rtt-b.vortex", true, 1_000, vx_b.clone())],
    )?;
    let id_a = store.register_object(&sched, "meta-a.bin", vx_a, None);
    let id_b = store.register_object(&sched, "meta-b.bin", vx_b, None);

    let root = Arc::new(Plan::Concat {
        row_count: 2_000,
        row_space: RowSpace::Dense,
        dtype: table_dtype(),
        children: vec![
            Arc::new(Plan::Lazy(Arc::new(TwoRttLazyNode {
                object_id: id_a,
                resolved_plan: Arc::clone(&plan_a),
                expected_col_check: FieldId(0),
            }))),
            Arc::new(Plan::Lazy(Arc::new(TwoRttLazyNode {
                object_id: id_b,
                resolved_plan: Arc::clone(&plan_b),
                expected_col_check: FieldId(0),
            }))),
        ],
    });

    let mut splitter = Scan::splitter(root, 4)
        .with_scheduler(Arc::clone(&sched))
        .with_cols(ColMask::from_indices(vec![FieldId(0), FieldId(2)]));

    // Step 1 -> RTT 1 Blocked across both concurrent slots!
    assert!(matches!(splitter.step()?, SplitProgress::Blocked(_)));
    assert_eq!(store.pump(&sched, None), 2);

    // Step 2 -> RTT 2 Blocked across both concurrent slots!
    assert!(matches!(splitter.step()?, SplitProgress::Blocked(_)));
    assert_eq!(store.pump(&sched, None), 2);

    // Step 3 -> Done with 4 balanced 500-row splits!
    let splits = match splitter.step()? {
        SplitProgress::Done(s) => s,
        SplitProgress::Blocked(_) => {
            vortex_error::vortex_bail!("expected Done after completing 2nd RTT")
        }
    };
    assert_eq!(splits.len(), 4);
    for sp in &splits {
        assert_eq!(sp.estimated_rows, 500);
    }

    // R6 float signed-zero + unknown-NaN soundness checks on `ZonedPruneDriver`:
    let float_zoned = Arc::new(Plan::Zoned {
        data: plan_a,
        zones: Arc::new(FloatZeroZoneSource {
            row_count: 1_000,
            min: 0.0_f64, // +0.0!
            max: 0.0_f64, // +0.0!
        }),
    });

    // (a) `score == -0.0` under IEEE-754 `CompareMode::Float` MUST NOT prune a `[+0.0, +0.0]` zone!
    let pred_neg_zero = PredicateExpr::Compare {
        op: CompareOp::Eq,
        mode: CompareMode::Float,
        col: FieldId(2),
        lit: Scalar::from(-0.0_f64),
    };
    let bp_neg_zero = Arc::new(Blueprint::compile(
        Some(&pred_neg_zero),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let mut sp_nz = Scan::splitter(Arc::clone(&float_zoned), 2)
        .with_scheduler(Arc::clone(&sched))
        .with_blueprint(bp_neg_zero);
    let (nz_splits, _) = drive_splitter(&mut sp_nz, &mut store, None)?;
    assert_eq!(
        nz_splits.len(),
        2,
        "widen_min_zero(+0.0 -> -0.0) must preserve zone for `score == -0.0`!"
    );

    // (b) `score != 0.0` MUST NOT prune when `nan_count` is `None` (zone could contain NaN)!
    let pred_neq = PredicateExpr::Compare {
        op: CompareOp::NotEq,
        mode: CompareMode::Float,
        col: FieldId(2),
        lit: Scalar::from(0.0_f64),
    };
    let bp_neq = Arc::new(Blueprint::compile(
        Some(&pred_neq),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let mut sp_neq = Scan::splitter(Arc::clone(&float_zoned), 2)
        .with_scheduler(Arc::clone(&sched))
        .with_blueprint(bp_neq);
    let (neq_splits, _) = drive_splitter(&mut sp_neq, &mut store, None)?;
    assert_eq!(
        neq_splits.len(),
        2,
        "`nan_count: None` on float column must abstain from `!=` pruning!"
    );

    // (c) `score > 10.0` under IEEE-754 `CompareMode::Float` DOES soundly prune `[+0.0, +0.0]`!
    let pred_gt = PredicateExpr::Compare {
        op: CompareOp::Gt,
        mode: CompareMode::Float,
        col: FieldId(2),
        lit: Scalar::from(10.0_f64),
    };
    let bp_gt = Arc::new(Blueprint::compile(
        Some(&pred_gt),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let mut sp_gt = Scan::splitter(float_zoned, 2)
        .with_scheduler(Arc::clone(&sched))
        .with_blueprint(bp_gt);
    let (gt_splits, _) = drive_splitter(&mut sp_gt, &mut store, None)?;
    assert!(
        gt_splits.is_empty(),
        "`CompareMode::Float` `score > 10.0` must prune `[0.0, 0.0]` zone!"
    );
    Ok(())
}
