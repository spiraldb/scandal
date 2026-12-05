//! End-to-end verification of Wave 13 Track A core combinators & general `PredicateExpr`:
//! 1. `ConstantLeaf` + `ConstantZoneSource` (`FalsifyExpr` partition pruning + `SatisfyExpr`
//!    filter elision + 0-I/O `COUNT(*)` pushdown).
//! 2. `RemapFieldTable` + `CastLeaf` + `ConstantLeaf` + `RowIdLeaf` schema evolution (`FieldId`
//!    reordering, `Int32 -> Int64` / `Float32 -> Float64` / `Int32 -> Float64` widening including
//!    `Plan::Dict`, Iceberg v3 `initial-default` & missing `NULL` columns, and exact `_row_id`
//!    lineage across `Plan::Zoned`, `Plan::Deleted`, and multi-worker `Plan::Concat` stealing).
//! 3. `PredicateExpr::ColCmp` cross-column zone interval `FalsifyExpr` / `SatisfyExpr` + vectorized
//!    late-materialization skipping payload I/O (preserving SQL 3VL on `NULL`s).
//! 4. `PredicateExpr::{StartsWith, EndsWith}` (`Plan::Dict` value-pushdown + UTF-8 prefix-range
//!    pruning incl. `\u{10FFFF}` boundary) and `PredicateExpr::CustomPredicate` late-materialization.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use scandal::compile::{
    AggKind, Blueprint, CompareMode, CompareOp, DictPushdownCompiler, DictPushdownEligibility,
    FalsifyExpr, IneligibleReason, PredicateExpr, SatisfyExpr, ZoneStats,
};
use scandal::io::{
    ByteRead, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, Priority, ReadResult, ReadTarget,
};
use scandal::plan::{
    AggSpec, CastLeaf, ColMask, ConstantLeaf, ConstantZoneSource, DeleteSource, EvalCx, FieldId,
    FieldMapping, FieldTable, IoCx, LeafNode, Plan, ReadBuffers, RemapFieldTable, RowSet, ShareId,
    StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource,
};
use scandal::scan::{OrderMode, Progress, Scan};

fn make_exec_ctx() -> ExecutionCtx {
    ExecutionCtx::new(vortex_session::VortexSession::empty())
}

fn plan_leaf(leaf: Arc<dyn LeafNode>) -> Arc<Plan> {
    Arc::new(Plan::Leaf(leaf))
}

fn plan_struct(fields: Arc<dyn FieldTable>, row_count: u64) -> Arc<Plan> {
    Arc::new(Plan::Struct { row_count, fields })
}

fn plan_zoned(data: Arc<Plan>, zones: Arc<dyn ZoneSource>) -> Arc<Plan> {
    Arc::new(Plan::Zoned { data, zones })
}

fn plan_deleted(data: Arc<Plan>, deletes: Arc<dyn DeleteSource>) -> Arc<Plan> {
    Arc::new(Plan::Deleted { data, deletes })
}

fn plan_dict(codes: Arc<Plan>, values: Arc<Plan>, share_id: u64) -> Arc<Plan> {
    Arc::new(Plan::Dict {
        codes,
        values,
        all_values_referenced: false,
        share_id: ShareId(share_id),
    })
}

fn plan_concat(children: Vec<Arc<Plan>>, dtype: DType) -> Arc<Plan> {
    let row_count = children.iter().map(|c| c.row_count()).sum();
    Arc::new(Plan::Concat {
        row_count,
        dtype,
        children,
    })
}

fn register_obj(scheduler: &IoScheduler, name: &'static str) -> ObjectId {
    scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(name),
        4_096,
        None,
        None,
    ))
}

// ============================================================================
// Test Helpers: In-memory `IoScheduler` driver, I/O-backed Leaf, Zone & Delete
// ============================================================================

#[derive(Debug)]
struct CountingLeaf {
    inner: Arc<dyn LeafNode>,
    reads_count: Arc<AtomicUsize>,
    decode_count: Arc<AtomicUsize>,
}

impl CountingLeaf {
    fn new(inner: Arc<dyn LeafNode>) -> (Arc<Self>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let r = Arc::new(AtomicUsize::new(0));
        let d = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(Self {
                inner,
                reads_count: Arc::clone(&r),
                decode_count: Arc::clone(&d),
            }),
            r,
            d,
        )
    }
}

impl LeafNode for CountingLeaf {
    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        self.reads_count.fetch_add(1, Ordering::Relaxed);
        self.inner.reads(rows, out);
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decode_count.fetch_add(1, Ordering::Relaxed);
        self.inner.decode(rows, bufs, cx)
    }
}

#[derive(Debug)]
struct MemArrayLeaf {
    arr: ArrayRef,
    obj: Option<(ObjectId, Range<u64>, Arc<AtomicUsize>)>,
}

impl MemArrayLeaf {
    fn inline(arr: ArrayRef) -> Arc<Self> {
        Arc::new(Self { arr, obj: None })
    }

    fn io_backed(
        arr: ArrayRef,
        obj_id: ObjectId,
        byte_range: Range<u64>,
    ) -> (Arc<Self>, Arc<AtomicUsize>) {
        let counter = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(Self {
                arr,
                obj: Some((obj_id, byte_range, Arc::clone(&counter))),
            }),
            counter,
        )
    }
}

impl LeafNode for MemArrayLeaf {
    fn row_count(&self) -> u64 {
        u64::try_from(self.arr.len()).unwrap_or(0)
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        if let Some((obj_id, ref range, ref counter)) = self.obj {
            counter.fetch_add(1, Ordering::Relaxed);
            out.push(IoRequest {
                request_id: IoRequestId(0),
                target: ReadTarget::new(
                    obj_id,
                    ByteRead::range(
                        range.start,
                        u32::try_from(range.end - range.start).unwrap_or(0),
                    ),
                ),
                intent: IoIntent::Fetch(Priority::Demand),
            });
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        if let Some((obj_id, ref range, _)) = self.obj
            && !rows.is_empty()
        {
            let target = ReadTarget::new(
                obj_id,
                ByteRead::range(
                    range.start,
                    u32::try_from(range.end - range.start).unwrap_or(0),
                ),
            );
            vortex_ensure!(
                bufs.get(&target).is_some(),
                "missing ReadBuffers entry for {target:?}"
            );
        }
        let mut out_indices = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
        for r in rows.to_runs_vec() {
            for idx in r {
                out_indices.push(idx);
            }
        }
        if out_indices.is_empty() {
            return self.arr.slice(0..0);
        }
        let idx_arr =
            PrimitiveArray::new(Buffer::from(out_indices), Validity::NonNullable).into_array();
        self.arr.take(idx_arr)
    }
}

#[derive(Debug)]
struct VecFieldTable {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl VecFieldTable {
    fn new(names: &[&str], cols: Vec<Arc<Plan>>, types: Vec<DType>) -> Arc<Self> {
        let field_names: FieldNames = names.iter().copied().collect();
        let dtype = DType::Struct(
            StructFields::new(field_names, types),
            Nullability::NonNullable,
        );
        Arc::new(Self { dtype, cols })
    }
}

impl FieldTable for VecFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
            if idx < self.cols.len() {
                out.push((idx, Arc::clone(&self.cols[idx])));
            }
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct MultiZoneStatsSource {
    bounds: ZoneBounds,
    per_zone: Vec<Vec<(FieldId, ZoneStats)>>,
}

impl ZoneSource for MultiZoneStatsSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn zone_stats(&self, zone_idx: usize, col: FieldId) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        self.per_zone
            .get(zone_idx)?
            .iter()
            .find(|(fid, _)| *fid == col)
            .map(|(_, st)| std::borrow::Cow::Borrowed(st))
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let n = self.bounds.len();
        Box::pin(async move {
            Ok(ZoneMask {
                live: vec![true; n],
            })
        })
    }

    fn eval_aggregate(
        &self,
        _agg: &AggSpec,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let n = live_zones.live.len();
        Box::pin(async move { Ok(vec![Summary::Fallback; n]) })
    }
}

#[derive(Debug)]
struct StaticDeleteMask(RowSet);

impl DeleteSource for StaticDeleteMask {
    fn initial_mask(&self) -> Option<&RowSet> {
        Some(&self.0)
    }

    fn fetch_deleted(
        &self,
        _surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let rs = self.0.clone();
        Box::pin(async move { Ok(rs) })
    }
}

fn drive_scan_with_mem_io(scan: &Scan, nworkers: usize) -> VortexResult<(Vec<ArrayRef>, u64)> {
    let mut workers: Vec<_> = (0..nworkers).map(|_| scan.worker()).collect();
    let mut batches = Vec::new();
    let mut reads_buf: Vec<PhysicalRead> = Vec::new();
    let mut now_ns = 1_000_u64;
    for _ in 0..512 {
        let mut all_done = true;
        for w in &mut workers {
            now_ns += 100;
            match w.step(now_ns)? {
                Progress::Batch(arr) => {
                    all_done = false;
                    if !arr.is_empty() {
                        batches.push(arr);
                    }
                }
                Progress::Yield | Progress::Blocked(_) => {
                    all_done = false;
                }
                Progress::Done => {}
            }
        }
        reads_buf.clear();
        scan.scheduler().take_reads(32, &mut reads_buf);
        for pr in &reads_buf {
            let byte_len = match pr.read {
                ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            scan.scheduler().complete(
                pr.id,
                Ok(ReadResult {
                    bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(vec![
                        0_u8;
                        byte_len
                    ]))),
                    object_len: None,
                }),
            );
        }
        if all_done {
            break;
        }
    }
    let total_pruned: u64 = workers.iter().map(|w| w.stats().zones_pruned_static).sum();
    Ok((batches, total_pruned))
}

// ============================================================================
// Test 1: Hive Partition `ConstantLeaf` + `ConstantZoneSource`
//         (`FalsifyExpr` 0-I/O prune + `SatisfyExpr` filter elision + 0-I/O `COUNT(*)`)
// ============================================================================

#[test]
fn hive_partition_constant_zone_prunes_dead_partition_and_satisfies_filter_zero_io()
-> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits {
            in_flight_bytes: 16 << 20,
            concurrency: 8,
        },
        None,
    ));
    let obj_a = register_obj(&scheduler, "part-2025-01-01");
    let obj_b = register_obj(&scheduler, "part-2025-01-02");

    let (dt_leaf_a, _, dt_decodes_a) = CountingLeaf::new(Arc::new(ConstantLeaf::new(
        Scalar::utf8("2025-01-01", Nullability::Nullable),
        4,
    )));
    let (dt_leaf_b, _, dt_decodes_b) = CountingLeaf::new(Arc::new(ConstantLeaf::new(
        Scalar::utf8("2025-01-02", Nullability::Nullable),
        4,
    )));

    let (payload_a, payload_reads_a) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array(),
        obj_a,
        0..64,
    );
    let (payload_b, payload_reads_b) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([50_i64, 60, 70, 80]).into_array(),
        obj_b,
        0..64,
    );

    let col_types = vec![
        DType::Utf8(Nullability::Nullable),
        DType::Primitive(PType::I64, Nullability::NonNullable),
    ];
    let ft_a = VecFieldTable::new(
        &["dt", "payload"],
        vec![plan_leaf(dt_leaf_a), plan_leaf(payload_a)],
        col_types.clone(),
    );
    let ft_b = VecFieldTable::new(
        &["dt", "payload"],
        vec![plan_leaf(dt_leaf_b), plan_leaf(payload_b)],
        col_types,
    );
    let struct_dt = ft_a.dtype().clone();

    let part_a = ConstantZoneSource::wrap(
        plan_struct(ft_a, 4),
        [(
            FieldId(0),
            Scalar::utf8("2025-01-01", Nullability::Nullable),
        )],
    );
    let part_b = ConstantZoneSource::wrap(
        plan_struct(ft_b, 4),
        [(
            FieldId(0),
            Scalar::utf8("2025-01-02", Nullability::Nullable),
        )],
    );
    let root = plan_concat(vec![part_a, part_b], struct_dt);

    // Query literal is NonNullable while partition scalar is Nullable — tests nullability-normalized stats!
    let pred = PredicateExpr::Compare {
        op: CompareOp::Eq,
        mode: CompareMode::TotalOrder,
        col: FieldId(0),
        lit: Scalar::from("2025-01-01"),
    };

    // Subtest A: `SELECT payload FROM t WHERE dt = '2025-01-01'`
    let bp_proj = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::from_indices(vec![FieldId(1)]),
        Vec::new(),
    ));
    let scan_proj = Scan::open_with_scheduler(
        Arc::clone(&root),
        bp_proj,
        Arc::clone(&scheduler),
        OrderMode::RowOrdered,
    );
    let (batches, pruned) = drive_scan_with_mem_io(&scan_proj, 2)?;
    assert_eq!(pruned, 1, "Partition B must be pruned statically");
    assert_eq!(
        payload_reads_b.load(Ordering::Relaxed),
        0,
        "Pruned partition B must issue ZERO payload I/O"
    );
    assert_eq!(
        payload_reads_a.load(Ordering::Relaxed),
        1,
        "Live partition A reads payload once"
    );
    assert_eq!(
        dt_decodes_a.load(Ordering::Relaxed) + dt_decodes_b.load(Ordering::Relaxed),
        0,
        "SatisfyExpr must elide `dt = '2025-01-01'` completely (0 ConstantLeaf::decode calls!)"
    );

    let mut ctx = make_exec_ctx();
    let mut got_vals = Vec::new();
    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let col = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        got_vals.extend_from_slice(col.as_slice::<i64>());
    }
    assert_eq!(got_vals, vec![10, 20, 30, 40]);

    // Subtest B: `SELECT COUNT(*) FROM t WHERE dt = '2025-01-01'` -> 0 payload I/O on BOTH partitions!
    payload_reads_a.store(0, Ordering::Relaxed);
    payload_reads_b.store(0, Ordering::Relaxed);
    let bp_cnt = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::from_indices(Vec::new()),
        vec![AggKind::CountStar],
    ));
    let scan_cnt = Scan::open_with_scheduler(root, bp_cnt, scheduler, OrderMode::Unordered);
    let mut w = scan_cnt.worker();
    let mut now_ns = 1_000_u64;
    for _ in 0..64 {
        now_ns += 50;
        if matches!(w.step(now_ns)?, Progress::Done) {
            break;
        }
    }
    assert_eq!(
        payload_reads_a.load(Ordering::Relaxed) + payload_reads_b.load(Ordering::Relaxed),
        0,
        "SatisfyExpr + ConstantZoneSource COUNT(*) must execute in ZERO payload I/O"
    );
    let final_aggs = w.agg_state().clone().finish();
    assert_eq!(final_aggs, vec![Scalar::from(4_u64)]);
    Ok(())
}

// ============================================================================
// Test 2: Schema Evolution (`RemapFieldTable` + `CastLeaf` + `ConstantLeaf` + `RowIdLeaf`)
//         across `Plan::Zoned`, `Plan::Deleted`, `Plan::Dict`, and 4-worker `Plan::Concat`
// ============================================================================

#[test]
fn schema_evolution_remap_cast_defaults_and_exact_row_id_across_zoned_deleted_concat()
-> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits {
            in_flight_bytes: 16 << 20,
            concurrency: 8,
        },
        None,
    ));

    // Evolved Table Schema:
    //   0: _row_id  (U64, NonNullable) — Iceberg v3 lineage
    //   1: user_id  (I64, NonNullable) — widened from I32 in File 1 & File 3
    //   2: score    (F64, Nullable)    — widened from F32 in File 1, and from Dict(I32) in File 2!
    //   3: country  (Utf8, Nullable)   — Iceberg v3 initial-default 'US' in File 1, Dict(Utf8) in File 2
    //   4: nickname (Utf8, Nullable)   — missing in all files -> NULL
    let table_dtype = DType::Struct(
        StructFields::new(
            ["_row_id", "user_id", "score", "country", "nickname"]
                .into_iter()
                .collect(),
            vec![
                DType::Primitive(PType::U64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::F64, Nullability::Nullable),
                DType::Utf8(Nullability::Nullable),
                DType::Utf8(Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // --- File 1 (`base_row_id = 1000`, 9 rows across 3 fixed zones `[0..3, 3..6, 6..9]`) ---
    // Physical file layout is reversed: `[0: score_f32, 1: user_id_i32]`.
    let f1_score_f32 = PrimitiveArray::from_option_iter([
        Some(1.5_f32),
        None,
        Some(3.5_f32),
        Some(99.0_f32), // zone 1 (pruned!)
        Some(99.0_f32),
        Some(99.0_f32),
        Some(7.25_f32),
        Some(8.5_f32),
        Some(9.75_f32),
    ])
    .into_array();
    let f1_user_i32 =
        PrimitiveArray::from_iter([100_i32, 101, 102, 5, 6, 7, 200, 201, 202]).into_array();
    let f1_raw_ft = VecFieldTable::new(
        &["score_f32", "user_id_i32"],
        vec![
            plan_leaf(MemArrayLeaf::inline(f1_score_f32)),
            plan_leaf(MemArrayLeaf::inline(f1_user_i32)),
        ],
        vec![
            DType::Primitive(PType::F32, Nullability::Nullable),
            DType::Primitive(PType::I32, Nullability::NonNullable),
        ],
    );
    let f1_struct = RemapFieldTable::new(
        f1_raw_ft,
        9,
        table_dtype.clone(),
        vec![
            FieldMapping::RowId { base_row_id: 1_000 },
            FieldMapping::Physical(FieldId(1)),
            FieldMapping::Physical(FieldId(0)),
            FieldMapping::Constant(Scalar::utf8("US", Nullability::Nullable)),
            FieldMapping::Constant(Scalar::null(DType::Utf8(Nullability::Nullable))),
        ],
    )?
    .into_plan();

    let f1_zones = Arc::new(MultiZoneStatsSource {
        bounds: ZoneBounds::Fixed {
            zone_len: 3,
            row_count: 9,
        },
        per_zone: vec![
            vec![(
                FieldId(1),
                ZoneStats {
                    min: Some(Scalar::from(100_i64)),
                    max: Some(Scalar::from(102_i64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            )],
            vec![(
                FieldId(1),
                ZoneStats {
                    min: Some(Scalar::from(5_i64)),
                    max: Some(Scalar::from(7_i64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            )],
            vec![(
                FieldId(1),
                ZoneStats {
                    min: Some(Scalar::from(200_i64)),
                    max: Some(Scalar::from(202_i64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            )],
        ],
    });
    // Nesting order 1: `Zoned(Deleted(Struct))` — deletes local rows `{0, 7}` -> surviving File 1 rows `{1, 2, 6, 8}`.
    let f1_plan = plan_zoned(
        plan_deleted(
            f1_struct,
            Arc::new(StaticDeleteMask(RowSet::from_indices(vec![0, 7]))),
        ),
        f1_zones,
    );

    // --- File 2 (`base_row_id = 5000`, 6 rows across 2 zones `[0..3, 3..6]`) ---
    // Physical file layout: `[0: user_id_i64, 1: country_dict, 2: score_dict_i32 (cast -> F64!)]`.
    let f2_user_i64 = PrimitiveArray::from_iter([1_i64, 2, 3, 300, 301, 302]).into_array();
    let f2_country_codes = PrimitiveArray::from_iter([0_u8, 1, 0, 1, 2, 1]).into_array();
    let f2_country_vals = VarBinViewArray::from_iter(
        vec![Some("CA"), Some("UK"), Some("DE")],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let f2_country_dict = plan_dict(
        plan_leaf(MemArrayLeaf::inline(f2_country_codes)),
        plan_leaf(MemArrayLeaf::inline(f2_country_vals)),
        1,
    );
    let f2_score_codes = PrimitiveArray::from_iter([0_u8, 1, 0, 1, 2, 0]).into_array();
    let f2_score_vals_i32 =
        PrimitiveArray::from_option_iter([Some(10_i32), Some(20_i32), None]).into_array();
    let f2_score_dict_i32 = plan_dict(
        plan_leaf(MemArrayLeaf::inline(f2_score_codes)),
        plan_leaf(MemArrayLeaf::inline(f2_score_vals_i32)),
        2,
    );
    let f2_raw_ft = VecFieldTable::new(
        &["user_id", "country", "score_i32"],
        vec![
            plan_leaf(MemArrayLeaf::inline(f2_user_i64)),
            f2_country_dict,
            f2_score_dict_i32,
        ],
        vec![
            DType::Primitive(PType::I64, Nullability::NonNullable),
            DType::Utf8(Nullability::Nullable),
            DType::Primitive(PType::I32, Nullability::Nullable),
        ],
    );
    let f2_struct = RemapFieldTable::new(
        f2_raw_ft,
        6,
        table_dtype.clone(),
        vec![
            FieldMapping::RowId { base_row_id: 5_000 },
            FieldMapping::Physical(FieldId(0)),
            FieldMapping::Physical(FieldId(2)),
            FieldMapping::Physical(FieldId(1)),
            FieldMapping::Constant(Scalar::null(DType::Utf8(Nullability::Nullable))),
        ],
    )?
    .into_plan();
    let f2_zones = Arc::new(MultiZoneStatsSource {
        bounds: ZoneBounds::Ragged(Arc::from([0..3, 3..6])),
        per_zone: vec![
            vec![(
                FieldId(1),
                ZoneStats {
                    min: Some(Scalar::from(1_i64)),
                    max: Some(Scalar::from(3_i64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            )],
            vec![(
                FieldId(1),
                ZoneStats {
                    min: Some(Scalar::from(300_i64)),
                    max: Some(Scalar::from(302_i64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            )],
        ],
    });
    // Nesting order 2: `Deleted(Zoned(Struct))` — deletes local rows `{1, 4}` -> surviving File 2 rows `{3, 5}`.
    let f2_plan = plan_deleted(
        plan_zoned(f2_struct, f2_zones),
        Arc::new(StaticDeleteMask(RowSet::from_indices(vec![1, 4]))),
    );

    // --- File 3 (`base_row_id = 9000`, 2 rows) ---
    let f3_plan = RemapFieldTable::new(
        VecFieldTable::new(
            &["uid_i32"],
            vec![plan_leaf(MemArrayLeaf::inline(
                PrimitiveArray::from_iter([400_i32, 401]).into_array(),
            ))],
            vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
        ),
        2,
        table_dtype.clone(),
        vec![
            FieldMapping::RowId { base_row_id: 9_000 },
            FieldMapping::Physical(FieldId(0)),
            FieldMapping::Constant(Scalar::primitive(42.0_f64, Nullability::Nullable)),
            FieldMapping::Constant(Scalar::utf8("JP", Nullability::Nullable)),
            FieldMapping::Constant(Scalar::null(DType::Utf8(Nullability::Nullable))),
        ],
    )?
    .into_plan();

    let root = plan_concat(vec![f1_plan, f2_plan, f3_plan], table_dtype);

    // Filter: `user_id >= 100 AND nickname IS NULL`
    let pred = PredicateExpr::And(vec![
        PredicateExpr::Compare {
            op: CompareOp::Gte,
            mode: CompareMode::TotalOrder,
            col: FieldId(1),
            lit: Scalar::from(100_i64),
        },
        PredicateExpr::IsNull(FieldId(4)),
    ]);
    let bp = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::from_indices(vec![
            FieldId(0),
            FieldId(1),
            FieldId(2),
            FieldId(3),
            FieldId(4),
        ]),
        Vec::new(),
    ));

    let scan = Scan::open_with_scheduler(root, bp, scheduler, OrderMode::RowOrdered);
    let (batches, pruned) = drive_scan_with_mem_io(&scan, 4)?;
    assert_eq!(
        pruned, 2,
        "Zone 1 of File 1 and Zone 0 of File 2 must be pruned"
    );

    let mut ctx = make_exec_ctx();
    let mut row_ids = Vec::new();
    let mut user_ids = Vec::new();
    let mut scores: Vec<Option<f64>> = Vec::new();
    let mut countries: Vec<Option<String>> = Vec::new();
    let mut nicknames_null_count = 0usize;

    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let rids = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        row_ids.extend_from_slice(rids.as_slice::<u64>());

        let uids = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        user_ids.extend_from_slice(uids.as_slice::<i64>());

        let sc_col = st.unmasked_field(2).clone();
        let sc_valid = sc_col.validity()?.execute_mask(sc_col.len(), &mut ctx)?;
        let sc_prim = sc_col.execute::<PrimitiveArray>(&mut ctx)?;
        for (i, &v) in sc_prim.as_slice::<f64>().iter().enumerate() {
            scores.push(sc_valid.value(i).then_some(v));
        }

        let c_col = st.unmasked_field(3).clone();
        for i in 0..c_col.len() {
            let sc = c_col.execute_scalar(i, &mut ctx)?;
            countries.push(
                sc.as_utf8_opt()
                    .and_then(|u| u.value())
                    .map(|s| s.as_str().to_owned()),
            );
        }

        let n_col = st.unmasked_field(4).clone();
        let n_valid = n_col.validity()?.execute_mask(n_col.len(), &mut ctx)?;
        nicknames_null_count += n_col.len() - n_valid.true_count();
    }

    assert_eq!(
        row_ids,
        vec![1001, 1002, 1006, 1008, 5003, 5005, 9000, 9001]
    );
    assert_eq!(user_ids, vec![101, 102, 200, 202, 300, 302, 400, 401]);
    assert_eq!(
        scores,
        vec![
            None,
            Some(3.5),
            Some(7.25),
            Some(9.75),
            Some(20.0),
            Some(10.0),
            Some(42.0),
            Some(42.0),
        ]
    );
    assert_eq!(
        countries,
        vec![
            Some("US".to_owned()),
            Some("US".to_owned()),
            Some("US".to_owned()),
            Some("US".to_owned()),
            Some("UK".to_owned()),
            Some("UK".to_owned()),
            Some("JP".to_owned()),
            Some("JP".to_owned()),
        ]
    );
    assert_eq!(nicknames_null_count, 8);

    // Verify `CastLeaf::wrap_plan` pushes casts into `Dict.values` so `Plan::Dict` stays intact!
    let raw_dict = plan_dict(
        plan_leaf(MemArrayLeaf::inline(
            PrimitiveArray::from_iter([0_u8, 1]).into_array(),
        )),
        plan_leaf(MemArrayLeaf::inline(
            PrimitiveArray::from_iter([10_i32, 20]).into_array(),
        )),
        99,
    );
    let wrapped_dict = CastLeaf::wrap_plan(
        &raw_dict,
        DType::Primitive(PType::I64, Nullability::NonNullable),
    )?;
    assert!(
        matches!(wrapped_dict.as_ref(), Plan::Dict { .. }),
        "CastLeaf::wrap_plan must preserve Plan::Dict by casting its dictionary values"
    );

    // Verify `CastLeaf::wrap_plan` passes through unchanged `Plan::Struct` zero-cost!
    let nested_dt = DType::Struct(
        StructFields::new(
            ["x"].into_iter().collect(),
            vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let nested_struct = plan_struct(
        VecFieldTable::new(
            &["x"],
            vec![plan_leaf(MemArrayLeaf::inline(
                PrimitiveArray::from_iter([1_i32, 2]).into_array(),
            ))],
            vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
        ),
        2,
    );
    let passed_struct = CastLeaf::wrap_plan(&nested_struct, nested_dt)?;
    assert!(Arc::ptr_eq(&nested_struct, &passed_struct));
    Ok(())
}

// ============================================================================
// Test 3: `PredicateExpr::ColCmp` Cross-Column Zone Pruning (`FalsifyExpr` + `SatisfyExpr`)
//         & Late-Materialization Skipping Payload I/O + SQL 3VL `NULL` Handling
// ============================================================================

#[test]
fn col_cmp_cross_column_zone_pruning_and_late_materialization_skips_payload_io() -> VortexResult<()>
{
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits {
            in_flight_bytes: 16 << 20,
            concurrency: 8,
        },
        None,
    ));
    let obj_m0 = register_obj(&scheduler, "m0");
    let obj_m1 = register_obj(&scheduler, "m1");
    let obj_m2 = register_obj(&scheduler, "m2");
    let obj_m3 = register_obj(&scheduler, "m3");

    // Query: `SELECT payload FROM lineitem WHERE l_receiptdate > l_commitdate`
    let pred = PredicateExpr::ColCmp {
        lhs: FieldId(0),
        op: CompareOp::Gt,
        rhs: FieldId(1),
        mode: CompareMode::TotalOrder,
    };
    assert_eq!(
        DictPushdownCompiler::check(&pred),
        DictPushdownEligibility::Ineligible(IneligibleReason::MultiColumn)
    );

    let col_types = vec![
        DType::Primitive(PType::I32, Nullability::Nullable),
        DType::Primitive(PType::I32, Nullability::NonNullable),
        DType::Primitive(PType::I64, Nullability::NonNullable),
    ];

    // Morsel 0: receipt in [10, 20], commit in [20, 30] -> `FalsifyExpr::ColCmp` prunes in ZERO I/O!
    let (m0_rec, m0_rec_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_option_iter([Some(10_i32), Some(20), Some(15), Some(18)]).into_array(),
        obj_m0,
        0..64,
    );
    let (m0_com, m0_com_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([20_i32, 30, 25, 22]).into_array(),
        obj_m0,
        64..128,
    );
    let (m0_pay, m0_pay_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([1000_i64, 1001, 1002, 1003]).into_array(),
        obj_m0,
        128..192,
    );
    let m0_ft = VecFieldTable::new(
        &["receipt", "commit", "payload"],
        vec![plan_leaf(m0_rec), plan_leaf(m0_com), plan_leaf(m0_pay)],
        col_types.clone(),
    );
    let schema_dt = m0_ft.dtype().clone();
    let m0 = plan_zoned(
        plan_struct(m0_ft, 4),
        Arc::new(MultiZoneStatsSource {
            bounds: ZoneBounds::Fixed {
                zone_len: 4,
                row_count: 4,
            },
            per_zone: vec![vec![
                (
                    FieldId(0),
                    ZoneStats {
                        min: Some(Scalar::primitive(10_i32, Nullability::Nullable)),
                        max: Some(Scalar::primitive(20_i32, Nullability::Nullable)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    },
                ),
                (
                    FieldId(1),
                    ZoneStats {
                        min: Some(Scalar::from(20_i32)),
                        max: Some(Scalar::from(30_i32)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    },
                ),
            ]],
        }),
    );

    // Morsel 1: overlapping zone stats ([10, 35] vs [20, 35]), but actual rows all have `receipt <= commit` or `NULL`!
    // Must read filter cols (0, 1) and issue ZERO payload reads!
    let (m1_rec, m1_rec_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_option_iter([Some(10_i32), None, Some(35), Some(20)]).into_array(),
        obj_m1,
        0..64,
    );
    let (m1_com, _) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([20_i32, 20, 35, 25]).into_array(),
        obj_m1,
        64..128,
    );
    let (m1_pay, m1_pay_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([2000_i64, 2001, 2002, 2003]).into_array(),
        obj_m1,
        128..192,
    );
    let m1 = plan_zoned(
        plan_struct(
            VecFieldTable::new(
                &["receipt", "commit", "payload"],
                vec![plan_leaf(m1_rec), plan_leaf(m1_com), plan_leaf(m1_pay)],
                col_types.clone(),
            ),
            4,
        ),
        Arc::new(MultiZoneStatsSource {
            bounds: ZoneBounds::Fixed {
                zone_len: 4,
                row_count: 4,
            },
            per_zone: vec![vec![
                (
                    FieldId(0),
                    ZoneStats {
                        min: Some(Scalar::primitive(10_i32, Nullability::Nullable)),
                        max: Some(Scalar::primitive(35_i32, Nullability::Nullable)),
                        null_count: Some(1),
                        nan_count: Some(0),
                        is_exact: true,
                    },
                ),
                (
                    FieldId(1),
                    ZoneStats {
                        min: Some(Scalar::from(20_i32)),
                        max: Some(Scalar::from(35_i32)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    },
                ),
            ]],
        }),
    );

    // Morsel 2: mixed rows `[Some(25) > 20 (T), None > 10 (NULL->F), Some(15) > 30 (F), Some(50) > 40 (T)]` -> rows {0, 3}!
    let (m2_rec, _) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_option_iter([Some(25_i32), None, Some(15), Some(50)]).into_array(),
        obj_m2,
        0..64,
    );
    let (m2_com, _) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([20_i32, 10, 30, 40]).into_array(),
        obj_m2,
        64..128,
    );
    let (m2_pay, m2_pay_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([3000_i64, 3001, 3002, 3003]).into_array(),
        obj_m2,
        128..192,
    );
    let m2 = plan_struct(
        VecFieldTable::new(
            &["receipt", "commit", "payload"],
            vec![plan_leaf(m2_rec), plan_leaf(m2_com), plan_leaf(m2_pay)],
            col_types.clone(),
        ),
        4,
    );

    // Morsel 3: receipt in [100, 120], commit in [50, 80] (`null_count == 0`, `is_exact == true`)
    // -> `SatisfyExpr::ColCmp` proves `receipt > commit` for ALL rows -> ZERO filter-column reads!
    let (m3_rec, m3_rec_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_option_iter([Some(100_i32), Some(120)]).into_array(),
        obj_m3,
        0..64,
    );
    let (m3_com, m3_com_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([50_i32, 80]).into_array(),
        obj_m3,
        64..128,
    );
    let (m3_pay, m3_pay_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([4000_i64, 4001]).into_array(),
        obj_m3,
        128..192,
    );
    let m3 = plan_zoned(
        plan_struct(
            VecFieldTable::new(
                &["receipt", "commit", "payload"],
                vec![plan_leaf(m3_rec), plan_leaf(m3_com), plan_leaf(m3_pay)],
                col_types,
            ),
            2,
        ),
        Arc::new(MultiZoneStatsSource {
            bounds: ZoneBounds::Fixed {
                zone_len: 2,
                row_count: 2,
            },
            per_zone: vec![vec![
                (
                    FieldId(0),
                    ZoneStats {
                        min: Some(Scalar::primitive(100_i32, Nullability::Nullable)),
                        max: Some(Scalar::primitive(120_i32, Nullability::Nullable)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    },
                ),
                (
                    FieldId(1),
                    ZoneStats {
                        min: Some(Scalar::from(50_i32)),
                        max: Some(Scalar::from(80_i32)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    },
                ),
            ]],
        }),
    );

    let root = plan_concat(vec![m0, m1, m2, m3], schema_dt);
    let bp = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::from_indices(vec![FieldId(2)]),
        Vec::new(),
    ));
    let scan = Scan::open_with_scheduler(root, bp, scheduler, OrderMode::RowOrdered);
    let (batches, pruned) = drive_scan_with_mem_io(&scan, 2)?;

    assert_eq!(pruned, 1, "Morsel 0 must be pruned by FalsifyExpr::ColCmp");
    assert_eq!(
        m0_rec_reads.load(Ordering::Relaxed)
            + m0_com_reads.load(Ordering::Relaxed)
            + m0_pay_reads.load(Ordering::Relaxed),
        0,
        "Morsel 0 must issue ZERO I/O"
    );
    assert!(
        m1_rec_reads.load(Ordering::Relaxed) >= 1,
        "Morsel 1 reads filter cols"
    );
    assert_eq!(
        m1_pay_reads.load(Ordering::Relaxed),
        0,
        "Morsel 1 late-materialization must skip payload I/O when ColCmp selects 0 rows"
    );
    assert_eq!(m2_pay_reads.load(Ordering::Relaxed), 1);
    assert_eq!(
        m3_rec_reads.load(Ordering::Relaxed) + m3_com_reads.load(Ordering::Relaxed),
        0,
        "Morsel 3 SatisfyExpr::ColCmp must skip filter-column I/O completely"
    );
    assert_eq!(m3_pay_reads.load(Ordering::Relaxed), 1);

    let mut ctx = make_exec_ctx();
    let mut payloads = Vec::new();
    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let col = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        payloads.extend_from_slice(col.as_slice::<i64>());
    }
    assert_eq!(payloads, vec![3000, 3003, 4000, 4001]);
    Ok(())
}

// ============================================================================
// Test 4: `StartsWith` / `EndsWith` (`Dict` Pushdown + UTF-8 Prefix Bounds incl. `\u{10FFFF}`)
//         & `CustomPredicate` Late-Materialization
// ============================================================================

#[test]
fn starts_with_ends_with_dict_pushdown_utf8_bounds_and_custom_predicate_late_mat()
-> VortexResult<()> {
    // 1. UTF-8 prefix-range `FalsifyExpr` & `SatisfyExpr` edge cases (including `\u{10FFFF}`!)
    let sw_promo = PredicateExpr::StartsWith {
        col: FieldId(0),
        prefix: Arc::from("PROMO"),
    };
    let ew_brass = PredicateExpr::EndsWith {
        col: FieldId(0),
        suffix: Arc::from("BRASS"),
    };
    let composed_dict = PredicateExpr::And(vec![sw_promo.clone(), ew_brass]);
    assert_eq!(
        DictPushdownCompiler::check(&composed_dict),
        DictPushdownEligibility::Eligible(FieldId(0))
    );

    let f_promo = FalsifyExpr::compile(&sw_promo);
    let s_promo = SatisfyExpr::compile(&sw_promo);
    let mk_utf8_zone = |lo: &str, hi: &str, nulls: u64, exact: bool| ZoneStats {
        min: Some(Scalar::from(lo)),
        max: Some(Scalar::from(hi)),
        null_count: Some(nulls),
        nan_count: Some(0),
        is_exact: exact,
    };
    let z_lo = mk_utf8_zone("ALPHA", "OMEGA", 0, true);
    let z_hi = mk_utf8_zone("PRON", "ZULU", 0, true);
    let z_prefix_span = mk_utf8_zone("P", "PZZ", 0, true);
    let z_overlap = mk_utf8_zone("PROMO_A", "ZULU", 0, true);
    let z_sat = mk_utf8_zone("PROMO_A", "PROMO_Z", 0, true);
    let z_sat_null = mk_utf8_zone("PROMO_A", "PROMO_Z", 1, true);
    let z_sat_inexact = mk_utf8_zone("PROMO_A", "PROMO_Z", 0, false);
    assert!(f_promo.eval(&|_| Some(&z_lo)));
    assert!(f_promo.eval(&|_| Some(&z_hi)));
    assert!(!f_promo.eval(&|_| Some(&z_prefix_span)));
    assert!(!f_promo.eval(&|_| Some(&z_overlap)));
    assert!(s_promo.eval(&|_| Some(&z_sat)));
    assert!(!s_promo.eval(&|_| Some(&z_sat_null)));
    assert!(!s_promo.eval(&|_| Some(&z_sat_inexact)));

    // Max Unicode scalar `\u{10FFFF}` prefix boundary (no `next_prefix` UTF-8 overflow hazard!)
    let sw_max_u = PredicateExpr::StartsWith {
        col: FieldId(0),
        prefix: Arc::from("\u{10FFFF}"),
    };
    let f_max_u = FalsifyExpr::compile(&sw_max_u);
    let z_ascii = mk_utf8_zone("A", "Z", 0, true);
    let z_max_u = mk_utf8_zone("\u{10FFFF}", "\u{10FFFF}z", 0, true);
    assert!(f_max_u.eval(&|_| Some(&z_ascii)));
    assert!(!f_max_u.eval(&|_| Some(&z_max_u)));

    // 2. E2E `Plan::Dict` pushdown + `CustomPredicate` (`price * (1 - discount) > 1000`) late-materialization!
    let scheduler = Arc::new(IoScheduler::new(
        IoLimits {
            in_flight_bytes: 16 << 20,
            concurrency: 8,
        },
        None,
    ));
    let obj_miss = register_obj(&scheduler, "dict-miss");
    let obj_hit = register_obj(&scheduler, "dict-hit");

    let col_types = vec![
        DType::Utf8(Nullability::Nullable),
        DType::Primitive(PType::F64, Nullability::NonNullable),
        DType::Primitive(PType::F64, Nullability::NonNullable),
        DType::Primitive(PType::I64, Nullability::NonNullable),
    ];

    // Morsel A (`dict-miss`): dictionary values have NO `PROMO%` entry -> 0 `codes` reads, 0 `price`/`discount`/`payload` reads!
    let (m_a_vals, m_a_vals_reads) = MemArrayLeaf::io_backed(
        VarBinViewArray::from_iter(
            vec![
                Some("STANDARD_COPPER"),
                Some("DELUXE_TIN"),
                Some("ECONOMY_BRASS"),
            ],
            DType::Utf8(Nullability::Nullable),
        )
        .into_array(),
        obj_miss,
        0..64,
    );
    let (m_a_codes, m_a_codes_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_option_iter([Some(0_u8), Some(1), None, Some(2)]).into_array(),
        obj_miss,
        64..128,
    );
    let (m_a_price, m_a_price_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([2000.0_f64, 2000.0, 2000.0, 2000.0]).into_array(),
        obj_miss,
        128..192,
    );
    let (m_a_disc, _) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([0.05_f64, 0.05, 0.05, 0.05]).into_array(),
        obj_miss,
        192..256,
    );
    let (m_a_pay, m_a_pay_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([11_i64, 12, 13, 14]).into_array(),
        obj_miss,
        256..320,
    );
    let m_a_ft = VecFieldTable::new(
        &["p_type", "price", "discount", "payload"],
        vec![
            plan_dict(plan_leaf(m_a_codes), plan_leaf(m_a_vals), 10),
            plan_leaf(m_a_price),
            plan_leaf(m_a_disc),
            plan_leaf(m_a_pay),
        ],
        col_types.clone(),
    );
    let schema_dt = m_a_ft.dtype().clone();

    // Morsel B (`dict-hit`):
    //   row 0: "PROMO_POLISHED_BRASS", net = 1200 * 0.9 = 1080 > 1000 -> MATCH (payload 21)
    //   row 1: NULL code,              net = 5000 * 0.9 = 4500        -> filtered by Dict NULL -> false!
    //   row 2: "PROMO_BRUSHED_BRASS",  net = 1000 * 0.5 = 500 <= 1000 -> filtered by CustomPredicate!
    //   row 3: "STANDARD_STEEL",       net = 9000 * 0.9 = 8100        -> filtered by Dict!
    //   row 4: "PROMO_BURNISHED_BRASS",net = 1500 * 0.8 = 1200 > 1000 -> MATCH (payload 25)
    let (m_b_vals, _) = MemArrayLeaf::io_backed(
        VarBinViewArray::from_iter(
            vec![
                Some("PROMO_POLISHED_BRASS"),
                Some("PROMO_BRUSHED_BRASS"),
                Some("STANDARD_STEEL"),
                Some("PROMO_BURNISHED_BRASS"),
            ],
            DType::Utf8(Nullability::Nullable),
        )
        .into_array(),
        obj_hit,
        0..64,
    );
    let (m_b_codes, m_b_codes_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_option_iter([Some(0_u8), None, Some(1), Some(2), Some(3)])
            .into_array(),
        obj_hit,
        64..128,
    );
    let (m_b_price, _) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([1200.0_f64, 5000.0, 1000.0, 9000.0, 1500.0]).into_array(),
        obj_hit,
        128..192,
    );
    let (m_b_disc, _) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([0.10_f64, 0.10, 0.50, 0.10, 0.20]).into_array(),
        obj_hit,
        192..256,
    );
    let (m_b_pay, m_b_pay_reads) = MemArrayLeaf::io_backed(
        PrimitiveArray::from_iter([21_i64, 22, 23, 24, 25]).into_array(),
        obj_hit,
        256..320,
    );
    let m_b_ft = VecFieldTable::new(
        &["p_type", "price", "discount", "payload"],
        vec![
            plan_dict(plan_leaf(m_b_codes), plan_leaf(m_b_vals), 11),
            plan_leaf(m_b_price),
            plan_leaf(m_b_disc),
            plan_leaf(m_b_pay),
        ],
        col_types,
    );

    let net_gt_1000 =
        PredicateExpr::custom_predicate([FieldId(1), FieldId(2)], |cols, len, ctx| {
            let price = cols[0].clone().execute::<PrimitiveArray>(ctx)?;
            let disc = cols[1].clone().execute::<PrimitiveArray>(ctx)?;
            let p_s = price.as_slice::<f64>();
            let d_s = disc.as_slice::<f64>();
            let mut bits = BitBufferMut::with_capacity(len);
            for i in 0..len {
                bits.append(p_s[i] * (1.0 - d_s[i]) > 1000.0);
            }
            Ok(Mask::from_buffer(bits.freeze()))
        });
    assert_eq!(
        DictPushdownCompiler::check(&net_gt_1000),
        DictPushdownEligibility::Ineligible(IneligibleReason::Fallible)
    );

    let full_pred = PredicateExpr::And(vec![composed_dict, net_gt_1000]);
    let bp = Arc::new(Blueprint::compile(
        Some(&full_pred),
        ColMask::from_indices(vec![FieldId(3)]),
        Vec::new(),
    ));

    let root = plan_concat(
        vec![plan_struct(m_a_ft, 4), plan_struct(m_b_ft, 5)],
        schema_dt,
    );
    let scan = Scan::open_with_scheduler(root, bp, scheduler, OrderMode::RowOrdered);
    let (batches, _) = drive_scan_with_mem_io(&scan, 2)?;

    assert_eq!(m_a_vals_reads.load(Ordering::Relaxed), 1);
    assert_eq!(
        m_a_codes_reads.load(Ordering::Relaxed)
            + m_a_price_reads.load(Ordering::Relaxed)
            + m_a_pay_reads.load(Ordering::Relaxed),
        0,
        "Morsel A all-false Dict values must skip codes, CustomPredicate cols, and payload I/O!"
    );
    assert!(m_b_codes_reads.load(Ordering::Relaxed) >= 1);
    assert!(m_b_pay_reads.load(Ordering::Relaxed) >= 1);

    let mut ctx = make_exec_ctx();
    let mut payloads = Vec::new();
    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let col = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        payloads.extend_from_slice(col.as_slice::<i64>());
    }
    assert_eq!(payloads, vec![21, 25]);

    // Verify CustomPredicate nested inside Boolean NOT (`NOT (v > 10)`) via `Worker::eval_predicate`!
    let not_custom = PredicateExpr::Not(Box::new(PredicateExpr::custom_predicate(
        [FieldId(0)],
        |cols, len, ctx| {
            let p = cols[0].clone().execute::<PrimitiveArray>(ctx)?;
            let mut bits = BitBufferMut::with_capacity(len);
            for &v in p.as_slice::<i32>() {
                bits.append(v > 10);
            }
            Ok(Mask::from_buffer(bits.freeze()))
        },
    )));
    let mask = scandal::scan::Worker::eval_predicate(
        &not_custom,
        &[(
            FieldId(0),
            PrimitiveArray::from_iter([5_i32, 15, 10]).into_array(),
        )],
        3,
        &mut ctx,
    )?;
    assert_eq!(mask.true_count(), 2);
    assert!(mask.value(0) && !mask.value(1) && mask.value(2));
    Ok(())
}
