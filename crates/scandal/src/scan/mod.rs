//! Driver 1 (`Scan`): `Frontier`, `DynamicFilter`, `Worker`, `WorkerStats`, `Progress`.

pub mod agg;
pub mod driver;
pub mod frontier;
pub mod worker;

pub use agg::{ScanAggSlot, ScanAggState};

pub use driver::{OrderMode, Progress, Scan};
pub use frontier::{ConcatRun, Frontier, FrontierWork, Lease, Scout};
pub use worker::{Worker, WorkerStats};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::VortexResult;

    use crate::compile::Blueprint;
    use crate::io::{
        ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, ObjectIdentity, ObjectSpec, Priority,
        ReadResult, ReadTarget,
    };
    use crate::plan::{
        ColMask, EvalCx, FieldId, FieldTable, LeafNode, Plan, ReadBuffers, RowSet, RowSpace,
        ZoneSource,
    };

    use super::{OrderMode, Progress, Scan};

    #[derive(Debug)]
    struct IoLeaf {
        object: ObjectId,
        offset: u64,
        rows: u64,
        dtype: DType,
    }

    impl LeafNode for IoLeaf {
        fn row_count(&self) -> u64 {
            self.rows
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn reads(&self, _rows: &RowSet, out: &mut Vec<IoRequest>) {
            out.push(IoRequest {
                request_id: IoRequestId(0),
                target: ReadTarget {
                    object: self.object,
                    read: ByteRead::Range {
                        offset: self.offset,
                        len: u32::try_from(self.rows * 4).unwrap_or(u32::MAX),
                        alignment: Alignment::new(1),
                    },
                },
                intent: IoIntent::Fetch(Priority::Demand),
            });
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget {
                object: self.object,
                read: ByteRead::Range {
                    offset: self.offset,
                    len: u32::try_from(self.rows * 4).unwrap_or(u32::MAX),
                    alignment: Alignment::new(1),
                },
            };
            let handle = bufs
                .get(&target)
                .ok_or_else(|| vortex_error::vortex_err!("missing ReadTarget"))?;
            let bytes = handle.as_host();
            let mut vals = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
            for r in rows.to_runs_vec() {
                for row_id in r {
                    let off = usize::try_from(row_id).unwrap_or(0) * 4;
                    vals.push(i32::from_le_bytes([
                        bytes[off],
                        bytes[off + 1],
                        bytes[off + 2],
                        bytes[off + 3],
                    ]));
                }
            }
            Ok(PrimitiveArray::from_iter(vals).into_array())
        }
    }

    #[derive(Debug)]
    struct TwoColTable {
        dtype: DType,
        c0: Arc<Plan>,
        c1: Arc<Plan>,
    }

    impl FieldTable for TwoColTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
            let mut out = Vec::new();
            if cols.contains(FieldId(0)) {
                out.push((FieldId(0), Arc::clone(&self.c0)));
            }
            if cols.contains(FieldId(1)) {
                out.push((FieldId(1), Arc::clone(&self.c1)));
            }
            Ok(out)
        }
    }

    #[test]
    fn multi_worker_struct_io_scan_emits_struct_arrays_with_io_wait() {
        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let struct_dtype = DType::struct_(
            [("c_0", i32_dtype.clone()), ("c_1", i32_dtype.clone())],
            Nullability::NonNullable,
        );

        let make_struct = |obj: ObjectId, rows: u64| {
            let c0 = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj,
                offset: 0,
                rows,
                dtype: i32_dtype.clone(),
            })));
            let c1 = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj,
                offset: rows * 4,
                rows,
                dtype: i32_dtype.clone(),
            })));
            Arc::new(Plan::Struct {
                row_count: rows,
                fields: Arc::new(TwoColTable {
                    dtype: struct_dtype.clone(),
                    c0,
                    c1,
                }),
            })
        };

        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            Vec::new(),
            RowSpace::Dense,
        ));
        let dummy_plan = Arc::new(Plan::Concat {
            row_count: 200,
            row_space: RowSpace::Dense,
            dtype: struct_dtype.clone(),
            children: Vec::new(),
        });
        let scan = Scan::open(dummy_plan, Arc::clone(&bp), OrderMode::RowOrdered);
        let obj = scan.scheduler().register(ObjectSpec::new(
            ObjectIdentity::named("mem://test.bin"),
            192,
            None,
            None,
        ));

        let s0 = make_struct(obj, 100);
        let s1 = make_struct(obj, 100);
        let real_plan = Arc::new(Plan::Concat {
            row_count: 200,
            row_space: RowSpace::Dense,
            dtype: struct_dtype,
            children: vec![s0, s1],
        });
        let scan = Scan::open(real_plan, bp, OrderMode::RowOrdered);
        let _obj = scan.scheduler().register(ObjectSpec::new(
            ObjectIdentity::named("mem://test2.bin"),
            192,
            None,
            None,
        ));

        let mut workers = [scan.worker(), scan.worker(), scan.worker(), scan.worker()];
        let mut total_rows = 0usize;
        let mut now_ns = 1_000_u64;
        let mut phys_reads = Vec::new();

        for _ in 0..32 {
            let mut any_active = false;
            for w in &mut workers {
                now_ns += 1_000;
                match w.step(now_ns).expect("worker step") {
                    Progress::Batch(arr) => {
                        assert!(arr.dtype().is_struct());
                        total_rows += arr.len();
                        any_active = true;
                    }
                    Progress::Yield | Progress::Blocked(_) => {
                        any_active = true;
                    }
                    Progress::Done => {}
                }
            }
            phys_reads.clear();
            scan.scheduler().take_reads(16, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                        usize::try_from(len).unwrap_or(0)
                    }
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len: None,
                    }),
                );
                any_active = true;
            }
            if !any_active {
                break;
            }
        }

        assert_eq!(total_rows, 200);
        let total_io_ns: u64 = workers.iter().map(|w| w.stats().io_blocked_ns).sum();
        assert!(total_io_ns > 0);
    }

    #[test]
    fn zoned_pruning_issues_zero_leaf_io_requests() {
        use crate::compile::{CompareMode, CompareOp, PredicateExpr};
        use crate::plan::{AggSpec, IoCx, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource};
        use futures::future::BoxFuture;
        use vortex_array::scalar::Scalar;

        #[derive(Debug)]
        struct AllFalseZoneSource;

        impl ZoneSource for AllFalseZoneSource {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    zone_len: 100,
                    row_count: 100,
                }
            }

            fn eval_stat_expr(
                &self,
                _expr: &StatExpr,
                _io: &mut IoCx<'_>,
            ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
                Box::pin(async move { Ok(ZoneMask { live: vec![false] }) })
            }

            fn eval_aggregate(
                &self,
                _agg: &AggSpec,
                _live_zones: &ZoneMask,
                _io: &mut IoCx<'_>,
            ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
                Box::pin(async move { Ok(Vec::new()) })
            }
        }

        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let leaf = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: ObjectId(0),
            offset: 0,
            rows: 100,
            dtype: i32_dtype,
        })));
        let zoned = Arc::new(Plan::Zoned {
            data: leaf,
            zones: Arc::new(AllFalseZoneSource),
        });
        let filter = PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(999_i32),
        };
        let bp = Arc::new(Blueprint::compile(
            Some(&filter),
            ColMask::all(),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Scan::open(zoned, bp, OrderMode::Unordered);
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        let mut now_ns = 1_000_u64;
        loop {
            now_ns += 1_000;
            match w.step(now_ns).expect("step") {
                Progress::Done => break,
                Progress::Batch(_) => panic!("pruned zone must not emit batches"),
                Progress::Yield | Progress::Blocked(_) => {}
            }
        }
        scan.scheduler().take_reads(16, &mut phys_reads);
        assert!(phys_reads.is_empty(), "pruned zone must issue 0 IoRequests");
        assert_eq!(w.stats().rows_emitted, 0);
    }

    #[test]
    fn ewma_table_orders_conjuncts_and_caches_columns() {
        let ewma = crate::morsel::ConjunctEwmaTable::new();
        ewma.record(0, 1, 10_000, 900_000);
        ewma.record(1, 1, 1_000, 100_000);
        assert_eq!(ewma.ordered_conjuncts(2, 1), vec![1, 0]);
    }

    #[test]
    fn concat_cursor_bisect_steal_scales_across_workers() {
        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mem://concat32.bin"),
            192,
            None,
            None,
        ));
        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let children: Vec<Arc<Plan>> = (0..32)
            .map(|idx| {
                Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                    object: obj,
                    offset: idx * 40,
                    rows: 10,
                    dtype: i32_dtype.clone(),
                })))
            })
            .collect();
        let plan = Arc::new(Plan::Concat {
            row_count: 320,
            row_space: RowSpace::Dense,
            dtype: i32_dtype,
            children,
        });
        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Scan::open_with_scheduler(plan, bp, scheduler, OrderMode::RowOrdered);

        let mut workers = [scan.worker(), scan.worker(), scan.worker(), scan.worker()];
        let mut total_rows = 0usize;
        let mut now_ns = 1_000_u64;
        let mut phys_reads = Vec::new();

        for _ in 0..64 {
            let mut any_active = false;
            for w in &mut workers {
                now_ns += 1_000;
                match w.step(now_ns).expect("step") {
                    Progress::Batch(arr) => {
                        total_rows += arr.len();
                        any_active = true;
                    }
                    Progress::Yield | Progress::Blocked(_) => {
                        any_active = true;
                    }
                    Progress::Done => {}
                }
            }
            phys_reads.clear();
            scan.scheduler().take_reads(32, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                        usize::try_from(len).unwrap_or(0)
                    }
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len: None,
                    }),
                );
                any_active = true;
            }
            if !any_active {
                break;
            }
        }
        assert_eq!(total_rows, 320);
        let total_steals: u64 = workers.iter().map(|w| w.stats().steals).sum();
        assert!(
            total_steals > 0,
            "expected bisect-on-steal across 4 workers"
        );
    }

    #[test]
    fn late_materialization_skips_projection_io_on_filtered_morsels() {
        use crate::compile::{CompareMode, CompareOp, PredicateExpr};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use vortex_array::scalar::Scalar;

        #[derive(Debug)]
        struct CountingMemLeaf {
            rows: u64,
            dtype: DType,
            val: i32,
            reads_called: Arc<AtomicUsize>,
        }

        impl LeafNode for CountingMemLeaf {
            fn row_count(&self) -> u64 {
                self.rows
            }

            fn dtype(&self) -> &DType {
                &self.dtype
            }

            fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {
                self.reads_called.fetch_add(1, Ordering::Relaxed);
            }

            fn decode(
                &self,
                rows: &RowSet,
                _bufs: &ReadBuffers,
                _cx: &mut EvalCx<'_>,
            ) -> VortexResult<ArrayRef> {
                let n = usize::try_from(rows.len()).unwrap_or(0);
                Ok(PrimitiveArray::from_iter(std::iter::repeat_n(self.val, n)).into_array())
            }
        }

        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let struct_dtype = DType::struct_(
            [("f", i32_dtype.clone()), ("p", i32_dtype.clone())],
            Nullability::NonNullable,
        );
        let proj_reads = Arc::new(AtomicUsize::new(0));
        let f_leaf = Arc::new(Plan::Leaf(Arc::new(CountingMemLeaf {
            rows: 100,
            dtype: i32_dtype.clone(),
            val: 1,
            reads_called: Arc::new(AtomicUsize::new(0)),
        })));
        let p_leaf = Arc::new(Plan::Leaf(Arc::new(CountingMemLeaf {
            rows: 100,
            dtype: i32_dtype,
            val: 42,
            reads_called: Arc::clone(&proj_reads),
        })));
        let plan = Arc::new(Plan::Struct {
            row_count: 100,
            fields: Arc::new(TwoColTable {
                dtype: struct_dtype,
                c0: f_leaf,
                c1: p_leaf,
            }),
        });
        let filter = PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(999_i32),
        };
        let bp = Arc::new(Blueprint::compile(
            Some(&filter),
            ColMask::from_indices(vec![FieldId(1)]),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Scan::open(plan, bp, OrderMode::RowOrdered);
        let mut w = scan.worker();
        let mut now_ns = 1_000_u64;
        loop {
            now_ns += 1_000;
            match w.step(now_ns).expect("step") {
                Progress::Done => break,
                Progress::Batch(_) => panic!("0%-match morsel must not emit batches"),
                Progress::Yield | Progress::Blocked(_) => {}
            }
        }
        assert_eq!(proj_reads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn io_backed_multi_conjunct_late_materialization() {
        use crate::compile::{CompareMode, CompareOp, PredicateExpr};
        use vortex_array::scalar::Scalar;

        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mem://multi_conjunct.bin"),
            192,
            None,
            None,
        ));
        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let struct_dtype = DType::struct_(
            [
                ("f0", i32_dtype.clone()),
                ("f1", i32_dtype.clone()),
                ("p", i32_dtype.clone()),
            ],
            Nullability::NonNullable,
        );
        // 10 rows: f0 at offset 0, f1 at offset 40, p at offset 80
        let f0 = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: obj,
            offset: 0,
            rows: 10,
            dtype: i32_dtype.clone(),
        })));
        let f1 = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: obj,
            offset: 40,
            rows: 10,
            dtype: i32_dtype.clone(),
        })));
        let p = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: obj,
            offset: 80,
            rows: 10,
            dtype: i32_dtype,
        })));

        #[derive(Debug)]
        struct ThreeColTable {
            dtype: DType,
            c0: Arc<Plan>,
            c1: Arc<Plan>,
            c2: Arc<Plan>,
        }
        impl FieldTable for ThreeColTable {
            fn dtype(&self) -> &DType {
                &self.dtype
            }
            fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
                let mut out = Vec::new();
                if cols.contains(FieldId(0)) {
                    out.push((FieldId(0), Arc::clone(&self.c0)));
                }
                if cols.contains(FieldId(1)) {
                    out.push((FieldId(1), Arc::clone(&self.c1)));
                }
                if cols.contains(FieldId(2)) {
                    out.push((FieldId(2), Arc::clone(&self.c2)));
                }
                Ok(out)
            }
        }

        let plan = Arc::new(Plan::Struct {
            row_count: 10,
            fields: Arc::new(ThreeColTable {
                dtype: struct_dtype,
                c0: f0,
                c1: f1,
                c2: p,
            }),
        });
        // f0 >= 5 AND f1 == 7 -> only row 7 survives!
        let filter = PredicateExpr::And(vec![
            PredicateExpr::Compare {
                op: CompareOp::Gte,
                mode: CompareMode::TotalOrder,
                col: FieldId(0),
                lit: Scalar::from(5_i32),
            },
            PredicateExpr::Compare {
                op: CompareOp::Eq,
                mode: CompareMode::TotalOrder,
                col: FieldId(1),
                lit: Scalar::from(7_i32),
            },
        ]);
        let bp = Arc::new(Blueprint::compile(
            Some(&filter),
            ColMask::from_indices(vec![FieldId(2)]),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Scan::open_with_scheduler(plan, bp, scheduler, OrderMode::RowOrdered);
        let mut w = scan.worker();
        let mut now_ns = 1_000_u64;
        let mut phys_reads = Vec::new();
        let mut emitted = Vec::new();

        for _ in 0..32 {
            now_ns += 1_000;
            match w.step(now_ns).expect("step") {
                Progress::Batch(arr) => emitted.push(arr),
                Progress::Done => break,
                Progress::Yield | Progress::Blocked(_) => {}
            }
            phys_reads.clear();
            scan.scheduler().take_reads(16, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                        usize::try_from(len).unwrap_or(0)
                    }
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len: None,
                    }),
                );
            }
        }
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].len(), 1);
        assert_eq!(
            emitted[0]
                .dtype()
                .as_struct_fields_opt()
                .expect("struct")
                .nfields(),
            1
        );
    }

    #[test]
    fn row_ordered_limit_100_four_workers_20_chunks() {
        let dtype = DType::Struct(
            vortex_array::dtype::StructFields::new(
                vortex_array::dtype::FieldNames::from([vortex_array::dtype::FieldName::from("c0")]),
                vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj_id = scheduler.register(crate::io::ObjectSpec {
            len: Some(80_000),
            concurrency: 8,
            coalesce: Some(crate::io::CoalesceConfig::in_memory()),
            identity: crate::io::ObjectIdentity::named("concat-test"),
        });
        let children: Vec<Arc<Plan>> = (0..20)
            .map(|i| {
                Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                    object: obj_id,
                    offset: u64::try_from(i).unwrap_or(0) * 4_000,
                    rows: 1_000,
                    dtype: dtype.clone(),
                })))
            })
            .collect();
        let plan = Arc::new(Plan::Concat {
            row_count: 20_000,
            dtype,
            children,
            row_space: RowSpace::Dense,
        });
        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Scan::open_with_scheduler(plan, bp, scheduler, OrderMode::RowOrdered)
            .with_row_limit(100);
        let mut workers: Vec<crate::scan::Worker> = (0..4).map(|_| scan.worker()).collect();
        let mut now_ns = 1_000_u64;
        let mut phys_reads = Vec::new();
        let mut total_rows = 0usize;

        for _ in 0..5_000 {
            if workers.is_empty() {
                break;
            }
            now_ns += 1_000;
            let mut active = Vec::with_capacity(workers.len());
            for mut w in workers.drain(..) {
                match w.step(now_ns).expect("step") {
                    Progress::Batch(arr) => {
                        total_rows += arr.len();
                        active.push(w);
                    }
                    Progress::Done => {}
                    Progress::Yield | Progress::Blocked(_) => active.push(w),
                }
            }
            workers = active;
            phys_reads.clear();
            scan.scheduler().take_reads(32, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                        usize::try_from(len).unwrap_or(0)
                    }
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len: None,
                    }),
                );
            }
        }
        assert!(
            workers.is_empty(),
            "4-worker RowOrdered LIMIT 100 must finish without deadlock"
        );
        assert_eq!(total_rows, 100);
    }

    #[test]
    fn zero_io_pushdown_aggregates_and_sparse_guard() {
        use crate::compile::{AggFloatOrder, AggKind};
        use crate::plan::{AggSpec, IoCx, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource};
        use crate::scan::ScanAggState;
        use futures::FutureExt;
        use std::future::ready;
        use vortex_array::scalar::Scalar;

        #[derive(Debug)]
        struct AggZones {
            fallback_zone1: bool,
        }

        impl ZoneSource for AggZones {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    zone_len: 500,
                    row_count: 1_000,
                }
            }
            fn eval_stat_expr(
                &self,
                _expr: &StatExpr,
                _io: &mut IoCx<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<ZoneMask>> {
                ready(Ok(ZoneMask {
                    live: vec![true, true],
                }))
                .boxed()
            }
            fn eval_aggregate(
                &self,
                agg: &AggSpec,
                _zones: &ZoneMask,
                _io: &mut IoCx<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Vec<Summary>>> {
                let s0 = match agg.op {
                    crate::plan::AggOp::Count => Summary::ExactCount(500),
                    crate::plan::AggOp::Min => Summary::Scalar(Scalar::from(10.0_f64)),
                    crate::plan::AggOp::Max => Summary::Scalar(Scalar::from(90.0_f64)),
                    _ => Summary::Fallback,
                };
                let s1 = if self.fallback_zone1 {
                    Summary::Fallback
                } else {
                    match agg.op {
                        crate::plan::AggOp::Count => Summary::ExactCount(500),
                        crate::plan::AggOp::Min => Summary::Scalar(Scalar::from(5.0_f64)),
                        crate::plan::AggOp::Max => Summary::Scalar(Scalar::from(120.0_f64)),
                        _ => Summary::Fallback,
                    }
                };
                ready(Ok(vec![s0, s1])).boxed()
            }
        }

        let dtype = DType::Struct(
            vortex_array::dtype::StructFields::new(
                vortex_array::dtype::FieldNames::from([vortex_array::dtype::FieldName::from("c0")]),
                vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let aggs = vec![
            AggKind::CountStar,
            AggKind::Min {
                col: FieldId(0),
                order: AggFloatOrder::SkipNaN,
            },
            AggKind::Max {
                col: FieldId(0),
                order: AggFloatOrder::SkipNaN,
            },
        ];

        // (a) RowSpace::Dense + exact zones => 0 leaf IoRequests!
        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj_id = scheduler.register(crate::io::ObjectSpec {
            len: Some(4_000),
            concurrency: 4,
            coalesce: Some(crate::io::CoalesceConfig::in_memory()),
            identity: crate::io::ObjectIdentity::named("agg-exact"),
        });
        let plan = Arc::new(Plan::Zoned {
            data: Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj_id,
                offset: 0,
                rows: 1_000,
                dtype: dtype.clone(),
            }))),
            zones: Arc::new(AggZones {
                fallback_zone1: false,
            }),
        });
        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            aggs.clone(),
            RowSpace::Dense,
        ));
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        for i in 0..32 {
            if matches!(w.step((i + 1) * 1_000).expect("step"), Progress::Done) {
                break;
            }
            scheduler.take_reads(16, &mut phys_reads);
        }
        assert!(
            phys_reads.is_empty(),
            "exact Dense zones must issue 0 leaf I/O"
        );
        let out = w.agg_state().clone().finish();
        assert_eq!(out[0], Scalar::from(1_000_u64));
        assert_eq!(out[1], Scalar::from(Some(5.0_f64)));
        assert_eq!(out[2], Scalar::from(Some(120.0_f64)));

        // (b) Mixed zones (zone 0 exact, zone 1 Summary::Fallback): leaf I/O ONLY for zone 1 (500 rows)
        let scheduler_b = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj_b = scheduler_b.register(crate::io::ObjectSpec {
            len: Some(4_000),
            concurrency: 4,
            coalesce: Some(crate::io::CoalesceConfig::in_memory()),
            identity: crate::io::ObjectIdentity::named("agg-mixed"),
        });
        let plan_b = Arc::new(Plan::Zoned {
            data: Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj_b,
                offset: 0,
                rows: 1_000,
                dtype: dtype.clone(),
            }))),
            zones: Arc::new(AggZones {
                fallback_zone1: true,
            }),
        });
        let bp_b = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            aggs.clone(),
            RowSpace::Dense,
        ));
        let scan_b =
            Scan::open_with_scheduler(plan_b, bp_b, Arc::clone(&scheduler_b), OrderMode::Unordered);
        let mut wb = scan_b.worker();
        let mut reads_b = Vec::new();
        for i in 0..32 {
            if matches!(wb.step((i + 1) * 1_000).expect("step"), Progress::Done) {
                break;
            }
            reads_b.clear();
            scheduler_b.take_reads(16, &mut reads_b);
            for pr in &reads_b {
                let len = match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                        usize::try_from(len).unwrap_or(0)
                    }
                };
                let mut raw = Vec::with_capacity(len);
                for r in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(r).unwrap_or(0).to_le_bytes());
                }
                scheduler_b.complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(raw))),
                        object_len: None,
                    }),
                );
            }
        }
        let out_b = wb.agg_state().clone().finish();
        assert_eq!(out_b[0], Scalar::from(1_000_u64));
        assert_eq!(out_b[1], Scalar::from(Some(10.0_f64)));
        assert_eq!(out_b[2], Scalar::from(Some(999.0_f64)));

        // (c) RowSpace::Sparse MUST reject 0-I/O COUNT(*) and evaluate leaf rows
        assert!(!ScanAggState::can_pushdown(
            RowSpace::Sparse { stride: 1 },
            true
        ));
        let scheduler_c = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj_c = scheduler_c.register(crate::io::ObjectSpec {
            len: Some(4_000),
            concurrency: 4,
            coalesce: Some(crate::io::CoalesceConfig::in_memory()),
            identity: crate::io::ObjectIdentity::named("agg-sparse"),
        });
        let plan_c = Arc::new(Plan::Zoned {
            data: Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj_c,
                offset: 0,
                rows: 1_000,
                dtype,
            }))),
            zones: Arc::new(AggZones {
                fallback_zone1: false,
            }),
        });
        let bp_c = Arc::new(Blueprint::compile(
            None,
            ColMask::all(),
            aggs,
            RowSpace::Sparse { stride: 1 },
        ));
        let scan_c =
            Scan::open_with_scheduler(plan_c, bp_c, Arc::clone(&scheduler_c), OrderMode::Unordered);
        let mut wc = scan_c.worker();
        let mut reads_c = Vec::new();
        let mut saw_io = false;
        for i in 0..32 {
            if matches!(wc.step((i + 1) * 1_000).expect("step"), Progress::Done) {
                break;
            }
            reads_c.clear();
            scheduler_c.take_reads(16, &mut reads_c);
            if !reads_c.is_empty() {
                saw_io = true;
            }
            for pr in &reads_c {
                let len = match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                        usize::try_from(len).unwrap_or(0)
                    }
                };
                let mut raw = Vec::with_capacity(len);
                for r in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(r).unwrap_or(0).to_le_bytes());
                }
                scheduler_c.complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(raw))),
                        object_len: None,
                    }),
                );
            }
        }
        assert!(
            saw_io,
            "RowSpace::Sparse must reject 0-I/O COUNT(*) and read leaf rows"
        );
        let out_c = wc.agg_state().clone().finish();
        assert_eq!(out_c[0], Scalar::from(1_000_u64));
    }

    #[test]
    fn zoned_wrapping_multi_child_concat_projects_chunked_dtype() {
        use crate::plan::{AggSpec, IoCx, StatExpr, Summary, ZoneBounds, ZoneMask};
        use futures::FutureExt;

        #[derive(Debug)]
        struct KeepAllZones {
            len: u64,
        }
        impl ZoneSource for KeepAllZones {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    zone_len: self.len,
                    row_count: self.len,
                }
            }
            fn eval_stat_expr(
                &self,
                _expr: &StatExpr,
                _io: &mut IoCx<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<ZoneMask>> {
                futures::future::ready(Ok(ZoneMask { live: vec![true] })).boxed()
            }
            fn eval_aggregate(
                &self,
                _agg: &AggSpec,
                _zones: &ZoneMask,
                _io: &mut IoCx<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Vec<Summary>>> {
                futures::future::ready(Ok(vec![Summary::Fallback])).boxed()
            }
        }

        #[derive(Debug)]
        struct TwoColTable {
            dtype: DType,
            c0: Arc<Plan>,
            c1: Arc<Plan>,
        }
        impl FieldTable for TwoColTable {
            fn dtype(&self) -> &DType {
                &self.dtype
            }
            fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
                let mut out = Vec::new();
                if cols.contains(FieldId(0)) {
                    out.push((FieldId(0), Arc::clone(&self.c0)));
                }
                if cols.contains(FieldId(1)) {
                    out.push((FieldId(1), Arc::clone(&self.c1)));
                }
                Ok(out)
            }
        }

        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj = scheduler.register(crate::io::ObjectSpec {
            len: Some(400),
            concurrency: 4,
            coalesce: Some(crate::io::CoalesceConfig::in_memory()),
            identity: crate::io::ObjectIdentity::named("zoned-concat-proj"),
        });
        let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
        let full_dtype = DType::struct_(
            [
                ("unprojected_a", i32_dt.clone()),
                ("projected_b", i32_dt.clone()),
            ],
            Nullability::NonNullable,
        );

        let make_child = |off: u64| {
            Arc::new(Plan::Struct {
                row_count: 10,
                fields: Arc::new(TwoColTable {
                    dtype: full_dtype.clone(),
                    c0: Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                        object: obj,
                        offset: off,
                        rows: 10,
                        dtype: i32_dt.clone(),
                    }))),
                    c1: Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                        object: obj,
                        offset: off + 40,
                        rows: 10,
                        dtype: i32_dt.clone(),
                    }))),
                }),
            })
        };

        // Plan::Zoned wrapping a 2-child Plan::Concat keeps both children inside one morsel,
        // exercising Worker::decode_plan_with_cols on Plan::Concat with chunks.len() == 2
        // when only FieldId(1) is projected!
        let children = vec![make_child(0), make_child(80)];
        let concat = Arc::new(Plan::Concat {
            row_count: 20,
            row_space: RowSpace::Dense,
            dtype: full_dtype,
            children,
        });
        let plan = Arc::new(Plan::Zoned {
            data: concat,
            zones: Arc::new(KeepAllZones { len: 20 }),
        });

        let bp = Arc::new(Blueprint::compile(
            None,
            ColMask::from_indices(vec![FieldId(1)]),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        let mut batches = Vec::new();

        for step_idx in 0..32_u64 {
            match w
                .step((step_idx + 1) * 1_000)
                .expect("step must succeed with projected dtype")
            {
                Progress::Batch(arr) => batches.push(arr),
                Progress::Done => break,
                Progress::Yield | Progress::Blocked(_) => {}
            }
            phys_reads.clear();
            scheduler.take_reads(16, &mut phys_reads);
            for pr in &phys_reads {
                let (off, len) = match pr.read {
                    ByteRead::Range { offset, len, .. } => {
                        (offset, usize::try_from(len).unwrap_or(0))
                    }
                    ByteRead::Suffix { len } => (0, usize::try_from(len).unwrap_or(0)),
                };
                let mut raw = Vec::with_capacity(len);
                for idx in 0..(len / 4) {
                    let v = i32::try_from(off + idx as u64).unwrap_or(0);
                    raw.extend_from_slice(&v.to_le_bytes());
                }
                scheduler.complete(
                    pr.id,
                    Ok(ReadResult {
                        bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(raw))),
                        object_len: None,
                    }),
                );
            }
        }

        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        assert_eq!(total_rows, 20);
        let sf = batches[0].dtype().as_struct_fields_opt().expect("struct");
        assert_eq!(sf.nfields(), 1);
        assert_eq!(sf.field_name(0).map(|n| n.as_ref()), Some("projected_b"));

        // Verify child 0 (offset 40) and child 1 (offset 120) did NOT alias in `col_cache`!
        use vortex_array::arrays::struct_::StructArrayExt;
        let mut exec_ctx = vortex_array::ExecutionCtx::new(super::worker::WORKER_SESSION.clone());
        let mut all_vals = Vec::new();
        for b in &batches {
            let flat = b
                .clone()
                .execute::<vortex_array::arrays::StructArray>(&mut exec_ctx)
                .expect("execute struct");
            let col0 = flat
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut exec_ctx)
                .expect("prim");
            all_vals.extend_from_slice(col0.as_slice::<i32>());
        }
        assert_eq!(all_vals.len(), 20);
        assert_eq!(all_vals[0], 40);
        assert_eq!(all_vals[10], 120);
    }
}
