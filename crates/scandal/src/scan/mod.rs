//! `Scan`: `Frontier`, `ScanWorker`, `ScanWorkerProgress`, `ComputeWork`, `WorkerStats`.

pub mod agg;
pub mod compute;
pub mod driver;
pub mod frontier;
pub mod group_by;
pub(crate) mod planner;
mod scheduling;
pub use scheduling::observe::{EvidenceCostSnapshot, EvidenceEvent};
pub use scheduling::turn::{SchedulingStopReason, WorkSource};
pub use scheduling::{EvidenceAction, EvidenceSkip};
pub(crate) mod steal;
#[doc(hidden)]
pub use steal::{BenchStealPool, BenchWorkerDeque};
pub(crate) mod unnest;
pub mod worker;

pub use agg::AccumulatorSet;
pub use compute::{ComputeResult, ComputeWork, InlineExecutor, ScanWorkerProgress, WorkerExecutor};
pub use driver::{
    EvidencePolicy, PreparedScan, Scan, ScanBuilder, ScanLease, ScanOptions, ScanOrder,
    ScanResourceSnapshot, SubtreeRanking, TraversalPolicy,
};
pub(crate) use frontier::Morsel;
pub use worker::{ScanWorker, WorkerDependencies, WorkerStats, WorkerWaitReason};

#[cfg(test)]
mod request_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use futures::FutureExt;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::VortexResult;
    use vortex_expr::{and, col, eq, gt_eq, lit, root};

    use crate::compile::{ScanProgram, ZoneStats};
    use crate::io::{
        ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ObjectIdentity, ObjectSpec,
        PhysicalReadResult, ReadTarget,
    };
    use crate::operator::scan::ScanRequest;
    use crate::plan::{
        AggRequest, AggregateFnRef, AggregateFnVTableExt, BoundExpression, ColumnSelection,
        DecodeContext, FieldOrdinal, FieldSource, IoContext, LeafNode, NumericalAggregateOpts,
        Plan, ReadBuffers, RowSet, ZoneBounds, ZoneSelection, ZoneSource,
    };

    use super::{Scan, ScanOrder, ScanWorkerProgress};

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
            out.push(IoRequest::new(
                ReadTarget {
                    object: self.object,
                    read: ByteRead::Range {
                        byte_offset: self.offset,
                        len_bytes: u32::try_from(self.rows * 4).unwrap_or(u32::MAX),
                        alignment: Alignment::new(1),
                    },
                },
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget {
                object: self.object,
                read: ByteRead::Range {
                    byte_offset: self.offset,
                    len_bytes: u32::try_from(self.rows * 4).unwrap_or(u32::MAX),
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

    impl FieldSource for TwoColTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn field_plans(
            &self,
            masks: &[crate::plan::FieldMask],
        ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in crate::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
                match idx {
                    0 => out.push((0, Arc::clone(&self.c0))),
                    1 => out.push((1, Arc::clone(&self.c1))),
                    _ => {}
                }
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

        let program = Arc::new(ScanProgram::project_all(&struct_dtype, None));
        let dummy_plan = Arc::new(Plan::Empty {
            dtype: struct_dtype.clone(),
        });
        let scan = Scan::open(
            dummy_plan,
            ScanRequest::from_program(Arc::clone(&program)),
            ScanOrder::RowOrdered,
        )
        .expect("valid scan");
        let obj = scan.scheduler().register(ObjectSpec::new(
            ObjectIdentity::named("mem://test.bin"),
            192,
            None,
            None,
        ));

        let s0 = make_struct(obj, 100);
        let s1 = make_struct(obj, 100);
        let real_plan = Plan::from_partitions(struct_dtype, vec![s0, s1]);
        let scan = Scan::open(
            real_plan,
            ScanRequest::from_program(program),
            ScanOrder::RowOrdered,
        )
        .expect("valid scan");
        let _obj = scan.scheduler().register(ObjectSpec::new(
            ObjectIdentity::named("mem://test2.bin"),
            192,
            None,
            None,
        ));

        let mut workers = [scan.worker(), scan.worker(), scan.worker(), scan.worker()];
        let mut total_rows = 0usize;
        let mut phys_reads = Vec::new();

        for _ in 0..32 {
            let mut any_active = false;
            for w in &mut workers {
                match w.step().expect("worker step") {
                    ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                    ScanWorkerProgress::Batch(arr) => {
                        assert!(arr.dtype().is_struct());
                        total_rows += arr.len();
                        any_active = true;
                    }
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                        any_active = true;
                    }
                    ScanWorkerProgress::Done => {}
                }
            }
            phys_reads.clear();
            scan.scheduler().take_reads(16, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len_bytes: len, .. }
                    | ByteRead::Suffix { len_bytes: len } => usize::try_from(len).unwrap_or(0),
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(PhysicalReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len_bytes: None,
                    }),
                );
                any_active = true;
            }
            if !any_active {
                break;
            }
        }

        assert_eq!(total_rows, 200);
        let total_emitted: u64 = workers.iter().map(|w| w.stats().rows_emitted).sum();
        assert_eq!(total_emitted, 200);
    }

    #[test]
    fn zoned_pruning_issues_zero_leaf_io_requests() {
        #[derive(Debug)]
        struct BoundedZoneEvidence;

        impl ZoneSource for BoundedZoneEvidence {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    rows_per_zone: 100,
                    row_count: 100,
                }
            }

            fn bind_zone_stat(
                &self,
                _input: &BoundExpression,
                agg: &AggregateFnRef,
                stat_dtype: &DType,
                _io: &mut IoContext<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
                let st = ZoneStats {
                    min: Some(Scalar::from(10_i32)),
                    max: Some(Scalar::from(20_i32)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                };
                let col_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
                let bounds = self.zone_bounds();
                let res =
                    ZoneStats::bind_stat_array(&[Some(st)], &bounds, &col_dt, agg, stat_dtype);
                std::future::ready(res).boxed()
            }

            fn eval_aggregate(
                &self,
                _req: &AggRequest,
                selected: &ZoneSelection,
                _io: &mut IoContext<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
                std::future::ready(Ok(vec![None; selected.selected_count()])).boxed()
            }
        }

        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let leaf = Arc::new(Plan::Leaf(Arc::new(IoLeaf {
            object: ObjectId(0),
            offset: 0,
            rows: 100,
            dtype: i32_dtype.clone(),
        })));
        let zoned = Arc::new(Plan::zoned(leaf, Arc::new(BoundedZoneEvidence)));
        let filter = eq(root(), lit(999_i32)).bind(&i32_dtype).expect("bind");
        let request = ScanRequest::new(Some(filter), crate::plan::Emit::project_all(&i32_dtype));
        let scan = Scan::open(zoned, request, ScanOrder::Unordered).expect("valid scan");
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        loop {
            match w.step().expect("step") {
                ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Batch(_) => panic!("pruned zone must not emit batches"),
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
        }
        scan.scheduler().take_reads(16, &mut phys_reads);
        assert!(phys_reads.is_empty(), "pruned zone must issue 0 IoRequests");
        assert_eq!(w.stats().rows_emitted, 0);
    }

    #[test]
    fn ewma_table_orders_conjuncts_and_caches_columns() {
        let ewma = crate::morsel::ConjunctEwmaTable::new(2);
        ewma.record(0, 1, 10_000, 900_000);
        ewma.record(1, 1, 1_000, 100_000);
        assert_eq!(ewma.ordered_conjuncts(2).as_slice(), &[1, 0]);
    }

    #[test]
    fn concat_cursor_shares_work_across_workers() {
        for mode in [
            ScanOrder::Unordered,
            ScanOrder::RowOrdered,
            ScanOrder::ReverseRowOrdered,
        ] {
            share_concat(mode);
        }
    }

    fn share_concat(mode: ScanOrder) {
        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        // Keep adjacent claims observable even when the host coalesces reads.
        let objects: Vec<_> = (0..32)
            .map(|idx| {
                scheduler.register(ObjectSpec::nvme(format!("mem://concat/{idx}"), Some(40)))
            })
            .collect();
        let children: Vec<Arc<Plan>> = objects
            .iter()
            .map(|&object| {
                Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                    object,
                    offset: 0,
                    rows: 10,
                    dtype: i32_dtype.clone(),
                })))
            })
            .collect();
        let plan = Plan::from_partitions(i32_dtype.clone(), children);
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(&i32_dtype));
        let scan = Scan::open_with_scheduler(plan, request, scheduler, mode).expect("valid scan");

        let mut workers = [scan.worker(), scan.worker(), scan.worker(), scan.worker()];
        let mut total_rows = 0usize;
        let mut phys_reads = Vec::new();
        let mut first_wave = None;

        for _ in 0..64 {
            let mut any_active = false;
            for w in &mut workers {
                match w.step().expect("step") {
                    ScanWorkerProgress::Compute(work) => {
                        w.complete(work.execute()).unwrap();
                        any_active = true;
                    }
                    ScanWorkerProgress::Batch(arr) => {
                        total_rows += arr.len();
                        any_active = true;
                    }
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                        any_active = true;
                    }
                    ScanWorkerProgress::Done => {}
                }
            }
            phys_reads.clear();
            scan.scheduler().take_reads(32, &mut phys_reads);
            first_wave.get_or_insert_with(|| {
                let mut objects: Vec<_> = phys_reads.iter().map(|read| read.object.0).collect();
                objects.sort_unstable();
                objects
            });
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len_bytes: len, .. }
                    | ByteRead::Suffix { len_bytes: len } => usize::try_from(len).unwrap_or(0),
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(PhysicalReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len_bytes: None,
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
        if mode == ScanOrder::Unordered {
            assert!(
                total_steals > 0,
                "expected bisect-on-steal across 4 workers"
            );
        } else {
            // The steal counter includes payloads that change owners after
            // admission. Check the actual children claimed before any I/O.
            let ids = first_wave.unwrap();
            assert!(
                ids.len() >= 4,
                "all four workers can claim before completion"
            );
            let len = ids.len();
            let first = if mode == ScanOrder::ReverseRowOrdered {
                32 - len
            } else {
                0
            };
            assert!(
                ids.into_iter()
                    .eq(objects[first..first + len].iter().map(|object| object.0))
            );
        }
    }

    #[test]
    fn late_materialization_skips_projection_io_on_filtered_morsels() {
        use std::sync::atomic::{AtomicUsize, Ordering};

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
                _cx: &mut DecodeContext<'_>,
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
                dtype: struct_dtype.clone(),
                c0: f_leaf,
                c1: p_leaf,
            }),
        });
        let filter = eq(col("f"), lit(999_i32))
            .bind(&struct_dtype)
            .expect("bind");
        let program = Arc::new(
            ScanProgram::compile(
                &struct_dtype,
                Some(filter),
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )
            .expect("compile"),
        );
        let scan = Scan::open(
            plan,
            ScanRequest::from_program(program),
            ScanOrder::RowOrdered,
        )
        .expect("valid scan");
        let mut w = scan.worker();
        loop {
            match w.step().expect("step") {
                ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Batch(_) => panic!("0%-match morsel must not emit batches"),
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
        }
        assert_eq!(proj_reads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn io_backed_multi_conjunct_late_materialization() {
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
        impl FieldSource for ThreeColTable {
            fn dtype(&self) -> &DType {
                &self.dtype
            }
            fn field_plans(
                &self,
                masks: &[crate::plan::FieldMask],
            ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
                let mut out = Vec::new();
                for idx in crate::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
                    match idx {
                        0 => out.push((0, Arc::clone(&self.c0))),
                        1 => out.push((1, Arc::clone(&self.c1))),
                        2 => out.push((2, Arc::clone(&self.c2))),
                        _ => {}
                    }
                }
                Ok(out)
            }
        }

        let plan = Arc::new(Plan::Struct {
            row_count: 10,
            fields: Arc::new(ThreeColTable {
                dtype: struct_dtype.clone(),
                c0: f0,
                c1: f1,
                c2: p,
            }),
        });
        let filter = and(gt_eq(col("f0"), lit(5_i32)), eq(col("f1"), lit(7_i32)))
            .bind(&struct_dtype)
            .expect("bind");
        let program = Arc::new(
            ScanProgram::compile(
                &struct_dtype,
                Some(filter),
                ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
            )
            .expect("compile"),
        );
        let scan = Scan::open_with_scheduler(
            plan,
            ScanRequest::from_program(program),
            scheduler,
            ScanOrder::RowOrdered,
        )
        .expect("valid scan");
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        let mut emitted = Vec::new();

        for _ in 0..32 {
            match w.step().expect("step") {
                ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Batch(arr) => emitted.push(arr),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            phys_reads.clear();
            scan.scheduler().take_reads(16, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len_bytes: len, .. }
                    | ByteRead::Suffix { len_bytes: len } => usize::try_from(len).unwrap_or(0),
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(PhysicalReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len_bytes: None,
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
        let obj_id = scheduler.register(crate::io::ObjectSpec::new(
            crate::io::ObjectIdentity::named("concat-test"),
            8,
            Some(crate::io::CoalesceConfig::in_memory()),
            Some(80_000),
        ));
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
        let plan = Plan::from_partitions(dtype.clone(), children);
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
        let scan = Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)
            .expect("valid scan")
            .with_row_limit(100)
            .start();
        let mut workers: Vec<crate::scan::ScanWorker> = (0..4).map(|_| scan.worker()).collect();
        let mut phys_reads = Vec::new();
        let mut total_rows = 0usize;

        for _ in 0..5_000 {
            if workers.is_empty() {
                break;
            }
            let mut active = Vec::with_capacity(workers.len());
            for mut w in workers.drain(..) {
                match w.step().expect("step") {
                    ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                    ScanWorkerProgress::Batch(arr) => {
                        total_rows += arr.len();
                        active.push(w);
                    }
                    ScanWorkerProgress::Done => {}
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => active.push(w),
                }
            }
            workers = active;
            phys_reads.clear();
            scan.scheduler().take_reads(32, &mut phys_reads);
            for pr in &phys_reads {
                let len = match pr.read {
                    ByteRead::Range { len_bytes: len, .. }
                    | ByteRead::Suffix { len_bytes: len } => usize::try_from(len).unwrap_or(0),
                };
                let mut raw = Vec::with_capacity(len);
                for i in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
                }
                let buf = ByteBuffer::from(Bytes::from(raw));
                scan.scheduler().complete(
                    pr.id,
                    Ok(PhysicalReadResult {
                        bytes: BufferHandle::new_host(buf),
                        object_len_bytes: None,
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
    fn zero_io_pushdown_aggregates_and_fallback() {
        use std::future::ready;
        use vortex_array::aggregate_fn::fns::count::Count;
        use vortex_array::aggregate_fn::fns::max::Max;
        use vortex_array::aggregate_fn::fns::min::Min;

        #[derive(Debug)]
        struct AggZones {
            fallback_zone1: bool,
        }

        impl ZoneSource for AggZones {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    rows_per_zone: 500,
                    row_count: 1_000,
                }
            }
            fn bind_zone_stat(
                &self,
                _input: &BoundExpression,
                _agg: &AggregateFnRef,
                _stat_dtype: &DType,
                _io: &mut IoContext<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
                ready(Ok(None)).boxed()
            }
            fn eval_aggregate(
                &self,
                req: &AggRequest,
                selected: &ZoneSelection,
                _io: &mut IoContext<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
                let s0 = if req.is_row_count() || req.func().is::<Count>() {
                    Some(Scalar::primitive(500_u64, Nullability::NonNullable))
                } else if req.func().is::<Min>() {
                    Some(Scalar::from(Some(10_i32)))
                } else if req.func().is::<Max>() {
                    Some(Scalar::from(Some(90_i32)))
                } else {
                    None
                };
                let s1 = if self.fallback_zone1 {
                    None
                } else if req.is_row_count() || req.func().is::<Count>() {
                    Some(Scalar::primitive(500_u64, Nullability::NonNullable))
                } else if req.func().is::<Min>() {
                    Some(Scalar::from(Some(5_i32)))
                } else if req.func().is::<Max>() {
                    Some(Scalar::from(Some(120_i32)))
                } else {
                    None
                };
                let mut partials = [s0, s1];
                ready(Ok(selected
                    .ordinals()
                    .map(|z| partials[z].take())
                    .collect()))
                .boxed()
            }
        }

        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let aggs = vec![
            AggRequest::row_count(),
            AggRequest::root(dtype.clone(), Min.bind(NumericalAggregateOpts::default())),
            AggRequest::root(dtype.clone(), Max.bind(NumericalAggregateOpts::default())),
        ];

        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj_id = scheduler.register(crate::io::ObjectSpec::new(
            crate::io::ObjectIdentity::named("agg-exact"),
            4,
            Some(crate::io::CoalesceConfig::in_memory()),
            Some(4_000),
        ));
        let plan = Arc::new(Plan::zoned(
            Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj_id,
                offset: 0,
                rows: 1_000,
                dtype: dtype.clone(),
            }))),
            Arc::new(AggZones {
                fallback_zone1: false,
            }),
        ));
        let request = ScanRequest::new(None, crate::plan::Emit::scalar_aggregate(aggs.clone()));
        let scan =
            Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)
                .expect("valid scan");
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        for _ in 0..32 {
            if matches!(w.step_inline().expect("step"), ScanWorkerProgress::Done) {
                break;
            }
            scheduler.take_reads(16, &mut phys_reads);
        }
        assert!(
            phys_reads.is_empty(),
            "exact Dense zones must issue 0 leaf I/O"
        );
        let out = w.finish_aggregates().expect("finish_aggregates");
        assert_eq!(out[0], Scalar::from(1_000_u64));
        assert_eq!(out[1], Scalar::from(Some(5_i32)));
        assert_eq!(out[2], Scalar::from(Some(120_i32)));

        let scheduler_b = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj_b = scheduler_b.register(crate::io::ObjectSpec::new(
            crate::io::ObjectIdentity::named("agg-mixed"),
            4,
            Some(crate::io::CoalesceConfig::in_memory()),
            Some(4_000),
        ));
        let plan_b = Arc::new(Plan::zoned(
            Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj_b,
                offset: 0,
                rows: 1_000,
                dtype,
            }))),
            Arc::new(AggZones {
                fallback_zone1: true,
            }),
        ));
        let program_b = Arc::new(ScanProgram::compile_aggregates(None, aggs));
        let scan_b = Scan::open_with_scheduler(
            plan_b,
            ScanRequest::from_program(program_b),
            Arc::clone(&scheduler_b),
            ScanOrder::Unordered,
        )
        .expect("valid scan");
        let mut wb = scan_b.worker();
        let mut reads_b = Vec::new();
        for _ in 0..32 {
            if matches!(wb.step_inline().expect("step"), ScanWorkerProgress::Done) {
                break;
            }
            reads_b.clear();
            scheduler_b.take_reads(16, &mut reads_b);
            for pr in &reads_b {
                let len = match pr.read {
                    ByteRead::Range { len_bytes: len, .. }
                    | ByteRead::Suffix { len_bytes: len } => usize::try_from(len).unwrap_or(0),
                };
                let mut raw = Vec::with_capacity(len);
                for r in 0..(len / 4) {
                    raw.extend_from_slice(&i32::try_from(r).unwrap_or(0).to_le_bytes());
                }
                scheduler_b.complete(
                    pr.id,
                    Ok(PhysicalReadResult {
                        bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(raw))),
                        object_len_bytes: None,
                    }),
                );
            }
        }
        let out_b = wb.finish_aggregates().expect("finish_aggregates");
        assert_eq!(out_b[0], Scalar::from(1_000_u64));
        assert_eq!(out_b[1], Scalar::from(Some(10_i32)));
        assert_eq!(out_b[2], Scalar::from(Some(999_i32)));
    }

    #[test]
    fn zoned_wrapping_multi_child_concat_projects_chunked_dtype() {
        #[derive(Debug)]
        struct KeepAllZones {
            len: u64,
        }
        impl ZoneSource for KeepAllZones {
            fn zone_bounds(&self) -> ZoneBounds {
                ZoneBounds::Fixed {
                    rows_per_zone: self.len,
                    row_count: self.len,
                }
            }
            fn bind_zone_stat(
                &self,
                _input: &BoundExpression,
                _agg: &AggregateFnRef,
                _stat_dtype: &DType,
                _io: &mut IoContext<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
                futures::future::ready(Ok(None)).boxed()
            }
            fn eval_aggregate(
                &self,
                _req: &AggRequest,
                selected: &ZoneSelection,
                _io: &mut IoContext<'_>,
            ) -> futures::future::BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
                futures::future::ready(Ok(vec![None; selected.selected_count()])).boxed()
            }
        }

        let scheduler = Arc::new(crate::io::IoScheduler::new(
            crate::io::IoLimits::default(),
            None,
        ));
        let obj = scheduler.register(crate::io::ObjectSpec::new(
            crate::io::ObjectIdentity::named("zoned-concat-proj"),
            4,
            Some(crate::io::CoalesceConfig::in_memory()),
            Some(400),
        ));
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

        let children = vec![make_child(0), make_child(80)];
        let concat = Plan::from_partitions(full_dtype.clone(), children);
        let plan = Arc::new(Plan::zoned(concat, Arc::new(KeepAllZones { len: 20 })));

        let program = Arc::new(
            ScanProgram::compile(
                &full_dtype,
                None,
                ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )
            .expect("compile"),
        );
        let scan = Scan::open_with_scheduler(
            plan,
            ScanRequest::from_program(program),
            Arc::clone(&scheduler),
            ScanOrder::RowOrdered,
        )
        .expect("valid scan");
        let mut w = scan.worker();
        let mut phys_reads = Vec::new();
        let mut batches = Vec::new();

        for _ in 0..32_u64 {
            match w.step().expect("step must succeed with projected dtype") {
                ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Batch(arr) => batches.push(arr),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            phys_reads.clear();
            scheduler.take_reads(16, &mut phys_reads);
            for pr in &phys_reads {
                let (off, len) = match pr.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        ..
                    } => (offset, usize::try_from(len).unwrap_or(0)),
                    ByteRead::Suffix { len_bytes: len } => (0, usize::try_from(len).unwrap_or(0)),
                };
                let mut raw = Vec::with_capacity(len);
                for idx in 0..(len / 4) {
                    let v = i32::try_from(off + idx as u64).unwrap_or(0);
                    raw.extend_from_slice(&v.to_le_bytes());
                }
                scheduler.complete(
                    pr.id,
                    Ok(PhysicalReadResult {
                        bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(raw))),
                        object_len_bytes: None,
                    }),
                );
            }
        }

        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        assert_eq!(total_rows, 20);
        let sf = batches[0].dtype().as_struct_fields_opt().expect("struct");
        assert_eq!(sf.nfields(), 1);
        assert_eq!(sf.field_name(0).map(|n| n.as_ref()), Some("projected_b"));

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
