use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn ewma_table_orders_conjuncts_and_caches_columns() {
    let ewma = crate::morsel::ConjunctEwmaTable::new(2);
    ewma.record(0, 1, 10_000, 900_000);
    ewma.record(1, 1, 1_000, 100_000);
    assert_eq!(ewma.ordered_conjuncts(2).as_slice(), &[1, 0]);
}

#[test]
fn late_materialization_skips_projection_io_on_filtered_morsels() {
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

        fn reads(
            &self,
            _rows: &RowSet,
            _: &crate::plan::ReadBuffers,
            _out: &mut Vec<IoRequest>,
        ) -> VortexResult<crate::plan::ReadDiscovery> {
            self.reads_called.fetch_add(1, Ordering::Relaxed);
            Ok(crate::plan::ReadDiscovery::Complete)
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
            for idx in masks.resolve_struct_indices(&self.dtype) {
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
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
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
