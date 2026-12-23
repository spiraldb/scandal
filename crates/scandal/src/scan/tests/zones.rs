use super::*;
use vortex_array::arrays::struct_::StructArrayExt;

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
        fn bind_zone_stats<'a>(
            &'a self,
            requests: &'a [crate::plan::ZoneStatRequest<'a>],
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
            futures::future::ready(Ok(vec![None; requests.len()])).boxed()
        }
        fn eval_aggregates<'a>(
            &'a self,
            reqs: &'a [AggRequest],
            selected: &'a ZoneSelection,
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
            futures::future::ready(Ok(vec![vec![None; selected.selected_count()]; reqs.len()]))
                .boxed()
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

    let mut exec_ctx = vortex_array::ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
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
