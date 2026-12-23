use super::*;
use std::future::ready;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;

#[test]
fn zero_io_pushdown_aggregates_and_fallback() {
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
        fn bind_zone_stats<'a>(
            &'a self,
            requests: &'a [crate::plan::ZoneStatRequest<'a>],
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
            ready(Ok(vec![None; requests.len()])).boxed()
        }
        fn eval_aggregates<'a>(
            &'a self,
            reqs: &'a [AggRequest],
            selected: &'a ZoneSelection,
            _io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
            let out = reqs
                .iter()
                .map(|req| {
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
                    selected.ordinals().map(|z| partials[z].take()).collect()
                })
                .collect();
            ready(Ok(out)).boxed()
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
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
                    usize::try_from(len).unwrap_or(0)
                }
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
