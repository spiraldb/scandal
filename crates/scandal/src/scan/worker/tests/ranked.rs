use super::*;
use crate::scan::PriorityOrder;

#[derive(Debug)]
struct RankedZones;

impl EvidenceSource for RankedZones {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: 1,
            row_count: 3,
        }
    }

    fn eval_aggregate<'a>(
        &'a self,
        _: &'a AggRequest,
        _: &'a ZoneMask,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        ready(Ok([2_i64, 1, 3].map(|x| Some(Scalar::from(x))).to_vec())).boxed()
    }
}

#[derive(Debug)]
struct RankedFile {
    declared: u64,
    data: Arc<Plan>,
    summaries: Arc<AtomicUsize>,
}

impl LazyNode for RankedFile {
    fn row_count(&self) -> u64 {
        self.declared
    }
    fn has_exact_row_count(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        self.data.dtype()
    }
    fn summarize(&self, _: &AggRequest) -> Option<Scalar> {
        self.summaries.fetch_add(1, Ordering::Relaxed);
        None
    }
    fn expand<'a>(
        &'a self,
        _: &'a ScanRequest,
        _: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        ready(Ok(self.data.clone())).boxed()
    }
}

#[test]
fn strongest_zone_runs_first_without_rescoring_sibling_partitions() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let summaries = Arc::new(AtomicUsize::new(0));
    for lazy in [false, true] {
        let partitions = [2_i64, 1, 3]
            .into_iter()
            .map(|x| {
                let (column, _, _, _) =
                    TrackingLeaf::new(PrimitiveArray::from_iter([x]).into_array());
                let data = Arc::new(Plan::Struct {
                    row_count: 1,
                    fields: Arc::new(VecFieldTable {
                        dtype: dtype.clone(),
                        cols: vec![column],
                    }),
                });
                if lazy {
                    Arc::new(Plan::Lazy(Arc::new(RankedFile {
                        declared: 1,
                        data,
                        summaries: summaries.clone(),
                    })))
                } else {
                    data
                }
            })
            .collect();
        let input = Arc::new(Plan::Indexed {
            data: Plan::try_from_partitions(dtype.clone(), partitions)?,
            evidence: Arc::new(RankedZones),
        });
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scan = Scan::builder_with_scheduler(
            input,
            ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None))),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        )
        .with_priority_order(
            PriorityOrder::descending(col("x").bind(&dtype)?).with_min_zone_rows(1),
        )
        .start();
        let rows = drain_scan_i64(&scan, &scheduler)?;
        assert_eq!(rows, [3, 2, 1], "lazy={lazy}");
        assert_eq!(summaries.load(Ordering::Relaxed), 0);
    }
    Ok(())
}

#[test]
fn selected_lazy_partition_cannot_renumber_its_survivors() -> VortexResult<()> {
    let (data, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2]).into_array());
    let dtype = data.dtype().clone();
    let source = Arc::new(Plan::Lazy(Arc::new(RankedFile {
        data,
        declared: 3,
        summaries: Arc::default(),
    })));
    for order in [OrderMode::Unordered, OrderMode::RowOrdered] {
        let input = Arc::new(Plan::Deleted {
            data: Plan::try_from_partitions(dtype.clone(), vec![source.clone()])?,
            deletes: Arc::new(StaticDeleteSource(RowSet::from_indices(vec![0, 2]))),
        });
        let scan = Scan::open(
            input,
            ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None))),
            order,
        );
        let Err(err) = collect_all_batches(&scan) else {
            panic!("applied a positional mask after compaction");
        };
        assert!(err.to_string().contains("exact extent of 3"), "{err}");
    }
    Ok(())
}
