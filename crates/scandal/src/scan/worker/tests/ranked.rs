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
    fn visit_summary(&self, _: &AggRequest, _: usize) -> Option<Scalar> {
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

#[derive(Debug)]
struct RankedSource {
    count: usize,
    dtype: DType,
    owner: std::sync::Weak<Self>,
    scored: AtomicUsize,
    built: AtomicUsize,
    files: bool,
}

impl PartitionIndex for RankedSource {
    fn row_count(&self) -> u64 {
        self.count as u64
    }
    fn child_row_range(&self, i: usize) -> Range<u64> {
        i as u64..i as u64 + 1
    }
}

impl PartitionSource for RankedSource {
    fn region_count(&self) -> usize {
        self.count
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn positions(&self) -> Option<&dyn PartitionIndex> {
        Some(self)
    }
    fn may_open_files(&self) -> bool {
        self.files
    }
    fn partition_summaries(
        &self,
        _: &AggRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.scored.fetch_add(ordinals.len(), Ordering::Relaxed);
        Some(
            ordinals
                .iter()
                .map(|&i| (i % 7 != 0).then(|| Scalar::from(i as i64)))
                .collect(),
        )
    }
    fn materialize(&self, i: usize, _: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        // A single worker must retire each old map from both its local
        // stack and the shared frontier, even without any steal attempts.
        assert!(self.owner.strong_count() <= 6, "retained exhausted windows");
        self.built.fetch_add(1, Ordering::Relaxed);
        let (column, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([i as i64]).into_array());
        Ok(Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(VecFieldTable {
                dtype: self.dtype.clone(),
                cols: vec![column],
            }),
        }))
    }
}

#[test]
fn ranked_claims_bound_startup_and_visit_unknowns_once_across_windows() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let window = PriorityOrder::WINDOW;
    for files in [false, true] {
        for count in [window * 10 + 3, 1_000_000_000] {
            let source = Arc::new_cyclic(|owner| RankedSource {
                owner: owner.clone(),
                count,
                dtype: dtype.clone(),
                scored: AtomicUsize::default(),
                built: AtomicUsize::default(),
                files,
            });
            let input = Arc::new(Plan::RowSequence(crate::plan::RowSequence::OnDemand(
                source.clone(),
            )));
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let builder = Scan::builder_with_scheduler(
                input,
                ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None))),
                scheduler.clone(),
                OrderMode::Unordered,
            )
            .with_priority_order(PriorityOrder::descending(col("x").bind(&dtype)?));
            let limited = count == 1_000_000_000;
            let scan = if limited {
                builder.with_row_limit(1)
            } else {
                builder
            }
            .start();
            assert_eq!(source.scored.load(Ordering::Relaxed), window);
            assert_eq!(source.built.load(Ordering::Relaxed), 0);
            let rows = drain_scan_i64(&scan, &scheduler)?;
            let mut expected: Vec<_> = (0..count.min(11 * window)).map(|i| i as i64).collect();
            for chunk in expected.chunks_mut(window) {
                chunk.sort_by_key(|&i| if i % 7 == 0 { 0 } else { -i });
            }
            if limited {
                expected.truncate(1);
                assert!(source.built.load(Ordering::Relaxed) <= window);
                assert_eq!(source.scored.load(Ordering::Relaxed), window);
            } else {
                assert_eq!(source.built.load(Ordering::Relaxed), count);
            }
            assert_eq!(rows, expected, "files={files}, count={count}");
        }
    }
    Ok(())
}

#[test]
fn ranked_window_handoff_releases_the_only_file_grant() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let window = PriorityOrder::WINDOW;
    let count = window * 2 + 3;
    let source = Arc::new_cyclic(|owner| RankedSource {
        owner: owner.clone(),
        count,
        dtype: dtype.clone(),
        scored: AtomicUsize::default(),
        built: AtomicUsize::default(),
        files: false,
    });
    let first = Arc::new(Plan::RowSequence(crate::plan::RowSequence::OnDemand(
        source.clone(),
    )));
    let (column, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([-1_i64]).into_array());
    let second = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(VecFieldTable {
            dtype: dtype.clone(),
            cols: vec![column],
        }),
    });
    let files = [(count as u64, first), (1, second)]
        .into_iter()
        .map(|(declared, data)| {
            Arc::new(Plan::Lazy(Arc::new(RankedFile {
                declared,
                data,
                summaries: Arc::default(),
            })))
        })
        .collect();
    let scan = Scan::builder_with_scheduler(
        Plan::try_from_partitions(dtype.clone(), files)?,
        ScanRequest::new(Arc::new(Blueprint::project_all(&dtype, None))),
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
        OrderMode::Unordered,
    )
    .with_options(ScanOptions::new().with_max_scan_lazy_scouts(1))
    .with_priority_order(PriorityOrder::descending(col("x").bind(&dtype)?))
    .with_expected_workers(2)
    .start();
    let mut worker = scan.worker();
    let mut peer = Some(scan.worker());
    let mut rows = Vec::new();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    // Both files are resident. No external completion can unblock a leaked grant.
    for _ in 0..count * 10 {
        match worker.step()? {
            Progress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                rows.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
                if rows.len() == window {
                    worker = peer.take().unwrap();
                    assert_eq!(scan.admission().active_file_count, 1);
                }
            }
            Progress::Yield | Progress::Blocked(_) => continue,
            Progress::Done => {
                assert!(peer.is_none());
                assert_eq!(source.scored.load(Ordering::Relaxed), count);
                assert_eq!(source.built.load(Ordering::Relaxed), count);
                rows.sort_unstable();
                assert_eq!(rows, (-1..count as i64).collect::<Vec<_>>());
                assert_eq!(scan.admission().peak_file_count, 1);
                assert_eq!(scan.admission().active_file_count, 0);
                return Ok(());
            }
        }
    }
    panic!("ranked scan stalled after {} rows", rows.len());
}
