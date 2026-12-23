use super::*;
use crate::compile::evidence::ZoneFacts;
use crate::plan::MetadataRequest;
use crate::scan::SubtreeRanking;

#[derive(Debug)]
struct RankedZones;

impl ZoneSource for RankedZones {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 3,
        }
    }

    fn zone_ranking_hints(
        &self,
        _: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        Some(
            zones
                .iter()
                .map(|&z| Some(Scalar::from([2_i64, 1, 3][z])))
                .collect(),
        )
    }
}

#[derive(Debug)]
struct RankedFile {
    declared: u64,
    data: Arc<Plan>,
    summaries: Arc<AtomicUsize>,
}

impl LazyNode for RankedFile {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(self.declared)
    }
    fn dtype(&self) -> &DType {
        self.data.dtype()
    }
    fn metadata_query(
        &self,
        req: &MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        if matches!(req, MetadataRequest::Bound(_)) || max_summaries.is_some() {
            self.summaries.fetch_add(1, Ordering::Relaxed);
        }
        None
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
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
                    fields: Arc::new(VecFieldSource {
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
        let input = Arc::new(Plan::zoned(
            Plan::try_from_partitions(dtype.clone(), partitions)?,
            Arc::new(RankedZones),
        ));
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        for unranked in [false, true] {
            let builder = Scan::builder_with_scheduler(
                Arc::clone(&input),
                ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .with_subtree_ranking(
                SubtreeRanking::descending(col("x").bind(&dtype)?).with_min_zone_rows(1),
            );
            let scan = if unranked {
                builder.without_ranking()
            } else {
                builder
            }
            .start();
            assert_eq!(scan.order_mode(), ScanOrder::Unordered);
            let rows = drain_scan_i64(&scan, &scheduler)?;
            let expected = if unranked { [2, 1, 3] } else { [3, 2, 1] };
            assert_eq!(rows, expected, "lazy={lazy}, unranked={unranked}");
            assert_eq!(summaries.load(Ordering::Relaxed), 0);
        }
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
    for order in [ScanOrder::Unordered, ScanOrder::RowOrdered] {
        let input = Arc::new(Plan::deleted(
            Plan::try_from_partitions(dtype.clone(), vec![source.clone()])?,
            Arc::new(StaticDeleteSource(
                RowSet::from_indices(vec![0, 2]).unwrap(),
            )),
        ));
        let scan = Scan::open(
            input,
            ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
            order,
        )?;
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
    positions: AtomicUsize,
    complete: bool,
    scored: AtomicUsize,
    built: AtomicUsize,
    files: bool,
}

impl PartitionRowIndex for RankedSource {
    fn row_count(&self) -> u64 {
        self.count as u64
    }
    fn partition_row_range(&self, i: usize) -> Range<u64> {
        self.positions.fetch_add(1, Ordering::Relaxed);
        i as u64..i as u64 + 1
    }
}

impl PartitionSource for RankedSource {
    fn partition_count(&self) -> usize {
        self.count
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn may_need_expansion_permit(&self) -> bool {
        self.files
    }
    fn partition_ranking_hints(
        &self,
        _: &MetadataRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.scored.fetch_add(ordinals.len(), Ordering::Relaxed);
        Some(
            ordinals
                .iter()
                .map(|&i| (self.complete || i % 7 != 0).then(|| Scalar::from(i as i64)))
                .collect(),
        )
    }
    fn partition_plan(&self, i: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        // A single worker must retire each old map from both its local
        // stack and the shared frontier, even without any steal attempts.
        assert!(self.owner.strong_count() <= 6, "retained exhausted windows");
        self.built.fetch_add(1, Ordering::Relaxed);
        let (column, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([i as i64]).into_array());
        Ok(Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(VecFieldSource {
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
    let window = SubtreeRanking::WINDOW;
    for files in [false, true] {
        for count in [window * 10 + 3, 1_000_000_000] {
            let source = Arc::new_cyclic(|owner| RankedSource {
                owner: owner.clone(),
                count,
                dtype: dtype.clone(),
                positions: AtomicUsize::default(),
                complete: false,
                scored: AtomicUsize::default(),
                built: AtomicUsize::default(),
                files,
            });
            let input = Arc::new(Plan::Concat(crate::plan::PartitionSequence::OnDemand(
                source.clone(),
            )));
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let builder = Scan::builder_with_scheduler(
                input,
                ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
                scheduler.clone(),
                ScanOrder::Unordered,
            )?
            .with_subtree_ranking(SubtreeRanking::descending(col("x").bind(&dtype)?));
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
fn ranked_window_handoff_releases_the_only_expansion_permit() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let window = SubtreeRanking::WINDOW;
    let count = window * 2 + 3;
    let source = Arc::new_cyclic(|owner| RankedSource {
        owner: owner.clone(),
        count,
        dtype: dtype.clone(),
        positions: AtomicUsize::default(),
        complete: false,
        scored: AtomicUsize::default(),
        built: AtomicUsize::default(),
        files: false,
    });
    let first = Arc::new(Plan::Concat(crate::plan::PartitionSequence::OnDemand(
        source.clone(),
    )));
    let (column, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([-1_i64]).into_array());
    let second = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(VecFieldSource {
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
        ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
        Arc::new(IoScheduler::new(IoLimits::default(), None)),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .with_subtree_ranking(SubtreeRanking::descending(col("x").bind(&dtype)?))
    .with_expected_workers(2)
    .start();
    let mut worker = scan.worker();
    let mut peer = Some(scan.worker());
    let mut rows = Vec::new();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    // Both files are resident. No external completion can unblock a leaked expansion permit.
    for _ in 0..count * 10 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                rows.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
                if rows.len() == window {
                    worker = peer.take().unwrap();
                    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
                }
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => continue,
            ScanWorkerProgress::Done => {
                assert!(peer.is_none());
                assert_eq!(source.scored.load(Ordering::Relaxed), count);
                assert_eq!(source.built.load(Ordering::Relaxed), count);
                rows.sort_unstable();
                assert_eq!(rows, (-1..count as i64).collect::<Vec<_>>());
                assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
                assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
                return Ok(());
            }
        }
    }
    panic!("ranked scan stalled after {} rows", rows.len());
}

#[derive(Debug)]
struct ResidentRanks {
    bounds: ZoneBounds,
    facts: Arc<ZoneFacts>,
    probes: AtomicUsize,
}

impl ZoneSource for ResidentRanks {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.probes.fetch_add(zones.len(), Ordering::Relaxed);
        self.facts.zone_ranking_hints(req, &self.bounds, zones)
    }
}

#[test]
fn ranked_resident_zones_bound_startup_like_partition_ranking_hints() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let window = SubtreeRanking::WINDOW;
    for limited in [true, false] {
        let count = if limited { 4096 } else { 3 * window + 5 };
        for zoned in [false, true] {
            let source = Arc::new_cyclic(|owner| RankedSource {
                owner: owner.clone(),
                count,
                dtype: dtype.clone(),
                positions: AtomicUsize::default(),
                complete: true,
                scored: AtomicUsize::default(),
                built: AtomicUsize::default(),
                files: false,
            });
            let data = Arc::new(Plan::Concat(crate::plan::PartitionSequence::OnDemand(
                source.clone(),
            )));
            let bounds = ZoneBounds::Fixed {
                rows_per_zone: 1,
                row_count: count as u64,
            };
            let key = col("x").bind(&dtype)?;
            let zones = (0..count as i64)
                .map(|x| {
                    Some(ZoneStats {
                        min: Some(Scalar::from(x)),
                        max: Some(Scalar::from(x)),
                        null_count: Some(0),
                        nan_count: Some(0),
                        is_exact: true,
                    })
                })
                .collect();
            let evidence = Arc::new(ResidentRanks {
                facts: Arc::new(ZoneFacts::column(bounds.clone(), key.clone(), zones)?),
                bounds,
                probes: AtomicUsize::default(),
            });
            let input = if zoned {
                Arc::new(Plan::zoned(data, evidence.clone()))
            } else {
                data
            };
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let builder = Scan::builder_with_scheduler(
                input,
                ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
                scheduler.clone(),
                ScanOrder::Unordered,
            )?
            .with_subtree_ranking(SubtreeRanking::descending(key).with_min_zone_rows(1));
            let scan = if limited {
                builder.with_row_limit(1)
            } else {
                builder
            }
            .start();
            let rows = drain_scan_i64(&scan, &scheduler)?;
            let positions = source.positions.load(Ordering::Relaxed);
            let built = source.built.load(Ordering::Relaxed);
            let scored = source.scored.load(Ordering::Relaxed);
            let probes = evidence.probes.load(Ordering::Relaxed);
            if limited {
                eprintln!(
                    "zoned={zoned} first={rows:?} positions={positions} built={built} scored={scored} probes={probes}"
                );
                assert!(positions < window * 2, "{positions} positional lookups");
                assert!(built <= window);
                if zoned {
                    assert_eq!(scored, 0);
                    assert_eq!(probes, window);
                } else {
                    assert_eq!(scored, window);
                }
                assert_eq!(rows, [window as i64 - 1]);
            } else {
                let mut expected: Vec<_> = (0..count as i64).collect();
                for chunk in expected.chunks_mut(window) {
                    chunk.reverse();
                }
                assert_eq!(rows, expected, "zoned={zoned}");
            }
        }
    }
    Ok(())
}

#[test]
fn ranked_ragged_zones_preserve_sparse_physical_rows_across_windows() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let key = col("x").bind(&dtype)?;
    let mut count = 0_u64;
    let mut ranges = Vec::new();
    let mut zones = Vec::new();
    for i in 0..(4 * SubtreeRanking::WINDOW + 3) {
        let start = count;
        count += 1 + (i % 5) as u64;
        ranges.push(start..count);
        zones.push(Some(ZoneStats {
            min: Some(Scalar::from(start as i64)),
            max: Some(Scalar::from((count - 1) as i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }));
    }
    let bounds = ZoneBounds::Ragged(ranges.into());
    let (column, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter(0..count as i64).into_array());
    let data = Arc::new(Plan::Struct {
        row_count: count,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![column],
        }),
    });
    let zoned = Arc::new(Plan::zoned(
        data,
        Arc::new(ResidentRanks {
            facts: Arc::new(ZoneFacts::column(bounds.clone(), key.clone(), zones)?),
            bounds,
            probes: AtomicUsize::default(),
        }),
    ));
    // Entirely absent zones alternate with partially visible ones. Keep both
    // ends of the physical domain and occasional adjacent rows in a single zone.
    let visible = |i: &u64| i % 9 < 2 || *i == count - 1;
    let deleted = (0..count).filter(|i| !visible(i)).collect();
    let input = Arc::new(Plan::deleted(
        zoned,
        Arc::new(StaticDeleteSource(RowSet::from_indices(deleted).unwrap())),
    ));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        input,
        ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
        scheduler.clone(),
        ScanOrder::Unordered,
    )?
    .with_subtree_ranking(SubtreeRanking::descending(key).with_min_zone_rows(1))
    .start();
    let mut rows = drain_scan_i64(&scan, &scheduler)?;
    rows.sort_unstable();
    let expected: Vec<_> = (0..count).filter(visible).map(|i| i as i64).collect();
    assert_eq!(rows, expected);
    Ok(())
}

#[derive(Debug, Default)]
struct VirtualZones(AtomicUsize);

impl ZoneSource for VirtualZones {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 1,
            row_count: 1_000_000_000,
        }
    }

    fn zone_ranking_hints(
        &self,
        _: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.0.fetch_add(zones.len(), Ordering::Relaxed);
        Some(
            zones
                .iter()
                .map(|&i| Some(Scalar::from(i as i64)))
                .collect(),
        )
    }
}

#[test]
fn billion_indexed_positions_start_with_and_without_a_pending_threshold() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    for dynamic in [false, true] {
        let source = Arc::new_cyclic(|owner| RankedSource {
            owner: owner.clone(),
            count: 1_000_000_000,
            dtype: dtype.clone(),
            positions: AtomicUsize::default(),
            complete: true,
            scored: AtomicUsize::default(),
            built: AtomicUsize::default(),
            files: false,
        });
        let evidence = Arc::new(VirtualZones::default());
        let input = Arc::new(Plan::zoned(
            Plan::from_partition_source(source.clone()),
            evidence.clone(),
        ));
        let key = col("x").bind(&dtype)?;
        let predicate = dynamic
            .then(|| {
                DynamicExpression.try_new_bound_expr(
                    DynamicExpressionOptions::new(Arc::new(EvolvingDynamicSource {
                        generation: AtomicU64::new(0),
                        mode: Mutex::new(0),
                    })),
                    [key.clone()],
                )
            })
            .transpose()?;
        let request = ScanProgram::compile(
            &dtype,
            predicate,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scan = Scan::builder_with_scheduler(
            input,
            ScanRequest::from_program(Arc::new(request)),
            scheduler.clone(),
            ScanOrder::Unordered,
        )?
        .with_subtree_ranking(SubtreeRanking::descending(key).with_min_zone_rows(1))
        .with_row_limit(1)
        .start();
        assert_eq!(
            drain_scan_i64(&scan, &scheduler)?,
            [SubtreeRanking::WINDOW as i64 - 1]
        );
        assert_eq!(evidence.0.load(Ordering::Relaxed), SubtreeRanking::WINDOW);
        assert!(source.positions.load(Ordering::Relaxed) < SubtreeRanking::WINDOW * 2);
        assert_eq!(source.built.load(Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn subtree_ranking_bind_enables_zone_ranking_and_ranks_100_files_globally() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    // 1. Direct `SubtreeRanking::descending` defaults to `DEFAULT_MIN_ZONE_ROWS`, while
    //    `SubtreeRanking::bind` (from explicit `ZoneRankingHint`) enables fine-grained zones
    //    (e.g. 8K-row Vortex zones) via `min_zone_rows == 1`.
    let default_rank = SubtreeRanking::descending(col("x").bind(&dtype)?);
    assert_eq!(
        default_rank.min_zone_rows,
        SubtreeRanking::DEFAULT_MIN_ZONE_ROWS
    );
    let hint = crate::format::ZoneRankingHint {
        column: crate::plan::FieldOrdinal(0),
        descending: true,
        nulls_first: false,
    };
    let bound = SubtreeRanking::bind(&dtype, hint).expect("bound ranking");
    assert_eq!(bound.min_zone_rows, 1);

    // 2. A 100-file table must rank file 99 first instead of hiding files 64..100 behind WINDOW=64.
    let source = Arc::new_cyclic(|owner| RankedSource {
        owner: owner.clone(),
        count: 100,
        dtype: dtype.clone(),
        positions: AtomicUsize::default(),
        complete: true,
        scored: AtomicUsize::default(),
        built: AtomicUsize::default(),
        files: true,
    });
    let input = Arc::new(Plan::Concat(crate::plan::PartitionSequence::OnDemand(
        source,
    )));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let scan = Scan::builder_with_scheduler(
        input,
        ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
        scheduler.clone(),
        ScanOrder::Unordered,
    )?
    .with_subtree_ranking(bound)
    .with_row_limit(1)
    .start();
    assert_eq!(drain_scan_i64(&scan, &scheduler)?, [99]);
    Ok(())
}
