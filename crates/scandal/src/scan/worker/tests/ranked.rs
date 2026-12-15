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
    fn ranking_hint(&self, _: &MetadataRequest, _: usize) -> Option<Scalar> {
        self.summaries.fetch_add(1, Ordering::Relaxed);
        None
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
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
        let scan = Scan::builder_with_scheduler(
            input,
            ScanRequest::new(None, crate::plan::Emit::project_all(&dtype)),
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )?
        .with_subtree_ranking(
            SubtreeRanking::descending(col("x").bind(&dtype)?).with_min_zone_rows(1),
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
    for order in [ScanOrder::Unordered, ScanOrder::RowOrdered] {
        let input = Arc::new(Plan::Deleted {
            data: Plan::try_from_partitions(dtype.clone(), vec![source.clone()])?,
            deletes: Arc::new(StaticDeleteSource(RowSet::from_indices(vec![0, 2]))),
        });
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
                worker.complete(work.execute()?)?;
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
                assert!(positions < 128, "{positions} positional lookups");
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
    let input = Arc::new(Plan::Deleted {
        data: zoned,
        deletes: Arc::new(StaticDeleteSource(RowSet::from_indices(deleted))),
    });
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
        let request =
            ScanProgram::compile(&dtype, predicate, ColMask::from_indices(vec![FieldId(0)]))?;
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
        assert!(source.positions.load(Ordering::Relaxed) < 128);
        assert_eq!(source.built.load(Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn topk_pioneer_gates_peers_and_skips_pre_batch_lookahead_until_first_bound() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let key = col("x").bind(&dtype)?;
    let mut leaves = Vec::with_capacity(4);
    let mut decodes = Vec::with_capacity(4);
    for i in 0..4_i64 {
        let (leaf, _, decode_count, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([i, i, i, i]).into_array());
        decodes.push(decode_count);
        let st = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![leaf],
            }),
        });
        let zones = Arc::new(FixedI64ZoneSource {
            zones: vec![Some(ZoneStats {
                min: Some(Scalar::from(i)),
                max: Some(Scalar::from(i)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })],
        });
        leaves.push(Arc::new(Plan::zoned(st, zones)));
    }
    let input = Plan::from_partitions(dtype.clone(), leaves);
    let bound: Arc<parking_lot::Mutex<Option<vortex_array::scalar::ScalarValue>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let reader = Arc::clone(&bound);
    let predicate = crate::plan::dynamic(
        crate::plan::CompareOperator::Lt,
        move || reader.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("x"),
    )
    .bind(&dtype)?;
    let request = ScanProgram::compile(
        &dtype,
        Some(predicate),
        ColMask::from_indices(vec![FieldId(0)]),
    )?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        input,
        ScanRequest::from_program(Arc::new(request)),
        scheduler,
        ScanOrder::Unordered,
    )?
    .with_subtree_ranking(SubtreeRanking::descending(key).with_min_zone_rows(1))
    .with_expected_workers(4)
    .start();

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();
    let mut w2 = scan.worker();
    let mut w3 = scan.worker();

    // Worker 0 claims the pioneer slot and emits the highest-ranked partition
    // without staging pre-batch lookahead for a second partition.
    let mut batch0 = None;
    for _ in 0..8 {
        match w0.step_inline()? {
            ScanWorkerProgress::Batch(arr) => {
                batch0 = Some(arr);
                break;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => continue,
            ScanWorkerProgress::Compute(_) | ScanWorkerProgress::Done => {
                unreachable!("unexpected inline progress on pioneer")
            }
        }
    }
    assert!(batch0.is_some(), "pioneer must emit batch 0");
    assert_eq!(
        decodes
            .iter()
            .map(|d| d.load(Ordering::Relaxed))
            .sum::<usize>(),
        1,
        "pioneer must decode only 1 partition before returning batch 0"
    );

    // Once batch 0 is emitted, the gate releases and peers prune against the new bound.
    *bound.lock() = Some(vortex_array::scalar::ScalarValue::from(0_i64));
    for w in [&mut w1, &mut w2, &mut w3, &mut w0] {
        while !matches!(w.step_inline()?, ScanWorkerProgress::Done) {}
    }
    assert_eq!(
        decodes
            .iter()
            .map(|d| d.load(Ordering::Relaxed))
            .sum::<usize>(),
        1,
        "remaining partitions must be pruned by the updated Top-K bound"
    );
    Ok(())
}

#[test]
fn topk_pioneer_gate_blocks_peers_while_pioneer_is_active_and_recovers_on_drop() -> VortexResult<()>
{
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let source = Arc::new_cyclic(|owner| RankedSource {
        owner: owner.clone(),
        count: 4,
        dtype: dtype.clone(),
        positions: AtomicUsize::default(),
        complete: true,
        scored: AtomicUsize::default(),
        built: AtomicUsize::default(),
        files: false,
    });
    let input = Arc::new(Plan::zoned(
        Plan::from_partition_source(source.clone()),
        Arc::new(VirtualZones::default()),
    ));
    let key = col("x").bind(&dtype)?;
    let predicate = crate::plan::dynamic(
        crate::plan::CompareOperator::Gt,
        || None,
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("x"),
    )
    .bind(&dtype)?;
    let request = ScanProgram::compile(
        &dtype,
        Some(predicate),
        ColMask::from_indices(vec![FieldId(0)]),
    )?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        input,
        ScanRequest::from_program(Arc::new(request)),
        scheduler,
        ScanOrder::Unordered,
    )?
    .with_subtree_ranking(SubtreeRanking::descending(key).with_min_zone_rows(1))
    .with_expected_workers(2)
    .start();

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();

    // w0 claims pioneer via step() (holding ReadyCompute without emitting batch 0 yet).
    let step0 = w0.step()?;
    assert!(matches!(step0, ScanWorkerProgress::Compute(_)));
    assert!(matches!(w1.step_inline()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(source.built.load(Ordering::Relaxed), 0);

    // Complete w0's compute so it doesn't fail on drop, then drop w0 before polling for Batch.
    if let ScanWorkerProgress::Compute(work) = step0 {
        w0.complete(work.execute()?)?;
    }
    drop(w0);
    let mut w1_emitted = false;
    for _ in 0..8 {
        if matches!(w1.step_inline()?, ScanWorkerProgress::Batch(_)) {
            w1_emitted = true;
            break;
        }
    }
    assert!(w1_emitted, "peer must proceed after w0 drops");
    Ok(())
}

#[test]
fn topk_pioneer_gate_parks_peer_when_pioneer_holds_ready_deque_task() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let mut parts = Vec::with_capacity(2);
    for i in 0..2_i64 {
        let (leaf, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([i]).into_array());
        let st = Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![leaf],
            }),
        });
        parts.push(Arc::new(Plan::zoned(st, Arc::new(VirtualZones::default()))));
    }
    let input = Plan::from_partitions(dtype.clone(), parts);
    let key = col("x").bind(&dtype)?;
    let predicate = crate::plan::dynamic(
        crate::plan::CompareOperator::Gt,
        || None,
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("x"),
    )
    .bind(&dtype)?;
    let request = ScanProgram::compile(
        &dtype,
        Some(predicate),
        ColMask::from_indices(vec![FieldId(0)]),
    )?;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        input,
        ScanRequest::from_program(Arc::new(request)),
        scheduler,
        ScanOrder::Unordered,
    )?
    .with_subtree_ranking(SubtreeRanking::descending(key).with_min_zone_rows(1))
    .with_expected_workers(2)
    .start();

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();

    // w0 claims pioneer and stages ready work into its deque (frontier exhausted,
    // steal_pool has ready work). w1 must park in Blocked rather than spinning
    // on ready_peer or returning premature Done.
    let step0 = w0.step()?;
    assert!(matches!(step0, ScanWorkerProgress::Compute(_)));
    assert!(
        matches!(w1.step_inline()?, ScanWorkerProgress::Blocked(_)),
        "peer must park in Blocked rather than spinning on ready_peer or returning premature Done"
    );
    if let ScanWorkerProgress::Compute(work) = step0 {
        w0.complete(work.execute()?)?;
    }
    Ok(())
}
