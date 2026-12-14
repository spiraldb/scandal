//! A dynamic update between claims must reach the physical index before
//! the format constructs the next child.

use vortex_mask::Mask;

use super::*;

const KEYS: [i64; 4] = [210, 100, 250, 300];

#[derive(Debug)]
struct UpdatingPartitions {
    dtype: DType,
    filter: Arc<EvolvingDynamicSource>,
    opened: Mutex<Vec<usize>>,
    children: [(Range<u64>, i64); 4],
    update_at: usize,
}

impl PartitionRowIndex for UpdatingPartitions {
    fn row_count(&self) -> u64 {
        KEYS.len() as u64 * 4
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        self.children[idx].0.clone()
    }
}

impl PartitionSource for UpdatingPartitions {
    fn partition_count(&self) -> usize {
        KEYS.len()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn partition_plan(&self, idx: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        self.opened.lock().push(idx);
        if idx == self.update_at {
            // Deterministic even if admission runs ahead of the first batch.
            *self.filter.mode.lock() = 1;
            self.filter.generation.store(1, Ordering::Release);
        }
        let (range, key) = &self.children[idx];
        let row_count = range.end - range.start;
        let (leaf, _, _, _) = TrackingLeaf::new(
            PrimitiveArray::from_iter(vec![*key; row_count as usize]).into_array(),
        );
        Ok(Arc::new(Plan::Struct {
            row_count,
            fields: Arc::new(VecFieldSource {
                dtype: self.dtype.clone(),
                cols: vec![leaf],
            }),
        }))
    }
}

/// Count full-vector proofs, falling through to the real stats evaluator.
#[derive(Debug)]
struct CountedZones {
    stats: FixedI64ZoneSource,
    filter: Arc<EvolvingDynamicSource>,
    evaluations: AtomicUsize,
}

impl CountedZones {
    fn new(filter: &Arc<EvolvingDynamicSource>, unknown: usize) -> Arc<Self> {
        let zones = KEYS
            .into_iter()
            .enumerate()
            .map(|(idx, key)| {
                (idx != unknown).then(|| ZoneStats {
                    min: Some(Scalar::from(key)),
                    max: Some(Scalar::from(key)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                })
            })
            .collect();
        Arc::new(Self {
            stats: FixedI64ZoneSource { zones },
            filter: Arc::clone(filter),
            evaluations: AtomicUsize::new(0),
        })
    }
}

impl ZoneSource for CountedZones {
    fn zone_bounds(&self) -> ZoneBounds {
        assert_eq!(self.filter.generation(), 0, "reloaded retained bounds");
        self.stats.zone_bounds()
    }

    fn try_cached_proof(&self, _: &BoundExpression, _: &ZoneBounds) -> Option<Mask> {
        if self.filter.generation() == 1 {
            self.evaluations.fetch_add(1, Ordering::Relaxed);
        }
        None
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        dtype: &'a DType,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        self.stats.bind_zone_stat(input, agg, dtype, io)
    }
}

#[test]
fn changed_retained_proof_skips_materialization_but_validates_seams() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    for invalid_seam in [false, true] {
        let source = Arc::new(UpdatingPartitions {
            dtype: dtype.clone(),
            filter: Arc::new(EvolvingDynamicSource {
                generation: AtomicU64::new(0),
                mode: Mutex::new(0),
            }),
            opened: Mutex::default(),
            children: [
                (0..4, KEYS[0]),
                (4..if invalid_seam { 7 } else { 8 }, KEYS[1]),
                (8..12, KEYS[2]),
                (12..16, KEYS[3]),
            ],
            update_at: 0,
        });
        // Only the outer zone source can eliminate child 1 and only the inner
        // zone source can eliminate child 3. Both are revisited for child 2.
        let outer = CountedZones::new(&source.filter, 3);
        let inner = CountedZones::new(&source.filter, 1);
        let plan = Arc::new(Plan::Zoned {
            data: Arc::new(Plan::Zoned {
                data: Plan::from_partition_source(source.clone()),
                zones: inner.clone(),
            }),
            zones: outer.clone(),
        });
        let predicate = DynamicExpression.try_new_bound_expr(
            DynamicExpressionOptions::new(source.filter.clone()),
            [col("k").bind(&dtype)?],
        )?;
        let program = ScanProgram::compile(
            &dtype,
            Some(predicate),
            ColMask::from_indices(vec![FieldId(0)]),
        )?
        .with_skip_unselective_dynamic(false);
        let scan = Scan::builder(
            plan,
            ScanRequest::from(Arc::new(program)),
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
        let result = collect_all_batches(&scan);
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        if invalid_seam {
            let Err(error) = result else {
                panic!("pruned across a malformed physical boundary");
            };
            assert!(error.to_string().contains("non-contiguous span"), "{error}");
            assert_eq!(*source.opened.lock(), [0]);
            continue;
        }
        let (batches, stats) = result?;
        assert_eq!(*source.opened.lock(), [0, 2]);
        assert_eq!(stats.dynamic_zones_pruned, 2);
        assert_eq!(outer.evaluations.load(Ordering::Relaxed), 1);
        assert_eq!(inner.evaluations.load(Ordering::Relaxed), 1);
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut output = Vec::new();
        for batch in batches {
            let fields = batch.execute::<StructArray>(&mut ctx)?;
            let keys = fields
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            output.extend_from_slice(keys.as_slice::<i64>());
        }
        assert_eq!(output, [210, 210, 210, 210, 250, 250, 250, 250]);
    }
    Ok(())
}

#[test]
fn reverse_update_rechecks_physical_spans_before_opening_uneven_children() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let source = Arc::new(UpdatingPartitions {
        dtype: dtype.clone(),
        filter: Arc::new(EvolvingDynamicSource {
            generation: AtomicU64::new(0),
            mode: Mutex::new(0),
        }),
        opened: Mutex::default(),

        children: [(0..4, 210), (4..8, 100), (8..15, 250), (15..16, 250)],
        update_at: 3,
    });
    // The tail shares an unknown zone with child 2. Tightening there must
    // skip physical rows 4..8, even though delivery runs backwards.
    let zones = CountedZones::new(&source.filter, 3);
    let plan = Arc::new(Plan::Zoned {
        data: Plan::from_partition_source(source.clone()),
        zones: zones.clone(),
    });
    let predicate = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(source.filter.clone()),
        [col("k").bind(&dtype)?],
    )?;

    let program = ScanProgram::compile_emit(
        Some(predicate),
        Emit::Project(test_row_idx_expr().bind(&dtype)?),
    )
    .with_skip_unselective_dynamic(false);
    let scan = Scan::builder(
        plan,
        ScanRequest::from(Arc::new(program)),
        ScanOrder::Reverse,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .with_row_idx_offset(1000)
    .start();
    let (batches, stats) = collect_all_batches(&scan)?;
    assert_eq!(*source.opened.lock(), [3, 2, 0]);
    assert_eq!(stats.dynamic_zones_pruned, 1);
    assert_eq!(zones.evaluations.load(Ordering::Relaxed), 1);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
        ids.extend_from_slice(array.as_slice::<u64>());
    }
    let expected: Vec<_> = (1008_u64..1016).rev().chain((1000..1004).rev()).collect();
    assert_eq!(ids, expected);
    Ok(())
}
