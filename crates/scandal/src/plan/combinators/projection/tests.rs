use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use vortex_array::dtype::Nullability::{NonNullable, Nullable};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::format::SubtreeDemand;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    ConstantEvidenceSource, ConstantLeaf, FieldMask, FieldOrdinal, FieldPath, FieldSource,
    PartitionRowIndex, PartitionSource, Plan, ReadPreview, RowSet, ShareId, col, eq, lit,
};

use super::SchemaProjection;

fn schema<const N: usize>(fields: [(&'static str, DType); N]) -> DType {
    DType::Struct(fields.into_iter().collect(), NonNullable)
}

#[test]
fn validates_unread_fields_and_rejects_lossy_conversions() {
    let table = schema([("required", DType::Primitive(PType::I32, NonNullable))]);
    assert!(SchemaProjection::try_new(&table, &table).unwrap().is_none());
    for physical in [
        schema([]),
        schema([
            ("required", DType::Primitive(PType::I32, NonNullable)),
            ("required", DType::Primitive(PType::I32, NonNullable)),
        ]),
        schema([("required", DType::Primitive(PType::I32, Nullable))]),
        schema([("required", DType::Primitive(PType::U32, NonNullable))]),
        schema([("required", DType::Primitive(PType::I64, NonNullable))]),
        schema([("required", DType::Primitive(PType::F32, NonNullable))]),
        table.as_nullable(),
    ] {
        assert!(SchemaProjection::try_new(&table, &physical).is_err());
    }
}

#[derive(Debug)]
struct File {
    dtype: DType,
    opened: AtomicUsize,
}

impl PartitionSource for File {
    fn partition_count(&self) -> usize {
        2
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn partition_plan(
        &self,
        idx: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        if idx == 1 {
            let demand = demand.unwrap();
            let masks = demand.field_masks();
            assert!(masks.contains(&subfield()));
            for name in ["key", "flag"] {
                assert!(masks.contains(&FieldMask::Prefix(FieldPath::from_name(name))));
            }
            assert!(!masks.contains(&FieldMask::Prefix(FieldPath::from_name("added"))));
            assert!(!masks.contains(&FieldMask::All));
            assert!(demand.has_opaque_filters());
            assert!(!demand.compaction_allowed());
            assert_eq!(
                demand.row_predicates()[0].expression,
                eq(col("flag"), lit(true)).bind(&self.dtype)?
            );
            assert_eq!(demand.output(), &crate::plan::SubtreeOutput::Inputs);
        }
        self.opened.fetch_add(1, Ordering::Relaxed);
        let data = Arc::new(Plan::Struct {
            row_count: if idx == 0 { 3 } else { 4 },
            fields: Arc::new(Columns(self.dtype.clone())),
        });
        Ok(ConstantEvidenceSource::wrap(data, []))
    }
}

impl PartitionRowIndex for File {
    fn row_count(&self) -> u64 {
        8
    }

    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        if idx == 0 { 0..4 } else { 4..8 }
    }
}

#[derive(Debug)]
struct Columns(DType);

impl FieldSource for Columns {
    fn dtype(&self) -> &DType {
        &self.0
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        assert_eq!(field, FieldOrdinal(1));
        assert_eq!(row_count, 4);
        assert_eq!(rows, &RowSet::from_range(1..3));
        Some(ReadPreview::Estimate(Vec::new()))
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        assert_eq!(
            masks,
            &[subfield(), FieldMask::Exact(FieldPath::from_name("key"))]
        );
        let codes = ConstantLeaf::null(DType::Primitive(PType::U8, Nullable), 4).into_plan();
        let values = ConstantLeaf::new(Scalar::from(5_i32), 1).into_plan();
        let key = Arc::new(Plan::dict(codes, values, ShareId(7)));
        let nested = ConstantLeaf::null(schema([("x", DType::Bool(Nullable))]), 4).into_plan();
        Ok(vec![(1, key), (2, nested)])
    }
}

fn subfield() -> FieldMask {
    FieldMask::Prefix(FieldPath::from_name("pair").push("x"))
}

#[test]
fn adapts_only_requested_partitions_and_preserves_projected_subfields() -> VortexResult<()> {
    let pair = schema([("x", DType::Bool(Nullable)), ("y", DType::Bool(Nullable))]).as_nullable();
    let physical = schema([
        ("flag", DType::Bool(NonNullable)),
        ("key", DType::Primitive(PType::I32, Nullable)),
        ("pair", pair.clone()),
    ]);
    let table = schema([
        ("pair", pair),
        ("added", DType::Utf8(Nullable)),
        ("key", DType::Primitive(PType::I64, Nullable)),
        ("flag", DType::Bool(NonNullable)),
    ]);
    let projection = SchemaProjection::try_new(&table, &physical)?.unwrap();
    assert_eq!(
        projection
            .field_mapping(FieldOrdinal(2))
            .and_then(|m| m.physical_input()),
        Some(FieldOrdinal(1))
    );
    assert_eq!(
        projection
            .field_mapping(FieldOrdinal(1))
            .and_then(|m| m.physical_input()),
        None
    );
    let file = Arc::new(File {
        dtype: physical,
        opened: AtomicUsize::new(0),
    });
    let projected = projection.apply(&Plan::from_partition_source(file.clone()))?;
    assert_eq!(file.opened.load(Ordering::Relaxed), 0);
    let Plan::Concat(sequence) = projected.as_ref() else {
        panic!()
    };
    let masks = [
        subfield(),
        FieldMask::Prefix(FieldPath::from_name("added")),
        FieldMask::Prefix(FieldPath::from_name("key")),
        FieldMask::Prefix(FieldPath::from_name("flag")),
    ];
    let filter =
        vortex_expr::and(eq(col("flag"), lit(true)), eq(col("key"), lit(1_i64))).bind(&table)?;
    let request = ScanRequest::project_masks(&table, Some(filter), &masks)?;
    let demand = request
        .for_expansion(crate::compile::EvidenceEvaluator::default_session())
        .for_window(&table)
        .demand_for(&table);
    let partition = sequence.partition_plan(1, Some(&demand))?;
    assert_eq!(file.opened.load(Ordering::Relaxed), 1);
    assert_eq!(partition.dtype(), &table);
    let Plan::Zoned { data, zones } = partition.as_ref() else {
        panic!("expected ProjectedZoneSource to preserve Plan::Zoned")
    };
    assert!(zones.partition(data).is_some());
    let Plan::Struct { fields, .. } = data.as_ref() else {
        panic!()
    };
    let rows = RowSet::from_range(1..3);
    assert!(matches!(
        fields.preview_reads(FieldOrdinal(2), 4, &rows),
        Some(ReadPreview::Estimate(_))
    ));
    assert!(matches!(
        fields.preview_reads(FieldOrdinal(1), 4, &rows),
        Some(ReadPreview::Exact(reads)) if reads.is_empty()
    ));
    assert!(fields.preview_reads(FieldOrdinal(2), 3, &rows).is_none());
    let plans = fields.field_plans(&[
        subfield(),
        FieldMask::Exact(FieldPath::from_name("added")),
        FieldMask::Exact(FieldPath::from_name("key")),
    ])?;
    assert_eq!(
        plans[0].1.dtype(),
        &schema([("x", DType::Bool(Nullable))]).as_nullable()
    );
    assert_eq!(plans[1].1.dtype(), &DType::Utf8(Nullable));
    assert_eq!(plans[1].1.row_domain().estimated_rows(), 4);
    let Plan::Dict { codes, values, .. } = plans[2].1.as_ref() else {
        panic!()
    };
    assert_eq!(codes.row_domain().estimated_rows(), 4);
    assert_eq!(values.row_domain().estimated_rows(), 1);
    assert_eq!(values.dtype(), &DType::Primitive(PType::I64, Nullable));
    assert!(sequence.partition_plan(0, None).is_err());
    Ok(())
}

#[test]
fn swapped_ids_translate_demand_without_reusing_same_named_proofs() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let target = crate::plan::SchemaEvolution::from_fields(
        vec![
            crate::plan::TargetField::new("a", dtype.clone()).with_field_id(1),
            crate::plan::TargetField::new("b", dtype).with_field_id(2),
        ],
        NonNullable,
    );
    let table = target.table_dtype();
    let projection = SchemaProjection::resolve(&target, table, Some(&[Some(2), Some(1)]))?.unwrap();
    let filter = eq(col("a"), lit(17_i64)).bind(table)?;
    let request = ScanRequest::project_masks(
        table,
        Some(filter),
        &[FieldMask::Exact(FieldPath::from_name("a"))],
    )?;
    let demand = request
        .for_expansion(crate::compile::EvidenceEvaluator::default_session())
        .for_window(table)
        .demand_for(table);
    let inputs = projection.input_demand(&demand, true);
    assert!(!demand.row_predicates().is_empty());
    assert_eq!(inputs.row_predicates().len(), 1);
    assert_eq!(
        inputs.row_predicates()[0].expression,
        eq(col("b"), lit(17_i64)).bind(table)?
    );
    assert_eq!(
        inputs.field_masks(),
        &[FieldMask::Exact(FieldPath::from_name("b"))]
    );
    Ok(())
}

#[test]
fn remap_field_source_field_zones_scalar_root_and_forwards() -> VortexResult<()> {
    use vortex_array::ExecutionCtx;

    use crate::compile::{EvidenceEvaluator, ScanProgram};
    use crate::plan::{BoundExpression, FieldMapping, FileDefault, LeafNode, RemapFieldSource};

    #[derive(Debug)]
    struct BaseFields {
        dtype: DType,
    }

    impl FieldSource for BaseFields {
        fn file_row_offset(&self) -> Option<u64> {
            Some(500)
        }

        fn flat_field_leaf(&self, field: FieldOrdinal) -> VortexResult<Option<Arc<dyn LeafNode>>> {
            let dt = self
                .dtype
                .as_struct_fields_opt()
                .unwrap()
                .field_by_index(field.0)
                .unwrap();
            Ok(Some(Arc::new(ConstantLeaf::null(dt.as_nullable(), 6))))
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn field_plans(&self, _masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            Ok(Vec::new())
        }
    }

    let i32_nn = DType::Primitive(PType::I32, NonNullable);
    let i64_nn = DType::Primitive(PType::I64, NonNullable);
    let physical = schema([("keep", i64_nn.clone()), ("widen", i32_nn)]);
    let table = schema([
        ("const_col", i64_nn.clone()),
        ("default_const", i64_nn.clone()),
        ("keep", i64_nn.clone()),
        ("widen", i64_nn.clone()),
        ("row_id", i64_nn.clone()),
    ]);
    let remapped = Arc::new(RemapFieldSource::new(
        Arc::new(BaseFields { dtype: physical }),
        6,
        table.clone(),
        vec![
            FieldMapping::Constant(Scalar::from(42_i64)),
            FieldMapping::FileDefault {
                source: None,
                default: FileDefault::Constant(7),
            },
            FieldMapping::Physical(FieldOrdinal(0)),
            FieldMapping::Physical(FieldOrdinal(1)),
            FieldMapping::RowId { base_row_id: 10 },
        ],
    )?);

    // file_row_offset and flat_field_leaf forwards
    assert_eq!(remapped.file_row_offset(), Some(500));
    assert!(remapped.flat_field_leaf(FieldOrdinal(2))?.is_some()); // unchanged Physical
    assert!(remapped.flat_field_leaf(FieldOrdinal(3))?.is_none()); // widened Physical
    assert!(remapped.flat_field_leaf(FieldOrdinal(0))?.is_none()); // Constant
    assert!(remapped.flat_field_leaf(FieldOrdinal(1))?.is_none()); // FileDefault
    assert!(remapped.flat_field_leaf(FieldOrdinal(4))?.is_none()); // RowId

    // field_zones scalar-root contract for Constant and sourceless FileDefault::Constant
    for (col_name, expected) in [("const_col", 42_i64), ("default_const", 7_i64)] {
        let col_expr = col(col_name).bind(&table)?;
        let zones = remapped
            .field_zones(&col_expr, 6)
            .expect("constant column must expose scalar-root ZoneSource");
        let root = BoundExpression::new_root(i64_nn.clone());
        let facts = zones
            .resident_zone_facts(Some(&root))?
            .expect("scalar-root query must succeed");
        assert!(facts.describes(&root));
        assert!(zones.resident_zone_facts(Some(&col_expr))?.is_none());

        // Windowing preserves scalar-root contract with adjusted row count
        let win = zones
            .window(1..4)
            .expect("constant zone source windows cleanly");
        assert!(win.zone_bounds().covers(3));
        assert!(win.resident_zone_facts(Some(&root))?.is_some());

        // End-to-end FieldProofs evaluation (the real caller of field_zones)
        let plan = Arc::new(Plan::Struct {
            row_count: 6,
            fields: Arc::clone(&remapped) as Arc<dyn FieldSource>,
        });
        let session = EvidenceEvaluator::default_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let falsify_prog = ScanProgram::project_all(
            &table,
            Some(eq(col(col_name), lit(expected + 1)).bind(&table)?),
        );
        let falsify_proof = falsify_prog.conjuncts()[0].falsify_proof.as_ref().unwrap();
        let proof = plan
            .field_proofs()
            .evaluate(falsify_proof, &mut ctx)?
            .expect("FieldProofs must evaluate constant column");
        assert_eq!(proof.rows(), RowSet::from_range(0..6));
    }
    Ok(())
}

#[test]
fn projected_index_rebinds_renamed_reordered_and_supports_prepare_and_double_projection()
-> VortexResult<()> {
    use futures::FutureExt as _;
    use futures::future::BoxFuture;
    use vortex_error::vortex_err;

    use crate::compile::{CompiledConjunct, ScanProgram};
    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{
        BoundExpression, EvidenceCost, IndexEvidence, IoContext, PreparedIndex, SchemaEvolution,
        SecondaryIndex, TargetField,
    };

    #[derive(Debug)]
    struct PhysicalIndex {
        physical: DType,
        expected_eval: BoundExpression,
        hits: RowSet,
    }

    #[derive(Debug)]
    struct FixedPrepared(RowSet);

    impl PreparedIndex for FixedPrepared {
        fn eval<'a>(
            &'a self,
            _rows: Range<u64>,
            _io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
            let hits = self.0.clone();
            Box::pin(async move { Ok(IndexEvidence::Candidates(hits)) })
        }
    }

    impl SecondaryIndex for PhysicalIndex {
        fn has_membership_index(&self, column: FieldOrdinal) -> bool {
            column == FieldOrdinal(1)
        }

        fn supports_projected_index(&self) -> bool {
            true
        }

        fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
            assert_eq!(predicate, &self.expected_eval);
            Some(EvidenceCost::InMemory)
        }

        fn eval_index<'a>(
            &'a self,
            predicate: &'a BoundExpression,
            _rows: Range<u64>,
            _io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
            assert_eq!(predicate, &self.expected_eval);
            let hits = self.hits.clone();
            Box::pin(async move { Ok(IndexEvidence::Candidates(hits)) })
        }

        fn prepare_index(
            &self,
            conjunct: &CompiledConjunct,
        ) -> Option<(EvidenceCost, Box<dyn PreparedIndex>)> {
            assert_eq!(conjunct.eval, self.expected_eval);
            assert_eq!(
                conjunct.single_col_expr.as_ref().map(|(c, _)| *c),
                Some(FieldOrdinal(1))
            );
            assert!(
                conjunct
                    .filter_cols
                    .contains_field(FieldOrdinal(1), &self.physical)
            );
            Some((
                EvidenceCost::InMemory,
                Box::new(FixedPrepared(self.hits.clone())),
            ))
        }
    }

    let i32_nn = DType::Primitive(PType::I32, NonNullable);
    let i64_nn = DType::Primitive(PType::I64, NonNullable);
    let physical = schema([("widen_src", i32_nn), ("old_id", i64_nn.clone())]);
    let evo1 = SchemaEvolution::from_fields(
        vec![
            TargetField::new("new_id", i64_nn.clone()).with_field_id(2),
            TargetField::new("widen_src", i64_nn.clone()).with_field_id(1),
            TargetField::new("added", i64_nn.clone()).with_initial_default(Scalar::from(9_i64)),
        ],
        NonNullable,
    );
    let proj1 = SchemaProjection::resolve(&evo1, &physical, Some(&[Some(1), Some(2)]))?.unwrap();
    let table1 = evo1.table_dtype().clone();

    let expected_phys_eval = eq(col("old_id"), lit(77_i64)).bind(&physical)?;
    let hits = RowSet::from_indices(vec![1, 3]).unwrap();
    let base_plan = Arc::new(Plan::indexed(
        Arc::new(Plan::Empty {
            dtype: physical.clone(),
        }),
        Arc::new(PhysicalIndex {
            physical: physical.clone(),
            expected_eval: expected_phys_eval,
            hits: hits.clone(),
        }),
    ));

    let projected1 = proj1.apply(&base_plan)?;
    let Plan::Indexed {
        data: d1,
        index: idx1,
    } = projected1.as_ref()
    else {
        panic!("expected Plan::Indexed after first projection");
    };
    let idx1 = idx1
        .source(d1)
        .ok_or_else(|| vortex_err!("unbound index"))?;
    assert!(idx1.supports_projected_index());
    assert!(idx1.has_membership_index(FieldOrdinal(0)));
    assert!(!idx1.has_membership_index(FieldOrdinal(1)));
    assert!(!idx1.has_membership_index(FieldOrdinal(2)));

    let table1_pred = eq(col("new_id"), lit(77_i64)).bind(&table1)?;
    assert_eq!(idx1.index_cost(&table1_pred), Some(EvidenceCost::InMemory));

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let ev = idx1
        .eval_index(&table1_pred, 0..5, &mut io)
        .now_or_never()
        .unwrap()?;
    assert_eq!(ev, IndexEvidence::Candidates(hits.clone()));

    let prog1 = ScanProgram::project_all(&table1, Some(table1_pred));
    let (cost, prepared) = idx1
        .prepare_index(&prog1.conjuncts()[0])
        .expect("prepare_index must succeed for renamed unchanged column");
    assert_eq!(cost, EvidenceCost::InMemory);
    let prep_ev = prepared.eval(0..5, &mut io).now_or_never().unwrap()?;
    assert_eq!(prep_ev, IndexEvidence::Candidates(hits.clone()));

    // Widened and constant predicates are cleanly declined.
    let widened_pred = eq(col("widen_src"), lit(77_i64)).bind(&table1)?;
    let const_pred = eq(col("added"), lit(9_i64)).bind(&table1)?;
    assert!(idx1.index_cost(&widened_pred).is_none());
    assert!(idx1.index_cost(&const_pred).is_none());
    let widened_prog = ScanProgram::project_all(&table1, Some(widened_pred));
    assert!(idx1.prepare_index(&widened_prog.conjuncts()[0]).is_none());

    // Double projection retains ProjectedIndex and double-rebinds renamed column!
    let evo2 = SchemaEvolution::from_fields(
        vec![
            TargetField::new("added", i64_nn.clone()).with_field_id(3),
            TargetField::new("final_id", i64_nn.clone()).with_field_id(2),
        ],
        NonNullable,
    );
    let proj2 =
        SchemaProjection::resolve(&evo2, &table1, Some(&[Some(2), Some(1), Some(3)]))?.unwrap();
    let table2 = evo2.table_dtype().clone();
    let projected2 = proj2.apply(&projected1)?;
    let Plan::Indexed {
        data: d2,
        index: idx2,
    } = projected2.as_ref()
    else {
        panic!("expected Plan::Indexed to survive double projection");
    };
    let idx2 = idx2.source(d2).unwrap();
    let table2_pred = eq(col("final_id"), lit(77_i64)).bind(&table2)?;
    let prog2 = ScanProgram::project_all(&table2, Some(table2_pred.clone()));
    assert_eq!(idx2.index_cost(&table2_pred), Some(EvidenceCost::InMemory));
    let (_, prepared2) = idx2
        .prepare_index(&prog2.conjuncts()[0])
        .expect("double-projected prepare_index must succeed");
    assert_eq!(
        prepared2.eval(0..5, &mut io).now_or_never().unwrap()?,
        IndexEvidence::Candidates(hits)
    );
    Ok(())
}

#[test]
fn projected_zone_source_preserves_zones_for_unchanged_and_constant_columns() -> VortexResult<()> {
    use futures::FutureExt as _;
    use vortex_array::ExecutionCtx;
    use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};

    use crate::compile::evidence::{ZoneFacts, ZoneTable};
    use crate::compile::{EvidenceEvaluator, ZoneStats};
    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{
        AggRequest, BoundExpression, BoundFieldExt, ColumnSelection, EvidenceCost, IoContext,
        MetadataRequest, SchemaEvolution, TargetField, ValueBound, ZoneBounds, ZoneSelection,
        ZoneSource, ZoneStatRequest,
    };

    #[derive(Debug)]
    struct DummyTable(Arc<[Option<ZoneStats>]>);

    impl ZoneTable for DummyTable {
        fn zones(&self) -> usize {
            self.0.len()
        }
        fn stats(&self, _ctx: &mut ExecutionCtx) -> VortexResult<Arc<[Option<ZoneStats>]>> {
            Ok(Arc::clone(&self.0))
        }
    }

    #[derive(Debug)]
    struct TwoZoneSource {
        dtype: DType,
        bounds: ZoneBounds,
        col0_stats: Arc<[Option<ZoneStats>]>,
    }

    impl ZoneSource for TwoZoneSource {
        fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
            Some(Arc::new(Self {
                dtype: self.dtype.clone(),
                bounds: self.bounds.clone(),
                col0_stats: Arc::clone(&self.col0_stats),
            }))
        }
        fn known_zone_bounds(&self) -> Option<ZoneBounds> {
            Some(self.bounds.clone())
        }
        fn zone_bounds(&self) -> ZoneBounds {
            self.bounds.clone()
        }
        fn window(&self, rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
            let input = FieldOrdinal(0).bind_input(&self.dtype).ok()?;
            let facts =
                ZoneFacts::shared_column(self.bounds.clone(), input, Arc::clone(&self.col0_stats))
                    .ok()?;
            Some(Arc::new(facts.window(&rows)))
        }
        fn resident_zone_facts(
            &self,
            input: Option<&BoundExpression>,
        ) -> VortexResult<Option<Arc<ZoneFacts>>> {
            let Some(input) = input else {
                return Ok(Some(Arc::new(ZoneFacts::rows(self.bounds.clone()))));
            };
            if input.physical_field(&self.dtype) == Some(FieldOrdinal(0)) {
                return Ok(Some(Arc::new(ZoneFacts::shared_column(
                    self.bounds.clone(),
                    input.clone(),
                    Arc::clone(&self.col0_stats),
                )?)));
            }
            Ok(None)
        }
        fn resident_zone_table(
            &self,
            input: &BoundExpression,
        ) -> VortexResult<Option<Arc<dyn ZoneTable>>> {
            if input.physical_field(&self.dtype) == Some(FieldOrdinal(0)) {
                return Ok(Some(Arc::new(DummyTable(Arc::clone(&self.col0_stats)))));
            }
            Ok(None)
        }
        fn zone_ranking_hints(
            &self,
            req: &MetadataRequest,
            zones: &[usize],
        ) -> Option<Vec<Option<Scalar>>> {
            let input = FieldOrdinal(0).bind_input(&self.dtype).ok()?;
            let facts =
                ZoneFacts::shared_column(self.bounds.clone(), input, Arc::clone(&self.col0_stats))
                    .ok()?;
            facts.zone_ranking_hints(req, &self.bounds, zones)
        }
        fn zone_stat_cost_for(&self, columns: &ColumnSelection) -> Option<EvidenceCost> {
            if columns.contains_field(FieldOrdinal(0), &self.dtype) {
                Some(EvidenceCost::RequiresIo {
                    estimated_bytes: 128,
                })
            } else {
                None
            }
        }
    }

    let i32_nn = DType::Primitive(PType::I32, NonNullable);
    let i64_nn = DType::Primitive(PType::I64, NonNullable);
    let physical = schema([("old_a", i64_nn.clone()), ("widen", i32_nn)]);
    let evo = SchemaEvolution::from_fields(
        vec![
            TargetField::new("widen", i64_nn.clone()).with_field_id(2),
            TargetField::new("tag", DType::Utf8(NonNullable))
                .with_initial_default(Scalar::utf8("US", NonNullable)),
            TargetField::new("new_a", i64_nn.clone()).with_field_id(1),
        ],
        NonNullable,
    );
    let proj = SchemaProjection::resolve(&evo, &physical, Some(&[Some(1), Some(2)]))?.unwrap();
    let table = evo.table_dtype().clone();

    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 4,
        row_count: 8,
    };
    let stats: Arc<[Option<ZoneStats>]> = Arc::from([
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(30_i64)),
            max: Some(Scalar::from(40_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ]);
    let phys_zoned = Arc::new(Plan::zoned(
        Arc::new(Plan::Empty {
            dtype: physical.clone(),
        }),
        Arc::new(TwoZoneSource {
            dtype: physical,
            bounds,
            col0_stats: stats,
        }),
    ));

    let projected = proj.apply(&phys_zoned)?;
    let Plan::Zoned { data, zones } = projected.as_ref() else {
        panic!("SchemaProjection::apply must preserve Plan::Zoned");
    };
    let source = zones
        .partition(data)
        .expect("ZoneBinding must match projected data");

    // 1. resident_zone_facts + resident_zone_table
    let new_a = col("new_a").bind(&table)?;
    let tag = col("tag").bind(&table)?;
    let widen = col("widen").bind(&table)?;
    assert!(source.resident_zone_facts(None)?.is_some());
    assert!(
        source
            .resident_zone_facts(Some(&new_a))?
            .unwrap()
            .describes(&new_a)
    );
    assert!(
        source
            .resident_zone_facts(Some(&tag))?
            .unwrap()
            .describes(&tag)
    );
    assert!(source.resident_zone_facts(Some(&widen))?.is_none());
    assert!(source.resident_zone_table(&new_a)?.is_some());
    assert!(source.resident_zone_table(&widen)?.is_none());

    // 2. zone_ranking_hints for renamed unchanged column and constant column
    let bound_new_a =
        MetadataRequest::Bound(ValueBound::top_field(&table, FieldOrdinal(2), false)?);
    assert_eq!(
        source.zone_ranking_hints(&bound_new_a, &[0, 1]),
        Some(vec![
            Some(Scalar::primitive(10_i64, Nullable)),
            Some(Scalar::primitive(30_i64, Nullable)),
        ])
    );
    let bound_tag = MetadataRequest::Bound(ValueBound::top_field(&table, FieldOrdinal(1), false)?);
    assert_eq!(
        source.zone_ranking_hints(&bound_tag, &[0, 1]),
        Some(vec![
            Some(Scalar::utf8("US", Nullable)),
            Some(Scalar::utf8("US", Nullable)),
        ])
    );
    let bound_widen =
        MetadataRequest::Bound(ValueBound::top_field(&table, FieldOrdinal(0), false)?);
    assert!(source.zone_ranking_hints(&bound_widen, &[0, 1]).is_none());

    // 3. zone_stat_cost_for
    assert_eq!(
        source.zone_stat_cost_for(&ColumnSelection::from_indices(vec![FieldOrdinal(1)])),
        Some(EvidenceCost::InMemory)
    );
    assert_eq!(
        source.zone_stat_cost_for(&ColumnSelection::from_indices(vec![FieldOrdinal(2)])),
        Some(EvidenceCost::RequiresIo {
            estimated_bytes: 128,
        })
    );
    assert_eq!(
        source.zone_stat_cost_for(&ColumnSelection::from_indices(vec![FieldOrdinal(0)])),
        None
    );

    // 4. bind_zone_stats + eval_aggregates + resident_aggregates
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let min_fn = Min.bind(NumericalAggregateOpts::default());
    let max_fn = Max.bind(NumericalAggregateOpts::default());
    let i64_n = DType::Primitive(PType::I64, Nullable);
    let utf8_n = DType::Utf8(Nullable);
    let bound_arrays = source
        .bind_zone_stats(
            &[
                ZoneStatRequest {
                    input: &new_a,
                    agg: &min_fn,
                    stat_dtype: &i64_n,
                },
                ZoneStatRequest {
                    input: &tag,
                    agg: &max_fn,
                    stat_dtype: &utf8_n,
                },
                ZoneStatRequest {
                    input: &widen,
                    agg: &min_fn,
                    stat_dtype: &i64_n,
                },
            ],
            &mut io,
        )
        .now_or_never()
        .unwrap()?;
    assert!(bound_arrays[0].is_some());
    assert!(bound_arrays[1].is_some());
    assert!(bound_arrays[2].is_none());

    let live = ZoneSelection::all(2);
    let agg_reqs = vec![
        AggRequest::row_count(),
        AggRequest::top_field(&table, FieldOrdinal(2), min_fn.clone())?,
        AggRequest::top_field(&table, FieldOrdinal(1), max_fn)?,
        AggRequest::top_field(&table, FieldOrdinal(0), min_fn)?,
    ];
    let expected_aggs = vec![
        vec![Some(Scalar::from(4_u64)), Some(Scalar::from(4_u64))],
        vec![
            Some(Scalar::primitive(10_i64, Nullable)),
            Some(Scalar::primitive(30_i64, Nullable)),
        ],
        vec![
            Some(Scalar::utf8("US", Nullable)),
            Some(Scalar::utf8("US", Nullable)),
        ],
        vec![None, None],
    ];
    let async_aggs = source
        .eval_aggregates(&agg_reqs, &live, &mut io)
        .now_or_never()
        .unwrap()?;
    assert_eq!(async_aggs, expected_aggs);

    let res_job = Arc::clone(source)
        .resident_aggregates(&agg_reqs, &live)
        .expect("resident_aggregates must succeed");
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    assert_eq!(res_job(&mut ctx)?, expected_aggs);

    // 5. window() preserves ProjectedZoneSource on clipped subrange
    let win = source.window(2..6).expect("window must forward");
    assert!(win.zone_bounds().covers(4));
    assert!(
        win.resident_zone_facts(Some(&new_a))?
            .unwrap()
            .describes(&new_a)
    );
    assert!(
        win.resident_zone_facts(Some(&tag))?
            .unwrap()
            .describes(&tag)
    );
    assert!(win.resident_zone_facts(Some(&widen))?.is_none());

    // 6. resident_aggregates returns None for purely unsupported batches and rejects malformed child batches
    let unsupported_only = vec![AggRequest::top_field(
        &table,
        FieldOrdinal(0),
        Min.bind(NumericalAggregateOpts::default()),
    )?];
    assert!(
        Arc::clone(source)
            .resident_aggregates(&unsupported_only, &live)
            .is_none()
    );

    // 7. Mixed physical (no stats) + constant column in zone_stat_cost_for retains InMemory cost,
    // and nested FieldMask paths are preserved without flattening to whole struct ordinals.
    #[derive(Debug)]
    struct ColdNoBoundsSource;

    impl ZoneSource for ColdNoBoundsSource {
        fn zone_bounds(&self) -> ZoneBounds {
            panic!("resident_zone_facts must not call zone_bounds on non-resident source")
        }
        fn zone_stat_cost(&self) -> Option<EvidenceCost> {
            Some(EvidenceCost::RequiresIo {
                estimated_bytes: 64,
            })
        }
        fn zone_stat_cost_for(&self, columns: &ColumnSelection) -> Option<EvidenceCost> {
            // Only return cost if a nested FieldMask `old_s.x` was preserved intact.
            if let Some(masks) = columns.field_masks()
                && masks == [FieldMask::Exact(FieldPath::from_name("old_s").push("x"))]
            {
                return Some(EvidenceCost::RequiresIo {
                    estimated_bytes: 32,
                });
            }
            None
        }
        fn resident_aggregates(
            self: Arc<Self>,
            _requests: &[AggRequest],
            _live: &ZoneSelection,
        ) -> Option<crate::plan::ResidentAggregates> {
            // Intentionally return a mismatched batch length (0 instead of requested count).
            Some(Box::new(|_| Ok(Vec::new())))
        }
    }

    let nested = schema([("x", i64_nn.clone()), ("y", i64_nn.clone())]);
    let nested_phys = schema([("old_s", nested.clone()), ("no_stats", i64_nn.clone())]);
    let nested_evo = SchemaEvolution::from_fields(
        vec![
            TargetField::new("new_s", nested).with_field_id(1),
            TargetField::new("no_stats", i64_nn.clone()).with_field_id(2),
            TargetField::new("tag", DType::Utf8(NonNullable))
                .with_initial_default(Scalar::utf8("EU", NonNullable)),
        ],
        NonNullable,
    );
    let nested_table = nested_evo.table_dtype().clone();
    let nested_proj =
        SchemaProjection::resolve(&nested_evo, &nested_phys, Some(&[Some(1), Some(2)]))?.unwrap();
    let cold_zoned = nested_proj.apply(&Arc::new(Plan::zoned(
        Arc::new(Plan::Empty { dtype: nested_phys }),
        Arc::new(ColdNoBoundsSource),
    )))?;
    let Plan::Zoned {
        data: cold_data,
        zones: cold_zones,
    } = cold_zoned.as_ref()
    else {
        panic!("expected Plan::Zoned");
    };
    let cold_source = cold_zones.partition(cold_data).unwrap();
    let cold_tag = col("tag").bind(&nested_table)?;
    // Non-resident source with no known_zone_bounds / resident_snapshot must NOT panic on zone_bounds().
    assert!(cold_source.resident_zone_facts(Some(&cold_tag))?.is_none());
    // Mixed [no_stats (cost=None), tag (constant)] retains Some(InMemory).
    assert_eq!(
        cold_source.zone_stat_cost_for(&ColumnSelection::from_indices(vec![
            FieldOrdinal(1),
            FieldOrdinal(2),
        ])),
        Some(EvidenceCost::InMemory)
    );
    // Nested FieldMask `new_s.x` translates to `old_s.x` without flattening to whole struct.
    assert_eq!(
        cold_source.zone_stat_cost_for(&ColumnSelection::from_masks(vec![FieldMask::Exact(
            FieldPath::from_name("new_s").push("x")
        )])),
        Some(EvidenceCost::RequiresIo {
            estimated_bytes: 32,
        })
    );
    // Malformed child resident_aggregates batch length yields None entries safely.
    let bad_reqs = vec![AggRequest::row_count()];
    let bad_job = Arc::clone(cold_source)
        .resident_aggregates(&bad_reqs, &ZoneSelection::all(2))
        .unwrap();
    assert_eq!(bad_job(&mut ctx)?, vec![vec![None, None]]);
    Ok(())
}

#[test]
fn projected_node_and_cast_leaf_forward_metadata_ordering_ids_locate_and_window() -> VortexResult<()>
{
    use futures::future::BoxFuture;
    use vortex_array::aggregate_fn::fns::{
        count::Count, max::Max, min::Min, null_count::NullCount,
    };
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::{ArrayRef, IntoArray};

    use crate::format::{ExpansionRequest, PlanPart};
    use crate::io::IoRequest;
    use crate::kernel::{SortDirection, SortOrder};
    use crate::morsel::ColumnCache;
    use crate::plan::{
        CastLeaf, ColumnOrdering, DecodeContext, IoContext, LazyNode, LeafNode, MetadataRequest,
        ReadBuffers, SchemaEvolution, SplitAdvice, SplitCost, TargetField, ValueBound,
    };

    #[derive(Debug)]
    struct RichLazy {
        dtype: DType,
        rows: u64,
        all_visible: bool,
    }

    impl LazyNode for RichLazy {
        fn row_domain(&self) -> crate::RowDomain {
            crate::RowDomain::Exact(self.rows)
        }
        fn proves_all_rows_visible(&self) -> bool {
            self.all_visible
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn field_ids(&self) -> Option<Vec<Option<i32>>> {
            Some(vec![Some(10), Some(20), Some(30)])
        }
        fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
            let desc = SortOrder {
                direction: SortDirection::Descending,
                ..SortOrder::ascending_sql()
            };
            Some(vec![
                ColumnOrdering {
                    column: "old_k1".to_owned(),
                    order: SortOrder::ascending_sql(),
                },
                ColumnOrdering {
                    column: "widen_k2".to_owned(),
                    order: desc,
                },
                ColumnOrdering {
                    column: "old_k3".to_owned(),
                    order: SortOrder::ascending_sql(),
                },
            ])
        }
        fn preview_reads(
            &self,
            field: FieldOrdinal,
            row_count: u64,
            _rows: &RowSet,
        ) -> Option<ReadPreview> {
            (field == FieldOrdinal(0) && row_count == self.rows)
                .then(|| ReadPreview::Estimate(Vec::new()))
        }
        fn locate_rows(&self, _rows: &[u64]) -> Option<Vec<PlanPart>> {
            Some(vec![PlanPart {
                parent_row_range: 0..self.rows,
                plan: Arc::new(Plan::Empty {
                    dtype: self.dtype.clone(),
                }),
            }])
        }
        fn expand<'a>(
            &'a self,
            _request: &'a ExpansionRequest,
            _io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
            let dtype = self.dtype.clone();
            Box::pin(async move { Ok(Arc::new(Plan::Empty { dtype })) })
        }
    }

    let i32_nn = DType::Primitive(PType::I32, NonNullable);
    let i64_nn = DType::Primitive(PType::I64, NonNullable);
    let physical = schema([
        ("old_k1", i64_nn.clone()),
        ("widen_k2", i32_nn.clone()),
        ("old_k3", i64_nn.clone()),
    ]);
    let evo = SchemaEvolution::from_fields(
        vec![
            TargetField::new("const_tag", i64_nn.clone())
                .with_initial_default(Scalar::from(55_i64)),
            TargetField::new("new_k1", i64_nn.clone()).with_field_id(10),
            TargetField::new("widen_k2", i64_nn.clone()).with_field_id(20),
            TargetField::new("new_k3", i64_nn.clone()).with_field_id(30),
        ],
        NonNullable,
    );
    let table = evo.table_dtype().clone();
    let proj =
        SchemaProjection::resolve(&evo, &physical, Some(&[Some(10), Some(20), Some(30)]))?.unwrap();

    let projected_node = proj.project_node(Arc::new(RichLazy {
        dtype: physical.clone(),
        rows: 10,
        all_visible: true,
    }));

    // proves_all_rows_visible
    assert!(projected_node.proves_all_rows_visible());

    // physical_ordering stops at widened `widen_k2`, keeping only renamed leading key `new_k1`
    assert_eq!(
        projected_node.physical_ordering(),
        Some(vec![ColumnOrdering {
            column: "new_k1".to_owned(),
            order: SortOrder::ascending_sql(),
        }])
    );

    // field_ids maps physical IDs onto table ordinals, None for synthesized constant
    assert_eq!(
        projected_node.field_ids(),
        Some(vec![None, Some(10), Some(20), Some(30)])
    );

    // preview_reads remaps physical columns and returns 0-I/O Exact for Constant when row_count matches
    let rows = RowSet::from_range(0..4);
    assert!(matches!(
        projected_node.preview_reads(FieldOrdinal(1), 10, &rows),
        Some(ReadPreview::Estimate(_))
    ));
    assert!(matches!(
        projected_node.preview_reads(FieldOrdinal(0), 10, &rows),
        Some(ReadPreview::Exact(reqs)) if reqs.is_empty()
    ));
    assert!(
        projected_node
            .preview_reads(FieldOrdinal(0), 99, &rows)
            .is_none()
    );

    // locate_rows wraps PlanPart::plan into table dtype
    let parts = projected_node
        .locate_rows(&[3])
        .expect("locate_rows must forward");
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].parent_row_range, 0..10);
    assert_eq!(parts[0].plan.dtype(), &table);

    // metadata_query answers Constant column in 0 I/O when proves_all_rows_visible() + exact row_domain
    let min_req = MetadataRequest::top_field(
        &table,
        FieldOrdinal(0),
        Min.bind(NumericalAggregateOpts::default()),
    )?;
    let max_req = MetadataRequest::top_field(
        &table,
        FieldOrdinal(0),
        Max.bind(NumericalAggregateOpts::default()),
    )?;
    let cnt_req = MetadataRequest::top_field(
        &table,
        FieldOrdinal(0),
        Count.bind(NumericalAggregateOpts::default()),
    )?;
    let null_req =
        MetadataRequest::top_field(&table, FieldOrdinal(0), NullCount.bind(EmptyOptions))?;
    let bound_req = MetadataRequest::Bound(ValueBound::top_field(&table, FieldOrdinal(0), true)?);
    assert_eq!(
        projected_node.metadata_query(&min_req, None),
        Some(Scalar::primitive(55_i64, Nullable))
    );
    assert_eq!(
        projected_node.metadata_query(&max_req, None),
        Some(Scalar::primitive(55_i64, Nullable))
    );
    assert_eq!(
        projected_node.metadata_query(&cnt_req, None),
        Some(Scalar::from(10_u64))
    );
    assert_eq!(
        projected_node.metadata_query(&null_req, None),
        Some(Scalar::from(0_u64))
    );
    assert_eq!(
        projected_node.metadata_query(&bound_req, None),
        Some(Scalar::primitive(55_i64, Nullable))
    );
    // max_summaries == Some(0) must return None on the constant fast path too
    assert_eq!(projected_node.metadata_query(&min_req, Some(0)), None);
    assert_eq!(projected_node.metadata_query(&cnt_req, Some(0)), None);
    assert_eq!(projected_node.metadata_query(&bound_req, Some(0)), None);

    // 0-row edge case: MIN/MAX -> NULL, COUNT -> 0
    let empty_node = proj.project_node(Arc::new(RichLazy {
        dtype: physical,
        rows: 0,
        all_visible: true,
    }));
    assert_eq!(
        empty_node.metadata_query(&min_req, None),
        Some(Scalar::null(DType::Primitive(PType::I64, Nullable)))
    );
    assert_eq!(
        empty_node.metadata_query(&cnt_req, None),
        Some(Scalar::from(0_u64))
    );

    // CastLeaf forwards split_advice, slice_window, and prefers_full_span_eval
    #[derive(Debug)]
    struct SliceableLeaf {
        dtype: DType,
        values: Vec<i32>,
    }

    impl LeafNode for SliceableLeaf {
        fn row_count(&self) -> u64 {
            self.values.len() as u64
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn split_advice(&self) -> SplitAdvice {
            SplitAdvice {
                estimated_bytes: 4096,
                interior_cost: SplitCost::Expensive,
                preferred_cuts: Arc::from([2_u64]),
                ..SplitAdvice::default()
            }
        }
        fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
            let start = usize::try_from(rows.start).ok()?;
            let end = usize::try_from(rows.end).ok()?;
            Some(Arc::new(Self {
                dtype: self.dtype.clone(),
                values: self.values[start..end].to_vec(),
            }))
        }
        fn prefers_full_span_eval(&self) -> bool {
            true
        }
        fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let mut vals = Vec::new();
            rows.visit_runs(|r| {
                for i in r {
                    vals.push(self.values[i as usize]);
                }
            });
            Ok(PrimitiveArray::from_iter(vals).into_array())
        }
    }

    let cast = CastLeaf::new(
        Arc::new(SliceableLeaf {
            dtype: i32_nn,
            values: vec![10, 20, 30, 40],
        }),
        i64_nn.clone(),
    );
    assert!(cast.prefers_full_span_eval());
    assert_eq!(cast.split_advice().estimated_bytes, 4096);
    assert_eq!(cast.split_advice().interior_cost, SplitCost::Expensive);
    let sliced = cast
        .slice_window(1..3)
        .expect("CastLeaf must forward slice_window");
    assert_eq!(sliced.row_count(), 2);
    assert_eq!(sliced.dtype(), &i64_nn);
    let mut cache = ColumnCache::default();
    let mut cx = DecodeContext::new(&mut cache);
    let arr = sliced.decode(&RowSet::from_range(0..2), &ReadBuffers::default(), &mut cx)?;
    assert_eq!(arr.dtype(), &i64_nn);
    assert_eq!(arr.len(), 2);
    Ok(())
}
