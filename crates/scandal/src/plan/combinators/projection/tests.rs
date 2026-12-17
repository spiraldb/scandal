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
        projection.physical_column(FieldOrdinal(2)),
        Some(FieldOrdinal(1))
    );
    assert_eq!(projection.physical_column(FieldOrdinal(1)), None);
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
    let Plan::Struct { fields, .. } = partition.as_ref() else {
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
    assert!(inputs.row_predicates().is_empty());
    assert_eq!(
        inputs.field_masks(),
        &[FieldMask::Exact(FieldPath::from_name("b"))]
    );
    Ok(())
}
