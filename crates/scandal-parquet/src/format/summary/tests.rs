use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{Array, Int32Array, Int64Array, ListArray, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{ParquetMetaDataReader, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::Directory;
use scandal::io::{IoLimits, IoScheduler, ObjectId};
use scandal::operator::scan::{Scan, ScanRequest};
use scandal::operator::scan::{ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, FieldOrdinal,
    LazyNode, MetadataRequest, NumericalAggregateOpts, PartitionSequence, Plan, SchemaEvolution,
    TargetField, ValueBound,
};
use scandal::plan::{IntegerSum, SumWidth};
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{cast, col};
use vortex_functions::expr::list_length;

use crate::metadata::pq_err;
use crate::{ParquetLazyFileNode, ParquetPlanBuilder, ParquetSchemaMap, ParquetSession};

use super::ParquetFile;
use crate::format::PageIndexes;

/// Three row groups of two rows:
/// - `a` (non-null i64): `[5, 1] [9, 3] [7, 2]`
/// - `b` (nullable i32): `[4, null] [null, null] [-3, 8]` — the middle row group is all null
/// - `c` (i64) written without statistics
fn three_row_group_file() -> VortexResult<ParquetFile> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_bloom_filter_enabled(ColumnPath::from("a"), true)
        .set_column_statistics_enabled(ColumnPath::from("c"), EnabledStatistics::None)
        .build();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![5_i64, 1, 9, 3, 7, 2])),
            Arc::new(Int32Array::from(vec![
                Some(4),
                None,
                None,
                None,
                Some(-3),
                Some(8),
            ])),
            Arc::new(Int64Array::from(vec![0_i64; 6])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let file = write_file(batch, props)?;
    assert_eq!(file.metadata.num_row_groups(), 3);
    Ok(file)
}

fn write_file(batch: RecordBatch, props: WriterProperties) -> VortexResult<ParquetFile> {
    let schema = batch.schema();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(buf);

    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .map_err(pq_err)?,
    );
    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    Ok(ParquetFile {
        object: scandal::io::ObjectSpec::nvme("test.parquet", None),
        metadata,
        schema_map,
        file_len: u64::try_from(bytes.len()).unwrap_or(0),
        row_count: batch.num_rows() as u64,
        session,
        page_indexes: PageIndexes::All,
    })
}

fn ask(file: &ParquetFile, col: usize, func: AggregateFnRef) -> Option<Scalar> {
    let request = AggRequest::top_field(file.dtype(), FieldOrdinal(col), func).ok()?;
    (file as &dyn LazyNode).exact_summary(&request)
}

fn min() -> AggregateFnRef {
    Min.bind(NumericalAggregateOpts::default())
}

fn max() -> AggregateFnRef {
    Max.bind(NumericalAggregateOpts::default())
}

fn null_count() -> AggregateFnRef {
    NullCount.bind(AggregateEmptyOptions)
}

fn count_non_null() -> AggregateFnRef {
    Count.bind(NumericalAggregateOpts::default())
}

fn nan_count() -> AggregateFnRef {
    NanCount.bind(AggregateEmptyOptions)
}

fn nullable<T: Into<Scalar>>(v: T) -> Scalar {
    v.into().into_nullable()
}

#[test]
fn a_single_descendants_nulls_do_not_count_null_structs() -> VortexResult<()> {
    let fields: arrow_schema::Fields = vec![Field::new("x", DataType::Int32, true)].into();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::Struct(fields.clone()),
        true,
    )]));
    let column = StructArray::new(
        fields,
        vec![Arc::new(Int32Array::from(vec![None, None, Some(7)]))],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(column)]).map_err(|e| vortex_err!("{e}"))?;
    let file = write_file(
        batch,
        WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build(),
    )?;
    assert_eq!(
        file.metadata
            .row_group(0)
            .column(0)
            .statistics()
            .and_then(|s| s.null_count_opt()),
        Some(2)
    );
    assert_eq!(ask(&file, 0, null_count()), None);
    let _requests = [MetadataRequest::top_field(
        file.dtype(),
        FieldOrdinal(0),
        null_count(),
    )?];
    Ok(())
}

#[test]
fn reordered_footer_folds_without_reads_but_widening_requires_data() -> VortexResult<()> {
    let physical: Arc<dyn LazyNode> = Arc::new(three_row_group_file()?);
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["b", "a"]),
            vec![
                DType::Primitive(PType::I64, Nullability::Nullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    assert!(
        Directory::new(table.clone())
            .resolve_file(Arc::clone(&physical))
            .is_err()
    );
    let directory = Directory::resolving(table.clone());
    let file = directory.resolve_file(Arc::clone(&physical))?;
    let a = AggRequest::top_field(&table, FieldOrdinal(1), max())?;
    let b = AggRequest::top_field(&table, FieldOrdinal(0), max())?;
    assert!(file.has_membership_index(FieldOrdinal(1)));
    assert!(!file.has_membership_index(FieldOrdinal(0)));
    assert_eq!(
        file.ranking_hint(&MetadataRequest::Exact(a.clone()), 2),
        None
    );
    assert_eq!(
        file.ranking_hint(&MetadataRequest::Exact(a.clone()), 3),
        Some(nullable(9_i64))
    );
    assert_eq!(file.exact_summary(&a), Some(nullable(9_i64)));
    let upper = ValueBound::top_field(&table, FieldOrdinal(1), true)?;
    assert_eq!(file.value_bound_with_budget(&upper, 2), None);
    assert_eq!(
        file.value_bound_with_budget(&upper, 3),
        Some(nullable(9_i64))
    );
    assert_eq!(
        file.ranking_hint(&MetadataRequest::Bound(upper.clone()), 3),
        Some(nullable(9_i64))
    );
    assert_eq!(
        file.value_bound(&ValueBound::top_field(&table, FieldOrdinal(0), true)?),
        None
    );
    let nullable_parent =
        Directory::resolving(table.as_nullable()).resolve_file(Arc::clone(&physical))?;
    assert_eq!(nullable_parent.exact_summary(&a), None);
    assert_eq!(nullable_parent.value_bound(&upper), None);
    assert!(!nullable_parent.has_membership_index(FieldOrdinal(1)));
    // Even a stale physical request cannot bypass the table's widening.
    for changed in [
        b,
        AggRequest::top_field(physical.dtype(), FieldOrdinal(1), max())?,
    ] {
        assert_eq!(file.exact_summary(&changed), None);
        assert_eq!(file.ranking_hint(&MetadataRequest::Exact(changed), 3), None);
    }

    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let layout = directory.opened(physical).into_snapshot()?;
    let request = ScanRequest::new(None, scandal::plan::Emit::scalar_aggregate(vec![a]));
    let scan = layout
        .prepare(request, ScanOrder::Unordered)?
        .start(Arc::clone(&scheduler));
    assert_footer_scan(scan, scheduler, nullable(9_i64))
}

fn assert_footer_scan(
    scan: Scan,
    scheduler: Arc<IoScheduler>,
    expected: Scalar,
) -> VortexResult<()> {
    let mut worker = scan.worker();
    let mut reads = Vec::new();
    for _ in 0..32 {
        let progress = worker.step()?;
        scheduler.take_reads(32, &mut reads);
        assert!(reads.is_empty(), "footer aggregate issued a read");
        match progress {
            ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
            ScanWorkerProgress::Done => {
                assert_eq!(worker.finish_aggregates()?, [expected]);
                return Ok(());
            }
            ScanWorkerProgress::Yield => {}
            _ => vortex_bail!("footer aggregate unexpectedly blocked or emitted rows"),
        }
    }
    vortex_bail!("footer aggregate did not complete")
}

#[test]
fn combines_every_row_group() -> VortexResult<()> {
    let file = three_row_group_file()?;
    assert_eq!(ask(&file, 0, min()), Some(nullable(1_i64)));
    assert_eq!(ask(&file, 0, max()), Some(nullable(9_i64)));
    assert_eq!(
        ask(&file, 0, null_count()),
        Some(Scalar::primitive(0_u64, Nullability::NonNullable))
    );
    assert_eq!(
        (&file as &dyn LazyNode).exact_summary(&AggRequest::row_count()),
        Some(Scalar::primitive(6_u64, Nullability::NonNullable))
    );
    Ok(())
}

#[test]
fn skips_all_null_row_groups_and_sums_nulls() -> VortexResult<()> {
    let file = three_row_group_file()?;
    assert_eq!(ask(&file, 1, min()), Some(nullable(-3_i32)));
    assert_eq!(ask(&file, 1, max()), Some(nullable(8_i32)));
    assert_eq!(
        ask(&file, 1, null_count()),
        Some(Scalar::primitive(3_u64, Nullability::NonNullable))
    );
    Ok(())
}

#[test]
fn absent_statistics_do_not_answer() -> VortexResult<()> {
    let file = three_row_group_file()?;
    assert_eq!(ask(&file, 2, min()), None);
    assert_eq!(ask(&file, 2, max()), None);
    // The column is non-nullable, so its type settles the null count without statistics.
    assert_eq!(
        ask(&file, 2, null_count()),
        Some(Scalar::primitive(0u64, Nullability::NonNullable))
    );
    Ok(())
}

#[test]
fn footer_answers_count_non_null_across_row_groups_and_types() -> VortexResult<()> {
    let file = three_row_group_file()?;
    // `a` is non-null i64 with 6 rows.
    assert_eq!(
        ask(&file, 0, count_non_null()),
        Some(Scalar::primitive(6_u64, Nullability::NonNullable))
    );
    // `b` is nullable i32 with 3 nulls across 6 rows (including an all-null row group).
    assert_eq!(
        ask(&file, 1, count_non_null()),
        Some(Scalar::primitive(3_u64, Nullability::NonNullable))
    );
    // `c` is non-nullable i64 without stats: type still settles COUNT(c).
    assert_eq!(
        ask(&file, 2, count_non_null()),
        Some(Scalar::primitive(6_u64, Nullability::NonNullable))
    );
    // Parquet writes `nan_count` for float columns, unlocking 0-I/O `NAN_COUNT(col)`.
    let float_batch = RecordBatch::try_from_iter([(
        "f",
        Arc::new(arrow_array::Float64Array::from(vec![1.0_f64, f64::NAN])) as arrow_array::ArrayRef,
    )])
    .map_err(|e| vortex_err!("{e}"))?;
    let float_file = write_file(
        float_batch,
        WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build(),
    )?;
    assert_eq!(
        ask(&float_file, 0, nan_count()),
        Some(Scalar::primitive(1_u64, Nullability::NonNullable))
    );
    Ok(())
}

#[test]
fn sparse_group_summaries_follow_requested_ordinals() -> VortexResult<()> {
    let file = three_row_group_file()?;
    let plan = ParquetPlanBuilder::new(file.session.clone(), ObjectId(0))
        .with_surviving_row_groups(vec![0, 2])
        .build_with_schema_map(Arc::clone(&file.metadata), file.schema_map.clone())?;
    let Plan::Concat(PartitionSequence::OnDemand(groups)) = plan.as_ref() else {
        vortex_bail!("expected lazy row groups");
    };
    let request = MetadataRequest::top_field(file.dtype(), FieldOrdinal(1), max())?;
    assert_eq!(
        groups.partition_ranking_hints(&request, &[1, usize::MAX, 1]),
        Some(vec![Some(nullable(8_i32)), None, Some(nullable(8_i32))])
    );
    // Sequence ordinal 1 skips the all-null group and addresses footer group 2.
    let rank = |request| -> VortexResult<_> {
        groups
            .partition_ranking_hints(&request, &[1, 0, 1])
            .ok_or_else(|| vortex_err!("expected group summaries"))
    };
    let ask = |col, func| {
        rank(MetadataRequest::top_field(
            file.dtype(),
            FieldOrdinal(col),
            func,
        )?)
    };
    for (upper, exact, first, last) in [(true, max(), 4_i32, 8_i32), (false, min(), 4, -3)] {
        let expected = vec![
            Some(nullable(last)),
            Some(nullable(first)),
            Some(nullable(last)),
        ];
        assert_eq!(ask(1, exact)?, expected);
        assert_eq!(
            rank(MetadataRequest::Bound(ValueBound::top_field(
                file.dtype(),
                FieldOrdinal(1),
                upper
            )?))?,
            expected
        );
    }
    assert_eq!(
        ask(1, null_count())?,
        [0_u64, 1, 0].map(|n| Some(Scalar::primitive(n, Nullability::NonNullable)))
    );
    assert_eq!(ask(2, max())?, vec![None; 3]);
    Ok(())
}

#[test]
fn list_length_sum_counts_null_elements_but_not_empty_or_absent_parents() -> VortexResult<()> {
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([
        None,
        None,
        Some(vec![]),
        Some(vec![None, Some(5)]),
        Some(vec![None]),
        None,
    ]);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "xs",
        lists.data_type().clone(),
        true,
    )]));
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(lists)]).map_err(|e| vortex_err!("{e}"))?;
    let check = |batch: RecordBatch, stats, expected: Option<Option<i128>>| -> VortexResult<()> {
        let file = write_file(
            batch,
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .set_statistics_enabled(stats)
                .build(),
        )?;
        let length = list_length(col("xs"));
        let sum = |ptype| -> VortexResult<AggRequest> {
            let input = cast(
                length.clone(),
                DType::Primitive(ptype, Nullability::Nullable),
            )
            .bind(file.dtype())?;
            Ok(AggRequest::expr(input, IntegerSum.bind(SumWidth::Wide)))
        };
        let agg = sum(PType::I64)?;
        let answer = (&file as &dyn LazyNode).exact_summary(&agg);
        assert_eq!(
            answer.as_ref().map(IntegerSum::wide_value).transpose()?,
            expected
        );
        assert!(
            (&file as &dyn LazyNode)
                .exact_summary(&sum(PType::I32)?)
                .is_none()
        );
        if let Some(answer) = answer {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let object = scheduler.register(file.object.clone());
            let lazy = ParquetLazyFileNode::with_preloaded_footer(
                object,
                file.file_len,
                Arc::clone(&file.metadata),
                file.row_count,
                file.dtype().clone(),
                file.session.clone(),
            );
            let request = ScanRequest::new(None, scandal::plan::Emit::scalar_aggregate(vec![agg]));
            let scan = Scan::builder_with_scheduler(
                Arc::new(Plan::Lazy(Arc::new(lazy))),
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .start();
            assert_footer_scan(scan, scheduler, answer)?;
        }
        Ok(())
    };
    check(batch.clone(), EnabledStatistics::Page, Some(Some(3)))?;
    check(batch.slice(0, 2), EnabledStatistics::Chunk, Some(None))?;
    check(batch.slice(1, 2), EnabledStatistics::Chunk, Some(Some(0)))?;
    check(batch, EnabledStatistics::None, None)
}

#[test]
fn advertised_sort_prefix_stops_before_float16() -> VortexResult<()> {
    let props = WriterProperties::builder()
        .set_sorting_columns(Some(
            (0..2)
                .map(|column_idx| SortingColumn {
                    column_idx,
                    descending: false,
                    nulls_first: true,
                })
                .collect(),
        ))
        .build();
    let batch = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(Int32Array::from(vec![1, 2])) as arrow_array::ArrayRef,
        ),
        ("half", arrow_array::new_null_array(&DataType::Float16, 2)),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let file = write_file(batch, props)?;
    let order = file.physical_ordering().unwrap_or_default();
    assert_eq!(order.len(), 1);
    assert_eq!(order[0].column, "key");
    Ok(())
}

#[test]
fn reused_parquet_footer_resolves_equal_schemas_by_id_before_answering() -> VortexResult<()> {
    let column = |name, id: i32| {
        Field::new(name, DataType::Int64, false).with_metadata([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )])
    };
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![column("a", 1), column("b", 2)])),
        vec![
            Arc::new(Int64Array::from(vec![3, 4])),
            Arc::new(Int64Array::from(vec![9, 7])),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let file: Arc<dyn LazyNode> = Arc::new(write_file(batch, WriterProperties::builder().build())?);
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    for (id, expected) in [(2, 9_i64), (1, 4_i64)] {
        let schema = SchemaEvolution::from_fields(
            vec![
                TargetField::new("a", int.clone()).with_field_id(id),
                TargetField::new("b", int.clone()).with_field_id(3 - id),
            ],
            Nullability::NonNullable,
        );
        let query = AggRequest::top_field(schema.table_dtype(), FieldOrdinal(0), max())?;
        let bound = Directory::evolving(schema).resolve_file(Arc::clone(&file))?;
        assert_eq!(bound.exact_summary(&query), Some(nullable(expected)));
    }
    Ok(())
}
