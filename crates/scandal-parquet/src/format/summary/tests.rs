use std::sync::Arc;

use arrow_array::{Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnRef, AggregateFnVTableExt, FieldId,
    NumericalAggregateOpts,
};
use scandal::source::ScanSource;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::dtype::Nullability;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use crate::metadata::pq_err;
use crate::{ParquetSchemaMap, ParquetSession};

use super::ParquetFileMetadata;
use crate::format::PageIndexes;

/// Three row groups of two rows:
/// - `a` (non-null i64): `[5, 1] [9, 3] [7, 2]`
/// - `b` (nullable i32): `[4, null] [null, null] [-3, 8]` — the middle row group is all null
/// - `c` (i64) written without statistics
fn three_row_group_file() -> VortexResult<ParquetFileMetadata> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int64, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .set_statistics_enabled(EnabledStatistics::Chunk)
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
    assert_eq!(metadata.num_row_groups(), 3);
    let session = ParquetSession::new();
    let schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    Ok(ParquetFileMetadata {
        object: scandal::io::ObjectSpec::nvme("test.parquet", None),
        metadata,
        schema_map,
        file_len: u64::try_from(bytes.len()).unwrap_or(0),
        row_count: 6,
        session,
        page_indexes: PageIndexes::All,
        zone_answers: Arc::default(),
    })
}

fn ask(file: &ParquetFileMetadata, col: usize, func: AggregateFnRef) -> Option<Scalar> {
    let request = AggRequest::top_field(file.dtype(), FieldId(col), func).ok()?;
    file.summarize(&request)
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

fn nullable<T: Into<Scalar>>(v: T) -> Scalar {
    v.into().into_nullable()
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
        file.summarize(&AggRequest::row_count()),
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
