//! A `ColumnIndex` never says whether a byte-array bound was truncated, so string pages answer
//! bounds-only questions (what sorted probes ask) but not exact extrema.

use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::{ZoneAnswers, ZoneGrain};
use scandal::plan::LazyNode;
use scandal::plan::{
    AggregateEmptyOptions, AggregateFnVTableExt, FieldId, MetadataRequest, NumericalAggregateOpts,
    ValueBound,
};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_error::{VortexResult, vortex_err};

use super::super::super::{PageIndexes, ParquetFile};
use crate::metadata::pq_err;
use crate::{ParquetSchemaMap, ParquetSession};

const ROW_GROUPS: usize = 2;
const PAGES_PER_ROW_GROUP: usize = 4;
const PAGE_ROWS: usize = 32;

/// Sorted keys sharing a prefix longer than the column index keeps, so every page bound is
/// truncated.
fn keys() -> Vec<String> {
    (0..ROW_GROUPS * PAGES_PER_ROW_GROUP * PAGE_ROWS)
        .map(|i| format!("https://example.org/a/shared/prefix/item_{i:06}"))
        .collect()
}

fn open(keys: &[String]) -> VortexResult<ParquetFile> {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(PAGES_PER_ROW_GROUP * PAGE_ROWS))
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_write_batch_size(PAGE_ROWS)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_index_truncate_length(Some(16))
        .build();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from_iter_values(keys))],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes::Bytes::from(out))
            .map_err(pq_err)?,
    );
    let session = ParquetSession::new();
    let mut schema_map = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    let _ = schema_map.refresh_metadata(&metadata);
    Ok(ParquetFile {
        object: scandal::io::ObjectSpec::nvme("test.parquet", None),
        metadata,
        schema_map,
        file_len: 0,
        row_count: u64::try_from(keys.len()).unwrap_or(0),
        session,
        page_indexes: PageIndexes::All,
        zone_answers: Arc::default(),
    })
}

fn finest(file: &ParquetFile, requests: &[MetadataRequest]) -> VortexResult<ZoneAnswers> {
    file.zone_aggregates(requests, ZoneGrain::Finest)
        .ok_or_else(|| vortex_err!("no zone answers"))
}

#[test]
fn truncated_string_pages_answer_bounds_but_not_extrema() -> VortexResult<()> {
    let keys = keys();
    let file = open(&keys)?;
    let ask = |func| MetadataRequest::top_field(file.dtype(), FieldId(0), func);
    let bounds = [
        MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldId(0), false)?),
        MetadataRequest::Bound(ValueBound::top_field(file.dtype(), FieldId(0), true)?),
        ask(NullCount.bind(AggregateEmptyOptions))?,
    ];
    let answers = finest(&file, &bounds)?;
    assert!(
        answers.fine,
        "bounds-only questions must be answered per page"
    );
    assert_eq!(answers.zone_count(), ROW_GROUPS * PAGES_PER_ROW_GROUP);
    let mut first = 0;
    for (zone, &rows) in answers.zone_row_counts.iter().enumerate() {
        let rows = usize::try_from(rows).unwrap_or(0);
        let bound = |request: usize| -> VortexResult<String> {
            let mut ctx = ExecutionCtx::new(ParquetSession::new());
            let scalar = answers.column(request)?.execute_scalar(zone, &mut ctx)?;
            scalar
                .as_utf8_opt()
                .and_then(|utf8| utf8.value().map(|v| v.as_str().to_owned()))
                .ok_or_else(|| vortex_err!("zone {zone} lacks bound {request}"))
        };
        let (lower, upper) = (bound(0)?, bound(1)?);
        assert!(
            lower.len() < keys[first].len(),
            "zone {zone}: {lower} must be truncated"
        );
        for key in &keys[first..first + rows] {
            assert!(
                lower.as_str() <= key.as_str(),
                "zone {zone}: {lower} > {key}"
            );
            assert!(
                key.as_str() <= upper.as_str(),
                "zone {zone}: {key} > {upper}"
            );
        }
        first += rows;
    }

    let extrema = [
        ask(Min.bind(NumericalAggregateOpts::default()))?,
        ask(Max.bind(NumericalAggregateOpts::default()))?,
    ];
    // Warm the cache with a same-width lower/upper pair. The cache key
    // must retain the guarantee even though both result dtypes match.
    assert!(finest(&file, &bounds[..2])?.fine);
    let answers = finest(&file, &extrema)?;
    assert!(
        !answers.fine,
        "truncated pages must not answer exact extrema"
    );
    assert_eq!(answers.zone_count(), ROW_GROUPS);
    Ok(())
}
