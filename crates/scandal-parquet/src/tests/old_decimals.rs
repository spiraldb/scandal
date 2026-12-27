use std::sync::Arc;

use arrow_array::Int64Array;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::data_type::{ByteArray, ByteArrayType, FixedLenByteArray, FixedLenByteArrayType};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use scandal::compile::evidence::ProofColumn;
use scandal::io::ObjectId;
use scandal::operator::scan::ScanRequest;
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, Emit, FieldOrdinal, MetadataRequest, NumericalAggregateOpts,
    ZoneSource, bound, col, eq, gt_eq, lit, lt,
};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::{DecimalDType, Nullability};
use vortex_array::scalar::{DecimalValue, Scalar};

use super::prop_parquet_dremel::read_with_scandal;
use crate::shredded_pack::tests::scan_parquet_bytes;
use crate::stats::ParquetColumnZoneSource;
use crate::{
    ParquetBloomStore, ParquetSchemaMap, ParquetSession, ParquetStatsExtractor, ParquetZoneSource,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn decimal_stats(writer: &str, variable: bool, broken: bool) -> Result<()> {
    let physical = if variable {
        "BYTE_ARRAY"
    } else {
        "FIXED_LEN_BYTE_ARRAY(9)"
    };
    let schema = parse_message_type(&format!(
        "message t {{ OPTIONAL {physical} d (DECIMAL(20,2)); }}"
    ))?;
    let props = WriterProperties::builder()
        .set_created_by(writer.into())
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let mut bytes = Vec::new();
    let mut out = SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::new(props))?;
    let mut group = out.next_row_group()?;
    let mut column = group.next_column()?.ok_or("d")?;
    let values = [1_i128, 128, 256].map(|v| v.to_be_bytes()[7..].to_vec());
    let levels = Some([1, 1, 1, 0].as_slice());
    if variable {
        column
            .typed::<ByteArrayType>()
            .write_batch(&values.map(ByteArray::from), levels, None)?;
    } else {
        column.typed::<FixedLenByteArrayType>().write_batch(
            &values.map(FixedLenByteArray::from),
            levels,
            None,
        )?;
    }
    column.close()?;
    group.close()?;
    let metadata = out.close()?;
    if broken {
        // PARQUET-1655 orders 00 80 before 00 01. Replace the minimum
        // in the column index and footer, leaving encoded values intact.
        let (start, len) = metadata.row_group(0).column(0).byte_range();
        let mut changed = 0;
        for i in usize::try_from(start + len)?..=bytes.len() - 9 {
            if bytes[i..i + 9] == 1_i128.to_be_bytes()[7..] {
                bytes[i + 8] = 128;
                changed += 1;
            }
        }
        assert!(changed >= 2);
    }
    let bytes = Bytes::from(bytes);
    let metadata = Arc::new(
        ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&bytes)?,
    );
    let session = ParquetSession::new();
    let schema = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
    let field = FieldOrdinal(0);
    let groups =
        ParquetStatsExtractor::extract_row_group_stats(&metadata, &schema, field, &session)?
            .ok_or("missing group stats")?;
    let (_, pages) =
        ParquetStatsExtractor::extract_page_stats(&metadata, &schema, 0, field, &session)?
            .ok_or("missing page stats")?;
    let dtype = schema.vortex_dtype();
    let literal = Scalar::decimal(
        DecimalValue::I128(if broken { 1 } else { 0 }),
        DecimalDType::new(20, 2),
        Nullability::NonNullable,
    );
    if broken {
        let filter = eq(col("d"), lit(literal.clone()));
        let found = read_with_scandal(&bytes, Some(&filter))?.ok_or("lost d = 0.01")?;
        assert_eq!(found.num_rows(), 1);
    }
    let predicate = bound::eq(bound::col("d", dtype.clone()), bound::lit(literal));
    let request = ScanRequest::new(Some(predicate), Emit::project_all(dtype));
    let kept = ParquetStatsExtractor::prune_row_groups(
        &metadata,
        &schema,
        request.for_expansion(&session).open_conjuncts(),
        &session,
    )?;
    assert_eq!(kept.len(), usize::from(broken), "{writer}: {groups:?}");
    for func in [
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
    ] {
        let agg = AggRequest::top_field(dtype, field, func)?;
        let answers = ParquetStatsExtractor::group_summaries(
            &metadata,
            &schema,
            &session,
            &MetadataRequest::Exact(agg),
            metadata.row_groups().iter(),
        )
        .ok_or("missing summaries")?;
        assert_eq!(answers[0].is_some(), !broken);
    }
    for stats in [&groups[0], &pages[0]] {
        assert_eq!(stats.null_count, Some(1));
        assert_eq!(stats.min.is_some(), !broken, "{writer}: {stats:?}");
        assert_eq!(stats.max.is_some(), !broken, "{writer}: {stats:?}");
    }
    let decimal = dtype
        .as_struct_fields_opt()
        .and_then(|s| s.field_by_index(0))
        .ok_or("d")?;
    let mut ctx = session.create_execution_ctx();
    let group = ParquetZoneSource::new(
        0,
        Arc::clone(&metadata),
        schema,
        session,
        Arc::new(ParquetBloomStore::new(ObjectId(0), metadata)),
    );
    let source = ParquetColumnZoneSource::new(Arc::new(group), field).ok_or("page source")?;
    let Some(ProofColumn::Table { table, .. }) =
        source.resident_proof_column(Some(&bound::root(decimal)))?
    else {
        return Err("missing page proof table".into());
    };
    let min = table
        .proof_column(&Min.bind(NumericalAggregateOpts::default()), &mut ctx)?
        .ok_or("page min")?;
    assert_eq!(min.execute_scalar(0, &mut ctx)?.is_null(), broken);
    Ok(())
}

#[test]
fn signed_byte_decimal_bounds() -> Result<()> {
    decimal_stats("parquet-cpp version 1.5.1-SNAPSHOT", false, true)
}

#[test]
fn variable_width_decimal_bounds() -> Result<()> {
    decimal_stats("parquet-cpp-arrow version 3.0.0", true, true)
}

#[test]
fn fixed_decimal_bounds() -> Result<()> {
    decimal_stats("parquet-cpp version 4.0.0", false, false)?;
    decimal_stats("parquet-cpp-arrow version 4.0.0", true, false)
}

// PyArrow 3.0.0, decimal128(9, 2), uncompressed, four rows per group.
// The first group's values are 0.01, 1.28, 2.56, 3.00 but its minimum says 1.28.
#[test]
fn pyarrow3_scans() -> Result<()> {
    let decimal = |value| {
        lit(Scalar::decimal(
            DecimalValue::I128(value),
            DecimalDType::new(9, 2),
            Nullability::NonNullable,
        ))
    };
    for bytes in [
        Bytes::from_static(include_bytes!(
            "../../tests/data/pyarrow3_decimal9_plain.parquet"
        )),
        Bytes::from_static(include_bytes!(
            "../../tests/data/pyarrow3_decimal9_dict.parquet"
        )),
    ] {
        for (filter, expected) in [
            (eq(col("d"), decimal(1)), vec![0]),
            (eq(col("d"), decimal(-1)), vec![4]),
            (lt(col("d"), decimal(100)), vec![0, 4, 5, 6, 7]),
            (gt_eq(col("d"), decimal(128)), vec![1, 2, 3, 10, 11]),
            (eq(col("d"), decimal(128)), vec![1, 10]),
        ] {
            let batch = read_with_scandal(&bytes, Some(&filter))?.ok_or("no matching rows")?;
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("id")?;
            assert_eq!(ids.values().as_ref(), expected);
        }

        let meta = Arc::new(ParquetMetaDataReader::new().parse_and_finish(&bytes)?);
        let schema =
            ParquetSchemaMap::try_new(&meta, ArrowReaderOptions::new(), &ParquetSession::new())?;
        let measure = |func| AggRequest::top_field(schema.vortex_dtype(), FieldOrdinal(1), func);
        let emit = Emit::scalar_aggregate(vec![
            measure(Min.bind(NumericalAggregateOpts::default()))?,
            measure(Max.bind(NumericalAggregateOpts::default()))?,
        ]);
        let (_, extrema, _) =
            scan_parquet_bytes(&bytes, false, Some(ScanRequest::new(None, emit)))?;
        assert_eq!(
            extrema[0].as_decimal().decimal_value(),
            Some(DecimalValue::I128(-200))
        );
        assert_eq!(
            extrema[1].as_decimal().decimal_value(),
            Some(DecimalValue::I128(300))
        );
    }
    Ok(())
}
