//! Bloom filters whose physical values or backing object differ from the scan binding.
use std::sync::Arc;

use arrow_array::{ArrayRef, Date64Array, Int64Array, RecordBatch};
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::plan::FieldOrdinal;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::ParquetBloom;
use crate::metadata::{ParquetSchemaMap, pq_err};
use crate::pages::PageRangePlanner;

const DAY_MS: i64 = 86_400_000;

fn write_file() -> VortexResult<(Bytes, ParquetMetaData)> {
    let dates: ArrayRef = Arc::new(Date64Array::from(vec![DAY_MS]));
    let keys: ArrayRef = Arc::new(Int64Array::from(vec![7_i64]));
    let batch = RecordBatch::try_from_iter([("date", dates), ("key", keys)])
        .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_coerce_types(true)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(true)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    let bytes = Bytes::from(out);
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes)
        .map_err(pq_err)?;
    Ok((bytes, meta))
}

#[test]
fn date64_milliseconds_cannot_probe_int32_days() -> VortexResult<()> {
    let (_, metadata) = write_file()?;
    let chunk = metadata.row_group(0).column(0);
    assert_eq!(chunk.column_type(), PhysicalType::INT32);
    assert!(chunk.bloom_filter_offset().is_some());
    let schema = ParquetSchemaMap::try_new(&Arc::new(metadata), ArrowReaderOptions::new())?;
    assert_eq!(
        schema.arrow_schema().field(0).data_type(),
        &DataType::Date64
    );
    // The writer hashed one day, while the literal carries 86,400,000 milliseconds.
    assert_eq!(ParquetBloom::leaf(&schema, FieldOrdinal(0)), None);
    assert_eq!(ParquetBloom::leaf(&schema, FieldOrdinal(1)), Some(1));
    Ok(())
}

#[test]
fn external_chunk_offsets_do_not_address_the_footer_object() -> VortexResult<()> {
    let (bytes, metadata) = write_file()?;
    let chunk = metadata.row_group(0).column(1);
    let len = bytes.len() as u64;
    PageRangePlanner::validate_chunk_bounds(chunk, len)?;
    let external = chunk
        .clone()
        .into_builder()
        .set_file_path("other.parquet".to_owned())
        .build()
        .map_err(pq_err)?;
    assert!(PageRangePlanner::validate_chunk_bounds(&external, len).is_err());
    Ok(())
}

#[test]
fn lengthless_filter_accepts_padding_and_ignores_truncation() -> VortexResult<()> {
    let (bytes, metadata) = write_file()?;
    let chunk = metadata.row_group(0).column(1);
    let offset = chunk.bloom_filter_offset().unwrap() as usize;
    let length = chunk.bloom_filter_length().unwrap() as usize;
    let payload = ByteBuffer::copy_from(&bytes[offset..offset + length]);
    assert!(ParquetBloom::decode(&payload, true)?.is_some());
    let padded = ByteBuffer::copy_from(&bytes[offset..]);
    assert!(ParquetBloom::decode(&padded, true).is_err());
    assert!(ParquetBloom::decode(&padded, false)?.is_some());
    let truncated = payload.slice(0..length - 1);
    assert!(ParquetBloom::decode(&truncated, true).is_err());
    assert!(ParquetBloom::decode(&truncated, false)?.is_none());
    Ok(())
}
