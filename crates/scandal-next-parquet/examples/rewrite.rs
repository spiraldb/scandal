#![allow(
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Copies Parquet files into one that parquet-rs writes.
//!
//! `rewrite OUT PAGE_ROWS index|none [COLUMN,...|all] IN...` where PAGE_ROWS bounds a data page.

use std::fs::File;
use std::sync::Arc;

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [out, page_rows, index, columns, inputs @ ..] = &args[..] else {
        return Err("missing arguments".into());
    };
    let paged = index == "index";
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
        .set_data_page_row_count_limit(page_rows.parse()?)
        .set_max_row_group_row_count(Some(122_880))
        .set_statistics_enabled(if paged {
            EnabledStatistics::Page
        } else {
            EnabledStatistics::Chunk
        })
        .set_offset_index_disabled(!paged)
        .build();
    let mut writer = None;
    for input in inputs {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(input)?)?;
        let mask = match columns.as_str() {
            "all" => ProjectionMask::all(),
            names => ProjectionMask::columns(builder.parquet_schema(), names.split(',')),
        };
        for batch in builder
            .with_projection(mask)
            .with_batch_size(8192)
            .build()?
        {
            let batch = batch?;
            if writer.is_none() {
                writer = Some(ArrowWriter::try_new(
                    File::create(out)?,
                    Arc::clone(batch.schema_ref()),
                    Some(properties.clone()),
                )?);
            }
            writer.as_mut().unwrap().write(&batch)?;
        }
    }
    writer.ok_or("no rows")?.close()?;
    Ok(())
}
