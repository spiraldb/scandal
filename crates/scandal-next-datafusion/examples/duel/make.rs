//! The two files that no generator writes: lineitem with a page for each chunk of a column, and in one row group.
use std::fs::File;

use arrow_array::RecordBatchReader;
use datafusion::common::Result;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use crate::cases::{OUT, TPCH};

pub fn make() -> Result<()> {
    std::fs::create_dir_all(format!("{OUT}/data"))?;
    let plain = || WriterProperties::builder().set_compression(Compression::SNAPPY);
    let page = plain()
        .set_max_row_group_row_count(Some(1_500_000))
        .set_data_page_size_limit(usize::MAX)
        .set_data_page_row_count_limit(usize::MAX);
    for (name, properties) in [
        ("page", page),
        (
            "group",
            plain().set_max_row_group_row_count(Some(usize::MAX)),
        ),
    ] {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(format!(
            "{TPCH}/parquet/lineitem.parquet"
        ))?)?
        .with_batch_size(65536)
        .build()?;
        let mut writer = ArrowWriter::try_new(
            File::create(format!("{OUT}/data/{name}.parquet"))?,
            reader.schema(),
            Some(properties.build()),
        )?;
        for batch in reader {
            writer.write(&batch?)?
        }
        let written = writer.close()?;
        println!("{name}: {} row groups", written.num_row_groups());
    }
    Ok(())
}
