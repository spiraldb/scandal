#![allow(
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Make a self-contained Lance 2.2 benchmark file from one Parquet file.
//! Intended for fixtures small enough to fit in memory.
#[path = "../tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::fs::File;

use arrow_select::concat::concat_batches;
use lance_file::version::ConcreteFileVersion;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let input = File::open(args.next().ok_or("missing input")?)?;
    let output = args.next().ok_or("missing output")?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(input)?;
    let schema = std::sync::Arc::clone(builder.schema());
    let batches = builder
        .with_batch_size(131072)
        .build()?
        .collect::<Result<Vec<_>, _>>()?;
    let table = concat_batches(&schema, &batches)?;
    let options = support::Options {
        version: ConcreteFileVersion::V2_2,
        rows: 131072,
        page: 1 << 20,
        settings: vec![],
    };
    let file = support::write(&table, &options);
    let mut layouts = BTreeMap::new();
    support::layouts(&file, &mut layouts);
    println!("{output} rows={} {layouts:?}", table.num_rows());
    std::fs::write(output, file)?;
    Ok(())
}
