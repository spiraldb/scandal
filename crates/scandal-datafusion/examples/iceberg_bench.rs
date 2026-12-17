//! Linux worker for benchmarks/iceberg.py. Each request returns one aggregate row.

use std::error::Error;
use std::io::{self, BufRead};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, Int64Array};
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::local::LocalFileSystem;
use scandal_datafusion::{ScandalTableConfig, ScandalTableProvider};
use scandal_iceberg::metadata::SnapshotSelector;

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<(), Box<dyn Error>> {
    let metadata = std::env::args().nth(1).ok_or("missing metadata path")?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let start = Instant::now();
    let provider = ScandalTableProvider::try_from_iceberg_metadata(
        Arc::new(LocalFileSystem::new()),
        object_store::path::Path::from_absolute_path(metadata)?,
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await?;
    ctx.register_table("events", Arc::new(provider))?;
    println!("{}", start.elapsed().as_nanos());
    for query in io::stdin().lock().lines() {
        let query = query?;
        let start = Instant::now();
        let batches = ctx.sql(&query).await?.collect().await?;
        let nanos = start.elapsed().as_nanos();
        let [batch] = batches.as_slice() else {
            return Err("expected a single batch".into());
        };
        if batch.num_rows() != 1 || batch.num_columns() != 2 {
            return Err("expected a count and a sum".into());
        }
        let value = |index| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .filter(|array| array.null_count() == 0)
                .map(|array| array.value(0))
                .ok_or("expected a non-null BIGINT")
        };
        println!("{nanos} {} {}", value(0)?, value(1)?);
    }
    Ok(())
}
