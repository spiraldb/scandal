//! Scandal reader for benchmarks/iceberg.py.
#[path = "iceberg/worker.rs"]
mod worker;

use std::error::Error;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use object_store::local::LocalFileSystem;
use scandal_datafusion::{ScandalTableConfig, ScandalTableProvider, register_scandal_rules};
use scandal_iceberg::metadata::SnapshotSelector;

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<(), Box<dyn Error>> {
    worker::run(register_scandal_rules).await
}

async fn open(metadata: String) -> Result<Arc<dyn TableProvider>, Box<dyn Error>> {
    let provider = ScandalTableProvider::try_from_iceberg_metadata(
        Arc::new(LocalFileSystem::new()),
        object_store::path::Path::from_absolute_path(metadata)?,
        SnapshotSelector::Current,
        ScandalTableConfig::new(),
    )
    .await?;
    Ok(Arc::new(provider))
}
