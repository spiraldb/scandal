//! Apache Iceberg's Rust provider for benchmarks/iceberg.py.
#[path = "../../../crates/scandal-datafusion/examples/iceberg/worker.rs"]
mod worker;

use std::error::Error;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use iceberg::TableIdent;
use iceberg::io::FileIOBuilder;
use iceberg::table::StaticTable;
use iceberg_datafusion::table::IcebergStaticTableProvider;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<(), Box<dyn Error>> {
    worker::run(std::convert::identity).await
}

async fn open(metadata: String) -> Result<Arc<dyn TableProvider>, Box<dyn Error>> {
    let io = FileIOBuilder::new(Arc::new(OpenDalResolvingStorageFactory::new())).build();
    let ident = TableIdent::from_strs(["db", "events"])?;
    let table = StaticTable::from_metadata_file(&metadata, ident, io).await?;
    let provider = IcebergStaticTableProvider::try_new_from_table(table.into_table()).await?;
    Ok(Arc::new(provider))
}
