include!("../native.rs");
use iceberg::{TableIdent, io::FileIOBuilder, table::StaticTable};
use iceberg_datafusion::table::IcebergStaticTableProvider;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
async fn open(ctx: &SessionContext, name: &str, path: &str) -> Result<(), Box<dyn Error>> {
    let mut io = FileIOBuilder::new(Arc::new(OpenDalResolvingStorageFactory::new()));
    if let Ok(end) = env::var("SCANDAL_S3") {
        for (k, v) in [
            ("s3.endpoint", end.as_str()),
            ("s3.region", "us-east-1"),
            ("s3.access-key-id", "test"),
            ("s3.secret-access-key", "test"),
            ("s3.path-style-access", "true"),
        ] {
            io = io.with_prop(k, v);
        }
    }
    let table =
        StaticTable::from_metadata_file(path, TableIdent::from_strs(["db", name])?, io.build())
            .await?;
    ctx.register_table(
        name,
        Arc::new(IcebergStaticTableProvider::try_new_from_table(table.into_table()).await?),
    )?;
    Ok(())
}
