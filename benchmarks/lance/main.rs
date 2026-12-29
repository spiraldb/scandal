include!("../native.rs");
use lance::{Dataset, datafusion::LanceTableProvider};

async fn open(ctx: &SessionContext, name: &str, path: &str) -> Result<(), Box<dyn Error>> {
    let ds = Arc::new(Dataset::open(path).await?);
    ctx.register_table(name, Arc::new(LanceTableProvider::new(ds, false, false)))?;
    Ok(())
}
