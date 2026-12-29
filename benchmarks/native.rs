// Both native providers require their own DataFusion version.
#[allow(dead_code)]
#[path = "../crates/scandal-next-datafusion/examples/compare/rows.rs"]
mod rows;

use datafusion::prelude::*;
use std::{env, error::Error, sync::Arc, time::Instant};

fn cpu() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let sql = std::fs::read_to_string(args.next().unwrap())?;
    let workers = env::var("TOKIO_WORKER_THREADS")?.parse()?;
    let (start, now) = (cpu(), Instant::now());
    let mut config = SessionConfig::new().with_target_partitions(workers);
    config.options_mut().execution.parquet.pushdown_filters = true;
    let ctx = SessionContext::new_with_config(config);
    for table in args {
        let (name, path) = table.split_once('=').unwrap();
        open(&ctx, name, path).await?;
    }
    let batches = ctx.sql(&sql).await?.collect().await?;
    println!("sample,{},{}", now.elapsed().as_nanos(), cpu() - start);
    let mut result = rows::rows(&batches)?;
    if !sql.to_ascii_uppercase().contains("ORDER BY") {
        result.sort_unstable();
    }
    result.write(env::var_os("SCANDAL_ANSWER").unwrap())?;
    Ok(())
}
