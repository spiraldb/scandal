//! Shared protocol for both DataFusion versions in benchmarks/iceberg.py.
use std::error::Error;
use std::io::{self, BufRead};
use std::time::Instant;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};

pub async fn run(
    configure: impl FnOnce(SessionStateBuilder) -> SessionStateBuilder,
) -> Result<(), Box<dyn Error>> {
    let metadata = std::env::args().nth(1).ok_or("missing metadata path")?;
    let builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features();
    let ctx = SessionContext::new_with_state(configure(builder).build());
    let start = Instant::now();
    let provider = super::open(metadata).await?;
    ctx.register_table("events", provider)?;
    println!("{}", start.elapsed().as_nanos());
    for query in io::stdin().lock().lines() {
        let query = query?;
        // The harness requests plans only after completing its timed samples.
        if let Some(sql) = query.strip_prefix("EXPLAIN ") {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            eprintln!("{}", displayable(plan.as_ref()).indent(false));
            println!("ok");
            continue;
        }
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
