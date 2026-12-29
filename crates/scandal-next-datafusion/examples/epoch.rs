//! Pass a file and its physical row count on the command line.
use std::sync::Arc;

use datafusion::execution::TaskContext;
use scandal_next_datafusion::NextTable;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let table = NextTable::open(args.next(), scandal_next_formats::defaults()).await?;
    let task = TaskContext::default();
    let mut take = table.take(vec![0], &task).await?;
    let mut shuffled: Vec<_> =
        (0..args.next().ok_or("expected row count")?.parse::<u64>()?).collect();
    let seed = RandomState::new();
    shuffled.sort_by_cached_key(|i| seed.hash_one(i));
    let mut batches = shuffled.chunks(take.max_batch_rows()).enumerate();
    for (id, rows) in batches.by_ref().take(2) {
        take.announce(id as u64, Arc::from(rows))?;
    }
    while let Some(out) = {
        if batches.len() == 0 {
            take.end();
        }
        take.next_batch().await?
    } {
        println!("{} rows, missing {:?}", out.batch.num_rows(), out.missing);
        if let Some((id, rows)) = batches.next() {
            take.announce(id as u64, Arc::from(rows))?;
        }
    }
    Ok(())
}
