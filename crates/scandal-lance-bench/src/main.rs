//! Paired warm scans over an immutable local Lance snapshot.

mod engines;
mod native_file;
#[cfg(test)]
mod tests;
mod workload;

use std::error::Error;
use std::time::Duration;

use tokio::time::sleep;

use engines::Engines;
use workload::Query;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let rows = args
        .next()
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or(1_000_000);
    let rounds = args.next().map(|s| s.parse()).transpose()?.unwrap_or(5);
    let rows_per_file = args
        .next()
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or(usize::try_from(rows)?);
    if args.next().is_some() || rows < 1 || rounds < 1 || rows_per_file == 0 {
        return Err("expected positive [rows] [rounds] [rows_per_file]".into());
    }
    run(rows, rounds, rows_per_file).await
}

async fn run(rows: i64, rounds: usize, rows_per_file: usize) -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("events.lance");
    let uri = path.to_str().ok_or("non-UTF8 dataset path")?;
    workload::write(uri, rows, rows_per_file).await?;
    let offsets = Query::sparse_offsets(rows);
    let fragments = usize::try_from(rows)?.div_ceil(rows_per_file);
    let engines = Engines::open(uri, &offsets, fragments).await?;
    println!("input_rows,rows_per_file,query,round,engine,ms,output_rows,read_ops,read_bytes");
    for query in Query::cases(rows, offsets) {
        let mut order = engines.available(&query);
        let mut counts = Vec::new();
        for &engine in &order {
            eprintln!("checking {} {engine:?}", query.name);
            let sample = engines.run(engine, &query, Some(rows)).await?;
            settle_limit(&query).await;
            counts.push(sample.rows);
        }
        assert!(counts.windows(2).all(|pair| pair[0] == pair[1]));
        for round in 1..=rounds {
            order.rotate_left(1);
            for &engine in &order {
                let sample = engines.run(engine, &query, None).await?;
                settle_limit(&query).await;
                assert_eq!(sample.rows, counts[0]);
                println!(
                    "{rows},{rows_per_file},{},{round},{engine:?},{:.3},{},{},{}",
                    query.name,
                    sample.seconds * 1000.,
                    sample.rows,
                    sample.reads,
                    sample.bytes
                );
            }
        }
    }
    Ok(())
}

// LIMIT can return while cancelled reads are still draining.
async fn settle_limit(query: &Query) {
    if query.limit.is_some() {
        sleep(Duration::from_millis(100)).await;
    }
}
