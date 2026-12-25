//! Runs queries with DataFusion's own reader, `scandal-datafusion` and this crate, and compares the rows.
//!
//! `compare <file.sql> <name=path[,path]>... [--partitions n] [--only query] [--engines df,old,new] [--plan]`
//!
//! Reads and bytes are those of the process, from `/proc/self/io`, footers included.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::displayable;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use scandal_datafusion::{ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use scandal_next_datafusion::NextTable;

struct Args { sql: String, tables: BTreeMap<String, Vec<PathBuf>>, partitions: usize, only: Option<String>, engines: Vec<String>, plan: bool }

fn args() -> Args {
    let mut raw = std::env::args().skip(1);
    let sql = raw.next().expect("a file of queries");
    let sql = std::fs::read_to_string(&sql).expect("the file of queries");
    let mut args = Args { sql, tables: BTreeMap::new(), partitions: 8, only: None, engines: ["df", "old", "new"].map(String::from).to_vec(), plan: false };
    while let Some(arg) = raw.next() {
        let mut value = || raw.next().expect("a value");
        match arg.as_str() {
            "--partitions" => args.partitions = value().parse().expect("a number"),
            "--only" => args.only = Some(value()),
            "--engines" => args.engines = value().split(',').map(String::from).collect(),
            "--plan" => args.plan = true,
            table => {
                let (name, paths) = table.split_once('=').expect("name=path");
                args.tables.insert(name.into(), paths.split(',').map(PathBuf::from).collect());
            }
        }
    }
    args
}

/// Read calls and the bytes they returned.
fn io() -> (u64, u64) {
    let text = std::fs::read_to_string("/proc/self/io").expect("Linux");
    let field = |name: &str| text.lines().find_map(|line| line.strip_prefix(name)).and_then(|v| v.trim().parse().ok()).expect("a counter");
    (field("syscr:"), field("rchar:"))
}

/// Rows as text, sorted. Sums of floats depend on the order of their input, so these are rounded.
fn rows(batches: &[RecordBatch]) -> Result<Vec<String>> {
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = vec![];
    for batch in batches {
        let columns = batch.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &options)).collect::<std::result::Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            let cell = |(column, format): (&Arc<dyn Array>, &ArrayFormatter)| match column.data_type() {
                DataType::Float64 if column.is_valid(row) => format!("{:.9e}", format.value(row).to_string().parse::<f64>().expect("a float")),
                _ => format.value(row).to_string(),
            };
            rows.push(batch.columns().iter().zip(&columns).map(cell).collect::<Vec<_>>().join("|"));
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

async fn run(engine: &str, sql: &str, args: &Args) -> Result<(Vec<String>, u64, u64)> {
    let before = io();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(args.partitions));
    for (name, paths) in args.tables.iter().filter(|(name, _)| sql.contains(name.as_str())) {
        match engine {
            "df" => {
                let paths: Vec<_> = paths.iter().map(|path| path.display().to_string()).collect();
                let table = ctx.read_parquet(paths, ParquetReadOptions::default()).await?;
                ctx.register_table(name.as_str(), table.into_view())?;
            }
            "old" => {
                let format = if paths[0].extension().is_some_and(|e| e == "vortex") { ScandalFormat::Vortex } else { ScandalFormat::Parquet };
                let table = ScandalTableProvider::try_from_local_paths(format, paths.clone(), ScandalTableConfig::default()).await?;
                ctx.register_table(name.as_str(), Arc::new(table))?;
            }
            _ => drop(ctx.register_table(name.as_str(), Arc::new(NextTable::open(paths.clone()).await?))?),
        }
    }
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    let after = io();
    if args.plan {
        println!("{engine}\n{}", displayable(plan.as_ref()).indent(false));
    }
    Ok((rows(&batches)?, after.0 - before.0, after.1 - before.1))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = args();
    let mut different = 0;
    println!("query | rows | {} | equal", args.engines.iter().map(|e| format!("{e} reads, bytes")).collect::<Vec<_>>().join(" | "));
    for query in args.sql.split("-- ").skip(1) {
        let (name, sql) = query.split_once('\n').expect("a name and a query");
        if args.only.as_ref().is_some_and(|only| only != name) {
            continue;
        }
        let sql = sql.trim().trim_end_matches(';');
        let (mut line, mut results) = (String::new(), vec![]);
        for engine in &args.engines {
            match run(engine, sql, &args).await {
                Ok((rows, reads, bytes)) => {
                    line += &format!(" | {reads}, {bytes}");
                    results.push(Ok(rows));
                }
                Err(error) => {
                    line += " | failed";
                    results.push(Err(error.to_string()));
                }
            }
        }
        let equal = results.windows(2).all(|pair| pair[0].is_ok() && pair[0] == pair[1]);
        different += usize::from(!equal);
        println!("{name} | {}{line} | {equal}", results[0].as_ref().map_or(0, Vec::len));
        for (engine, result) in args.engines.iter().zip(&results) {
            match result {
                Err(error) => println!("  {engine}: {}", error.chars().take(300).collect::<String>()),
                Ok(rows) if !equal => println!("  {engine}: {} rows, first {:?}", rows.len(), rows.first()),
                Ok(_) => {}
            }
        }
    }
    if different > 0 { Err(DataFusionError::Execution(format!("{different} queries differ"))) } else { Ok(()) }
}
