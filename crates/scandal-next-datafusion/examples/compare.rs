#![allow(
    clippy::cast_possible_truncation,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Runs queries with DataFusion's own reader, `scandal-datafusion` and this crate, and compares the rows.
//!
//! `compare <file.sql> <name=path[,path]>... [--partitions n] [--only query] [--engines df,v2,old,new,cursor,off] [--plan] [--reps n]`
//!
//! With --scan-only, collect each arm once without timing, formatting or comparing rows.
//! Reads and bytes are those of the process, from `/proc/self/io`, footers included.
//! Interleaved rounds after warm-up (skipped with off). Each column reports its median.
//! Time includes opening and planning through collection, excluding comparison.

#[path = "../../scandal-duckdb/examples/common/pairs.rs"]
mod pairs;
#[path = "compare/rows.rs"]
mod rows;
use object_store::ObjectStoreExt;
use rows::rows;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

#[cfg(test)]
use datafusion::arrow::array::Array;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use rustix::time::{ClockId, clock_gettime};
use scandal_datafusion::{ScandalExec, SessionStateBuilderExt};
use scandal_datafusion::{ScandalFormat, ScandalTableConfig, ScandalTableProvider};
use scandal_next_datafusion::{NextExec, NextTable};
use vortex_datafusion::{VortexFormat, VortexTableOptions};
use vortex_io::session::RuntimeSessionExt;

struct Args {
    sql: String,
    tables: BTreeMap<String, Vec<PathBuf>>,
    partitions: usize,
    only: Option<String>,
    engines: Vec<String>,
    plan: bool,
    reps: usize,
    scan_only: bool,
}

fn args() -> Args {
    let mut raw = std::env::args().skip(1);
    let sql = raw.next().expect("a file of queries");
    let sql = std::fs::read_to_string(&sql).expect("the file of queries");
    let mut args = Args {
        sql,
        tables: BTreeMap::new(),
        partitions: 8,
        only: None,
        engines: ["df", "old", "cursor"].map(String::from).to_vec(),
        plan: false,
        reps: 1,
        scan_only: false,
    };
    while let Some(arg) = raw.next() {
        let mut value = || raw.next().expect("a value");
        match arg.as_str() {
            "--partitions" => args.partitions = value().parse().expect("a number"),
            "--reps" => {
                args.reps = value()
                    .parse::<std::num::NonZeroUsize>()
                    .expect("positive repetitions")
                    .get()
            }
            "--only" => args.only = Some(value()),
            "--engines" => args.engines = value().split(',').map(String::from).collect(),
            "--scan-only" => args.scan_only = true,
            "--plan" => args.plan = true,
            table => {
                let (name, paths) = table.split_once('=').expect("name=path");
                args.tables
                    .insert(name.into(), paths.split(',').map(PathBuf::from).collect());
            }
        }
    }
    args
}

fn cpu_ns() -> u64 {
    let time = clock_gettime(ClockId::ProcessCPUTime);
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

fn output_bytes(plan: &dyn ExecutionPlan) -> u64 {
    let own = plan
        .downcast_ref::<NextExec>()
        .and_then(ExecutionPlan::metrics)
        .and_then(|m| m.sum_by_name("encoded_bytes"))
        .map_or(0, |v| v.as_usize() as u64);
    own + plan
        .children()
        .iter()
        .map(|p| output_bytes(p.as_ref()))
        .sum::<u64>()
}

fn handed(plan: &dyn ExecutionPlan) -> Option<usize> {
    if plan.is::<NextExec>() || plan.is::<ScandalExec>() || plan.name() == "DataSourceExec" {
        return plan.metrics()?.output_rows();
    }
    let children = plan.children();
    if children.is_empty() {
        return None;
    }
    children.iter().map(|p| handed(p.as_ref())).sum()
}

fn drained(queued: usize, unread: usize, ready: usize) -> Result<()> {
    if (queued, unread, ready) != (0, 0, 0) {
        return Err(DataFusionError::Execution(format!(
            "scan ended with {queued} queued bytes, {unread} unread bytes and {ready} ready tasks"
        )));
    }
    Ok(())
}

// This covers visible execution nodes. It cannot certify released allocations.
fn check_end(plan: &dyn ExecutionPlan) -> Result<()> {
    if let Some(stats) = plan.downcast_ref::<NextExec>().and_then(NextExec::stats) {
        drained(stats.queued_bytes, stats.bytes_in_flight, stats.ready)?;
    }
    for child in plan.children() {
        check_end(child.as_ref())?;
    }
    Ok(())
}

fn counters(plan: &dyn ExecutionPlan) {
    if let Some(stats) = plan.downcast_ref::<NextExec>().and_then(NextExec::stats) {
        println!("{stats:?}");
    }
    for child in plan.children() {
        counters(child.as_ref());
    }
}

async fn context(
    args: &Args,
    engine: &str,
    sql: Option<&str>,
    store: Option<Arc<scandal_next::values::Store>>,
    remote: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<SessionContext> {
    let mut config = SessionConfig::new().with_target_partitions(args.partitions);
    config.options_mut().execution.parquet.pushdown_filters = true;
    let builder = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features();
    let state = match engine {
        "old" => builder.with_scandal_optimizer_rules(),
        "df" | "v2" => builder,
        "cursor" | "off" => {
            scandal_next_datafusion::register_rules_with_aggregates(builder, engine != "off")
        }
        _ => {
            return Err(DataFusionError::Execution(format!(
                "unknown engine {engine}"
            )));
        }
    };
    let ctx = SessionContext::new_with_state(state.build());
    if let Some(server) = &remote {
        ctx.register_object_store(
            ListingTableUrl::parse("test://tables/")?.get_url(),
            Arc::clone(server),
        );
    }
    for (name, paths) in args
        .tables
        .iter()
        .filter(|(name, _)| sql.is_none_or(|q| q.contains(name.as_str())))
    {
        let vortex = paths[0].extension().is_some_and(|e| e == "vortex");
        match engine {
            "df" | "v2" if vortex => {
                let mut options = VortexTableOptions::default();
                options.scan_v2 = engine == "v2";
                let format = VortexFormat::new_with_options(
                    scandal_datafusion::new_scandal_session().with_tokio(),
                    options,
                );
                let urls = paths
                    .iter()
                    .map(|p| ListingTableUrl::parse(p.to_string_lossy()))
                    .collect::<Result<_>>()?;
                let options = ListingOptions::new(Arc::new(format)).with_file_extension(".vortex");
                let config = ListingTableConfig::new_with_multi_paths(urls)
                    .with_listing_options(options)
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(name.as_str(), Arc::new(ListingTable::try_new(config)?))?;
            }
            "v2" => {
                return Err(DataFusionError::Execution(
                    "V2 requires Vortex files".into(),
                ));
            }
            "df" => {
                let paths: Vec<_> = paths
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect();
                let table = ctx
                    .read_parquet(paths, ParquetReadOptions::default())
                    .await?;
                ctx.register_table(name.as_str(), table.into_view())?;
            }
            "old" => {
                let format = if vortex {
                    ScandalFormat::Vortex
                } else {
                    ScandalFormat::Parquet
                };
                let table = if let Some(server) = &remote {
                    let key = object_store::path::Path::from(
                        paths[0].file_name().unwrap().to_str().unwrap(),
                    );
                    let object = server.head(&key).await?;
                    ScandalTableProvider::try_from_object_store(
                        format,
                        Arc::clone(server),
                        [object],
                        Default::default(),
                    )
                    .await?
                } else {
                    ScandalTableProvider::try_from_local_paths(
                        format,
                        paths.clone(),
                        ScandalTableConfig::default(),
                    )
                    .await?
                };
                ctx.register_table(name.as_str(), Arc::new(table))?;
            }
            _ => {
                ctx.register_table(
                    name.as_str(),
                    Arc::new(
                        if paths.len() == 1 && paths[0].extension().is_some_and(|e| e == "lance") {
                            NextTable::open_table(
                                &ctx.state(),
                                &paths[0].display().to_string(),
                                "lance",
                                &Default::default(),
                                scandal_next_formats::defaults(),
                            )
                            .await?
                        } else if let Some(store) = &store {
                            NextTable::open_in_with_store(
                                &ctx.state(),
                                paths.iter().map(|p| p.display().to_string()),
                                Arc::clone(store),
                                scandal_next_formats::defaults(),
                            )
                            .await?
                        } else {
                            NextTable::open(paths.clone(), scandal_next_formats::defaults()).await?
                        },
                    ),
                )?;
            }
        }
    }

    Ok(ctx)
}

async fn run(
    engine: &str,
    sql: &str,
    args: &Args,
    show_plan: bool,
    timed: bool,
) -> Result<(Vec<RecordBatch>, [u64; 5])> {
    let before = pairs::io();
    let clock = timed.then(|| (cpu_ns(), Instant::now()));
    let ctx = context(args, engine, Some(sql), None, None).await?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    let (elapsed, cpu) = clock.map_or((0, 0), |(cpu, start)| {
        (start.elapsed().as_nanos() as u64, cpu_ns() - cpu)
    });
    let after = pairs::io();
    if std::env::var_os("SCANDAL_ANSWER").is_some() {
        println!(
            "sample,{elapsed},{cpu},{},{},{}",
            after.0 - before.0 - 1,
            after.1 - before.1 - before.2,
            handed(plan.as_ref())
                .map(|n| n.to_string())
                .unwrap_or_default()
        );
    }
    if !timed {
        check_end(plan.as_ref())?;
    }
    if show_plan {
        println!(
            "{engine}\n{}",
            DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(false)
        );
        counters(plan.as_ref());
    }
    Ok((
        batches,
        [
            after.0 - before.0 - 1,
            after.1 - before.1 - before.2,
            elapsed,
            cpu,
            output_bytes(plan.as_ref()),
        ],
    ))
}

fn median(samples: &mut [[u64; 5]], column: usize) -> u64 {
    samples.sort_unstable_by_key(|s| s[column]);
    let mid = samples.len() / 2;
    samples[mid][column].midpoint(samples[(samples.len() - 1) / 2][column])
}

#[path = "../../../benchmarks/arms/streams/df.rs"]
mod streams;
#[tokio::main]
async fn main() -> Result<()> {
    let args = args();
    if let Ok(n) = std::env::var("STREAMS") {
        return streams::run(args, n.parse().unwrap()).await;
    }
    if let Some(path) = std::env::var_os("SCANDAL_ANSWER") {
        let [engine] = args.engines.as_slice() else {
            panic!("one engine per sample")
        };
        let sql = args
            .sql
            .strip_prefix("-- ")
            .unwrap()
            .split_once('\n')
            .unwrap()
            .1
            .trim()
            .trim_end_matches(';');
        let (output, _) = run(engine, sql, &args, args.plan, true).await?;
        let mut result = rows(&output)?;
        if !sql.to_ascii_uppercase().contains("ORDER BY") {
            result.sort_unstable();
        }
        result.write(path)?;
        return Ok(());
    }
    if args.scan_only {
        for query in args.sql.split("-- ").skip(1) {
            let (name, sql) = query.split_once('\n').expect("named query");
            if args.only.as_ref().is_some_and(|q| q != name) {
                continue;
            }
            for engine in &args.engines {
                let (output, _) = run(
                    engine,
                    sql.trim().trim_end_matches(';'),
                    &args,
                    args.plan,
                    false,
                )
                .await?;
                println!(
                    "{name} {engine} {} rows",
                    output.iter().map(RecordBatch::num_rows).sum::<usize>()
                );
            }
        }
        return Ok(());
    }
    if let Ok(phase) = std::env::var("SCANDAL_PAIRS") {
        let timed = phase != "count";
        for query in args.sql.split("-- ").skip(1) {
            let (name, sql) = query.split_once('\n').expect("named query");
            if args.only.as_ref().is_some_and(|q| q != name) {
                continue;
            }
            let mut pass = if phase == "confirm" {
                pairs::Pairs::confirmation()
            } else {
                pairs::Pairs::new(timed)
            };
            let mut reference = None;
            loop {
                let mut samples = [pairs::Sample::default(); 3];
                for arm in pass.order() {
                    let engine = pairs::reader(arm, "df", "old", "cursor");
                    let sql = sql.trim().trim_end_matches(';');
                    let (output, [reads, bytes, wall, cpu, _]) =
                        run(engine, sql, &args, false, timed).await?;
                    let batches = output.len() as u64;
                    let mut result = rows(&output)?;
                    if !sql.to_ascii_uppercase().contains("ORDER BY") {
                        result.sort_unstable();
                    }
                    if let Some(expected) = &reference {
                        if expected != &result {
                            return Err(DataFusionError::Execution(format!(
                                "{name} arm {arm} differs"
                            )));
                        }
                    } else {
                        reference = Some(result);
                    }
                    samples[arm] = pairs::Sample {
                        reads,
                        bytes,
                        batches,
                        cpu,
                        wall,
                    };
                }
                if !pass.record(samples) {
                    break;
                }
            }
            pass.emit(name, reference.unwrap().len() as u64);
        }
        return Ok(());
    }
    let mut different = 0;
    println!(
        "query | rows | {} | equal",
        args.engines
            .iter()
            .map(|e| format!("{e} reads, bytes, ms, CPU s, output bytes"))
            .collect::<Vec<_>>()
            .join(" | ")
    );
    for query in args.sql.split("-- ").skip(1) {
        let (name, sql) = query.split_once('\n').expect("a name and a query");
        if args.only.as_ref().is_some_and(|only| only != name) {
            continue;
        }
        let sql = sql.trim().trim_end_matches(';');
        let mut samples = vec![vec![]; args.engines.len()];
        let mut reference = None;
        let mut equal = true;
        let warmup = usize::from(!args.engines.iter().any(|e| e == "off"));
        for round in 1 - warmup..=args.reps {
            for step in 0..args.engines.len() {
                let index = (step + round.saturating_sub(1)) % args.engines.len();
                let engine = &args.engines[index];
                let samples = &mut samples[index];
                let (output, sample) =
                    match run(engine, sql, &args, args.plan && round == 1 - warmup, true).await {
                        Ok(run) => run,
                        Err(error) => {
                            equal = false;
                            eprintln!("{name} {engine} round {round} failed: {error}");
                            continue;
                        }
                    };
                let mut result = rows(&output)?;
                result.sort_unstable();
                if round > 0 {
                    samples.push(sample);
                }
                if let Some(expected) = &reference {
                    if expected != &result {
                        equal = false;
                        eprintln!(
                            "{name} {engine} round {round} differs, {} rows, first {:?}",
                            result.len(),
                            result.first()
                        );
                    }
                } else {
                    reference = Some(result);
                }
            }
        }
        different += usize::from(!equal);
        print!("{name} | {}", reference.as_ref().map_or(0, rows::Rows::len));
        for mut runs in samples {
            if runs.len() != args.reps {
                print!(" | failed");
                continue;
            }
            let reads = median(&mut runs, 0);
            let bytes = median(&mut runs, 1);
            let ms = median(&mut runs, 2) as f64 / 1e6;
            let cpu = median(&mut runs, 3) as f64 / 1e9;
            print!(
                " | {reads}, {bytes}, {ms:.3}, {cpu:.6}, {}",
                median(&mut runs, 4)
            );
        }
        println!(" | {equal}");
    }
    if different > 0 {
        Err(DataFusionError::Execution(format!(
            "{different} queries differ"
        )))
    } else {
        Ok(())
    }
}

#[test]
fn order_and_cell_boundaries_are_part_of_the_answer() {
    let strings = |values: Vec<&str>| {
        Arc::new(datafusion::arrow::array::StringArray::from(values)) as Arc<dyn Array>
    };
    let batches =
        |a, b| vec![RecordBatch::try_from_iter([("a", strings(a)), ("b", strings(b))]).unwrap()];
    let first = batches(vec!["z", "a"], vec!["x", "b"]);
    let reversed = batches(vec!["a", "z"], vec!["b", "x"]);
    assert_ne!(rows(&first).unwrap(), rows(&reversed).unwrap());
    assert_ne!(
        rows(&batches(vec!["a|b"], vec!["c"])).unwrap(),
        rows(&batches(vec!["a"], vec!["b|c"])).unwrap()
    );
}

#[test]
fn outstanding_work_invalidates_counts() {
    for (queued, unread, ready) in [(1, 0, 0), (0, 1, 0), (0, 0, 1)] {
        assert!(drained(queued, unread, ready).is_err());
    }
}

#[test]
fn multiset_comparison_distinguishes_empty_null_and_repeated_cells() {
    let sorted = |values: Vec<Option<&str>>| {
        let strings = datafusion::arrow::array::StringArray::from(values);
        let batch =
            RecordBatch::try_from_iter([("s", Arc::new(strings) as Arc<dyn Array>)]).unwrap();
        let mut result = rows(&[batch]).unwrap();
        result.sort_unstable();
        result
    };
    let reference = sorted(vec![None, Some(""), Some(""), Some("NULL")]);
    assert_eq!(
        reference,
        sorted(vec![Some(""), Some("NULL"), None, Some("")])
    );
    assert_ne!(reference, sorted(vec![None, None, Some(""), Some("NULL")]));
    assert_eq!(reference.first(), Some(vec![Some("")]));
}
