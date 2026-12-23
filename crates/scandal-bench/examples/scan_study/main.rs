//! Paired scan trials. See benchmarks/scan-study.md for timing boundaries.
mod fixture;

use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::{displayable, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use scandal_bench::ThrottledObjectStore;
use scandal_datafusion::{
    AggregatePushdownRule, ScandalFormat, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider,
};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexTableOptions};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Copy)]
struct Trial {
    format: &'static str,
    layout: &'static str,
    query: &'static str,
    // None = local paths. Some(0) = simulated object store without external cap.
    limit: Option<usize>,
}

impl Trial {
    async fn session(
        &self,
        dir: &Path,
        reader: &str,
    ) -> Result<(SessionContext, Option<Arc<ThrottledObjectStore>>)> {
        let mut config = SessionConfig::new()
            .with_target_partitions(4)
            .with_collect_statistics(true);
        let parquet = &mut config.options_mut().execution.parquet;
        parquet.enable_page_index = true;
        parquet.pruning = true;
        parquet.pushdown_filters = true;
        parquet.reorder_filters = true;
        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features();
        if reader == "pushdown" {
            builder = builder.with_physical_optimizer_rule(Arc::new(AggregatePushdownRule::new()));
        }
        let ctx = SessionContext::new_with_state(builder.build());
        let format = if self.format == "parquet" {
            ScandalFormat::Parquet
        } else {
            ScandalFormat::Vortex
        };
        let files = if self.layout == "skewed" {
            (0..fixture::SHARDS)
                // Model host partition pruning with valid but stale lower bounds.
                // In this permutation the first row of each shard has its lowest ID.
                .filter(|&i| {
                    let first = if i == 0 {
                        0
                    } else {
                        fixture::ROWS * 3 / 4
                            + (i - 1) * (fixture::ROWS / 4 / (fixture::SHARDS - 1))
                    };
                    self.query != "fresh" || first / 64 < 1024
                })
                .map(|i| format!("part{i}.parquet"))
                .collect()
        } else {
            vec![format!("{}.{}", self.layout, self.format)]
        };
        let store = if let Some(cap) = self.limit {
            let inner = Arc::new(LocalFileSystem::new_with_prefix(dir)?);
            let mut store =
                ThrottledObjectStore::new(inner, Duration::from_millis(5), 100 * 1024 * 1024)
                    .with_burst_bytes(524288);
            if cap > 0 {
                store = store.with_request_limit(cap);
            }
            Some(Arc::new(store))
        } else {
            None
        };
        if reader == "native" {
            if let Some(store) = &store {
                let base = ObjectStoreUrl::parse("s3://study")?;
                ctx.runtime_env().register_object_store(
                    base.as_ref(),
                    Arc::clone(store) as Arc<dyn ObjectStore>,
                );
            }
            let urls = files
                .iter()
                .map(|file| {
                    if store.is_some() {
                        ListingTableUrl::parse(format!("s3://study/{file}"))
                    } else {
                        ListingTableUrl::parse(dir.join(file).to_string_lossy())
                    }
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let options = if format == ScandalFormat::Parquet {
                ListingOptions::new(Arc::new(
                    ParquetFormat::default()
                        .with_options(ctx.state().default_table_options().parquet)
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                ))
            } else {
                let mut options = VortexTableOptions::default();
                options.scan_v2 = false;
                ListingOptions::new(Arc::new(VortexFormat::new_with_options(
                    VortexSession::default().with_tokio(),
                    options,
                )))
            };
            let cfg = ListingTableConfig::new_with_multi_paths(urls)
                .with_listing_options(options)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("events", Arc::new(ListingTable::try_new(cfg)?))?;
        } else {
            let cfg = ScandalTableConfig::new();
            let provider = if let Some(store) = &store {
                ScandalTableProvider::try_from_object_store(
                    format,
                    Arc::clone(store) as Arc<dyn ObjectStore>,
                    files.into_iter().map(ScandalObjectEntry::new),
                    cfg,
                )
                .await?
            } else {
                ScandalTableProvider::try_from_local_paths(
                    format,
                    files.iter().map(|file| dir.join(file)),
                    cfg,
                )
                .await?
            };
            ctx.register_table("events", Arc::new(provider))?;
        }
        Ok((ctx, store))
    }

    fn verify(&self, batches: &[RecordBatch]) -> Result<usize> {
        let expected = match self.query {
            "sum" => 1,
            "filter" => fixture::MATCHES,
            "fresh" | "stale" => 1024,
            _ => fixture::ROWS,
        };
        let width = match self.query {
            "sum" => 1,
            "wide" => 8,
            _ => 2,
        };
        let mut seen = vec![false; expected];
        for batch in batches {
            assert_eq!(batch.num_columns(), width);
            let columns: Vec<_> = batch
                .columns()
                .iter()
                .map(|col| {
                    assert_eq!(col.null_count(), 0);
                    col.as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("expected BIGINT")
                })
                .collect::<std::result::Result<_, _>>()?;
            for i in 0..batch.num_rows() {
                if self.query == "sum" {
                    assert_eq!(
                        columns[0].value(i),
                        (0..fixture::ROWS)
                            .map(|id| fixture::value(1, id))
                            .sum::<i64>()
                    );
                    assert!(!seen[0]);
                    seen[0] = true;
                } else {
                    let id = usize::try_from(columns[0].value(i))?;
                    assert!(id < expected && !seen[id], "unexpected id {id}");
                    seen[id] = true;
                    for (j, col) in columns.iter().enumerate() {
                        assert_eq!(col.value(i), fixture::value(j, id));
                    }
                }
            }
        }
        assert!(seen.into_iter().all(|v| v), "incomplete output");
        Ok(expected)
    }

    async fn run(&self, dir: &Path) -> Result<()> {
        let sql = match self.query {
            "sum" => "SELECT SUM(payload) FROM events",
            "wide" => "SELECT * FROM events",
            "filter" => "SELECT id,payload FROM events WHERE id < 8192",
            "fresh" | "stale" => "SELECT id,payload FROM events WHERE id < 1024",
            _ => "SELECT id,payload FROM events",
        };
        let mut readers = vec!["native", "scandal"];
        if self.query == "sum" {
            readers.push("pushdown");
        }
        for round in 1..=9 {
            for reader in &readers {
                let start = Instant::now();
                let (ctx, store) = self.session(dir, reader).await?;
                let setup = start.elapsed().as_micros();
                for pass in ["first", "repeat"] {
                    if let Some(store) = &store {
                        store.reset_metrics();
                    }
                    let start = Instant::now();
                    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
                    let planning = start.elapsed().as_micros();
                    let mut stream = execute_stream(Arc::clone(&plan), ctx.task_ctx())?;
                    let mut first = None;
                    let mut batches = Vec::new();
                    while let Some(batch) = stream.try_next().await? {
                        if batch.num_rows() > 0 {
                            first.get_or_insert_with(|| start.elapsed().as_micros());
                            batches.push(batch);
                        }
                    }
                    let total = start.elapsed().as_micros();
                    let metrics = store.as_ref().map(|s| s.metrics()).unwrap_or_default();
                    if let Some(cap) = self.limit.filter(|c| *c > 0) {
                        assert!(metrics.max_in_flight <= cap as u64);
                    }
                    let count = self.verify(&batches)?;
                    if self.query == "sum" {
                        let text = displayable(plan.as_ref()).indent(true).to_string();
                        assert_eq!(
                            text.contains("emit=aggregate("),
                            *reader == "pushdown",
                            "{text}"
                        );
                        if round == 1 && pass == "first" {
                            eprintln!("{} {reader} {text}", self.format);
                        }
                    }
                    let storage = match self.limit {
                        None => "local",
                        Some(0) => "free",
                        Some(_) => "capped",
                    };
                    println!(
                        "{},{},{},{storage},{reader},{round},{pass},{setup},{planning},{},{total},{},{},{},{},{count}",
                        self.format,
                        self.layout,
                        self.query,
                        first.ok_or("empty stream")?,
                        metrics.heads,
                        metrics.gets,
                        metrics.bytes,
                        metrics.max_in_flight
                    );
                }
            }
            readers.rotate_left(1);
        }
        Ok(())
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let dir = PathBuf::from(
        env::args_os()
            .nth(1)
            .ok_or("expected empty fixture directory")?,
    );
    fixture::write(&dir).await?;
    let dir = dir.canonicalize()?;
    println!(
        "format,layout,query,storage,reader,round,pass,setup_us,plan_us,first_us,total_us,heads,gets,bytes,peak,rows"
    );
    for format in ["parquet", "vortex"] {
        for query in ["narrow", "wide", "sum"] {
            Trial {
                format,
                layout: "clustered",
                query,
                limit: None,
            }
            .run(&dir)
            .await?;
        }
        for layout in ["clustered", "scattered", "skewed"] {
            if layout == "skewed" && format == "vortex" {
                continue;
            }
            for limit in [Some(4), Some(0)] {
                Trial {
                    format,
                    layout,
                    query: "filter",
                    limit,
                }
                .run(&dir)
                .await?;
            }
        }
    }
    for query in ["fresh", "stale"] {
        Trial {
            format: "parquet",
            layout: "skewed",
            query,
            limit: Some(4),
        }
        .run(&dir)
        .await?;
    }
    Ok(())
}
