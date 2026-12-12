//! Compare five DataFusion providers on the public Vortex November 2023 NYC taxi fixtures.
//!
//! cargo +ohm run --profile samply -p scandal-bench --features taxi-s3 --example taxi_df -- 4 s3 selective
//!
//! Replace s3 with a mirror directory containing taxi.parquet and taxi.vortex.
//! Run one of selective (default), dense or limit per CSV. Each round rotates
//! the starting engine and reuses contexts and the shared S3 client. Setup
//! includes table registration and excludes building the shared client.
//! Query times include planning and end at the first nonempty output and stream
//! exhaustion. Even the limit query ends in a blocking global aggregate.

use std::env;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array};
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    SessionStateBuilderExt,
};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexTableOptions};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const BUCKET: &str = "vortex-public-benchmark-fixtures";
// Vortex's TaxiData publishes the rewritten Parquet under random_access only.
const PARQUET: &str = "random-access/v1/random_access/taxi/taxi.parquet";
const VORTEX: &str = "random-access/v1/taxi/taxi.vortex";
const SELECTIVE: &str = "
    SELECT COUNT(*), SUM(CAST(floor(tip_amount * 100) AS BIGINT))
    FROM taxi
    WHERE trip_distance >= 5 AND fare_amount BETWEEN 20 AND 100 AND tip_amount > 0
";
const DENSE: &str = "
    SELECT COUNT(*), SUM(CAST(floor(tip_amount * 100) AS BIGINT)) FROM taxi
";
// All matching tips have the same value, so parallel scans may stop in any order.
const LIMIT: &str = "
    SELECT COUNT(*), SUM(CAST(floor(tip_amount * 100) AS BIGINT))
    FROM (SELECT tip_amount FROM taxi WHERE tip_amount = 2 LIMIT 1024) AS matched
";

enum Source {
    S3(Arc<dyn ObjectStore>),
    Local(PathBuf),
}

struct Engine {
    label: &'static str,
    ctx: SessionContext,
    setup: Duration,
}

impl Engine {
    async fn open(
        source: &Source,
        label: &'static str,
        format: ScandalFormat,
        scandal: bool,
    ) -> BenchResult<Self> {
        let start = Instant::now();
        let mut config = SessionConfig::new()
            .with_target_partitions(8)
            .with_collect_statistics(true);
        let parquet = &mut config.options_mut().execution.parquet;
        parquet.enable_page_index = true;
        parquet.pruning = true;
        parquet.pushdown_filters = true;
        parquet.reorder_filters = true;

        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features();
        if scandal {
            builder = builder.with_scandal_optimizer_rules();
        }
        let ctx = SessionContext::new_with_state(builder.build());
        let key = if format == ScandalFormat::Parquet {
            PARQUET
        } else {
            VORTEX
        };
        let basename = key.rsplit('/').next().ok_or("missing fixture filename")?;
        if scandal {
            let cfg = ScandalTableConfig::new();
            let provider = match source {
                Source::Local(root) => {
                    ScandalTableProvider::try_from_local_paths(format, [root.join(basename)], cfg)
                        .await?
                }
                Source::S3(store) => {
                    ScandalTableProvider::try_from_object_store(
                        format,
                        Arc::clone(store),
                        [ScandalObjectEntry::new(key)],
                        cfg,
                    )
                    .await?
                }
            };
            ctx.register_table("taxi", Arc::new(provider))?;
        } else {
            let url = match source {
                Source::Local(root) => {
                    ListingTableUrl::parse(root.join(basename).to_string_lossy())?
                }
                Source::S3(store) => {
                    let base = ObjectStoreUrl::parse(format!("s3://{BUCKET}"))?;
                    ctx.runtime_env()
                        .register_object_store(base.as_ref(), Arc::clone(store));
                    ListingTableUrl::parse(format!("s3://{BUCKET}/{key}"))?
                }
            };
            let options = if format == ScandalFormat::Parquet {
                ListingOptions::new(Arc::new(
                    ParquetFormat::default()
                        .with_options(ctx.state().default_table_options().parquet)
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                ))
            } else {
                let session = VortexSession::default().with_tokio();
                let mut options = VortexTableOptions::default();
                options.scan_v2 = label == "vortex-datafusion-v2";
                ListingOptions::new(Arc::new(VortexFormat::new_with_options(session, options)))
            };
            let config = ListingTableConfig::new(url)
                .with_listing_options(options)
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("taxi", Arc::new(ListingTable::try_new(config)?))?;
        }
        Ok(Self {
            label,
            ctx,
            setup: start.elapsed(),
        })
    }

    async fn query(&self, sql: &str) -> BenchResult<(Duration, Duration, [i64; 2])> {
        let start = Instant::now();
        let mut stream = self.ctx.sql(sql).await?.execute_stream().await?;
        let mut output = None;
        while let Some(batch) = stream.try_next().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            let first = start.elapsed();
            if batch.num_rows() != 1 || batch.num_columns() != 2 || output.is_some() {
                return Err("expected exactly one aggregate row".into());
            }
            let read = |i| -> BenchResult<i64> {
                let column = batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected BIGINT")?;
                if column.is_null(0) {
                    return Err("unexpected NULL aggregate".into());
                }
                Ok(column.value(0))
            };
            output = Some((first, [read(0)?, read(1)?]));
        }
        let total = start.elapsed();
        let (first, values) = output.ok_or("missing aggregate row")?;
        Ok((first, total, values))
    }
}

#[tokio::main]
async fn main() -> BenchResult<()> {
    let mut args = env::args().skip(1);
    let usage = "usage: taxi_df positive-rounds s3|mirror-directory [selective|dense|limit]";
    let rounds = args.next().ok_or(usage)?.parse::<usize>()?;
    let source = args.next().ok_or(usage)?;
    let workload = args.next().unwrap_or_else(|| "selective".to_owned());
    let sql = match workload.as_str() {
        "selective" => SELECTIVE,
        "dense" => DENSE,
        "limit" => LIMIT,
        _ => return Err(usage.into()),
    };
    if rounds == 0 || args.next().is_some() {
        return Err(usage.into());
    }
    let (backend, source) = if source == "s3" {
        let client = AmazonS3Builder::new()
            .with_bucket_name(BUCKET)
            .with_region("us-east-1")
            .with_skip_signature(true)
            .build()?;
        ("s3", Source::S3(Arc::new(client)))
    } else {
        ("local", Source::Local(std::fs::canonicalize(source)?))
    };
    let mut engines = Vec::new();
    for (label, format, scandal) in [
        ("df-parquet", ScandalFormat::Parquet, false),
        ("scandal-df-parquet+opt", ScandalFormat::Parquet, true),
        ("vortex-datafusion-v1", ScandalFormat::Vortex, false),
        ("vortex-datafusion-v2", ScandalFormat::Vortex, false),
        ("scandal-df-vortex+opt", ScandalFormat::Vortex, true),
    ] {
        engines.push(Engine::open(&source, label, format, scandal).await?);
    }

    println!(
        "backend,workload,round,position,engine,setup_us,first_us,total_us,trips,tip_checksum"
    );
    let mut reference = None;
    for round in 1..=rounds {
        let mut rows = Vec::new();
        for (index, engine) in engines.iter().enumerate() {
            let (first, total, values) = engine.query(sql).await?;
            let expected = reference.get_or_insert(values);
            if *expected != values {
                let label = engine.label;
                return Err(format!("{label}: {values:?} != df-parquet {expected:?}").into());
            }
            rows.push(format!(
                "{backend},{workload},{round},{},{},{},{},{},{},{}",
                index + 1,
                engine.label,
                engine.setup.as_micros(),
                first.as_micros(),
                total.as_micros(),
                values[0],
                values[1]
            ));
        }
        for row in rows {
            println!("{row}");
        }
        engines.rotate_left(1);
    }
    Ok(())
}
