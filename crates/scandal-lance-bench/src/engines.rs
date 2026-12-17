use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::StructArray;
use arrow::record_batch::RecordBatch;
use datafusion54::prelude::SessionContext;
use futures::TryStreamExt;
use lance::Dataset;
use lance::datafusion::LanceTableProvider;
use scandal::io::CoalesceConfig;
use scandal::operator::scan::{ScanOrder, ScanRequest};
use scandal::plan::{
    ColumnSelection, FieldOrdinal, IoContext, Plan, RowRestriction, RowSet, col, lit, lt,
};
use scandal_lance_file::LanceFormat;
use scandal_lance_table::LanceTable;
use scandal_tokio::{ScanArrayStream, ScanRuntime};
use tokio::runtime::Handle;
use tokio::task::JoinSet;
use vortex_arrow::ExecuteArrowExt;
use vortex_error::vortex_err;

use crate::Result;
use crate::workload::Query;

pub struct Engines {
    dataset: Arc<Dataset>,
    context: SessionContext,
    runtime: Arc<ScanRuntime>,
    table: Arc<Plan>,
    file: Option<Arc<Plan>>,
}

#[derive(Clone, Copy, Debug)]
pub enum Engine {
    Lance,
    DataFusionLance,
    ScandalTable,
    ScandalFile,
}

pub struct Sample {
    pub seconds: f64,
    pub rows: usize,
    pub bytes: u64,
    pub reads: u64,
}

impl Engines {
    pub async fn open(uri: &str) -> Result<Self> {
        let dataset = Arc::new(Dataset::open(uri).await?);
        let context = SessionContext::new();
        context.register_table(
            "events",
            Arc::new(LanceTableProvider::new_with_ordering(
                Arc::clone(&dataset),
                false,
                false,
                false,
            )),
        )?;

        let runtime = ScanRuntime::builder().build();
        let mut objects = BTreeMap::new();
        for dir in ["data", "_versions"] {
            for entry in Path::new(uri).join(dir).read_dir()? {
                let path = entry?.path();
                if !path.is_file() {
                    continue;
                }
                let key = path
                    .strip_prefix(uri)?
                    .to_str()
                    .ok_or("non-UTF8 path")?
                    .to_owned();
                let (id, _) =
                    runtime.register_local_file(path, 64, Some(CoalesceConfig::nvme()))?;
                objects.insert(
                    key,
                    runtime
                        .scheduler()
                        .object_spec(id)
                        .ok_or("missing object")?,
                );
            }
        }
        let versions = objects
            .keys()
            .map(String::as_str)
            .filter(|s| s.starts_with("_versions/"));
        let manifest = LanceTable::select_manifest(versions, None)?;
        let scope = runtime.scheduler().scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let table = runtime
            .pump()
            .drive_open(LanceTable::open(
                &objects[manifest],
                |key, _| {
                    objects
                        .get(key)
                        .cloned()
                        .ok_or_else(|| vortex_err!("missing {key}"))
                },
                &mut io,
            ))
            .await?
            .plan();
        let mut files = objects.iter().filter(|(key, _)| key.ends_with(".lance"));
        let file = match (files.next(), files.next()) {
            (Some((_, spec)), None) => {
                let node = runtime
                    .pump()
                    .drive_open(LanceFormat.open_file(spec, &mut io))
                    .await?;
                Some(Arc::new(Plan::Lazy(node)))
            }
            _ => None,
        };
        Ok(Self {
            dataset,
            context,
            runtime,
            table,
            file,
        })
    }

    pub fn available(&self, query: &Query) -> Vec<Engine> {
        let mut engines = vec![Engine::Lance, Engine::DataFusionLance, Engine::ScandalTable];
        if query.offsets.is_some() {
            engines.retain(|e| !matches!(e, Engine::DataFusionLance));
        }
        if self.file.is_some() {
            engines.push(Engine::ScandalFile);
        }
        engines
    }

    pub async fn run(&self, engine: Engine, q: &Query, check: Option<i64>) -> Result<Sample> {
        match engine {
            Engine::ScandalTable => self.scandal(&self.table, q, check).await,
            Engine::ScandalFile => {
                self.scandal(self.file.as_ref().ok_or("multiple files")?, q, check)
                    .await
            }
            Engine::Lance | Engine::DataFusionLance => {
                let store = self.dataset.object_store(None).await?;
                store.io_stats_incremental();
                let start = Instant::now();
                let names = q.names();
                let predicate = q
                    .predicate()
                    .map(|(name, bound)| format!("{name} < {bound}"));
                let batches = if let Some(offsets) = &q.offsets {
                    let projection = self.dataset.schema().project(&names)?;
                    vec![self.dataset.take(offsets, projection).await?]
                } else if matches!(engine, Engine::Lance) {
                    let mut scanner = self.dataset.scan();
                    scanner.scan_in_order(false).project(&names)?;
                    if let Some(expr) = predicate {
                        scanner.filter(&expr)?;
                    }
                    if let Some(limit) = q.limit {
                        scanner.limit(Some(limit), None)?;
                    }
                    scanner
                        .try_into_stream()
                        .await?
                        .try_collect::<Vec<_>>()
                        .await?
                } else {
                    let mut sql = format!("SELECT {} FROM events", names.join(", "));
                    if let Some(expr) = predicate {
                        sql.push_str(&format!(" WHERE {expr}"));
                    }
                    if let Some(limit) = q.limit {
                        sql.push_str(&format!(" LIMIT {limit}"));
                    }
                    self.context.sql(&sql).await?.collect().await?
                };
                let seconds = start.elapsed().as_secs_f64();
                let io = store.io_stats_incremental();
                if let Some(rows) = check {
                    q.verify_native(&batches, rows)?;
                }
                Ok(Sample {
                    seconds,
                    rows: batches.iter().map(|b| b.num_rows()).sum(),
                    bytes: io.read_bytes,
                    reads: io.read_iops,
                })
            }
        }
    }

    async fn scandal(&self, plan: &Arc<Plan>, q: &Query, check: Option<i64>) -> Result<Sample> {
        let pump = self.runtime.pump();
        let before = pump.metrics();
        let start = Instant::now();
        let filter = q
            .predicate()
            .map(|(name, bound)| lt(col(name), lit(bound)).bind(plan.dtype()))
            .transpose()?;
        let cols =
            ColumnSelection::from_indices(q.columns.iter().copied().map(FieldOrdinal).collect());
        let request = ScanRequest::project_columns(plan.dtype(), filter, cols)?;
        let (root, order, workers) = if let Some(offsets) = &q.offsets {
            let root = Plan::Selected {
                data: Arc::clone(plan),
                restriction: RowRestriction::Include(RowSet::from_indices(offsets.clone())?),
            };
            (Arc::new(root), ScanOrder::RowOrdered, 1)
        } else {
            (
                Arc::clone(plan),
                ScanOrder::Unordered,
                Handle::current().metrics().num_workers(),
            )
        };
        let mut builder = self.runtime.scan_builder(root, request, order)?;
        if let Some(limit) = q.limit {
            builder = builder.with_row_limit(u64::try_from(limit)?);
        }
        let scan = Arc::new(builder.with_expected_workers(workers).start());
        let partitions = scan.initial_work_units_hint().clamp(1, workers);
        // Reserve participants before the first worker can drain the scan.
        let streams = (0..partitions)
            .map(|_| ScanArrayStream::try_new(Arc::clone(&scan), Arc::clone(pump)))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut tasks = JoinSet::new();
        for stream in streams {
            tasks.spawn(materialize(stream));
        }
        let mut batches = Vec::new();
        while let Some(result) = tasks.join_next().await {
            batches.extend(result??);
        }
        let seconds = start.elapsed().as_secs_f64();
        pump.wait_for_idle().await;
        let after = pump.metrics();
        if let Some(rows) = check {
            q.verify_scandal(&batches, rows)?;
        }
        Ok(Sample {
            seconds,
            rows: batches.iter().map(RecordBatch::num_rows).sum(),
            bytes: after.bytes_read - before.bytes_read,
            reads: after.physical_gets - before.physical_gets,
        })
    }
}

async fn materialize(mut stream: ScanArrayStream) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(array) = stream.try_next().await? {
        let output = array.execute_arrow(None, stream.execution_ctx())?;
        let data = output
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected struct")?;
        batches.push(RecordBatch::from(data));
    }
    Ok(batches)
}
