use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::StructArray;
use arrow::datatypes::Field;
use arrow::record_batch::RecordBatch;
use datafusion54::prelude::{SessionContext, col as df_col, lit as df_lit};
use futures::TryStreamExt;
use lance::Dataset;
use lance::datafusion::LanceTableProvider;
use lance::dataset::scanner::MaterializationStyle;
use lance_core::utils::address::RowAddress;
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
use crate::native_file::NativeFile;
use crate::workload::Query;

pub struct Engines {
    dataset: Arc<Dataset>,
    row_ids: Vec<u64>,
    native_file: Option<NativeFile>,
    context: SessionContext,
    runtime: Arc<ScanRuntime>,
    table: Arc<Plan>,
    file: Option<Arc<Plan>>,
}

#[derive(Clone, Copy, Debug)]
pub enum Engine {
    Lance,
    LanceKnownRowIds,
    LanceAllEarly,
    LanceAllLate,
    LanceFile,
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
    pub async fn open(uri: &str, offsets: &[u64], expected_fragments: usize) -> Result<Self> {
        let dataset = Arc::new(Dataset::open(uri).await?);
        assert_eq!(dataset.fragments().len(), expected_fragments);
        let row_ids = Self::row_ids(&dataset, offsets)?;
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
        let (file, native_file) = match (files.next(), files.next()) {
            (Some((key, spec)), None) => {
                let node = runtime
                    .pump()
                    .drive_open(LanceFormat.open_file(spec, &mut io))
                    .await?;
                (
                    Some(Arc::new(Plan::Lazy(node))),
                    Some(NativeFile::open(&dataset, key).await?),
                )
            }
            _ => (None, None),
        };
        Ok(Self {
            dataset,
            row_ids,
            native_file,
            context,
            runtime,
            table,
            file,
        })
    }

    // The take_rows control starts with internal IDs already known. Only
    // deletion-free, non-stable snapshots map positions directly to addresses.
    fn row_ids(dataset: &Dataset, offsets: &[u64]) -> Result<Vec<u64>> {
        assert!(!dataset.manifest().uses_stable_row_ids());
        let mut ids = Vec::with_capacity(offsets.len());
        let mut start = 0;
        for fragment in dataset.fragments().iter() {
            assert!(fragment.deletion_file.is_none());
            let end =
                start + u64::try_from(fragment.physical_rows.ok_or("missing fragment length")?)?;
            while let Some(&offset) = offsets.get(ids.len()).filter(|&&offset| offset < end) {
                let addr = RowAddress::new_from_parts(
                    u32::try_from(fragment.id)?,
                    u32::try_from(offset - start)?,
                );
                ids.push(u64::from(addr));
            }
            start = end;
        }
        assert_eq!(ids.len(), offsets.len());
        Ok(ids)
    }

    pub fn available(&self, query: &Query) -> Vec<Engine> {
        let mut engines = vec![Engine::Lance, Engine::ScandalTable];
        if query.offsets.is_some() {
            engines.push(Engine::LanceKnownRowIds);
        } else {
            engines.push(Engine::DataFusionLance);
        }
        if query.predicate().is_some() {
            engines.extend([Engine::LanceAllLate, Engine::LanceAllEarly]);
        }
        if self.file.is_some() {
            engines.push(Engine::ScandalFile);
            if query.predicate().is_none() && query.limit.is_none() {
                engines.push(Engine::LanceFile);
            }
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
            Engine::LanceFile => {
                self.native_file
                    .as_ref()
                    .ok_or("multiple files")?
                    .run(q, check)
                    .await
            }
            Engine::Lance
            | Engine::LanceAllLate
            | Engine::LanceAllEarly
            | Engine::LanceKnownRowIds
            | Engine::DataFusionLance => {
                let store = self.dataset.object_store(None).await?;
                store.io_stats_incremental();
                let start = Instant::now();
                let names = q.names();
                let batches = if let Some(offsets) = &q.offsets {
                    let projection = self.dataset.schema().project(&names)?;
                    if matches!(engine, Engine::LanceKnownRowIds) {
                        vec![self.dataset.take_rows(&self.row_ids, projection).await?]
                    } else {
                        vec![self.dataset.take(offsets, projection).await?]
                    }
                } else if !matches!(engine, Engine::DataFusionLance) {
                    let mut scanner = self.dataset.scan();
                    scanner
                        .scan_in_order(false)
                        .project_with_schema(&self.dataset.schema().project(&names)?)?;
                    if let Some((name, bound)) = q.predicate() {
                        scanner.filter_expr(df_col(name).lt(df_lit(bound)));
                        scanner.materialization_style(match engine {
                            Engine::LanceAllLate => MaterializationStyle::AllLate,
                            Engine::LanceAllEarly => MaterializationStyle::AllEarly,
                            _ => MaterializationStyle::Heuristic,
                        });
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
                    if let Some((name, bound)) = q.predicate() {
                        sql.push_str(&format!(" WHERE {name} < {bound}"));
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
        let target = Arc::new(q.output_field());
        let mut tasks = JoinSet::new();
        for stream in streams {
            tasks.spawn(materialize(stream, Arc::clone(&target)));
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

async fn materialize(mut stream: ScanArrayStream, target: Arc<Field>) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(array) = stream.try_next().await? {
        let output = array.execute_arrow(Some(&target), stream.execution_ctx())?;
        let data = output
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected struct")?;
        batches.push(RecordBatch::from(data));
    }
    Ok(batches)
}
