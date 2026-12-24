//! A `.duckdb` file DuckDB writes with two tables, and helpers to open, plan and scan it.

use std::cell::Cell;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use scandal::format::{ExpansionRequest, FileFormat};
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::LazyNode;
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, Plan, bound};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::format::DuckDbFormat;
use crate::{DuckDbDatabase, DuckDbPlanBuilder, DuckDbSession};

/// Columns of both tables: `id` (`0..300_000`), `v` (`id * 3`, null every fifth row) and
/// `tail` (`id`, null from row `245_760` on, so the last `RowGroup` is all null).
pub(super) const COLUMNS: [&str; 3] = ["id", "v", "tail"];
pub(super) const ROWS: i64 = 300_000;

/// A row: one optional value per column of [`COLUMNS`].
pub(super) type Row = [Option<i64>; 3];

/// Evaluates `body` with `io` bound to a fresh `IoContext` on the fixture's scheduler.
macro_rules! with_io {
    ($fixture:expr, $io:ident, $body:expr) => {{
        let scope = $fixture.scheduler.scope();
        let mut session = scope.session();
        let mut $io = IoContext::new(&scope, &mut session);
        $body
    }};
}

/// One file holding `plain` and `deleted`, which loses every seventh row and `130_000..131_000`.
pub(super) struct Fixture {
    pub(super) scheduler: Arc<IoScheduler>,
    pub(super) driver: MemoryObjectDriver,
    pub(super) object: ObjectId,
    pub(super) delay: Duration,
    pub(super) waves: Cell<usize>,
}

impl Fixture {
    pub(super) fn new() -> VortexResult<Self> {
        let dir = tempfile::tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
        let path = dir.path().join("format.duckdb");
        let select = "SELECT i AS id, CASE WHEN i % 5 = 0 THEN NULL ELSE i * 3 END AS v, \
                      CASE WHEN i >= 245760 THEN NULL ELSE i END AS tail FROM range(300000) t(i)";
        run_duckdb(
            &path,
            &format!(
                "SET threads TO 1; CREATE TABLE plain AS {select}; CREATE TABLE deleted AS {select}; \
                 CHECKPOINT; DELETE FROM deleted WHERE id % 7 = 0 OR (id >= 130000 AND id < 131000); \
                 CHECKPOINT;"
            ),
        )?;
        let bytes = Bytes::from(std::fs::read(&path).map_err(|e| vortex_err!("read: {e}"))?);
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("format.duckdb"),
            16,
            None,
            Some(u64::try_from(bytes.len()).unwrap_or(0)),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(object, bytes);
        Ok(Self {
            scheduler,
            driver,
            object,
            delay: Duration::ZERO,
            waves: Cell::new(0),
        })
    }

    fn drive(&self, limit: usize) -> VortexResult<()> {
        if self.driver.drive_sync(&self.scheduler, limit)? > 0 {
            self.waves.set(self.waves.get() + 1);
            // One round trip per nonempty submission, before the driver
            // can poll its completions or issue dependent requests.
            if !self.delay.is_zero() {
                thread::sleep(self.delay);
            }
        }
        Ok(())
    }

    /// Polls `fut`, pumping the in-memory driver until it completes.
    pub(super) fn block_on<T>(
        &self,
        fut: impl Future<Output = VortexResult<T>>,
    ) -> VortexResult<T> {
        let mut fut = std::pin::pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..4_096 {
            if let Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
                return res;
            }
            self.drive(64)?;
        }
        vortex_bail!("I/O did not complete")
    }

    pub(super) fn open(&self, table: &str) -> VortexResult<Arc<dyn LazyNode>> {
        let format = DuckDbFormat::table(table);
        let spec = self
            .scheduler
            .object_spec(self.object)
            .ok_or_else(|| vortex_err!("the object is not registered"))?;
        with_io!(self, io, self.block_on(format.open(&spec, &mut io))).map(|f| f.into_node())
    }

    pub(super) fn plan(
        &self,
        table: &str,
        request: &ExpansionRequest,
    ) -> VortexResult<(Arc<Plan>, u64)> {
        let metadata = self.open(table)?;
        let file_plan = with_io!(
            self,
            io,
            self.block_on(scandal::format::ExpandedFile::expand(
                metadata.as_ref(),
                request,
                &mut io
            ))
        )?;
        Ok((file_plan.plan, file_plan.dynamic_zones_pruned))
    }

    /// The plan the DataFusion bridge builds: every `RowGroup`, pruned only by the scan.
    pub(super) fn bridge_plan(&self, table: &str) -> VortexResult<Arc<Plan>> {
        let db = with_io!(
            self,
            io,
            self.block_on(DuckDbDatabase::open(self.object, &mut io))
        )?;
        let meta = db
            .catalog()
            .table(table)
            .ok_or_else(|| vortex_err!("no table {table}"))?;
        DuckDbPlanBuilder::new(
            self.object,
            Arc::new(meta.clone()),
            Arc::clone(db.metadata_store()),
        )
        .build()
    }

    /// Scans `plan` in row order, returning every emitted row.
    pub(super) fn scan(
        &self,
        plan: Arc<Plan>,
        host_request: ScanRequest,
    ) -> VortexResult<Vec<Row>> {
        self.scan_with_options(plan, host_request, ScanOptions::new())
    }

    pub(super) fn scan_with_options(
        &self,
        plan: Arc<Plan>,
        host_request: ScanRequest,
        options: ScanOptions,
    ) -> VortexResult<Vec<Row>> {
        let session = DuckDbSession::new();
        let scan = Scan::builder_with_scheduler(
            plan,
            host_request,
            Arc::clone(&self.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(options)
        .with_session(session.clone())
        .start();
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => batches.push(batch),
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            }
            self.drive(32)?;
        }
        let mut ctx = session.create_execution_ctx();
        let mut rows = Vec::new();
        for batch in batches {
            let batch = batch.execute::<StructArray>(&mut ctx)?;
            let columns = (0..COLUMNS.len())
                .map(|i| optional_i64s(batch.unmasked_field(i), &mut ctx))
                .collect::<VortexResult<Vec<_>>>()?;
            rows.extend((0..batch.len()).map(|r| [columns[0][r], columns[1][r], columns[2][r]]));
        }
        Ok(rows)
    }
}

pub(super) fn run_duckdb(path: &Path, sql: &str) -> VortexResult<()> {
    let bin = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| {
        let brew = "/opt/homebrew/bin/duckdb";
        if Path::new(brew).exists() {
            brew
        } else {
            "duckdb"
        }
        .to_string()
    });
    let out = Command::new(&bin)
        .arg(path)
        .args(["-c", sql])
        .output()
        .map_err(|e| vortex_err!("spawn {bin}: {e}"))?;
    if !out.status.success() {
        vortex_bail!("duckdb failed: {}", String::from_utf8_lossy(&out.stderr));
    }
    Ok(())
}

pub(super) fn optional_i64s(
    array: &ArrayRef,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<Vec<Option<i64>>> {
    let mask = array.validity()?.execute_mask(array.len(), ctx)?;
    let values = array.clone().execute::<PrimitiveArray>(ctx)?;
    Ok(values
        .as_slice::<i64>()
        .iter()
        .enumerate()
        .map(|(i, &v)| mask.value(i).then_some(v))
        .collect())
}

pub(super) fn col(dtype: &DType, name: &str) -> BoundExpression {
    bound::col(name, dtype.clone())
}

pub(super) fn build_request(
    dtype: &DType,
    filter: Option<BoundExpression>,
) -> VortexResult<ScanRequest> {
    ScanRequest::project_columns(
        dtype,
        filter,
        ColumnSelection::from_indices((0..COLUMNS.len()).map(FieldOrdinal).collect()),
    )
}
