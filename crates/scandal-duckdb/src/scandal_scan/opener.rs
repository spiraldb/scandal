//! [`TableOpener`]: the one format-specific piece of a `scandal_*` table function.
//!
//! An opener turns a path (plus any extra positional arguments) into a ScanDAL [`Plan`] and says
//! where the plan's bytes live. Everything after that is shared by [`ScandalScan`]: blueprint
//! compilation, projection and filter pushdown, worker threads, and export into DuckDB vectors.
//!
//! [`ScandalScan`]: super::ScandalScan

mod duckdb;
mod parquet;
mod vortex;

use std::fs::File;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::SystemTime;

use scandal::compile::Blueprint;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::Plan;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

pub use self::duckdb::DuckDbTableOpener;
pub use self::parquet::ParquetOpener;
pub use self::vortex::VortexOpener;
use super::http_driver::{HttpRangeDriver, http_head_len_sync, is_http_url};
use super::prefetch::stage_plan_reads;
use super::runtime::{MAX_DUCKDB_SCAN_THREADS, shared_runtime};

/// Concurrent range requests per HTTP object while scanning.
const HTTP_MAX_IN_FLIGHT: usize = 64;

/// Opens one table source for the generic [`ScandalScan`](super::ScandalScan) table function.
///
/// [`open`](Self::open) runs at DuckDB bind time. Implementations should cache what they build
/// across queries, keyed so that a changed file is re-opened.
pub trait TableOpener: 'static {
    /// Names of the positional `VARCHAR` arguments that follow the path, e.g. `["table"]`.
    const ARGUMENTS: &'static [&'static str] = &[];

    /// Opens `path` into a scannable table. `args` holds one value per [`Self::ARGUMENTS`] entry.
    fn open(path: &str, args: &[String]) -> VortexResult<OpenedTable>;

    /// Stages the reads a remote scan of `plan` will issue: announces them, and prefetches them
    /// when `blueprint` has no filter. Returns the number of prefetches staged.
    ///
    /// The default walks the plan's leaves, skipping zones that in-memory evidence falsifies.
    fn stage_remote_reads(
        plan: &Plan,
        blueprint: &Blueprint,
        scheduler: &Arc<IoScheduler>,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        stage_plan_reads(plan, blueprint, scheduler, session, scope)
    }
}

/// A table opened by a [`TableOpener`]: its ScanDAL plan and the object its leaves read.
pub struct OpenedTable {
    /// The table's plan. Its root dtype must be a struct; its fields become DuckDB columns.
    pub plan: Arc<Plan>,
    /// Where the plan's object lives.
    pub backing: TableBacking,
    /// Length of the object in bytes.
    pub file_len: u64,
    /// Identity the object is registered under; stable while the object is unchanged.
    pub identity: ObjectIdentity,
    /// Id the plan's leaves read through, from the shared runtime's scheduler.
    pub object_id: ObjectId,
}

/// Where a table's bytes live.
#[derive(Clone)]
pub enum TableBacking {
    /// A local file, read with positional reads.
    Local(Arc<File>),
    /// An `http://` URL, read with range requests.
    Http(String),
}

impl TableBacking {
    /// Opens `path` as a local file or, for `http://` URLs, `HEAD`s it.
    /// Returns the backing, the object length, and the file's modification time when known.
    pub(crate) fn open(path: &str) -> VortexResult<(Self, u64, Option<SystemTime>)> {
        if is_http_url(path) {
            let len = http_head_len_sync(path)?;
            return Ok((Self::Http(path.to_owned()), len, None));
        }
        let file = File::open(path).map_err(|e| vortex_err!("failed to open '{path}': {e}"))?;
        let meta = file
            .metadata()
            .map_err(|e| vortex_err!("failed to stat '{path}': {e}"))?;
        Ok((
            Self::Local(Arc::new(file)),
            meta.len(),
            meta.modified().ok(),
        ))
    }

    /// The scheduler spec for scanning this backing's object: range coalescing and read
    /// concurrency suited to its storage. The [`ObjectId`] follows from `identity` alone.
    pub(crate) fn scan_spec(&self, identity: ObjectIdentity, len: u64) -> ObjectSpec {
        let max_in_flight = match self {
            Self::Local(_) => MAX_DUCKDB_SCAN_THREADS,
            Self::Http(_) => HTTP_MAX_IN_FLIGHT,
        };
        self.spec(identity, len, max_in_flight)
    }

    /// The scheduler spec for reading this backing's metadata at bind time.
    pub(crate) fn open_spec(&self, identity: ObjectIdentity, len: u64) -> ObjectSpec {
        self.spec(identity, len, MAX_DUCKDB_SCAN_THREADS)
    }

    fn spec(&self, identity: ObjectIdentity, len: u64, max_in_flight: usize) -> ObjectSpec {
        let coalesce = match self {
            Self::Local(_) => CoalesceConfig::nvme(),
            Self::Http(_) => CoalesceConfig::object_store(),
        };
        ObjectSpec::new(identity, max_in_flight, Some(coalesce), Some(len))
    }

    /// An I/O driver serving `object_id` (of `len` bytes) from this backing.
    pub(crate) fn driver(&self, object_id: ObjectId, len: u64) -> Arc<dyn HostIoDriver> {
        match self {
            Self::Local(file) => {
                let driver = LocalFileDriver::new();
                driver.insert(object_id, Arc::clone(file), len);
                Arc::new(driver)
            }
            Self::Http(url) => {
                let driver = HttpRangeDriver::new();
                driver.insert(object_id, url.clone(), len);
                Arc::new(driver)
            }
        }
    }

    /// Registers the object with the shared runtime, with a driver, so it can be read at bind.
    pub(crate) fn register(&self, identity: ObjectIdentity, len: u64) -> ObjectId {
        let spec = self.open_spec(identity, len);
        let object_id = shared_runtime().scheduler().register(spec.clone());
        shared_runtime().register_custom_object(spec, self.driver(object_id, len));
        object_id
    }
}

/// Cache key for a single-object table: the object is unchanged while path, length and
/// modification time are.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct FileStatKey {
    pub path: String,
    pub file_len: u64,
    pub modified: Option<SystemTime>,
}

impl FileStatKey {
    pub(crate) fn object_identity(&self) -> ObjectIdentity {
        let mod_ns = self
            .modified
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map_or(0u128, |d| d.as_nanos());
        ObjectIdentity::named(format!("{}@len={}:mod={mod_ns}", self.path, self.file_len))
    }
}

/// Drives a sans-IO metadata future to completion with synchronous reads on the shared runtime.
pub(crate) fn drive_sans_io_sync<T>(
    scheduler: &IoScheduler,
    fut: impl Future<Output = VortexResult<T>>,
) -> VortexResult<T> {
    let driver = shared_runtime().io_router();
    let mut pinned = Box::pin(fut);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..16_384 {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(res) => return res,
            Poll::Pending => {
                // Progress is observed by the next poll; the count is informational.
                let _ = driver.drive_sync(scheduler, 64);
            }
        }
    }
    vortex_bail!("sans-IO metadata open exceeded 16,384 synchronous read iterations")
}
