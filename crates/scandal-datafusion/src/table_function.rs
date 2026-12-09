//! `scandal_*` SQL table functions: `SELECT * FROM scandal_parquet('s3://bucket/lineitem/')`.
//!
//! Each call resolves its path like a `ListingTable` does: a file or directory on any object store
//! registered with the session, or a glob over local files and returns one [`ScandalTableProvider`] over every
//! matching file. ScanDAL concatenates the files itself, so there is no `FileFormat` and no
//! per-file `DataSourceExec`: one [`ScandalExec`](crate::ScandalExec) scans them all.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{
    DataFusionError, Result as DFResult, ScalarValue, plan_datafusion_err, plan_err,
};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::local::LocalFileSystem;
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::provider::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
};

/// Registers `scandal_parquet(path)`, `scandal_vortex(path)` and, with the `duckdb` feature,
/// `scandal_duckdb(path, table)` on `ctx`, each with the default [`ScandalTableConfig`].
pub fn register_scandal_table_functions(ctx: &SessionContext) {
    for format in [ScandalFormat::Parquet, ScandalFormat::Vortex] {
        let function = ScandalTableFunction::new(format);
        ctx.register_udtf(&function.name(), Arc::new(function));
    }
    #[cfg(feature = "duckdb")]
    {
        let function = ScandalTableFunction::new(ScandalFormat::DuckDb);
        ctx.register_udtf(&function.name(), Arc::new(function));
    }
}

/// A table function opening one file format into a [`ScandalTableProvider`].
///
/// Arguments are string literals: the path, then (for DuckDB) the table name. The path is a local
/// path (globs allowed) or a URL whose object store is registered with the session; a directory or
/// glob selects every file with the format's extension. Local files are read with `pread`, bypassing the
/// object store.
///
/// The call opens file footers while DataFusion plans the query, which happens synchronously, so
/// it must run on a multi-threaded Tokio runtime.
#[derive(Clone)]
pub struct ScandalTableFunction {
    format: ScandalFormat,
    config: ScandalTableConfig,
}

impl ScandalTableFunction {
    /// A table function for `format` with the default [`ScandalTableConfig`].
    #[must_use]
    pub fn new(format: ScandalFormat) -> Self {
        Self {
            format,
            config: ScandalTableConfig::default(),
        }
    }

    /// Uses `config` for every table the function opens.
    #[must_use]
    pub fn with_config(mut self, config: ScandalTableConfig) -> Self {
        self.config = config;
        self
    }

    /// The conventional SQL name: `scandal_` followed by the format's extension.
    #[must_use]
    pub fn name(&self) -> String {
        format!("scandal_{}", self.format.extension())
    }

    /// Positional arguments after the path.
    fn extra_arguments(&self) -> &'static [&'static str] {
        match self.format {
            #[cfg(feature = "duckdb")]
            ScandalFormat::DuckDb => &["table"],
            _ => &[],
        }
    }

    /// The provider config for one call: the function's config plus any per-call arguments.
    fn table_config(&self, args: &[String]) -> ScandalTableConfig {
        #[cfg(feature = "duckdb")]
        if self.format == ScandalFormat::DuckDb {
            return ScandalTableConfig {
                duckdb_table: args.first().cloned(),
                ..self.config.clone()
            };
        }
        let _ = args;
        self.config.clone()
    }

    async fn open(
        &self,
        session: &dyn Session,
        path: &str,
        args: &[String],
    ) -> DFResult<ScandalTableProvider> {
        let config = self.table_config(args);
        let url = ListingTableUrl::parse(path)?;
        let store = session.runtime_env().object_store(url.object_store())?;
        // An explicit file is taken whatever its extension; a directory or glob (both parse to a
        // collection) selects files by it.
        let extension = if url.is_collection() {
            format!(".{}", self.format.extension())
        } else {
            String::new()
        };
        let mut entries: Vec<ScandalObjectEntry> = url
            .list_all_files(session, store.as_ref(), &extension)
            .await?
            .map_ok(|meta| ScandalObjectEntry::with_size(meta.location, meta.size))
            .try_collect()
            .await?;
        if entries.is_empty() {
            return plan_err!(
                "{}: no {} files at '{path}'",
                self.name(),
                self.format.extension()
            );
        }
        entries.sort_by(|a, b| a.path.as_ref().cmp(b.path.as_ref()));

        if url.scheme() == "file" {
            let fs = LocalFileSystem::new();
            let paths = entries
                .iter()
                .map(|entry| fs.path_to_filesystem(&entry.path))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
            ScandalTableProvider::try_from_local_paths(self.format, paths, config).await
        } else {
            ScandalTableProvider::try_from_object_store(self.format, store, entries, config).await
        }
    }
}

impl fmt::Debug for ScandalTableFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalTableFunction")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

impl TableFunctionImpl for ScandalTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let name = self.name();
        match self.format {
            ScandalFormat::Mixed => return plan_err!("{name}: mixed tables are not path-based"),
            #[cfg(feature = "iceberg")]
            ScandalFormat::Iceberg => {
                return plan_err!("{name}: Iceberg tables are not path-based");
            }
            _ => {}
        }
        let expected = 1 + self.extra_arguments().len();
        let exprs = args.exprs();
        if exprs.len() != expected {
            let names = std::iter::once("path")
                .chain(self.extra_arguments().iter().copied())
                .collect::<Vec<_>>()
                .join(", ");
            return plan_err!(
                "{name}({names}) takes {expected} arguments, got {}",
                exprs.len()
            );
        }
        let strings = exprs
            .iter()
            .map(|expr| string_literal(&name, expr))
            .collect::<DFResult<Vec<_>>>()?;
        let provider = block_on_planning_thread(
            &name,
            self.open(args.session(), &strings[0], &strings[1..]),
        )??;
        Ok(Arc::new(provider))
    }
}

fn string_literal(function: &str, expr: &Expr) -> DFResult<String> {
    match expr {
        Expr::Literal(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
            _,
        ) => Ok(s.clone()),
        other => plan_err!("{function} arguments must be string literals, got {other}"),
    }
}

/// Runs `fut` to completion from DataFusion's synchronous planning call.
///
/// The footers are read on the caller's runtime, where the provider's I/O pump also lives, so
/// this moves the current worker aside with `block_in_place`. That needs a multi-threaded runtime;
/// on a current-thread runtime the pump could never run, so the call fails instead of hanging.
fn block_on_planning_thread<F: Future>(function: &str, fut: F) -> DFResult<F::Output> {
    let handle = Handle::try_current()
        .map_err(|_| plan_datafusion_err!("{function} must be planned inside a Tokio runtime"))?;
    if handle.runtime_flavor() == RuntimeFlavor::CurrentThread {
        return plan_err!(
            "{function} opens files while planning and needs a multi-threaded Tokio runtime; \
             register a ScandalTableProvider instead on a current-thread runtime"
        );
    }
    Ok(tokio::task::block_in_place(|| handle.block_on(fut)))
}
