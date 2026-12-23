//! DataFusion-native file listing and binding. SQL policy belongs to the application.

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

use crate::formats::ScandalFormat;
use crate::provider::{ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider};
use scandal::format::FileFormat;

/// Registers `scandal_parquet(path)`, `scandal_vortex(path)` and `scandal_duckdb(path, table)`
/// on `ctx` for every bundled format enabled via Cargo features, each with the default
/// [`ScandalTableConfig`].
pub fn register_scandal_table_functions(ctx: &SessionContext) {
    let _ = ctx;
    #[cfg(feature = "parquet")]
    ScandalTableFunction::for_format(ScandalFormat::Parquet).register(ctx);
    #[cfg(feature = "vortex")]
    ScandalTableFunction::for_format(ScandalFormat::Vortex).register(ctx);
    #[cfg(feature = "duckdb")]
    ScandalTableFunction::for_format(ScandalFormat::DuckDb).register(ctx);
}

/// DataFusion supplies native expressions following the path argument.
/// The factory may select a different configured reader on every bind.
pub struct FileArguments<'a> {
    pub session: &'a dyn Session,
    pub path: &'a str,
    pub remote: bool,
    pub options: &'a [Expr],
    pub config: &'a ScandalTableConfig,
}

type Factory = dyn Fn(FileArguments<'_>) -> DFResult<Arc<dyn FileFormat>> + Send + Sync;

/// A path-first table function. Configure the SQL alias and collection
/// extensions separately from the reader. An explicit file bypasses suffix
/// matching. An empty extension list accepts every file.
#[derive(Clone)]
pub struct ScandalTableFunction {
    name: String,
    extensions: Vec<String>,
    factory: Arc<Factory>,
    config: ScandalTableConfig,
}

impl ScandalTableFunction {
    pub fn new(name: impl Into<String>, reader: Arc<dyn FileFormat>) -> Self {
        Self::with_factory(name, move |args| {
            if !args.options.is_empty() {
                return plan_err!("expected a single path argument");
            }
            Ok(Arc::clone(&reader))
        })
    }

    /// Builds a table function for a bundled [`ScandalFormat`] (`scandal_<ext>`).
    #[must_use]
    pub fn for_format(format: ScandalFormat) -> Self {
        let name = format!("scandal_{}", format.extension());
        let fn_name = name.clone();
        Self::with_factory(name, move |args| {
            let expected = format.table_function_arguments();
            if args.options.len() != expected.len() {
                return plan_err!(
                    "{fn_name} takes {} arguments, got {}",
                    expected.len() + 1,
                    args.options.len() + 1
                );
            }
            let strings = args
                .options
                .iter()
                .map(|expr| string_literal(&fn_name, expr))
                .collect::<DFResult<Vec<_>>>()?;
            let config = format.configure(args.config.clone(), &strings);
            format.file_format(&args.config.resolve_session(), &config)
        })
        .with_extensions([format.extension()])
    }

    pub fn with_factory(
        name: impl Into<String>,
        factory: impl Fn(FileArguments<'_>) -> DFResult<Arc<dyn FileFormat>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            extensions: Vec::new(),
            factory: Arc::new(factory),
            config: ScandalTableConfig::default(),
        }
    }

    #[must_use]
    pub fn with_extensions(
        mut self,
        extensions: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Self {
        self.extensions = extensions
            .into_iter()
            .map(|s| s.as_ref().trim_start_matches('.').to_owned())
            .collect();
        self
    }

    #[must_use]
    pub fn with_config(mut self, config: ScandalTableConfig) -> Self {
        self.config = config;
        self
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn register(self, ctx: &SessionContext) {
        let name = self.name.clone();
        ctx.register_udtf(&name, Arc::new(self));
    }

    async fn open(
        &self,
        session: &dyn Session,
        path: &str,
        options: &[Expr],
    ) -> DFResult<ScandalTableProvider> {
        let url = ListingTableUrl::parse(path)?;
        let store = session.runtime_env().object_store(url.object_store())?;
        let mut config = self.config.clone();
        config
            .vortex_session
            .get_or_insert_with(crate::default_scandal_session);
        let reader = (self.factory)(FileArguments {
            session,
            path,
            remote: url.scheme() != "file",
            options,
            config: &config,
        })?;
        let mut entries: Vec<ScandalObjectEntry> = url
            .list_all_files(session, store.as_ref(), "")
            .await?
            .map_ok(ScandalObjectEntry::from)
            .try_collect()
            .await?;
        if url.is_collection() && !self.extensions.is_empty() {
            entries.retain(|entry| {
                entry
                    .path()
                    .extension()
                    .is_some_and(|ext| self.extensions.iter().any(|s| s.eq_ignore_ascii_case(ext)))
            });
        }
        if entries.is_empty() {
            let kind = self.extensions.join("/");
            return plan_err!("{}: no {kind} files at '{path}'", self.name());
        }
        entries.sort_by(|a, b| a.path().cmp(b.path()));

        if url.scheme() == "file" {
            let fs = LocalFileSystem::new();
            let paths = entries
                .iter()
                .map(|entry| fs.path_to_filesystem(entry.path()))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| DataFusionError::ObjectStore(Box::new(e)))?;
            ScandalTableProvider::try_from_local_paths(reader, paths, config).await
        } else {
            ScandalTableProvider::try_from_object_store(reader, store, entries, config).await
        }
    }
}

impl fmt::Debug for ScandalTableFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalTableFunction")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl TableFunctionImpl for ScandalTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let Some((first, options)) = args.exprs().split_first() else {
            return plan_err!("{} requires a path", self.name());
        };
        let path = string_literal(self.name(), first)?;
        let provider =
            block_on_planning_thread(self.name(), self.open(args.session(), &path, options))??;
        Ok(Arc::new(provider))
    }
}

pub fn string_literal(function: &str, expr: &Expr) -> DFResult<String> {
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
