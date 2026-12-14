//! SQL aliases and argument policy for the bundled readers.
use crate::{ScandalFormat, ScandalTableConfig, TableFormat};
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Result as DFResult, plan_err};
use datafusion::prelude::SessionContext;
use scandal_datafusion_adapter::table_function::{
    ScandalTableFunction as FileFunction, string_literal,
};
use std::sync::Arc;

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

/// A table function opening one file format into a [`crate::ScandalTableProvider`].
///
/// Arguments are string literals: the path, then (for DuckDB) the table name. The path is a local
/// path (globs allowed) or a URL whose object store is registered with the session; a directory or
/// glob selects every file with the format's extension. Local files are read with `pread`, bypassing the
/// object store.
///
/// The call opens file footers while DataFusion plans the query, which happens synchronously, so
/// it must run on a multi-threaded Tokio runtime.
#[derive(Clone, Debug)]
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

    fn function(&self) -> FileFunction {
        let format = self.format;
        let config = self.config.clone();
        let name = self.name();
        FileFunction::with_factory(name.clone(), move |args| {
            let expected = format.table_function_arguments();
            if args.options.len() != expected.len() {
                return plan_err!(
                    "{name} takes {} arguments, got {}",
                    expected.len() + 1,
                    args.options.len() + 1
                );
            }
            let strings = args
                .options
                .iter()
                .map(|expr| string_literal(&name, expr))
                .collect::<DFResult<Vec<_>>>()?;
            let config = format.configure(config.clone(), &strings);
            TableFormat::from(format).registered_file_format(
                &args.config.session(),
                &config,
                args.remote,
            )
        })
        .with_config(self.config.clone().into())
        .with_extensions([self.format.extension()])
    }
}

impl TableFunctionImpl for ScandalTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        self.function().call_with_args(args)
    }
}
