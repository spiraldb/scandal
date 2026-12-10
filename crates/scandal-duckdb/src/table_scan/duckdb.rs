//! [`DuckDbTableFormat`]: one table of `.duckdb` database files, for `scandal_duckdb`.

use std::sync::Arc;

use scandal::io::ObjectId;
use scandal::plan::IoCx;
use scandal::plan::Plan;
use scandal_duckdb_format::DuckDbDatabase;
use scandal_duckdb_format::DuckDbLazyTable;
use scandal_duckdb_format::DuckDbOpenOptions;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::error::vortex_err;

use super::format::BoundTable;
use super::format::TableFormat;
use super::format::TableQuery;
use super::format::file_spec;
use crate::native_io::DuckDbIo;
use crate::scan_v3::is_remote_path;

/// A named table in `.duckdb` database files, which must all define it the same way.
pub(crate) struct DuckDbTableFormat;

impl TableFormat for DuckDbTableFormat {
    fn extension(&self) -> &'static str {
        "duckdb"
    }

    fn arguments(&self) -> &'static [&'static str] {
        &["table"]
    }

    fn bind(
        &self,
        first_path: &str,
        args: Vec<String>,
        io: &DuckDbIo,
    ) -> VortexResult<Arc<dyn BoundTable>> {
        let table_name = args
            .into_iter()
            .next()
            .ok_or_else(|| vortex_err!("scandal_duckdb needs a table name"))?;
        let object = io.register_object(file_spec(first_path));
        let scheduler = Arc::clone(io.scheduler());
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut cx = IoCx::new(&scheduler, &mut session, Some(&scope));
        let database = io.block_on(DuckDbDatabase::open_with_options(
            object.id(),
            open_options(first_path),
            &mut cx,
        ))?;
        let plan = database.table_plan(&table_name)?;
        Ok(Arc::new(DuckDbTable {
            table_name,
            dtype: plan.dtype().clone(),
            first_file_row_count: plan.row_count(),
        }))
    }
}

/// Open options suited to where the file lives.
fn open_options(path: &str) -> DuckDbOpenOptions {
    if is_remote_path(path) {
        DuckDbOpenOptions::s3()
    } else {
        DuckDbOpenOptions::new()
    }
}

struct DuckDbTable {
    table_name: String,
    dtype: DType,
    first_file_row_count: u64,
}

impl BoundTable for DuckDbTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn first_file_row_count(&self) -> u64 {
        self.first_file_row_count
    }

    fn lazy_file(
        &self,
        path: &Arc<str>,
        object_id: ObjectId,
        query: &TableQuery<'_>,
    ) -> VortexResult<Arc<Plan>> {
        query.ensure_whole_files("DuckDB")?;
        // Use the first file's row count as the estimate for lazy tables.
        Ok(DuckDbLazyTable::new(
            object_id,
            self.table_name.clone(),
            self.dtype.clone(),
            self.first_file_row_count,
            open_options(path),
        )
        .into_plan())
    }
}
