//! [`TableFormat`]: the one format-specific piece of a table-scan function.
//!
//! A table scan lists its files through DuckDB, binds the table's schema from the first file, and
//! then scans every file as a lazy node of one `Plan::Concat`. A format supplies two things: the
//! schema at bind ([`TableFormat::bind`]) and, per query, a lazy plan for each file
//! ([`BoundTable::lazy_file`]). Each query has its own I/O scheduler, whose object ids differ from
//! query to query, so formats cache metadata, never plans.

use std::ops::Range;
use std::sync::Arc;

use scandal::io::ObjectId;
use scandal::io::ObjectSpec;
use scandal::plan::Plan;
use scandal_vortex::VortexQueryPlan;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::scan::selection::Selection;

use super::duckdb::DuckDbTableFormat;
use super::parquet::ParquetFormat;
use super::vortex::VortexFormat;
use crate::native_io::DuckDbIo;
use crate::scan_v3::is_remote_path;

/// A file format that table-scan functions read.
pub(crate) trait TableFormat: Send + Sync + 'static {
    /// The extension DuckDB's glob selects files by, without the dot.
    fn extension(&self) -> &'static str;

    /// Names of the `VARCHAR` arguments after the path.
    fn arguments(&self) -> &'static [&'static str] {
        &[]
    }

    /// Reads the first file's metadata through `io` and binds the table to its schema.
    /// `args` holds one value per [`Self::arguments`] entry.
    fn bind(
        &self,
        first_path: &str,
        args: Vec<String>,
        io: &DuckDbIo,
    ) -> VortexResult<Arc<dyn BoundTable>>;
}

/// A table bound to its schema, ready to scan any of its files.
pub(crate) trait BoundTable: Send + Sync {
    /// The table's schema, a struct.
    fn dtype(&self) -> &DType;

    /// Rows in the first file, to estimate the table's cardinality.
    fn first_file_row_count(&self) -> u64;

    /// An unopened plan for the file at `path`, whose reads go to `object_id` on the query's
    /// scheduler. It must open nothing until the scan expands it.
    fn lazy_file(
        &self,
        path: &Arc<str>,
        object_id: ObjectId,
        query: &TableQuery<'_>,
    ) -> VortexResult<Arc<Plan>>;
}

/// What a query asks of every file.
pub(crate) struct TableQuery<'a> {
    /// The query's compiled projection and filter.
    pub plan: &'a Arc<VortexQueryPlan>,
    /// Rows of each file to scan, from a `file_row_number` filter.
    pub row_range: Option<Range<u64>>,
    /// Rows of each file to keep, from a `file_row_number` filter.
    pub selection: &'a Selection,
    /// Expected number of concurrent worker threads scanning this table.
    pub expected_workers: usize,
}

impl TableQuery<'_> {
    /// Fails unless the query scans whole files. Only Vortex lowers per-file row filters; the
    /// table-scan functions advertise no `file_row_number` column, so none should arrive.
    pub(crate) fn ensure_whole_files(&self, format: &str) -> VortexResult<()> {
        if self.row_range.is_some() || !matches!(self.selection, Selection::All) {
            vortex_bail!("{format} table scans do not support file row filters");
        }
        Ok(())
    }
}

/// The scheduler spec for a table file: object-store or local-disk read sizing.
pub(crate) fn file_spec(path: &str) -> ObjectSpec {
    if is_remote_path(path) {
        ObjectSpec::object_storage(path, None)
    } else {
        ObjectSpec::nvme(path, None)
    }
}

/// A [`TableFormat`] as C++ holds it: a thin pointer to a static wide pointer.
pub(crate) type FormatRef = &'static &'static dyn TableFormat;

/// Vortex, as `vortex_table_scan` and `scandal_vortex` read it.
pub(crate) static VORTEX: &dyn TableFormat = &VortexFormat;
/// Parquet, as `scandal_parquet` reads it.
pub(crate) static PARQUET: &dyn TableFormat = &ParquetFormat;
/// Tables in `.duckdb` database files, as `scandal_duckdb` reads them.
pub(crate) static DUCKDB: &dyn TableFormat = &DuckDbTableFormat;

/// Every table-scan function: its SQL name and format.
pub(crate) const TABLE_SCAN_FUNCTIONS: [(&str, FormatRef); 4] = [
    ("vortex_table_scan", &VORTEX),
    ("scandal_vortex", &VORTEX),
    ("scandal_parquet", &PARQUET),
    ("scandal_duckdb", &DUCKDB),
];
