// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! SQL aliases, readers and per-worker cleanup supplied by the distribution.
use crate::TableScan;
use std::sync::Arc;

use scandal::format::FileFormat;
use scandal::plan::LazyNode;
use scandal_duckdb_format::DuckDbFormat;
use scandal_duckdb_format::DuckDbOpenOptions;
use scandal_parquet::ParquetFormat;
use scandal_parquet::pages::trim_thread_local_page_caches;
use scandal_vortex::VortexFileNode;
use scandal_vortex::VortexFormat;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::file::Footer;

use crate::SESSION;
use crate::table_scan::file_spec;

/// A file format this workspace implements, by name.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ScandalFormat {
    /// Vortex files.
    Vortex,
    /// Apache Parquet files.
    Parquet,
    /// One table of each `.duckdb` (v1.5.2) database file, named by the function's `table`
    /// argument.
    DuckDb,
}

impl ScandalFormat {
    /// The conventional file extension, without the dot.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Vortex => "vortex",
            Self::Parquet => "parquet",
            Self::DuckDb => "duckdb",
        }
    }

    /// Names of the `VARCHAR` arguments its table-scan function takes after the path.
    #[must_use]
    pub const fn arguments(self) -> &'static [&'static str] {
        match self {
            Self::DuckDb => &["table"],
            Self::Vortex | Self::Parquet => &[],
        }
    }

    /// The format that opens and plans these files, given one value per [`Self::arguments`]
    /// entry, with the round trips object storage (`remote`) or a local disk suits.
    pub fn file_format(self, args: &[String], remote: bool) -> VortexResult<Arc<dyn FileFormat>> {
        Ok(match self {
            Self::Vortex => Arc::new(VortexFormat::new(SESSION.clone())),
            Self::Parquet => {
                Arc::new(ParquetFormat::new(SESSION.clone()).with_eager_page_indexes(true))
            }
            Self::DuckDb => {
                let table = args
                    .first()
                    .ok_or_else(|| vortex_err!("scandal_duckdb needs a table name"))?;
                let options = if remote {
                    DuckDbOpenOptions::s3()
                } else {
                    DuckDbOpenOptions::new()
                };
                Arc::new(DuckDbFormat::table(table.as_str()).with_open_options(options))
            }
        })
    }
}

impl ScandalFormat {
    pub(crate) fn registration(self) -> TableScan {
        let scan = TableScan::files(self.extension(), self.arguments().len(), move |input| {
            self.file_format(input.args, input.remote)
        })
        .with_session(SESSION.clone())
        .with_file_replay();
        match self {
            Self::Parquet => scan
                .with_remote_footer_reuse()
                .with_worker_cleanup(trim_thread_local_page_caches),
            Self::Vortex => scan.with_remote_footer_reuse(),
            Self::DuckDb => scan,
        }
    }
}

/// Every built-in table-scan function: its SQL name and format.
pub(crate) const TABLE_SCAN_FUNCTIONS: [(&str, ScandalFormat); 4] = [
    ("vortex_table_scan", ScandalFormat::Vortex),
    ("scandal_vortex", ScandalFormat::Vortex),
    ("scandal_parquet", ScandalFormat::Parquet),
    ("scandal_duckdb", ScandalFormat::DuckDb),
];

/// Reuse DuckDB's footer and let the scan request its own zone maps.
pub(crate) fn vortex_file_node(path: &str, footer: &Footer) -> Arc<dyn LazyNode> {
    Arc::new(VortexFileNode::from_footer(
        file_spec(path),
        footer.clone(),
        SESSION.clone(),
    ))
}
