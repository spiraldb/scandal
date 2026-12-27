// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! SQL aliases, readers and per-worker cleanup supplied by the distribution.
use std::sync::Arc;

use scandal::format::FileFormat;
use scandal_duckdb_format::DuckDbFormat;
use scandal_parquet::ParquetFormat;
use scandal_vortex::VortexFormat;
use vortex::error::VortexResult;
use vortex::error::vortex_err;

use crate::SESSION;
use crate::TableScan;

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
    /// entry.
    pub fn file_format(self, args: &[String]) -> VortexResult<Arc<dyn FileFormat>> {
        Ok(match self {
            Self::Vortex => Arc::new(VortexFormat::new(SESSION.clone())),
            Self::Parquet => Arc::new(ParquetFormat::new(SESSION.clone())),
            Self::DuckDb => {
                let table = args
                    .first()
                    .ok_or_else(|| vortex_err!("scandal_duckdb needs a table name"))?;
                Arc::new(DuckDbFormat::table(table.as_str()))
            }
        })
    }
}

impl ScandalFormat {
    pub(crate) fn next(self) -> TableScan {
        let scan = TableScan::next(
            self.extension(),
            self.arguments().len(),
            move |input, object, len, size| {
                Ok(match self {
                    Self::Vortex => scandal_next_vortex::open(object, len, input.session),
                    Self::Parquet => scandal_next_parquet::open(object, len, input.session),
                    Self::DuckDb => {
                        for wal in scandal_next_duckdb::wal_paths(&input.paths[0]) {
                            scandal_next_duckdb::ensure_checkpointed(&wal, size(&wal)?)?;
                        }
                        scandal_next_duckdb::open(object, &input.args[0], input.session)
                    }
                })
            },
        )
        .with_session(SESSION.clone())
        .with_file_replay();
        match self {
            Self::Parquet | Self::Vortex => scan.with_remote_footer_reuse(),
            Self::DuckDb => scan, // The WAL is a separate object.
        }
    }

    pub(crate) fn registration(self) -> TableScan {
        TableScan::files(self.extension(), self.arguments().len(), move |input| {
            self.file_format(input.args)
        })
        .with_session(SESSION.clone())
        .with_file_replay()
    }
}

/// Every built-in table-scan function: its SQL name and format.
pub(crate) const TABLE_SCAN_FUNCTIONS: [(&str, ScandalFormat); 3] = [
    ("scandal_vortex", ScandalFormat::Vortex),
    ("scandal_parquet", ScandalFormat::Parquet),
    ("scandal_duckdb", ScandalFormat::DuckDb),
];
