// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! The file formats this extension names, and the one place they map to [`FileFormat`]s.
//!
//! Everything else in the crate reads files through [`FileFormat`] and [`LazyNode`] alone. A
//! table-scan function is a [`TableFormat`]: a format this workspace implements, picked by name
//! ([`ScandalFormat`]), or any caller's [`FileFormat`]. Its SQL arguments after the path (a
//! `.duckdb` file's table name) and whether its files live in object storage decide the
//! [`FileFormat`] each scan reads with.

use std::fmt;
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
use vortex::io::runtime::BlockingRuntime as _;
use vortex::layout::segments::SegmentSource;

use crate::RUNTIME;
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
            // A table scan keeps every file it opens for later scans (`TableFiles`), so each
            // opens with the page indexes those scans plan from.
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

/// How a table-scan function reads its files: a [`ScandalFormat`] by name, or any
/// [`FileFormat`].
#[derive(Clone)]
pub enum TableFormat {
    /// A format this workspace implements.
    Named(ScandalFormat),
    /// A caller's own format, which takes no arguments after the path.
    Custom(Arc<dyn FileFormat>),
}

impl TableFormat {
    /// The extension DuckDB's glob selects files by, without the dot.
    #[must_use]
    pub fn extension(&self) -> &'static str {
        match self {
            Self::Named(format) => format.extension(),
            Self::Custom(format) => format.extension(),
        }
    }

    /// Names of the `VARCHAR` arguments after the path.
    #[must_use]
    pub fn arguments(&self) -> &'static [&'static str] {
        match self {
            Self::Named(format) => format.arguments(),
            Self::Custom(_) => &[],
        }
    }

    /// The format that opens and plans the files of one scan, as [`ScandalFormat::file_format`]
    /// resolves a named one.
    pub fn file_format(&self, args: &[String], remote: bool) -> VortexResult<Arc<dyn FileFormat>> {
        match self {
            Self::Named(format) => format.file_format(args, remote),
            Self::Custom(format) => Ok(Arc::clone(format)),
        }
    }
}

impl fmt::Debug for TableFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Named(format) => format.fmt(f),
            Self::Custom(format) => f.write_str(format.name()),
        }
    }
}

impl From<ScandalFormat> for TableFormat {
    fn from(format: ScandalFormat) -> Self {
        Self::Named(format)
    }
}

impl From<Arc<dyn FileFormat>> for TableFormat {
    fn from(format: Arc<dyn FileFormat>) -> Self {
        Self::Custom(format)
    }
}

/// A [`TableFormat`] as C++ holds it: a pointer DuckDB keeps for as long as the process runs.
pub(crate) type FormatRef = &'static TableFormat;

static VORTEX: TableFormat = TableFormat::Named(ScandalFormat::Vortex);
static PARQUET: TableFormat = TableFormat::Named(ScandalFormat::Parquet);
static DUCKDB: TableFormat = TableFormat::Named(ScandalFormat::DuckDb);

/// Every built-in table-scan function: its SQL name and format.
pub(crate) const TABLE_SCAN_FUNCTIONS: [(&str, FormatRef); 4] = [
    ("vortex_table_scan", &VORTEX),
    ("scandal_vortex", &VORTEX),
    ("scandal_parquet", &PARQUET),
    ("scandal_duckdb", &DUCKDB),
];

/// The metadata of the Vortex file at `path`, which `read_vortex` already opened through DuckDB's
/// multi-file reader, from that reader's `footer` and `segments`, so the V3 scan plans it without
/// reading the footer again.
pub(crate) fn vortex_file_node(
    path: &str,
    footer: &Footer,
    segments: &dyn SegmentSource,
) -> VortexResult<Arc<dyn LazyNode>> {
    let metadata = RUNTIME.block_on(VortexFileNode::from_reader(
        file_spec(path),
        footer.clone(),
        segments,
        SESSION.clone(),
    ))?;
    Ok(Arc::new(metadata))
}

/// Releases what the formats cache per thread for the scan this thread just finished.
pub(crate) fn release_thread_caches() {
    trim_thread_local_page_caches();
}
