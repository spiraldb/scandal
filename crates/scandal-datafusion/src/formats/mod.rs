//! The file formats this crate names, and the one place they map to [`FileFormat`]s.
//!
//! Everything else in the crate reads files through [`FileFormat`] and
//! [`scandal::plan::LazyNode`] alone: a table is a list of files, each with its own format, so a
//! table may mix formats and a caller may bring any [`FileFormat`] of its own. [`ScandalFormat`]
//! and [`ScandalPartition`] are the conveniences for the formats this workspace implements.

use std::fmt;
use std::sync::Arc;

use scandal::format::FileFormat;
#[cfg(feature = "duckdb")]
use scandal_duckdb_format::DuckDbFormat;
#[cfg(feature = "parquet")]
use scandal_parquet::ParquetFormat;
#[cfg(feature = "vortex")]
use scandal_vortex::VortexFormat;
use vortex_session::VortexSession;

use crate::provider::{PartitionFile, ScandalObjectEntry, ScandalTableConfig};

#[cfg(feature = "duckdb")]
mod duckdb;
#[cfg(feature = "iceberg")]
mod iceberg;

#[cfg(feature = "duckdb")]
pub use duckdb::{DuckDbPartitionEntry, IntoDuckDbObjects};
#[cfg(feature = "iceberg")]
pub use iceberg::{IcebergDataFormat, IcebergPartitionEntry, IcebergPuffinLocation};

/// A file format this workspace implements, by name.
///
/// Cargo features gate each variant (`vortex`, `parquet`, `duckdb`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ScandalFormat {
    /// Vortex files.
    #[cfg(feature = "vortex")]
    Vortex,
    /// Apache Parquet files.
    #[cfg(feature = "parquet")]
    Parquet,
    /// One table of each `.duckdb` (v1.5.2) database file, named by
    /// [`ScandalTableConfig::duckdb_table`].
    #[cfg(feature = "duckdb")]
    DuckDb,
}

impl ScandalFormat {
    /// The conventional file extension.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            #[cfg(feature = "vortex")]
            Self::Vortex => "vortex",
            #[cfg(feature = "parquet")]
            Self::Parquet => "parquet",
            #[cfg(feature = "duckdb")]
            Self::DuckDb => "duckdb",
        }
    }

    /// The format that opens and plans these files using the table session.
    pub fn file_format(
        self,
        session: &VortexSession,
        config: &ScandalTableConfig,
    ) -> datafusion::common::Result<Arc<dyn FileFormat>> {
        let _ = (session, config);
        match self {
            #[cfg(feature = "vortex")]
            Self::Vortex => Ok(Arc::new(VortexFormat::new(session.clone()))),
            #[cfg(feature = "parquet")]
            Self::Parquet => Ok(Arc::new(ParquetFormat::new(session.clone()))),
            #[cfg(feature = "duckdb")]
            Self::DuckDb => {
                let table = config.duckdb_table.as_deref().ok_or_else(|| {
                    datafusion::common::DataFusionError::Plan(
                        "DuckDB tables need ScandalTableConfig::duckdb_table".to_string(),
                    )
                })?;
                Ok(Arc::new(DuckDbFormat::table(table)))
            }
        }
    }

    /// Names of the positional arguments its SQL table function takes after the path.
    #[must_use]
    pub const fn table_function_arguments(self) -> &'static [&'static str] {
        match self {
            #[cfg(feature = "duckdb")]
            Self::DuckDb => &["table"],
            #[allow(unreachable_patterns)]
            _ => &[],
        }
    }

    /// `config` with a table function's extra arguments, named by
    /// [`Self::table_function_arguments`], applied.
    #[must_use]
    pub fn configure(self, config: ScandalTableConfig, args: &[String]) -> ScandalTableConfig {
        match self {
            #[cfg(feature = "duckdb")]
            Self::DuckDb => {
                let mut config = config;
                config.duckdb_table = args.first().cloned();
                config
            }
            #[allow(unreachable_patterns)]
            _ => {
                let _ = args;
                config
            }
        }
    }
}

/// How a table's files are read: a [`ScandalFormat`] by name, or any [`FileFormat`].
#[derive(Clone)]
pub enum TableFormat {
    /// A format this workspace implements.
    Named(ScandalFormat),
    /// A caller's own format.
    Custom(Arc<dyn FileFormat>),
}

impl TableFormat {
    /// The format that opens and plans the table's files, as [`ScandalFormat::file_format`]
    /// resolves a named one.
    pub fn file_format(
        &self,
        session: &VortexSession,
        config: &ScandalTableConfig,
    ) -> datafusion::common::Result<Arc<dyn FileFormat>> {
        match self {
            Self::Named(format) => format.file_format(session, config),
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

impl<F: FileFormat + 'static> From<Arc<F>> for TableFormat {
    fn from(format: Arc<F>) -> Self {
        Self::Custom(format)
    }
}

/// One file of a heterogeneous [`ScandalTableProvider::try_from_mixed`] table, each in its own
/// format.
///
/// [`ScandalTableProvider::try_from_mixed`]: crate::ScandalTableProvider::try_from_mixed
#[derive(Clone, Debug)]
pub enum ScandalPartition {
    /// A Vortex file.
    #[cfg(feature = "vortex")]
    Vortex(ScandalObjectEntry),
    /// An Apache Parquet file.
    #[cfg(feature = "parquet")]
    Parquet(ScandalObjectEntry),
    /// A table of a `.duckdb` file.
    #[cfg(feature = "duckdb")]
    DuckDb(DuckDbPartitionEntry),
    /// A file in a caller's own format.
    Custom {
        /// The file.
        file: ScandalObjectEntry,
        /// Its format.
        format: Arc<dyn FileFormat>,
    },
}

impl ScandalPartition {
    /// The partition's file, read from object storage with `session`'s encodings, as
    /// registration opens it.
    pub(crate) fn into_file(
        self,
        session: &VortexSession,
        config: &ScandalTableConfig,
    ) -> datafusion::common::Result<PartitionFile> {
        let _ = (session, config);
        match self {
            #[cfg(feature = "vortex")]
            Self::Vortex(object) => Ok(PartitionFile::new(
                object,
                ScandalFormat::Vortex.file_format(session, config)?,
            )),
            #[cfg(feature = "parquet")]
            Self::Parquet(object) => Ok(PartitionFile::new(
                object,
                ScandalFormat::Parquet.file_format(session, config)?,
            )),
            #[cfg(feature = "duckdb")]
            Self::DuckDb(entry) => Ok(PartitionFile {
                has_deletes: entry.has_deletes,
                ..PartitionFile::new(
                    entry.file,
                    Arc::new(DuckDbFormat::table(entry.table_name.as_str())),
                )
            }),
            Self::Custom { file, format } => Ok(PartitionFile::new(file, format)),
        }
    }
}
