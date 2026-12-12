//! The file formats this crate names, and the one place they map to [`FileFormat`]s.
//!
//! Everything else in the crate reads files through [`FileFormat`] and [`ScanSource`] alone:
//! a table is a list of files, each with its own format, so a table may mix formats and a caller
//! may bring any [`FileFormat`] of its own. [`ScandalFormat`] and [`ScandalPartition`] are the
//! conveniences for the formats this workspace implements.

use std::fmt;
use std::sync::Arc;

use scandal::format::FileFormat;
use scandal::source::ScanSource;
use scandal_parquet::ParquetFormat;
use scandal_vortex::VortexFormat;
use vortex_array::dtype::DType;
use vortex_session::VortexSession;

use crate::provider::{ScandalObjectEntry, ScandalTableConfig};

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
/// Non-exhaustive because the ORC and DuckDB variants exist only with their cargo features.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ScandalFormat {
    /// Vortex files.
    Vortex,
    /// Apache Parquet files.
    Parquet,
    /// Single-stripe ORC files.
    #[cfg(feature = "orc")]
    Orc,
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
            Self::Vortex => "vortex",
            Self::Parquet => "parquet",
            #[cfg(feature = "orc")]
            Self::Orc => "orc",
            #[cfg(feature = "duckdb")]
            Self::DuckDb => "duckdb",
        }
    }

    /// The format that opens and plans these files: decoding with `session`, and for files read
    /// from object storage (`remote`) with the round trips that suits.
    pub fn file_format(
        self,
        session: &VortexSession,
        config: &ScandalTableConfig,
        remote: bool,
    ) -> datafusion::common::Result<Arc<dyn FileFormat>> {
        let _ = (config, remote);
        Ok(match self {
            Self::Vortex => Arc::new(VortexFormat::new(session.clone())),
            Self::Parquet => Arc::new(ParquetFormat::new(session.clone())),
            #[cfg(feature = "orc")]
            Self::Orc => Arc::new(scandal_orc::OrcFormat),
            #[cfg(feature = "duckdb")]
            Self::DuckDb => {
                let table = config.duckdb_table.as_deref().ok_or_else(|| {
                    datafusion::common::DataFusionError::Plan(
                        "DuckDB tables need ScandalTableConfig::duckdb_table".to_string(),
                    )
                })?;
                Arc::new(duckdb::format(table, remote))
            }
        })
    }

    /// Names of the positional arguments its SQL table function takes after the path.
    #[must_use]
    pub const fn table_function_arguments(self) -> &'static [&'static str] {
        match self {
            #[cfg(feature = "duckdb")]
            Self::DuckDb => &["table"],
            _ => &[],
        }
    }

    /// `config` with a table function's extra arguments, named by
    /// [`Self::table_function_arguments`], applied.
    #[must_use]
    pub fn configure(self, config: ScandalTableConfig, args: &[String]) -> ScandalTableConfig {
        match self {
            #[cfg(feature = "duckdb")]
            Self::DuckDb => ScandalTableConfig {
                duckdb_table: args.first().cloned(),
                ..config
            },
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
        remote: bool,
    ) -> datafusion::common::Result<Arc<dyn FileFormat>> {
        match self {
            Self::Named(format) => format.file_format(session, config, remote),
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

/// One file of a heterogeneous [`ScandalTableProvider::try_from_mixed`] table, each in its own
/// format.
///
/// [`ScandalTableProvider::try_from_mixed`]: crate::ScandalTableProvider::try_from_mixed
#[derive(Clone, Debug)]
pub enum ScandalPartition {
    /// A Vortex file.
    Vortex(ScandalObjectEntry),
    /// An Apache Parquet file.
    Parquet(ScandalObjectEntry),
    /// An Iceberg data file, described by its manifest entry.
    #[cfg(feature = "iceberg")]
    Iceberg(IcebergPartitionEntry),
    /// An ORC file.
    #[cfg(feature = "orc")]
    Orc(ScandalObjectEntry),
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

/// Builds a file's metadata from what a table format already knows of it, given the table's
/// type, without reading the file.
pub(crate) type DescribeFile = Arc<dyn Fn(&DType) -> Arc<dyn ScanSource> + Send + Sync>;

/// A file as the provider registers it: an object, its format, and what it needs besides.
pub(crate) struct PartitionFile {
    /// The file's object.
    pub(crate) object: ScandalObjectEntry,
    /// Opens and plans the file.
    pub(crate) format: Arc<dyn FileFormat>,
    /// Describes the file from table metadata (an Iceberg manifest), so it is never opened at
    /// registration.
    pub(crate) describe: Option<DescribeFile>,
    /// Other objects the file's plans read (a Puffin deletion vector, say).
    pub(crate) sidecars: Vec<ScandalObjectEntry>,
    /// The caller says the file deletes rows.
    pub(crate) has_deletes: bool,
}

impl PartitionFile {
    /// `object`, read through `format` alone.
    pub(crate) fn new(object: ScandalObjectEntry, format: Arc<dyn FileFormat>) -> Self {
        Self {
            object,
            format,
            describe: None,
            sidecars: Vec::new(),
            has_deletes: false,
        }
    }
}

impl ScandalPartition {
    /// The partition's file, read from object storage with `session`'s encodings.
    pub(crate) fn into_file(
        self,
        session: &VortexSession,
        config: &ScandalTableConfig,
    ) -> datafusion::common::Result<PartitionFile> {
        let plain = |object, format: ScandalFormat| {
            Ok(PartitionFile::new(
                object,
                format.file_format(session, config, true)?,
            ))
        };
        match self {
            Self::Vortex(object) => plain(object, ScandalFormat::Vortex),
            Self::Parquet(object) => plain(object, ScandalFormat::Parquet),
            #[cfg(feature = "iceberg")]
            Self::Iceberg(entry) => entry.into_file(session, config),
            #[cfg(feature = "orc")]
            Self::Orc(object) => plain(object, ScandalFormat::Orc),
            #[cfg(feature = "duckdb")]
            Self::DuckDb(entry) => Ok(PartitionFile {
                has_deletes: entry.has_deletes,
                ..PartitionFile::new(
                    entry.file,
                    Arc::new(duckdb::format(&entry.table_name, true)),
                )
            }),
            Self::Custom { file, format } => Ok(PartitionFile::new(file, format)),
        }
    }
}
