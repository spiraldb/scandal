//! `.duckdb` (v1.5.2) database files: one table of each, read by
//! [`scandal_duckdb_format::DuckDbFormat`].

use object_store::path::Path as ObjectPath;
use scandal_duckdb_format::{DuckDbFormat, DuckDbOpenOptions};

use crate::provider::ScandalObjectEntry;

/// Reads table `name` of each file, with the round trips object storage (`remote`) or a local
/// disk suits.
pub(super) fn format(name: &str, remote: bool) -> DuckDbFormat {
    let options = if remote {
        DuckDbOpenOptions::s3()
    } else {
        DuckDbOpenOptions::new()
    };
    DuckDbFormat::table(name).with_open_options(options)
}

/// A single `.duckdb` database file + table entry inside [`ScandalPartition::DuckDb`](super::ScandalPartition::DuckDb).
#[derive(Clone, Debug)]
pub struct DuckDbPartitionEntry {
    /// Backing `.duckdb` object entry (`path` + optional known byte `size`).
    pub file: ScandalObjectEntry,
    /// Target table name inside `.duckdb` (`"table"` or `"schema.table"`).
    pub table_name: String,
    /// Whether the caller knows the table deletes rows. Registration also finds deleted rows
    /// from the file itself, so this only matters to tables that are never opened up front.
    pub has_deletes: bool,
}

impl DuckDbPartitionEntry {
    /// Creates a new `.duckdb` partition entry targeting `table_name` inside `file`.
    #[must_use]
    pub fn new(file: impl Into<ScandalObjectEntry>, table_name: impl Into<String>) -> Self {
        Self {
            file: file.into(),
            table_name: table_name.into(),
            has_deletes: false,
        }
    }

    /// Explicitly marks whether this `.duckdb` table carries committed delete vectors.
    #[must_use]
    pub const fn with_has_deletes(mut self, has_deletes: bool) -> Self {
        self.has_deletes = has_deletes;
        self
    }
}

/// Ergonomic conversion into one or more `.duckdb` [`ScandalObjectEntry`] specs for
/// [`ScandalTableProvider::try_from_duckdb_object_store`](crate::ScandalTableProvider::try_from_duckdb_object_store).
pub trait IntoDuckDbObjects {
    /// Materializes ordered `.duckdb` object entries.
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry>;
}

impl IntoDuckDbObjects for ScandalObjectEntry {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![self]
    }
}

impl IntoDuckDbObjects for ObjectPath {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::new(self)]
    }
}

impl IntoDuckDbObjects for (ObjectPath, u64) {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::with_size(self.0, self.1)]
    }
}

impl IntoDuckDbObjects for &str {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::from(self)]
    }
}

impl IntoDuckDbObjects for String {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        vec![ScandalObjectEntry::from(self)]
    }
}

impl<T: Into<ScandalObjectEntry>> IntoDuckDbObjects for Vec<T> {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        self.into_iter().map(Into::into).collect()
    }
}

impl<T: Into<ScandalObjectEntry>, const N: usize> IntoDuckDbObjects for [T; N] {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        self.into_iter().map(Into::into).collect()
    }
}

impl IntoDuckDbObjects for &[ScandalObjectEntry] {
    fn into_duckdb_objects(self) -> Vec<ScandalObjectEntry> {
        self.to_vec()
    }
}
