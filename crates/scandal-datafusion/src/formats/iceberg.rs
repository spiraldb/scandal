//! Iceberg partition-entry builders for [`crate::ScandalTableProvider::try_from_iceberg_partitions`].

use std::sync::Arc;

use object_store::path::Path as ObjectPath;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::format::FileFormat;
use scandal::plan::FieldOrdinal;
use scandal_iceberg::{OpenedIcebergFile, OpenedPuffinDv};

use super::ScandalFormat;
use crate::provider::ScandalObjectEntry;

/// The format an Iceberg data file is stored in.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum IcebergDataFormat {
    /// A Vortex file.
    #[cfg(feature = "vortex")]
    Vortex,
    /// An Apache Parquet file.
    #[cfg(feature = "parquet")]
    Parquet,
}

impl From<IcebergDataFormat> for ScandalFormat {
    fn from(format: IcebergDataFormat) -> Self {
        match format {
            #[cfg(feature = "vortex")]
            IcebergDataFormat::Vortex => Self::Vortex,
            #[cfg(feature = "parquet")]
            IcebergDataFormat::Parquet => Self::Parquet,
        }
    }
}

/// Where an Iceberg v3 Puffin deletion vector blob (`[4B len][4B magic][Roaring64][4B CRC-32]`)
/// lives.
#[derive(Clone, Debug)]
pub struct IcebergPuffinLocation {
    /// The `.puffin` object, in the table's object store.
    pub path: ObjectPath,
    /// Byte offset of the blob inside `path`.
    pub offset: u64,
    /// Byte length of the blob (`4 + body_len + 4`).
    pub length: u32,
    /// The `.puffin` object's size, when known.
    pub object_size: Option<u64>,
}

impl IcebergPuffinLocation {
    /// A `.puffin` object holding just the blob.
    #[must_use]
    pub fn whole_object(path: impl Into<ObjectPath>, length: u32) -> Self {
        Self {
            path: path.into(),
            offset: 0,
            length,
            object_size: Some(u64::from(length)),
        }
    }

    /// The blob at `offset..offset + length` of `path`.
    #[must_use]
    pub fn slice(path: impl Into<ObjectPath>, offset: u64, length: u32) -> Self {
        Self {
            path: path.into(),
            offset,
            length,
            object_size: None,
        }
    }
}

/// One Iceberg v3 data file: its manifest record count and column bounds, and its Puffin deletion
/// vector if it has one.
#[derive(Clone, Debug)]
pub struct IcebergPartitionEntry<F = IcebergDataFormat> {
    /// The format the data file is stored in.
    pub data_format: F,
    /// The data file.
    pub data_file: ScandalObjectEntry,
    /// The manifest's record count, deleted rows included.
    pub row_count: u64,
    /// The file's Puffin deletion vector.
    pub puffin_dv: Option<IcebergPuffinLocation>,
    /// The manifest's column bounds, keyed by table column.
    pub bounds: FxHashMap<FieldOrdinal, ZoneStats>,
}

impl<F> IcebergPartitionEntry<F> {
    /// A data file of `row_count` records stored in `data_format`.
    #[must_use]
    pub fn new(data_format: F, data_file: impl Into<ScandalObjectEntry>, row_count: u64) -> Self {
        Self {
            data_format,
            data_file: data_file.into(),
            row_count,
            puffin_dv: None,
            bounds: FxHashMap::default(),
        }
    }

    /// Attaches the file's Puffin deletion vector.
    #[must_use]
    pub fn with_puffin_dv(mut self, dv: IcebergPuffinLocation) -> Self {
        self.puffin_dv = Some(dv);
        self
    }

    /// Adds the manifest's bounds on table column `col`.
    #[must_use]
    pub fn with_column_bounds(mut self, col: FieldOrdinal, stats: ZoneStats) -> Self {
        self.bounds.insert(col, stats);
        self
    }

    /// Converts this entry into a host-agnostic [`OpenedIcebergFile`] paired with
    /// its object-store descriptor.
    pub(crate) fn into_opened(
        self,
        format: Arc<dyn FileFormat>,
    ) -> (ScandalObjectEntry, OpenedIcebergFile) {
        let path = self.data_file.path().to_string();
        let file_size = self.data_file.size().unwrap_or(0);
        let deletion_vector = self.puffin_dv.map(|dv| OpenedPuffinDv {
            path: dv.path.to_string(),
            offset: dv.offset,
            length: dv.length,
            object_size: dv.object_size,
            cardinality: None,
        });
        (
            self.data_file,
            OpenedIcebergFile {
                path,
                file_size,
                immutable_token: None,
                row_count: self.row_count,
                format,
                schema_evolution: None,
                name_mapping: None,
                bounds: self.bounds,
                deletion_vector,
            },
        )
    }
}
