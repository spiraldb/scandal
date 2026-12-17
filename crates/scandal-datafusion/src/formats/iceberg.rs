//! Iceberg manifest entries as the data files of one [`scandal_iceberg::IcebergTable`], each
//! answered from its manifest entry and planned through its data file's own format.

use std::sync::Arc;

use datafusion::common::{DataFusionError, Result as DFResult};
use object_store::path::Path as ObjectPath;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::format::FileFormat;
use scandal::io::ObjectSpec;
use scandal::plan::{FieldOrdinal, SchemaEvolution};
use scandal_iceberg::metadata::NameMapping;
use scandal_iceberg::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
use vortex_array::dtype::DType;

use super::ScandalFormat;
use crate::provider::ScandalObjectEntry;

/// The format an Iceberg data file is stored in.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum IcebergDataFormat {
    /// A Vortex file.
    Vortex,
    /// An Apache Parquet file.
    Parquet,
}

impl From<IcebergDataFormat> for ScandalFormat {
    fn from(format: IcebergDataFormat) -> Self {
        match format {
            IcebergDataFormat::Vortex => Self::Vortex,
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

    // Snapshot-referenced Puffin paths identify immutable objects. Reuse
    // that binding even when the manifest omits the object length.
    fn object(&self) -> ScandalObjectEntry {
        match self.object_size {
            Some(size) => ScandalObjectEntry::with_size(self.path.clone(), size),
            None => ScandalObjectEntry::new(self.path.clone()),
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

    /// Replace the format descriptor while retaining all manifest evidence.
    pub(crate) fn with_format<T>(self, format: T) -> IcebergPartitionEntry<T> {
        IcebergPartitionEntry {
            data_format: format,
            data_file: self.data_file,
            row_count: self.row_count,
            puffin_dv: self.puffin_dv,
            bounds: self.bounds,
        }
    }

    /// The object of the file's deletion vector, if it has one.
    pub(crate) fn deletes_object(&self) -> Option<ScandalObjectEntry> {
        self.puffin_dv.as_ref().map(IcebergPuffinLocation::object)
    }
}

pub(crate) struct ManifestFile {
    pub format: Arc<dyn FileFormat>,
    pub schema: Option<Arc<SchemaEvolution>>,
    pub name_mapping: Option<Arc<NameMapping>>,
    pub dv_cardinality: Option<u64>,
}

impl IcebergPartitionEntry<ManifestFile> {
    /// The entry as a data file of a table of type `dtype`, described by its manifest entry
    /// alone, never opened: its data at `data`.
    pub(crate) fn into_data_file(
        self,
        data: ObjectSpec,
        sidecars: &mut impl Iterator<Item = ObjectSpec>,
        dtype: &DType,
    ) -> DFResult<IcebergDataFile> {
        let mut manifest = IcebergManifestEntry::new(self.row_count);
        for (column, stats) in self.bounds {
            manifest = manifest.with_column_bounds(column, stats);
        }
        if let Some(dv) = self.puffin_dv {
            let object = sidecars.next().ok_or_else(|| {
                DataFusionError::Internal("missing Iceberg deletion vector descriptor".into())
            })?;
            manifest = manifest.with_deletes(IcebergDeletes::PuffinDv(PuffinDvLocation {
                object,
                offset: dv.offset,
                length: dv.length,
            }));
        }
        let binding = self.data_format;
        let mut file = IcebergDataFile::new(data, manifest, dtype.clone(), binding.format);
        if let Some(schema) = binding.schema {
            file = file.with_schema_evolution(schema);
        }
        if let Some(mapping) = binding.name_mapping {
            file = file.with_name_mapping(mapping);
        }
        if let Some(count) = binding.dv_cardinality {
            file = file.with_dv_cardinality(count);
        }
        Ok(file)
    }
}
