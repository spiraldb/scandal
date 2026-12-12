//! Iceberg manifest entries as table files: each becomes a [`scandal_iceberg::IcebergDataFile`],
//! answered from the manifest and planned through its data file's own format.

use std::sync::Arc;

use object_store::path::Path as ObjectPath;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::io::ObjectSpec;
use scandal::plan::FieldId;
use scandal::source::ScanSource;
use scandal_iceberg::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
use vortex_session::VortexSession;

use super::{PartitionFile, ScandalFormat};
use crate::provider::{ScandalObjectEntry, ScandalTableConfig};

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

    fn object(&self) -> ScandalObjectEntry {
        ScandalObjectEntry {
            path: self.path.clone(),
            size: self.object_size,
            version: None,
        }
    }
}

/// One Iceberg v3 data file: its manifest record count and column bounds, and its Puffin deletion
/// vector if it has one.
#[derive(Clone, Debug)]
pub struct IcebergPartitionEntry {
    /// The format the data file is stored in.
    pub data_format: IcebergDataFormat,
    /// The data file.
    pub data_file: ScandalObjectEntry,
    /// The manifest's record count, deleted rows included.
    pub row_count: u64,
    /// The file's Puffin deletion vector.
    pub puffin_dv: Option<IcebergPuffinLocation>,
    /// The manifest's column bounds, keyed by table column.
    pub bounds: FxHashMap<FieldId, ZoneStats>,
}

impl IcebergPartitionEntry {
    /// A data file of `row_count` records stored in `data_format`.
    #[must_use]
    pub fn new(
        data_format: IcebergDataFormat,
        data_file: impl Into<ScandalObjectEntry>,
        row_count: u64,
    ) -> Self {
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
    pub fn with_column_bounds(mut self, col: FieldId, stats: ZoneStats) -> Self {
        self.bounds.insert(col, stats);
        self
    }

    /// The entry as a table file: never opened at registration, described by its manifest.
    pub(super) fn into_file(
        self,
        session: &VortexSession,
        config: &ScandalTableConfig,
    ) -> datafusion::common::Result<PartitionFile> {
        let format = ScandalFormat::from(self.data_format).file_format(session, config, true)?;
        let mut manifest = IcebergManifestEntry::new(self.row_count);
        for (column, stats) in self.bounds {
            manifest = manifest.with_column_bounds(column, stats);
        }
        let sidecar = self.puffin_dv.as_ref().map(IcebergPuffinLocation::object);
        if let (Some(dv), Some(object)) = (&self.puffin_dv, &sidecar) {
            manifest = manifest.with_deletes(IcebergDeletes::PuffinDv(PuffinDvLocation {
                object: ObjectSpec::new(object.object_identity(), 128, None, object.size),
                offset: dv.offset,
                length: dv.length,
            }));
        }
        let data_format = Arc::clone(&format);
        let data_object = ObjectSpec::new(
            self.data_file.object_identity(),
            128,
            None,
            self.data_file.size,
        );
        Ok(PartitionFile {
            object: self.data_file,
            format,
            describe: Some(Arc::new(move |dtype| {
                Arc::new(IcebergDataFile::new(
                    data_object.clone(),
                    manifest.clone(),
                    dtype.clone(),
                    Arc::clone(&data_format),
                )) as Arc<dyn ScanSource>
            })),
            has_deletes: sidecar.is_some(),
            sidecars: sidecar.into_iter().collect(),
        })
    }
}
