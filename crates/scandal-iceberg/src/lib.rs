//! Iceberg v2/v3 positional deletes, Puffin Deletion Vectors, `IcebergSnapshotNode`, and
//! [`IcebergDataFile`]: an Iceberg data file as a [`scandal::plan::LazyNode`].

pub mod data_file;
#[cfg(feature = "lowering")]
mod lowering;
pub mod metadata;
#[cfg(feature = "lowering")]
pub mod opener;
pub mod pos_delete;
pub mod puffin_dv;
pub mod snapshot;
mod table;

pub use data_file::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
#[cfg(feature = "lowering")]
pub use lowering::{IdentityPartitionLowerer, decode_bound};
#[cfg(feature = "lowering")]
pub use opener::{
    IcebergLocations, IcebergSnapshotOpener, LAST_UPDATED_SEQ_FIELD_ID, OpenedIcebergFile,
    OpenedIcebergSnapshot, OpenedPuffinDv, ROW_ID_FIELD_ID, include_lineage,
};
pub use pos_delete::{DeleteFileIdentity, PosDeleteSource, V3DefaultMasker};
pub use puffin_dv::{PUFFIN_DV_MAGIC, PuffinDv};
pub use snapshot::{ChainedDeleteSource, DataFileEntry, IcebergSnapshotNode, ManifestContent};
pub use table::IcebergTable;

#[cfg(test)]
mod tests;
