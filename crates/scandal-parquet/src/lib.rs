//! Parquet v1/v2 format lowering into Scandal’s sans-IO physical plan.
//!
//! Lowers unmodified Parquet v1/v2 files into:
//! `Plan::RowSequence[RowGroups / PageMorsels]` -> `Plan::Indexed(ParquetZoneSource)` ->
//! `Plan::Struct(ParquetRowGroupFieldTable)` -> `{ParquetColumnChunk, Plan::Dict, ShreddedPack}`.

mod bloom;
mod builder;
pub mod chunk;
pub mod format;
pub mod metadata;
mod page_index;
pub mod pages;
pub mod shredded_pack;
pub mod stats;
#[cfg(test)]
mod tests;

pub(crate) use bloom::ParquetBloomStore;
pub(crate) use builder::ParquetPlanBuilder;
pub use builder::{ParquetIoPump, ParquetSession};
pub use chunk::{
    ParquetColumnChunk, ParquetDictCodesLeaf, ParquetDictValuesLeaf, ParquetRowGroupFieldTable,
    SharedRowGroupDictCache, is_all_dictionary_encoded,
};
pub use format::{ParquetFile, ParquetFormat};
pub use metadata::{
    ParquetLazyFileNode, ParquetMetadataLoader, ParquetRangeSlicer, ParquetSchemaMap,
};
pub(crate) use page_index::ChunkIndexes;
pub use page_index::{PageIndexLeaves, PageIndexScan};
pub use pages::ParquetPageDecoder;
pub use shredded_pack::{DremelCacheStats, ShreddedPack, ShreddedSubFieldLeaf};
pub use stats::{ParquetStatsExtractor, ParquetZoneSource};
