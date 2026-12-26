//! Parquet v1/v2 format lowering into Scandal’s sans-IO physical plan.
//!
//! Lowers unmodified Parquet v1/v2 files into:
//! `Plan::Concat[RowGroups / PageMorsels]` -> `Plan::Zoned(ParquetZoneSource)` ->
//! `Plan::Struct(ParquetRowGroupFieldSource)`. The outer zone contains footer facts.
//! Eligible fields attach their own page zones around a decoded leaf or dictionary.

mod bloom;
pub use bloom::ParquetBloom;
mod builder;
pub mod chunk;
mod dictionary;
pub mod format;
pub mod metadata;
mod page_index;
#[cfg(feature = "page-trace")]
pub mod page_trace;
pub mod pages;
pub mod shredded_pack;
pub mod stats;
#[cfg(test)]
mod tests;

pub(crate) use bloom::ParquetBloomStore;
pub(crate) use builder::ParquetPlanBuilder;
pub use builder::{ParquetIoPump, ParquetSession};
pub use chunk::{
    ParquetColumnChunk, ParquetDictCodesLeaf, ParquetDictValuesLeaf, ParquetRowGroupFieldSource,
    SharedRowGroupDictCache, is_all_dictionary_encoded,
};
pub use dictionary::{DictionaryLayout, DictionaryPolicy, dict_pushdown_cols};
pub use format::{ParquetFile, ParquetFormat};
pub use metadata::{ParquetMetadataLoader, ParquetRangeSlicer, ParquetSchemaMap};
pub(crate) use page_index::ChunkIndexes;
pub use page_index::{PageIndexLeaves, PageIndexScan};
pub use pages::ParquetPageDecoder;
pub use shredded_pack::{ShreddedPack, ShreddedSubFieldLeaf};
pub use stats::{ParquetStatsExtractor, ParquetZoneSource};
