// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O execution kernels.
//!
//! Contains selection-set algebra (`RowSet`), per-conjunct pruning `Evidence` + lock-free
//! `DynamicFilter`, cache-line-aligned Bisect-on-Steal `Cursor`, and
//! bidirectional aligned range `Coalescer`.

pub(crate) mod admission;
pub mod coalesce;
pub mod cursor;
pub mod dict_filter;
pub mod gallop;
pub(crate) mod integer;
pub mod key_runs;
pub(crate) mod key_span;
pub mod late_mat;
pub mod loser_tree;
#[cfg(feature = "probe")]
pub(crate) mod ordered_rows;
pub(crate) mod partitions;
#[cfg(feature = "merge")]
pub(crate) mod prefix;
pub mod probe;
#[cfg(any(feature = "probe", feature = "merge"))]
pub mod row_key;
pub mod row_set;
mod sorted_array;
pub(crate) mod zone_set;
pub(crate) mod zones;

pub use coalesce::CoalesceConfig;
pub use cursor::Cursor;
pub use dict_filter::eval_codes_mask;
pub use gallop::ZoneGallop;
pub use key_runs::{KeyRun, KeyRunEncoder};
pub use key_span::ZoneKeySpan;
pub use late_mat::{
    LateMatCostGate, LateMatDecision, LateMaterializationMode, ObjectLatencyProfile,
};
pub use loser_tree::{DuplicateKeyPolicy, KeyMergeResult, LoserTree};
pub use probe::{
    AlpExponents, AlpF64Chunk, CompressedProbe, ForI64Chunk, FsstChunk, FsstSymbolTable, KeyEncode,
    NullsOrder, ProbeKey, SortDirection, SortOrder, SortedNullSpan,
};
#[cfg(any(feature = "probe", feature = "merge"))]
pub use row_key::{CompositeKeySpec, RowKey, RowKeyTable, RowKeyView, SortKeyColumn};
pub use row_set::RowSet;
