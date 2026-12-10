// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O execution kernels.
//!
//! Contains selection-set algebra (`RowSet`), per-conjunct pruning `Evidence` + lock-free
//! `DynamicFilter`, cache-line-aligned single-`AtomicU64` Bisect-on-Steal `Cursor`, and
//! bidirectional aligned range `Coalescer`.

pub mod coalesce;
pub mod cursor;
pub mod dict_filter;
pub mod evidence;
pub mod gallop;
pub mod key_runs;
pub mod late_mat;
pub mod loser_tree;
pub mod probe;
#[cfg(any(feature = "probe", feature = "merge"))]
pub mod row_key;
pub mod row_set;

pub use coalesce::{CoalesceCandidate, CoalesceConfig, CoalescedRead, Coalescer};
pub use cursor::Cursor;
pub use dict_filter::eval_codes_mask;
pub use evidence::{ConjunctEvidence, DynamicFilter, Evidence, FilterSnapshot};
pub use gallop::{ZoneGallop, ZoneKeySpan};
pub use key_runs::{KeyRun, KeyRunEncoder};
pub use late_mat::{
    LateMatCostGate, LateMatDecision, LateMaterializationMode, ObjectLatencyProfile,
};
pub use loser_tree::{LoserTree, MergeOutput, MergePolicy};
pub use probe::{
    AlpExponents, AlpF64Chunk, CompressedProbe, ForI64Chunk, FsstChunk, FsstSymbolTable, KeyEncode,
    NullsOrder, ProbeKey, SortDirection, SortOrder, SortedNullSpan,
};
#[cfg(any(feature = "probe", feature = "merge"))]
pub use row_key::{CompositeKeySpec, RowKey, RowKeyTable, RowKeyView, SortKeyColumn};
pub use row_set::RowSet;
