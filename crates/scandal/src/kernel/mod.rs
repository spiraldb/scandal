// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O execution kernels.
//!
//! Includes row selection with [RowSet], work splitting with [Cursor] and
//! range coalescing under [CoalesceConfig].

pub(crate) mod admission;
pub(crate) mod cardinality;
pub mod coalesce;
pub mod cursor;
pub mod decimal;
pub mod dict_filter;
pub(crate) mod float_extremum;
pub(crate) mod float_sum;
pub mod gallop;
pub mod group_by;

/// Cold CPU prices for the planner and partial aggregation. The host
/// consumes each exported field and performs one table probe per row.
pub mod cost {
    pub const FIELD_NS: f64 = 3.;
    pub const GATHER_NS: f64 = 2.;

    pub fn host_row_ns(fields: usize) -> f64 {
        FIELD_NS * (fields + 1) as f64
    }
}
pub use crate::scan::agg::AccumulatorSet;
pub(crate) mod integer;
pub mod key_runs;
pub(crate) mod key_span;
pub mod late_mat;
pub mod loser_tree;
pub mod minute;
pub mod morsel;
#[cfg(feature = "probe")]
pub(crate) mod ordered_rows;
pub(crate) mod partitions;
#[cfg(feature = "merge")]
pub(crate) mod prefix;
pub mod probe;
pub mod project;
pub mod unnest;
#[cfg(any(feature = "probe", feature = "merge"))]
pub mod row_key;
pub mod row_set;
mod sorted_array;
pub use sorted_array::{ParsedProbeKeys, ProbeAccess, ProbeBounds, SegmentProbe};
pub(crate) mod split_advice;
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
