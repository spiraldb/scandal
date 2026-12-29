//! Synchronous operations on decoded values and physical row sets.
mod agg;
pub(crate) type Selected = Option<(vortex_mask::Mask, vortex_array::ArrayRef, bool)>;
#[cfg(feature = "arrow")]
pub mod arrow;
pub(crate) use agg::AccumulatorSet;
pub(crate) mod cardinality;
pub mod decimal;
pub(crate) mod dict_filter;
mod dict_projection;
pub(crate) mod float_extremum;
mod float_sum;
pub(crate) mod gallop;
pub(crate) use gallop::ZoneGallop;
pub mod group_by;
pub(crate) mod integer;
pub mod minute;
pub(crate) mod project;
pub mod wrapping_math;
pub use row_set::RowSet;
pub use scandal_core::row_set;
pub(crate) mod unnest;

/// One trailing vector reserved by vortex_buffer::filter::append_filtered.
pub const FILTER_SLACK_BYTES: usize = 64;

/// Physical sort direction of a column.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum SortDirection {
    Ascending,
    Descending,
}

/// Physical placement of `NULL`s in a sorted column.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum NullsOrder {
    First,
    Last,
}

pub mod cost {
    pub const FIELD_NS: f64 = 3.;
    pub const GATHER_NS: f64 = 2.;

    pub fn host_row_ns(fields: usize) -> f64 {
        FIELD_NS * (fields + 1) as f64
    }
}
