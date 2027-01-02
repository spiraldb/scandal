//! Synchronous operations on decoded values and physical row sets.
#[cfg(feature = "arrow")]
pub mod arrow;
pub(crate) mod cardinality;
mod agg {
    pub(crate) mod selection;
    mod zone;
}
pub(crate) use agg::selection;
pub(crate) mod positions;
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
