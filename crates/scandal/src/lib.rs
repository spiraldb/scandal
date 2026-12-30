//! Scan engine where formats describe and the scan decides. See docs/internals/overview.md.

pub mod aggregate;
#[cfg(feature = "audit")]
#[path = "../tests/support/audit/mod.rs"]
pub mod audit;
pub mod condition;
mod decode;
#[path = "gather/destination/mod.rs"]
pub mod destination;
mod execution;
pub mod fields;
pub mod files;
pub mod format;
#[cfg(feature = "gather")]
pub mod gather;
mod ledger;
pub mod location;
pub mod lookup;
pub mod values;
pub use scandal_core::link;
#[cfg(feature = "counters")]
pub mod counters;
pub mod plan;
mod query;
mod reads;
mod recipes;
pub mod scan;
pub mod seam;
#[cfg(test)]
mod tests;

pub mod expr;
pub mod kernel;
pub mod session;
pub use plan::{ArrayExprExt, DynamicExprUpdates, FieldOrdinal};

pub mod operator {
    pub mod scan {
        pub use crate::kernel::cardinality::{Cardinality, ColumnFacts, ScanEstimate};
    }
}
