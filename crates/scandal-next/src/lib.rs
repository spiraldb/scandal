//! Scan engine where formats describe and the scan decides. See docs/next/DESIGN.md.

pub mod aggregate;
#[cfg(feature = "audit")]
#[path = "../tests/support/audit/mod.rs"]
pub mod audit;
pub mod condition;
mod decode;
mod execution;
#[path = "gather/destination/mod.rs"]
pub mod destination;
pub mod fields;
pub mod files;
pub mod format;
#[cfg(feature = "gather")]
pub mod gather;
mod ledger;
pub mod location;
pub mod lookup;
pub mod values;
pub use scandal_next_core::link;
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

pub mod compile;
pub mod expr;
pub mod io;
pub mod kernel;
pub mod session;
pub use plan::{ArrayExprExt, DynamicExprUpdates, FieldOrdinal};

pub mod operator {
    pub mod scan {
        pub use crate::kernel::cardinality::{Cardinality, ColumnFacts, ScanEstimate};
    }
}
