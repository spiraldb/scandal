//! Scan engine where formats describe and the scan decides. See docs/next/DESIGN.md.

pub mod aggregate;
#[cfg(feature = "audit")]
#[path = "../tests/support/audit/mod.rs"]
pub mod audit;
pub mod condition;
mod execution;
pub mod fields;
#[cfg(feature = "gather")]
pub mod gather;
mod ledger;
pub use scandal_next_core::link;
#[cfg(feature = "counters")]
pub mod counters;
pub mod plan;
mod policy;
mod query;
mod recipes;
pub mod scan;
pub mod seam;
#[cfg(test)]
mod tests;
