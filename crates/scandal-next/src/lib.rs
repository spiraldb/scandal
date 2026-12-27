//! Scan engine where formats describe and the scan decides. See docs/next/DESIGN.md.

pub mod aggregate;
#[cfg(feature = "audit")]
#[path = "../tests/support/audit/mod.rs"]
pub mod audit;
mod batch;
pub mod condition;
mod evidence;
mod explore;
pub mod fields;
mod handle;
pub mod lattice;
mod ledger;
mod region;
pub use scandal_next_core::link;
#[cfg(feature = "counters")]
pub mod counters;
pub mod plan;
mod policy;
mod query;
mod reads;
mod recipes;
mod resolve;
pub mod scan;
pub mod seam;
mod sync;
#[cfg(test)]
mod tests;
