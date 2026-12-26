//! Scan engine where formats describe and the scan decides. See docs/next/DESIGN.md.

#[cfg(feature = "audit")]
pub mod audit;
pub mod aggregate;
mod batch;
pub mod condition;
mod evidence;
mod explore;
pub mod fields;
mod handle;
mod region;
mod ledger;
pub mod lattice;
pub use scandal_next_core::link;
pub mod selection;
pub mod plan;
mod policy;
mod query;
mod reads;
pub mod recipes;
mod resolve;
pub mod scan;
pub mod split;
pub mod seam;
mod sync;
#[cfg(test)]
mod tests;
#[cfg(feature = "counters")]
pub mod counters;
