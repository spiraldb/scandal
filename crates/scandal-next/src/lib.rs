//! Scan engine where formats describe and the scan decides. See docs/next/DESIGN.md.

pub mod aggregate;
mod batch;
pub mod condition;
mod evidence;
mod explore;
pub mod fields;
mod handle;
mod known;
mod ledger;
pub mod plan;
mod policy;
mod query;
mod reads;
mod resolve;
pub mod scan;
mod sync;
#[cfg(test)]
mod tests;
#[cfg(feature = "counters")]
pub mod counters;
