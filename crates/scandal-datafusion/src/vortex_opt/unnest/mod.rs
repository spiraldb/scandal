//! Optimizer rule and physical execution for pushing DataFusion `UnnestExec` into Scan v3.

mod exec;
mod rule;

#[cfg(test)]
pub(crate) use rule::collapse_full_file_splits;
pub use rule::VortexUnnestOptimizeRule;
