//! Build balanced splits from a physical plan with the sans-I/O [Splitter].

pub(crate) mod prune;
pub mod splitter;
pub mod window;

pub use splitter::{
    ExpansionDepth, Split, Splitter, SplitterProgress, SplitterState, SplitterStats,
};
pub use window::{ResolvedDeleteSource, WindowedFieldSource, WindowedLeaf, WindowedPlan};

#[cfg(test)]
mod tests;
