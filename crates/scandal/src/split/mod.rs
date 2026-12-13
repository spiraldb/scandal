//! Distributed sans-IO `Splitter` (`Split`, `SplitDescriptor`, `SplitterState`, `SplitterProgress`).

pub(crate) mod prune;
pub mod splitter;
pub mod window;

pub use splitter::{
    ExpansionDepth, Split, Splitter, SplitterProgress, SplitterState, SplitterStats,
};
pub use window::{ResolvedDeleteSource, WindowedFieldTable, WindowedLeaf, WindowedPlan};

#[cfg(test)]
mod tests;
