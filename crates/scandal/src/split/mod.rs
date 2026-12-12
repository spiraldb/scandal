//! Distributed sans-IO `Splitter` (`Split`, `SplitDescriptor`, `SplitState`, `SplitProgress`).

pub(crate) mod prune;
pub mod splitter;
pub mod window;

pub(crate) use prune::PinnedNodeFuture;

pub use splitter::{LazyExpansion, Split, SplitProgress, SplitState, Splitter, SplitterStats};
pub use window::{ResolvedDeleteSource, WindowedFieldTable, WindowedLeaf, WindowedPlan};

#[cfg(test)]
mod tests;
