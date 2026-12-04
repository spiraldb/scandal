//! Distributed sans-IO `Splitter` (`Split`, `SplitDescriptor`, `SplitState`, `SplitProgress`).

pub mod descriptor;
pub(crate) mod prune;
pub mod splitter;
pub mod window;

pub use descriptor::{PrefetchedMetaEntry, PrefetchedMetaStore, SplitDescriptor};
pub use splitter::{LazyExpansion, Split, SplitProgress, SplitState, Splitter, SplitterStats};
pub use window::{ResolvedDeleteSource, WindowedFieldTable, WindowedLeaf, WindowedPlan};
