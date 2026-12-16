//! Build balanced splits from a physical plan with the sans-I/O [Splitter].

pub(crate) mod prune;
pub mod splitter;
pub mod window;
pub mod wire;

pub use splitter::{
    ExpansionDepth, Split, Splitter, SplitterBuilder, SplitterProgress, SplitterState,
    SplitterStats,
};
pub use window::{ResolvedDeleteSource, WindowedFieldSource, WindowedLeaf, WindowedPlan};
pub use wire::{
    FormatRegistry, SPLIT_WIRE_VERSION, SplitDeleteDescriptor, SplitDescriptor, SplitFormatOpener,
    SplitManifest, SplitObjectDescriptor,
};

#[cfg(test)]
mod tests;
