//! Extensible registry for lowering Vortex `LayoutRef`s into `scandal::Plan`.

mod decoded_cache;
mod lower_cx;
mod shared_state;
#[cfg(test)]
mod tests;
mod zone_cache;

use std::fmt;
use std::sync::Arc;

use rustc_hash::FxHashMap;
use vortex_error::{VortexResult, vortex_bail};
use vortex_layout::{DynLayout, LayoutId, LayoutRef};

use scandal::io::ObjectId;
use scandal::plan::{PinnedArcKey, Plan};

use crate::leaf::FlatLowerer;
use crate::list_pack::{ListLowerer, ListViewLowerer};
use crate::stats::{LegacyStatsLowerer, ZonedLowerer};
use crate::{ChunkedLowerer, DictLowerer, IndexedLowerer, StructLowerer};

pub use self::decoded_cache::{
    DEFAULT_PINNED_DECODED_BUDGET_BYTES, DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES,
    DecodedSegmentCache,
};
pub use self::lower_cx::VortexLowerCx;
pub use self::shared_state::VortexSharedState;
pub(crate) use self::zone_cache::DecodedTable;
pub use self::zone_cache::DecodedZoneStatsCache;

/// ABA-safe, [`ObjectId`]-scoped dictionary `values` cache key for [`DictLowerer`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DictCacheKey {
    /// Dictionary `values` backed by `(object_id, segment_id)`.
    Segment(ObjectId, u32),
    /// Segment-less dictionary `values` backed by `(object_id, pinned_layout)`.
    Layout(ObjectId, PinnedArcKey<dyn DynLayout>),
}

/// Caching tier for decoded [`crate::VortexFlatLeaf`] segments in [`DecodedSegmentCache`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum SegmentCacheTier {
    /// Do not retain the decoded segment beyond a single read unless sliced across windows.
    #[default]
    None,
    /// Retain in the LRU-bounded `transient` tier (e.g. sub-windowed single-flat `Dict` values).
    Transient,
    /// Retain in the LRU-evicting `pinned` tier up to `pinned_budget_bytes` (e.g. multi-chunk `Dict` values).
    Pinned,
}

/// Public plug-in trait for lowering a Vortex `LayoutRef` (identified by [`LayoutId`])
/// into a `scandal::Plan` and its 6 plug-in traits.
pub trait VortexLayoutLowerer: Send + Sync + fmt::Debug + 'static {
    /// The Vortex [`LayoutId`] handled by this lowerer.
    fn id(&self) -> LayoutId;

    /// Lowers `layout` into a `scandal::Plan`.
    fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>>;
}

/// Registry of [`VortexLayoutLowerer`]s keyed by Vortex [`LayoutId`].
///
/// Pre-populated via [`VortexLowererRegistry::with_builtins`] with built-in lowerers
/// (`Flat`, `Struct`, `Chunked`, `Dict`, `List`, `ListView`, `Zoned`, `LegacyStats`, `Indexed`),
/// and extensible with custom user-defined Vortex layouts targeting `scandal::Plan`.
#[derive(Debug, Default, Clone)]
pub struct VortexLowererRegistry {
    lowerers: Arc<FxHashMap<LayoutId, Arc<dyn VortexLayoutLowerer>>>,
    builtin: bool,
}

impl VortexLowererRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry pre-populated with all built-in Vortex layout lowerers.
    #[must_use]
    pub fn with_builtins() -> Self {
        let mut reg = Self::new();
        reg.register(Arc::new(FlatLowerer))
            .register(Arc::new(StructLowerer))
            .register(Arc::new(ChunkedLowerer))
            .register(Arc::new(DictLowerer))
            .register(Arc::new(ListLowerer))
            .register(Arc::new(ListViewLowerer))
            .register(Arc::new(ZonedLowerer))
            .register(Arc::new(LegacyStatsLowerer))
            .register(Arc::new(IndexedLowerer));
        reg.builtin = true;
        reg
    }

    /// Only the unmodified built-ins guarantee the native physical row mapping.
    pub(crate) const fn is_builtin(&self) -> bool {
        self.builtin
    }

    /// Registers (or replaces) a [`VortexLayoutLowerer`] for its [`LayoutId`].
    pub fn register(&mut self, lowerer: Arc<dyn VortexLayoutLowerer>) -> &mut Self {
        self.builtin = false;
        Arc::make_mut(&mut self.lowerers).insert(lowerer.id(), lowerer);
        self
    }

    /// Looks up a lowerer by [`LayoutId`].
    #[must_use]
    pub fn get(&self, id: &LayoutId) -> Option<&Arc<dyn VortexLayoutLowerer>> {
        self.lowerers.get(id)
    }

    /// Lowers `layout` using the registered lowerer for `layout.encoding_id()`.
    pub fn lower(&self, layout: &LayoutRef, cx: &VortexLowerCx) -> VortexResult<Arc<Plan>> {
        let id = layout.encoding_id();
        let Some(lowerer) = self.lowerers.get(&id) else {
            vortex_bail!("no VortexLayoutLowerer registered for layout id `{id}`");
        };
        lowerer.lower(layout, cx)
    }
}
