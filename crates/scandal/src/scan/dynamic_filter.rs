//! Non-blocking `DynamicFilter` (`ArcSwap` + monotonic `gen: u64`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwap;

use crate::compile::PredicateExpr;

/// Advisory, non-blocking dynamic filter shared across scan workers.
#[derive(Debug)]
pub struct DynamicFilter {
    expr: ArcSwap<Option<PredicateExpr>>,
    generation: AtomicU64,
}

impl DynamicFilter {
    /// Creates an empty `DynamicFilter` at generation 0.
    #[must_use]
    pub fn new() -> Self {
        Self {
            expr: ArcSwap::from_pointee(None),
            generation: AtomicU64::new(0),
        }
    }

    /// Returns the current monotonic generation.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Updates the dynamic filter predicate and advances the generation.
    pub fn update(&self, pred: PredicateExpr) {
        self.expr.store(Arc::new(Some(pred)));
        self.generation.fetch_add(1, Ordering::Release);
    }

    /// Loads the current predicate snapshot along with its generation.
    #[must_use]
    pub fn load(&self) -> (u64, Arc<Option<PredicateExpr>>) {
        let g = self.generation.load(Ordering::Acquire);
        let e = self.expr.load_full();
        (g, e)
    }
}

impl Default for DynamicFilter {
    fn default() -> Self {
        Self::new()
    }
}
