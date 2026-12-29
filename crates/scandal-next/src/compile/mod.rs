//! Bind expressions, extract predicates and prepare list expansion.
mod dict_pushdown;
pub(crate) mod mask;
pub mod membership;
mod program;
pub(crate) use dict_pushdown::DictPushdownCompiler;
pub use mask::apply_bound_rebound;
pub(crate) use mask::{ScanMasks, rebind_bound_expr};
pub use membership::MembershipClause;
pub(crate) use program::CompiledUnnest;
pub use program::ScanProgram;

use vortex_array::scalar::Scalar;

/// Attained extrema and counts consumed by aggregate partials.
#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct ZoneStats {
    pub min: Option<Scalar>,
    pub max: Option<Scalar>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
    pub is_exact: bool,
}

impl ZoneStats {
    #[must_use]
    pub fn is_exact_constant(&self) -> bool {
        if !self.is_exact || self.null_count != Some(0) || self.nan_count != Some(0) {
            return false;
        }
        matches!((&self.min, &self.max), (Some(lo), Some(hi)) if lo == hi)
    }
}
