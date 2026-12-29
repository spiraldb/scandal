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
