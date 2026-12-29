//! Bind expressions, extract predicates and prepare list expansion.
mod dict_projection;
mod dict_pushdown;
mod dynamic;
pub use dynamic::snapshot_dynamic_expr;
pub(crate) mod mask;
pub mod membership;
mod program;
pub(crate) use dict_pushdown::DictPushdownCompiler;
pub use mask::apply_bound_rebound;
pub(crate) use mask::{ScanMasks, rebind_bound_expr};
pub use membership::MembershipClause;
