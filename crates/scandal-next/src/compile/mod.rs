//! Bind expressions, extract predicates and prepare list expansion.
mod dict_pushdown;
pub mod evidence;
pub(crate) mod mask;
pub mod membership;
mod program;
mod stats_expr;
pub(crate) use dict_pushdown::DictPushdownCompiler;
pub use evidence::EvidenceEvaluator;
pub(crate) use mask::{ScanMasks, rebind_bound_expr};
pub use mask::apply_bound_rebound;
pub use membership::MembershipClause;
pub(crate) use program::CompiledUnnest;
pub use program::ScanProgram;
pub use stats_expr::ZoneStats;
