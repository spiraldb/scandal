#![cfg_attr(
    test,
    allow(
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! DataFusion as a host of `scandal-next`.
//!
//! [`NextTable`] is a table over files, local or in an object store of the session. Its [`NextExec`] has
//! several partitions that share one scan. The stream of each partition steps that scan on the thread
//! that polls it. Reads are tasks of the same runtime, as many as the scan asks for.

use std::sync::Arc;

use datafusion::execution::SessionStateBuilder;
use scandal_datafusion::rules::topk_probe::TopKRule;
use scandal_datafusion::rules::{
    AggregatePushdownRule, ScalarInputs, ScandalUnnestRule, TopKZoneOrderRule,
};

mod exec;
mod files;
mod host;
mod stats;
mod table;
#[cfg(test)]
mod tests;
#[doc(hidden)]
pub use exec::NextExec;
pub use files::{Files, Format};
pub use table::NextTable;

fn to_df(error: vortex_error::VortexError) -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::External(Box::new(error))
}

/// Install chain rewrites over Next scans. Direct projections use the
/// standard DataFusion execution-plan hook even without these rules.
pub fn register_rules(builder: SessionStateBuilder) -> SessionStateBuilder {
    register_rules_with_aggregates(builder, true)
}

/// Keep scalar projection and unnest available independently of reduction.
pub fn register_rules_with_aggregates(
    mut builder: SessionStateBuilder,
    enabled: bool,
) -> SessionStateBuilder {
    let mut rules = builder
        .physical_optimizers()
        .take()
        .unwrap_or_default()
        .rules;
    rules.extend(
        builder
            .physical_optimizer_rules()
            .take()
            .into_iter()
            .flatten(),
    );
    rules.retain(|rule| {
        !matches!(
            rule.name(),
            "scandal_unnest_pushdown"
                | "scandal_topk_late_materialize_probe"
                | "scandal_aggregate_pushdown"
                | "scandal_topk_zone_order"
                | "scandal_scalar_inputs"
        )
    });
    let before = rules
        .iter()
        .position(|rule| matches!(rule.name(), "PushdownSort" | "FilterPushdown(Post)"))
        .unwrap_or(rules.len());
    rules.insert(before, Arc::new(ScandalUnnestRule::<NextExec>::default()));
    builder = builder
        .with_physical_optimizer_rules(rules)
        .with_physical_optimizer_rule(Arc::new(TopKRule::<NextExec>::new()));
    if enabled {
        builder = builder
            .with_physical_optimizer_rule(Arc::new(AggregatePushdownRule::<NextExec>::default()));
    }
    builder
        .with_physical_optimizer_rule(Arc::new(TopKZoneOrderRule::with_scan(NextExec::ranked)))
        .with_physical_optimizer_rule(Arc::new(ScalarInputs(|p| p.is::<NextExec>())))
}
