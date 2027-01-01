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
//! DataFusion as a host of `scandal`.
//!
//! [`ScandalTable`] is a table over files, local or in an object store of the session. Its [`ScandalExec`] has
//! several partitions that share one scan. The stream of each partition steps that scan on the thread
//! that polls it. Reads are tasks of the same runtime, as many as the scan asks for.

mod arrow_export;
mod convert;
mod exec;
mod expr;
mod files;
mod host;
mod join_counts;
mod lookup;
mod order;
mod rules;
mod sources;
mod stats;
mod table;
mod take;
#[cfg(test)]
mod tests;

use std::sync::{Arc, LazyLock};

use datafusion::common::{Result as DFResult, ScalarValue, plan_err};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::Expr;
use expr::{
    PushedPredicate, TranslatedFilter, remap_physical_expr_to_table, translate_logical_expr,
    translate_physical_expr,
};
pub use join_counts::PreaggregateJoinCounts;

use vortex::VortexSessionDefault;
use vortex_array::memory::MemorySessionExt;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_session::VortexSession;

use crate::rules::fetch::RestoreFetch;
use crate::rules::{AggregatePushdownRule, ScalarInputs, ScandalUnnestRule};

#[doc(hidden)]
pub use exec::ScandalExec;
use exec::position::PositionJoin;
pub use files::Files;
pub use scandal::format::{FileFormat, Formats, Options, TableFormat};
pub use scandal::scan::Stats;
pub use sources::{register_table_functions, register_table_functions_with};
pub use table::ScandalTable;
pub use take::{Take, TakeBatch};

fn to_df(error: vortex_error::VortexError) -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::External(Box::new(error))
}

/// Install chain rewrites over ScanDAL scans. Direct projections use the
/// standard DataFusion execution-plan hook even without these rules.
pub fn register_rules(builder: SessionStateBuilder) -> SessionStateBuilder {
    register_rules_with_aggregates(builder, true)
}

/// Disable join counts independently of other reductions for this session.
pub fn register_rules_with_join_counts(
    builder: SessionStateBuilder,
    enabled: bool,
) -> SessionStateBuilder {
    let builder = physical_rules(builder, true);
    if enabled {
        builder.with_optimizer_rule(Arc::new(join_counts()))
    } else {
        builder
    }
}

/// Count right-side matches by key in a ScanDAL scan before a left join.
pub fn join_counts() -> PreaggregateJoinCounts {
    PreaggregateJoinCounts::for_provider::<ScandalTable>()
}

/// Keep scalar projection and unnest available independently of reduction.
pub fn register_rules_with_aggregates(
    builder: SessionStateBuilder,
    enabled: bool,
) -> SessionStateBuilder {
    if enabled {
        register_rules_with_join_counts(builder, true)
    } else {
        physical_rules(builder, false)
    }
}

fn physical_rules(mut builder: SessionStateBuilder, enabled: bool) -> SessionStateBuilder {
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
                | "scandal_topn"
                | "scandal_group_topn"
                | "scandal_defer_probe"
                | "scandal_position_join"
                | "scandal_restore_fetch"
                | "scandal_aggregate_pushdown"
                | "scandal_scalar_inputs"
                | "scandal_reuse_filter_outputs"
        )
    });
    rules.insert(0, Arc::new(PositionJoin));
    let projections = rules
        .iter()
        .position(|r| r.name() == "ProjectionPushdown")
        .unwrap_or(rules.len());
    rules.insert(projections, Arc::new(crate::rules::reuse::Reuse));
    let before = rules
        .iter()
        .position(|rule| matches!(rule.name(), "PushdownSort" | "FilterPushdown(Post)"))
        .unwrap_or(rules.len());
    rules.insert(
        before,
        Arc::new(ScandalUnnestRule::<ScandalExec>::default()),
    );
    let guard = || Arc::new(RestoreFetch::with_scan(|p| p.is::<ScandalExec>()));
    let mut pending = true;
    for i in (0..rules.len()).rev() {
        let name = rules[i].name();
        let guarded = matches!(name, "FilterPushdown" | "FilterPushdown(Post)");
        let top_n = name == "FilterPushdown(Post)" && pending;
        // Keep the guard adjacent to the pass it protects.
        if guarded {
            rules.insert(i, guard());
        }
        if top_n {
            rules.insert(i, Arc::new(exec::topk::PushTopN::Rows));
            pending = false;
        }
    }
    if pending {
        rules.push(Arc::new(exec::topk::PushTopN::Rows));
    }
    builder = builder.with_physical_optimizer_rules(rules);
    if enabled {
        builder = builder.with_physical_optimizer_rule(Arc::new(AggregatePushdownRule::<
            ScandalExec,
        >::default()));
        builder = builder.with_physical_optimizer_rule(Arc::new(exec::topk::PushTopN::Groups));
    }
    builder
        .with_physical_optimizer_rule(Arc::new(ScalarInputs(|p| p.is::<ScandalExec>())))
        .with_physical_optimizer_rule(Arc::new(exec::probe::DeferProbe))
}

/// Builds a fresh default `VortexSession` with ScanDAL's standard registries.
/// Callers that register additional encodings or custom expression converters
/// should start from this instead of mutating [`default_scandal_session()`].
#[must_use]
pub fn new_scandal_session() -> VortexSession {
    let session = VortexSession::default().with_allocator(scandal::session::default_buffer_pool());
    scandal::session::register_scan_plugins(&session);
    vortex_parquet_variant::initialize(&session);
    vortex_uuid::initialize(&session);
    session.kernels().register_scalar_fn(expr::WrappingIntMath);

    session
}

/// Default array, expression, extension and statistics registries.
/// Clones a process-wide cached session; applications that supply custom
/// encodings or converters should use [`new_scandal_session()`].
#[must_use]
pub fn default_scandal_session() -> VortexSession {
    static DEFAULT_SESSION: LazyLock<VortexSession> = LazyLock::new(new_scandal_session);
    DEFAULT_SESSION.clone()
}
fn string_literal(function: &str, expr: &Expr) -> DFResult<String> {
    match expr {
        Expr::Literal(
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)),
            _,
        ) => Ok(s.clone()),
        other => plan_err!("{function} arguments must be string literals, got {other}"),
    }
}
