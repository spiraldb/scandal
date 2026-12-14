//! End-to-end coverage of [`ZonemapSortEliminationRule`] over Vortex files whose zone maps carry
//! the `vortex.is_sorted(strict=false)` aggregate.
//!
//! With every zone proven sorted, the rule removes the `SortExec`, picks a forward or reverse
//! ordered scan, and skips intra-zone verification. Verification is not exposed publicly, so the
//! tests observe it through its one planner-visible consequence: a `LIMIT` is pushed into the
//! `ScandalExec` (no `GlobalLimitExec` kept above it) only when the scan does not verify within
//! zones. Every query is checked row by row against a brute-force Rust sort.
#![allow(clippy::tests_outside_test_module)]

use std::any::Any;
use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use scandal::operator::scan::OrderMode;
use scandal::plan::{AggregateEmptyOptions, AggregateFnVTableExt, NumericalAggregateOpts};
use scandal_datafusion::{
    ScandalExec, ScandalFormat, ScandalTableConfig, ScandalTableProvider,
    register_scandal_new_rules, register_scandal_rules,
};
use tempfile::TempDir;
use vortex_array::aggregate_fn::EmptyOptions;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBufferMut;
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::LayoutStrategy;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::collect::CollectStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};
use vortex_layout::session::LayoutSession;
use vortex_session::VortexSession;

/// Rows per zone of the sort column's zone map.
const ZONE_ROWS: usize = 16;
/// Rows the `LIMIT` queries keep: crosses the first zone boundary.
const LIMIT: usize = 20;

fn writer_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<DTypeSession>()
        .with::<ArraySession>()
        .with::<KernelSession>()
        .with::<LayoutSession>()
        .with::<ScalarFnSession>()
        .with::<StatsSession>()
        .with::<AggregateFnSession>()
        .with::<MemorySession>()
        .with::<RuntimeSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_layout::initialize(&session);
    vortex_scan::initialize(&session);
    register_default_encodings(&session);
    session
}

/// Writes a one-column (`k`) Vortex file whose zone map keeps Min, Max, NullCount,
/// `IsSorted(strict=false)` and, for floats, NanCount every [`ZONE_ROWS`] rows. The rule refuses
/// float zones without a proven-zero NaN count.
fn write_sorted_zoned(dir: &Path, name: &str, k: ArrayRef) -> VortexResult<PathBuf> {
    let mut aggregate_fns = vec![
        Min.bind(NumericalAggregateOpts::default()),
        Max.bind(NumericalAggregateOpts::default()),
        NullCount.bind(AggregateEmptyOptions),
        IsSorted.bind(IsSortedOptions { strict: false }),
    ];
    if k.dtype().is_float() {
        aggregate_fns.push(NanCount.bind(EmptyOptions));
    }
    let session = writer_session();
    let bytes = block_on(|handle| async move {
        let session = session.with_handle(handle);
        let table = StructArray::from_fields(&[("k", k)])?.into_array();
        let zoned: Arc<dyn LayoutStrategy> = Arc::new(ZonedStrategy::new(
            ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()),
            CollectStrategy::new(FlatLayoutStrategy::default()),
            ZonedLayoutOptions {
                block_size: NonZeroUsize::new(ZONE_ROWS).unwrap_or(NonZeroUsize::MIN),
                aggregate_fns: Some(Arc::from(aggregate_fns)),
                concurrency: NonZeroUsize::MIN,
            },
        ));
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(ZONE_ROWS)
            .with_data_block_target_bytes(None)
            .with_field_writer(FieldPath::from_name("k"), zoned)
            .build();
        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, table.to_array_stream())
            .await?;
        Ok::<_, VortexError>(out.freeze())
    })?;
    let path = dir.join(name);
    std::fs::write(&path, bytes.as_slice()).map_err(|e| vortex_err!("{e}"))?;
    Ok(path)
}

async fn scandal_ctx(path: PathBuf) -> VortexResult<SessionContext> {
    let provider = ScandalTableProvider::try_from_local_paths(
        ScandalFormat::Vortex,
        vec![path],
        ScandalTableConfig::default().with_cache_metadata(true),
    )
    .await
    .map_err(|e| vortex_err!("{e}"))?;
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features();
    let state = register_scandal_new_rules(register_scandal_rules(state)).build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(provider))
        .map_err(|e| vortex_err!("{e}"))?;
    Ok(ctx)
}

fn nodes<T: ExecutionPlan + 'static>(plan: &Arc<dyn ExecutionPlan>) -> Vec<Arc<T>> {
    let mut out = Vec::new();
    let mut stack = vec![Arc::clone(plan)];
    while let Some(node) = stack.pop() {
        stack.extend(node.children().into_iter().cloned());
        if (node.as_ref() as &dyn Any).is::<T>()
            && let Ok(down) = Arc::downcast::<T>(node as Arc<dyn Any + Send + Sync>)
        {
            out.push(down);
        }
    }
    out
}

/// What a query's plan must show.
#[derive(Clone, Copy)]
enum Expect {
    /// The sort is gone: one ordered scan in this mode that skips intra-zone verification.
    Eliminated(OrderMode),
    /// Intra-zone order is not proven: the sort may stay, but if it goes the scan must verify
    /// within zones (so a `LIMIT` is never pushed into it).
    Verified,
}

/// Plans `sql`, checks the plan against `expect`, and returns the collected batches.
async fn run(
    ctx: &SessionContext,
    sql: &str,
    expect: Expect,
    limit: Option<usize>,
) -> VortexResult<Vec<RecordBatch>> {
    let plan = ctx
        .sql(sql)
        .await
        .map_err(|e| vortex_err!("{e}"))?
        .create_physical_plan()
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    let sorted =
        !nodes::<SortExec>(&plan).is_empty() || !nodes::<SortPreservingMergeExec>(&plan).is_empty();
    let scans = nodes::<ScandalExec>(&plan);
    vortex_ensure!(
        scans.len() == 1,
        "`{sql}` has {} scans:\n{shown}",
        scans.len()
    );
    // The rule pushes a limit into the scan only when it skips intra-zone verification.
    let skips_verification = limit
        .is_some_and(|n| scans[0].limit() == Some(n) && nodes::<GlobalLimitExec>(&plan).is_empty());
    match expect {
        Expect::Eliminated(mode) => {
            vortex_ensure!(!sorted, "`{sql}` kept a sort:\n{shown}");
            vortex_ensure!(
                scans[0].order_mode() == mode,
                "`{sql}` scans in {:?}, expected {mode:?}:\n{shown}",
                scans[0].order_mode()
            );
            vortex_ensure!(
                limit.is_none() || skips_verification,
                "`{sql}` verifies within zones (limit not pushed into the scan):\n{shown}"
            );
        }
        Expect::Verified => vortex_ensure!(
            sorted || !skips_verification,
            "`{sql}` trusts unproven intra-zone order:\n{shown}"
        ),
    }
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .map_err(|e| vortex_err!("{e}"))
}

fn column<A: Array + Clone + 'static>(batches: &[RecordBatch]) -> VortexResult<Vec<A>> {
    batches
        .iter()
        .map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<A>()
                .cloned()
                .ok_or_else(|| vortex_err!("unexpected column type {}", b.column(0).data_type()))
        })
        .collect()
}

/// Runs `ORDER BY k` / `ORDER BY k DESC`, with and without a `LIMIT`, and compares each answer
/// row by row against `oracle` sorted under `cmp` (bit-exact via `same`). `proven` says every
/// zone's order is proven, so each sort must be eliminated without intra-zone verification.
async fn check_orders<T: Copy + std::fmt::Debug>(
    ctx: &SessionContext,
    proven: bool,
    oracle: &[T],
    cmp: fn(&T, &T) -> Ordering,
    same: fn(T, T) -> bool,
    read: fn(&[RecordBatch]) -> VortexResult<Vec<T>>,
) -> VortexResult<()> {
    let mut asc = oracle.to_vec();
    asc.sort_by(cmp);
    let mut desc = asc.clone();
    desc.reverse();
    for (sql, mode, limit, want) in [
        (
            "SELECT k FROM t ORDER BY k",
            OrderMode::RowOrdered,
            None,
            &asc,
        ),
        (
            "SELECT k FROM t ORDER BY k DESC",
            OrderMode::Reverse,
            None,
            &desc,
        ),
        (
            "SELECT k FROM t ORDER BY k LIMIT 20",
            OrderMode::RowOrdered,
            Some(LIMIT),
            &asc,
        ),
        (
            "SELECT k FROM t ORDER BY k DESC LIMIT 20",
            OrderMode::Reverse,
            Some(LIMIT),
            &desc,
        ),
    ] {
        let expect = if proven {
            Expect::Eliminated(mode)
        } else {
            Expect::Verified
        };
        let got = read(&run(ctx, sql, expect, limit).await?)?;
        let want = &want[..limit.unwrap_or(want.len())];
        vortex_ensure!(
            got.len() == want.len(),
            "`{sql}`: {} rows, want {}",
            got.len(),
            want.len()
        );
        for (row, (&g, &w)) in got.iter().zip(want).enumerate() {
            vortex_ensure!(same(g, w), "`{sql}` row {row}: got {g:?}, want {w:?}");
        }
    }
    Ok(())
}

/// Ascending i64 key over 5 zones, values never overlapping across zones, duplicates inside.
#[tokio::test]
async fn sorted_zone_maps_i64_skip_intra_zone_verification() -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let keys: Vec<i64> = (0..ZONE_ROWS * 5)
        .map(|i| i64::try_from(i / 4).unwrap_or(0) * 10 - 50)
        .collect();
    let path = write_sorted_zoned(
        tmp.path(),
        "i64.vortex",
        PrimitiveArray::from_iter(keys.iter().copied()).into_array(),
    )?;
    let ctx = scandal_ctx(path).await?;
    check_orders(
        &ctx,
        true,
        &keys,
        Ord::cmp,
        |a, b| a == b,
        |batches| {
            Ok(column::<Int64Array>(batches)?
                .iter()
                .flat_map(|a| a.values().iter().copied())
                .collect())
        },
    )
    .await
}

/// A NaN-free f64 key over 4 non-overlapping zones whose second zone holds `zeros` among
/// negatives and positives.
fn f64_keys(zeros: [f64; 3]) -> Vec<f64> {
    let step = |i: usize| f64::from(u32::try_from(i).unwrap_or(0));
    let mid = ZONE_ROWS - zeros.len();
    let mut keys = Vec::with_capacity(ZONE_ROWS * 4);
    keys.extend((0..ZONE_ROWS).map(|i| -100.0 + step(i)));
    keys.extend((0..mid / 2).map(|i| -10.0 + step(i)));
    keys.extend(zeros);
    keys.extend((0..mid - mid / 2).map(|i| 0.5 + step(i)));
    keys.extend((0..ZONE_ROWS * 2).map(|i| 50.0 + step(i / 3)));
    keys
}

async fn check_f64(name: &str, keys: &[f64], proven: bool) -> VortexResult<()> {
    let tmp = TempDir::new().map_err(|e| vortex_err!("{e}"))?;
    let path = write_sorted_zoned(
        tmp.path(),
        name,
        PrimitiveArray::from_iter(keys.iter().copied()).into_array(),
    )?;
    let ctx = scandal_ctx(path).await?;
    check_orders(
        &ctx,
        proven,
        keys,
        f64::total_cmp,
        |a, b| a.to_bits() == b.to_bits(),
        |batches| {
            Ok(column::<Float64Array>(batches)?
                .iter()
                .flat_map(|a| a.values().iter().copied())
                .collect())
        },
    )
    .await
}

/// Ascending f64 key with `-0.0, 0.0, 0.0` inside one zone: sorted under DataFusion's
/// `total_cmp` order, so every sort is eliminated without intra-zone verification and the
/// answers keep `-0.0` before `0.0` bit for bit.
#[tokio::test]
async fn sorted_zone_maps_f64_signed_zeros_skip_intra_zone_verification() -> VortexResult<()> {
    check_f64("f64_sorted.vortex", &f64_keys([-0.0, 0.0, 0.0]), true).await
}

/// One zone holds `0.0, -0.0, 0.0`: IEEE-equal but out of `total_cmp` order. The zone must not
/// be trusted as sorted, and every answer must still put `-0.0` first.
#[tokio::test]
async fn sorted_zone_maps_f64_misordered_signed_zeros_stay_correct() -> VortexResult<()> {
    check_f64("f64_misordered.vortex", &f64_keys([0.0, -0.0, 0.0]), false).await
}

/// Two zones of out-of-order fractional keys inside `(0, 1)`: their bounds overlap, so neither the
/// zone order nor any zone's order is proven. Bounds once truncated to integers here, making
/// every zone look constant at `0` and the sort look eliminable without verification.
#[tokio::test]
async fn sorted_zone_maps_f64_fractional_overlapping_zones_stay_correct() -> VortexResult<()> {
    let keys: Vec<f64> = (0..ZONE_ROWS * 2)
        .map(|i| {
            let step = f64::from(u32::try_from((i * 7) % ZONE_ROWS).unwrap_or(0));
            0.1 + step * 0.05
        })
        .collect();
    check_f64("f64_fractional.vortex", &keys, false).await
}
