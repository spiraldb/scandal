//! Sans-IO $K$-way Vortex LSM `Merge` opener (`#[cfg(feature = "merge")]`).

use std::sync::Arc;

use vortex_error::VortexResult;

use scandal::io::IoScheduler;
use scandal::kernel::{CompositeKeySpec, DuplicateKeyPolicy, RowKey, SortOrder};
use scandal::operator::merge::{Merge, MergeBuilder, MergeKey};
use scandal::plan::{ColumnSelection, FieldOrdinal};

use scandal::operator::ordered::{KeySpanReadPlan, OrderedRun};

use crate::VortexRun;

/// Extension trait opening a sans-IO $K$-way [`Merge<K>`] over sorted Vortex file runs.
pub trait VortexMergeExt<K: MergeKey>: Sized {
    /// Prepares a sans-IO $K$-way `Merge` over sorted Vortex files (`0..K`, oldest -> newest),
    /// coalescing all $K$ `ZonedLayout` statistics-table reads into a single `FetchPriority::Pioneer` wave!
    fn builder_vortex_runs(
        vortex_runs: Vec<VortexRun>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<MergeBuilder<K>>;
}

impl<K: MergeKey> VortexMergeExt<K> for Merge<K> {
    fn builder_vortex_runs(
        vortex_runs: Vec<VortexRun>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<MergeBuilder<K>> {
        let (plans, read_plans) = prepare_runs(vortex_runs, &scheduler, |run| {
            run.key_span_read_plan(key_col)
        })?;
        let merge = Merge::builder(
            plans,
            key_col,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        );
        Ok(merge.with_key_span_read_plans(read_plans))
    }
}

/// Extension trait opening a sans-IO $K$-way [`Merge<RowKey>`] over sorted Vortex file runs ordered
/// by a multi-column (or complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
pub trait VortexCompositeMergeExt: Sized {
    /// Prepares a sans-IO $K$-way `Merge<RowKey>` over sorted Vortex files (`0..K`, oldest -> newest)
    /// ordered by `key_spec`, coalescing all $K$ leading-column `ZonedLayout` statistics-table reads
    /// into a single `FetchPriority::Pioneer` wave for sound zero-decode `PassthroughZone` emission!
    fn builder_vortex_composite_runs(
        vortex_runs: Vec<VortexRun>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<MergeBuilder<RowKey>>;
}

impl VortexCompositeMergeExt for Merge<RowKey> {
    fn builder_vortex_composite_runs(
        vortex_runs: Vec<VortexRun>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<MergeBuilder<RowKey>> {
        let (plans, read_plans) = prepare_runs(vortex_runs, &scheduler, |run| {
            run.prefix_read_plan(&key_spec)
        })?;
        let merge = Merge::builder_composite_runs(
            plans,
            key_spec,
            proj_cols,
            duplicate_key_policy,
            scheduler,
        );
        Ok(merge.with_key_span_read_plans(read_plans))
    }
}

type PreparedRuns<K> = (Vec<OrderedRun<K>>, Vec<(usize, KeySpanReadPlan<K>)>);

fn prepare_runs<K>(
    runs: Vec<VortexRun>,
    scheduler: &Arc<IoScheduler>,
    read_plan: impl Fn(&VortexRun) -> VortexResult<Option<KeySpanReadPlan<K>>>,
) -> VortexResult<PreparedRuns<K>> {
    let mut plans = Vec::with_capacity(runs.len());
    let mut read_plans = Vec::new();
    for (index, run) in runs.into_iter().enumerate() {
        plans.push((run.plan_on(scheduler)?, None));
        if let Some(metadata) = read_plan(&run)? {
            read_plans.push((index, metadata));
        }
    }
    Ok((plans, read_plans))
}
