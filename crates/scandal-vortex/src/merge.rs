//! Sans-IO $K$-way Vortex LSM `Merge` opener (`#[cfg(feature = "merge")]`).

use std::sync::Arc;

use vortex_error::VortexResult;

use scandal::io::IoScheduler;
use scandal::kernel::{CompositeKeySpec, MergePolicy, RowKey, SortOrder};
use scandal::merge::{Merge, MergeKey};
use scandal::plan::{ColMask, FieldId, Plan};

use scandal::probe::sorted::{KeySpanFetch, ZoneKeySpans};

use crate::VortexRun;

/// Extension trait opening a sans-IO $K$-way [`Merge<K>`] over sorted Vortex file runs.
pub trait VortexMergeExt<K: MergeKey>: Sized {
    /// Opens a sans-IO $K$-way `Merge` over sorted Vortex files (`0..K`, oldest -> newest),
    /// coalescing all $K$ `ZonedLayout` statistics-table reads into a single `Priority::Pioneer` wave!
    fn open_vortex_runs(
        vortex_runs: Vec<VortexRun>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl<K: MergeKey> VortexMergeExt<K> for Merge<K> {
    fn open_vortex_runs(
        vortex_runs: Vec<VortexRun>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let (plans, fetches) =
            prepare_runs(vortex_runs, &scheduler, |run| run.key_span_fetch(key_col))?;
        let merge = Merge::open_runs(plans, key_col, proj_cols, order, policy, scheduler);
        Ok(merge.with_pending_zone_fetches(fetches))
    }
}

/// Extension trait opening a sans-IO $K$-way [`Merge<RowKey>`] over sorted Vortex file runs ordered
/// by a multi-column (or complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
pub trait VortexCompositeMergeExt: Sized {
    /// Opens a sans-IO $K$-way `Merge<RowKey>` over sorted Vortex files (`0..K`, oldest -> newest)
    /// ordered by `key_spec`, coalescing all $K$ leading-column `ZonedLayout` statistics-table reads
    /// into a single `Priority::Pioneer` wave for sound zero-decode `PassthroughZone` emission!
    fn open_vortex_composite_runs(
        vortex_runs: Vec<VortexRun>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;
}

impl VortexCompositeMergeExt for Merge<RowKey> {
    fn open_vortex_composite_runs(
        vortex_runs: Vec<VortexRun>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        let (plans, fetches) =
            prepare_runs(vortex_runs, &scheduler, |run| run.prefix_fetch(&key_spec))?;
        let merge = Merge::open_composite_runs(plans, key_spec, proj_cols, policy, scheduler);
        Ok(merge.with_pending_zone_fetches(fetches))
    }
}

type PlainRun<K> = (Arc<Plan>, Option<ZoneKeySpans<K>>);
type PreparedRuns<K> = (Vec<PlainRun<K>>, Vec<(usize, KeySpanFetch<K>)>);

fn prepare_runs<K>(
    runs: Vec<VortexRun>,
    scheduler: &Arc<IoScheduler>,
    fetch: impl Fn(&VortexRun) -> VortexResult<Option<KeySpanFetch<K>>>,
) -> VortexResult<PreparedRuns<K>> {
    let mut plans = Vec::with_capacity(runs.len());
    let mut fetches = Vec::new();
    for (index, run) in runs.into_iter().enumerate() {
        plans.push((run.plan_on(scheduler)?, None));
        if let Some(metadata) = fetch(&run)? {
            fetches.push((index, metadata));
        }
    }
    Ok((plans, fetches))
}
