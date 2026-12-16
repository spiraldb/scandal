//! Open sorted probes over Vortex runs.

use crate::VortexRun;
use scandal::io::IoScheduler;
use scandal::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder};
use scandal::operator::probe::{SortedProbe, SortedProbeBuilder, SortedProbeOrderMode};
use scandal::plan::{ColumnSelection, FieldOrdinal};
use std::sync::Arc;
use vortex_error::VortexResult;

/// Extension trait opening a [`SortedProbe<K>`] over a sorted Vortex file (`Footer` + lowered `Plan`).
pub trait VortexSortedProbeExt<K: ProbeKey>: Sized {
    /// Prepares a `SortedProbe` over a sorted Vortex file, scheduling at startup its `ZonedLayout` auxiliary stats
    /// segment onto `scheduler` (`FetchPriority::Pioneer`) before probing begins.
    fn builder_vortex(
        run: VortexRun,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbeBuilder<K>>;
}

impl<K: ProbeKey + 'static> VortexSortedProbeExt<K> for SortedProbe<K> {
    fn builder_vortex(
        run: VortexRun,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbeBuilder<K>> {
        let plan = run.plan_on(&scheduler)?;
        let read_plan = run.key_span_read_plan(key_col)?;
        let probe = SortedProbe::builder(plan, key_col, proj_cols, order, order_mode, scheduler);
        Ok(match read_plan {
            Some(read_plan) => probe.with_key_span_read_plan(read_plan),
            None => probe,
        })
    }
}

/// Extension trait opening a [`SortedProbe<RowKey>`] over a sorted Vortex file ordered by a
/// multi-column (or complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
pub trait VortexCompositeSortedProbeExt: Sized {
    /// Prepares a `SortedProbe<RowKey>` over a sorted Vortex file ordered by `key_spec`, scheduling at startup
    /// leading-column `ZonedLayout` statistics onto `scheduler` (`FetchPriority::Pioneer`) for $O(\log Z)$
    /// `ZoneGallop` zone skipping.
    fn builder_vortex_composite(
        run: VortexRun,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbeBuilder<RowKey>>;
}

impl VortexCompositeSortedProbeExt for SortedProbe<RowKey> {
    fn builder_vortex_composite(
        run: VortexRun,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbeBuilder<RowKey>> {
        let plan = run.plan_on(&scheduler)?;
        let read_plan = run.prefix_read_plan(&key_spec)?;
        let probe =
            SortedProbe::builder_composite(plan, key_spec, proj_cols, order_mode, scheduler);
        Ok(match read_plan {
            Some(read_plan) => probe.with_key_span_read_plan(read_plan),
            None => probe,
        })
    }
}
