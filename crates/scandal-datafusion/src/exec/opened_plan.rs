//! Binding a DataFusion physical input to its shared execution.

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use scandal::compile::Blueprint;
use scandal::format::{Layout, ScanRequest};
use scandal::io::IoScheduler;
use scandal::plan::{ColMask, Plan};
use scandal::scan::{OrderMode, Scan, ScanBuilder};
use scandal_tokio::SharedIoPump;
use vortex_array::dtype::DType;

use super::ScandalExec;
use crate::expr::PushedPredicate;
use crate::provider::vortex_to_df_err;

/// An exact directory can be bound to any compatible query before opening
/// files. Other inputs have already been expanded in this execution.
pub(super) enum ScanInput {
    Directory {
        layout: Layout,
        footer_budget: usize,
    },
    Direct(Arc<Plan>),
}

impl ScanInput {
    pub(super) fn root(&self) -> &Arc<Plan> {
        match self {
            Self::Directory { layout, .. } => layout.root(),
            Self::Direct(root) => root,
        }
    }
}

/// A query and its physical input, plus the host resources used to execute it.
pub(crate) struct OpenedPlan {
    pub(super) input: ScanInput,
    /// The plans of the table's parts that kept rows, in row order.
    pub(crate) parts: Vec<Arc<Plan>>,
    /// The request the parts were planned for, which the scan runs: its blueprint, needs, tuning and
    /// pruned-zone counter.
    pub(crate) request: Arc<ScanRequest>,
    /// Inputs to the custom compiler, including live predicates. Only needed
    /// while rebinding a heterogeneous table's remaining physical types.
    pub(crate) predicates: Vec<PushedPredicate>,
    /// The columns the plan opened.
    pub(crate) open_cols: ColMask,
    pub(crate) scheduler: Arc<IoScheduler>,
    pub(crate) pump: Arc<SharedIoPump>,
}

impl OpenedPlan {
    pub(crate) fn scan_builder(
        &self,
        source: &ScandalExec,
        order: OrderMode,
    ) -> DFResult<ScanBuilder> {
        let scheduler = Arc::clone(&self.scheduler);
        let request = Arc::clone(&self.request);
        let mut builder = match &self.input {
            ScanInput::Directory {
                layout,
                footer_budget,
            } => {
                // Partitions can start late. Active workers borrow idle slots
                // from the same scan-wide budget, including for reductions.
                layout
                    .plan(request, order)
                    .map_err(vortex_to_df_err)?
                    .builder(scheduler)
                    .map_options(|options| {
                        options
                            .with_max_concurrent_lazy_scouts(*footer_budget)
                            .with_max_scan_lazy_scouts(*footer_budget)
                    })
            }
            // Preserve counters already credited by file expansion and joins.
            ScanInput::Direct(root) => {
                Scan::builder_with_scheduler(Arc::clone(root), request, scheduler, order)
            }
        }
        .with_session(source.vortex_session().clone());
        if let Some(kv) = source.kv_cache() {
            builder = builder.with_kv_cache(Arc::clone(kv));
        }
        Ok(builder)
    }

    /// The accumulator must match the file's physical type. An exact directory
    /// has one declared type even before its first file opens. Expanded parts
    /// can instead require one accumulator for each distinct type.
    pub(crate) fn aggregate_builders(
        mut self,
        source: &ScandalExec,
        compile: impl Fn(&DType, &[PushedPredicate]) -> DFResult<Arc<Blueprint>>,
    ) -> DFResult<Vec<ScanBuilder>> {
        if matches!(self.input, ScanInput::Directory { .. }) {
            return Ok(vec![self.scan_builder(source, OrderMode::Unordered)?]);
        }
        let mut groups: Vec<DTypeAggGroup> = Vec::new();
        for part in std::mem::take(&mut self.parts) {
            let dtype = part.dtype();
            if let Some(group) = groups.iter_mut().find(|group| &group.dtype == dtype) {
                group.parts.push(part);
            } else {
                groups.push(DTypeAggGroup {
                    dtype: dtype.clone(),
                    parts: vec![part],
                });
            }
        }

        // The direct root is already bound to the first live part's type.
        // Reuse the host's counters across the remaining physical bindings.
        let mut builders = Vec::with_capacity(groups.len());
        let request = Arc::clone(&self.request);
        for (index, group) in groups.into_iter().enumerate() {
            if index != 0 {
                let blueprint = compile(&group.dtype, &self.predicates)?;
                self.request = Arc::new(
                    (*request)
                        .clone()
                        .with_blueprint(blueprint)
                        .with_table_dtype(group.dtype.clone()),
                );
            }
            self.input = ScanInput::Direct(group.into_root()?);
            builders.push(self.scan_builder(source, OrderMode::Unordered)?);
        }
        Ok(builders)
    }
}

struct DTypeAggGroup {
    dtype: DType,
    parts: Vec<Arc<Plan>>,
}

impl DTypeAggGroup {
    fn into_root(mut self) -> DFResult<Arc<Plan>> {
        if self.parts.len() == 1 {
            return Ok(self.parts.swap_remove(0));
        }
        Plan::try_concat(self.dtype, self.parts).map_err(vortex_to_df_err)
    }
}
