//! A compressed search is valid only over a complete independently
//! readable key. A failed shortcut yields no partial search results.
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use crate::kernel::SortOrder;
use crate::plan::{KeySlice, Plan, ReadBuffers, RowSet};

pub(super) struct Search<'a> {
    pub(super) plan: Arc<Plan>,
    pub(super) buffers: &'a ReadBuffers,
}

impl Search<'_> {
    pub(super) fn probe(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
    ) -> VortexResult<Option<RowSet>> {
        self.probe_plan(&self.plan, keys, order)
    }
    fn probe_plan(
        &self,
        plan: &Plan,
        keys: &KeySlice<'_>,
        order: &SortOrder,
    ) -> VortexResult<Option<RowSet>> {
        match plan {
            Plan::Leaf(leaf) => {
                let matches = leaf.probe_sorted(keys, order, self.buffers).transpose()?;
                if let Some(bounds) = matches.as_ref().and_then(RowSet::bounds)
                    && bounds.end > leaf.row_count()
                {
                    vortex_bail!("sorted probe returned rows outside the leaf");
                }
                Ok(matches)
            }
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. } => self.probe_plan(data, keys, order),
            Plan::Concat(seq) => {
                let mut runs = Vec::new();
                let rows = RowSet::from_range(0..seq.estimated_physical_rows());
                for part in seq.selected(&rows) {
                    let part = part?;
                    let child = part.partition_plan(None)?;
                    if child.row_domain().exact_rows() != Some(part.parent_row_span.row_count())
                        || child.dtype() != seq.dtype()
                    {
                        return Ok(None);
                    }
                    let Some(hits) = self.probe_plan(&child, keys, order)? else {
                        return Ok(None);
                    };
                    hits.visit_runs(|run| runs.push(part.parent_row_span.range_to_parent(run)));
                }
                Ok(Some(RowSet::from_ranges(runs)))
            }
            _ => Ok(None),
        }
    }
}
