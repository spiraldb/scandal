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
            Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
                self.probe_plan(data, keys, order)
            }
            Plan::Concat(seq) => {
                let mut runs = Vec::new();
                let Some(count) = seq.row_domain().exact_rows() else {
                    return Ok(None);
                };
                let rows = RowSet::from_range(0..count);
                for part in seq.selected(&rows) {
                    let part = part?;
                    let (child, count) = part.resolve(None)?;
                    if count != part.parent_row_span.row_count() || child.dtype() != seq.dtype() {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::SubtreeDemand;
    use crate::plan::PartitionSource;
    use vortex_array::dtype::DType;

    #[derive(Debug)]
    struct Unindexed;

    impl PartitionSource for Unindexed {
        fn partition_count(&self) -> usize {
            1
        }
        fn dtype(&self) -> &DType {
            &DType::Null
        }
        fn partition_plan(&self, _: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
            panic!("an unknown extent cannot justify compressed search")
        }
    }

    #[test]
    fn estimated_zero_declines_instead_of_returning_no_hits() -> VortexResult<()> {
        let search = Search {
            plan: Plan::from_partition_source(Arc::new(Unindexed)),
            buffers: &ReadBuffers::empty(),
        };
        let keys = KeySlice { data: &[1], len: 1 };
        assert!(search.probe(&keys, &SortOrder::ascending_sql())?.is_none());
        Ok(())
    }
}
