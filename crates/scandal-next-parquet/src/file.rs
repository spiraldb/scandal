//! Row groups and fields.

use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Children, Evidence, FieldPath, Plan};
use vortex_array::dtype::DType;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure, vortex_err};

use crate::chunk::Chunk;
use crate::footer::Footer;
use crate::pages;
use crate::stats;

pub(crate) struct File {
    footer: Arc<Footer>,
    /// Row groups that have rows.
    groups: Vec<usize>,
    row_ends: Arc<[u64]>,
}

/// Columns are flat, so only fields of the root have evidence.
fn root_field(path: &FieldPath) -> Option<FieldOrdinal> {
    if let [field] = path { Some(*field) } else { None }
}

impl File {
    pub fn plan(footer: Arc<Footer>) -> VortexResult<Arc<Plan>> {
        let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
        for (ordinal, group) in footer.metadata.row_groups().iter().enumerate() {
            let n = u64::try_from(group.num_rows()).map_err(|_| vortex_err!("negative Parquet row count"))?;
            if n > 0 {
                rows += n;
                row_ends.push(rows);
                groups.push(ordinal);
            }
        }
        let dtype = footer.schema.vortex_dtype().clone();
        let file = Arc::new(File { footer, groups, row_ends: row_ends.into() });
        let children = Arc::clone(&file);
        let children = Children::new(move |group| Ok(children.group(group)));
        let plan = Plan::concat(dtype, Arc::clone(&file.row_ends), children);
        Ok(Arc::new(plan.with_evidence(Evidence::Zones(Arc::new(move |path| file.zones(root_field(path)?))))))
    }

    /// Statistics of every row group. They are in the footer, so there is nothing to load.
    fn zones(&self, field: FieldOrdinal) -> Option<Cell<ZoneTable>> {
        stats::groups(&self.footer, field, Arc::clone(&self.row_ends)).ok().flatten().map(Cell::ready)
    }

    fn group(&self, group: usize) -> Arc<Plan> {
        let rows = self.row_ends[group] - group.checked_sub(1).map_or(0, |before| self.row_ends[before]);
        let (footer, ordinal) = (Arc::clone(&self.footer), self.groups[group]);
        let fields = Children::new(move |field| column_chunk(&footer, ordinal, field).map(Arc::new));
        Arc::new(Plan::structure(rows, self.footer.schema.vortex_dtype().clone(), fields, None, None))
    }
}

/// What evidence and leaves share is declared by the plan of the chunk.
fn column_chunk(footer: &Arc<Footer>, group: usize, field: usize) -> VortexResult<Plan> {
    let DType::Struct(fields, _) = footer.schema.vortex_dtype() else { unreachable!("a file is a struct") };
    let name = fields.names().get(field).vortex_expect("a field of the root");
    let dtype = fields.field_by_index(field).vortex_expect("a field of the root");
    let leaves = footer.schema.leaf_range(FieldOrdinal(field)).unwrap_or(0..0);
    vortex_ensure!(leaves.len() == 1 && !dtype.is_nested(), "Parquet column {name} is nested, which is not supported");
    let chunk = Arc::new(Chunk::try_new(footer, group, leaves.start, dtype)?);
    let index = pages::index(&chunk)?;
    let page_zones = index.as_ref().map(|index| stats::pages(&chunk, FieldOrdinal(field), index)).transpose()?.flatten();
    let refine = index.as_ref().filter(|_| chunk.has_page_decoder()).map(|index| pages::refine(&chunk, index));
    let mut plan = chunk.holding(match (chunk.whole(), refine) {
        (Ok(plan), Some(refine)) => plan.with_refine(refine),
        // Too large for one read.
        (Err(_), Some(refine)) => Plan::unopened(chunk.rows, chunk.dtype.clone(), refine),
        (whole, None) => whole?,
    });
    if let Some(index) = &index {
        plan = plan.holding(index);
    }
    plan.evidence = page_zones.map(Evidence::zones).into_iter().chain(chunk.values().map(Evidence::values)).collect();
    Ok(plan)
}
