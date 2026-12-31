use std::sync::Arc;

use scandal::plan::{Cell, ColumnPlan};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_error::VortexResult;

use crate::File;
use crate::fixture::Range;

const PAGE_ROWS: u64 = 1_000;

impl File {
    pub(crate) fn refine(
        &self,
        whole: ColumnPlan,
        rows: u64,
        range: Range,
    ) -> VortexResult<ColumnPlan> {
        if rows <= PAGE_ROWS {
            return Ok(whole);
        }
        let pages = rows.div_ceil(PAGE_ROWS);
        let row_ends: Arc<[u64]> = (1..=pages).map(|p| (p * PAGE_ROWS).min(rows)).collect();
        let file = self.clone();
        let fine = ColumnPlan::lazy(
            DType::Primitive(PType::I64, NonNullable),
            row_ends,
            move |i| {
                let start = i as u64 * PAGE_ROWS;
                let len = PAGE_ROWS.min(rows - start);
                let page = Range {
                    off: range.off + start * 8,
                    len: len * 8,
                };
                Ok(Arc::new(file.ids(len, page)?))
            },
        )?;
        whole.with_refine(Cell::ready(Arc::new(fine)))
    }
}
