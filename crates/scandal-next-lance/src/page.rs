//! The pages of a column. Each is a leaf of its own kind, and has its own codec, because encodings
//! and dictionaries belong to a page.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow::datatypes::Field;
use lance_encoding::decoder::{ColumnInfo, PageEncoding, PageInfo};
use lance_encoding::format::metadata::page_layout::Layout;
use lance_encoding::format::metadata::{PageLayout, RepDefLayer};
use scandal_next::plan::{Children, Plan, Span};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{constant, full_zip, mini_block};
use crate::file::span;

/// The least that is worth reading on its own. Smaller chunks are read with their neighbours.
pub(crate) const RUN_BYTES: u64 = 16 << 10;

/// What holds for all pages of a column.
#[derive(Clone)]
pub(crate) struct Pages {
    pub object: u32,
    pub rows: u64,
    /// The type of the values in Arrow.
    pub field: Field,
    pub dtype: DType,
    pub session: VortexSession,
}

impl Pages {
    pub fn plan(self, column: &Arc<ColumnInfo>) -> VortexResult<Plan> {
        let mut rows = 0;
        let row_ends: Arc<[u64]> = column.page_infos.iter().map(|page| { rows += page.num_rows; rows }).collect();
        vortex_ensure!(rows == self.rows, "a Lance column of {rows} rows in a file of {}", self.rows);
        let kept: Box<[OnceLock<Arc<Plan>>]> = row_ends.iter().map(|_| OnceLock::new()).collect();
        let (dtype, column) = (self.dtype.clone(), Arc::clone(column));
        Ok(Plan::concat(dtype, row_ends, Children::new(move |i| {
            if let Some(plan) = kept[i].get() {
                return Ok(Arc::clone(plan));
            }
            let plan = Arc::new(self.page(&column.page_infos[i])?);
            Ok(Arc::clone(kept[i].get_or_init(|| plan)))
        })))
    }

    fn page(&self, page: &PageInfo) -> VortexResult<Plan> {
        let layout = match &page.encoding {
            PageEncoding::Structural(layout) => layout,
            PageEncoding::Legacy(_) => vortex_bail!("pages of Lance 2.0 are not supported"),
            PageEncoding::Planar(_) => vortex_bail!("pages of Lance 2.3, which is unstable, are not supported"),
        };
        match layout {
            PageLayout { layout: Some(Layout::MiniBlockLayout(layout)) } => mini_block::plan(self, page, layout),
            PageLayout { layout: Some(Layout::FullZipLayout(layout)) } => full_zip::plan(self, page, layout),
            PageLayout { layout: Some(Layout::ConstantLayout(layout)) } => constant::plan(self, page, layout),
            PageLayout { layout: Some(Layout::BlobLayout(_)) } => vortex_bail!("Lance blobs are not supported"),
            PageLayout { layout: None } => vortex_bail!("a Lance page without a layout"),
        }
    }

    /// Buffer `i` of a page.
    pub fn buffer(&self, page: &PageInfo, i: usize) -> VortexResult<Span> {
        let (start, len) = *page.buffer_offsets_and_sizes.get(i).ok_or_else(|| vortex_err!("a Lance page without buffer {i}"))?;
        span(self.object, start..start + len)
    }
}

/// Without lists or structs a page has one layer, whose definition level is 1 for null.
pub(crate) fn check_flat(layers: &[i32]) -> VortexResult<()> {
    let flat = matches!(layers, [layer] if *layer == RepDefLayer::RepdefAllValidItem as i32 || *layer == RepDefLayer::RepdefNullableItem as i32);
    vortex_ensure!(flat, "Lance pages of nested values are not supported");
    Ok(())
}

/// Joins neighbours, whose ends in rows and bytes are given, until they are worth a read.
pub(crate) fn runs(ends: impl Iterator<Item = (u64, u64)>) -> Vec<(u64, u64)> {
    let (mut runs, mut start, mut last) = (vec![], 0, None);
    for end in ends {
        last = Some(end);
        if end.1 - start >= RUN_BYTES {
            (start, last) = (end.1, None);
            runs.push(end);
        }
    }
    runs.extend(last);
    runs
}

pub(crate) fn part(span: Span, range: Range<u64>) -> VortexResult<Span> {
    vortex_ensure!(range.start <= range.end && range.end <= u64::from(span.len), "a Lance chunk ends after its page");
    crate::file::span(span.object, span.offset + range.start..span.offset + range.end)
}
