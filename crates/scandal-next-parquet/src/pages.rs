//! The offset index, and a chunk as one leaf per page.

use std::ops::Range;
use std::sync::Arc;

use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scandal_next::plan::{Cell, ColumnPlan as Plan, Step};
use scandal_parquet::pages::PageRangePlanner;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::chunk::Chunk;
use crate::footer::Footer;

/// Where the pages of a chunk are, checked against the chunk.
#[derive(Debug)]
pub(crate) struct PageIndex {
    pub offsets: OffsetIndexMetaData,
    pub row_ends: Arc<[u64]>,
}

impl PageIndex {
    pub fn rows(&self, page: usize) -> Range<u64> {
        page.checked_sub(1)
            .map_or(0, |before| self.row_ends[before])..self.row_ends[page]
    }
}

impl Footer {
    pub fn offsets(&self, group: usize, leaf: usize) -> VortexResult<Option<Cell<PageIndex>>> {
        let metadata = &self.groups(leaf)?[group];
        let column = metadata.column(self.projected(leaf));
        let Some(range) = column.offset_index_range() else {
            return Ok(None);
        };
        let span = self.need(&range)?;
        let (start, len) = column.byte_range();
        let rows = u64::try_from(metadata.num_rows())?;
        Ok(Some(
            Cell::read(span, move |bytes| {
                let offsets = decode_offset_index(bytes).map_err(|e| vortex_err!("{e}"))?;
                let pages = offsets.page_locations();
                vortex_ensure!(
                    PageRangePlanner::offset_index_is_sound(pages, &(start..start + len), rows),
                    "Parquet offset index contradicts its column chunk"
                );
                let ends = pages[1..].iter().map(|page| page.first_row_index as u64);
                let row_ends = ends.chain([rows]).collect();
                let weight = pages.len() * size_of::<u64>() + bytes.len();
                Ok(Step::Ready(PageIndex { offsets, row_ends }, weight))
            })
            .keyed_range::<PageIndex>(span, self.ordinal(group, leaf)),
        ))
    }
}

/// The chunk again, as one leaf per page.
pub(crate) fn refine(chunk: &Arc<Chunk>, index: &Cell<PageIndex>) -> Cell<Arc<Plan>> {
    let chunk = Arc::clone(chunk);
    Cell::read(index.clone(), move |index| {
        let weight = index.row_ends.len() * size_of::<(u64, u64, u64)>();
        // Some writers do not mention the dictionary in the footer. It fills the gap at the front.
        let first = index.offsets.page_locations()[0].offset as u64;
        let chunk = chunk
            .dictionary_before(first)
            .transpose()?
            .unwrap_or_else(|| Chunk::clone(&chunk));
        let chunk = Arc::new(chunk);
        Ok(Step::Ready(
            Arc::new(chunk.holding(paged(Arc::clone(&chunk), index)?)?),
            weight,
        ))
    })
}

fn paged(chunk: Arc<Chunk>, index: Arc<PageIndex>) -> VortexResult<Plan> {
    let (dtype, row_ends) = (chunk.output.clone(), Arc::clone(&index.row_ends));
    let (plain, keys) = (chunk.decoder(false), chunk.decoder(true));
    let pages = move |page| {
        let rows = index.rows(page);
        let at = &index.offsets.page_locations()[page];
        let bytes = at.offset as u64..at.offset as u64 + at.compressed_page_size as u64;
        chunk
            .page(
                &plain,
                &keys,
                rows.end - rows.start,
                chunk.footer.need(&bytes)?,
            )
            .map(Arc::new)
    };
    Plan::lazy(dtype, row_ends, pages)
}
