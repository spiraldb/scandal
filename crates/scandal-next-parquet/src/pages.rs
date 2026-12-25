//! The offset index, and a chunk as one leaf per page.

use std::sync::Arc;

use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use scandal::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Children, Evidence, Need, Plan, Shape, Step};
use scandal_parquet::pages::PageRangePlanner;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::chunk::Chunk;
use crate::membership::Membership;

/// Where the pages of a chunk are, checked against the chunk.
pub(crate) struct PageIndex {
    pub offsets: OffsetIndexMetaData,
    pub row_ends: Arc<[u64]>,
}

/// None if the chunk has no offset index.
pub(crate) fn index(chunk: &Arc<Chunk>) -> VortexResult<Option<Cell<PageIndex>>> {
    let Some(range) = chunk.meta().offset_index_range() else { return Ok(None) };
    let owner = Arc::clone(chunk);
    chunk.metadata_cell(range, vec![], move |bytes, _| {
        let offsets = decode_offset_index(bytes).map_err(|e| vortex_err!("{e}"))?;
        let pages = offsets.page_locations();
        vortex_ensure!(
            PageRangePlanner::offset_index_is_sound(pages, &owner.bytes, owner.rows),
            "Parquet offset index contradicts its column chunk"
        );
        let ends = pages[1..].iter().map(|page| page.first_row_index as u64);
        let row_ends = ends.chain([owner.rows]).collect();
        Ok(PageIndex { offsets, row_ends })
    })
    .map(Some)
}

/// The chunk again, as one leaf per page.
pub(crate) fn refine(chunk: &Arc<Chunk>, field: FieldOrdinal, index: &Cell<PageIndex>) -> Cell<Arc<Plan>> {
    let chunk = Arc::clone(chunk);
    Cell::new(vec![Need::Value(index.erase())], move |inputs| {
        let index = inputs.value::<PageIndex>(0);
        // Some writers do not mention the dictionary in the footer. It fills the gap at the front.
        let first = index.offsets.page_locations()[0].offset as u64;
        let chunk = match chunk.dictionary_before(first) {
            Some(chunk) => Arc::new(chunk?),
            None => Arc::clone(&chunk),
        };
        let weight = index.row_ends.len() * size_of::<(u64, u64, u64)>();
        Ok(Step::Ready(Arc::new(paged(chunk, field, index)), weight))
    })
}

fn paged(chunk: Arc<Chunk>, field: FieldOrdinal, index: Arc<PageIndex>) -> Plan {
    let owner = Arc::clone(&chunk);
    // The pages need the dictionary anyway, so asking it first costs no bytes here.
    let membership = Membership(move |other| (other == field).then(|| Arc::clone(&owner)));
    Plan {
        rows: chunk.rows,
        dtype: chunk.dtype.clone(),
        shape: Some(Shape::Concat {
            row_ends: Arc::clone(&index.row_ends),
            children: Children::new(move |page| {
                let start = page.checked_sub(1).map_or(0, |before| index.row_ends[before]);
                let at = &index.offsets.page_locations()[page];
                let bytes = at.offset as u64..at.offset as u64 + at.compressed_page_size as u64;
                chunk.page(page as u32, index.row_ends[page] - start, &bytes).map(Arc::new)
            }),
        }),
        evidence: vec![Evidence::Index(Arc::new(membership))],
        refine: None,
        deletes: None,
    }
}
