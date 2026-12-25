//! A parent cut is legal only if no selected physical page straddles it.

use std::sync::Arc;

use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::page_index::offset_index::PageLocation;
use scandal_next::plan::{Buffer, Cell, Children, Plan, Step};
use scandal_parquet::pages::PageRangePlanner;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Pack, Window};
use crate::footer::taken;

impl Pack {
    pub(super) fn refine(self: &Arc<Self>, coarse: VortexResult<Plan>) -> VortexResult<Plan> {
        let group = self.footer.metadata.row_group(self.group);
        let mut inputs = Vec::with_capacity(self.leaves.len());
        for &leaf in &self.leaves {
            let Some(range) = group.column(leaf).offset_index_range() else { return coarse };
            inputs.push(self.footer.need(&range)?);
        }
        let pack = self.clone();
        let refine = Cell::read(inputs, move |inputs| {
            let mut indexes = Vec::with_capacity(inputs.len());
            let mut weight = 0;
            for (input, chunk) in inputs.zip(&pack.chunks) {
                let index = decode_offset_index(&taken(input)).map_err(|e| vortex_err!("{e}"))?;
                let pages = index.page_locations();
                vortex_ensure!(PageRangePlanner::offset_index_is_sound(pages, chunk, pack.rows),
                    "nested Parquet offset index contradicts its chunk");
                weight += pages.len() * size_of::<PageLocation>();
                indexes.push(Arc::from(pages.as_slice()));
            }
            let plan = pack.paged(indexes.into())?;
            Ok(Step::Ready(Arc::new(plan), weight))
        });
        Ok(match coarse {
            Ok(plan) => plan.with_refine(refine),
            Err(_) => Plan::unopened(self.rows, self.dtype.clone(), refine),
        })
    }

    fn paged(self: &Arc<Self>, indexes: Arc<[Arc<[PageLocation]>]>) -> VortexResult<Plan> {
        let shortest = indexes.iter().min_by_key(|pages| pages.len())
            .ok_or_else(|| vortex_err!("no nested pages"))?;
        let ends: Arc<[u64]> = shortest.iter().skip(1).map(|p| p.first_row_index)
            .filter(|row| indexes.iter().all(|pages| pages.binary_search_by_key(row, |p| p.first_row_index).is_ok()))
            .map(|row| row as u64).chain([self.rows]).collect();

        // All windows share a single declaration of each dictionary prefix.
        let mut dictionaries = Vec::new();
        for (pages, chunk) in indexes.iter().zip(&self.chunks) {
            let prefix = chunk.start..pages[0].offset as u64;
            if !prefix.is_empty() {
                let dictionary = match self.footer.need(&prefix)? {
                    Buffer::Shared(cell) => cell,
                    Buffer::Read(span) => Cell::read(span, |bytes| {
                        Ok(Step::Ready(bytes.clone().into_bytes(), bytes.len()))
                    }),
                };
                dictionaries.push((prefix, dictionary));
            }
        }
        let pack = self.clone();
        let row_ends = ends.clone();
        let shared = dictionaries.clone();
        let children = Children::new(move |i| {
            let start = i.checked_sub(1).map_or(0, |j| ends[j]);
            let rows = start..ends[i];
            let mut inputs = Vec::new();
            let mut ranges = Vec::new();
            for (range, cell) in &shared {
                inputs.push(Buffer::Shared(cell.clone()));
                ranges.push(range.clone());
            }
            for pages in indexes.iter() {
                let first = pages.partition_point(|p| (p.first_row_index as u64) < start);
                for page in pages[first..].iter().take_while(|p| (p.first_row_index as u64) < rows.end) {
                    let from = page.offset as u64;
                    let range = from..from + page.compressed_page_size as u64;
                    inputs.push(pack.footer.need(&range)?);
                    ranges.push(range);
                }
            }
            let window = Window { pack: pack.clone(), rows, indexes: indexes.clone() };
            Ok(Arc::new(window.plan(inputs, ranges)))
        });
        let mut plan = Plan::concat(self.dtype.clone(), row_ends, children);
        for (_, cell) in dictionaries { plan = plan.holding(&cell); }
        Ok(plan)
    }
}
