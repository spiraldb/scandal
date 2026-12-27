//! A parent cut is legal only if no selected physical page straddles it.

use std::ops::Range;
use std::sync::Arc;

use parquet::file::page_index::index_reader::{decode_column_index, decode_offset_index};
use parquet::file::page_index::offset_index::PageLocation;
use scandal_next::plan::{Buffer, Cell, ColumnPlan as Plan, Span, Step};
use scandal_parquet::pages::PageRangePlanner;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Pack, Window};

impl Pack {
    pub(super) fn refine(self: &Arc<Self>, coarse: VortexResult<Plan>) -> VortexResult<Plan> {
        let group = self.footer.metadata.row_group(self.group);
        let mut inputs = Vec::with_capacity(self.leaves.len());
        for &leaf in &self.leaves {
            let Some(range) = group.column(leaf).offset_index_range() else {
                return coarse;
            };
            inputs.push(self.footer.need(&range)?);
        }
        let tail = Span::trailer(self.footer.object, self.footer.len);
        let resident = |range: Range<u64>| range.start >= tail.offset;
        let histograms = self.apart
            && inputs.iter().all(|s| s.offset >= tail.offset)
            && self.leaves.iter().all(|&leaf| {
                group
                    .column(leaf)
                    .column_index_range()
                    .is_some_and(resident)
            });
        if histograms {
            for &leaf in &self.leaves {
                inputs.push(
                    self.footer.need(
                        &group
                            .column(leaf)
                            .column_index_range()
                            .unwrap_or_else(|| unreachable!("column index was requested")),
                    )?,
                );
            }
        }
        let pack = Arc::clone(self);
        let refine = Cell::read(inputs, move |mut inputs| {
            let mut indexes = Vec::with_capacity(inputs.len());
            let mut weight = 0;
            for (input, chunk) in inputs.by_ref().take(pack.chunks.len()).zip(&pack.chunks) {
                let index = decode_offset_index(&input.clone().into_bytes())
                    .map_err(|e| vortex_err!("{e}"))?;
                let pages = index.page_locations();
                vortex_ensure!(
                    PageRangePlanner::offset_index_is_sound(pages, chunk, pack.rows),
                    "nested Parquet offset index contradicts its chunk"
                );
                weight += pages.len() * size_of::<PageLocation>();
                indexes.push(Arc::from(pages.as_slice()));
            }
            let indexes: Arc<[Arc<[PageLocation]>]> = indexes.into();
            if histograms {
                let group = pack.footer.metadata.row_group(pack.group);
                let columns = inputs
                    .zip(&pack.leaves)
                    .map(|(bytes, &i)| {
                        decode_column_index(bytes, group.column(i).column_type())
                            .map_err(|e| vortex_err!("{e}"))
                    })
                    .collect::<VortexResult<Vec<_>>>()?;
                if let Some(plan) = pack.indexed(&indexes, &columns)? {
                    return Ok(Step::Ready(Arc::new(plan), weight));
                }
            }
            let plan = pack.paged(indexes)?;
            Ok(Step::Ready(Arc::new(plan), weight))
        });
        // Resident histograms describe both domains with no further I/O.
        if histograms {
            return Ok(Plan::unopened(self.rows, self.dtype.clone(), refine));
        }
        Ok(match coarse {
            Ok(plan) => plan.with_refine(refine)?,
            Err(_) => Plan::unopened(self.rows, self.dtype.clone(), refine),
        })
    }

    fn paged(self: &Arc<Self>, indexes: Arc<[Arc<[PageLocation]>]>) -> VortexResult<Plan> {
        let shortest = indexes
            .iter()
            .min_by_key(|pages| pages.len())
            .ok_or_else(|| vortex_err!("no nested pages"))?;
        let ends: Arc<[u64]> = shortest
            .iter()
            .skip(1)
            .map(|p| p.first_row_index)
            .filter(|row| {
                indexes.iter().all(|pages| {
                    pages
                        .binary_search_by_key(row, |p| p.first_row_index)
                        .is_ok()
                })
            })
            .map(|row| row as u64)
            .chain([self.rows])
            .collect();

        // All windows share a single declaration of each dictionary prefix.
        let mut dictionaries = Vec::new();
        let mut entries = Vec::new();
        for (i, (pages, chunk)) in indexes.iter().zip(&self.chunks).enumerate() {
            let prefix = chunk.start..pages[0].offset as u64;
            if self.apart {
                entries.push(
                    (!prefix.is_empty())
                        .then(|| self.dictionary(i, prefix))
                        .transpose()?,
                );
            } else if !prefix.is_empty() {
                let dictionary = Cell::read(self.footer.need(&prefix)?, |bytes| {
                    Ok(Step::Ready(bytes.clone().into_bytes(), bytes.len()))
                });
                dictionaries.push((prefix, dictionary));
            }
        }
        let pack = Arc::clone(self);
        let row_ends = Arc::clone(&ends);
        let shared = dictionaries.clone();
        let tables = entries.clone();
        let children = move |i: usize| {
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
                for page in pages[first..]
                    .iter()
                    .take_while(|p| (p.first_row_index as u64) < rows.end)
                {
                    let from = page.offset as u64;
                    let range = from..from + page.compressed_page_size as u64;
                    inputs.push(Buffer::Read(pack.footer.need(&range)?));
                    ranges.push(range);
                }
            }
            let window = Window {
                pack: Arc::clone(&pack),
                rows,
                indexes: Arc::clone(&indexes),
            };
            let plan = if pack.apart {
                window.apart(inputs, ranges, &tables).0
            } else {
                window.plan(inputs, ranges)
            };
            Ok(Arc::new(plan))
        };
        let mut plan = Plan::lazy(self.dtype.clone(), row_ends, children)?;
        for (_, cell) in dictionaries {
            plan = plan.holding(&cell);
        }
        for dict in entries.iter().flatten() {
            plan = plan.holding(&dict.page).holding_column(&dict.values)?;
        }
        Ok(plan)
    }
}
