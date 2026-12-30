//! A parent cut is legal only if no selected physical page straddles it.

use std::sync::Arc;

use parquet::file::page_index::offset_index::PageLocation;
use scandal::plan::{Buffer, Cell, ColumnPlan as Plan, PhysicalPath, Span, Step};
use vortex_error::{VortexResult, vortex_err};

use super::{Columns, Pack, Reader, Window};
use vortex_array::dtype::DType;

impl Pack {
    pub(super) fn refine(self: &Arc<Self>) -> VortexResult<Columns> {
        let group = self.footer.metadata.row_group(self.group);
        let start = Span::trailer(self.footer.object, self.footer.len).offset;
        let histograms = self.flags == 0
            && matches!(self.reader, Reader::Split(_))
            && self.leaves.iter().all(|&i| {
                let col = group.column(i);
                [col.offset_index_range(), col.column_index_range()]
                    .into_iter()
                    .all(|range| range.is_some_and(|r| r.start >= start))
            });
        let mut offsets = vec![];
        let mut columns = vec![];
        for &i in &self.leaves {
            let Some(index) = self.footer.offsets(self.group, i)? else {
                return self.whole();
            };
            offsets.push(index);
            if histograms && let Some(column) = self.footer.column_index(self.group, i)? {
                columns.push(column);
            }
        }
        let indexes = Cell::read(offsets, |inputs| {
            let pages: Arc<[Arc<[PageLocation]>]> = inputs
                .map(|index| Arc::from(index.offsets.page_locations().as_slice()))
                .collect();
            let weight = pages.iter().map(|p| size_of_val(p.as_ref())).sum();
            Ok(Step::Ready(pages, weight))
        });
        let pack = Arc::clone(self);
        let refine = Cell::read((indexes, columns), move |(indexes, columns)| {
            let columns = columns.collect::<Vec<_>>();
            // Only a row boundary can start an independent decoder. A repeated
            // row number or a different number of root starts requires carry.
            let aligned = indexes.iter().enumerate().all(|(i, pages)| {
                pages.windows(2).enumerate().all(|(j, pair)| {
                    let rows = pair[1].first_row_index - pair[0].first_row_index;
                    rows > 0
                        && columns
                            .get(i)
                            .filter(|c| c.num_pages() == pages.len() as u64)
                            .and_then(|c| c.repetition_level_histogram(j))
                            .and_then(|h| h.first())
                            .is_none_or(|&n| n == rows)
                })
            });
            if !aligned {
                let (values, flags) = pack.whole()?;
                return Ok(Step::Ready(
                    PhysicalPath {
                        values: Arc::new(values),
                        flags: flags.into_iter().map(Arc::new).collect(),
                    },
                    0,
                ));
            }
            if let Some(plan) = pack.indexed(&indexes, &columns)? {
                return Ok(Step::Ready(
                    PhysicalPath {
                        values: Arc::new(plan),
                        flags: vec![],
                    },
                    0,
                ));
            }
            Ok(Step::Ready(pack.paged(Arc::clone(&indexes))?, 0))
        });
        if !histograms && let Ok((values, flags)) = self.whole() {
            let flags = flags
                .into_iter()
                .enumerate()
                .map(|(i, plan)| plan.with_refine(refine.stream(Some(i))))
                .collect::<VortexResult<_>>()?;
            return Ok((values.with_refine(refine.stream(None))?, flags));
        }
        let flags = (0..self.flags)
            .map(|i| Plan::unopened(self.rows, DType::Bool(false.into()), refine.stream(Some(i))))
            .collect();
        Ok((
            Plan::unopened(self.rows, self.dtype.clone(), refine.stream(None)),
            flags,
        ))
    }

    fn paged(self: &Arc<Self>, indexes: Arc<[Arc<[PageLocation]>]>) -> VortexResult<PhysicalPath> {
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
            if matches!(self.reader, Reader::Split(_)) {
                entries.push(
                    (!prefix.is_empty())
                        .then(|| self.dictionary(i, prefix))
                        .transpose()?,
                );
            } else if !prefix.is_empty() {
                let span = self.footer.need(&prefix)?;
                let dictionary = Cell::read(span, |bytes| {
                    Ok(Step::Ready(
                        bytes::Bytes::copy_from_slice(bytes),
                        bytes.len(),
                    ))
                })
                .keyed_range::<bytes::Bytes>(span, self.footer.ordinal(self.group, self.leaves[i]));
                dictionaries.push((prefix, dictionary));
            }
        }
        let pack = Arc::clone(self);
        let row_ends = Arc::clone(&ends);
        let shared = dictionaries.clone();
        let tables = entries.clone();
        let window = move |i: usize| -> VortexResult<Columns> {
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
            Ok(window.plan(inputs, ranges, &tables))
        };
        let path = PhysicalPath::lazy(self.dtype.clone(), self.flags, row_ends, move |i| {
            let (values, flags) = window(i)?;
            Ok(PhysicalPath {
                values: Arc::new(values),
                flags: flags.into_iter().map(Arc::new).collect(),
            })
        })?;
        let mut plan =
            Arc::into_inner(path.values).ok_or_else(|| vortex_err!("shared page plan"))?;
        for (_, cell) in dictionaries {
            plan = plan.holding(&cell);
        }
        for dict in entries.iter().flatten() {
            plan = plan.holding_column(&dict.values)?;
        }
        Ok(PhysicalPath {
            values: Arc::new(plan),
            flags: path.flags,
        })
    }
}
