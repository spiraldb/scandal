//! Histograms give the count in each list's coordinates before reading a
//! page. Each leaf can therefore keep its own page boundaries at every depth.
use std::sync::Arc;

use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use scandal::plan::{Cell, Children, ColumnPlan as Plan, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure};

use super::{Pack, Window, list::Branch, streams::Column};

struct Page {
    counts: Vec<u64>,
    column: Cell<Column>,
}

impl Pack {
    pub(super) fn indexed(
        self: &Arc<Self>,
        indexes: &Arc<[Arc<[PageLocation]>]>,
        columns: &[Arc<ColumnIndexMetaData>],
    ) -> VortexResult<Option<Plan>> {
        if !self.dtype.is_list() || columns.len() != indexes.len() {
            return Ok(None);
        }
        let mut paths = vec![];
        let mut dictionaries = vec![];
        for (i, (pages, column)) in indexes.iter().zip(columns).enumerate() {
            if column.num_pages() != pages.len() as u64 {
                return Ok(None);
            }
            let thresholds = self.path(i).path.thresholds();
            let prefix = self.chunks[i].start..pages[0].offset as u64;
            let dictionary = (!prefix.is_empty())
                .then(|| self.dictionary(i, prefix))
                .transpose()?;
            let mut parts = vec![];
            for (j, page) in pages.iter().enumerate() {
                let Some(defs) = column.definition_level_histogram(j) else {
                    return Ok(None);
                };
                let end = pages
                    .get(j + 1)
                    .map_or(self.rows, |p| p.first_row_index as u64);
                let rows = page.first_row_index as u64..end;
                let mut counts = vec![rows.end - rows.start];
                for (level, &threshold) in thresholds.iter().enumerate() {
                    // Count entries with this element, less the ones that
                    // continue it at a deeper repetition level.
                    let Some(entries) = defs.get(usize::from(threshold) + 1..) else {
                        return Ok(None);
                    };
                    let continued = if level + 1 == thresholds.len() {
                        0
                    } else {
                        let Some(reps) = column
                            .repetition_level_histogram(j)
                            .and_then(|h| h.get(level + 2..))
                        else {
                            return Ok(None);
                        };
                        reps.iter().sum::<i64>()
                    };
                    counts.push(u64::try_from(entries.iter().sum::<i64>() - continued)?);
                }
                let start = page.offset as u64;
                let range = start..start + page.compressed_page_size as u64;
                let span = self.footer.need(&range)?;
                let window = Window {
                    pack: Arc::clone(self),
                    rows,
                    indexes: Arc::clone(indexes),
                };
                let dict = dictionary.clone();
                let column = Cell::read(span, move |bytes| {
                    let slices = [(range.clone(), bytes.clone().into_bytes())];
                    let (column, weight) = window.column(i, &slices, dict.clone())?;
                    Ok(Step::Ready(column, weight))
                });
                parts.push(Page { counts, column });
            }
            paths.push(parts);
            dictionaries.extend(dictionary);
        }
        let mut plan =
            self.split()
                .root
                .indexed(&paths, 0, self.rows, &self.footer.session.allocator())?;
        for (i, path) in paths.into_iter().enumerate() {
            let leaf = self.path(i);
            if leaf.first == leaf.path.depth() {
                continue;
            }
            for page in path {
                plan = plan.holding(&page.column);
            }
        }
        for dict in dictionaries {
            plan = plan.holding_column(&dict.values)?;
        }
        Ok(Some(plan))
    }
}

impl Branch {
    fn indexed(
        &self,
        paths: &[Vec<Page>],
        level: usize,
        rows: u64,
        allocator: &BufferAllocatorRef,
    ) -> VortexResult<Plan> {
        let index = DType::Primitive(PType::U64, NonNullable);
        let mut flags = vec![];
        let mut starts = vec![];
        let mut sizes = vec![];
        let mut values = vec![];
        let mut base = 0;
        let depth = self.depth;
        let mut total = 0;
        for page in &paths[self.anchor] {
            let count = page.counts[level];
            if count == 0 {
                continue;
            }
            total += count;
            let path = &page.column;
            if self.children.is_empty() {
                let contents =
                    Cell::read(path.clone(), |c| Ok(Step::Ready(Arc::clone(&c.values), 0)));
                values.push(Arc::new(Plan::packed(count, self.dtype.clone(), contents)));
                continue;
            }
            if self.dtype.is_nullable() {
                flags.push(Arc::new(Column::flags(path.clone(), depth, count)));
            }
            if self.dtype.is_list() {
                // Sizes avoid asking for the next page at a page boundary.
                let alloc = allocator.clone();
                starts.push(Arc::new(Plan::array(
                    count,
                    index.clone(),
                    path.clone(),
                    move |c| {
                        let n = usize::try_from(count)?;
                        let mut offsets = alloc.with_capacity(n);
                        offsets.extend(c.offsets(depth).iter().take(n).map(|&o| base + o));
                        Ok(PrimitiveArray::new(offsets.freeze(), Validity::NonNullable)
                            .into_array())
                    },
                )));
                let alloc = allocator.clone();
                sizes.push(Arc::new(Plan::array(
                    count,
                    index.clone(),
                    path.clone(),
                    move |c| {
                        let mut sizes = alloc.with_capacity(usize::try_from(count)?);
                        sizes.extend(c.offsets(depth).windows(2).map(|w| w[1] - w[0]));
                        Ok(PrimitiveArray::new(sizes.freeze(), Validity::NonNullable).into_array())
                    },
                )));
                base += page.counts[level + 1];
            }
        }
        vortex_ensure!(rows == total, "inconsistent Parquet element counts");
        if self.children.is_empty() {
            return Plan::concat(self.dtype.clone(), values);
        }
        let valid = self
            .dtype
            .is_nullable()
            .then(|| Plan::concat(DType::Bool(NonNullable), flags).map(Arc::new))
            .transpose()?;
        if self.dtype.is_list() {
            let elements = self.children[0].indexed(paths, level + 1, base, allocator)?;
            let starts = Arc::new(Plan::concat(index.clone(), starts)?);
            let sizes = Arc::new(Plan::concat(index, sizes)?);
            self.list(starts, Arc::new(elements), Some(sizes), valid)
        } else {
            let fields = self
                .children
                .iter()
                .map(|child| child.indexed(paths, level, rows, allocator).map(Arc::new))
                .collect::<VortexResult<_>>()?;
            Plan::structure(rows, self.dtype.clone(), Children::resident(fields), valid)
        }
    }
}
