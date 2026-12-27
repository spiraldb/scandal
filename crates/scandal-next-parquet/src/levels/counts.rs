//! Physical counts, independent of page bodies and row selection.

use std::ops::Range;

use parquet::column::page::Page;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use scandal_parquet::pages::PageRangePlanner;

use super::Result;

/// An entry is a level pair, including markers for absent ancestors and
/// empty collections. Neither entries nor nulls count logical list elements.
#[derive(Debug, PartialEq, Eq)]
pub struct Counts {
    pub rows: Option<u64>,
    pub entries: u64,
    pub nulls: Option<u64>,
}

impl Counts {
    /// A length alone cannot establish an absolute parent range.
    pub fn row_span(&self, start: Option<u64>) -> Result<Option<Range<u64>>> {
        let Some((start, len)) = start.zip(self.rows) else {
            return Ok(None);
        };
        Ok(Some(
            start..start.checked_add(len).ok_or("page row overflow")?,
        ))
    }

    pub fn present(&self) -> Option<u64> {
        self.entries.checked_sub(self.nulls?)
    }

    fn checked(self, repeated: bool) -> Result<Self> {
        if self
            .rows
            .is_some_and(|n| n > self.entries || (!repeated && n != self.entries))
            || self.nulls.is_some_and(|n| n > self.entries)
        {
            return Err("inconsistent column counts");
        }
        Ok(self)
    }

    pub fn chunk(group: &RowGroupMetaData, leaf: usize) -> Result<Self> {
        let col = group.columns().get(leaf).ok_or("missing column")?;
        let desc = col.column_descr();
        let entries = u64::try_from(col.num_values()).map_err(|_| "negative entry count")?;
        let rows = u64::try_from(group.num_rows()).map_err(|_| "negative row count")?;
        let mut nulls = col.statistics().and_then(|s| s.null_count_opt());
        let max = desc.max_def_level() as usize;
        let known = if max == 0 {
            Some(0)
        } else if let Some(hist) = col.definition_level_histogram() {
            let levels = hist.values();
            let sum = levels
                .iter()
                .try_fold(0u64, |n, &v| n.checked_add(v.try_into().ok()?));
            if levels.len() != max + 1 || sum != Some(entries) {
                return Err("invalid definition histogram");
            }
            Some(entries - levels[max] as u64)
        } else {
            None
        };
        if let Some(n) = known {
            if nulls.is_some_and(|v| v != n) {
                return Err("conflicting null counts");
            }
            nulls = Some(n);
        }
        Self {
            rows: Some(rows),
            entries,
            nulls,
        }
        .checked(desc.max_rep_level() > 0)
    }

    /// V1 repeated pages have no independent row count. V2 headers give
    /// lengths, still requiring a known preceding boundary for absolute rows.
    pub fn page(page: &Page, repeated: bool) -> Result<Self> {
        let entries = u64::from(page.num_values());
        let stats = page.statistics().and_then(|s| s.null_count_opt());
        let (rows, nulls) = match page {
            Page::DataPage { .. } => ((!repeated).then_some(entries), stats),
            Page::DataPageV2 {
                num_rows,
                num_nulls,
                ..
            } => {
                let n = u64::from(*num_nulls);
                if stats.is_some_and(|v| v != n) {
                    return Err("conflicting page null counts");
                }
                (Some(u64::from(*num_rows)), Some(n))
            }
            Page::DictionaryPage { .. } => return Err("expected data page"),
        };
        Self {
            rows,
            entries,
            nulls,
        }
        .checked(repeated)
    }
}

pub fn indexed_rows(
    pages: &[PageLocation],
    chunk: Range<u64>,
    rows: u64,
) -> Result<Vec<Range<u64>>> {
    if !PageRangePlanner::offset_index_is_sound(pages, &chunk, rows) {
        return Err("offset index contradicts chunk");
    }
    let starts = pages.iter().map(|p| p.first_row_index as u64);
    Ok(starts
        .clone()
        .zip(starts.skip(1).chain([rows]))
        .map(|(a, b)| a..b)
        .collect())
}
