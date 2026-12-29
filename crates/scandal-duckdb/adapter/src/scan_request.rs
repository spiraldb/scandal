// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Physical rows requested by DuckDB during a deferred fetch.

use std::ops::Range;

use scandal_next::kernel::RowSet;
use vortex::error::VortexExpect;
use vortex::scan::selection::Selection;

use crate::projection::Filter;

/// The rows of one file a scan keeps.
pub enum FileRows {
    /// Every row.
    All,
    /// No row.
    None,
    /// The rows a `file_row_number` filter keeps.
    Some(RowSet),
}

impl Filter {
    /// The rows of a file of `file_rows` rows that this filter's `file_row_number` range and
    /// selection keep.
    pub fn file_rows(&self, file_rows: u64) -> FileRows {
        let active: Range<u64> = self.row_range.as_ref().map_or(0..file_rows, |range| {
            range.start.min(file_rows)..range.end.min(file_rows)
        });
        if active.is_empty() {
            return FileRows::None;
        }
        let keep = match &self.row_selection {
            Selection::All => RowSet::from_range(active),
            // A deferred fetch already gives us sparse physical IDs. A mask
            // here would allocate in proportion to the full file extent.
            Selection::IncludeByIndex(ids) => RowSet::from_indices(
                ids.as_slice()
                    .iter()
                    .copied()
                    .filter(|id| active.contains(id))
                    .collect(),
            )
            .vortex_expect("rows are bounded by the input extent"),
            selection => {
                RowSet::from_mask(active.start, selection.row_mask(&active).mask().clone())
                    .unwrap_or_else(|_| unreachable!("rows are bounded by the input extent"))
            }
        };
        if keep.is_empty() {
            return FileRows::None;
        }
        if keep.len() == file_rows {
            FileRows::All
        } else {
            FileRows::Some(keep)
        }
    }
}
