// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Query requirements compiled for a DuckDB scan.
//!
//! DuckDB pushes a projection (or aggregates, or an unnest) and a filter into the scan; `init_global`
//! compiles them into one base request. The request derives pruning predicates from it. DuckDB
//! also identifies columns whose statistics it needs for dynamic filters (top-N thresholds,
//! join keys). A `file_row_number` filter restricts physical rows in the file.

use std::ops::Range;

use scandal::format::{ScanHints, ScanRequirements};
use scandal::kernel::RowSet;
use scandal::operator::scan::ScanRequest;
use vortex::error::VortexExpect;
use vortex::scan::selection::Selection;

use crate::projection::Filter;
use crate::table_function::GlobalState;

impl GlobalState {
    /// The request each file of this V3 scan is planned from, for a scan that `expected_workers`
    /// DuckDB threads run.
    pub fn scan_request(&self, expected_workers: usize) -> ScanRequest {
        let base = self
            .base_request
            .as_ref()
            .vortex_expect("a V3 scan compiles its request at init");
        let requirements = ScanRequirements {
            dynamic_zone_cols: base.dynamic_filter_columns(),
            // `file_row_number` counts rows by their place in the plan, so the plan must cover the
            // whole file: no zone may be pruned before the scan.
            row_address: self.file_row_number_column_pos.is_some(),
            ..ScanRequirements::default()
        };
        let hints = ScanHints {
            expected_workers: expected_workers.max(1),
            ..base.hints.clone()
        };
        base.clone()
            .with_requirements(requirements)
            .with_hints(hints)
    }
}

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
