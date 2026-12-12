// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! What a DuckDB query asks of each file it scans, as the declarative [`ScanRequest`] every
//! format plans from.
//!
//! DuckDB pushes a projection (or aggregates, or an unnest) and a filter into the scan; `init_global`
//! compiles them into one [`Blueprint`]. This splits the blueprint's conjuncts into the static ones
//! and the dynamic ones DuckDB tightens while the query runs (top-N thresholds, join keys), and
//! states in [`ScanNeeds`] and [`ScanTuning`] how the scan will consume each plan. A `file_row_number` filter becomes
//! the request's deletes, in file rows.

use std::ops::Range;
use std::sync::Arc;

use scandal::compile::CompiledConjunct;
use scandal::format::{ScanNeeds, ScanRequest, ScanTuning};
use scandal::kernel::RowSet;
use scandal::plan::DynamicExprUpdates;
use scandal::plan::FieldId;
use scandal::split::ResolvedDeleteSource;
use vortex::error::VortexExpect;
use vortex::scan::selection::Selection;

use crate::projection::Filter;
use crate::table_function::GlobalState;

impl GlobalState {
    /// The request each file of this V3 scan is planned from, for a scan that `expected_workers`
    /// DuckDB threads run, over files in object storage when `remote`.
    pub(crate) fn file_scan_request(
        &self,
        expected_workers: usize,
        remote: bool,
    ) -> ScanRequest {
        let blueprint = Arc::clone(
            self.v3_blueprint
                .as_ref()
                .vortex_expect("a V3 scan compiles its blueprint at init"),
        );
        let is_dynamic =
            |conjunct: &&CompiledConjunct| DynamicExprUpdates::new(&conjunct.eval).is_some();
        let static_conjuncts: Arc<[CompiledConjunct]> = blueprint
            .conjuncts
            .iter()
            .filter(|conjunct| !is_dynamic(conjunct))
            .cloned()
            .collect();
        let mut dynamic_zone_cols: Vec<FieldId> = blueprint
            .conjuncts
            .iter()
            .filter(is_dynamic)
            .filter_map(|conjunct| conjunct.filter_cols.indices())
            .flatten()
            .copied()
            .collect();
        dynamic_zone_cols.sort_unstable();
        dynamic_zone_cols.dedup();
        // Formats prune at open time with every conjunct, the dynamic ones at their values when the
        // file opens.
        let open_conjuncts: Arc<[CompiledConjunct]> = Arc::from(blueprint.conjuncts.as_slice());
        let has_dynamic = static_conjuncts.len() < open_conjuncts.len();
        let needs = ScanNeeds {
            dynamic_zone_cols,
            // `file_row_number` counts rows by their place in the plan, so the plan must cover the
            // whole file: no zone may be pruned before the scan.
            row_address: self.file_row_number_column_pos.is_some(),
            ..ScanNeeds::default()
        };
        let tuning = ScanTuning {
            expected_workers: expected_workers.max(1),
            coarse_morsels: remote,
            zone_aggregation: blueprint.is_aggregate(),
            ..ScanTuning::default()
        };
        ScanRequest::new(blueprint)
            .with_pruning(static_conjuncts, open_conjuncts, has_dynamic)
            .with_needs(needs)
            .with_tuning(tuning)
    }
}

/// The rows of one file a scan keeps.
pub(crate) enum FileRows {
    /// Every row.
    All,
    /// No row.
    None,
    /// The rows a `file_row_number` filter keeps; the request deletes the others.
    Some(Arc<ResolvedDeleteSource>),
}

impl Filter {
    /// The rows of a file of `file_rows` rows that this filter's `file_row_number` range and
    /// selection keep.
    pub(crate) fn file_rows(&self, file_rows: u64) -> FileRows {
        let active: Range<u64> = self.row_range.as_ref().map_or(0..file_rows, |range| {
            range.start.min(file_rows)..range.end.min(file_rows)
        });
        if active.is_empty() {
            return FileRows::None;
        }
        let keep = match &self.row_selection {
            Selection::All => RowSet::from_range(active),
            selection => {
                RowSet::from_mask(active.start, selection.row_mask(&active).mask().clone())
            }
        };
        if keep.is_empty() {
            return FileRows::None;
        }
        let deleted = RowSet::from_range(0..file_rows).difference(&keep);
        if deleted.is_empty() {
            FileRows::All
        } else {
            FileRows::Some(Arc::new(ResolvedDeleteSource::new(deleted)))
        }
    }
}
