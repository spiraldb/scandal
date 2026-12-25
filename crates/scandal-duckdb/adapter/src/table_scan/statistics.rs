// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal::operator::scan::ColumnFacts;
use scandal::plan::{FieldOrdinal, LazyNode};
use vortex::dtype::DType;

use super::{BoundSource, TableBindState};
use crate::ffi::DuckDbScanStats;

// Selectivity estimates are revisited as predicates arrive during optimization.
const ESTIMATE_SUMMARIES: usize = 256;

impl TableBindState {
    pub(crate) fn snapshot(&self) -> Option<&dyn LazyNode> {
        match self.source.as_ref() {
            BoundSource::Files(files) => files.snapshot(),
            BoundSource::Plan(_) | BoundSource::Next(_) => None,
        }
    }

    pub(crate) fn column_facts(&self, field: FieldOrdinal) -> ColumnFacts {
        self.snapshot()
            .map(|node| ColumnFacts::with_budget(node, field, ESTIMATE_SUMMARIES))
            .unwrap_or_default()
    }

    pub(crate) fn statistics(&self, column: usize) -> Option<DuckDbScanStats> {
        if !self.bind.aggregates.is_empty() || self.bind.unnest.is_some() {
            return None;
        }
        let Some(file) = self.snapshot() else {
            // Multi-file tables have no single snapshot, but non-nullable schema
            // columns are still guaranteed null-free across every file.
            let col = self.bind.columns.get(column)?;
            return (!col.dtype.is_nullable()).then_some(DuckDbScanStats {
                no_nulls: true,
                ..Default::default()
            });
        };
        let root = file.dtype();
        let field = FieldOrdinal(column);
        let dtype = root.as_struct_fields_opt()?.field_by_index(column)?;
        if root.is_nullable() {
            return None;
        }
        // DuckDB infers join domains from complete integer bounds. Read
        // the requested field across the bound snapshot, even when a cheap
        // selectivity estimate would decline the file. Never sample groups.
        let integer = matches!(dtype, DType::Primitive(p, _) if p.is_int());
        let facts = if integer {
            ColumnFacts::with_budget(file, field, usize::MAX)
        } else {
            self.column_facts(field)
        };
        let mut stats = DuckDbScanStats {
            no_nulls: facts.null_count() == Some(0),
            ..Default::default()
        };
        if integer && let Some((lo, hi)) = facts.integer_bounds() {
            stats.has_bounds = true;
            stats.minimum = lo;
            stats.maximum = hi;
            let rows = self
                .bind
                .first_cardinality
                .extrapolate(self.file_count())
                .rows();
            if rows > 0 && hi >= lo {
                // `hi - lo + 1` is a pigeonhole upper bound on NDV. Only report
                // it when the value domain genuinely constrains cardinality below
                // the row count; otherwise reporting `~rows` tricks the optimizer
                // into assuming sparse-key columns (e.g. `l_orderkey`) are unique.
                let span = i128::from(hi) - i128::from(lo) + 1;
                if span <= i128::from(rows / 2) {
                    stats.distinct_count = u64::try_from(span).unwrap_or(0);
                }
            }
        }
        Some(stats)
    }
}
