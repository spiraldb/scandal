// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal_next::operator::scan::ColumnFacts;
use scandal_next::plan::FieldOrdinal;
use vortex::array::VortexSessionExecute;
use vortex::dtype::DType;
use vortex::extension::datetime::Date;

use super::TableBindState;
use crate::ffi::DuckDbScanStats;

impl TableBindState {
    pub(crate) fn column_facts(&self, field: FieldOrdinal) -> ColumnFacts {
        if self.bind.dtype.is_nullable() {
            return ColumnFacts::default();
        }
        let file = &self.source;
        if let Some(slot) = file.facts.get(field.0) {
            return slot
                .get_or_init(|| {
                    file.plan
                        .column_facts(field, &mut self.bind.session.create_execution_ctx())
                })
                .clone();
        }
        ColumnFacts::default()
    }

    pub(crate) fn statistics(&self, column: usize) -> Option<DuckDbScanStats> {
        if self.bind.has_reduction() || self.bind.unnest.is_some() {
            return None;
        }
        let root = &self.bind.dtype;
        let field = FieldOrdinal(column);
        let dtype = root.as_struct_fields_opt()?.field_by_index(column)?;
        if root.is_nullable() {
            return None;
        }
        // A snapshot covers its whole input. A directory root also covers every path:
        // its schema widens stored fields and its resident zones must span the root.
        let file = &self.source;
        file.query?;
        let facts = self.column_facts(field);
        let numeric = matches!(dtype, DType::Primitive(p, _) if p.is_int())
            || matches!(dtype, DType::Decimal(..))
            || dtype.as_extension_opt().is_some_and(|e| e.is::<Date>());
        let scan = self
            .bind
            .estimate(self.bind.first_cardinality, |key| self.column_facts(key));
        let mut stats = DuckDbScanStats {
            distinct: scan
                .distinct(field, &facts, None)
                .map_or(0, |count| count.rows()),
            no_nulls: !dtype.is_nullable()
                || facts.null_count() == Some(0)
                || scan.rejects_null(field),
            ..Default::default()
        };
        if numeric && let Some((lo, hi)) = facts.integer_bounds() {
            stats.has_bounds = true;
            stats.minimum = lo;
            stats.maximum = hi;
        }
        if let Some(summary) = file.facts.get(column).and_then(|s| s.get())
            && let Some((low, high)) = summary.string_bounds()
        {
            stats.low = low.as_ptr();
            stats.high = high.as_ptr();
            stats.low_len = low.len();
            stats.high_len = high.len();
        }
        Some(stats)
    }
}
