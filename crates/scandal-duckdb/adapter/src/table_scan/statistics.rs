// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::convert::ToDuckDBScalar;
use scandal::operator::scan::ColumnFacts;
use scandal::plan::FieldOrdinal;
use vortex::array::VortexSessionExecute;
use vortex::dtype::DType;
use vortex::extension::datetime::{Date, Timestamp};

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

    pub(crate) fn statistics(&self, path: &[u64], bounds: bool) -> Option<DuckDbScanStats> {
        if self.bind.has_reduction() || self.bind.unnest.is_some() || self.bind.dtype.is_nullable()
        {
            return None;
        }
        // File replacement invalidates even proofs that can remove the GET.
        self.source.query?;
        // A pushed projection can replace a physical field with a different type.
        let root = usize::try_from(*path.first()?).ok()?;
        if self.bind.columns.get(root)?.projection_expr.is_some() {
            return None;
        }
        let mut dtype = self.bind.dtype.clone();
        let mut nullable_parent = false;
        let path = path
            .iter()
            .map(|&i| {
                nullable_parent |= dtype.is_nullable();
                let field = FieldOrdinal(usize::try_from(i).ok()?);
                dtype = dtype.as_struct_fields_opt()?.field_by_index(field.0)?;
                Some(field)
            })
            .collect::<Option<Vec<_>>>()?;
        let (facts, distinct, rejects_null) = if let [field] = path.as_slice() {
            let facts = self.column_facts(*field);
            let scan = self
                .bind
                .estimate(self.bind.first_cardinality, |key| self.column_facts(key));
            let distinct = scan.distinct(*field, &facts, None).map_or(0, |n| n.rows());
            (facts, distinct, scan.rejects_null(*field))
        } else {
            let zones = self
                .source
                .plan
                .resident_zones_at(&path, &self.bind.session)?;
            (
                zones.column_facts(&dtype, &mut self.bind.session.create_execution_ctx()),
                0,
                false,
            )
        };
        let mut stats = DuckDbScanStats {
            distinct,
            no_nulls: !nullable_parent
                && (!dtype.is_nullable() || facts.null_count() == Some(0) || rejects_null),
            ..Default::default()
        };
        if bounds
            && (matches!(
                dtype,
                DType::Primitive(..) | DType::Decimal(..) | DType::Utf8(_)
            ) || dtype
                .as_extension_opt()
                .is_some_and(|e| e.is::<Date>() || e.is::<Timestamp>()))
            && let Some((lo, hi)) = facts.scalar_bounds()
            && lo.dtype().eq_ignore_nullability(&dtype)
            && hi.dtype().eq_ignore_nullability(&dtype)
            && let (Ok(low), Ok(high)) = (lo.try_to_duckdb_scalar(), hi.try_to_duckdb_scalar())
        {
            stats.low = low.into_ptr();
            stats.high = high.into_ptr();
        }
        Some(stats)
    }
}
