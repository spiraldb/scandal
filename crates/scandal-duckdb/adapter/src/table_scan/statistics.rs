// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal::operator::scan::ColumnFacts;
use scandal::plan::{FieldId, LazyNode};
use vortex::dtype::DType;

use super::{BoundSource, TableBindState};
use crate::ffi::DuckDbScanStats;

// Limit work per fact to resident metadata. DuckDB may use it to eliminate
// rows, so advisory ranking hints must never be substituted here.
const MAX_SUMMARIES: usize = 256;

impl TableBindState {
    pub(crate) fn snapshot(&self) -> Option<&dyn LazyNode> {
        match self.source.as_ref() {
            BoundSource::Files(files) => files.snapshot(),
            BoundSource::Plan(_) => None,
        }
    }

    pub(crate) fn column_facts(&self, field: FieldId) -> ColumnFacts {
        self.snapshot()
            .map(|node| ColumnFacts::with_budget(node, field, MAX_SUMMARIES))
            .unwrap_or_default()
    }

    pub(crate) fn statistics(&self, column: usize) -> Option<DuckDbScanStats> {
        if !self.bind.aggregates.is_empty() || self.bind.unnest.is_some() {
            return None;
        }
        let file = self.snapshot()?;
        let root = file.dtype();
        let field = FieldId(column);
        let dtype = root.as_struct_fields_opt()?.field_by_index(column)?;
        if !matches!(
            dtype,
            DType::Primitive(..) | DType::Utf8(_) | DType::Bool(_)
        ) || root.is_nullable()
        {
            return None;
        }
        let facts = self.column_facts(field);
        let mut stats = DuckDbScanStats {
            no_nulls: facts.null_count() == Some(0),
            ..Default::default()
        };
        if matches!(dtype,DType::Primitive(p,_) if p.is_int())
            && let Some((lo, hi)) = facts.integer_bounds()
        {
            stats.has_bounds = true;
            stats.minimum = lo;
            stats.maximum = hi;
        }
        Some(stats)
    }
}
