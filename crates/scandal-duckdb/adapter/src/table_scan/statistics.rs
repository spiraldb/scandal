// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use scandal::plan::{AggRequest, FieldId, LazyNode, ValueBound};
use vortex::aggregate_fn::fns::null_count::NullCount;
use vortex::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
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

    pub(crate) fn integer_bounds(&self, field: FieldId) -> Option<(i64, i64)> {
        let file = self.snapshot()?;
        let root = file.dtype();
        let dtype = root.as_struct_fields_opt()?.field_by_index(field.0)?;
        if root.is_nullable() || !matches!(dtype, DType::Primitive(p, _) if p.is_int()) {
            return None;
        }
        let bound = |upper| {
            let request = ValueBound::top_field(root, field, upper).ok()?;
            let value = file.value_bound_with_budget(&request, MAX_SUMMARIES)?;
            if value.dtype().as_nullable() != dtype.as_nullable() {
                return None;
            }
            value.as_primitive_opt()?.as_opt::<i64>()?
        };
        let (lo, hi) = (bound(false)?, bound(true)?);
        (lo <= hi).then_some((lo, hi))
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
        let nulls = || {
            let request = AggRequest::top_field(root, field, NullCount.bind(EmptyOptions)).ok()?;
            file.exact_summary_with_budget(&request, MAX_SUMMARIES)?
                .as_primitive_opt()?
                .as_opt::<u64>()?
        };
        let mut stats = DuckDbScanStats {
            no_nulls: !dtype.is_nullable() || nulls() == Some(0),
            ..Default::default()
        };
        if let Some((lo, hi)) = self.integer_bounds(field) {
            stats.has_bounds = true;
            stats.minimum = lo;
            stats.maximum = hi;
        }
        Some(stats)
    }
}
