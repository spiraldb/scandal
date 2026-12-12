//! Whole-file aggregates answered from the footer: row count, and a top-level column's `Min`,
//! `Max`, `NullCount` and conservative `ValueBound` requests.

#[cfg(test)]
mod tests;

use scandal::format::FileZone;
use scandal::plan::{AggRequest, Field, FieldId, ValueBound};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;

use super::VortexFileNode;

impl VortexFileNode {
    /// A bound is a legitimate answer only when the request explicitly asks for one.
    pub(super) fn summarize_from_footer(&self, request: &AggRequest) -> Option<Scalar> {
        let rows = self.footer.layout().row_count();
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, rows, None);
        }
        let func = &request.func;
        if !(func.is::<Min>()
            || func.is::<Max>()
            || func.is::<NullCount>()
            || func.is::<ValueBound>())
        {
            return None;
        }
        let col = self.physical_field(request)?;
        let dtype = self.column_dtype(col)?;
        FileZone {
            rows,
            stats: self.file_zone_stats(col)?,
            sorted_descending: None,
        }
        .answer(request, &dtype)
    }

    pub(super) fn physical_field(&self, request: &AggRequest) -> Option<FieldId> {
        let root = self.footer.layout().dtype();
        let col = match request.pure_field_path()?.parts() {
            [] if !root.is_struct() => FieldId(0),
            [Field::Name(name)] if !root.is_nullable() => {
                FieldId(root.as_struct_fields_opt()?.find(name)?)
            }
            _ => return None,
        };
        let dtype = self.column_dtype(col)?;
        if request.input_dtype() != dtype {
            return None;
        }
        Some(col)
    }
}
