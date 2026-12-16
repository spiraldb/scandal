//! DISTINCT over a dictionary whose complete coverage was verified at binding.
use super::super::{ComputeOutcome, DecodedOutput, decode_column_plan};
use super::MorselComputeContext;
use crate::plan::Plan;
use crate::scan::group_by::group_by_field_names;
use std::sync::Arc;
use vortex_array::arrays::StructArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

impl MorselComputeContext {
    pub(super) fn decode_distinct_dict_values(
        self,
        values_plan: Arc<Plan>,
        key_dtype: DType,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeOutcome> {
        let Self {
            snapshot,
            mut execution,
            buffers,
        } = self;
        let val_rows = values_plan.dictionary_value_rows()?;
        let mut values_arr = decode_column_plan(
            &mut execution,
            &snapshot,
            &values_plan,
            &val_rows,
            &buffers,
            exec_ctx,
        )?;
        if values_arr.dtype() != &key_dtype {
            values_arr = values_arr.cast(key_dtype)?;
        }
        let n = values_arr.len();
        let decoded = if n == 0 {
            DecodedOutput::Empty
        } else {
            let st = StructArray::try_new(
                group_by_field_names(1, 0),
                vec![values_arr],
                n,
                Validity::NonNullable,
            )?
            .into_array();
            snapshot.bindings.project_output(st, &execution)?
        };
        let delivery_row_range = execution.morsel.delivery_row_range();
        let result_cache = execution.pending_result_cache.take();
        drop(buffers);
        drop(execution);
        Ok(ComputeOutcome::Decoded {
            delivery_row_range,
            output: decoded,
            result_cache,
        })
    }
}
