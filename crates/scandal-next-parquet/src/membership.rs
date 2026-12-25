//! What the dictionary of a column chunk proves about a condition.

use std::sync::Arc;

use scandal::compile::{DictPushdownCompiler, apply_bound_rebound};
use scandal::plan::{FieldOrdinal, RowSet};
use scandal_next::condition::{Condition, Proof};
use scandal_next::plan::{Cell, Index, Need, Step};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, StructArray};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::chunk::Chunk;
use crate::dictionary::Dictionary;

/// Every value of a chunk whose pages are all dictionary-coded is in its dictionary, so a condition
/// that no entry passes excludes the chunk.
pub(crate) struct Membership<F>(pub F);

impl<F: Fn(FieldOrdinal) -> Option<Arc<Chunk>> + Send + Sync> Index for Membership<F> {
    fn probe(&self, condition: &Condition) -> Option<Cell<Proof>> {
        let [field] = condition.fields() else { return None };
        // Entries need not occur in rows, so evaluating them must not fail.
        if condition.is_dynamic() || !DictPushdownCompiler::is_infallible_expr(condition.expr()) {
            return None;
        }
        let chunk = (self.0)(*field)?;
        let dictionary = chunk.complete_dictionary()?;
        let DType::Struct(root, _) = chunk.footer.schema.vortex_dtype() else { return None };
        let (name, expr) = (root.names().get(field.0)?.clone(), condition.expr().clone());
        Some(Cell::new(vec![Need::Value(dictionary.erase())], move |inputs| {
            let dictionary = inputs.value::<Dictionary>(0);
            let passing = |values: ArrayRef| evaluate(&expr, name.as_ref(), values, &chunk);
            let mut masks = vec![passing(dictionary.array(chunk.meta(), &chunk.dtype)?)?];
            if chunk.dtype.is_nullable() {
                masks.push(passing(ConstantArray::new(Scalar::null(chunk.dtype.clone()), 1).into_array())?);
            }
            let rows = |all: bool| if all { RowSet::from_range(0..chunk.rows) } else { RowSet::default() };
            let proof = Proof {
                proven_false: rows(masks.iter().all(Mask::all_false)),
                proven_true: rows(masks.iter().all(Mask::all_true)),
                generation: 0,
            };
            Ok(Step::Ready(proof, size_of::<Proof>()))
        }))
    }
}

fn evaluate(expr: &BoundExpression, name: &str, values: ArrayRef, chunk: &Chunk) -> VortexResult<Mask> {
    let mut ctx = chunk.footer.session.create_execution_ctx();
    let rows = StructArray::from_fields(&[(name, values)])?.into_array();
    apply_bound_rebound(rows, expr)?.execute::<BoolArray>(&mut ctx)?.to_mask_fill_null_false(&mut ctx)
}
