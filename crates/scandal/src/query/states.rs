//! Bind physical accumulator slots once. The host still receives the original
//! partial schema, with shared columns borrowed by ordinal at delivery.
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::arrays::{Struct, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use crate::kernel::group_by::group_by_field_names;
use crate::plan::AggRequest;

enum State {
    Column(usize),
    Pair(FieldNames, [usize; 2]),
}

pub(crate) struct StateLayout {
    pub(super) dtype: DType,
    columns: Vec<State>,
}

impl StateLayout {
    pub(super) fn bind(
        keys: &[BoundExpression],
        requests: &mut Vec<AggRequest>,
    ) -> VortexResult<Option<Self>> {
        let n = keys.len();
        let mut slots = FxHashMap::default();
        let mut columns: Vec<_> = (0..n).map(State::Column).collect();
        let mut types: Vec<_> = keys.iter().map(|key| key.dtype().clone()).collect();
        let logical = std::mem::take(requests);
        let mut intern = |mut req: AggRequest| {
            if req.func().is::<Count>()
                && (req.top_field_ordinal().is_some()
                    || req.input().is_some_and(|e| e.is::<Literal>()))
                && !req.input_dtype().is_nullable()
                && !req.input_dtype().is_float()
            {
                req = AggRequest::row_count();
            }
            *slots.entry(req.clone()).or_insert_with(|| {
                let index = n + requests.len();
                requests.push(req);
                index
            })
        };
        for req in logical {
            let dtype = req
                .partial_dtype()
                .ok_or_else(|| vortex_err!("aggregate has no partial state"))?;
            let state = match req.components() {
                Some(children) => State::Pair(
                    dtype.as_struct_fields().names().clone(),
                    children.map(&mut intern),
                ),
                None => State::Column(intern(req)),
            };
            types.push(dtype);
            columns.push(state);
        }
        if columns
            .iter()
            .enumerate()
            .all(|(i, state)| matches!(state, State::Column(j) if i == *j))
        {
            return Ok(None);
        }
        let names = group_by_field_names(n, columns.len() - n);
        Ok(Some(Self {
            dtype: DType::Struct(StructFields::new(names, types), Nullability::NonNullable),
            columns,
        }))
    }

    pub(crate) fn assemble(&self, batch: &ArrayRef) -> VortexResult<ArrayRef> {
        let field = |i: usize| {
            if let Some(fields) = batch.as_opt::<Struct>() {
                Ok(fields.unmasked_field(i).clone())
            } else {
                batch.get_item(batch.dtype().as_struct_fields().names()[i].clone())
            }
        };
        let len = batch.len();
        let mut fields = Vec::with_capacity(self.columns.len());
        for state in &self.columns {
            fields.push(match state {
                State::Column(i) => field(*i)?,
                State::Pair(names, [l, r]) => StructArray::try_new(
                    names.clone(),
                    vec![field(*l)?, field(*r)?],
                    len,
                    Validity::NonNullable,
                )?
                .into_array(),
            });
        }
        Ok(StructArray::try_new(
            self.dtype.as_struct_fields().names().clone(),
            fields,
            len,
            Validity::NonNullable,
        )?
        .into_array())
    }
}
