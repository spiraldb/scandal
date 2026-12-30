// SPDX-License-Identifier: Apache-2.0
//! Export each input once, including columns used by several expressions.

use std::sync::Arc;

use vortex::array::ExecutionCtx;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::error::{VortexResult, vortex_ensure, vortex_err};
use vortex::expr::{Expression, pack};

use super::ColumnExporter;
use crate::convert::opaque::{Bound, DuckScalar};
use crate::duckdb::{DataChunk, DataChunkRef, LogicalType};
use crate::table_function::BindState;

#[derive(Clone)]
pub(crate) enum OutputExpr {
    Column(usize),
    Call(Arc<Bound>, Vec<usize>),
}

impl OutputExpr {
    pub(crate) fn plan(
        bind: &BindState,
        output: &[u64],
    ) -> VortexResult<(Option<Expression>, Vec<Self>)> {
        if bind.has_reduction()
            || bind.unnest.is_some()
            || !output.iter().any(|&id| {
                usize::try_from(id)
                    .ok()
                    .and_then(|i| bind.columns.get(i))
                    .and_then(|f| f.projection_expr.as_ref())
                    .is_some_and(|e| e.is::<DuckScalar>())
            })
        {
            return Ok((None, Vec::new()));
        }
        let mut inputs = Vec::new();
        let mut index = |expr: &Expression| {
            inputs.iter().position(|e| e == expr).unwrap_or_else(|| {
                inputs.push(expr.clone());
                inputs.len() - 1
            })
        };
        let mut fields = Vec::with_capacity(output.len());
        for &id in output {
            let field = bind
                .columns
                .get(usize::try_from(id)?)
                .ok_or_else(|| vortex_err!("invalid scalar output"))?;
            let expr = field.expression();
            fields.push(if let Some(call) = expr.as_opt::<DuckScalar>() {
                Self::Call(
                    Arc::clone(call),
                    expr.children().iter().map(&mut index).collect(),
                )
            } else {
                Self::Column(index(&expr))
            });
        }
        let inputs = pack(
            inputs
                .into_iter()
                .enumerate()
                .map(|(i, e)| (i.to_string(), e)),
            false.into(),
        );
        Ok((Some(inputs), fields))
    }
}

pub(super) struct Expressions {
    input: DataChunk,
    fields: Vec<OutputExpr>,
    arguments: Vec<DataChunk>,
}

impl Expressions {
    pub(super) fn new(fields: &[OutputExpr], array: &StructArray) -> VortexResult<Option<Self>> {
        if fields.is_empty() {
            return Ok(None);
        }
        let types = array
            .iter_unmasked_fields()
            .map(|f| LogicalType::try_from(f.dtype()))
            .collect::<VortexResult<Vec<_>>>()?;
        let arguments = fields
            .iter()
            .filter_map(|field| match field {
                OutputExpr::Column(_) => None,
                OutputExpr::Call(call, _) => Some(call.input_chunk()),
            })
            .collect::<VortexResult<_>>()?;
        Ok(Some(Self {
            input: DataChunk::new(types),
            fields: fields.to_vec(),
            arguments,
        }))
    }

    pub(super) fn export(
        &mut self,
        columns: &[Box<dyn ColumnExporter>],
        offset: usize,
        len: usize,
        output: &mut DataChunkRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        vortex_ensure!(
            output.column_count() == self.fields.len(),
            "DuckDB projection changed"
        );
        self.input.reset();
        for (i, column) in columns.iter().enumerate() {
            column.export(offset, len, self.input.get_vector_mut(i), ctx)?;
        }
        self.input.set_len(len);
        let mut args = self.arguments.iter_mut();
        for (slot, field) in self.fields.iter().enumerate() {
            let result = output.get_vector_mut(slot);
            match field {
                OutputExpr::Column(i) => result.reference(self.input.get_vector(*i)),
                OutputExpr::Call(call, indices) => {
                    let chunk = args
                        .next()
                        .ok_or_else(|| vortex_err!("missing scalar inputs"))?;
                    chunk.reset();
                    for (j, &i) in indices.iter().enumerate() {
                        chunk.get_vector_mut(j).reference(self.input.get_vector(i));
                    }
                    chunk.set_len(len);
                    call.evaluate(chunk, slot + 1, result)?;
                }
            }
        }
        output.set_len(len);
        Ok(())
    }
}
