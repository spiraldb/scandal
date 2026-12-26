//! The same partial-state and unnest kernels as the hosted scan.
use super::*;
use scandal::FieldOrdinal;
use std::sync::Arc;
use scandal::compile::ScanProgram;
use scandal::kernel::AccumulatorSet;
use scandal::kernel::group_by::{eval_grouped_partials,group_by_field_names};
use scandal::plan::AggRequest;
use vortex_array::arrays::{ConstantArray,StructArray};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType,FieldNames};
use vortex_array::validity::Validity;
use vortex_expr::col;

// Direct inputs are arrays or a dictionary cell followed by its codes.
fn columns(input:&Inputs<'_,Engine>,ctx:&mut ExecutionCtx) -> VortexResult<Vec<ArrayRef>> {
    let mut columns = Vec::with_capacity(input.values.len());
    let mut values = input.values.iter().copied();
    while let Some(value) = values.next() {
        if let Some(cell) = value.and_then(Value::downcast_ref::<crate::plan::Value>) {
            let dict = cell.downcast_ref::<crate::condition::Dictionary>()
                .ok_or_else(|| vortex_err!("expected dictionary"))?;
            let codes = dict.checked(array(values.next().flatten())?.clone(),ctx)?;
            columns.push(dict.select(codes)?);
        } else {
            columns.push(array(value)?.clone());
        }
    }
    Ok(columns)
}

pub(crate) fn pack(input:Inputs<'_,Engine>, session:&VortexSession, names:&FieldNames, ranked:bool) -> VortexResult<Step> {
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut columns = columns(&input,&mut ctx)?;
    // Each heap delivery is exported separately. When the whole
    // dictionary would be larger than the delivery, push the take
    // into its values once here, before the host opens an exporter.
    if ranked {
        for column in &mut columns {
            if let Some(dict) = column.as_opt::<Dict>() && dict.len() < dict.values().len() {
                *column = dict.values().take(dict.codes().clone())?.optimize_ctx(&mut ctx)?
                    .execute::<Canonical>(&mut ctx)?.into_array();
            }
        }
    }
    let packed = StructArray::try_new(names.clone(),columns,input.under.count().try_into()?,Validity::NonNullable)?;
    Ok(ready(execute_projected_array(packed.into_array(),&mut ctx)?))
}

pub(crate) fn partial(array:&ArrayRef, index:usize, ctx:&mut ExecutionCtx) -> VortexResult<Scalar> {
    array.clone().execute::<StructArray>(ctx)?.unmasked_field(index).execute_scalar(0,ctx)
}

/// One scalar state per measure. A mixed measure consumes only the rows
/// outside its certified zones, then merges their state into that result.
#[derive(Clone)]
pub(crate) enum Measure {
    Exact(Scalar),
    Mixed(Scalar, Rows),
    Evaluate,
}

impl Measure {
    pub fn complete(&self) -> bool { matches!(self, Self::Exact(_)) }
}

pub(crate) fn reduce(session:VortexSession, keys:Vec<Scalar>, requests:&[AggRequest], answers:Vec<Measure>) -> Recipe {
    let args = requests.iter().map(|r| if r.is_row_count() { r.clone() }
        else { AggRequest::root(r.input_dtype(),r.func().clone()) }).collect::<Vec<_>>();
    Box::new(move |input| {
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut values = input.values.iter();
        let mut state = AccumulatorSet::try_new(&args)?;
        for (i,answer) in answers.iter().enumerate() {
            if !answer.complete() {
                state.accumulate_slot(i,array(values.next().copied().flatten())?,&mut ctx)?;
            }
        }
        let mut columns = keys.iter().map(|k| ConstantArray::new(k.clone(),1).into_array()).collect::<Vec<_>>();
        for ((answer,partial),req) in answers.iter().zip(state.export_partials()?).zip(&args) {
            let decoded = || partial.ok_or_else(|| vortex_err!("missing aggregate state"));
            let value = match answer {
                Measure::Exact(value) => value.clone(),
                Measure::Evaluate => decoded()?,
                Measure::Mixed(value,_) => {
                    let mut acc = req.func().accumulator(&req.input_dtype())?;
                    acc.combine_partials(value)?;
                    acc.combine_partials(&decoded()?)?;
                    acc.partial_scalar()?
                }
            };
            columns.push(ConstantArray::new(value,1).into_array());
        }
        let names = group_by_field_names(keys.len(),args.len());
        Ok(ready(StructArray::try_new(names,columns,1,Validity::NonNullable)?.into_array()))
    })
}

/// Expressions over the packed arguments depend on the output schema,
/// never on a batch's input slots or the representation of its columns.
pub(crate) struct Groups {
    names: Option<FieldNames>,
    keys: Vec<Expr>,
    measures: Vec<AggRequest>,
}

impl Groups {
    pub fn original(names: FieldNames, keys: &[Expr], measures: &[AggRequest]) -> Arc<Self> {
        Arc::new(Self { names: Some(names), keys: keys.to_vec(), measures: measures.to_vec() })
    }

    pub fn bind(dtype:&DType, count:usize, requests:&[AggRequest], direct:bool) -> VortexResult<Arc<Self>> {
        let names = direct.then(|| dtype.as_struct_fields().names().clone());
        let keys = (0..count).map(|i| col(format!("k{i}")).bind(dtype)).collect::<VortexResult<Vec<_>>>()?;
        let mut index = count;
        let mut measures = Vec::with_capacity(requests.len());
        for req in requests {
            if req.is_row_count() { measures.push(req.clone()); continue }
            measures.push(AggRequest::top_field(dtype,FieldOrdinal(index),req.func().clone())?);
            index += 1;
        }
        Ok(Arc::new(Self { names,keys,measures }))
    }

    pub fn run(&self, input:Inputs<'_,Engine>, session:&VortexSession) -> VortexResult<Step> {
        let mut ctx = ExecutionCtx::new(session.clone());
        let packed;
        let args = if let Some(names) = &self.names {
            let columns = columns(&input,&mut ctx)?;
            packed = StructArray::try_new(names.clone(),columns,input.under.count().try_into()?,Validity::NonNullable)?.into_array();
            &packed
        } else {
            array(input.values[0])?
        };
        Ok(ready(if self.keys.is_empty() {
            input.scratch.scalar_partials(args, &self.measures, &mut ctx)?
        } else {
            eval_grouped_partials(args, &self.keys, &self.measures, input.scratch, &mut ctx)?
        }))
    }
}

pub(crate) fn distinct(values:ArrayRef, dtype:&DType, null:bool) -> VortexResult<Step> {
    let mut keys = values.cast(dtype.clone())?;
    if null {
        let missing = ConstantArray::new(Scalar::null(dtype.clone()),1).into_array();
        keys = ChunkedArray::try_new(vec![keys,missing],dtype.clone())?.into_array();
    }
    let n = keys.len();
    Ok(ready(StructArray::try_new(group_by_field_names(1,0),vec![keys],n,Validity::NonNullable)?.into_array()))
}

pub(crate) fn unnest(session:VortexSession, program:Box<ScanProgram>, fields:crate::fields::Input, remaining:u64) -> Recipe {
    Box::new(move |input| {
        let root = fields.build(input.under.count().try_into()?,|i| array(input.values[i]).cloned())?;
        let mut ctx = ExecutionCtx::new(session.clone());
        let Some(out) = program.unnest_decoded(root,input.under.as_set(),&mut ctx)? else {
            return Ok(Step::Ready(Value::new(()),0))
        };
        Ok(ready(if (out.len() as u64) > remaining { out.slice(0..remaining as usize)? } else { out }))
    })
}
