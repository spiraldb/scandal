//! Bind scalar conversion and physical dispatch to a predicate generation.
//! A comparison uses the first slot. BETWEEN has a second literal.
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_native_ptype};
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, VarBinViewArray};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;
use super::Proofs;

pub(super) type Comparison = Box<dyn Fn(&ArrayRef,Op,&mut ExecutionCtx) -> VortexResult<Mask> + Send + Sync>;

impl Proofs {
    pub(super) fn comparison(&self, i:usize, mode:CompareMode, scalar:&Scalar) -> &Comparison {
        self.bounds[i].get_or_init(|| bind(mode,scalar))
    }
}

pub(super) fn bind(mode:CompareMode, scalar:&Scalar) -> Comparison {
    if let Some(value) = scalar.as_primitive_opt() && !scalar.is_null() {
        let dtype = value.ptype();
        return match_each_native_ptype!(dtype, |T| {
            let k = value.typed_value::<T>().unwrap();
            Box::new(move |array:&ArrayRef, op:Op, ctx:&mut ExecutionCtx| {
                let a = array.clone().execute::<PrimitiveArray>(ctx)?;
                vortex_ensure!(a.ptype() == dtype, "zone literal and bound types differ");
                let valid = a.validity()?.execute_mask(a.len(),ctx)?;
                let test = op.to_predicate::<T>();
                // clean_bound removes NaNs. For non-total orders the two
                // zero encodings compare equal, including at a moving cut.
                let equal = !mode.is_total_order() && k == T::default();
                Ok(a.as_slice::<T>().iter().zip(valid.iter()).map(|(&v,ok)| {
                    ok && test(if equal && v == k { k } else { v },k)
                }).collect())
            }) as Comparison
        })
    }
    let bytes = scalar.as_utf8_opt().and_then(|s| s.value()).map(|s| s.as_bytes().to_vec())
        .or_else(|| scalar.as_binary_opt().and_then(|s| s.value()).map(|s| s.as_slice().to_vec()));
    if let Some(k) = bytes {
        return Box::new(move |array,op,ctx| {
            let a = array.clone().execute::<VarBinViewArray>(ctx)?;
            let valid = a.validity()?.execute_mask(a.len(),ctx)?;
            let test = op.to_predicate::<i8>();
            Ok(valid.iter().enumerate().map(|(i,ok)| ok && test(a.bytes_at(i).as_slice().cmp(&k) as i8,0)).collect())
        })
    }
    if let Some(k) = scalar.as_bool_opt().and_then(|b| b.value()) {
        return Box::new(move |array,op,ctx| {
            let a = array.clone().execute::<BoolArray>(ctx)?;
            let valid = a.validity()?.execute_mask(a.len(),ctx)?;
            let test = op.to_predicate::<u8>();
            Ok(a.to_mask_fill_null_false(ctx)?.iter().zip(valid.iter())
                .map(|(v,ok)| ok && test(v as u8,k as u8)).collect())
        })
    }
    let k = scalar.clone();
    Box::new(move |array,op,ctx| {
        #[cfg(test)]
        crate::lattice::work::count(|t| t.generic_comparisons += 1);
        let rhs = ConstantArray::new(k.clone(),array.len()).into_array();
        array.compare(rhs,op,mode)?.execute::<BoolArray>(ctx)?.to_mask_fill_null_false(ctx)
    })
}
