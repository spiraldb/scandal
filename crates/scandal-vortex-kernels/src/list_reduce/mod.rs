//! Segmented reductions. Keep the cast and the element predicate in the
//! reduction so neither needs an intermediate list or a row per element.
mod lower;
#[cfg(test)]
mod tests;

use super::{integer, output};
use std::cell::Cell;
use std::fmt;
use std::ops::{Add, Range};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::{Dict, ListViewArray, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{
    DType, DecimalDType,
    Nullability::{NonNullable, Nullable},
    PType, i256,
};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

#[derive(Clone, Debug)]
pub struct ListReduce;

#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub enum Element {
    Value,
    IsValid,
    Equals(i128),
}

#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub enum Reduction {
    Count,
    WideSum(Element),
    DoubleSum(Element),
}

impl fmt::Display for Reduction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl ScalarFnVTable for ListReduce {
    type Options = Reduction;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.list_reduce");
        *ID
    }

    fn serialize(&self, op: &Reduction) -> VortexResult<Option<Vec<u8>>> {
        let (tag, elem) = match op {
            Reduction::Count => return Ok(Some(vec![0])),
            Reduction::WideSum(elem) => (1, elem),
            Reduction::DoubleSum(elem) => (2, elem),
        };
        let mut bytes = vec![tag];
        match elem {
            Element::Value => bytes.push(0),
            Element::IsValid => bytes.push(1),
            Element::Equals(x) => {
                bytes.push(2);
                bytes.extend_from_slice(&x.to_le_bytes());
            }
        }
        Ok(Some(bytes))
    }

    fn deserialize(&self, bytes: &[u8], _: &VortexSession) -> VortexResult<Reduction> {
        if bytes == [0] {
            return Ok(Reduction::Count);
        }
        let Some((&tag, rest)) = bytes.split_first() else {
            vortex_bail!("missing list reduction")
        };
        let elem = match rest {
            [0] => Element::Value,
            [1] => Element::IsValid,
            [2, x @ ..] if x.len() == 16 => Element::Equals(i128::from_le_bytes(
                x.try_into()
                    .map_err(|_| vortex_err!("invalid integer literal"))?,
            )),
            _ => vortex_bail!("invalid list element operation"),
        };
        match tag {
            1 => Ok(Reduction::WideSum(elem)),
            2 => Ok(Reduction::DoubleSum(elem)),
            _ => vortex_bail!("invalid list reduction"),
        }
    }

    fn arity(&self, _: &Reduction) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _: &Reduction, _: usize) -> ChildName {
        ChildName::from("list")
    }

    fn is_infallible(&self, _: &Reduction) -> bool {
        true
    }

    fn is_strict(&self, _: &Reduction) -> bool {
        true
    }

    fn return_dtype(&self, op: &Reduction, args: &[DType]) -> VortexResult<DType> {
        let [DType::List(elem, _)] = args else {
            vortex_bail!("expected one list")
        };
        vortex_ensure!(elem.is_int(), "expected integer elements");
        Ok(match op {
            Reduction::Count => DType::Primitive(PType::I64, Nullable),
            Reduction::WideSum(_) => DType::Decimal(DecimalDType::new(39, 0), Nullable),
            Reduction::DoubleSum(_) => DType::Primitive(PType::F64, Nullable),
        })
    }

    fn supports(&self, _: SupportsFn<'_>, op: &Reduction, args: &[DType]) -> bool {
        self.return_dtype(op, args).is_ok()
    }

    fn execute(
        &self,
        op: &Reduction,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let list = args.get(0)?.execute::<ListViewArray>(ctx)?;
        let segments = Segments::new(&list, ctx)?;
        let elements = list.elements();
        let valid = elements.validity()?.execute_mask(elements.len(), ctx)?;
        let counts = || {
            segments
                .0
                .iter()
                .map(|r| r.clone().map(|r| valid.slice(r).true_count() as i64))
        };
        let (element, double) = match op {
            Reduction::Count => return Ok(output::nullable(ctx.allocator(), counts()).into_array()),
            Reduction::WideSum(e) => (*e, false),
            Reduction::DoubleSum(e) => (*e, true),
        };
        // SUM(IS NOT NULL) counts null elements as false. Only an empty
        // or null list has no summands.
        if element == Element::IsValid {
            let sums = counts().zip(&segments.0).map(|(n, r)| {
                n.filter(|_| r.as_ref().is_some_and(|r| !r.is_empty()))
                    .map(i128::from)
            });
            return Ok(finish(sums, double, ctx));
        }
        // Cast before addition for a floating sum. An integer segment
        // contains at most i64::MAX entries, so even u64::MAX in every
        // position fits a signed 128-bit accumulator.
        if double {
            let sums = segments.reduce(elements, &valid, |n| element.apply(n) as f64, ctx)?;
            Ok(output::nullable(ctx.allocator(), sums).into_array())
        } else {
            let sums = segments.reduce(elements, &valid, |n| element.apply(n), ctx)?;
            Ok(finish(sums.into_iter(), false, ctx))
        }
    }
}

fn finish(sums: impl Iterator<Item = Option<i128>>, double: bool, ctx: &ExecutionCtx) -> ArrayRef {
    if double {
        return output::nullable(ctx.allocator(), sums.map(|n| n.map(|n| n as f64))).into_array();
    }
    output::decimal(
        ctx.allocator(),
        sums.map(|n| n.map(i256::from_i128)),
        DecimalDType::new(39, 0),
        Nullable,
    )
    .into_array()
}

struct Segments(Vec<Option<Range<usize>>>);

impl Segments {
    fn new(list: &ListViewArray, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let numbers = |array: &ArrayRef, ctx: &mut ExecutionCtx| {
            array
                .clone()
                .cast(DType::Primitive(PType::U64, NonNullable))?
                .execute::<PrimitiveArray>(ctx)
        };
        let offsets = numbers(list.offsets(), ctx)?;
        let sizes = numbers(list.sizes(), ctx)?;
        let parents = list.validity()?.execute_mask(list.len(), ctx)?;
        let mut ranges = Vec::with_capacity(list.len());
        for (i, (&start, &len)) in offsets
            .as_slice::<u64>()
            .iter()
            .zip(sizes.as_slice::<u64>())
            .enumerate()
        {
            if !parents.value(i) {
                ranges.push(None);
                continue;
            }
            let end = start
                .checked_add(len)
                .ok_or_else(|| vortex_err!("invalid list offset"))?;
            vortex_ensure!(
                end <= list.elements().len() as u64 && len <= i64::MAX as u64,
                "invalid list bounds"
            );
            ranges.push(Some(start as usize..end as usize));
        }
        Ok(Self(ranges))
    }

    fn reduce<S: Copy + Default + Add<Output = S>>(
        &self,
        elements: &ArrayRef,
        valid: &Mask,
        map: impl Fn(i128) -> S,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Option<S>>> {
        // Evaluate the operation once per dictionary entry. A null code
        // need not name an entry, so check only the lanes the kernel uses.
        if let Some(dict) = elements.as_opt::<Dict>() {
            let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            let values = dict.values().clone().execute::<PrimitiveArray>(ctx)?;
            let table: Vec<S> = match_each_integer_ptype!(values.ptype(), |T| {
                values
                    .as_slice::<T>()
                    .iter()
                    .map(|&n| map(n as i128))
                    .collect()
            });
            let invalid = Cell::new(false);
            let sums = match_each_integer_ptype!(codes.ptype(), |T| {
                self.fold(valid, codes.as_slice::<T>(), |code| {
                    table.get(code as usize).copied().unwrap_or_else(|| {
                        invalid.set(true);
                        S::default()
                    })
                })
            });
            vortex_ensure!(!invalid.get(), "invalid dictionary code in list");
            return Ok(sums);
        }
        let values = elements.clone().execute::<PrimitiveArray>(ctx)?;
        Ok(match_each_integer_ptype!(values.ptype(), |T| {
            self.fold(valid, values.as_slice::<T>(), |n| map(n as i128))
        }))
    }

    fn fold<T: Copy, S: Copy + Default + Add<Output = S>>(
        &self,
        valid: &Mask,
        values: &[T],
        map: impl Fn(T) -> S,
    ) -> Vec<Option<S>> {
        self.0
            .iter()
            .map(|r| {
                let r = r.clone().filter(|r| !r.is_empty())?;
                integer::reduce(&values[r.clone()], &valid.slice(r), &map, Add::add)
            })
            .collect()
    }
}

impl Element {
    fn apply(self, n: i128) -> i128 {
        match self {
            Self::Value => n,
            Self::Equals(k) => i128::from(n == k),
            Self::IsValid => unreachable!(),
        }
    }
}
