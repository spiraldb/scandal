// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Pure synchronous zero-I/O bitset gather kernel for dictionary-encoded filter codes.

use crate::BoundFieldExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::scalar_fn::ScalarFnArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{Dict, Extension, Primitive, PrimitiveArray, ScalarFn, Struct};
use vortex_array::dtype::PType;
use vortex_array::expr::BoundExpression;
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::{compare::Compare, operators::CompareOperator};
use vortex_array::stats::{Stat, StatsProvider};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_temporal::datetime::AnyTemporal;

/// Compare all-present integers in their storage type, including temporal
/// values. Compare literals to dictionary entries and columns by row.
pub fn compare_columns(
    rows: &ArrayRef,
    expr: &BoundExpression,
    alloc: &BufferAllocatorRef,
) -> Option<Mask> {
    let op = expr.as_opt::<Compare>()?.operator();
    let first = usize::from(expr.child(0).is::<Literal>());
    let op = if first == 0 { op } else { op.swap() };
    let rhs = expr.child(1 - first);
    if !expr.child(first).dtype().eq_ignore_nullability(rhs.dtype()) {
        return None;
    }
    let fields = rows.as_opt::<Struct>()?;
    let column = |i| {
        let field = fields.unmasked_field(expr.child(i).physical_field(rows.dtype())?.0);
        let present =
            |a: &ArrayRef| matches!(a.validity(), Ok(Validity::NonNullable | Validity::AllValid));
        let (codes, mut values) = if let Some(dict) = field.as_opt::<Dict>() {
            let codes = dict.codes().as_opt::<Primitive>()?;
            if codes.ptype() != PType::U32
                || !codes.buffer_handle().is_on_host()
                || !present(dict.codes())
            {
                return None;
            }
            (Some(codes.into_owned()), dict.values().clone())
        } else if rhs.is::<Literal>()
            && field.dtype().is_int()
            && let Some(cast) = field.as_opt::<ScalarFn>()
            && cast.scalar_fn().is::<Cast>()
        {
            let input = cast.child_at(0);
            if !input.dtype().is_int() || !input.is::<Primitive>() {
                return None;
            }
            // Cached bounds, even conservative ones, must prove that skipping
            // the cast cannot hide an overflow anywhere in the page.
            let stats = input.statistics();
            let min = stats.get(Stat::Min).into_inner()?;
            let max = stats.get(Stat::Max).into_inner()?;
            if min.is_null() || max.is_null() || min > max {
                return None;
            }
            min.cast(field.dtype()).ok()?;
            max.cast(field.dtype()).ok()?;
            (None, input.clone())
        } else {
            (None, field.clone())
        };
        if let Some(ext) = values.dtype().as_extension_opt() {
            ext.metadata_opt::<AnyTemporal>()?;
            values = values.as_opt::<Extension>()?.storage_array().clone();
        }
        if !values.dtype().is_int() || !present(&values) {
            return None;
        }
        let values = values.as_opt::<Primitive>()?;
        values
            .buffer_handle()
            .is_on_host()
            .then(|| (codes, values.into_owned()))
    };
    let (a, x) = column(first)?;
    let a = a.as_ref().map(|a| a.as_slice::<u32>());
    match_each_integer_ptype!(x.ptype(), |T| {
        let x = (x.as_slice::<T>(), a);
        let column_data;
        let y = if let Some(value) = rhs.as_opt::<Literal>() {
            let storage = value.as_extension_opt().map(|e| e.to_storage_scalar());
            let value = storage.as_ref().unwrap_or(value);
            Operand::Literal(value.as_primitive_opt()?.pvalue()?.cast::<T>().ok()?)
        } else {
            column_data = column(1 - first)?;
            let (b, y) = &column_data;
            Operand::Column(y.as_slice::<T>(), b.as_ref().map(|b| b.as_slice::<u32>()))
        };
        match op {
            CompareOperator::Eq => compare_inputs(alloc, x, y, |u, v| u == v),
            CompareOperator::NotEq => compare_inputs(alloc, x, y, |u, v| u != v),
            CompareOperator::Lt => compare_inputs(alloc, x, y, |u, v| u < v),
            CompareOperator::Lte => compare_inputs(alloc, x, y, |u, v| u <= v),
            CompareOperator::Gt => compare_inputs(alloc, x, y, |u, v| u > v),
            CompareOperator::Gte => compare_inputs(alloc, x, y, |u, v| u >= v),
        }
    })
}

enum Operand<'a, T> {
    Literal(T),
    Column(&'a [T], Option<&'a [u32]>),
}

/// Resolve the operator and both storage forms outside the row loop.
fn compare_inputs<T: Copy>(
    alloc: &BufferAllocatorRef,
    (x, a): (&[T], Option<&[u32]>),
    right: Operand<'_, T>,
    compare: impl Fn(T, T) -> bool,
) -> Option<Mask> {
    let (y, b) = match right {
        Operand::Column(y, b) => (y, b),
        Operand::Literal(v) => {
            // Dictionary comparisons evaluate the literal on the entries.
            return a
                .is_none()
                .then(|| Mask::from_buffer(compare_values(alloc, x, |u| compare(u, v))));
        }
    };
    let left = |i: u32| x.get(i as usize).copied();
    let right = |i: u32| y.get(i as usize).copied();
    match (a, b) {
        (None, None) => compare_pairs(alloc, x, y, |u, v| Some(compare(u, v))),
        (Some(a), None) => compare_pairs(alloc, a, y, |i, v| Some(compare(left(i)?, v))),
        (None, Some(b)) => compare_pairs(alloc, x, b, |u, j| Some(compare(u, right(j)?))),
        (Some(a), Some(b)) => compare_pairs(alloc, a, b, |i, j| Some(compare(left(i)?, right(j)?))),
    }
}

fn compare_pairs<L: Copy, R: Copy>(
    alloc: &BufferAllocatorRef,
    left: &[L],
    right: &[R],
    compare: impl Fn(L, R) -> Option<bool>,
) -> Option<Mask> {
    let mut valid = true;
    let test = |i: usize| {
        compare(left[i], right[i]).unwrap_or_else(|| {
            valid = false;
            false
        })
    };
    let hits = BitBuffer::collect_bool_in(left.len(), test, alloc.clone());
    valid.then(|| Mask::from_buffer(hits))
}

/// Null and out-of-range indices never match.
#[inline]
pub fn eval_codes_mask(
    codes: &ArrayRef,
    val_mask: &Mask,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    let len = codes.len();
    if len == 0 || val_mask.is_empty() || matches!(val_mask, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }
    if let Mask::AllTrue(n) = val_mask
        && let vortex_array::dtype::DType::Primitive(ptype, _) = codes.dtype()
        && ((*n >= 256 && *ptype == PType::U8) || (*n >= 65_536 && *ptype == PType::U16))
    {
        return codes.validity()?.execute_mask(len, exec_ctx);
    }

    let prim = codes.clone().execute::<PrimitiveArray>(exec_ctx)?;
    let validity_mask = prim.as_ref().validity()?.execute_mask(len, exec_ctx)?;
    if matches!(validity_mask, Mask::AllFalse(_)) {
        return Ok(Mask::new_false(len));
    }

    if !prim.ptype().is_int() {
        return Err(vortex_error::vortex_err!(
            "unsupported dict code ptype: {}",
            prim.ptype()
        ));
    }
    let out_buf = match_each_integer_ptype!(prim.ptype(), |T| {
        eval_indices(exec_ctx.allocator(), prim.as_slice::<T>(), val_mask)
    });
    match validity_mask {
        Mask::AllTrue(_) => Ok(Mask::from_buffer(out_buf)),
        Mask::Values(v) => Ok(Mask::from_buffer(out_buf & v.bit_buffer())),
        Mask::AllFalse(_) => Ok(Mask::new_false(len)),
    }
}

#[cfg(test)]
thread_local! {
    static GATHERED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn compare_values<T: Copy>(
    alloc: &BufferAllocatorRef,
    values: &[T],
    matches: impl Fn(T) -> bool,
) -> BitBuffer {
    // SAFETY: the collector visits exactly 0..values.len().
    let test = |i: usize| matches(unsafe { *values.get_unchecked(i) });
    BitBuffer::collect_bool_in(values.len(), test, alloc.clone())
}

/// A lone passing or failing entry turns every lookup into a comparison.
/// Bound the search by the number of probes across the whole input.
fn single_exception(mask: &Mask, probes: usize) -> Option<(usize, bool)> {
    if mask.len().div_ceil(64) > probes {
        return None;
    }
    if mask.true_count() == 1 {
        return mask.first().map(|i| (i, true));
    }
    if mask.false_count() == 1 {
        return mask
            .values()?
            .bit_buffer()
            .select_unset(0)
            .map(|i| (i, false));
    }
    None
}

/// Expand a word at a time so each probe is a single byte load.
fn expand_entries(bits: &BitBuffer) -> Vec<bool> {
    let len = bits.len();
    // iter_padded includes a remainder word even for an exact multiple.
    let mut hits = Vec::with_capacity((len / 64 + 1) * 64);
    for word in bits.chunks().iter_padded() {
        let block: [bool; 64] = std::array::from_fn(|i| word & (1 << i) != 0);
        hits.extend_from_slice(&block);
    }
    hits.truncate(len);
    hits
}

fn eval_indices<T: Copy + Default + PartialOrd + TryFrom<usize> + TryInto<usize>>(
    alloc: &BufferAllocatorRef,
    codes: &[T],
    mask: &Mask,
) -> BitBuffer {
    let index = |code: T| code.try_into().unwrap_or(usize::MAX);
    match mask {
        Mask::AllTrue(n) => compare_values(alloc, codes, |c| index(c) < *n),
        Mask::AllFalse(_) => BitBuffer::new_unset_in(codes.len(), alloc.clone()),
        Mask::Values(v) => {
            let len = mask.len();
            let bits = v.bit_buffer();
            match single_exception(mask, codes.len()) {
                Some((hit, true)) => {
                    let Ok(hit) = T::try_from(hit) else {
                        return BitBuffer::new_unset_in(codes.len(), alloc.clone());
                    };
                    return compare_values(alloc, codes, |c| c == hit);
                }
                Some((miss, false)) => {
                    // Dict construction checks types but does not inspect the codes.
                    if let (Ok(miss), Ok(end)) = (T::try_from(miss), T::try_from(len)) {
                        return compare_values(alloc, codes, |c| {
                            (c >= T::default()) & (c < end) & (c != miss)
                        });
                    }
                    return compare_values(alloc, codes, |c| {
                        let code = index(c);
                        (code < len) & (code != miss)
                    });
                }
                None => (),
            }
            // A selection can be much smaller than its dictionary.
            if codes.len() < len {
                return compare_values(alloc, codes, |c| {
                    let i = index(c);
                    i < len && bits.value(i)
                });
            }
            #[cfg(test)]
            GATHERED.set(GATHERED.get() + codes.len());
            let hits = expand_entries(bits);
            compare_values(alloc, codes, |c| {
                hits.get(index(c)).copied().unwrap_or(false)
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::{
        ConstantArray, DictArray, ExtensionArray, PrimitiveArray, StructArray,
    };
    use vortex_array::builtins::ArrayBuiltins;
    use vortex_array::dtype::Nullability::{NonNullable, Nullable};
    use vortex_array::dtype::{DType, PType};
    use vortex_array::scalar::Scalar;
    use vortex_array::scalar_fn::builtin::operators::CompareMode;
    use vortex_array::scalar_fn::builtin::operators::CompareOperator::{
        Eq, Gt, Gte, Lt, Lte, NotEq,
    };
    use vortex_array::stats::{Precision, Stat};
    use vortex_array::validity::Validity;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_buffer::{BitBuffer, Buffer, BufferAllocatorRef};
    use vortex_error::VortexResult;
    use vortex_expr::{col, compare_with_mode, lit};
    use vortex_mask::Mask;
    use vortex_session::VortexSession;
    use vortex_temporal::datetime::{Date, TimeUnit};

    use super::{GATHERED, eval_codes_mask};

    #[test]
    fn literal_comparison_requires_a_lossless_integer_cast() -> VortexResult<()> {
        let alloc = BufferAllocatorRef::static_ref();
        for (lo, hi, safe) in [
            (None, Some(127), false),
            (Some(-128), None, false),
            (Some(-129), Some(127), false),
            (Some(-128), Some(128), false),
            (Some(7), Some(-3), false),
            (Some(-128), Some(127), true),
        ] {
            let input = PrimitiveArray::from_iter([-3i32, 0, 7]).into_array();
            if let Some(lo) = lo {
                input.statistics().set(Stat::Min, Precision::inexact(lo));
            }
            if let Some(hi) = hi {
                input.statistics().set(Stat::Max, Precision::inexact(hi));
            }
            let x = input.cast(DType::Primitive(PType::I8, NonNullable))?;
            let rows = StructArray::from_fields(&[("x", x)])?.into_array();
            let test = compare_with_mode(Gt, CompareMode::TOTAL_ORDER, lit(-1i8), col("x"))
                .bind(rows.dtype())?;
            assert_eq!(
                super::compare_columns(&rows, &test, alloc),
                safe.then(|| Mask::from_iter([true, false, false])),
                "{lo:?}..{hi:?}"
            );
        }
        let input = PrimitiveArray::from_iter([0u8, 1]).into_array();
        input.statistics().set(Stat::Min, Precision::exact(0u8));
        input.statistics().set(Stat::Max, Precision::exact(1u8));
        let x = input.cast(DType::Primitive(PType::I32, NonNullable))?;
        let rows = StructArray::from_fields(&[("x", x)])?.into_array();
        let test = compare_with_mode(Gt, CompareMode::TOTAL_ORDER, col("x"), lit(-1i32))
            .bind(rows.dtype())?;
        assert!(super::compare_columns(&rows, &test, alloc).is_none());
        Ok(())
    }

    #[test]
    fn integer_comparisons_resolve_literals_and_independent_dictionaries() -> VortexResult<()> {
        let x = [7, -3, 7];
        let y = [-3, 7, 10];
        let alloc = BufferAllocatorRef::static_ref();
        let columns = |values: [i32; 3], stride: usize| -> VortexResult<_> {
            let indices = (0..133).map(|i| (i / stride) % 3);
            let flat = PrimitiveArray::from_iter(indices.clone().map(|i| values[i]));
            let codes = PrimitiveArray::from_iter(indices.map(|i| i as u32));
            let entries = PrimitiveArray::from_iter(values).into_array();
            Ok([
                DictArray::try_new(codes.into_array(), entries)?.into_array(),
                flat.into_array(),
            ])
        };
        let date = Date::new(TimeUnit::Days, Nullable).erased();
        let days = Buffer::from_iter((0..133).map(|i| x[i % 3]));
        let days = PrimitiveArray::new(days, Validity::AllValid);
        let dates = ExtensionArray::try_new(date, days.into_array())?.into_array();
        let null = lit(Scalar::null(dates.dtype().clone()));
        let rows = StructArray::from_fields(&[("x", dates)])?.into_array();
        let day = lit(Scalar::extension_ref(
            Date::new(TimeUnit::Days, NonNullable).erased(),
            7_i32.into(),
        ));
        let bound =
            compare_with_mode(Eq, CompareMode::TOTAL_ORDER, col("x"), null).bind(rows.dtype())?;
        assert!(super::compare_columns(&rows, &bound, alloc).is_none());
        for op in [Eq, NotEq, Lt, Lte, Gt, Gte] {
            let expr = compare_with_mode(op, CompareMode::TOTAL_ORDER, col("x"), col("y"));
            let predicate = op.to_predicate::<i32>();
            let want: Mask = (0..133)
                .map(|i| predicate(x[i % 3], y[i / 3 % 3]))
                .collect();
            for (a, b, test) in [
                (col("x"), day.clone(), op),
                (day.clone(), col("x"), op.swap()),
            ] {
                let bound =
                    compare_with_mode(test, CompareMode::TOTAL_ORDER, a, b).bind(rows.dtype())?;
                let expected = (0..133).map(|i| predicate(x[i % 3], 7)).collect::<Mask>();
                assert_eq!(super::compare_columns(&rows, &bound, alloc), Some(expected));
            }
            for left in columns(x, 1)? {
                for right in columns(y, 3)? {
                    let rows = StructArray::from_fields(&[("x", left.clone()), ("y", right)])?
                        .into_array();
                    let bound = expr.clone().bind(rows.dtype())?;
                    assert_eq!(super::compare_columns(&rows, &bound, alloc).unwrap(), want);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn nullable_dictionaries_require_valid_codes_and_entries() -> VortexResult<()> {
        let compare = |codes, values| -> VortexResult<_> {
            let dict = DictArray::try_new(
                PrimitiveArray::new(vortex_buffer::buffer![1u32, 0], codes).into_array(),
                PrimitiveArray::new(vortex_buffer::buffer![3i32, 1], values).into_array(),
            )?
            .into_array();
            let rows = StructArray::from_fields(&[("x", dict.clone()), ("y", dict)])?.into_array();
            let expr = compare_with_mode(Eq, CompareMode::TOTAL_ORDER, col("x"), col("y"));
            let bound = expr.bind(rows.dtype())?;
            let alloc = BufferAllocatorRef::static_ref();
            Ok(super::compare_columns(&rows, &bound, alloc))
        };
        assert_eq!(
            compare(Validity::AllValid, Validity::AllValid)?,
            Some(Mask::new_true(2))
        );
        assert!(compare(Validity::AllInvalid, Validity::AllValid)?.is_none());
        assert!(compare(Validity::AllValid, Validity::AllInvalid)?.is_none());
        Ok(())
    }

    #[test]
    fn single_exception_masks_compare_without_gathering() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let pattern = [Some(-1i32), Some(0), None, Some(260), Some(261)];
        let codes =
            PrimitiveArray::from_option_iter(pattern.into_iter().cycle().take(131)).into_array();
        GATHERED.set(0);
        for hit in [true, false] {
            let bits = BitBuffer::from_iter((0..264).map(|i| (i == 263) == hit));
            let mask = Mask::from_buffer(bits.slice(3..264));
            let rows = eval_codes_mask(&codes, &mask, &mut ctx)?;
            let expected = [false, !hit, false, hit, false];
            assert!(rows.iter().eq(expected.into_iter().cycle().take(131)));
        }
        assert_eq!(GATHERED.take(), 0);
        Ok(())
    }

    #[test]
    fn lone_entry_at_code_width_boundary() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let pattern = [Some(0u8), Some(254), None, Some(255)];
        let codes =
            PrimitiveArray::from_option_iter(pattern.into_iter().cycle().take(131)).into_array();
        for len in [255, 256, 257] {
            for hit in [true, false] {
                let mask: Mask = (0..len).map(|i| (i == len - 1) == hit).collect();
                let expected = pattern.into_iter().cycle().take(131).map(|code| {
                    code.is_some_and(|c| usize::from(c) < len && mask.value(usize::from(c)))
                });
                assert!(
                    eval_codes_mask(&codes, &mask, &mut ctx)?
                        .iter()
                        .eq(expected)
                );
            }
        }
        Ok(())
    }

    fn make_val_mask(dict_len: usize, selectivity_ppm: u32) -> Mask {
        if selectivity_ppm == 0 {
            return Mask::new_false(dict_len);
        }
        if selectivity_ppm >= 1_000_000 {
            return Mask::new_true(dict_len);
        }
        let bits: Vec<bool> = (0..dict_len)
            .map(|i| ((i as u64 * 2654435761) % 1_000_000) < u64::from(selectivity_ppm))
            .collect();
        Mask::from_buffer(BitBuffer::from_iter(bits))
    }

    fn oracle_eval(codes: &[Option<u32>], val_mask: &Mask) -> Vec<bool> {
        codes
            .iter()
            .map(|c| match c {
                Some(idx) => (*idx as usize) < val_mask.len() && val_mask.value(*idx as usize),
                None => false,
            })
            .collect()
    }

    #[test]
    fn invalid_codes_never_match_including_all_true_dictionary() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let keys = ConstantArray::new(5u32, 4).into_array();
        assert_eq!(
            eval_codes_mask(&keys, &Mask::AllTrue(3), &mut ctx)?,
            Mask::AllFalse(4)
        );
        for n in [1i32, 64, 65, 256, 257] {
            let codes =
                PrimitiveArray::new(Buffer::from(vec![-1, 0, n - 1, n]), Validity::NonNullable)
                    .into_array();
            let result = eval_codes_mask(&codes, &Mask::new_true(n as usize), &mut ctx)?;
            assert_eq!(
                result.to_bit_buffer().set_indices().collect::<Vec<_>>(),
                vec![1, 2]
            );
        }
        Ok(())
    }

    #[test]
    fn differential_eval_codes_mask() -> VortexResult<()> {
        let session = VortexSession::empty();
        let mut ctx = ExecutionCtx::new(session);
        let dict_lens = [1usize, 7, 11, 50, 64, 65, 256, 257, 2500];
        let selectivities = [0u32, 1_000, 500_000, 999_000, 1_000_000];
        let n_rows = 259;

        for &dict_len in &dict_lens {
            for &sel in &selectivities {
                let val_mask = make_val_mask(dict_len, sel);
                for &nullable in &[false, true] {
                    let logical_codes: Vec<Option<u32>> = (0..n_rows)
                        .map(|i| -> VortexResult<Option<u32>> {
                            if nullable && i % 7 == 0 {
                                Ok(None)
                            } else {
                                Ok(Some(u32::try_from((i * 31 + 5) % dict_len)?))
                            }
                        })
                        .collect::<VortexResult<Vec<_>>>()?;
                    let expected = oracle_eval(&logical_codes, &val_mask);
                    let validity = if nullable {
                        Validity::from_iter(logical_codes.iter().map(Option::is_some))
                    } else {
                        Validity::NonNullable
                    };

                    if dict_len <= u8::MAX as usize {
                        let raw: Vec<u8> = logical_codes
                            .iter()
                            .map(|c| u8::try_from(c.unwrap_or(0)))
                            .collect::<Result<Vec<_>, _>>()?;
                        let arr =
                            PrimitiveArray::new(Buffer::from(raw), validity.clone()).into_array();
                        let got = eval_codes_mask(&arr, &val_mask, &mut ctx)?;
                        let got_vec: Vec<bool> = (0..n_rows).map(|i| got.value(i)).collect();
                        assert_eq!(got_vec, expected, "u8 dict_len={dict_len} sel={sel}");
                    }
                    if dict_len <= u16::MAX as usize {
                        let raw: Vec<u16> = logical_codes
                            .iter()
                            .map(|c| u16::try_from(c.unwrap_or(0)))
                            .collect::<Result<Vec<_>, _>>()?;
                        let arr =
                            PrimitiveArray::new(Buffer::from(raw), validity.clone()).into_array();
                        let got = eval_codes_mask(&arr, &val_mask, &mut ctx)?;
                        let got_vec: Vec<bool> = (0..n_rows).map(|i| got.value(i)).collect();
                        assert_eq!(got_vec, expected, "u16 dict_len={dict_len} sel={sel}");
                    }
                    let raw: Vec<u32> = logical_codes.iter().map(|c| c.unwrap_or(0)).collect();
                    let arr = PrimitiveArray::new(Buffer::from(raw), validity).into_array();
                    let got = eval_codes_mask(&arr, &val_mask, &mut ctx)?;
                    let got_vec: Vec<bool> = (0..n_rows).map(|i| got.value(i)).collect();
                    assert_eq!(got_vec, expected, "u32 dict_len={dict_len} sel={sel}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn lookup_handles_oob_codes_and_nonzero_offset() {
        let bits = BitBuffer::from_iter((0..140).map(|i| i % 3 != 0));
        let codes = [-1, 0, 1, 2, 31, 32, 63, 64, 65, 96, 127, 128, i32::MAX].repeat(11);
        for len in [31, 32, 33, 63, 64, 65, 127, 128, 129] {
            let mask = Mask::from_buffer(bits.slice(3..3 + len));
            for n in [1, 64, codes.len()] {
                let got = super::eval_indices(BufferAllocatorRef::static_ref(), &codes[..n], &mask);
                let expected = codes[..n].iter().map(|&i| (i as usize) < len && i % 3 != 0);
                assert!(got.iter().eq(expected), "len={len} n={n}");
            }
        }
    }
}
