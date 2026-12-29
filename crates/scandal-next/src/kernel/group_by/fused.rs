//! Exact sums share a batch expression graph. Vortex requires canonical
//! decimal widths, so keep unscaled values in small native blocks until
//! the partial is exported. The index and sums span all blocks.
use super::sums::SlotSum;
use super::*;
use crate::kernel::decimal;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use std::iter::Sum;
use std::ops::{Add, AddAssign, Mul, Sub};
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::{DecimalType, NativeDecimalType};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_buffer::Buffer;

mod ordered;
pub(super) use ordered::ordered_sum;

const BLOCK: usize = 512;

#[derive(Clone, Copy)]
pub(super) enum Layout {
    Indexed,
    Runs,
}

enum Source {
    Values,
    Codes(PrimitiveArray),
    Literal,
    Binary {
        op: NumericOperator,
        left: usize,
        right: usize,
        small: bool,
    },
}

// The same graph runs in the smallest proven word. Even the wider
// attempt uses native arithmetic, including for precision-39 carriers.
trait Word:
    NativeDecimalType
    + Into<i128>
    + TryFrom<i128>
    + From<i32>
    + Add<Output = Self>
    + Sub<Output = Self>
    + Mul<Output = Self>
    + AddAssign
    + Sum
{
    fn integers(values: Buffer<i64>) -> Buffer<Self>;
}

impl Word for i64 {
    fn integers(values: Buffer<i64>) -> Buffer<Self> {
        values
    }
}

impl Word for i128 {
    fn integers(values: Buffer<i64>) -> Buffer<Self> {
        values.iter().copied().map(i128::from).collect()
    }
}

struct Column<W> {
    values: Buffer<W>,
    lo: W,
    hi: W,
    source: Source,
}

fn fits_precision(lo: i128, hi: i128, precision: u8) -> bool {
    // Precision 39 carries all i128 values, including MIN.
    if precision >= 39 {
        return true;
    }
    let limit = 10i128.pow(u32::from(precision));
    lo > -limit && hi < limit
}

impl<W: Word> Column<W> {
    fn load(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<Self>> {
        let (array, source) = if let Some(dict) = array.as_opt::<Dict>() {
            let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            if !codes.all_valid(ctx)? {
                return Ok(None);
            }
            (dict.values().clone(), Source::Codes(codes))
        } else {
            (array, Source::Values)
        };
        let values = if array.dtype().is_signed_int() {
            let a = array.execute::<PrimitiveArray>(ctx)?;
            if !a.all_valid(ctx)? {
                return Ok(None);
            }
            match a.ptype() {
                PType::I64 => W::integers(a.to_buffer::<i64>()),
                _ => match_each_integer_ptype!(a.ptype(), |T| {
                    let Some(values) = a
                        .as_slice::<T>()
                        .iter()
                        .map(|&x| W::try_from(x as i128).ok())
                        .collect()
                    else {
                        return Ok(None);
                    };
                    values
                }),
            }
        } else {
            let a = array.execute::<DecimalArray>(ctx)?;
            if !a.all_valid(ctx)? {
                return Ok(None);
            }
            if a.values_type() == W::DECIMAL_TYPE {
                a.buffer::<W>()
            } else {
                match a.values_type() {
                    DecimalType::I8 => a
                        .buffer::<i8>()
                        .iter()
                        .map(|&v| (v as i32).into())
                        .collect(),
                    DecimalType::I16 => a
                        .buffer::<i16>()
                        .iter()
                        .map(|&v| (v as i32).into())
                        .collect(),
                    DecimalType::I32 => a.buffer::<i32>().iter().copied().map(Into::into).collect(),
                    DecimalType::I64 => W::integers(a.buffer()),
                    DecimalType::I128 => {
                        let Some(v) = a
                            .buffer::<i128>()
                            .iter()
                            .map(|&v| W::try_from(v).ok())
                            .collect()
                        else {
                            return Ok(None);
                        };
                        v
                    }
                    _ => return Ok(None),
                }
            }
        };
        let Some(&start) = values.first() else {
            return Ok(None);
        };
        let (lo, hi) = values
            .iter()
            .fold((start, start), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        Ok(Some(Self {
            values,
            lo,
            hi,
            source,
        }))
    }

    fn binary(
        &self,
        op: NumericOperator,
        b: &Self,
        precision: u8,
        left: usize,
        right: usize,
    ) -> Option<Self> {
        let (x, y) = (self.lo.into(), self.hi.into());
        let (u, v) = (b.lo.into(), b.hi.into());
        let (lo, hi) = match op {
            NumericOperator::Add => (x.checked_add(u)?, y.checked_add(v)?),
            NumericOperator::Sub => (x.checked_sub(v)?, y.checked_sub(u)?),
            NumericOperator::Mul => {
                let products = [
                    x.checked_mul(u)?,
                    x.checked_mul(v)?,
                    y.checked_mul(u)?,
                    y.checked_mul(v)?,
                ];
                (*products.iter().min()?, *products.iter().max()?)
            }
            _ => return None,
        };
        if !fits_precision(lo, hi, precision) {
            return None;
        }
        let small = [x, y, u, v, lo, hi]
            .iter()
            .all(|&v| i32::try_from(v).is_ok());
        let (lo, hi) = (W::try_from(lo).ok()?, W::try_from(hi).ok()?);
        let source = Source::Binary {
            op,
            left,
            right,
            small,
        };
        Some(Self {
            values: Buffer::empty(),
            lo,
            hi,
            source,
        })
    }

    fn fill(&self, start: usize, out: &mut [W], inputs: &[[W; BLOCK]]) -> VortexResult<()> {
        let rows = start..start + out.len();
        match &self.source {
            Source::Values => out.copy_from_slice(&self.values[rows]),
            Source::Literal => out.fill(self.lo),
            Source::Codes(codes) => match_each_integer_ptype!(codes.ptype(), |T| {
                for (value, &code) in out.iter_mut().zip(&codes.as_slice::<T>()[rows]) {
                    *value = *self
                        .values
                        .get(code as usize)
                        .ok_or_else(|| vortex_err!("dictionary code outside values"))?;
                }
            }),
            Source::Binary {
                op,
                left,
                right,
                small,
            } => {
                let (a, b) = (&inputs[*left], &inputs[*right]);
                match (op, small) {
                    (NumericOperator::Add, true) => {
                        for i in 0..out.len() {
                            out[i] = (a[i].into() as i32 + b[i].into() as i32).into();
                        }
                    }
                    (NumericOperator::Sub, true) => {
                        for i in 0..out.len() {
                            out[i] = (a[i].into() as i32 - b[i].into() as i32).into();
                        }
                    }
                    (NumericOperator::Mul, true) => {
                        for i in 0..out.len() {
                            out[i] = (a[i].into() as i32 * b[i].into() as i32).into();
                        }
                    }
                    (NumericOperator::Add, false) => {
                        for i in 0..out.len() {
                            out[i] = a[i] + b[i];
                        }
                    }
                    (NumericOperator::Sub, false) => {
                        for i in 0..out.len() {
                            out[i] = a[i] - b[i];
                        }
                    }
                    (NumericOperator::Mul, false) => {
                        for i in 0..out.len() {
                            out[i] = a[i] * b[i];
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Inputs<W> {
    indices: FxHashMap<BoundExpression, usize>,
    columns: Vec<Column<W>>,
}

impl<W: Word> Inputs<W> {
    fn bind(
        &mut self,
        batch: &ArrayRef,
        expr: &BoundExpression,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<usize>> {
        if let Some(&index) = self.indices.get(expr) {
            return Ok(Some(index));
        }
        let result = if let Some(op) = decimal::operator(expr) {
            let Some(a) = self.bind(batch, expr.child(0), ctx)? else {
                return Ok(None);
            };
            let Some(b) = self.bind(batch, expr.child(1), ctx)? else {
                return Ok(None);
            };
            let Some(dtype) = expr.dtype().as_decimal_opt() else {
                return Ok(None);
            };
            let precision = dtype.precision();
            self.columns[a].binary(op, &self.columns[b], precision, a, b)
        } else if let Some(lit) = expr.as_opt::<Literal>()
            && expr.dtype().is_decimal()
        {
            lit.as_decimal()
                .decimal_value()
                .and_then(|v| v.cast::<W>())
                .map(|v| Column {
                    values: Buffer::empty(),
                    lo: v,
                    hi: v,
                    source: Source::Literal,
                })
        } else if expr.is_root() || expr.pure_field_path().is_some() {
            Column::load(eval_expr_preserving_encoding(batch, expr)?, ctx)?
        } else {
            return Ok(None);
        };
        let Some(column) = result else {
            return Ok(None);
        };
        let index = self.columns.len();
        self.columns.push(column);
        self.indices.insert(expr.clone(), index);
        Ok(Some(index))
    }

    fn reduce(
        &mut self,
        layout: Layout,
        slots: &Slots<'_>,
        batch: &ArrayRef,
        expressions: &[&BoundExpression],
        sums: &mut Vec<W>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        let mut columns = Vec::with_capacity(expressions.len());
        let n = i128::from(*slots.counts.iter().max().unwrap_or(&0));
        for expr in expressions {
            let Some(index) = self.bind(batch, expr, ctx)? else {
                return Ok(false);
            };
            let column = &self.columns[index];
            // Bounds on the longest group cover every prefix and block.
            for v in [column.lo, column.hi] {
                if v.into()
                    .checked_mul(n)
                    .and_then(|s| W::try_from(s).ok())
                    .is_none()
                {
                    return Ok(false);
                }
            }
            columns.push(index);
        }
        sums.clear();
        sums.resize(slots.counts.len() * columns.len(), W::default());
        self.accumulate(layout, slots, batch.len(), &columns, sums)?;
        Ok(true)
    }

    fn scatter<const N: usize>(rows: &[u32], inputs: &[&[W; BLOCK]; N], sums: &mut [W]) {
        let slots = sums.as_chunks_mut::<N>().0;
        for (i, &id) in rows.iter().enumerate() {
            let slot = &mut slots[id as usize];
            for j in 0..N {
                slot[j] += inputs[j][i];
            }
        }
    }

    fn accumulate(
        &self,
        layout: Layout,
        slots: &Slots<'_>,
        len: usize,
        columns: &[usize],
        sums: &mut [W],
    ) -> VortexResult<()> {
        let mut buffers = vec![[W::default(); BLOCK]; self.columns.len()];
        let (mut run, mut remaining) = (0, 0);
        for start in (0..len).step_by(BLOCK) {
            let size = BLOCK.min(len - start);
            for (i, column) in self.columns.iter().enumerate() {
                let (prev, dest) = buffers.split_at_mut(i);
                column.fill(start, &mut dest[0][..size], prev)?;
            }
            let inputs = columns
                .iter()
                .map(|&i| &buffers[i])
                .collect::<SmallVec<[_; 8]>>();
            let width = inputs.len();
            if matches!(layout, Layout::Runs) {
                // The next block can begin part way through the same run.
                let mut offset = 0;
                while offset < size {
                    if remaining == 0 {
                        remaining = slots.counts[run] as usize;
                        run += 1;
                    }
                    let n = remaining.min(size - offset);
                    let slot = &mut sums[(run - 1) * width..run * width];
                    for (sum, values) in slot.iter_mut().zip(&inputs) {
                        *sum += values[offset..offset + n].iter().copied().sum::<W>();
                    }
                    offset += n;
                    remaining -= n;
                }
                continue;
            }
            let rows = &slots.rows[start..start + size];
            // Fixed widths keep the input pointers in registers.
            match *inputs.as_slice() {
                [a] => Self::scatter(rows, &[a], sums),
                [a, b] => Self::scatter(rows, &[a, b], sums),
                [a, b, c] => Self::scatter(rows, &[a, b, c], sums),
                [a, b, c, d] => Self::scatter(rows, &[a, b, c, d], sums),
                [a, b, c, d, e] => Self::scatter(rows, &[a, b, c, d, e], sums),
                [a, b, c, d, e, f] => Self::scatter(rows, &[a, b, c, d, e, f], sums),
                [a, b, c, d, e, f, g] => Self::scatter(rows, &[a, b, c, d, e, f, g], sums),
                [a, b, c, d, e, f, g, h] => Self::scatter(rows, &[a, b, c, d, e, f, g, h], sums),
                _ => {
                    for (i, &id) in rows.iter().enumerate() {
                        let start = id as usize * width;
                        for (sum, values) in sums[start..start + width].iter_mut().zip(&inputs) {
                            *sum += values[i];
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

impl GroupScratch {
    /// Scalar aggregation is a single run. Retain the ordinary accumulator
    /// for empty inputs, nullable values and arithmetic outside proven bounds.
    pub fn scalar_partials(
        &mut self,
        batch: &ArrayRef,
        requests: &[AggRequest],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let names = group_by_field_names(0, requests.len());
        let slots = Slots {
            rows: &[],
            counts: &[batch.len() as u64],
            active: &[0],
            reorderable_floats: false,
        };
        if !batch.is_empty()
            && let Some(cols) =
                slots.fused(Layout::Runs, batch, requests, &mut self.groups.sums, ctx)?
        {
            return Ok(StructArray::try_new(names, cols, 1, Validity::NonNullable)?.into_array());
        }
        let mut state = crate::kernel::AccumulatorSet::try_new(requests)?;
        state.accumulate_batch(batch, ctx)?;
        state.flush_partials(names)
    }
}

impl AggRequest {
    /// Can the group kernel consume the original columns of this measure?
    /// Nulls and bounds are checked on the selected batch, before adding.
    pub fn supports_fused_sum(&self) -> bool {
        fn supported(expr: &BoundExpression) -> bool {
            expr.children()
                .first()
                .is_some_and(BoundExpression::is_root)
                && expr.top_field_ordinal().is_some()
                || expr.is::<Literal>() && expr.dtype().is_decimal()
                || decimal::operator(expr).is_some() && expr.children().iter().all(supported)
        }
        self.input().is_some_and(|expr| {
            (expr.dtype().is_decimal() || expr.dtype().is_signed_int())
                && SlotSum::classify(self, expr.dtype()).is_some()
                && supported(expr)
        })
    }
}

impl Slots<'_> {
    pub(super) fn fused(
        &self,
        layout: Layout,
        batch: &ArrayRef,
        aggs: &[AggRequest],
        sums: &mut Vec<i64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Vec<ArrayRef>>> {
        if matches!(layout, Layout::Indexed) && self.rows.is_empty() {
            return Ok(None);
        }
        let mut outputs = Vec::with_capacity(aggs.len());
        let mut distinct = Vec::new();
        for req in aggs {
            if req.is_row_count() {
                outputs.push(None);
                continue;
            }
            let Some(expr) = req.input() else {
                return Ok(None);
            };
            // A successful fused SUM proves every input in its expression
            // graph is valid. COUNT of that same input is the slot population.
            if req.func().is::<Count>()
                && aggs.iter().any(|sum| {
                    sum.input() == Some(expr) && SlotSum::classify(sum, expr.dtype()).is_some()
                })
            {
                outputs.push(None);
                continue;
            }
            let Some(kind) = SlotSum::classify(req, expr.dtype()) else {
                return Ok(None);
            };
            let out = output_dtype(req)?;
            let decimal = if expr.dtype().is_decimal() {
                let dt = sums::decimal_sum_out_dtype(&out)?;
                if dt.precision() < 19 {
                    return Ok(None);
                }
                Some(dt)
            } else if expr.dtype().is_signed_int() {
                out.as_decimal_opt().copied()
            } else {
                return Ok(None);
            };
            let index = distinct.iter().position(|&e| e == expr).unwrap_or_else(|| {
                distinct.push(expr);
                distinct.len() - 1
            });
            outputs.push(Some((index, kind, decimal)));
        }
        let width = distinct.len();
        if width == 0 || (width == 1 && !distinct[0].dtype().is_decimal()) {
            return Ok(None);
        }
        let mut wide = Vec::new();
        let narrow = Inputs::default().reduce(layout, self, batch, &distinct, sums, ctx)?;
        if !narrow
            && (!distinct.iter().all(|e| e.dtype().is_decimal())
                || !Inputs::<i128>::default()
                    .reduce(layout, self, batch, &distinct, &mut wide, ctx)?)
        {
            return Ok(None);
        }
        let mut cols = Vec::with_capacity(aggs.len());
        for out in outputs {
            cols.push(match out {
                Some((index, kind, Some(dt))) if !narrow => {
                    let values = self.active.iter().map(|&s| wide[s * width + index]);
                    if values
                        .clone()
                        .any(|v| !fits_precision(v, v, dt.precision()))
                    {
                        return Ok(None);
                    }
                    let sum = if matches!(kind, SlotSum::SumV2 { .. }) {
                        DecimalArray::from_iter(values, dt).into_array()
                    } else {
                        DecimalArray::from_option_iter(values.map(Some), dt).into_array()
                    };
                    self.populated(kind, sum)?
                }
                Some((index, kind, decimal)) => {
                    self.export_narrow(kind, |s| sums[s * width + index], decimal)?
                }
                None => PrimitiveArray::from_iter(self.active.iter().map(|&s| self.counts[s]))
                    .into_array(),
            });
        }
        Ok(Some(cols))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::arrays::DictArray;
    use vortex_array::dtype::DecimalDType;
    use vortex_session::VortexSession;

    #[test]
    fn dictionary_and_intermediate_storage_is_bounded_by_blocks() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let dt = DecimalDType::new(15, 0);
        let values = DecimalArray::from_iter([-25i64, 65], dt);
        let codes = PrimitiveArray::from_iter((0..65536u32).map(|i| i % 2));
        let dict = DictArray::try_new(codes.into_array(), values.into_array())?.into_array();
        let col = Column::<i64>::load(dict, &mut ctx)?.unwrap();
        assert_eq!((col.lo, col.hi), (-25, 65));
        assert_eq!(col.values.len(), 2);
        Ok(())
    }
}
