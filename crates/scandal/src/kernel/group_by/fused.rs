//! Exact sums share a batch expression graph. Vortex requires canonical
//! decimal widths, so keep unscaled values in small native blocks until
//! the partial is exported. The index and sums span all blocks.
use super::sums::SlotSum;
use super::*;
use crate::kernel::decimal;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::DecimalType;
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_buffer::Buffer;

mod ordered;
pub(super) use ordered::ordered_sum;

const BLOCK: usize = 512;

pub(super) enum Layout {
    Indexed,
    Runs,
}

enum Source {
    Values,
    Codes(PrimitiveArray),
    Literal,
    Binary { op: NumericOperator, left: usize, right: usize, small: bool },
}

struct Column {
    values: Buffer<i64>,
    lo: i64,
    hi: i64,
    source: Source,
}

impl Column {
    fn load(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<Self>> {
        let (array, source) = if let Some(dict) = array.as_opt::<Dict>() {
            let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            if !codes.all_valid(ctx)? { return Ok(None); }
            (dict.values().clone(), Source::Codes(codes))
        } else {
            (array, Source::Values)
        };
        let values = if array.dtype().is_signed_int() {
            let a = array.execute::<PrimitiveArray>(ctx)?;
            if !a.all_valid(ctx)? { return Ok(None); }
            match a.ptype() {
                PType::I64 => a.to_buffer::<i64>(),
                _ => match_each_integer_ptype!(a.ptype(), |T| {
                    a.as_slice::<T>().iter().map(|&x| x as i64).collect()
                }),
            }
        } else {
            let a = array.execute::<DecimalArray>(ctx)?;
            if !a.all_valid(ctx)? { return Ok(None); }
            match a.values_type() {
                DecimalType::I8 => a.buffer::<i8>().iter().copied().map(i64::from).collect(),
                DecimalType::I16 => a.buffer::<i16>().iter().copied().map(i64::from).collect(),
                DecimalType::I32 => a.buffer::<i32>().iter().copied().map(i64::from).collect(),
                DecimalType::I64 => a.buffer::<i64>(),
                DecimalType::I128 => {
                    let Some(values) = a.buffer::<i128>().iter().map(|&v| i64::try_from(v).ok()).collect()
                        else { return Ok(None) };
                    values
                }
                _ => return Ok(None),
            }
        };
        let Some(&start) = values.first() else { return Ok(None) };
        let (lo, hi) = values.iter().fold((start, start), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        Ok(Some(Self { values, lo, hi, source }))
    }

    fn binary(&self, op: NumericOperator, b: &Self, precision: u8, left: usize, right: usize) -> Option<Self> {
        let (x, y) = (i128::from(self.lo), i128::from(self.hi));
        let (u, v) = (i128::from(b.lo), i128::from(b.hi));
        let (lo, hi) = match op {
            NumericOperator::Add => (x + u, y + v),
            NumericOperator::Sub => (x - v, y - u),
            NumericOperator::Mul => {
                let products = [x * u, x * v, y * u, y * v];
                (*products.iter().min()?, *products.iter().max()?)
            }
            _ => return None,
        };
        // Precision 39 is the host's lossless i128 carrier. Once the
        // result fits i64, only precisions below 19 can still reject it.
        if precision < 19 {
            let limit = 10i128.pow(u32::from(precision));
            if lo <= -limit || hi >= limit { return None; }
        }
        let (lo, hi) = (i64::try_from(lo).ok()?, i64::try_from(hi).ok()?);
        let small = [self.lo, self.hi, b.lo, b.hi, lo, hi].iter().all(|&v| i32::try_from(v).is_ok());
        let source = Source::Binary { op, left, right, small };
        Some(Self { values: Buffer::empty(), lo, hi, source })
    }

    fn fill(&self, start: usize, out: &mut [i64], inputs: &[[i64; BLOCK]]) -> VortexResult<()> {
        let rows = start..start + out.len();
        match &self.source {
            Source::Values => out.copy_from_slice(&self.values[rows]),
            Source::Literal => out.fill(self.lo),
            Source::Codes(codes) => match_each_integer_ptype!(codes.ptype(), |T| {
                for (value, &code) in out.iter_mut().zip(&codes.as_slice::<T>()[rows]) {
                    *value = *self.values.get(code as usize)
                        .ok_or_else(|| vortex_err!("dictionary code outside values"))?;
                }
            }),
            Source::Binary { op, left, right, small } => {
                let (a, b) = (&inputs[*left], &inputs[*right]);
                match (op, small) {
                    (NumericOperator::Add, true) => for i in 0..out.len() { out[i] = i64::from(a[i] as i32 + b[i] as i32); },
                    (NumericOperator::Sub, true) => for i in 0..out.len() { out[i] = i64::from(a[i] as i32 - b[i] as i32); },
                    (NumericOperator::Mul, true) => for i in 0..out.len() { out[i] = i64::from(a[i] as i32 * b[i] as i32); },
                    (NumericOperator::Add, false) => for i in 0..out.len() { out[i] = a[i] + b[i]; },
                    (NumericOperator::Sub, false) => for i in 0..out.len() { out[i] = a[i] - b[i]; },
                    (NumericOperator::Mul, false) => for i in 0..out.len() { out[i] = a[i] * b[i]; },
                    _ => unreachable!(),
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Inputs {
    indices: FxHashMap<BoundExpression, usize>,
    columns: Vec<Column>,
}

impl Inputs {
    fn bind(&mut self, batch: &ArrayRef, expr: &BoundExpression, ctx: &mut ExecutionCtx)
        -> VortexResult<Option<usize>>
    {
        if let Some(&index) = self.indices.get(expr) { return Ok(Some(index)); }
        let result = if let Some(op) = decimal::operator(expr) {
            let Some(a) = self.bind(batch, expr.child(0), ctx)? else { return Ok(None) };
            let Some(b) = self.bind(batch, expr.child(1), ctx)? else { return Ok(None) };
            let precision = expr.dtype().as_decimal_opt().unwrap().precision();
            self.columns[a].binary(op, &self.columns[b], precision, a, b)
        } else if let Some(lit) = expr.as_opt::<Literal>() && expr.dtype().is_decimal() {
            lit.as_decimal().decimal_value().and_then(|v| v.cast::<i64>())
                .map(|v| Column { values: Buffer::empty(), lo: v, hi: v, source: Source::Literal })
        } else if expr.is_root() || expr.pure_field_path().is_some() {
            Column::load(eval_expr_preserving_encoding(batch, expr)?, ctx)?
        } else {
            return Ok(None);
        };
        let Some(column) = result else { return Ok(None) };
        let index = self.columns.len();
        self.columns.push(column);
        self.indices.insert(expr.clone(), index);
        Ok(Some(index))
    }

    fn scatter<const N: usize>(rows: &[u32], inputs: &[&[i64; BLOCK]], sums: &mut [i64]) {
        let inputs: &[&[i64; BLOCK]; N] = inputs.try_into().unwrap();
        let slots = sums.as_chunks_mut::<N>().0;
        for (i, &id) in rows.iter().enumerate() {
            let slot = &mut slots[id as usize];
            for j in 0..N {
                slot[j] += inputs[j][i];
            }
        }
    }

    fn accumulate(
        &self, layout: Layout, slots: &Slots<'_>, len: usize, columns: &[usize], sums: &mut [i64],
    ) -> VortexResult<()> {
        let mut buffers = vec![[0; BLOCK]; self.columns.len()];
        let (mut run, mut remaining) = (0, 0);
        for start in (0..len).step_by(BLOCK) {
            let size = BLOCK.min(len - start);
            for (i, column) in self.columns.iter().enumerate() {
                let (prev, dest) = buffers.split_at_mut(i);
                column.fill(start, &mut dest[0][..size], prev)?;
            }
            let inputs = columns.iter().map(|&i| &buffers[i]).collect::<SmallVec<[_; 8]>>();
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
                        *sum += values[offset..offset + n].iter().sum::<i64>();
                    }
                    offset += n;
                    remaining -= n;
                }
                continue;
            }
            let rows = &slots.rows[start..start + size];
            // Fixed widths keep the input pointers in registers.
            match width {
                1 => Self::scatter::<1>(rows, &inputs, sums),
                2 => Self::scatter::<2>(rows, &inputs, sums),
                3 => Self::scatter::<3>(rows, &inputs, sums),
                4 => Self::scatter::<4>(rows, &inputs, sums),
                5 => Self::scatter::<5>(rows, &inputs, sums),
                6 => Self::scatter::<6>(rows, &inputs, sums),
                7 => Self::scatter::<7>(rows, &inputs, sums),
                8 => Self::scatter::<8>(rows, &inputs, sums),
                _ => for (i, &id) in rows.iter().enumerate() {
                    let start = id as usize * width;
                    for (sum, values) in sums[start..start + width].iter_mut().zip(&inputs) {
                        *sum += values[i];
                    }
                },
            }
        }
        Ok(())
    }
}

impl GroupScratch {
    /// Scalar aggregation is a single run. Retain the ordinary accumulator
    /// for empty inputs, nullable values and arithmetic outside proven bounds.
    pub fn scalar_partials(
        &mut self, batch: &ArrayRef, requests: &[AggRequest], ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let names = group_by_field_names(0, requests.len());
        let slots = Slots {
            rows: &[], counts: &[batch.len() as u64], active: &[0], reorderable_floats: false,
        };
        if !batch.is_empty()
            && let Some(cols) = slots.fused(Layout::Runs, batch, requests, &mut self.groups.sums, ctx)?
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
            expr.children().first().is_some_and(BoundExpression::is_root) && expr.top_field_ordinal().is_some()
                || expr.is::<Literal>() && expr.dtype().is_decimal()
                || decimal::operator(expr).is_some() && expr.children().iter().all(supported)
        }
        self.input().is_some_and(|expr| {
            (expr.dtype().is_decimal() || expr.dtype().is_signed_int())
                && SlotSum::classify(self, expr.dtype()).is_some() && supported(expr)
        })
    }
}

impl Slots<'_> {
    pub(super) fn fused(
        &self, layout: Layout, batch: &ArrayRef, aggs: &[AggRequest], sums: &mut Vec<i64>, ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Vec<ArrayRef>>> {
        if matches!(layout, Layout::Indexed) && self.rows.is_empty() { return Ok(None); }
        let mut outputs = Vec::with_capacity(aggs.len());
        let mut distinct = Vec::new();
        for req in aggs {
            if req.is_row_count() {
                outputs.push(None);
                continue;
            }
            let Some(expr) = req.input() else { return Ok(None) };
            let Some(kind) = SlotSum::classify(req, expr.dtype()) else { return Ok(None) };
            let out = output_dtype(req)?;
            let decimal = if expr.dtype().is_decimal() {
                let Some(dt) = out.as_struct_fields_opt().and_then(|s| s.field("sum"))
                    .and_then(|dt| dt.as_decimal_opt().copied()) else { return Ok(None) };
                if dt.precision() < 19 { return Ok(None); }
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
        let mut inputs = Inputs::default();
        let mut columns = Vec::with_capacity(width);
        let n = i128::from(*self.counts.iter().max().unwrap_or(&0));
        for expr in distinct {
            let Some(index) = inputs.bind(batch, expr, ctx)? else { return Ok(None) };
            let column = &inputs.columns[index];
            if i128::from(column.lo) * n < i128::from(i64::MIN)
                || i128::from(column.hi) * n > i128::from(i64::MAX)
            {
                return Ok(None);
            }
            columns.push(index);
        }
        sums.clear();
        sums.resize(self.counts.len() * width, 0);
        inputs.accumulate(layout, self, batch.len(), &columns, sums)?;
        let mut cols = Vec::with_capacity(aggs.len());
        for out in outputs {
            cols.push(match out {
                Some((index, kind, decimal)) => self.export_narrow(kind, |s| sums[s * width + index], decimal)?,
                None => PrimitiveArray::from_iter(self.active.iter().map(|&s| self.counts[s])).into_array(),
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
        let col = Column::load(dict, &mut ctx)?.unwrap();
        assert_eq!((col.lo, col.hi), (-25, 65));
        assert_eq!(col.values.len(), 2);
        Ok(())
    }
}
