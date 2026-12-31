//! Predicates operate on physical values. Definition levels map the input
//! selection to present values and the resulting bits back to logical rows.
use super::{PageValues, ParquetPage};
use crate::chunk::uses_dictionary;
use crate::pages::compare::compare_plain;
use crate::pages::{HybridRleDecoder, PageValidity};
use parquet::basic::Encoding;
use scandal::plan::{CompareOperator, FloatOrder};
use scandal::session::register_index_page;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::filter::FilterArraySlotsExt;
use vortex_array::arrays::scalar_fn::{ExactScalarFn, ScalarFnArrayExt, ScalarFnArrayView};
use vortex_array::arrays::{Bool, BoolArray, Dict, Filter, ScalarFn};
use vortex_array::dtype::{DType, NativePType, Nullability, PType};
use vortex_array::kernel::ExecuteParentKernel;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar_fn::ScalarFnVTable;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ArrayVTable, ArrayView, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_functions::between::{Between, BetweenExecuteAdaptor, BetweenKernel, BetweenOptions};
use vortex_mask::Mask;
use vortex_session::VortexSession;

pub(super) fn register(session: &VortexSession) {
    register_index_page(session, ParquetPage.id());
    let kernels = session.kernels();
    kernels.register_execute_parent_kernel(Dict.id(), ParquetPage, Codes);
    kernels.register_execute_parent_kernel(Dict.id(), Filter, Codes);
    kernels.register_execute_parent_kernel(Compare.id(), ParquetPage, Comparison);
    kernels.register_execute_parent_kernel(Compare.id(), Filter, Comparison);
    kernels.register_execute_parent_kernel(
        Between.id(),
        ParquetPage,
        BetweenExecuteAdaptor(ParquetPage),
    );
}

#[cfg(test)]
thread_local! {
    pub(super) static CODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static PLAIN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug)]
struct Codes;

impl ExecuteParentKernel<ParquetPage> for Codes {
    type Parent = Dict;

    fn execute_parent(
        &self,
        array: ArrayView<'_, ParquetPage>,
        parent: ArrayView<'_, Dict>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if child_idx != 0 {
            return Ok(None);
        }
        Self::lookup(array, &Mask::AllTrue(array.len()), parent.values(), ctx)
    }
}

impl ExecuteParentKernel<Filter> for Codes {
    type Parent = Dict;

    fn execute_parent(
        &self,
        array: ArrayView<'_, Filter>,
        parent: ArrayView<'_, Dict>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if child_idx != 0 {
            return Ok(None);
        }
        let Some(page) = array.child().as_opt::<ParquetPage>() else {
            return Ok(None);
        };
        Self::lookup(page, array.data().filter_mask(), parent.values(), ctx)
    }
}

impl Codes {
    fn lookup(
        array: ArrayView<'_, ParquetPage>,
        rows: &Mask,
        values: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if !uses_dictionary(array.data().encoding) || values.dtype().is_nullable() {
            return Ok(None);
        }
        let Some(entries) = values.as_opt::<Bool>() else {
            return Ok(None);
        };
        let page = array.data().values(array.len())?;
        let (start, present) = page.present();
        // Compress the selection by presence for the stream, and presence
        // by the selection for the result. Both have the same set bit count.
        let selected = compact(rows, &present, ctx)?;
        let valid = compact(&present, rows, ctx)?;
        let hits = if selected.true_count() == 0 {
            BitBuffer::empty()
        } else {
            let selection = if start == 0 {
                selected
            } else {
                let mut bits = BitBufferMut::with_capacity(start + selected.len());
                bits.append_n(false, start);
                bits.append_buffer(&selected.into_bit_buffer());
                Mask::from_buffer(bits.freeze())
            };
            #[cfg(test)]
            CODES.set(CODES.get() + selection.true_count());
            HybridRleDecoder::filter_codes(
                &page.bytes,
                &selection,
                entries.bit_buffer_view(),
                ctx.allocator(),
            )?
        };
        page.result(hits, valid, array.dtype().nullability(), ctx)
            .map(Some)
    }
}

fn compact(bits: &Mask, rows: &Mask, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
    if rows.all_true() {
        return Ok(bits.clone());
    }
    if bits.all_true() || bits.all_false() || rows.all_false() {
        return Ok(Mask::new(rows.true_count(), bits.all_true()));
    }
    Ok(Mask::from_buffer(
        BoolArray::from(bits.to_bit_buffer())
            .into_array()
            .filter(rows.clone())?
            .execute::<BoolArray>(ctx)?
            .into_bit_buffer(),
    ))
}

impl PageValues {
    fn present(&self) -> (usize, Mask) {
        match &self.validity {
            PageValidity::Nullable { valid, .. } => (
                valid.count_range(0, self.rows.start),
                Mask::from_buffer(valid.slice(self.rows.clone())),
            ),
            _ => (self.rows.start, Mask::AllTrue(self.rows.len())),
        }
    }

    fn check_required(&self, present: &Mask, column: Nullability) -> VortexResult<()> {
        vortex_ensure!(
            column == Nullability::Nullable || present.all_true(),
            "Null in required Parquet page"
        );
        Ok(())
    }

    fn result(
        &self,
        hits: BitBuffer,
        present: Mask,
        nullable: Nullability,
        ctx: &ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if present.all_true() {
            return Ok(BoolArray::new(hits, Validity::from(nullable)).into_array());
        }
        self.check_required(&present, nullable)?;
        let spread = present.intersect_by_rank(&Mask::from_buffer(hits));
        let owned = |bits: Mask| {
            BitBufferMut::copy_from_in(&bits.into_bit_buffer(), ctx.allocator().clone()).freeze()
        };
        Ok(BoolArray::new(owned(spread), Validity::from(owned(present))).into_array())
    }
}

#[derive(Debug)]
struct Comparison;

impl ExecuteParentKernel<ParquetPage> for Comparison {
    type Parent = ExactScalarFn<Compare>;

    fn execute_parent(
        &self,
        page: ArrayView<'_, ParquetPage>,
        parent: ScalarFnArrayView<'_, Compare>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        Self::evaluate(page, parent, child_idx, ctx)
    }
}

impl ExecuteParentKernel<Filter> for Comparison {
    type Parent = ExactScalarFn<Compare>;

    fn execute_parent(
        &self,
        array: ArrayView<'_, Filter>,
        parent: ScalarFnArrayView<'_, Compare>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(page) = array.child().as_opt::<ParquetPage>() else {
            return Ok(None);
        };
        // The test reads the whole page. An unselected null in a required
        // column is not an error.
        if !page.dtype().is_nullable() && !page.data().validity.is_all_present() {
            return Ok(None);
        }
        // Compact the result bits instead of copying the selected integers.
        Self::evaluate(page, parent, child_idx, ctx)?
            .map(|hits| hits.filter(array.data().filter_mask().clone()))
            .transpose()
    }
}

impl Comparison {
    fn evaluate(
        page: ArrayView<'_, ParquetPage>,
        parent: ScalarFnArrayView<'_, Compare>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(expr) = parent.as_opt::<ScalarFn>() else {
            return Ok(None);
        };
        let op = parent.options.operator();
        let bound = if child_idx == 0 {
            (op, expr.get_child(1))
        } else {
            (op.swap(), expr.get_child(0))
        };
        ParquetPage::compare(
            page,
            bound,
            None,
            parent.options.compare_mode().float_order(),
            ctx,
        )
    }
}

impl BetweenKernel for ParquetPage {
    fn between(
        array: ArrayView<'_, Self>,
        lower: &ArrayRef,
        upper: &ArrayRef,
        options: &BetweenOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        Self::compare(
            array,
            (options.lower_strict.to_operator().swap(), lower),
            Some((options.upper_strict.to_operator(), upper)),
            FloatOrder::TotalOrder,
            ctx,
        )
    }
}

type Bound<'a> = (CompareOperator, &'a ArrayRef);

impl ParquetPage {
    fn compare(
        array: ArrayView<'_, Self>,
        first: Bound<'_>,
        second: Option<Bound<'_>>,
        order: FloatOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if array.data().encoding != Encoding::PLAIN {
            return Ok(None);
        }
        let DType::Primitive(ptype, _) = array.dtype() else {
            return Ok(None);
        };
        let page = array.data().values(array.len())?;
        match ptype {
            PType::I8 | PType::I16 | PType::U8 | PType::U16 | PType::I32 => {
                page.test::<i32>(array.dtype(), first, second, order, ctx)
            }
            PType::U32 => page.test::<u32>(array.dtype(), first, second, order, ctx),
            PType::I64 => page.test::<i64>(array.dtype(), first, second, order, ctx),
            PType::U64 => page.test::<u64>(array.dtype(), first, second, order, ctx),
            PType::F32 => page.test::<f32>(array.dtype(), first, second, order, ctx),
            PType::F64 => page.test::<f64>(array.dtype(), first, second, order, ctx),
            _ => Ok(None),
        }
    }
}

impl PageValues {
    fn test<T: NativePType>(
        &self,
        dtype: &DType,
        first: Bound<'_>,
        second: Option<Bound<'_>>,
        order: FloatOrder,
        ctx: &ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let literal = |(op, a): Bound<'_>| {
            if !a.dtype().eq_ignore_nullability(dtype) {
                return None;
            }
            let value = a
                .as_constant()?
                .as_primitive_opt()?
                .pvalue()?
                .cast::<T>()
                .ok()?;
            Some((op, value))
        };
        let nullable = dtype.is_nullable()
            || first.1.dtype().is_nullable()
            || second.is_some_and(|(_, a)| a.dtype().is_nullable());
        let Some(first) = literal(first) else {
            return Ok(None);
        };
        let second = if let Some(bound) = second {
            let Some(value) = literal(bound) else {
                return Ok(None);
            };
            Some(value)
        } else {
            None
        };
        let width = size_of::<T>();
        self.check_width(width)?;
        let (start, present) = self.present();
        // A nullable literal widens the result, not the column.
        self.check_required(&present, dtype.nullability())?;
        let end = start + present.true_count();
        let bytes = &self.bytes[start * width..end * width];
        // A narrow integer still occupies an INT32. Check its declared
        // range without allocating a second, narrowed copy of the page.
        let limits = match dtype {
            DType::Primitive(PType::I8, _) => Some((-128, 127)),
            DType::Primitive(PType::U8, _) => Some((0, 255)),
            DType::Primitive(PType::I16, _) => Some((-32768, 32767)),
            DType::Primitive(PType::U16, _) => Some((0, 65535)),
            _ => None,
        };
        if let Some((lo, hi)) = limits {
            let mut fits = true;
            for &chunk in bytes.as_chunks::<4>().0 {
                fits &= (lo..=hi).contains(&i32::from_le_bytes(chunk));
            }
            if !fits {
                // The ordinary decoder checks only the selected values.
                return Ok(None);
            }
        }
        #[cfg(test)]
        PLAIN.set(PLAIN.get() + end - start);
        let hits = compare_plain(bytes, first, second, order, ctx.allocator())?;
        self.result(hits, present, nullable.into(), ctx).map(Some)
    }
}
