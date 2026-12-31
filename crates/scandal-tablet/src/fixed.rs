//! Fixed-width little-endian columns, which can be cut anywhere.

use std::marker::PhantomData;

use scandal::plan::{Codec, ColumnPlan, Cuts, Opening, Run, Span, Step};
use std::sync::Arc;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, NativePType, Nullability::NonNullable};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_error::vortex_ensure;

pub struct Fixed<T>(PhantomData<fn() -> T>);

impl<T: Le> Fixed<T> {
    pub fn column(rows: u64, data: Span) -> VortexResult<ColumnPlan> {
        vortex_ensure!(
            usize::try_from(rows)?.checked_mul(T::WIDTH) == Some(data.len as usize),
            "wrong fixed column length"
        );
        Ok(ColumnPlan::leaf(
            rows,
            Arc::new(Self(PhantomData)).leaf(0, data),
        ))
    }
}

pub trait Le: NativePType {
    const WIDTH: usize;
    fn read(b: &[u8]) -> Self;
}
impl Le for i64 {
    const WIDTH: usize = 8;
    fn read(b: &[u8]) -> Self {
        i64::from_le_bytes(
            b.try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        )
    }
}
impl Le for u16 {
    const WIDTH: usize = 2;
    fn read(b: &[u8]) -> Self {
        u16::from_le_bytes(
            b.try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        )
    }
}
impl Le for u32 {
    const WIDTH: usize = 4;
    fn read(b: &[u8]) -> Self {
        u32::from_le_bytes(
            b.try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        )
    }
}
impl Le for i32 {
    const WIDTH: usize = 4;
    fn read(b: &[u8]) -> Self {
        i32::from_le_bytes(
            b.try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        )
    }
}

impl<T: Le> Codec for Fixed<T> {
    type Inputs = Span;
    type Opened = ByteBuffer;

    fn dtype(&self) -> DType {
        DType::Primitive(T::PTYPE, NonNullable)
    }

    fn open(&self, _: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(bytes.clone(), 0))
    }

    fn cuts(&self, _: u32, _: Option<&ByteBuffer>) -> Cuts {
        Cuts::Anywhere
    }

    fn decode(&self, run: Run<'_, ByteBuffer>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = ctx.allocator().with_capacity(run.selected());
        for piece in run.iter() {
            for (k, row) in piece.rows.clone().enumerate() {
                if piece.mask.value(k) {
                    let at = usize::try_from(row)? * T::WIDTH;
                    out.push(T::read(&piece.opened[at..at + T::WIDTH]));
                }
            }
        }
        Ok(PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array())
    }
}
