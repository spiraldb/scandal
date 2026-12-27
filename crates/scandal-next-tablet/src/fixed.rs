//! Fixed-width little-endian columns, which can be cut anywhere.

use std::marker::PhantomData;

use scandal_next_format::{Decoder, Run};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, NativePType, Nullability::NonNullable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;

pub struct Fixed<T>(PhantomData<fn() -> T>);

impl<T> Fixed<T> {
    pub fn new() -> Self {
        Self(PhantomData)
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

impl<T: Le> Decoder for Fixed<T> {
    type Opened = ByteBuffer;

    fn dtype(&self) -> DType {
        DType::Primitive(T::PTYPE, NonNullable)
    }

    fn len(&self, bytes: &ByteBuffer) -> u64 {
        (bytes.len() / T::WIDTH) as u64
    }

    fn decode(&self, run: Run<'_, ByteBuffer>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::new();
        for piece in run.iter() {
            for (k, row) in piece.rows.clone().enumerate() {
                if piece.mask.value(k) {
                    let at = usize::try_from(row)? * T::WIDTH;
                    out.push(T::read(&piece.opened[at..at + T::WIDTH]));
                }
            }
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}
