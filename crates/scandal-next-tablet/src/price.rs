//! Price pages: the first byte says raw (0) or run-length coded (1). Known only once read.

use scandal_next::plan::{Codec, Opening, Run, Span, Step};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexExpect;
use vortex_error::vortex_ensure;
use vortex_error::{VortexResult, vortex_bail};

pub enum Page {
    Raw(Vec<f64>),
    /// (run length, value)
    Rle(Vec<(u32, f64)>),
}

pub struct PriceDecoder;

impl PriceDecoder {
    fn parse(b: &[u8]) -> VortexResult<Page> {
        let f = |v: &[u8]| {
            f64::from_le_bytes(
                v.try_into()
                    .unwrap_or_else(|_| unreachable!("fixed-width field")),
            )
        };
        match b.first() {
            Some(0) => Ok(Page::Raw(
                b[1..].as_chunks::<8>().0.iter().map(|v| f(v)).collect(),
            )),
            Some(1) => Ok(Page::Rle(
                b[1..]
                    .as_chunks::<12>()
                    .0
                    .iter()
                    .map(|v| {
                        (
                            u32::from_le_bytes(
                                v[..4]
                                    .try_into()
                                    .unwrap_or_else(|_| unreachable!("fixed-width field")),
                            ),
                            f(&v[4..]),
                        )
                    })
                    .collect(),
            )),
            other => vortex_bail!("bad price page tag {other:?}"),
        }
    }
}

impl Codec for PriceDecoder {
    type Inputs = Span;
    type Opened = Page;

    fn dtype(&self) -> DType {
        DType::Primitive(PType::F64, NonNullable)
    }

    fn open(&self, rows: u32, bytes: &vortex_buffer::ByteBuffer) -> VortexResult<Opening<Self>> {
        let page = Self::parse(bytes)?;
        let (len, weight) = match &page {
            Page::Raw(v) => (v.len() as u64, std::mem::size_of_val(v.as_slice())),
            Page::Rle(r) => (
                r.iter().map(|(n, _)| u64::from(*n)).sum(),
                std::mem::size_of_val(r.as_slice()),
            ),
        };
        vortex_ensure!(len == u64::from(rows), "wrong price page length");
        Ok(Step::Ready(page, weight))
    }

    fn decode(&self, run: Run<'_, Page>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = Vec::new();
        for piece in run.iter() {
            match piece.opened {
                Page::Raw(v) => {
                    for (k, row) in piece.rows.clone().enumerate() {
                        if piece.mask.value(k) {
                            out.push(v[usize::try_from(row)?]);
                        }
                    }
                }
                Page::Rle(runs) => {
                    let mut start = 0u64;
                    let mut at = runs.iter();
                    let mut cur = at.next();
                    for (k, row) in piece.rows.clone().enumerate() {
                        while let Some((n, _)) = cur
                            && start + u64::from(*n) <= row
                        {
                            start += u64::from(*n);
                            cur = at.next();
                        }
                        if piece.mask.value(k) {
                            out.push(cur.vortex_expect("row inside page").1);
                        }
                    }
                }
            }
        }
        Ok(PrimitiveArray::from_iter(out).into_array())
    }
}
