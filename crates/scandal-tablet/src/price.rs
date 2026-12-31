//! Price pages: the first byte says raw (0) or run-length coded (1). Known only once read.

use scandal::plan::{Codec, Opening, Run, Span, Step};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexExpect;
use vortex_error::vortex_ensure;
use vortex_error::{VortexResult, vortex_bail};

pub enum Page {
    Raw(ByteBuffer),
    Rle(ByteBuffer),
}

pub struct PriceDecoder;

fn runs(bytes: &[u8]) -> impl Iterator<Item = (u64, f64)> + '_ {
    bytes.as_chunks::<12>().0.iter().map(|run| {
        let (count, value) = run.split_first_chunk::<4>().vortex_expect("run length");
        (
            u64::from(u32::from_le_bytes(*count)),
            f64::from_le_bytes(*value.first_chunk().vortex_expect("run value")),
        )
    })
}

impl Codec for PriceDecoder {
    type Inputs = Span;
    type Opened = Page;

    fn dtype(&self) -> DType {
        DType::Primitive(PType::F64, NonNullable)
    }

    fn open(&self, rows: u32, bytes: &ByteBuffer) -> VortexResult<Opening<Self>> {
        let (page, len) = match bytes.first() {
            Some(0) => (
                Page::Raw(bytes.slice_unaligned(1..)),
                ((bytes.len() - 1) / 8) as u64,
            ),
            Some(1) => (
                Page::Rle(bytes.slice_unaligned(1..)),
                runs(&bytes[1..]).map(|(n, _)| n).sum(),
            ),
            other => vortex_bail!("bad price page tag {other:?}"),
        };
        vortex_ensure!(len == u64::from(rows), "wrong price page length");
        Ok(Step::Ready(page, 0))
    }

    fn decode(&self, run: Run<'_, Page>, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut out = ctx.allocator().with_capacity(run.selected());
        for piece in run.iter() {
            match piece.opened {
                Page::Raw(bytes) => {
                    let (values, _) = bytes.as_chunks::<8>();
                    for (k, row) in piece.rows.clone().enumerate() {
                        if piece.mask.value(k) {
                            out.push(f64::from_le_bytes(values[usize::try_from(row)?]));
                        }
                    }
                }
                Page::Rle(bytes) => {
                    let mut start = 0u64;
                    let mut at = runs(bytes);
                    let mut cur = at.next();
                    for (k, row) in piece.rows.clone().enumerate() {
                        while let Some((n, _)) = cur
                            && start + n <= row
                        {
                            start += n;
                            cur = at.next();
                        }
                        if piece.mask.value(k) {
                            out.push(cur.vortex_expect("row inside page").1);
                        }
                    }
                }
            }
        }
        Ok(PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array())
    }
}
