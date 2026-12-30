#![allow(
    clippy::unwrap_used,
    reason = "Fail on any decoder error in a benchmark fixture."
)]
//! Resident pages. Times include output allocation and conversion to a Mask.
use std::fmt::{self, Display};

use divan::Bencher;
use scandal::destination::IndexStream;
use scandal::kernel::dict_filter::eval_codes_mask;
use scandal_parquet::HybridRleDecoder;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::BufferMut;
use vortex_buffer::filter::append_filtered;
use vortex_mask::Mask;
use vortex_session::VortexSession;

const N: usize = 8192;

fn main() {
    divan::main();
}

#[derive(Clone, Copy)]
struct Case {
    width: u8,
    packed: bool,
    percent: u32,
    direct: bool,
    exception: Option<bool>,
}

impl Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = if self.packed { "packed" } else { "runs" };
        let route = if self.direct { "new" } else { "old" };
        match self.exception {
            Some(true) => write!(f, "hit_")?,
            Some(false) => write!(f, "miss_")?,
            None => (),
        }
        write!(f, "{kind}_{}_{}_{route}", self.width, self.percent)
    }
}

fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for width in [1, 4, 8, 12, 17] {
        for packed in [false, true] {
            for percent in [100, 1, 50] {
                for direct in [false, true] {
                    cases.push(Case {
                        width,
                        packed,
                        percent,
                        direct,
                        exception: None,
                    });
                }
            }
        }
    }
    for exception in [Some(true), Some(false)] {
        for direct in [false, true] {
            cases.push(Case {
                width: 8,
                packed: true,
                percent: 100,
                direct,
                exception,
            });
        }
    }
    cases
}

#[divan::bench(args = cases())]
fn codes(bencher: Bencher, case: Case) {
    let mut state = 391_u32;
    let mut next = || {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        state.rotate_right(11)
    };
    let width = usize::from(case.width);
    let mut page = vec![case.width];
    if case.packed {
        // One packed run of 1024 groups.
        page.extend([0x81, 0x10]);
        page.extend((0..N / 8 * width).map(|_| next().to_le_bytes()[0]));
    } else {
        for _ in 0..N / 512 {
            page.extend([0x80, 8]);
            let code = next() % (1 << width);
            page.extend(&code.to_le_bytes()[..width.div_ceil(8)]);
        }
    }
    let selection: Mask = (0..N).map(|_| next() % 100 < case.percent).collect();
    let entries: Mask = (0..1 << width)
        .map(|i| case.exception.map_or(i % 2 == 0, |hit| (i == 131) == hit))
        .collect();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut eval = |direct| {
        if direct {
            let bits =
                HybridRleDecoder.filter_codes(&page, &selection, &entries, ctx.allocator())?;
            return Ok(Mask::from_buffer(bits));
        }
        let mut codes = BufferMut::with_capacity(N);
        HybridRleDecoder::decode_u32_append(&page[1..], case.width, N, None, &mut codes)?;
        if let Mask::Values(v) = &selection {
            let mut out = BufferMut::empty();
            append_filtered(codes.as_slice(), v.selection(), &mut out);
            codes = out;
        }
        let codes = PrimitiveArray::new(codes.freeze(), Validity::NonNullable).into_array();
        eval_codes_mask(&codes, &entries, &mut ctx)
    };
    assert_eq!(eval(true).unwrap(), eval(false).unwrap());
    bencher.bench_local(|| eval(case.direct).unwrap());
}
