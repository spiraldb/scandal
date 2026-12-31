#![allow(
    clippy::unwrap_used,
    reason = "Fail on any decoder error in a benchmark fixture."
)]
//! Resident pages. Times include output allocation and conversion to a Mask.
use std::fmt::{self, Display};

use divan::Bencher;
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
    run: usize,
    mixed: bool,
    percent: u32,
    direct: bool,
    exception: Option<bool>,
}

impl Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match (self.run, self.mixed) {
            (0, _) => "packed".to_owned(),
            (n, true) => format!("mixed{n}"),
            (n, false) => format!("runs{n}"),
        };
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
        for run in [512, 0] {
            for percent in [100, 1, 50] {
                for direct in [false, true] {
                    cases.push(Case {
                        width,
                        run,
                        mixed: false,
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
                run: 0,
                mixed: false,
                percent: 100,
                direct,
                exception,
            });
        }
    }
    // SearchPhrase has a modal width of 13 and mostly single-row runs.
    // Also exercise transitions between those runs and packed groups.
    for run in [1, 8, 16, 32, 64] {
        for direct in [false, true] {
            for mixed in [false, true] {
                cases.push(Case {
                    width: 13,
                    run,
                    mixed,
                    percent: 100,
                    direct,
                    exception: Some(false),
                });
            }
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
    if case.run == 0 {
        // One packed run of 1024 groups.
        page.extend([0x81, 0x10]);
        if width == 12 {
            for _ in 0..N / 2 {
                let pair = (next() % 2526) | ((next() % 2526) << 12);
                page.extend(&pair.to_le_bytes()[..3]);
            }
        } else {
            page.extend((0..N / 8 * width).map(|_| next().to_le_bytes()[0]));
        }
    } else {
        let mut remaining = N;
        while remaining != 0 {
            let n = case.run.min(remaining);
            let mut header = n << 1;
            while header >= 128 {
                page.push(header.to_le_bytes()[0] | 128);
                header >>= 7;
            }
            page.push(header.to_le_bytes()[0]);
            let code = next() % (1 << width);
            page.extend(&code.to_le_bytes()[..width.div_ceil(8)]);
            remaining -= n;
            if case.mixed && remaining >= 8 {
                page.push(3);
                page.extend((0..width).map(|_| next().to_le_bytes()[0]));
                remaining -= 8;
            }
        }
    }
    let selection: Mask = (0..N).map(|_| next() % 100 < case.percent).collect();
    // A non-power-of-two domain leaves unused bit patterns.
    let domain = if width == 12 { 2526 } else { 1 << width };
    let entries: Mask = (0..domain)
        .map(|i| case.exception.map_or(i % 2 == 0, |hit| (i == 131) == hit))
        .collect();
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let mut eval = |direct| {
        if direct {
            let bits = {
                let e = entries.to_bit_buffer();
                HybridRleDecoder::filter_codes(&page, &selection, e.as_view(), ctx.allocator())?
            };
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
