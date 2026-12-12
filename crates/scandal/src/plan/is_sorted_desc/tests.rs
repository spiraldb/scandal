//! Differential tests for [`IsSortedDescending`] against a brute-force oracle.

use vortex_array::aggregate_fn::fns::is_sorted::IsSortedOptions;
use vortex_array::aggregate_fn::{Accumulator, DynAccumulator};
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use super::IsSortedDescending;

/// Deterministic xorshift64* so the test needs no RNG dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Oracle: descending with nulls ordered lowest (the mirror of Vortex `IsSorted`), i.e. the
/// reversed sequence is ascending under `Option`'s `None < Some` order.
fn oracle<T: Ord>(values: &[Option<T>], strict: bool) -> bool {
    values
        .windows(2)
        .all(|w| if strict { w[0] > w[1] } else { w[0] >= w[1] })
}

/// Input shapes covering the sortedness and null edge cases.
fn shapes(rng: &mut Rng) -> Vec<Vec<Option<i64>>> {
    let mut out: Vec<Vec<Option<i64>>> = vec![vec![], vec![Some(7)], vec![None], vec![None, None]];
    for _ in 0..200 {
        let len = usize::try_from(rng.below(24)).unwrap_or(0) + 2;
        let domain = [3, 50, 1 << 40][usize::try_from(rng.below(3)).unwrap_or(0)];
        let mut v: Vec<Option<i64>> = (0..len)
            .map(|_| {
                i64::try_from(rng.below(domain))
                    .ok()
                    .map(|x| x - domain_half(domain))
            })
            .collect();
        match rng.below(6) {
            0 => v.sort_by(|a, b| b.cmp(a)),
            1 => v.sort(),
            2 => {
                v.sort_by(|a, b| b.cmp(a));
                v.dedup();
            }
            3 => {
                // Descending values followed by trailing nulls (sorted), or a stray null.
                v.sort_by(|a, b| b.cmp(a));
                let nulls = usize::try_from(rng.below(3)).unwrap_or(0);
                v.extend(std::iter::repeat_n(None, nulls));
                if rng.below(2) == 0 {
                    let at = usize::try_from(rng.below(v.len() as u64)).unwrap_or(0);
                    v[at] = None;
                }
            }
            4 => {
                // Leading null: sorted ascending under IsSorted, never sorted descending.
                v.sort_by(|a, b| b.cmp(a));
                v.dedup();
                v.insert(0, None);
            }
            _ => {}
        }
        out.push(v);
    }
    out
}

fn domain_half(domain: u64) -> i64 {
    i64::try_from(domain / 2).unwrap_or(0)
}

/// Splits `len` rows into random contiguous chunk boundaries (empty chunks included).
fn chunk_bounds(rng: &mut Rng, len: usize) -> Vec<(usize, usize)> {
    let mut bounds = Vec::new();
    let mut start = 0;
    loop {
        let take = usize::try_from(rng.below(5)).unwrap_or(0).min(len - start);
        bounds.push((start, start + take));
        start += take;
        if start == len {
            return bounds;
        }
    }
}

/// Accumulates each chunk in its own accumulator and merges the flushed partials in order.
fn run_chunked(chunks: &[ArrayRef], strict: bool, session: &VortexSession) -> VortexResult<bool> {
    let dtype = chunks[0].dtype().clone();
    let options = IsSortedOptions { strict };
    let mut merged = Accumulator::try_new(IsSortedDescending, options.clone(), dtype.clone())?;
    let mut ctx = session.create_execution_ctx();
    for chunk in chunks {
        let mut acc = Accumulator::try_new(IsSortedDescending, options.clone(), dtype.clone())?;
        acc.accumulate(chunk, &mut ctx)?;
        merged.combine_partials(&acc.flush()?)?;
    }
    let result = merged.finish()?;
    Ok(result.as_bool().value().unwrap_or(false))
}

fn check<T: Ord + Clone + std::fmt::Debug>(
    values: &[Option<T>],
    rng: &mut Rng,
    build: impl Fn(&[Option<T>]) -> ArrayRef,
    session: &VortexSession,
) -> VortexResult<()> {
    let bounds = chunk_bounds(rng, values.len());
    let chunks: Vec<ArrayRef> = bounds.iter().map(|&(s, e)| build(&values[s..e])).collect();
    for strict in [false, true] {
        let expected = oracle(values, strict);
        let whole = run_chunked(&[build(values)], strict, session)?;
        let chunked = run_chunked(&chunks, strict, session)?;
        assert_eq!(whole, expected, "whole strict={strict} {values:?}");
        assert_eq!(
            chunked, expected,
            "chunked {bounds:?} strict={strict} {values:?}"
        );
    }
    Ok(())
}

#[test]
fn matches_oracle_for_i64_and_utf8_across_chunkings() -> VortexResult<()> {
    let session = VortexSession::empty();
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for values in shapes(&mut rng) {
        check(
            &values,
            &mut rng,
            |v| PrimitiveArray::from_option_iter(v.iter().copied()).into_array(),
            &session,
        )?;
        // Zero-padded strings keep the numeric order, so the same shapes exercise utf8.
        let strings: Vec<Option<String>> = values
            .iter()
            .map(|v| v.map(|x| format!("{:020}", x.saturating_add(1 << 41))))
            .collect();
        check(
            &strings,
            &mut rng,
            |v| {
                VarBinViewArray::from_iter_nullable_str(v.iter().map(|s| s.as_deref())).into_array()
            },
            &session,
        )?;
    }
    Ok(())
}
