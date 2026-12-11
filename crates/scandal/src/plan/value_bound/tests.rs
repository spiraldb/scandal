//! Differential tests for [`ValueBound`] against a brute-force oracle.

use vortex_array::aggregate_fn::{Accumulator, AggregateFnVTable, DynAccumulator};
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use super::{ValueBound, ValueBoundOptions};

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

/// Null ratios in per-mille: all-null, near-all-null, half, near-no-null, no-null.
const NULL_PER_MILLE: [u64; 5] = [1000, 999, 500, 1, 0];

/// Random `len`-row column with roughly `null_per_mille / 1000` nulls.
fn column<T>(
    rng: &mut Rng,
    len: usize,
    null_per_mille: u64,
    mut value: impl FnMut(&mut Rng) -> T,
) -> Vec<Option<T>> {
    (0..len)
        .map(|_| (rng.below(1000) >= null_per_mille).then(|| value(rng)))
        .collect()
}

/// Oracle: min/max of the non-null, non-NaN values under `cmp`, `None` if there are none.
fn oracle<T: Clone>(
    values: &[Option<T>],
    keep: impl Fn(&T) -> bool,
    upper: bool,
    cmp: impl Fn(&T, &T) -> std::cmp::Ordering,
) -> Option<T> {
    let kept = values.iter().flatten().filter(|v| keep(v)).cloned();
    if upper {
        kept.max_by(&cmp)
    } else {
        kept.min_by(&cmp)
    }
}

/// Splits `len` rows into random contiguous chunk boundaries (empty chunks included).
fn chunk_bounds(rng: &mut Rng, len: usize) -> Vec<(usize, usize)> {
    let mut bounds = Vec::new();
    let mut start = 0;
    loop {
        let take = usize::try_from(rng.below(40)).unwrap_or(0).min(len - start);
        bounds.push((start, start + take));
        start += take;
        if start == len {
            return bounds;
        }
    }
}

/// Accumulates each chunk in its own accumulator and merges the flushed partials.
fn run_chunked(chunks: &[ArrayRef], upper: bool, session: &VortexSession) -> VortexResult<Scalar> {
    let dtype = chunks[0].dtype().clone();
    let options = ValueBoundOptions { upper };
    let mut merged = Accumulator::try_new(ValueBound, options, dtype.clone())?;
    let mut ctx = session.create_execution_ctx();
    for chunk in chunks {
        let mut acc = Accumulator::try_new(ValueBound, options, dtype.clone())?;
        acc.accumulate(chunk, &mut ctx)?;
        merged.combine_partials(&acc.flush()?)?;
    }
    merged.finish()
}

/// Runs whole and chunked accumulation in both directions, checking each against `expected`.
fn check<T: std::fmt::Debug>(
    values: &[Option<T>],
    rng: &mut Rng,
    build: impl Fn(&[Option<T>]) -> ArrayRef,
    expected: impl Fn(bool) -> Scalar,
    session: &VortexSession,
) -> VortexResult<()> {
    let bounds = chunk_bounds(rng, values.len());
    let chunks: Vec<ArrayRef> = bounds.iter().map(|&(s, e)| build(&values[s..e])).collect();
    for upper in [false, true] {
        let want = expected(upper);
        let whole = run_chunked(&[build(values)], upper, session)?;
        let chunked = run_chunked(&chunks, upper, session)?;
        assert_eq!(whole, want, "whole upper={upper} {values:?}");
        assert_eq!(chunked, want, "chunked {bounds:?} upper={upper} {values:?}");
    }
    Ok(())
}

#[test]
fn matches_oracle_for_i64_f64_and_utf8_across_null_ratios() -> VortexResult<()> {
    let session = VortexSession::empty();
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for &nulls in &NULL_PER_MILLE {
        for len in [1usize, 7, 300] {
            let ints = column(&mut rng, len, nulls, |r| {
                i64::try_from(r.below(1 << 40)).unwrap_or(0) - (1 << 39)
            });
            let i64_dtype = PrimitiveArray::from_option_iter([Some(0i64)])
                .into_array()
                .dtype()
                .as_nullable();
            check(
                &ints,
                &mut rng,
                |v| PrimitiveArray::from_option_iter(v.iter().copied()).into_array(),
                |upper| match oracle(&ints, |_| true, upper, i64::cmp) {
                    Some(b) => Scalar::from(b).into_nullable(),
                    None => Scalar::null(i64_dtype.clone()),
                },
                &session,
            )?;

            // Floats salted with NaN and both signed zeros.
            let floats = column(&mut rng, len, nulls, |r| match r.below(6) {
                0 => f64::NAN,
                1 => 0.0,
                2 => -0.0,
                _ => (r.below(2000) as f64 - 1000.0) / 7.0,
            });
            let f64_dtype = PrimitiveArray::from_option_iter([Some(0f64)])
                .into_array()
                .dtype()
                .as_nullable();
            check(
                &floats,
                &mut rng,
                |v| PrimitiveArray::from_option_iter(v.iter().copied()).into_array(),
                |upper| match oracle(&floats, |f| !f.is_nan(), upper, f64::total_cmp) {
                    // The engine compares by value, so `-0.0` and `+0.0` are equal there.
                    Some(b) => Scalar::from(b).into_nullable(),
                    None => Scalar::null(f64_dtype.clone()),
                },
                &session,
            )?;

            let strings = column(&mut rng, len, nulls, |r| {
                let n = usize::try_from(r.below(6)).unwrap_or(0);
                (0..n)
                    .map(|_| char::from(b'a' + (r.below(4) as u8)))
                    .collect::<String>()
            });
            let utf8 = |v: &[Option<String>]| {
                VarBinViewArray::from_iter_nullable_str(v.iter().map(|s| s.as_deref())).into_array()
            };
            let utf8_dtype = utf8(&[]).dtype().as_nullable();
            check(
                &strings,
                &mut rng,
                utf8,
                |upper| match oracle(&strings, |_| true, upper, String::cmp) {
                    Some(b) => Scalar::from(b.as_str()).into_nullable(),
                    None => Scalar::null(utf8_dtype.clone()),
                },
                &session,
            )?;
        }
    }
    Ok(())
}

#[test]
fn options_round_trip_through_serialization() -> VortexResult<()> {
    let session = VortexSession::empty();
    for upper in [false, true] {
        let options = ValueBoundOptions { upper };
        let bytes = ValueBound.serialize(&options)?.unwrap_or_default();
        assert_eq!(ValueBound.deserialize(&bytes, &session)?, options);
        assert_eq!(options.to_string(), format!("upper={upper}"));
    }
    assert!(ValueBound.deserialize(&[2], &session).is_err());
    assert!(ValueBound.deserialize(&[], &session).is_err());
    Ok(())
}
