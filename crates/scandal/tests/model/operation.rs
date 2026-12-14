//! Scalar references for split scans and aggregates. Engine-free like `oracle`.
use std::ops::Range;

use super::oracle::{Stop, eligible, matching, same_rows};
use super::{Aggregate, Case, Check, Finding, Float, Kind, Measure, Output, Type, Value};

/// A finalized aggregate value. `None` in an answer slot is SQL NULL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Int(i128),
    Float(Float),
    Text(String),
}

/// The engine's aggregate semantics for each host knob in `Aggregate`:
/// - Nulls never contribute. COUNT(*) counts rows, COUNT(c) non-null values.
/// - vortex `Min`, `Max`, `SumV2` and `Count` with `skip_nans` treat NaN as
///   missing; a skipped NaN still makes a SUM's input non-empty, so an
///   all-NaN sum is 0. Without `skip_nans`, COUNT includes NaN and any NaN
///   poisons SUM, MIN and MAX to NaN (of any payload). Their extrema compare
///   by IEEE order, so `-0.0 == +0.0` and either zero may be returned.
/// - `total_order` float MIN/MAX (`TotalOrderFloatExtremum`) keep every NaN
///   and pick by `f64::total_cmp`, bit-exact: `-NaN < -inf < -0 < +0 < +NaN`.
/// - MIN, MAX and SUM are NULL over no remaining input.
/// - Integer SUM: `Checked` widens i32 to i64 and fails on overflow,
///   `Wrapping` wraps modulo 2^64, `Wide` sums in i128. With at most 1024
///   i32 rows no width can overflow, so all three equal the exact sum.
/// - Float SUM is f64. Generated floats are small multiples of 0.5, so every
///   summation order is exact, `inf + -inf` is NaN in any order, and the sign
///   of a zero sum is not specified.
pub fn fold(c: &Case, a: &Aggregate, measure: Measure, rows: &[usize]) -> Option<Answer> {
    let Some(column) = measure.column() else {
        return Some(Answer::Int(rows.len() as i128));
    };
    let nan = |v: &&Value| matches!(v, Value::F64(Float(x)) if x.is_nan());
    let cells: Vec<&Value> = rows
        .iter()
        .filter_map(|&i| c.columns[column].values[i].as_ref())
        .collect();
    let poisoned = !a.skip_nans && cells.iter().any(nan);
    let numbers: Vec<&Value> = cells.iter().copied().filter(|v| !nan(v)).collect();
    let answer = |v: &Value| match v {
        Value::I32(x) => Answer::Int(i128::from(*x)),
        Value::F64(x) => Answer::Float(*x),
        Value::Utf8(s) => Answer::Text(s.clone()),
    };
    let nan_answer = Some(Answer::Float(Float(f64::NAN)));
    let float = c.columns[column].ty == Type::F64;
    // `Value` orders floats by `total_cmp`.
    let extremes = if float && a.total_order {
        &cells
    } else {
        &numbers
    };
    match measure {
        Measure::CountStar => unreachable!(),
        Measure::Count(_) => {
            let counted = if a.skip_nans {
                numbers.len()
            } else {
                cells.len()
            };
            Some(Answer::Int(counted as i128))
        }
        Measure::Min(_) | Measure::Max(_) if poisoned && !(float && a.total_order) => nan_answer,
        Measure::Min(_) => extremes.iter().min().map(|v| answer(v)),
        Measure::Max(_) => extremes.iter().max().map(|v| answer(v)),
        Measure::Sum(_) if cells.is_empty() => None,
        Measure::Sum(_) if poisoned => nan_answer,
        Measure::Sum(_) if float => Some(Answer::Float(Float(
            numbers
                .iter()
                .map(|v| match v {
                    Value::F64(Float(x)) => *x,
                    _ => unreachable!(),
                })
                .fold(0.0, |a, b| a + b),
        ))),
        Measure::Sum(_) => Some(Answer::Int(
            numbers
                .iter()
                .map(|v| match v {
                    Value::I32(x) => i128::from(*x),
                    _ => unreachable!(),
                })
                .sum(),
        )),
    }
}

pub fn check_aggregate(c: &Case, a: &Aggregate, actual: &[Option<Answer>]) -> Check<()> {
    let rows = matching(c);
    let expected: Vec<_> = a.measures.iter().map(|&m| fold(c, a, m, &rows)).collect();
    // Only total-order extrema are bit-exact; see `fold`.
    let same = |m: &Measure, e: &Option<Answer>, g: &Option<Answer>| match (e, g) {
        (Some(Answer::Float(Float(x))), Some(Answer::Float(Float(y))))
            if !(a.total_order && matches!(m, Measure::Min(_) | Measure::Max(_))) =>
        {
            x.to_bits() == y.to_bits() || (*x == 0.0 && *y == 0.0) || (x.is_nan() && y.is_nan())
        }
        _ => e == g,
    };
    let ok = expected.len() == actual.len()
        && a.measures
            .iter()
            .zip(&expected)
            .zip(actual)
            .all(|((m, e), g)| same(m, e, g));
    if !ok {
        return Err(Finding::new(
            Kind::Answer,
            format!(
                "aggregate {:?}: expected {expected:?}, observed {actual:?}",
                a.measures
            ),
        ));
    }
    Ok(())
}

/// One finished split: its root row range, the splitter's live estimate and
/// the rows it emitted.
pub struct SplitOutput {
    pub range: Range<u64>,
    pub estimate: u64,
    pub rows: Vec<Output>,
    pub stop: Stop,
}

/// Ranges are sorted, disjoint and inside the table. Every eligible row lies
/// in exactly one range, and each split returns exactly the eligible rows of
/// its range in the scan's order. Concatenating the splits in order (reverse
/// order for a reverse scan) therefore reproduces the unsplit answer. A
/// failed split ends the run, so later ranges may go unscanned.
pub fn check_splits(c: &Case, splits: &[SplitOutput]) -> Check<()> {
    let bad = |reason: String| Finding::new(Kind::Answer, reason);
    let n = c.rows() as u64;
    if splits.iter().any(|s| s.range.is_empty() || s.range.end > n)
        || splits.windows(2).any(|p| p[0].range.end > p[1].range.start)
    {
        let ranges: Vec<_> = splits.iter().map(|s| s.range.clone()).collect();
        return Err(bad(format!("split ranges do not tile 0..{n}: {ranges:?}")));
    }
    let all = eligible(c);
    let ordinal = |r: &Output| u64::from(r.ordinal.expect("split cases project ordinals"));
    let finished = splits.iter().all(|s| s.stop == Stop::Finished);
    if finished
        && let Some(lost) = all
            .iter()
            .find(|r| !splits.iter().any(|s| s.range.contains(&ordinal(r))))
    {
        return Err(bad(format!("no split covers eligible row {lost:?}")));
    }
    for (i, split) in splits.iter().enumerate() {
        let allowed: Vec<_> = all
            .iter()
            .filter(|r| split.range.contains(&ordinal(r)))
            .cloned()
            .collect();
        if allowed.len() as u64 > split.estimate {
            return Err(bad(format!(
                "split {i} over {:?} estimated {} live rows, {} are eligible",
                split.range,
                split.estimate,
                allowed.len()
            )));
        }
        same_rows(c, allowed, &split.rows, split.stop).map_err(|f| {
            Finding::new(
                f.kind,
                format!("split {i} over {:?}: {}", split.range, f.detail),
            )
        })?;
    }
    Ok(())
}
