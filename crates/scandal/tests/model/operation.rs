//! Scalar references for split scans and aggregates. Engine-free like `oracle`.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "validated cases hold at most 1024 rows and 16 keys"
)]
use std::ops::Range;

use super::oracle::{self, Stop, eligible, key_cmp, matching, same_rows};
use super::{
    Aggregate, Case, Check, Finding, Float, Kind, Measure, Operator, Output, Probe, Type, Value,
};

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

/// Table row `i` with its ordinal and the projection.
#[cfg_attr(not(all(feature = "merge", feature = "probe")), allow(dead_code))]
pub fn row(c: &Case, i: usize) -> Output {
    let values = c.projection.iter().map(|&p| c.columns[p].values[i].clone());
    Output {
        ordinal: Some(i as u32),
        values: values.collect(),
    }
}

/// The rows a probe or merge must return, and whether their order counts:
/// - `SortedProbe` emits each live row whose key equals some probe key
///   (or none, for `exclude`) once. Key-ordered output is in sort order,
///   which is physical order since the data is stored sorted.
/// - `RandomProbe` emits every live match of each request, tagged with the
///   request (a prepended `I32`); rows within a request are unordered, so
///   both sides are compared sorted. Without a sorted primary key it uses
///   SQL equality: NaN never matches.
/// - `Merge` (`DuplicateKeyPolicy`) emits the live rows stably sorted by
///   key, ties by run then position (`KeepAll`), or per equal key only the
///   newest run's row (`LastWriteWins`).
#[cfg_attr(not(all(feature = "merge", feature = "probe")), allow(dead_code))]
pub fn keyed(c: &Case, op: &Operator) -> (Vec<Output>, bool) {
    let mut rows = vec![];
    oracle::live(&c.plan, 0, &mut rows);
    let (Operator::Probe { column, order, .. } | Operator::Merge { column, order, .. }) = *op;
    let cell = |i: usize| c.columns[column].values[i].as_ref();
    let (kind, keys) = match op {
        Operator::Probe { kind, keys, .. } => (*kind, keys),
        Operator::Merge { newest, .. } => {
            rows.sort_by(|&a, &b| key_cmp(order, cell(a), cell(b)));
            if *newest {
                // Keys are unique per run, so the last equal row is newest.
                let same = |a: usize, b: usize| key_cmp(order, cell(a), cell(b)).is_eq();
                let next = rows.iter().skip(1).map(Some).chain([None]);
                let kept = rows
                    .iter()
                    .zip(next)
                    .filter(|(a, b)| b.is_none_or(|b| !same(**a, *b)));
                rows = kept.map(|(&a, _)| a).collect();
            }
            return (rows.into_iter().map(|i| row(c, i)).collect(), true);
        }
    };
    let nan_eq = order.nan_eq && kind != (Probe::Keys { primary: false });
    let hit = |i: usize, key: &Value| match (kind, key) {
        (Probe::Rows, Value::I32(id)) => i as i32 == *id,
        _ => key_eq(nan_eq, cell(i), key),
    };
    if let Probe::Sorted { exclude, ordered } = kind {
        let kept = rows
            .into_iter()
            .filter(|&i| keys.iter().any(|k| hit(i, k)) != exclude);
        return (kept.map(|i| row(c, i)).collect(), ordered);
    }
    let mut tagged = vec![];
    for (r, key) in keys.iter().enumerate() {
        for &i in rows.iter().filter(|&&i| hit(i, key)) {
            let mut o = row(c, i);
            o.values.insert(0, Some(Value::I32(r as i32)));
            tagged.push(o);
        }
    }
    tagged.sort();
    (tagged, false)
}

/// A probe or merge answer. A failure may stop early: a prefix in order,
/// a sub-multiset otherwise. A random probe reports a request found
/// exactly when it has a live match; a failure leaves later waves unanswered.
#[cfg_attr(not(all(feature = "merge", feature = "probe")), allow(dead_code))]
pub fn check_keyed(
    c: &Case,
    op: &Operator,
    rows: &[Output],
    found: &[bool],
    stop: Stop,
) -> Check<()> {
    let (expected, ordered) = keyed(c, op);
    if let Operator::Probe {
        kind: Probe::Keys { .. } | Probe::Rows,
        keys,
        ..
    } = op
    {
        let tag = |r: usize| Some(Value::I32(r as i32));
        let wanted: Vec<_> = (0..keys.len())
            .map(|r| expected.iter().any(|o| o.values[0] == tag(r)))
            .collect();
        if found.len() > keys.len()
            || stop == Stop::Finished && found.len() != keys.len()
            || wanted[..found.len()] != *found
        {
            let detail = format!("found bits expected {wanted:?}, observed {found:?}");
            return Err(Finding::new(Kind::Answer, detail));
        }
    }
    let mut view = c.clone();
    view.direction = [super::Direction::Unordered, super::Direction::Forward][usize::from(ordered)];
    same_rows(&view, expected, rows, stop)
}

/// Key equality (`SortOrder::float_eq`): SQL NULL never matches, `-0 = +0`,
/// and NaN matches NaN only under `nan_eq`.
pub fn key_eq(nan_eq: bool, a: Option<&Value>, b: &Value) -> bool {
    match (a, b) {
        (Some(Value::F64(Float(x))), Value::F64(Float(y))) if x.is_nan() || y.is_nan() => {
            nan_eq && x.is_nan() && y.is_nan()
        }
        (Some(Value::F64(Float(x))), Value::F64(Float(y))) => x == y,
        (a, b) => a == Some(b),
    }
}
