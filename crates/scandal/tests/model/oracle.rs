//! Scalar reference. No engine types, expression evaluator or masks.
use super::{Case, Check, Control, Direction, Finding, Kind, Output, Predicate, Row};

pub(super) fn evaluate(predicate: &Predicate, row: &Row) -> Option<bool> {
    let score = row.score;
    match predicate {
        Predicate::Less(x) => score.map(|s| s < *x),
        Predicate::PayloadLess(x) => row.payload.map(|v| v < *x),
        Predicate::AtLeast(x) => score.map(|s| s >= *x),
        Predicate::IsNull => Some(score.is_none()),
        Predicate::And(a, b) => match (evaluate(a, row), evaluate(b, row)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        Predicate::Or(a, b) => match (evaluate(a, row), evaluate(b, row)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
    }
}

pub fn eligible(c: &Case) -> Vec<Output> {
    let mut rows = Vec::new();
    for (i, row) in (0_u32..).zip(&c.rows) {
        if i >= c.schedule.tighten.unwrap_or_default()
            && !c.deletes.contains(&(i as usize))
            && evaluate(&c.predicate, row) == Some(true)
        {
            rows.push(Output {
                ordinal: c.ordinal.then_some(i),
                payload: row.payload,
            });
        }
    }
    if c.direction == Direction::Reverse {
        rows.reverse();
    }
    rows
}

pub fn check(c: &Case, actual: &[Output], cancelled: bool) -> Check<()> {
    compare(c, actual, cancelled, true)
}

pub fn prefix(c: &Case, actual: &[Output]) -> Check<()> {
    compare(c, actual, false, false)
}

fn compare(c: &Case, actual: &[Output], cancelled: bool, complete: bool) -> Check<()> {
    let mut allowed = eligible(c);
    // The cancellation contract stops before any input can complete.
    let required = if cancelled {
        0
    } else {
        allowed.len().min(c.limit.unwrap_or(usize::MAX))
    };
    let mismatch = |reason| Finding::new(Kind::Answer, reason);
    if actual.len() > required || (complete && actual.len() != required) {
        return Err(mismatch(format!(
            "length expected {required}, observed {}",
            actual.len()
        )));
    }
    if complete && c.control == Control::WrongPayload {
        if actual.is_empty() || c.direction == Direction::Unordered {
            return Err(Finding::new(
                Kind::Harness,
                "expected payload control requires ordered output",
            ));
        }
        let Some(row) = allowed.first_mut() else {
            return Err(Finding::new(
                Kind::Harness,
                "payload control has no witness",
            ));
        };
        row.payload = Some(row.payload.map_or(0, |x| x.wrapping_add(1)));
    }
    if c.direction == Direction::Unordered {
        // Remove a single occurrence. Even with LIMIT, an emitted duplicate
        // must be backed by a second eligible input.
        for (i, row) in actual.iter().enumerate() {
            let Some(index) = allowed.iter().position(|r| r == row) else {
                return Err(mismatch(format!("unexpected occurrence at {i}: {row:?}")));
            };
            allowed.swap_remove(index);
        }
    } else {
        for (i, (wanted, got)) in allowed.iter().zip(actual).enumerate() {
            if wanted != got {
                return Err(mismatch(format!(
                    "row {i}: expected {wanted:?}, observed {got:?}"
                )));
            }
        }
    }
    Ok(())
}
