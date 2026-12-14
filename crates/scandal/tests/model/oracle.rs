//! Scalar reference. No engine types, expression evaluator or masks.
use std::cmp::Ordering;

use super::{Case, Check, Control, Direction, Finding, Kind, Node, Op, Output, Predicate, Value};

/// The engine's default comparison (vortex `CompareMode` with
/// `FloatOrder::TotalOrder`, which `lt`/`eq`/... use): integers and strings in
/// their natural (byte) order, floats by `f64::total_cmp`. So `-0.0 < +0.0`,
/// `-0.0 != +0.0`, NaN equals NaN and is greater than `+inf`. Zone pruning and
/// dictionary pushdown must agree with this; a difference is an engine bug.
pub fn compare(op: Op, value: &Value, literal: &Value) -> bool {
    let order = value.cmp(literal);
    match op {
        Op::Lt => order == Ordering::Less,
        Op::Le => order != Ordering::Greater,
        Op::Eq => order == Ordering::Equal,
        Op::Ne => order != Ordering::Equal,
        Op::Ge => order != Ordering::Less,
        Op::Gt => order == Ordering::Greater,
    }
}

/// Three-valued logic. `None` is SQL NULL.
pub fn evaluate(predicate: &Predicate, row: &dyn Fn(usize) -> Option<Value>) -> Option<bool> {
    match predicate {
        Predicate::Cmp(c, op, literal) => row(*c).map(|v| compare(*op, &v, literal)),
        Predicate::IsNull(c) => Some(row(*c).is_none()),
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
        Predicate::Not(a) => evaluate(a, row).map(|b| !b),
    }
}

/// Absolute positions that survive every ancestor selection and delete.
fn live(node: &Node, base: usize, out: &mut Vec<usize>) {
    match node {
        Node::Columns { rows, .. } => out.extend(base..base + rows),
        Node::Empty => {}
        Node::Partitions(children) => {
            let mut start = base;
            for child in children {
                live(child, start, out);
                start += child.rows();
            }
        }
        Node::Zoned { child, .. } | Node::Lazy { child, .. } => live(child, base, out),
        Node::Selected {
            include,
            rows,
            child,
        } => {
            let first = out.len();
            live(child, base, out);
            let kept = out.split_off(first);
            out.extend(
                kept.into_iter()
                    .filter(|r| rows.contains(&(r - base)) == *include),
            );
        }
        Node::Deleted { rows, child } => {
            let first = out.len();
            live(child, base, out);
            let kept = out.split_off(first);
            out.extend(kept.into_iter().filter(|r| !rows.contains(&(r - base))));
        }
    }
}

pub fn eligible(c: &Case) -> Vec<Output> {
    let mut positions = Vec::new();
    live(&c.plan, 0, &mut positions);
    let mut rows = Vec::new();
    for i in positions {
        let cell = |column: usize| c.columns[column].values[i].clone();
        if evaluate(&c.predicate, &cell) == Some(true) {
            rows.push(Output {
                ordinal: c.ordinal.then(|| u32::try_from(i).expect("bounded rows")),
                values: c.projection.iter().map(|&p| cell(p)).collect(),
            });
        }
    }
    if c.direction == Direction::Reverse {
        rows.reverse();
    }
    rows
}

pub fn check(c: &Case, actual: &[Output], cancelled: bool) -> Check<()> {
    let mut allowed = eligible(c);
    // The cancellation contract stops before any input can complete.
    let required = if cancelled {
        0
    } else {
        allowed.len().min(c.limit.unwrap_or(usize::MAX))
    };
    let mismatch = |reason| Finding::new(Kind::Answer, reason);
    if actual.len() != required {
        return Err(mismatch(format!(
            "length expected {required}, observed {}",
            actual.len()
        )));
    }
    if c.control == Control::WrongPayload {
        if actual.is_empty() || c.direction == Direction::Unordered {
            return Err(Finding::new(
                Kind::Harness,
                "expected payload control requires ordered output",
            ));
        }
        let row = &mut allowed[0];
        match row.values.first_mut() {
            Some(value) => {
                *value = if value.is_some() {
                    None
                } else {
                    Some(Value::I32(0))
                }
            }
            None => row.ordinal = row.ordinal.map(|o| o.wrapping_add(1)),
        }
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
