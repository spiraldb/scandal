//! Scalar reference. No engine types, expression evaluator or masks.
use std::cmp::Ordering;

use super::{
    Case, Check, Control, Direction, Finding, Float, FloatOrder, KeyOrder, Kind, Node, Op, Output,
    Predicate, Value,
};

/// Probe and merge order (vortex `SortOrder::cmp_f64_order`, `cmp_ord`):
/// nulls first or last regardless of direction; floats with `-0 = +0` and
/// every NaN equal and above all numbers; strings by bytes.
pub fn key_cmp(o: KeyOrder, a: Option<&Value>, b: Option<&Value>) -> Ordering {
    let (a, b) = match (a, b) {
        (None, None) => return Ordering::Equal,
        (None, Some(_)) => return [Ordering::Greater, Ordering::Less][usize::from(o.nulls_first)],
        (Some(_), None) => return [Ordering::Less, Ordering::Greater][usize::from(o.nulls_first)],
        (Some(a), Some(b)) => (a, b),
    };
    let asc = match (a, b) {
        (Value::F64(Float(x)), Value::F64(Float(y))) => match (x.is_nan(), y.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            _ if *x == 0.0 && *y == 0.0 => Ordering::Equal,
            _ => x.total_cmp(y),
        },
        _ => a.cmp(b),
    };
    if o.descending { asc.reverse() } else { asc }
}

/// Compare under the host's float order (vortex `FloatOrder`). Integers and
/// strings always use their natural (byte) order. For floats:
/// - `TotalOrder` (vortex scalars and statistics): `f64::total_cmp` on bits,
///   so `-0 < +0`, and NaNs order by sign and payload (negative NaNs below
///   `-inf`, positive NaNs above `+inf`), equal only when bitwise equal.
/// - `ZerosEqual` (DataFusion): `-0 = +0`, NaNs as in `TotalOrder`.
/// - `Canonical` (DuckDB, Spark, Polars): `-0 = +0`, every NaN equals every
///   other NaN and is greater than all non-NaN values.
/// - `Ieee754` (PyArrow): `-0 = +0`, any comparison with NaN is false
///   except `!=`, which is true.
///
/// Zone statistics are always total-order; pruning and dictionary pushdown
/// must still agree with this rule. A difference is an engine bug.
pub fn compare(order: FloatOrder, op: Op, value: &Value, literal: &Value) -> bool {
    let ordering = match (value, literal) {
        (Value::F64(Float(x)), Value::F64(Float(y))) => {
            let zero = |v: f64| if v == 0.0 { 0.0 } else { v };
            match order {
                FloatOrder::TotalOrder => Some(x.total_cmp(y)),
                FloatOrder::ZerosEqual => Some(zero(*x).total_cmp(&zero(*y))),
                FloatOrder::Canonical => Some(match (x.is_nan(), y.is_nan()) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    _ => x.partial_cmp(y).expect("not NaN"),
                }),
                FloatOrder::Ieee754 => x.partial_cmp(y),
            }
        }
        _ => Some(value.cmp(literal)),
    };
    let Some(order) = ordering else {
        return op == Op::Ne;
    };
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
pub fn evaluate(
    order: FloatOrder,
    predicate: &Predicate,
    row: &dyn Fn(usize) -> Option<Value>,
) -> Option<bool> {
    match predicate {
        Predicate::Cmp(c, op, literal) => row(*c).map(|v| compare(order, *op, &v, literal)),
        Predicate::IsNull(c) => Some(row(*c).is_none()),
        Predicate::And(a, b) => match (evaluate(order, a, row), evaluate(order, b, row)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        },
        Predicate::Or(a, b) => match (evaluate(order, a, row), evaluate(order, b, row)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        },
        Predicate::Not(a) => evaluate(order, a, row).map(|b| !b),
    }
}

/// Absolute positions that survive every ancestor selection and delete.
pub fn live(node: &Node, base: usize, out: &mut Vec<usize>) {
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

/// Live table positions that satisfy the predicate, in table order.
pub fn matching(c: &Case) -> Vec<usize> {
    let mut positions = Vec::new();
    live(&c.plan, 0, &mut positions);
    let floor = c.schedule.tighten.unwrap_or_default() as usize;
    positions.retain(|&i| {
        if i < floor {
            return false;
        }
        let cell = |column: usize| c.columns[column].values[i].clone();
        c.aggregate.as_ref().is_some_and(|a| !a.filtered)
            || evaluate(c.float_order, &c.predicate, &cell) == Some(true)
    });
    positions
}

pub fn eligible(c: &Case) -> Vec<Output> {
    let mut rows = Vec::new();
    for i in matching(c) {
        let cell = |column: usize| c.columns[column].values[i].clone();
        {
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

/// How a scan ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "scandal-datafusion generated_formats only finishes"
)]
pub enum Stop {
    Finished,
    /// The cancellation contract stops before any input can complete.
    Cancelled,
    /// A reported error may cut the answer short, but never changes a row:
    /// an ordered scan emits a prefix, an unordered one a sub-multiset.
    Failed,
}

pub fn check(c: &Case, actual: &[Output], stop: Stop) -> Check<()> {
    same_rows(c, eligible(c), actual, stop)
}

/// `allowed` is the eligible answer in delivery order.
pub fn same_rows(c: &Case, mut allowed: Vec<Output>, actual: &[Output], stop: Stop) -> Check<()> {
    let required = match stop {
        Stop::Cancelled => 0,
        _ => allowed.len().min(c.limit.unwrap_or(usize::MAX)),
    };
    let mismatch = |reason| Finding::new(Kind::Answer, reason);
    if actual.len() != required && !(stop == Stop::Failed && actual.len() < required) {
        return Err(mismatch(format!(
            "length expected {required}, observed {}",
            actual.len()
        )));
    }
    if stop == Stop::Finished && c.control == Control::WrongPayload {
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
