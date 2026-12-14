//! Column values, literals and aggregate measures.

use super::super::{Aggregate, Column, Float, IntSum, Measure, Type, Value};
use super::Choices;

/// A monotone-ish map from small indices to values, including each type's
/// boundaries: signed zeros, infinities and NaNs of both signs and two
/// payloads for floats.
pub(super) fn value(ty: Type, i: usize) -> Value {
    const F: [f64; 12] = [
        f64::NEG_INFINITY,
        -2.5,
        -0.0,
        0.0,
        0.5,
        1.0,
        3.0,
        f64::INFINITY,
        f64::NAN,
        -f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001),
        f64::from_bits(0xfff8_0000_0000_0001),
    ];
    const S: [&str; 8] = ["", "a", "aa", "ab", "b", "é", "z", "\u{10FFFF}"];
    match ty {
        Type::I32 => Value::I32(i32::try_from(i).expect("small") - 3),
        Type::F64 => Value::F64(Float(F.get(i).copied().unwrap_or(i as f64))),
        Type::Utf8 => Value::Utf8(S.get(i).map_or_else(|| format!("k{i:02}"), |s| (*s).into())),
    }
}

pub(super) fn column(d: &mut Choices, ty: Type, n: usize) -> Column {
    let nulls = [0, 8, 2, 1][d.pick(4)];
    let (shape, constant, modulus) = (d.pick(4), d.pick(12), 2 + d.pick(4));
    let values = (0..n)
        .map(|i| {
            if nulls != 0 && d.pick(nulls) == 0 {
                return None;
            }
            if ty == Type::I32 && d.pick(32) == 0 {
                return Some(Value::I32([i32::MIN, i32::MAX][d.pick(2)]));
            }
            let index = [constant, i % modulus, i, d.pick(12)][shape];
            Some(value(ty, index))
        })
        .collect();
    Column { ty, values }
}

/// Usually an existing value or its neighbour, otherwise a type boundary.
pub(super) fn literal(q: &mut Choices, column: &Column) -> Value {
    let present: Vec<_> = column.values.iter().flatten().collect();
    if present.is_empty() || q.pick(3) == 0 {
        return value(column.ty, q.pick(12));
    }
    match (present[q.pick(present.len())].clone(), q.pick(3)) {
        (Value::I32(x), step) => Value::I32(x.saturating_add(i32::try_from(step).expect("1") - 1)),
        (Value::F64(Float(x)), 1) => Value::F64(Float(x + 0.25)),
        (Value::Utf8(s), 1) => Value::Utf8(format!("{s}a")),
        (Value::Utf8(s), 2) => Value::Utf8(s.chars().take(1).collect()),
        (v, _) => v,
    }
}

pub(super) fn aggregate(q: &mut Choices, columns: &[Column]) -> Aggregate {
    let measures = (0..1 + q.pick(4))
        .map(|_| {
            let c = q.pick(columns.len());
            match q.pick(5) {
                0 => Measure::CountStar,
                1 => Measure::Count(c),
                2 => Measure::Min(c),
                3 => Measure::Max(c),
                _ if columns[c].ty == Type::Utf8 => Measure::Count(c),
                _ => Measure::Sum(c),
            }
        })
        .collect();
    let reorderable = q.flip();
    Aggregate {
        measures,
        skip_nans: q.flip(),
        total_order: q.flip(),
        int_sum: [IntSum::Checked, IntSum::Wrapping, IntSum::Wide][q.pick(3)],
        reorderable,
        filtered: q.pick(3) == 0,
        // Streamed partials require a host that accepts any merge order.
        partials: (reorderable && q.flip()).then(|| 1 + q.pick(64)),
    }
}
