use super::*;
use chrono::{DateTime, Datelike};
use scandal::session::new_scan_session;
use scandal_next::condition::Conditions;
use vortex_array::dtype::{DecimalDType, Nullability};
use vortex_array::scalar::DecimalValue;
use vortex_expr::{col, eq, lit, lt};
use vortex_functions::expr::{in_list, is_null};

#[test]
fn generated_partition_proofs() -> Result<(), Box<dyn std::error::Error>> {
    let session = new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut seed = 12_u64;
    let mut pick = |n: i64| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 16) as i64 % n
    };
    let mut rejected = std::collections::BTreeSet::new();
    for case in 0..2000 {
        let (kind, t) = match pick(9) {
            0 => ("timestamp", "hour"),
            1 => ("timestamptz", "day"),
            2 => ("date", "year"),
            3 => ("timestamp", "month"),
            4 => ("date", "month"),
            5 => ("string", "truncate[2]"),
            6 => ("long", "bucket[37]"),
            7 => ("int", "truncate[7]"),
            _ => ("long", "truncate[7]"),
        };
        let schema: crate::metadata::Schema = serde_json::from_value(
            serde_json::json!({"schema-id":1,"fields":[{"id":1,"name":"x","required":false,"type":kind}]}),
        )?;
        let evolution = schema.evolution(&session)?;
        let ty = &evolution.fields()[0].dtype;
        let text = |n: i64| -> Option<String> {
            let ch = char::from_u32(0x400 + u32::try_from(n.rem_euclid(17)).ok()?)?;
            Some(format!("é{ch}{n}"))
        };
        let scale = match kind {
            "timestamp" | "timestamptz" => 3_600_000_000,
            _ => 1,
        };
        let x = (pick(40000) - 20000) * scale - pick(scale);
        let y = if pick(3) == 0 {
            x
        } else {
            (pick(40000) - 20000) * scale
        };
        let scalar = |v: i64| -> Option<Scalar> {
            match kind {
                "string" => Some(Scalar::from(text(v)?)),
                "int" | "date" => decode_bound(ty, &i32::try_from(v).ok()?.to_le_bytes(), true),
                _ => decode_bound(ty, &v.to_le_bytes(), true),
            }
        };
        let null = pick(11) == 0;
        let value = if null {
            Value::Null
        } else {
            match t {
                "truncate[2]" => Value::String(
                    text(x)
                        .ok_or("invalid character")?
                        .chars()
                        .take(2)
                        .collect(),
                ),
                "truncate[7]" if kind == "int" => Value::Int(i32::try_from(x - x.rem_euclid(7))?),
                "truncate[7]" => Value::Long(x - x.rem_euclid(7)),
                "bucket[37]" => Value::Int(
                    ((murmur3::murmur3_32(&mut &x.to_le_bytes()[..], 0)? & 0x7fffffff) % 37) as i32,
                ),
                _ => {
                    let micros = if kind == "date" {
                        x * 86_400_000_000
                    } else {
                        x
                    };
                    let date =
                        DateTime::from_timestamp_micros(micros).ok_or("invalid timestamp")?;
                    Value::Int(match t {
                        "hour" => i32::try_from(micros.div_euclid(3_600_000_000))?,
                        "day" => i32::try_from(micros.div_euclid(86_400_000_000))?,
                        "month" => (date.year() - 1970) * 12 + date.month0() as i32,
                        _ => date.year() - 1970,
                    })
                }
            }
        };
        let z = files(
            kind,
            ty,
            Arc::from([Directory::STRIDE]),
            [Some((t, &value))].into_iter(),
            &mut ctx,
        )?;
        let encoded = match &value {
            Value::Int(x) => Some(x.to_le_bytes().to_vec()),
            Value::Long(x) => Some(x.to_le_bytes().to_vec()),
            Value::String(s) => Some(s.as_bytes().to_vec()),
            _ => None,
        };
        let m = summary(
            kind,
            ty,
            t,
            encoded.as_deref(),
            encoded.as_deref(),
            Zone {
                null_count: (!null).then_some(0),
                ..Zone::default()
            },
            &mut ctx,
        )?;
        let predicate = pick(4);
        let (expr, hit) = match predicate {
            0 => (
                eq(col("x"), lit(scalar(y).ok_or("invalid bound")?)),
                !null && x == y,
            ),
            1 => (
                lt(col("x"), lit(scalar(y).ok_or("invalid bound")?)),
                !null
                    && if kind == "string" {
                        text(x).ok_or("invalid character")? < text(y).ok_or("invalid character")?
                    } else {
                        x < y
                    },
            ),
            2 => (
                in_list(
                    col("x"),
                    lit(Scalar::list(
                        scalar(y).ok_or("invalid bound")?.dtype().clone(),
                        vec![
                            scalar(y).ok_or("invalid bound")?,
                            scalar(y + 1).ok_or("invalid bound")?,
                        ],
                        vortex_array::dtype::Nullability::NonNullable,
                    )),
                ),
                !null && (x == y || x == y + 1),
            ),
            _ => (is_null(col("x")), null),
        };
        let root = evolution.table_dtype();
        let bound = expr.bind(root)?;
        let conditions = Conditions::compile(root, Some(&bound), &[], &session)?;
        for c in conditions.iter() {
            let proof = c.prove(
                0..Directory::STRIDE,
                &[(c.fields().next().ok_or("missing predicate field")?, &z)],
                &mut ctx,
            )?;
            assert!(
                proof.permits(0, hit),
                "case {case} {kind} {t} {x} {y} {value:?}"
            );
            let proof = c.prove(
                0..1,
                &[(c.fields().next().ok_or("missing predicate field")?, &m)],
                &mut ctx,
            )?;
            assert!(
                proof.permits(0, hit),
                "manifest case {case} {kind} {t} {x} {y} {value:?}"
            );
            if !null && !proof.permits(0, true) {
                rejected.insert((t, predicate));
            }
        }
    }
    for transform in [
        "day",
        "hour",
        "year",
        "month",
        "bucket[37]",
        "truncate[2]",
        "truncate[7]",
    ] {
        for predicate in [0, 2] {
            assert!(
                rejected.contains(&(transform, predicate)),
                "{transform} {predicate}"
            );
        }
    }
    Ok(())
}

// The Iceberg bucket reference vectors also check signed encodings.
#[test]
fn bucket_encodings() {
    assert_eq!(hash(&34_i32.into(), false), Some(2017239379));
    assert_eq!(hash(&34_i64.into(), false), Some(2017239379));
    for (unscaled, expected) in [(1420, -500754589), (-1, -43192051)] {
        let v = Scalar::decimal(
            DecimalValue::I128(unscaled),
            DecimalDType::new(18, 2),
            Nullability::Nullable,
        );
        assert_eq!(hash(&v, false), Some(expected & i32::MAX));
    }
    assert_eq!(hash(&(-1_i64).into(), true), hash(&(-1_i64).into(), false));
}
