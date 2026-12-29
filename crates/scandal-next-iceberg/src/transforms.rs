//! Inverse images of Iceberg partition bounds in source coordinates.
use std::ops::Range;
use std::sync::Arc;

use crate::lowering::decode_bound;
use apache_avro::types::Value;
use chrono::NaiveDate;
use scandal_next::condition::MembershipClause;
use scandal_next::condition::{InclusiveUpper, Membership, Zone, ZoneTable};
use scandal_next::plan::Directory;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

#[derive(Debug, Clone, Copy)]
struct Bucket {
    nanos: bool,
    n: i32,
    low: i32,
    high: i32,
}

fn hash(v: &Scalar, nanos: bool) -> Option<i32> {
    let bytes = |mut b: &[u8]| {
        murmur3::murmur3_32(&mut b, 0)
            .ok()
            .map(|x| (x & 0x7fff_ffff) as i32)
    };
    match v.dtype() {
        DType::Primitive(PType::I32, _) => {
            bytes(&i64::from(v.as_primitive().typed_value::<i32>()?).to_le_bytes())
        }
        DType::Primitive(PType::I64, _) => {
            let v = v.as_primitive().typed_value::<i64>()?;
            bytes(&if nanos { v.div_euclid(1000) } else { v }.to_le_bytes())
        }
        DType::Decimal(..) => {
            let v = v.as_decimal().decimal_value()?.cast::<i128>()?;
            // Minimal signed big-endian representation, including a sign bit.
            let redundant = if v < 0 {
                v.leading_ones()
            } else {
                v.leading_zeros()
            };
            bytes(&v.to_be_bytes()[((redundant.saturating_sub(1)) / 8) as usize..])
        }
        DType::Utf8(_) => bytes(v.as_utf8().value()?.as_bytes()),
        DType::Binary(_) => bytes(v.as_binary().value()?.as_ref()),
        DType::Extension(_) => hash(&v.as_extension().to_storage_scalar(), nanos),
        _ => None,
    }
}

#[derive(Debug)]
struct Buckets(Vec<Option<Bucket>>);

impl Membership for Buckets {
    fn excludes(&self, clause: &MembershipClause) -> bool {
        self.0.iter().all(|b| b.is_some_and(|b| b.excludes(clause)))
    }

    fn excludes_range(&self, clause: &MembershipClause, rows: Range<u64>) -> bool {
        let first = rows.start / Directory::STRIDE;
        let last = rows.end.saturating_sub(1) / Directory::STRIDE;
        self.0
            .get(first as usize..=last as usize)
            .is_some_and(|bs| bs.iter().all(|b| b.is_some_and(|b| b.excludes(clause))))
    }
}

impl Bucket {
    fn excludes(self, clause: &MembershipClause) -> bool {
        clause.literals.iter().all(|s| {
            hash(s, self.nanos).is_some_and(|v| !(self.low..=self.high).contains(&(v % self.n)))
        })
    }
}

fn parameter(transform: &str, name: &str) -> Option<i32> {
    transform
        .strip_prefix(name)?
        .strip_prefix('[')?
        .strip_suffix(']')?
        .parse()
        .ok()
        .filter(|n| *n > 0)
}

fn day(unit: &str, v: i64) -> Option<i64> {
    if unit == "day" {
        return Some(v);
    }
    let (year, month) = match unit {
        "month" => (v.div_euclid(12), v.rem_euclid(12) + 1),
        "year" => (v, 1),
        _ => return None,
    };
    let date = NaiveDate::from_ymd_opt(
        year.checked_add(1970)?.try_into().ok()?,
        month.try_into().ok()?,
        1,
    )?;
    Some((date - NaiveDate::from_ymd_opt(1970, 1, 1)?).num_days())
}

fn boundary(kind: &str, unit: &str, v: i64) -> Option<i64> {
    if kind == "date" {
        return day(unit, v);
    }
    // Iceberg stores zoned instants on the UTC timeline. Local timestamps
    // use the same arithmetic on the unzoned wall clock.
    let second = match kind {
        "timestamp" | "timestamptz" => 1_000_000,
        "timestamp_ns" | "timestamptz_ns" => 1_000_000_000,
        _ => return None,
    };
    let hours = if unit == "hour" {
        v
    } else {
        day(unit, v)?.checked_mul(24)?
    };
    hours.checked_mul(3600 * second)
}

fn successor(prefix: &str) -> Option<String> {
    for (i, c) in prefix.char_indices().rev() {
        let next = if c == '\u{d7ff}' {
            0xe000
        } else {
            c as u32 + 1
        };
        if let Some(ch) = char::from_u32(next) {
            return Some(format!("{}{ch}", &prefix[..i]));
        }
    }
    None
}

fn int(bytes: &[u8]) -> Option<i32> {
    Some(i32::from_le_bytes(bytes.try_into().ok()?))
}

fn bound(kind: &str, dtype: &DType, transform: &str, b: &[u8], upper: bool) -> Option<Scalar> {
    let decode = |b: &[u8]| decode_bound(dtype, b, true);
    if transform == "identity" {
        return decode(b);
    }
    if let Some(width) = parameter(transform, "truncate") {
        if !upper {
            return decode(b);
        }
        return match kind {
            "int" | "long" => {
                let n = if b.len() == 4 {
                    i64::from(int(b)?)
                } else {
                    i64::from_le_bytes(b.try_into().ok()?)
                };
                let high = n.checked_add(i64::from(width) - 1)?;
                if kind == "int" {
                    decode(&i32::try_from(high).ok()?.to_le_bytes())
                } else {
                    decode(&high.to_le_bytes())
                }
            }
            k if k.starts_with("decimal(") => {
                let low = decode(b)?.as_decimal().decimal_value()?.cast::<i128>()?;
                decode(&low.checked_add(i128::from(width) - 1)?.to_be_bytes())
            }
            "string" => {
                let s = std::str::from_utf8(b).ok()?;
                if s.chars().count() < width as usize {
                    decode(b)
                } else {
                    decode(successor(s)?.as_bytes())
                }
            }
            "binary" => {
                if b.len() < width as usize {
                    return decode(b);
                }
                let i = b.iter().rposition(|v| *v != 255)?;
                let mut next = b[..=i].to_vec();
                next[i] += 1;
                decode(&next)
            }
            _ => None,
        };
    }
    let n = i64::from(int(b)?);
    let edge = boundary(kind, transform, n + i64::from(upper))?.checked_sub(i64::from(upper))?;
    if kind == "date" {
        decode(&i32::try_from(edge).ok()?.to_le_bytes())
    } else {
        decode(&edge.to_le_bytes())
    }
}

pub(crate) fn summary(
    kind: &str,
    dtype: &DType,
    transform: &str,
    lo: Option<&[u8]>,
    hi: Option<&[u8]>,
    zone: Zone,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ZoneTable> {
    let (z, b) = bounds(kind, dtype, transform, lo, hi, zone);
    let table = ZoneTable::from_zones(dtype.clone(), Arc::from([1]), &[z], ctx)?;
    Ok(if b.is_some() {
        table.with_membership(Buckets(vec![b]))
    } else {
        table
    })
}

fn bounds(
    kind: &str,
    dtype: &DType,
    transform: &str,
    lo: Option<&[u8]>,
    hi: Option<&[u8]>,
    mut z: Zone,
) -> (Zone, Option<Bucket>) {
    if let Some(n) = parameter(transform, "bucket") {
        let b = lo
            .and_then(int)
            .zip(hi.and_then(int))
            .filter(|(l, h)| 0 <= *l && l <= h && *h < n)
            .map(|(low, high)| Bucket {
                nanos: kind.ends_with("_ns"),
                n,
                low,
                high,
            });
        return (z, b);
    }
    z.min = lo.and_then(|b| bound(kind, dtype, transform, b, false));
    z.upper = hi
        .and_then(|b| bound(kind, dtype, transform, b, true))
        .map(InclusiveUpper);
    (z, None)
}

pub(crate) fn files<'a>(
    kind: &str,
    dtype: &DType,
    ends: Arc<[u64]>,
    values: impl Iterator<Item = Option<(&'a str, &'a Value)>>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ZoneTable> {
    let (zones, buckets): (Vec<_>, Vec<_>) = values
        .map(|v| {
            let Some((transform, value)) = v else {
                return (Zone::default(), None);
            };
            let value = match value {
                Value::Union(_, v) => v.as_ref(),
                v => v,
            };
            let decimal;
            let b: &[u8] = match value {
                Value::Int(v) | Value::Date(v) => &v.to_le_bytes(),
                Value::Long(v) => &v.to_le_bytes(),
                Value::String(s) => s.as_bytes(),
                Value::Bytes(b) | Value::Fixed(_, b) => b,
                Value::Decimal(v) => {
                    let Ok(raw) = Vec::<u8>::try_from(v) else {
                        return (Zone::default(), None);
                    };
                    decimal = raw;
                    &decimal
                }
                Value::Null => {
                    return (
                        Zone {
                            null_count: Some(Directory::STRIDE),
                            ..Zone::default()
                        },
                        None,
                    );
                }
                _ => return (Zone::default(), None),
            };
            bounds(
                kind,
                dtype,
                transform,
                Some(b),
                Some(b),
                Zone {
                    null_count: Some(0),
                    ..Zone::default()
                },
            )
        })
        .unzip();
    let table = ZoneTable::from_zones(dtype.clone(), ends, &zones, ctx)?;
    Ok(if buckets.iter().any(Option::is_some) {
        table.with_membership(Buckets(buckets))
    } else {
        table
    })
}

#[cfg(test)]
mod tests;
