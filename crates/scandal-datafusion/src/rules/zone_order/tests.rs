//! The column-wise zone analysis checked against a brute-force oracle that walks per-zone
//! scalars, as the zone-order rules once did, across null layouts, ties, overlaps, inverted
//! bounds and multi-file seams.

use std::cmp::Ordering;

use arrow_schema::SortOptions;
use scandal::format::ZoneAnswers;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::Buffer;

use super::{FileZones, TableZones};
use crate::expr::DynamicValue;

/// One synthetic zone: rows, nulls, bounds (present for value zones) and proven order flags.
#[derive(Clone, Debug)]
struct Zone {
    rows: u64,
    nulls: u64,
    min: Option<i64>,
    max: Option<i64>,
    ascending: Option<bool>,
    descending: Option<bool>,
}

/// A deterministic xorshift generator.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A file of `zones` zones, mostly ascending and disjoint so sequences often pass, with
/// occasional all-null, mixed, overlapping, touching, inverted and constant zones.
fn file(rng: &mut Rng, zones: usize, start: &mut i64) -> Vec<Zone> {
    (0..zones)
        .map(|_| {
            let rows = rng.below(4);
            let kind = rng.below(20);
            let nulls = match kind {
                0 | 1 => rows,
                2 => rows.min(1),
                _ => 0,
            };
            let width = i64::try_from(rng.below(3)).unwrap_or(0);
            let gap = match rng.below(10) {
                0 => -2,
                1 => 0,
                _ => 1,
            };
            let lo = *start + gap;
            let (min, max) = if kind == 3 {
                (lo + 1, lo)
            } else {
                (lo, lo + width)
            };
            *start = max;
            let value = nulls != rows;
            Zone {
                rows,
                nulls,
                min: value.then_some(min),
                max: value.then_some(max),
                ascending: (rng.below(4) != 0).then_some(true),
                descending: (rng.below(8) == 0).then_some(true),
            }
        })
        .collect()
}

fn answers(zones: &[Zone]) -> ZoneAnswers {
    let bounds = |pick: fn(&Zone) -> Option<i64>| -> ArrayRef {
        PrimitiveArray::from_option_iter(zones.iter().map(pick)).into_array()
    };
    let flags = |pick: fn(&Zone) -> Option<bool>| -> ArrayRef {
        BoolArray::from_iter(zones.iter().map(pick)).into_array()
    };
    ZoneAnswers {
        rows: zones.iter().map(|z| z.rows).collect::<Buffer<u64>>(),
        columns: vec![
            bounds(|z| z.min),
            bounds(|z| z.max),
            PrimitiveArray::from_option_iter(zones.iter().map(|z| Some(z.nulls))).into_array(),
            PrimitiveArray::from_option_iter(zones.iter().map(|_| None::<u64>)).into_array(),
            flags(|z| z.ascending),
            flags(|z| z.descending),
        ],
        fine: false,
    }
}

/// The old per-zone summary, with `intra` the zone's proven order (`Some(true)` descending).
struct Summary {
    rows: u64,
    nulls: u64,
    min: Option<DynamicValue>,
    max: Option<DynamicValue>,
    intra: Option<bool>,
}

fn summaries(files: &[Vec<Zone>], declared: Option<bool>) -> Vec<Summary> {
    files
        .iter()
        .flatten()
        .map(|z| {
            let sorted = if z.ascending == Some(true) {
                Some(false)
            } else if z.descending == Some(true) {
                Some(true)
            } else {
                None
            };
            Summary {
                rows: z.rows,
                nulls: z.nulls,
                min: z.min.map(DynamicValue::I64),
                max: z.max.map(DynamicValue::I64),
                intra: declared.or(sorted),
            }
        })
        .collect()
}

/// Scalar reference including ties between adjacent all-null zones.
fn oracle_sequence(
    zones: &[Summary],
    reverse: bool,
    want: SortOptions,
    allow_tie: bool,
    all_asc: bool,
    all_desc: bool,
) -> bool {
    let non_constant = zones
        .iter()
        .any(|z| z.rows > 1 && z.nulls < z.rows && (z.min.is_none() || z.min != z.max));
    if non_constant {
        let contradicts = if reverse {
            (want.descending && all_desc) || (!want.descending && all_asc)
        } else {
            (want.descending && all_asc) || (!want.descending && all_desc)
        };
        if contradicts {
            return false;
        }
    }
    let ordered: Vec<&Summary> = if reverse {
        zones.iter().rev().collect()
    } else {
        zones.iter().collect()
    };
    if !allow_tie
        && ordered
            .windows(2)
            .any(|pair| pair.iter().all(|zone| zone.nulls == zone.rows))
    {
        return false;
    }
    let (mut seen_value, mut seen_trailing) = (false, false);
    let mut values = Vec::new();
    for z in ordered {
        if z.nulls == z.rows {
            if want.nulls_first {
                if seen_value {
                    return false;
                }
            } else {
                seen_trailing = true;
            }
            continue;
        }
        if z.nulls > 0 || seen_trailing {
            return false;
        }
        seen_value = true;
        values.push(z);
    }
    for z in &values {
        let (Some(lo), Some(hi)) = (&z.min, &z.max) else {
            return false;
        };
        if matches!(lo.partial_cmp_value(hi), None | Some(Ordering::Greater)) {
            return false;
        }
    }
    values.windows(2).all(|pair| {
        let (prev, next) = (pair[0], pair[1]);
        let (Some(pmin), Some(pmax), Some(nmin), Some(nmax)) =
            (&prev.min, &prev.max, &next.min, &next.max)
        else {
            return false;
        };
        let (ordering, strict) = if want.descending {
            (pmin.partial_cmp_value(nmax), Ordering::Greater)
        } else {
            (pmax.partial_cmp_value(nmin), Ordering::Less)
        };
        ordering == Some(strict) || (allow_tie && ordering == Some(Ordering::Equal))
    })
}

/// The old top-k separation over summaries.
fn oracle_topk(zones: &[Summary], options: SortOptions) -> bool {
    if zones.len() <= 1 {
        return false;
    }
    if options.nulls_first {
        let null_bearing = zones.iter().filter(|z| z.nulls > 0).count();
        if null_bearing > 0 && (zones.len() - null_bearing) * 4 >= zones.len() {
            return true;
        }
    } else {
        let all_null = zones
            .iter()
            .filter(|z| z.rows > 0 && z.nulls == z.rows)
            .count();
        if all_null < zones.len() && all_null * 4 >= zones.len() {
            return true;
        }
    }
    let mut values: Vec<(&DynamicValue, &DynamicValue)> = zones
        .iter()
        .filter_map(|z| Some((z.min.as_ref()?, z.max.as_ref()?)))
        .collect();
    if values.len() <= 1 {
        return false;
    }
    let prunable = if options.descending {
        values.sort_by(|a, b| b.1.partial_cmp_value(a.1).unwrap_or(Ordering::Equal));
        let pivot = if values[1].0.partial_cmp_value(values[0].0) == Some(Ordering::Greater) {
            values[1].0
        } else {
            values[0].0
        };
        values
            .iter()
            .filter(|(_, hi)| hi.partial_cmp_value(pivot) == Some(Ordering::Less))
            .count()
    } else {
        values.sort_by(|a, b| a.0.partial_cmp_value(b.0).unwrap_or(Ordering::Equal));
        let pivot = if values[1].1.partial_cmp_value(values[0].1) == Some(Ordering::Less) {
            values[1].1
        } else {
            values[0].1
        };
        values
            .iter()
            .filter(|(lo, _)| lo.partial_cmp_value(pivot) == Some(Ordering::Greater))
            .count()
    };
    prunable > 0 && prunable * 4 >= values.len()
}

#[test]
fn zone_order_matches_per_zone_oracle() {
    let mut ctx = ExecutionCtx::new(scandal::compile::EvidenceEvaluator::default_session().clone());
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut checked = 0;
    for case in 0..3000 {
        let mut start = i64::try_from(rng.below(5)).unwrap_or(0) - 2;
        let files: Vec<Vec<Zone>> = (0..1 + rng.below(3))
            .map(|_| {
                let zones = usize::try_from(rng.below(6)).unwrap_or(0);
                file(&mut rng, zones, &mut start)
            })
            .collect();
        // Some cases run descending: negate and swap bounds so sequences pass in reverse.
        let files: Vec<Vec<Zone>> = if case % 3 == 0 {
            files
                .into_iter()
                .map(|f| {
                    f.into_iter()
                        .map(|z| Zone {
                            min: z.max.map(|v| -v),
                            max: z.min.map(|v| -v),
                            ..z
                        })
                        .collect()
                })
                .collect()
        } else {
            files
        };
        let read: Vec<FileZones> = files
            .iter()
            .map(|f| {
                FileZones::read(&answers(f), true, false, &mut ctx)
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| unreachable!("synthetic zones are fully described"))
            })
            .collect();
        let table = TableZones {
            files: read,
            fine: false,
        };
        for declared in [None, Some(false), Some(true)] {
            let order = table.order(declared);
            let oracle = summaries(&files, declared);
            let all_asc = oracle.iter().all(|z| z.intra == Some(false));
            let all_desc = oracle.iter().all(|z| z.intra == Some(true));
            let all_constant = oracle.iter().all(|z| {
                z.rows <= 1
                    || z.nulls == z.rows
                    || (z.nulls == 0 && z.min.is_some() && z.min == z.max)
            });
            assert_eq!(order.all_ascending, all_asc, "case {case} {declared:?}");
            assert_eq!(order.all_descending, all_desc, "case {case} {declared:?}");
            assert_eq!(order.all_constant, all_constant, "case {case} {declared:?}");
            assert_eq!(
                order.max_rows,
                oracle.iter().map(|z| z.rows).max().unwrap_or(0),
                "case {case}"
            );
            for descending in [false, true] {
                for nulls_first in [false, true] {
                    let want = SortOptions {
                        descending,
                        nulls_first,
                    };
                    for reverse in [false, true] {
                        for tie in [false, true] {
                            let got = order.check_sequence(reverse, want, tie, all_asc, all_desc);
                            let expect =
                                oracle_sequence(&oracle, reverse, want, tie, all_asc, all_desc);
                            assert_eq!(
                                got, expect,
                                "case {case} {declared:?} {want:?} reverse={reverse} tie={tie}: {files:?}"
                            );
                            checked += usize::from(expect);
                        }
                    }
                    if declared.is_none() {
                        assert_eq!(
                            table.topk_separation(want),
                            oracle_topk(&oracle, want),
                            "case {case} topk {want:?}: {files:?}"
                        );
                    }
                }
            }
        }
    }
    // The generator must reach passing sequences, not only rejections.
    assert!(checked > 1000, "only {checked} sequences passed");
}
