mod decimal;
use std::cmp::Ordering;
use std::sync::atomic::{AtomicI32, Ordering as Atomic};

use crate::ArrayExprExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{DictArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::{FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_array::validity::Validity;
use vortex_expr::{
    Expression, ScalarFnExprExt, and, binary, cast, col, compare_with_mode, eq, lit, not, or,
};
use vortex_functions::between::Between;
use vortex_functions::dynamic_expression::DynamicExpressionSource;
use vortex_functions::expr::{dynamic, is_null};
use vortex_functions::list_contains::{InList, ListContains};

use super::*;

#[test]
fn date_days_integer_lookup_prunes_zones() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let date_dtype = DType::Extension(Date::new(TimeUnit::Days, Nullability::Nullable).erased());
    let date_scalar = |days: i32| {
        Scalar::extension::<Date>(
            TimeUnit::Days,
            Scalar::primitive(days, Nullability::Nullable),
        )
    };
    let row_dtype = DType::Struct(
        StructFields::new(FieldNames::from(["d"]), vec![date_dtype.clone()]),
        Nullability::NonNullable,
    );
    // Single-argument predicate over `d` so `lookup` is bound to `d`;
    // `null_count: None` prevents `is_null` from proving zones on its own.
    let expr = is_null(col("d")).bind(&row_dtype)?;
    let advice = Advice::new(expr)?.with_integer_lookup(|_, _| {
        Some(Box::new(|lo: i128, hi: i128| {
            (lo <= -40 && hi >= -50) || (lo <= 110 && hi >= 100)
        }))
    });
    let conditions = Conditions::compile(&row_dtype, None, &[advice])?;
    let cond = conditions
        .iter()
        .next()
        .ok_or_else(|| vortex_error::vortex_err!("one condition"))?;
    let zone = |lo: i32, hi: i32| Zone {
        min: Some(date_scalar(lo)),
        upper: Some(InclusiveUpper(date_scalar(hi))),
        null_count: None,
        ..Default::default()
    };
    let zones = ZoneTable::from_zones(
        date_dtype,
        [10, 20, 30, 40].into(),
        &[
            // Zone 0: [-100, -60] -> pruned (pre-1970 negative dates)
            zone(-100, -60),
            // Zone 1: [-50, -40] -> kept
            zone(-50, -40),
            // Zone 2: [0, 50] -> pruned
            zone(0, 50),
            // Zone 3: [100, 120] -> kept
            zone(100, 120),
        ],
        &mut ctx,
    )?;
    let path = Path::from(FieldOrdinal(0));
    let answer = cond.zones(&[(&path, &zones)], &mut ctx)?;
    let rejected: Vec<u64> = (0..40)
        .filter(|&r| answer.proven_false.contains(r))
        .collect();
    assert_eq!(rejected, (0..10).chain(20..30).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn between_with_present_nullable_bounds_preserves_validity() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let values = [0_i64, 1, 2, 3, 4];
    for input in [
        PrimitiveArray::from_iter(values).into_array(),
        PrimitiveArray::from_option_iter(values.map(Some).into_iter().chain([None])).into_array(),
    ] {
        let bound = |op, value: i64| {
            compare_with_mode(
                op,
                CompareMode::TOTAL_ORDER,
                vortex_expr::root(),
                lit(Scalar::primitive(value, Nullability::Nullable)),
            )
        };
        let filter = and(
            bound(CompareOperator::Gte, 1),
            bound(CompareOperator::Lte, 3),
        )
        .bind(input.dtype())?;
        let parts = Conditions::split_conjuncts(&filter);
        assert_eq!(parts.len(), 1);
        assert!(parts[0].is::<Between>());
        assert_eq!(parts[0].dtype(), filter.dtype());
        let mut evaluate = |expr: &BoundExpression| -> VortexResult<ArrayRef> {
            Ok(input
                .clone()
                .apply_bound(expr)?
                .execute::<BoolArray>(&mut ctx)?
                .into_array())
        };
        let expected = evaluate(&filter)?;
        let actual = evaluate(&parts[0])?;
        assert_eq!(actual.dtype(), filter.dtype());
        for row in 0..input.len() {
            assert_eq!(
                actual.execute_scalar(row, &mut ctx)?,
                expected.execute_scalar(row, &mut ctx)?
            );
        }
    }
    Ok(())
}

struct Answer {
    proven_true: RowSet,
    proven_false: RowSet,
}

impl Conclusion {
    fn answer(self) -> Answer {
        Answer {
            proven_false: self.reject,
            proven_true: self.accept,
        }
    }
}

impl Condition {
    fn zones(
        &self,
        tables: &[(&Path, &ZoneTable)],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Answer> {
        let n = tables
            .iter()
            .filter_map(|(_, t)| t.row_ends().last().copied())
            .max()
            .unwrap_or_default();
        Ok(self.prove(0..n, tables, ctx)?.answer())
    }
}

const NAMES: [&str; 4] = ["a", "b", "f", "s"];
const OPS: [CompareOperator; 6] = [
    CompareOperator::Eq,
    CompareOperator::NotEq,
    CompareOperator::Lt,
    CompareOperator::Lte,
    CompareOperator::Gt,
    CompareOperator::Gte,
];

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())].clone()
    }
}

fn root_dtype(nullable: Nullability) -> DType {
    let n = Nullability::Nullable;
    let i32s = DType::Primitive(PType::I32, n);
    DType::Struct(
        StructFields::new(
            FieldNames::from(NAMES),
            vec![
                i32s.clone(),
                i32s,
                DType::Primitive(PType::F64, n),
                DType::Utf8(n),
            ],
        ),
        nullable,
    )
}

/// Values cluster by position so that zones differ and proofs succeed.
struct Table {
    ints: [Vec<Option<i32>>; 2],
    floats: Vec<Option<f64>>,
    strings: Vec<Option<String>>,
    validity: Vec<bool>,
}

const FLOATS: [f64; 7] = [
    f64::NEG_INFINITY,
    -1.0,
    -0.0,
    0.0,
    1.0,
    f64::INFINITY,
    f64::NAN,
];
const STRINGS: [&str; 8] = ["", "a", "ab", "abc", "abd", "b", "ba", "bab"];

fn table(rng: &mut Rng, rows: usize, nullable_root: bool) -> Table {
    let mut t = Table {
        ints: [vec![], vec![]],
        floats: vec![],
        strings: vec![],
        validity: vec![],
    };
    let (mut base, mut width, mut nulls) = (0, 1, 0);
    for row in 0..rows {
        if row % 5 == 0 {
            (base, width, nulls) = (rng.below(6), 1 + rng.below(3), rng.below(4));
        }
        // 0 and 1: no nulls, 2: some, 3: all.
        let mut null = || nulls == 3 || (nulls == 2 && rng.one_in(3));
        let null = [null(), null(), null(), null()];
        for (i, ints) in t.ints.iter_mut().enumerate() {
            ints.push((!null[i]).then(|| (base + rng.below(width)) as i32));
        }
        t.floats
            .push((!null[2]).then(|| FLOATS[(base + rng.below(width)) % 7]));
        t.strings
            .push((!null[3]).then(|| STRINGS[(base + rng.below(width)) % 8].to_string()));
        t.validity.push(!nullable_root || !rng.one_in(6));
    }
    t
}

impl Table {
    fn array(&self, nullable_root: bool, fields: &[Path]) -> ArrayRef {
        let column = |field: &Path| match field[0].0 {
            i @ (0 | 1) => PrimitiveArray::from_option_iter(self.ints[i].clone()).into_array(),
            2 => PrimitiveArray::from_option_iter(self.floats.clone()).into_array(),
            _ => VarBinViewArray::from_iter_nullable_str(self.strings.clone()).into_array(),
        };
        let validity = if nullable_root {
            Validity::from_iter(self.validity.iter().copied())
        } else {
            Validity::NonNullable
        };
        StructArray::try_new(
            fields.iter().map(|f| NAMES[f[0].0]).collect(),
            fields.iter().map(column),
            self.floats.len(),
            validity,
        )
        .unwrap()
        .into_array()
    }

    fn zone(&self, rng: &mut Rng, field: usize, rows: Range<usize>) -> Zone {
        fn ints(values: &[Option<i32>]) -> Zone {
            Zone {
                min: values.iter().flatten().min().map(|&v| v.into()),
                upper: values
                    .iter()
                    .flatten()
                    .max()
                    .map(|&v| InclusiveUpper(v.into())),
                null_count: Some(values.iter().filter(|v| v.is_none()).count() as u64),
                ..Default::default()
            }
        }
        let mut zone = match field {
            0 | 1 => ints(&self.ints[field][rows]),
            2 => {
                let values = &self.floats[rows];
                let real = || values.iter().flatten().filter(|v| !v.is_nan()).copied();
                // The sign of a zero bound depends on row order, as in real writers.
                let ends = |keep: Ordering| {
                    real().reduce(|a, b| {
                        if b.partial_cmp(&a) == Some(keep) {
                            b
                        } else {
                            a
                        }
                    })
                };
                let nans = values.iter().flatten().filter(|v| v.is_nan()).count();
                let bound = |v: Option<f64>, rng: &mut Rng| {
                    // Some writers store NaN as a bound when the zone holds one.
                    if nans > 0 && rng.one_in(6) {
                        Some(f64::NAN.into())
                    } else {
                        v.map(Scalar::from)
                    }
                };
                Zone {
                    min: bound(ends(Ordering::Less), rng),
                    upper: bound(ends(Ordering::Greater), rng).map(InclusiveUpper),
                    null_count: Some(values.iter().filter(|v| v.is_none()).count() as u64),
                    nan_count: (!rng.one_in(4)).then_some(nans as u64),
                    ..Default::default()
                }
            }
            _ => {
                let values = &self.strings[rows];
                let min = values.iter().flatten().min().cloned();
                let max = values.iter().flatten().max().cloned();
                let cut = |s: &String| s.chars().take(1).collect::<String>();
                let mut zone = Zone {
                    null_count: Some(values.iter().filter(|v| v.is_none()).count() as u64),
                    ..Default::default()
                };
                if let (Some(min), Some(max)) = (min, max) {
                    let lo = if rng.one_in(3) { cut(&min) } else { min };
                    let hi = if rng.one_in(3) { max + "~" } else { max };
                    zone.min = Some(lo.as_str().into());
                    zone.upper = Some(InclusiveUpper(hi.as_str().into()));
                }
                zone
            }
        };
        if rng.one_in(10) {
            zone.min = None;
        }
        if rng.one_in(10) {
            zone.upper = None;
        }
        if rng.one_in(8) {
            zone.null_count = None;
        }
        zone
    }
}

fn cuts(rng: &mut Rng, rows: usize) -> Arc<[u64]> {
    let mut ends = vec![];
    let mut at = 0;
    while at < rows {
        at = (at + rng.below(7)).min(rows); // Some zones are empty.
        ends.push(at as u64);
    }
    ends.into()
}

fn predicate(rng: &mut Rng, mode: CompareMode, depth: usize) -> Expression {
    if depth > 0 {
        match rng.below(6) {
            0 => return not(predicate(rng, mode, depth - 1)),
            1 | 2 => {
                return or(
                    predicate(rng, mode, depth - 1),
                    predicate(rng, mode, depth - 1),
                );
            }
            3 => {
                return and(
                    predicate(rng, mode, depth - 1),
                    predicate(rng, mode, depth - 1),
                );
            }
            _ => {}
        }
    }
    if rng.one_in(5) {
        let field = rng.pick(&[0, 2, 3]);
        let count = if rng.one_in(64) { 32768 } else { rng.below(12) };
        let dtype = root_dtype(Nullability::NonNullable)
            .as_struct_fields()
            .field_by_index(field)
            .unwrap();
        let mut keys = (0..count)
            .map(|i| {
                if rng.one_in(12) {
                    return Scalar::null(dtype.clone());
                }
                let value = match field {
                    0 => Scalar::from(if count > 12 {
                        i as i32 * 2
                    } else {
                        rng.below(10) as i32
                    }),
                    2 => Scalar::from(rng.pick(&FLOATS)),
                    _ => Scalar::from(rng.pick(&STRINGS)),
                };
                value.cast(&dtype).unwrap()
            })
            .collect::<Vec<_>>();
        if rng.one_in(2) {
            keys.sort_by(|a, b| a.partial_cmp(b).unwrap());
        }
        let list = lit(Scalar::list(dtype, keys, Nullability::NonNullable));
        let x = col(NAMES[field]);
        return if rng.one_in(2) {
            InList.new_expr(mode, [x, list])
        } else {
            ListContains.new_expr(mode, [list, x])
        };
    }
    let op = rng.pick(&OPS);
    match rng.below(6) {
        0 => is_null(col(rng.pick(&NAMES))),
        1 => compare_with_mode(op, mode, col("a"), col("b")),
        2 => compare_with_mode(op, mode, col("f"), lit(rng.pick(&FLOATS))),
        3 => compare_with_mode(op, mode, col("s"), lit(rng.pick(&STRINGS))),
        _ => compare_with_mode(
            op,
            mode,
            col(rng.pick(&["a", "b"])),
            lit(rng.below(8) as i32),
        ),
    }
}

#[test]
fn unicode_prefix_needs_an_upper_limit() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let filter = vortex_functions::expr::like(col("s"), lit("a\u{10ffff}%")).bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
    let zone = Zone {
        min: Some("a\u{10ffff}".into()),
        upper: Some(InclusiveUpper("b".into())),
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        DType::Utf8(Nullability::Nullable),
        [2].into(),
        &[zone],
        &mut ctx,
    )?;
    let field = Path::from(FieldOrdinal(3));
    let proof = conditions
        .iter()
        .next()
        .unwrap()
        .zones(&[(&field, &table)], &mut ctx)?;
    assert!(!proof.proven_true.contains(1));
    Ok(())
}

#[test]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "One interval, including its boundaries, is the input."
)]
fn missing_and_outward_upper_bounds() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let filter = compare_with_mode(
        CompareOperator::Eq,
        CompareMode::TOTAL_ORDER,
        col("s"),
        lit("zebra"),
    )
    .bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
    let zones = [
        // ["apple", "zebra"] with only the prefixes "a" and "z". Omit "z".
        Zone {
            min: Some("a".into()),
            ..Default::default()
        },
        // ["apple"] rounded up to "b", even without a lower bound.
        Zone {
            upper: Some(InclusiveUpper("b".into())),
            ..Default::default()
        },
    ];
    let table = ZoneTable::from_zones(
        DType::Utf8(Nullability::Nullable),
        [2, 3].into(),
        &zones,
        &mut ctx,
    )?;
    let field = Path::from(FieldOrdinal(3));
    let proof = conditions
        .iter()
        .next()
        .unwrap()
        .zones(&[(&field, &table)], &mut ctx)?;
    assert_eq!(proof.proven_false.to_runs_vec(), [2..3]);
    Ok(())
}

#[test]
fn proofs_agree_with_exact_filters() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    // Proven false, in zones with no match, proven true, in zones where every row matches.
    // Counted over shared cuts.
    let mut single = [0_u64; 4];
    let mut joint = [0_u64; 4];
    let mut floats = [0_u64; 4];
    for case in 0..3000 {
        let nullable_root = rng.one_in(3);
        let mode = CompareMode::new(
            [
                FloatOrder::TotalOrder,
                FloatOrder::Ieee754,
                FloatOrder::ZerosEqual,
                FloatOrder::Canonical,
            ][case % 4],
        );
        let dtype = root_dtype(nullable_root.into());
        let rows = 1 + rng.below(40);
        let table = table(&mut rng, rows, nullable_root);
        let filter = (0..1 + rng.below(3))
            .map(|_| predicate(&mut rng, mode, 2))
            .reduce(and)
            .unwrap()
            .bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;

        let shared = (!rng.one_in(4)).then(|| cuts(&mut rng, rows));
        let mut zones = vec![];
        let mut raw = vec![];
        for field in 0..4 {
            if rng.one_in(12) {
                continue;
            }
            let ends = shared.clone().unwrap_or_else(|| cuts(&mut rng, rows));
            let mut start = 0;
            let stats: Vec<_> = ends
                .iter()
                .map(|&end| {
                    let range = std::mem::replace(&mut start, end as usize)..end as usize;
                    table.zone(&mut rng, field, range)
                })
                .collect();
            let dtype = dtype.as_struct_fields().field_by_index(field).unwrap();
            raw.push((field, ends.clone(), stats.clone()));
            zones.push((
                Path::from(FieldOrdinal(field)),
                ZoneTable::from_zones(dtype, ends, &stats, &mut ctx)?,
            ));
        }
        let zones: Vec<_> = zones.iter().map(|(f, z)| (f, z)).collect();

        let stats_at = |row: usize| -> Vec<_> {
            raw.iter()
                .map(|(f, ends, stats)| {
                    (
                        *f,
                        stats[ends.partition_point(|&end| end <= row as u64)].clone(),
                    )
                })
                .collect()
        };

        let mut all = Mask::new_true(rows);
        for condition in conditions.iter() {
            let fields: Vec<_> = condition.fields().cloned().collect();
            let input = table.array(nullable_root, &fields);
            let exact = condition.filter(&input, &mut ctx)?;
            let proof = condition.zones(&zones, &mut ctx)?;
            for row in 0..rows {
                let hit = exact.value(row);
                let context = || {
                    format!(
                        "case {case} row {row} {} a={:?} b={:?} f={:?} s={:?} {:?}",
                        condition.expr(),
                        table.ints[0][row],
                        table.ints[1][row],
                        table.floats[row],
                        table.strings[row],
                        stats_at(row)
                    )
                };
                assert!(
                    !(hit && proof.proven_false.contains(row as u64)),
                    "{}",
                    context()
                );
                assert!(
                    hit || !proof.proven_true.contains(row as u64),
                    "{}",
                    context()
                );
            }
            let mut counts = [proof.proven_false.len(), 0, proof.proven_true.len(), 0];
            let mut start = 0;
            for &end in shared.iter().flat_map(|ends| ends.iter()) {
                let zone = exact.slice(std::mem::replace(&mut start, end as usize)..end as usize);
                counts[1] += if zone.all_false() {
                    zone.len() as u64
                } else {
                    0
                };
                counts[3] += if zone.all_true() {
                    zone.len() as u64
                } else {
                    0
                };
            }
            if shared.is_none() {
                counts = [0; 4];
            }
            let add = |to: &mut [u64; 4]| (0..4).for_each(|i| to[i] += counts[i]);
            match &fields[..] {
                [field] => {
                    add(&mut single);
                    if field[0].0 == 2 {
                        add(&mut floats);
                    }
                }
                _ => add(&mut joint),
            }
            all = &all & &exact;
        }
        // Splitting must not change the filter.
        let everything = table.array(nullable_root, &[0, 1, 2, 3].map(|f| FieldOrdinal(f).into()));
        let whole = everything
            .apply_bound(&filter)?
            .execute::<BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        assert_eq!(all, whole, "case {case} {filter}");
    }
    println!(
        "proven of provable, false then true: single {single:?} joint {joint:?} floats {floats:?}"
    );
    for [no, all_no, yes, all_yes] in [single, joint, floats] {
        assert!(
            no * 10 > all_no && yes * 5 > all_yes,
            "{no}/{all_no} {yes}/{all_yes}"
        );
    }
    Ok(())
}

#[test]
fn guarded_division_waits_for_its_guard() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let ratio = binary(NumericOperator::Div, lit(12_i32), col("a"));
    let filter = and(
        compare_with_mode(
            CompareOperator::NotEq,
            CompareMode::TOTAL_ORDER,
            col("a"),
            lit(0),
        ),
        and(
            compare_with_mode(CompareOperator::Gt, CompareMode::TOTAL_ORDER, ratio, lit(2)),
            is_null(col("b")),
        ),
    )
    .bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
    let order: Vec<_> = conditions.iter().map(Condition::must_follow).collect();
    assert_eq!(order, [0..0, 0..1, 0..0]);

    let rows = |values: &[i32]| {
        StructArray::try_from_iter([(
            "a",
            PrimitiveArray::from_option_iter(values.iter().copied().map(Some)).into_array(),
        )])
        .unwrap()
        .into_array()
    };
    let ratio = conditions.get(ConditionId(1));
    assert!(ratio.filter(&rows(&[0, 3, 6]), &mut ctx).is_err());
    let kept = ratio.filter(&rows(&[3, 6]), &mut ctx)?;
    assert_eq!(kept.iter().collect::<Vec<_>>(), [true, false]);
    Ok(())
}

#[test]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "One interval, including its boundaries, is the input."
)]
fn two_fields_prove_jointly_across_cuts() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let filter = compare_with_mode(
        CompareOperator::Lt,
        CompareMode::TOTAL_ORDER,
        col("a"),
        col("b"),
    )
    .bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
    let condition = conditions.get(ConditionId(0));
    let [first, second] = [0, 1].map(|f| Path::from(FieldOrdinal(f)));
    assert_eq!(
        condition.fields().cloned().collect::<Vec<_>>(),
        [first.clone(), second.clone()]
    );
    let mut table = |ends: [u64; 3], values: [(i32, i32); 3]| {
        let zones = values.map(|(min, max)| Zone {
            min: Some(min.into()),
            upper: Some(InclusiveUpper(max.into())),
            null_count: Some(0),
            ..Default::default()
        });
        let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
        ZoneTable::from_zones(dtype, ends.into(), &zones, &mut ctx)
    };
    let a = table([10, 20, 30], [(0, 9), (10, 19), (20, 29)])?;
    let b = table([10, 20, 30], [(10, 12), (15, 16), (5, 20)])?;
    let moved = table([10, 21, 30], [(10, 12), (15, 16), (5, 20)])?;
    let proof = condition.zones(&[(&first, &a), (&second, &b)], &mut ctx)?;
    assert_eq!(proof.proven_true.to_runs_vec(), [0..10]);
    assert_eq!(proof.proven_false.to_runs_vec(), [20..30]);
    let proof = condition.zones(&[(&first, &a), (&second, &moved)], &mut ctx)?;
    assert_eq!(proof.proven_true.to_runs_vec(), [0..10]);
    assert_eq!(proof.proven_false.to_runs_vec(), [20..30]);
    Ok(())
}

#[test]
fn strict_calls_can_still_have_fallible_arguments() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let dtype = root_dtype(Nullability::NonNullable);
    let tiny = DType::Primitive(PType::I8, Nullability::Nullable);
    let narrow = |name| cast(col(name), tiny.clone());
    let a = Path::from(FieldOrdinal(0));
    let table = ZoneTable::from_zones(
        DType::Primitive(PType::I32, Nullability::Nullable),
        [1, 2].into(),
        &[
            Zone {
                null_count: Some(1),
                ..Default::default()
            },
            Zone::default(),
        ],
        &mut ctx,
    )?;
    for (expr, verdict) in [
        (eq(narrow("a"), lit(1i8)), Some(false)),
        (not(eq(narrow("a"), lit(1i8))), Some(false)),
        (is_null(narrow("a")), Some(true)),
        (eq(narrow("a"), narrow("b")), None),
        (eq(narrow("b"), narrow("a")), None),
    ] {
        let filter = expr.bind(&dtype)?;
        let tests = Conditions::compile(&dtype, Some(&filter), &[])?;
        let c = tests.get(ConditionId(0));
        assert!(c.can_fail());
        let proof = c.prove(0..2, &[(&a, &table)], &mut ctx)?;
        assert_eq!(
            proof.reject.len(),
            u64::from(verdict == Some(false)),
            "{expr}"
        );
        assert_eq!(
            proof.accept.len(),
            u64::from(verdict == Some(true)),
            "{expr}"
        );
        assert!(proof.permits(1, true) && proof.permits(1, false));
    }
    Ok(())
}

/// Every rule about sets of values, one case each. The oracle checks that they are sound.
#[test]
fn values_decide_only_what_holds_for_all_rows() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let op = |op, value: i32| compare_with_mode(op, CompareMode::TOTAL_ORDER, col("a"), lit(value));
    let ratio = binary(NumericOperator::Div, lit(12_i32), col("a"));
    let (no, yes, open) = ((true, false), (false, true), (false, false));
    let nullable_root = root_dtype(Nullability::Nullable);
    let cases = [
        // An entry that passes may occur, whether it does or not.
        (op(CompareOperator::Eq, 3), vec![1, 2], false, no),
        (op(CompareOperator::Eq, 3), vec![1, 3], false, open),
        // Null does not pass, so all rows do only if there is none.
        (op(CompareOperator::Gt, 0), vec![1, 3], false, open),
        (op(CompareOperator::Gt, 0), vec![1, 3], true, yes),
        // Null passes, so no row does only if there is none.
        (is_null(col("a")), vec![1, 3], false, open),
        (is_null(col("a")), vec![1, 3], true, no),
        (is_null(col("a")), vec![], false, yes),
        (
            or(is_null(col("a")), op(CompareOperator::Gt, 0)),
            vec![1, 3],
            false,
            yes,
        ),
        // It would fail on an entry that a guard keeps out.
        (
            compare_with_mode(CompareOperator::Gt, CompareMode::TOTAL_ORDER, ratio, lit(2)),
            vec![0],
            true,
            open,
        ),
        (
            compare_with_mode(
                CompareOperator::Lt,
                CompareMode::TOTAL_ORDER,
                col("a"),
                col("b"),
            ),
            vec![0],
            true,
            open,
        ),
    ];
    for (expr, values, not_null, want) in cases {
        for (dtype, not_null) in [
            (root_dtype(Nullability::NonNullable), not_null),
            (nullable_root.clone(), false),
        ] {
            let filter = expr.bind(&dtype)?;
            let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
            let values =
                PrimitiveArray::from_option_iter(values.iter().copied().map(Some)).into_array();
            let condition = conditions.get(ConditionId(0));
            let mut prove = |valid| {
                let mut facts = Facts::default();
                if let Some(path) = condition.decided_by() {
                    facts.meet(
                        0..10,
                        &Runs::values(path.clone(), 10, Dictionary::from_array(&values)),
                    );
                    if valid {
                        let count = Zone {
                            null_count: Some(0),
                            ..Default::default()
                        };
                        let table = ZoneTable::from_zones(
                            values.dtype().clone(),
                            [10].into(),
                            &[count],
                            &mut ctx,
                        )
                        .unwrap();
                        facts.meet(
                            0..10,
                            &Runs::zones(path.clone(), 0, &table, &mut ctx).unwrap(),
                        );
                    }
                }
                condition
                    .judge(&facts, 0..10, false, &mut ctx)
                    .unwrap()
                    .answer()
            };
            let proof = prove(not_null);
            let got = (
                proof.proven_false.len() == 10,
                proof.proven_true.len() == 10,
            );
            if !dtype.is_nullable() {
                assert_eq!(got, want, "{expr}");
            } else {
                // Statistics of the field do not speak for rows whose struct is null.
                let claimed = prove(true);
                assert_eq!(
                    (claimed.proven_false, claimed.proven_true),
                    (proof.proven_false, proof.proven_true),
                    "{expr}"
                );
            }
        }
    }
    Ok(())
}

#[test]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "One interval, including its boundaries, is the input."
)]
fn dynamic_bound_tightens() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let field = DType::Primitive(PType::I32, Nullability::Nullable);
    let bound = Arc::new(AtomicI32::new(100));
    let live = Arc::clone(&bound);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Some(live.load(Atomic::SeqCst).into()),
        DType::Primitive(PType::I32, Nullability::NonNullable),
        true,
        col("a"),
    )
    .bind(&dtype)?;
    assert!(
        Conditions::compile(&dtype, Some(&filter), &[]).is_err(),
        "a filter that changes"
    );
    let conditions = Conditions::compile(&dtype, None, &[Advice::new(filter)?])?;
    let condition = conditions.get(ConditionId(0));
    assert!(condition.is_advice());
    let columns = ZoneColumns {
        min: Some(PrimitiveArray::from_iter([0_i32, 10, 20]).into_array()),
        upper: Some(InclusiveUpper(
            PrimitiveArray::from_iter([9_i32, 19, 29]).into_array(),
        )),
        null_count: Some(PrimitiveArray::from_iter([0_u64, 0, 0]).into_array()),
        ..Default::default()
    };
    let zones = ZoneTable::try_new(field, [10, 20, 30].into(), columns, &mut ctx)?;
    let before = condition.zones(&[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?;
    assert_eq!(before.proven_true.to_runs_vec(), [0..30]);
    assert!(before.proven_false.is_empty());
    bound.store(15, Atomic::SeqCst);
    let after = condition.zones(&[(&FieldOrdinal(0).into(), &zones)], &mut ctx)?;
    assert_eq!(after.proven_true.to_runs_vec(), [0..10]);
    assert_eq!(after.proven_false.to_runs_vec(), [20..30]);
    Ok(())
}

#[test]
fn null_in_a_literal_list_under_not() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
    let rows = StructArray::try_from_iter([(
        "a",
        PrimitiveArray::from_option_iter([Some(1_i32), Some(2), None]).into_array(),
    )])?
    .into_array();
    let list = lit(Scalar::list(
        Arc::new(dtype.clone()),
        vec![
            Scalar::from(1_i32).cast(&dtype)?,
            Scalar::null(dtype.clone()),
        ],
        Nullability::NonNullable,
    ));
    let point = |i: i32| Zone {
        min: Some(i.into()),
        upper: Some(InclusiveUpper(i.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        dtype,
        [1, 2, 3].into(),
        &[
            point(1),
            point(2),
            Zone {
                null_count: Some(1),
                ..Default::default()
            },
        ],
        &mut ctx,
    )?;
    let mode = CompareMode::TOTAL_ORDER;
    for expr in [
        InList.new_expr(mode, [col("a"), list.clone()]),
        ListContains.new_expr(mode, [list, col("a")]),
    ] {
        let filter = not(expr).bind(rows.dtype())?;
        let conditions = Conditions::compile(rows.dtype(), Some(&filter), &[])?;
        let c = conditions.get(ConditionId(0));
        let answer = c.zones(&[(c.fields().next().unwrap(), &table)], &mut ctx)?;
        for (i, yes) in c.filter(&rows, &mut ctx)?.iter().enumerate() {
            assert_eq!(answer.proven_true.contains(i as u64), yes);
            assert_eq!(answer.proven_false.contains(i as u64), !yes);
        }
    }
    Ok(())
}

#[test]
fn page_bounds_and_row_group_counts_work_together() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let root = root_dtype(Nullability::NonNullable);
    let expr = compare_with_mode(
        CompareOperator::Lt,
        CompareMode::TOTAL_ORDER,
        col("a"),
        lit(2),
    )
    .bind(&root)?;
    let cs = Conditions::compile(&root, Some(&expr), &[])?;
    let field = root.as_struct_fields().field_by_index(0).unwrap();
    let group = ZoneTable::from_zones(
        field.clone(),
        [12].into(),
        &[Zone {
            null_count: Some(0),
            ..Default::default()
        }],
        &mut ctx,
    )?;
    let pages = ZoneTable::from_zones(
        field,
        [4, 8, 12].into(),
        &[
            Zone {
                upper: Some(InclusiveUpper(1.into())),
                ..Default::default()
            },
            Zone::default(),
            Zone {
                min: Some(2.into()),
                ..Default::default()
            },
        ],
        &mut ctx,
    )?;
    let path = Path::from(FieldOrdinal(0));
    let claims = &crate::tests::work::ZONES;
    let before = claims.get();
    let result = cs
        .get(ConditionId(0))
        .prove_in(5, 13..16, &[(&path, &pages)], &mut ctx)?;
    assert_eq!(claims.get() - before, 1);
    assert_eq!(result.reject, RowSet::from_range(13..16));
    let runs = [
        Runs::zones(path.clone(), 5, &group, &mut ctx)?,
        Runs::zones(path.clone(), 5, &pages, &mut ctx)?,
    ];
    for order in [[0, 1], [1, 0]] {
        let mut facts = Facts::default();
        for i in order {
            facts.meet(5..17, &runs[i]);
        }
        let result = cs
            .get(ConditionId(0))
            .judge(&facts, 6..16, false, &mut ctx)?;
        assert_eq!(result.accept, RowSet::from_range(6..9));
        assert_eq!(result.reject, RowSet::from_range(13..16));
    }
    Ok(())
}

#[test]
fn promoted_child_probes_in_the_stored_type() -> VortexResult<()> {
    #[derive(Debug)]
    struct ContainsSeven;
    impl Membership for ContainsSeven {
        fn excludes(&self, clause: &MembershipClause) -> bool {
            clause
                .literals
                .iter()
                .all(|v| v.as_primitive().typed_value::<i32>() != Some(7))
        }
    }
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let wide = DType::Primitive(PType::I64, Nullability::NonNullable);
    let table = ZoneTable::from_zones(
        DType::Primitive(PType::I32, Nullability::NonNullable),
        [4].into(),
        &[Zone::default()],
        &mut ctx,
    )?
    .with_membership(ContainsSeven)
    .widen(&wide, &mut ctx)?;
    let inner = DType::struct_([("value", wide)], Nullability::Nullable);
    let root = DType::struct_([("parent", inner)], Nullability::NonNullable);
    let path = Path::from(&[FieldOrdinal(0), FieldOrdinal(0)][..]);
    for key in [7i64, 8] {
        let expr =
            vortex_expr::eq(vortex_expr::get_item("value", col("parent")), lit(key)).bind(&root)?;
        let cs = Conditions::compile(&root, Some(&expr), &[])?;
        let proof = cs.get(ConditionId(0)).zones(&[(&path, &table)], &mut ctx)?;
        assert_eq!(proof.proven_false.len(), if key == 7 { 0 } else { 4 });
    }
    Ok(())
}

#[test]
fn a_membership_index_is_asked_once_across_zones() -> VortexResult<()> {
    #[derive(Debug)]
    struct Absent(Arc<AtomicI32>);
    impl Membership for Absent {
        fn excludes(&self, _: &MembershipClause) -> bool {
            self.0.fetch_add(1, Atomic::Relaxed);
            true
        }
    }
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let root = root_dtype(Nullability::NonNullable);
    let expr = compare_with_mode(
        CompareOperator::Eq,
        CompareMode::TOTAL_ORDER,
        col("a"),
        lit(2),
    )
    .bind(&root)?;
    let cs = Conditions::compile(&root, Some(&expr), &[])?;
    let field = root.as_struct_fields().field_by_index(0).unwrap();
    let calls = Arc::new(AtomicI32::new(0));
    let table = ZoneTable::from_zones(
        field,
        [4, 8].into(),
        &[Zone::default(), Zone::default()],
        &mut ctx,
    )?
    .with_membership(Absent(calls.clone()));
    let path = Path::from(FieldOrdinal(0));
    let c = cs.get(ConditionId(0));
    let result = c.prove(5..13, &[(&path, &table)], &mut ctx)?;
    assert_eq!(result.reject, RowSet::from_range(5..13));
    assert_eq!(calls.swap(0, Atomic::Relaxed), 1);
    let mut facts = Facts::default();
    facts.meet(5..13, &Runs::zones(path.clone(), 5, &table, &mut ctx)?);
    assert_eq!(
        c.judge(&facts, 6..12, false, &mut ctx)?.reject,
        RowSet::from_range(6..12)
    );
    assert_eq!(calls.swap(0, Atomic::Relaxed), 1);
    // Meeting a dictionary materializes the map. Its index still applies.
    let values = PrimitiveArray::from_iter([1i32, 2, 3]).into_array();
    facts.meet(
        5..13,
        &Runs::values(path, 13, Dictionary::from_array(&values)),
    );
    assert_eq!(
        c.judge(&facts, 5..13, true, &mut ctx)?.reject,
        RowSet::from_range(5..13)
    );
    assert_eq!(calls.load(Atomic::Relaxed), 1);
    Ok(())
}

impl Table {
    fn rows(&self, at: &[usize]) -> Self {
        Self {
            ints: [0, 1].map(|i| at.iter().map(|&r| self.ints[i][r]).collect()),
            floats: at.iter().map(|&r| self.floats[r]).collect(),
            strings: at.iter().map(|&r| self.strings[r].clone()).collect(),
            validity: at.iter().map(|&r| self.validity[r]).collect(),
        }
    }

    fn is_null(&self, field: usize, row: usize) -> bool {
        match field {
            2 => self.floats[row].is_none(),
            3 => self.strings[row].is_none(),
            i => self.ints[i][row].is_none(),
        }
    }
}

/// A conjunct over one column. Division fails on the entry 0.
fn conjunct(rng: &mut Rng, mode: CompareMode, field: usize, depth: usize) -> Expression {
    if depth > 0 && rng.one_in(2) {
        let (a, b) = (
            conjunct(rng, mode, field, depth - 1),
            conjunct(rng, mode, field, depth - 1),
        );
        return match rng.below(3) {
            0 => not(a),
            1 => or(a, b),
            _ => and(a, b),
        };
    }
    let op = rng.pick(&OPS);
    match (field, rng.below(8)) {
        (_, 0) => is_null(col(NAMES[field])),
        (0, 1) => compare_with_mode(
            op,
            mode,
            binary(NumericOperator::Div, lit(12_i32), col("a")),
            lit(2_i32),
        ),
        (0, _) => compare_with_mode(op, mode, col("a"), lit(rng.below(8) as i32)),
        (2, _) => compare_with_mode(op, mode, col("f"), lit(rng.pick(&FLOATS))),
        _ => compare_with_mode(op, mode, col("s"), lit(rng.pick(&STRINGS))),
    }
}

#[test]
fn dictionary_evidence_matches_every_entry_that_a_zone_allows() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut rng = Rng(0x5DEE_CE66_D051_F00D);
    let root = root_dtype(Nullability::NonNullable);
    let (mut decided, mut fallible, mut by_bounds) = (0, 0, 0);
    for case in 0..3000 {
        let mode = CompareMode::new(rng.pick(&[FloatOrder::TotalOrder, FloatOrder::Ieee754]));
        let field = rng.pick(&[0, 2, 3]);
        let path = Path::from(FieldOrdinal(field));
        let rows = 1 + rng.below(40);
        // Entries that no row refers to can only withhold a proof.
        let spare = rng.below(6);
        let all = table(&mut rng, rows + spare, false);
        let mut seen = vec![];
        let order: Vec<_> = (0..rows + spare)
            .filter(|&r| {
                let v = match field {
                    2 => format!("{:?}", all.floats[r]),
                    3 => format!("{:?}", all.strings[r]),
                    i => format!("{:?}", all.ints[i][r]),
                };
                let new = !seen.contains(&v);
                if new {
                    seen.push(v)
                }
                new && (r >= rows || !all.is_null(field, r))
            })
            .collect();
        let entries = all.rows(&order);
        let input = entries.array(false, std::slice::from_ref(&path));
        let nothing = Table {
            ints: [vec![None], vec![None]],
            floats: vec![None],
            strings: vec![None],
            validity: vec![true],
        };
        let filter = (0..1 + rng.below(3))
            .map(|_| conjunct(&mut rng, mode, field, 2))
            .reduce(and)
            .unwrap();
        let conditions = Conditions::compile(&root, Some(&filter.bind(&root)?), &[])?;
        let ends = cuts(&mut rng, rows);
        let mut start = 0;
        let stats: Vec<_> = ends
            .iter()
            .map(|&end| {
                let rows = std::mem::replace(&mut start, end as usize)..end as usize;
                all.zone(&mut rng, field, rows)
            })
            .collect();
        let dtype = root.as_struct_fields().field_by_index(field).unwrap();
        let zones = Runs::zones(
            path.clone(),
            0,
            &ZoneTable::from_zones(dtype.clone(), ends.clone(), &stats, &mut ctx)?,
            &mut ctx,
        )?;
        let column = {
            let s = input.clone().execute::<StructArray>(&mut ctx)?;
            s.unmasked_field(0).clone()
        };
        let shared = Dictionary::from_array(&column);
        // Tiny runs need not pay to sort entries. Exercise completeness once a
        // previous large run has justified building the ordered index.
        if let Some(zone) = stats.iter().find(|z| z.min.is_some() || z.upper.is_some()) {
            shared.between(
                zone.min.as_ref(),
                zone.upper.as_ref().map(|upper| &upper.0),
                u64::MAX,
                &mut ctx,
            )?;
        }
        for c in conditions.iter() {
            if c.fields().count() != 1 {
                continue;
            }
            let hits = c.filter(&input, &mut ctx);
            let null = c.filter(&nothing.array(false, std::slice::from_ref(&path)), &mut ctx);
            let rows_input = all
                .rows(&(0..rows).collect::<Vec<_>>())
                .array(false, std::slice::from_ref(&path));
            for (zoned, first) in [(false, false), (true, false), (true, true)] {
                let values = Runs::values(path.clone(), rows as u64, shared.clone());
                let mut facts = Facts::default();
                if zoned && first {
                    facts.meet(0..rows as u64, &zones);
                }
                facts.meet(0..rows as u64, &values);
                if zoned && !first {
                    facts.meet(0..rows as u64, &zones);
                }
                let proof = c.judge(&facts, 0..rows as u64, false, &mut ctx)?.answer();
                if c.fallible {
                    fallible += 1;
                    // A trial on unused entries can fail. Only the all-null
                    // zones can be decided without evaluating this division.
                    for row in 0..rows as u64 {
                        if proof.proven_false.contains(row) || proof.proven_true.contains(row) {
                            let i = ends.partition_point(|&end| end <= row);
                            let start = i.checked_sub(1).map_or(0, |j| ends[j]);
                            assert!(zoned && stats[i].null_count == Some(ends[i] - start));
                            assert_eq!(
                                proof.proven_true.contains(row),
                                null.as_ref().unwrap().value(0)
                            );
                        }
                    }
                    continue;
                }
                let (hits, null) = (hits.as_ref().unwrap(), null.as_ref().unwrap().value(0));
                let exact = c.filter(&rows_input, &mut ctx)?;
                for row in 0..rows {
                    let zone = &stats[ends.partition_point(|&end| end <= row as u64)];
                    let from = ends[..ends.partition_point(|&end| end <= row as u64)]
                        .last()
                        .map_or(0, |&e| e);
                    let len = ends[ends.partition_point(|&end| end <= row as u64)] - from;
                    let nulls = if zoned { zone.null_count } else { None };
                    let mut possible = vec![];
                    let mut free = vec![];
                    for e in 0..order.len() {
                        if entries.is_null(field, e) || nulls == Some(len) {
                            continue;
                        }
                        let v = column.execute_scalar(e, &mut ctx)?;
                        free.push(hits.value(e));
                        // The order of floats belongs to the host, so only their counts join.
                        if zoned
                            && field != 2
                            && (zone.min.as_ref().is_some_and(|lo| v < *lo)
                                || zone.upper.as_ref().is_some_and(|hi| v > hi.0))
                        {
                            continue;
                        }
                        possible.push(hits.value(e));
                    }
                    if nulls != Some(0) {
                        possible.push(null);
                        free.push(null);
                    }
                    let (no, yes) = (
                        proof.proven_false.contains(row as u64),
                        proof.proven_true.contains(row as u64),
                    );
                    let context = || {
                        format!(
                            "case {case} row {row} zoned {zoned} {} {zone:?} {possible:?}",
                            c.expr()
                        )
                    };
                    assert!(
                        !(no && exact.value(row)) && !(yes && !exact.value(row)),
                        "{}",
                        context()
                    );
                    let settled =
                        |p: &[bool]| p.first().is_some_and(|&v| p.iter().all(|&w| w == v));
                    if settled(&possible) {
                        assert!(if possible[0] { yes } else { no }, "missed: {}", context());
                        decided += 1;
                        by_bounds += usize::from(!settled(&free));
                    }
                }
            }
        }
    }
    println!("decided {decided}, only with the bounds {by_bounds}, fallible {fallible}");
    assert!(decided > 10_000 && by_bounds > 1000 && fallible > 100);
    Ok(())
}

#[test]
fn a_dictionary_is_evaluated_once_per_conjunct_whatever_the_zones() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let root = root_dtype(Nullability::NonNullable);
    let rows = 1_u64 << 16;
    let path = Path::from(FieldOrdinal(0));
    let field = root.as_struct_fields().field_by_index(0).unwrap();
    let op = |op, v| compare_with_mode(op, CompareMode::TOTAL_ORDER, col("a"), lit(v));
    let filter = and(
        op(CompareOperator::NotEq, 7),
        or(op(CompareOperator::Lt, 3), op(CompareOperator::Gt, 5)),
    )
    .bind(&root)?;
    for (entries, probes) in [(16, 16), (1024, 0), (4096, 0)] {
        for zones in [1, 64, 4096] {
            for pieces in [1, 16] {
                let conditions = Conditions::compile(&root, Some(&filter), &[])?;
                assert_eq!(conditions.iter().count(), 2);
                let dict = Dictionary::from_array(
                    &PrimitiveArray::from_option_iter((0..entries).map(Some)).into_array(),
                );
                let zone = Zone {
                    min: Some(1.into()),
                    upper: Some(InclusiveUpper(12.into())),
                    null_count: Some(0),
                    ..Default::default()
                };
                let ends = (1..=zones).map(|i| i * rows / zones).collect::<Vec<_>>();
                let table = Arc::new(ZoneTable::from_zones(
                    field.clone(),
                    ends.into(),
                    &vec![zone; zones as usize],
                    &mut ctx,
                )?);
                TRIALS.set(0);
                BITMAP_EVALS.set(0);
                crate::tests::work::PROBES.set(0);
                for piece in 0..pieces {
                    let span = piece * rows / pieces..(piece + 1) * rows / pieces;
                    let mut facts = Facts::default();
                    facts.meet(
                        span.clone(),
                        &Runs::zones(path.clone(), 0, &table, &mut ctx)?,
                    );
                    facts.meet(
                        span.clone(),
                        &Runs::values(path.clone(), rows, dict.clone()),
                    );
                    for c in conditions.iter() {
                        let answer = c.judge(&facts, span.clone(), false, &mut ctx)?;
                        assert!(answer.accept.is_empty() && answer.reject.is_empty());
                    }
                }
                assert_eq!(
                    (TRIALS.get(), BITMAP_EVALS.get()),
                    (2, 2),
                    "{entries} entries, {zones} zones, {pieces} pieces"
                );
                // The order of the entries is found once too, and only where it is cheap beside the codes.
                assert_eq!(
                    crate::tests::work::PROBES.get(),
                    probes,
                    "{entries} entries, {zones} zones, {pieces} pieces"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn joint_dictionary_exclusion_tracks_the_live_text_bound() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let dtype = root_dtype(Nullability::NonNullable);
    let entries = VarBinViewArray::from_iter_nullable_str([Some(""), Some("z")]).into_array();
    let dict = Dictionary::from_array(&entries);
    let flat = VarBinViewArray::from_iter_nullable_str([Some(""), None, Some("z")]).into_array();
    let edge = Arc::new(AtomicI32::new(0));
    let live = edge.clone();
    let cutoff = dynamic(
        CompareOperator::Lte,
        move || {
            let value = if live.load(Atomic::SeqCst) == 0 {
                "z"
            } else {
                "m"
            };
            Scalar::from(value).into_value()
        },
        DType::Utf8(Nullability::NonNullable),
        true,
        col("s"),
    );
    let nonempty = not(eq(col("s"), lit("")));
    for allow_null in [false, true] {
        edge.store(0, Atomic::SeqCst);
        let predicate = |expr| {
            if allow_null {
                or(is_null(col("s")), expr)
            } else {
                expr
            }
        };
        let filter = predicate(nonempty.clone()).bind(&dtype)?;
        let required = and(predicate(nonempty.clone()), predicate(cutoff.clone())).bind(&dtype)?;
        let local = Conditions::build(
            &mut Fields::new(&dtype),
            Some(&required),
            &[],
            Reading::Strip,
        )?;
        let advice = Advice::new(predicate(cutoff.clone()).bind(&dtype)?)?;
        let tests = Conditions::compile(&dtype, Some(&filter), &[advice])?;
        let test = tests.get(ConditionId(0));
        let hint = tests.get(ConditionId(1));
        for generation in [0, 1] {
            edge.store(generation, Atomic::SeqCst);
            let left = test.filter_column(&flat, None, &mut ctx)?;
            let right = hint.filter_column(&flat, None, &mut ctx)?;
            let empty = (&left & &right).all_false();
            assert_eq!(empty, generation == 1 && !allow_null);
            assert_eq!(
                tests.excludes_dictionary(test, &dict, |_| None, &mut ctx),
                empty
            );
            let snapshot = Arc::new(local.get(ConditionId(1)).freeze(&mut Snapshot::default())?);
            assert_eq!(
                local.excludes_dictionary(
                    local.get(ConditionId(0)),
                    &dict,
                    |_| Some(snapshot.clone()),
                    &mut ctx,
                ),
                empty
            );
        }
    }
    Ok(())
}

#[test]
fn dictionary_test_distinguishes_null_codes_and_unreferenced_values() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let codes = PrimitiveArray::from_option_iter([Some(1u32), None, Some(2), Some(1)]);
    let values = PrimitiveArray::from_option_iter([Some(0i32), Some(3), None]);
    let dict = DictArray::try_new(codes.into_array(), values.into_array())?.into_array();
    let greater =
        |x| compare_with_mode(CompareOperator::Gt, CompareMode::TOTAL_ORDER, x, lit(2i32));
    for (expr, expected) in [
        (is_null(col("a")), vec![1, 2]),
        (greater(col("a")), vec![0, 3]),
        // Division by the unused zero would fail.
        (
            greater(binary(NumericOperator::Div, lit(12i32), col("a"))),
            vec![0, 3],
        ),
    ] {
        let filter = expr.bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
        let c = conditions.get(ConditionId(0));
        assert_eq!(
            c.filter_column(&dict, None, &mut ctx)?,
            Mask::from_indices(4, expected)
        );
    }
    Ok(())
}

#[test]
fn sliced_runs_of_dictionary_codes_match_flat_rows() -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = root_dtype(Nullability::NonNullable);
    let entries = PrimitiveArray::from_option_iter([Some(7i32), None]).into_array();
    let dict = Dictionary::from_array(&entries);
    let codes = RunEnd::try_new_offset_length(
        PrimitiveArray::from_iter([64u32, 78, 147, 300]).into_array(),
        PrimitiveArray::from_option_iter([Some(0u16), None, Some(1), Some(0)]).into_array(),
        57,
        146,
        &mut ctx,
    )?
    .into_array();
    let array = dict.bind(codes, &mut ctx)?;
    assert!(array.as_::<Dict>().codes().is::<RunEnd>());
    for expr in [is_null(col("a")), not(is_null(col("a")))] {
        let filter = expr.bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[])?;
        let c = conditions.get(ConditionId(0));
        let flat = array
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .into_array();
        let expected = c.filter_column(&flat, None, &mut ctx)?;
        BITMAP_EVALS.set(0);
        NULL_TRIALS.set(0);
        for _ in 0..2 {
            assert_eq!(c.filter_column(&array, Some(&dict), &mut ctx)?, expected);
        }
        assert_eq!((BITMAP_EVALS.take(), NULL_TRIALS.take()), (1, 1));
    }
    Ok(())
}

#[test]
fn shared_bound_in_list_lambda() -> VortexResult<()> {
    let reads = Arc::new(AtomicI32::new(0));
    let source = reads.clone();
    let dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let check = dynamic(
        CompareOperator::Lt,
        move || Some(i64::from(source.fetch_add(1, Atomic::Relaxed)).into()),
        dt.clone(),
        false,
        vortex_expr::var("x"),
    );
    let body = and(check.clone(), check);
    let list = DType::List(Arc::new(dt), Nullability::NonNullable);
    let expr = vortex_functions::expr::list_transform(
        vortex_expr::root(),
        vortex_expr::Lambda::new(["x"], body)?,
    )
    .bind(&list)?;
    let _ = snapshot_dynamic_expr(&expr)?;
    assert_eq!(reads.load(Atomic::Relaxed), 1);
    Ok(())
}

#[derive(Debug, Default)]
struct Tightening(AtomicI32);

impl std::fmt::Display for Tightening {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("tightening")
    }
}

impl vortex_functions::dynamic_expression::DynamicExpressionSource for Tightening {
    fn generation(&self) -> u64 {
        self.0.load(Atomic::Relaxed) as u64
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let limit = 10 - self.0.fetch_add(1, Atomic::Relaxed);
        vortex_expr::lt(col("0"), lit(limit)).bind(scope)
    }
}

#[test]
fn shared_predicate_uses_one_bound_for_different_arguments() -> VortexResult<()> {
    let source = Arc::new(Tightening::default());
    let check = |arg| vortex_functions::expr::dynamic_expression(source.clone(), vec![col(arg)]);
    let dtype = root_dtype(Nullability::NonNullable);
    let expr = and(check("a"), check("b")).bind(&dtype)?;
    let frozen = snapshot_dynamic_expr(&expr)?;
    assert_eq!(source.0.load(Atomic::Relaxed), 1);
    assert!(!is_dynamic(&frozen));
    Ok(())
}

#[test]
fn mutable_predicates_wait_for_their_guards() -> VortexResult<()> {
    let expr =
        vortex_functions::expr::dynamic_expression(Arc::new(Tightening::default()), vec![col("a")])
            .bind(&root_dtype(Nullability::NonNullable))?;
    assert!(may_fail(&expr));
    Ok(())
}

#[derive(Debug)]
struct Nested(Arc<AtomicI32>);
impl std::fmt::Display for Nested {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("nested")
    }
}

impl vortex_functions::dynamic_expression::DynamicExpressionSource for Nested {
    fn generation(&self) -> u64 {
        0
    }
    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let limit = self.0.clone();
        dynamic(
            CompareOperator::Lt,
            move || Some(limit.load(Atomic::Relaxed).into()),
            DType::Primitive(PType::I32, Nullability::NonNullable),
            true,
            col("0"),
        )
        .bind(scope)
    }
}

#[test]
fn predicate_readers_release_cached_leaf_bodies() -> VortexResult<()> {
    let n = Arc::new(AtomicI32::new(12));
    let dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let predicate = Predicate::new(&[DType::List(Arc::new(dt), Nullability::NonNullable)]);
    let leaf = vortex_functions::expr::dynamic_expression(
        Arc::new(Nested(n.clone())),
        vec![vortex_expr::var("x")],
    );
    let lambda = vortex_expr::Lambda::new(["x"], leaf)?;
    let checks = vortex_functions::expr::list_transform(col("0"), lambda);
    let any = vortex_functions::expr::in_list(lit(true), checks);
    predicate.set(any.bind(predicate.scope())?, vec![])?;
    let owners = Arc::strong_count(&n);
    let reader = predicate.current(predicate.scope())?;
    snapshot_dynamic_expr(&reader)?;
    // The cached comparison holds the limit only for the reader's lifetime.
    assert!(Arc::strong_count(&n) > owners);
    drop(reader);
    assert_eq!(Arc::strong_count(&n), owners);
    Ok(())
}

#[test]
fn nested_bounds_can_change_under_a_stable_predicate() -> VortexResult<()> {
    let n = Arc::new(AtomicI32::new(12));
    let dtype = root_dtype(Nullability::NonNullable);
    let expr =
        vortex_functions::expr::dynamic_expression(Arc::new(Nested(n.clone())), vec![col("a")])
            .bind(&dtype)?;
    let conditions = Conditions::compile(&dtype, None, &[Advice::new(expr)?])?;
    let c = conditions.get(ConditionId(0));
    let before = c.generation();
    n.store(7, Atomic::Relaxed);
    assert!(c.generation() > before);
    Ok(())
}

#[test]
fn ranking_must_have_a_stable_order() -> VortexResult<()> {
    let expr = dynamic(
        CompareOperator::Lt,
        || Some(1i32.into()),
        DType::Primitive(PType::I32, Nullability::NonNullable),
        true,
        col("a"),
    )
    .bind(&root_dtype(Nullability::NonNullable))?;
    assert!(
        !crate::scan::OrderKey {
            expr,
            descending: false,
            nulls_first: false
        }
        .supported()
    );
    Ok(())
}

thread_local!(pub(super) static REBUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });

#[test]
fn unchanged_advice_does_not_rebuild() -> VortexResult<()> {
    let n = Arc::new(AtomicI32::new(12));
    let dtype = root_dtype(Nullability::NonNullable);
    let expr =
        vortex_functions::expr::dynamic_expression(Arc::new(Nested(n.clone())), vec![col("a")])
            .bind(&dtype)?;
    let conditions = Conditions::build(
        &mut Fields::new(&dtype),
        None,
        &[Advice::new(expr)?],
        Reading::Advice,
    )?;
    REBUILDS.set(0);
    for limit in [12, 12, 10, 10, 10, 7, 7, 7] {
        n.store(limit, Atomic::Relaxed);
        conditions.refresh();
    }
    assert_eq!(REBUILDS.get(), 2);
    assert_eq!(conditions.get(ConditionId(0)).revision(), 2);
    Ok(())
}

#[test]
fn single_zone_matches_rebuilt_claims() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let floats = [
        (None, None),
        (Some(-0.0f64), Some(0)),
        (Some(3.5), Some(1)),
        (Some(f64::NAN), Some(1)),
        (Some(-2.5), Some(0)),
        (Some(7.0), None),
    ]
    .map(|(value, nan_count)| Zone {
        min: value.map(Scalar::from),
        upper: value.map(|v| InclusiveUpper(v.into())),
        min_exact: true,
        max_exact: true,
        nan_count,
        null_count: Some(u64::from(value.is_none())),
        ..Zone::default()
    });
    let integers = [
        Zone::default(),
        Zone {
            sum: Some(12i64.into()),
            distinct_count: Some(2),
            estimated_distinct: Some(3),
            null_count: Some(1),
            min: Some(5i64.into()),
            upper: Some(InclusiveUpper(7i64.into())),
            ..Zone::default()
        },
    ];
    for (ptype, zones) in [(PType::F64, &floats[..]), (PType::I64, &integers[..])] {
        let dtype = DType::Primitive(ptype, Nullability::Nullable);
        let ends = (1..=zones.len()).map(|i| (i * i) as u64).collect();
        let table =
            ZoneTable::from_zones(dtype.clone(), ends, zones, &mut ctx)?.including_parent_nulls();
        assert!(table.single_zone(zones.len()).is_err());
        for i in 0..zones.len() {
            let view = table.single_zone(i)?;
            let old = ZoneTable::from_zones(
                dtype.clone(),
                [2 * i as u64 + 1].into(),
                &[table.claim(i, &mut ctx)?],
                &mut ctx,
            )?;
            assert!(view.includes_parent_nulls);
            assert_eq!(view.row_ends(), old.row_ends());
            assert_eq!(view.exact_bounds().is_some(), old.exact_bounds().is_some());
            let actual = view.claim(0, &mut ctx)?;
            let expected = old.claim(0, &mut ctx)?;
            assert_eq!(actual.min_exact, expected.min_exact);
            assert_eq!(actual.max_exact, expected.max_exact);
            assert_eq!(actual.null_count, expected.null_count);
            assert_eq!(actual.nan_count, expected.nan_count);
            assert_eq!(actual.sum, expected.sum);
            assert_eq!(actual.distinct_count, expected.distinct_count);
            assert_eq!(actual.estimated_distinct, expected.estimated_distinct);
            if ptype == PType::F64 {
                let bits = |s: Scalar| s.as_primitive().typed_value::<f64>().unwrap().to_bits();
                assert_eq!(actual.min.map(bits), expected.min.map(bits));
                assert_eq!(
                    actual.upper.map(|v| bits(v.0)),
                    expected.upper.map(|v| bits(v.0))
                );
            }
        }
    }
    Ok(())
}
