//! Enumerate physical values compatible with each prefix, independently
//! of the evaluator. s may hide any x. A positive partial null count
//! constrains neither individual row of a non-uniform zone.
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering::SeqCst};

use scandal::FieldOrdinal;
use scandal::kernel::RowSet;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::{
    Expression, ScalarFnExprExt, and, col, compare_with_mode, get_item, lit, not, or,
};
use vortex_functions::expr::{dynamic, is_null};
use vortex_functions::list_contains::InList;

use crate::condition::{
    Advice, ConditionId, Conditions, Dictionary, InclusiveUpper, Runs, Zone, ZoneTable,
};
use crate::fields::Path;
use crate::region::Rows;

struct Rng(u64);
impl Rng {
    fn draw(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) as usize % n
    }
    fn expr(&mut self, depth: usize) -> Predicate {
        let f = self.draw(2);
        match self.draw(if depth == 0 { 5 } else { 9 }) {
            0 => Predicate::Null(f),
            1 => Predicate::In(f),
            2 => Predicate::Less,
            3 | 4 => Predicate::Greater(f, self.draw(3) as i32 - 1),
            5 => Predicate::Not(Box::new(self.expr(depth - 1))),
            _ => Predicate::Pair(
                self.draw(2) == 1,
                Box::new([self.expr(depth - 1), self.expr(depth - 1)]),
            ),
        }
    }
}

#[derive(Debug)]
enum Predicate {
    Null(usize),
    In(usize),
    Less,
    Greater(usize, i32),
    Not(Box<Self>),
    Pair(bool, Box<[Self; 2]>),
}

impl Predicate {
    fn expression(&self) -> Expression {
        let field = |f| {
            if f == 0 {
                col("a")
            } else {
                get_item("x", col("s"))
            }
        };
        let mode = CompareMode::TOTAL_ORDER;
        match self {
            Self::Null(f) => is_null(field(*f)),
            Self::In(f) => {
                let list = Scalar::list(
                    Arc::new(DType::Primitive(PType::I32, Nullability::NonNullable)),
                    vec![(-1).into(), 1.into()],
                    Nullability::NonNullable,
                );
                InList.new_expr(mode, [field(*f), lit(list)])
            }
            Self::Less => compare_with_mode(CompareOperator::Lt, mode, field(0), field(1)),
            Self::Greater(f, v) => compare_with_mode(CompareOperator::Gt, mode, field(*f), lit(*v)),
            Self::Not(p) => not(p.expression()),
            Self::Pair(b, p) => {
                if *b {
                    and(p[0].expression(), p[1].expression())
                } else {
                    or(p[0].expression(), p[1].expression())
                }
            }
        }
    }

    // Each comparison may see a different value of an interval. Enumerate
    // its SQL results independently, including both sides of a path comparison.
    fn possible(&self, rows: &[[Value; 2]]) -> Vec<Option<bool>> {
        let mut outcomes = match self {
            Self::Not(p) => p
                .possible(rows)
                .into_iter()
                .map(|r| r.map(|b| !b))
                .collect(),
            Self::Pair(and, p) => {
                let mut out = vec![];
                for a in p[0].possible(rows) {
                    for b in p[1].possible(rows) {
                        out.push(if [a, b].contains(&Some(!and)) {
                            Some(!and)
                        } else {
                            a.and(b)
                        });
                    }
                }
                out
            }
            _ => rows.iter().map(|r| self.eval(*r)).collect(),
        };
        outcomes.sort_unstable();
        outcomes.dedup();
        outcomes
    }

    fn eval(&self, v: [Option<i32>; 2]) -> Option<bool> {
        Some(match self {
            Self::Null(f) => v[*f].is_none(),
            Self::In(f) => [-1, 1].contains(&v[*f]?),
            Self::Less => v[0]? < v[1]?,
            Self::Greater(f, x) => v[*f]? > *x,
            Self::Not(p) => !p.eval(v)?,
            Self::Pair(and, p) => {
                let [a, b] = [p[0].eval(v), p[1].eval(v)];
                if [a, b].contains(&Some(!and)) {
                    !and
                } else {
                    a?;
                    b?;
                    *and
                }
            }
        })
    }
}

const N: usize = 4;
type Value = Option<i32>;
type Row = [Value; 3];

struct Event {
    field: usize,
    path: Path,
    table: Option<ZoneTable>,
    dict: Option<ArrayRef>,
    allowed: [Vec<Value>; N],
}

impl Event {
    fn new(
        rng: &mut Rng,
        data: &[Row; N],
        field: usize,
        ty: DType,
        kind: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        let path = match field {
            0 => FieldOrdinal(0).into(),
            1 => Path::from(&[FieldOrdinal(1), FieldOrdinal(0)][..]),
            _ => FieldOrdinal(1).into(),
        };
        // Constants and possible bounds lie strictly inside this range.
        let mut allowed = std::array::from_fn(|_| {
            std::iter::once(None)
                .chain((-4..=4).map(Some))
                .collect::<Vec<_>>()
        });
        let mut dict = None;
        let mut table = None;
        if kind == 2 && field != 2 {
            let mut values: Vec<_> = data.iter().filter_map(|v| v[field]).collect();
            values.push(rng.draw(5) as i32 - 2);
            for a in &mut allowed {
                a.retain(|v| v.is_none_or(|x| values.contains(&x)))
            }
            dict = Some(PrimitiveArray::from_iter(values).into_array());
        } else {
            let mut start = 0;
            let mut ends = vec![];
            let mut zones = vec![];
            while start < N {
                let end = (start + 1 + rng.draw(3)).min(N);
                let vals = data[start..end].iter().map(|r| r[field]);
                let n = vals.clone().filter(Option::is_none).count();
                let counts = field == 2 || kind == 1 || rng.draw(2) == 0;
                let lo = (field != 2 && kind != 1 && rng.draw(4) != 0)
                    .then(|| vals.clone().flatten().min())
                    .flatten();
                let hi = (field != 2 && kind != 1 && rng.draw(4) != 0)
                    .then(|| vals.flatten().max())
                    .flatten();
                for a in &mut allowed[start..end] {
                    a.retain(|v| match v {
                        None => !counts || n > 0,
                        Some(x) => {
                            (!counts || n < end - start)
                                && lo.is_none_or(|l| *x >= l)
                                && hi.is_none_or(|h| *x <= h)
                        }
                    });
                }
                zones.push(Zone {
                    min: lo.map(Into::into),
                    upper: hi.map(|h| InclusiveUpper(h.into())),
                    null_count: counts.then_some(n as u64),
                    ..Default::default()
                });
                ends.push(end as u64);
                start = end;
            }
            table = Some(ZoneTable::from_zones(ty, ends.into(), &zones, ctx)?);
        }
        Ok(Self {
            field,
            path,
            table,
            dict,
            allowed,
        })
    }

    fn apply(
        &self,
        rows: &mut Rows,
        conditions: &Conditions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let runs = if let Some(t) = &self.table {
            Runs::zones(self.path.clone(), 7, t, ctx)?
        } else {
            Runs::values(
                self.path.clone(),
                11,
                Dictionary::from_array(self.dict.as_ref().unwrap()),
            )
        };
        rows.learn(7..11, &runs, None, conditions, ctx);
        Ok(())
    }
}

struct Case {
    seed: u64,
    expr: Predicate,
    conditions: Conditions,
    bound: Option<Arc<AtomicI32>>,
    events: Vec<Event>,
    decisions: [Option<[Option<bool>; N]>; 32],
}

impl Case {
    fn oracle(&self, seen: usize, i: usize) -> Option<bool> {
        if i == 2 && (self.bound.is_some() || seen & 16 != 0) {
            return Some(false);
        }
        let mut domain: [Vec<Value>; 3] =
            std::array::from_fn(|_| std::iter::once(None).chain((-4..=4).map(Some)).collect());
        for (j, e) in self.events.iter().enumerate() {
            if seen & (1 << j) != 0 {
                domain[e.field].retain(|v| e.allowed[i].contains(v))
            }
        }
        let mut decision = None;
        for &a in &domain[0] {
            for &x in &domain[1] {
                for &s in &domain[2] {
                    let pass = self.expr.eval([a, s.and(x)]) == Some(true)
                        || self.bound.is_some()
                            && a.is_some_and(|v| v < if seen & 16 != 0 { 0 } else { 2 });
                    if pass && self.bound.is_some() {
                        return None;
                    }
                    if decision == Some(!pass) {
                        return None;
                    }
                    decision = Some(pass);
                }
            }
        }
        decision
    }

    // Completeness under interval semantics. Only a dictionary for a
    // single-field condition enumerates the same integer at every occurrence.
    fn interval(&self, seen: usize, i: usize) -> Option<bool> {
        if i == 2 && (self.bound.is_some() || seen & 16 != 0) {
            return Some(false);
        }
        let single = self.conditions.get(ConditionId(0)).fields().len() == 1;
        let mut domain: [Vec<Value>; 3] =
            std::array::from_fn(|_| std::iter::once(None).chain((-4..=4).map(Some)).collect());
        for (j, e) in self.events.iter().enumerate() {
            if seen & (1 << j) == 0 {
                continue;
            }
            if e.dict.is_some() {
                if single && self.conditions.get(ConditionId(0)).decided_by() == Some(&e.path) {
                    return self.oracle(seen, i);
                }
                continue;
            }
            domain[e.field].retain(|v| e.allowed[i].contains(v));
        }
        let mut rows = vec![];
        for &a in &domain[0] {
            for &x in &domain[1] {
                for &s in &domain[2] {
                    rows.push([a, s.and(x)])
                }
            }
        }
        let mut out = vec![];
        for valid in [true, false] {
            let part: Vec<_> = rows
                .iter()
                .copied()
                .filter(|r| {
                    if !single {
                        return valid;
                    }
                    let col = self.conditions.get(ConditionId(0)).fields().next().unwrap()[0].0;
                    r[col].is_some() == valid
                })
                .collect();
            if part.is_empty() {
                continue;
            }
            if self.bound.is_some()
                && part
                    .iter()
                    .any(|r| r[0].is_some_and(|x| x < if seen & 16 != 0 { 0 } else { 2 }))
            {
                return None;
            }
            out.extend(self.expr.possible(&part));
        }
        if !out.contains(&Some(true)) {
            Some(false)
        } else if self.bound.is_none() && out.iter().all(|r| *r == Some(true)) {
            Some(true)
        } else {
            None
        }
    }

    fn visit(&mut self, seen: usize, rows: Rows, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        for j in 0..5 {
            let next = seen | (1 << j);
            if seen == next {
                continue;
            }
            let mut branch = rows.clone();
            // A cut can land inside any zone, before or after deletion.
            let mut left = branch.take(8 + (next as u64 + self.seed) % 3);
            left.parts.append(&mut branch.parts);
            left.span.end = 11;
            let mut branch = left;
            if let Some(bound) = &self.bound {
                bound.store(if next & 16 != 0 { 0 } else { 2 }, SeqCst);
            }
            if j == 4 && self.bound.is_some() {
                branch.tighten(&self.conditions, ctx);
            } else if j == 4 {
                branch.change(9..10, |s| s.known.exclude(&RowSet::from_range(9..10)));
            } else {
                self.events[j].apply(&mut branch, &self.conditions, ctx)?;
                if j == 3 {
                    self.events[j].apply(&mut branch, &self.conditions, ctx)?
                }
            }
            let live = branch.selected(None);
            let open = branch.selected(Some(ConditionId(0)));
            let got = std::array::from_fn(|i| {
                let row = i as u64 + 7;
                (!open.contains(row)).then(|| live.contains(row))
            });
            if let Some(previous) = self.decisions[next] {
                assert_eq!(
                    got, previous,
                    "order seed {} {:?} prefix {next}",
                    self.seed, self.expr
                );
            } else {
                for (i, answer) in got.iter().enumerate() {
                    let exact = self.oracle(next, i);
                    let required = self.interval(next, i);
                    if required.is_some() {
                        assert_eq!(
                            *answer, required,
                            "incomplete at seed {} {:?} prefix {next} row {i}",
                            self.seed, self.expr
                        );
                    }
                    if answer.is_some() {
                        assert_eq!(
                            *answer, exact,
                            "seed {} {:?} prefix {next} row {i}",
                            self.seed, self.expr
                        );
                    }
                }
                self.decisions[next] = Some(got);
            }
            self.visit(next, branch, ctx)?;
        }
        Ok(())
    }
}

#[test]
fn lattice_permutations() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let n = Nullability::Nullable;
    let int = DType::Primitive(PType::I32, n);
    let s = DType::Struct(
        StructFields::new(["x"].into_iter().collect(), vec![int.clone()]),
        n,
    );
    let dtype = DType::Struct(
        StructFields::new(
            ["a", "s"].into_iter().collect(),
            vec![int.clone(), s.clone()],
        ),
        Nullability::NonNullable,
    );
    for seed in 1..=128 {
        let mut rng = Rng(seed * 12345679);
        let data = std::array::from_fn(|_| {
            std::array::from_fn(|_| (rng.draw(4) != 0).then(|| rng.draw(5) as i32 - 2))
        });
        let expr = match seed {
            1 => Predicate::Null(1),
            2 => Predicate::Less,
            _ => rng.expr(3),
        };
        // Keep ANDs inside the conjunct.
        let filter = not(not(expr.expression())).bind(&dtype)?;
        let conditions = Conditions::compile(&dtype, Some(&filter), &[], &session)?;
        let events = [0, 1, 2, rng.draw(2)]
            .into_iter()
            .enumerate()
            .map(|(j, f)| {
                let kind = if j == 3 {
                    1
                } else if seed < 3 {
                    0
                } else {
                    rng.draw(3)
                };
                Event::new(
                    &mut rng,
                    &data,
                    f,
                    if f == 2 { s.clone() } else { int.clone() },
                    kind,
                    &mut ctx,
                )
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut case = Case {
            seed,
            expr,
            conditions,
            events,
            bound: None,
            decisions: [None; 32],
        };
        let mut rows = Rows::new(7..11);
        rows.initialize(&case.conditions, &mut ctx);
        case.visit(0, rows, &mut ctx)?;
        if seed <= 32 {
            let bound = Arc::new(AtomicI32::new(2));
            let live = bound.clone();
            let lt = dynamic(
                CompareOperator::Lt,
                move || Some(live.load(SeqCst).into()),
                DType::Primitive(PType::I32, Nullability::NonNullable),
                true,
                col("a"),
            );
            let expr = or(case.expr.expression(), lt).bind(&dtype)?;
            case.conditions = Conditions::compile(&dtype, None, &[Advice::new(expr)?], &session)?;
            case.bound = Some(bound);
            case.decisions.fill(None);
            let mut rows = Rows::new(7..11);
            rows.change(9..10, |s| s.known.exclude(&RowSet::from_range(9..10)));
            rows.initialize(&case.conditions, &mut ctx);
            case.visit(0, rows, &mut ctx)?;
        }
    }
    Ok(())
}
