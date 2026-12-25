//! Tables, predicates and their brute-force meaning. Shares no evaluation code with the engine.

use std::cmp::Ordering;

use scandal::ArrayExprExt;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_expr::{Expression, and, binary, col, compare_with_mode, lit, not, or};
use vortex_functions::expr::is_null;

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5851_F42D_4C95_7F2D)
    }
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    pub fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
    pub fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())].clone()
    }
    /// Strictly ascending ends of non-empty parts, the last one at `n`.
    pub fn cuts(&mut self, n: usize, max: usize) -> Vec<u64> {
        let (mut at, mut ends) = (0, vec![]);
        while at < n {
            at = (at + 1 + self.below(max)).min(n);
            ends.push(at as u64);
        }
        ends
    }
}

/// Floats are kept as bits, so equality is exact.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum V {
    I(i64),
    F(u64),
    S(String),
}

pub type Column = Vec<Option<V>>;

pub const NAMES: [&str; 6] = ["id", "a", "b", "f", "s", "p"];
pub const ID: usize = 0;
pub const A: usize = 1;
pub const B: usize = 2;
pub const F: usize = 3;
pub const S: usize = 4;
pub const P: usize = 5;

pub fn field_dtype(field: usize) -> DType {
    let n = Nullability::Nullable;
    match field {
        ID | A | B => DType::Primitive(PType::I64, n),
        F => DType::Primitive(PType::F64, n),
        _ => DType::Utf8(n),
    }
}

pub fn root_dtype() -> DType { nullable_root_dtype(false) }

pub fn nullable_root_dtype(nullable: bool) -> DType {
    let fields = StructFields::new(FieldNames::from(NAMES), (0..6).map(field_dtype).collect());
    DType::Struct(fields, nullable.into())
}

pub struct Table {
    pub rows: usize,
    pub columns: Vec<Column>,
}

const FLOATS: [f64; 7] = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN];
const STRINGS: [&str; 8] = ["", "a", "ab", "abc", "abd", "b", "ba", "bab"];

/// One that a column may hold.
pub fn any_value(rng: &mut Rng, field: usize) -> V {
    match field {
        ID | A => V::I(rng.below(11) as i64),
        B => V::I(rng.below(100) as i64),
        F => V::F(rng.pick(&FLOATS).to_bits()),
        _ => V::S(rng.pick(&STRINGS).into()),
    }
}

pub fn id(row: usize) -> i64 {
    row as i64 * 3 + 7
}

impl Table {
    /// Values cluster by position so that zones differ.
    pub fn random(rng: &mut Rng, rows: usize) -> Self {
        let mut columns = vec![vec![]; 6];
        let (mut base, mut width, mut nulls, mut left) = (0, 1, 0, 0);
        for row in 0..rows {
            if left == 0 {
                (base, width, nulls) = (rng.below(8), 1 + rng.below(4), rng.below(5));
                left = 1 + rng.below(40);
            }
            left -= 1;
            let values = [
                V::I(id(row)),
                V::I((base + rng.below(width)) as i64),
                V::I((base * 10 + rng.below(width * 8)) as i64),
                V::F(FLOATS[(base + rng.below(width)) % 7].to_bits()),
                V::S(STRINGS[(base + rng.below(width)) % 8].into()),
                V::S(format!("payload-{}-{row}", "x".repeat(rng.below(30)))),
            ];
            for (field, value) in values.into_iter().enumerate() {
                // 0 to 2: no nulls, 3: some, 4: all.
                let null = field != ID && (nulls == 4 || nulls == 3 && rng.one_in(3));
                columns[field].push((!null).then_some(value));
            }
        }
        Self { rows, columns }
    }

    /// What a query sees: the fields of a null row are null, whatever is stored in them.
    pub fn under(&self, null_roots: &[bool]) -> Self {
        let seen = |column: &Column| column.iter().zip(null_roots).map(|(v, null)| v.clone().filter(|_| !null)).collect();
        Self { rows: self.rows, columns: self.columns.iter().map(seen).collect() }
    }

    pub fn array(&self) -> ArrayRef {
        StructArray::try_new(
            FieldNames::from(NAMES),
            (0..6).map(|f| array(f, self.columns[f].iter().cloned())).collect::<Vec<_>>(),
            self.rows,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array()
    }
}

pub fn array(field: usize, values: impl Iterator<Item = Option<V>>) -> ArrayRef {
    match field {
        ID | A | B => PrimitiveArray::from_option_iter(values.map(|v| v.map(|v| int(&v)))).into_array(),
        F => PrimitiveArray::from_option_iter(values.map(|v| v.map(|v| float(&v)))).into_array(),
        _ => VarBinViewArray::from_iter_nullable_str(values.map(|v| match v {
            Some(V::S(s)) => Some(s),
            None => None,
            _ => panic!("not a string"),
        }))
        .into_array(),
    }
}

pub fn int(v: &V) -> i64 {
    let V::I(i) = v else { panic!("not an int: {v:?}") };
    *i
}
pub fn float(v: &V) -> f64 {
    let V::F(f) = v else { panic!("not a float: {v:?}") };
    f64::from_bits(*f)
}

pub fn values(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Column {
    match array.dtype() {
        DType::Primitive(PType::I64, _) => {
            let a = array.clone().execute::<PrimitiveArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            a.as_slice::<i64>().iter().zip(valid.iter()).map(|(&v, ok)| ok.then_some(V::I(v))).collect()
        }
        DType::Primitive(PType::F64, _) => {
            let a = array.clone().execute::<PrimitiveArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            a.as_slice::<f64>().iter().zip(valid.iter()).map(|(&v, ok)| ok.then_some(V::F(v.to_bits()))).collect()
        }
        DType::Utf8(_) => {
            let a = array.clone().execute::<VarBinViewArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            (0..a.len())
                .map(|i| valid.value(i).then(|| V::S(String::from_utf8(a.bytes_at(i).as_slice().to_vec()).unwrap())))
                .collect()
        }
        other => panic!("unexpected {other}"),
    }
}

/// Rows of an output batch, one vector per projected field, in the order asked for.
pub fn batch_columns(batch: &ArrayRef, projection: &[usize], ctx: &mut ExecutionCtx) -> (usize, Vec<Column>) {
    let array = batch.clone().execute::<StructArray>(ctx).unwrap();
    let names: Vec<_> = array.names().iter().map(|n| n.to_string()).collect();
    let want: Vec<_> = projection.iter().map(|&f| NAMES[f].to_string()).collect();
    assert_eq!(names, want, "batch fields");
    let columns = (0..names.len()).map(|i| values(array.unmasked_field(i), ctx)).collect();
    (array.len(), columns)
}

#[derive(Clone, Debug)]
pub enum Pred {
    Cmp(usize, CompareOperator, V),
    /// `a op b`
    Pair(CompareOperator),
    IsNull(usize),
    Not(Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    /// `12 / a op value`, an error where `a` is zero.
    Div(CompareOperator, i64),
}

pub const OPS: [CompareOperator; 6] = [
    CompareOperator::Eq,
    CompareOperator::NotEq,
    CompareOperator::Lt,
    CompareOperator::Lte,
    CompareOperator::Gt,
    CompareOperator::Gte,
];

pub const FLOAT_ORDERS: [FloatOrder; 4] =
    [FloatOrder::TotalOrder, FloatOrder::ZerosEqual, FloatOrder::Canonical, FloatOrder::Ieee754];

fn holds(op: CompareOperator, ord: Option<Ordering>) -> bool {
    match op {
        CompareOperator::Eq => ord == Some(Ordering::Equal),
        CompareOperator::NotEq => ord != Some(Ordering::Equal),
        CompareOperator::Lt => ord == Some(Ordering::Less),
        CompareOperator::Lte => matches!(ord, Some(Ordering::Less | Ordering::Equal)),
        CompareOperator::Gt => ord == Some(Ordering::Greater),
        CompareOperator::Gte => matches!(ord, Some(Ordering::Greater | Ordering::Equal)),
    }
}

/// The only NaN in the tables is the positive quiet one.
fn order(a: &V, b: &V, floats: FloatOrder) -> Option<Ordering> {
    if let (V::F(_), V::F(_)) = (a, b) {
        let (a, b) = (float(a), float(b));
        return match floats {
            FloatOrder::TotalOrder => Some(a.total_cmp(&b)),
            FloatOrder::Ieee754 => a.partial_cmp(&b),
            _ => Some((a + 0.0).total_cmp(&(b + 0.0))),
        };
    }
    Some(a.cmp(b))
}

impl Pred {
    pub fn random(rng: &mut Rng, depth: usize) -> Self {
        if depth > 0 {
            let mut sub = || Box::new(Self::random(rng, depth - 1));
            let (x, y) = (sub(), sub());
            match rng.below(7) {
                0 => return Self::Not(x),
                1 | 2 => return Self::Or(x, y),
                3 => return Self::And(x, y),
                _ => {}
            }
        }
        let op = rng.pick(&OPS);
        match rng.below(8) {
            0 => Self::IsNull(1 + rng.below(5)),
            1 => Self::Pair(op),
            2 | 3 => Self::Cmp(F, op, V::F(rng.pick(&FLOATS).to_bits())),
            4 => Self::Cmp(S, op, V::S(rng.pick(&STRINGS).into())),
            5 => Self::Cmp(B, op, V::I(rng.below(100) as i64)),
            _ => Self::Cmp(A, op, V::I(rng.below(11) as i64)),
        }
    }

    pub fn eval(&self, table: &Table, row: usize, floats: FloatOrder) -> Option<bool> {
        let at = |f: usize| table.columns[f][row].as_ref();
        match self {
            Self::Cmp(f, op, v) => Some(holds(*op, order(at(*f)?, v, floats))),
            Self::Pair(op) => Some(holds(*op, order(at(A)?, at(B)?, floats))),
            Self::IsNull(f) => Some(at(*f).is_none()),
            Self::Not(x) => x.eval(table, row, floats).map(|v| !v),
            Self::Or(x, y) => match (x.eval(table, row, floats), y.eval(table, row, floats)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            },
            Self::And(x, y) => match (x.eval(table, row, floats), y.eval(table, row, floats)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            },
            // Only reached behind its guard.
            Self::Div(op, v) => Some(holds(*op, Some((12 / int(at(A)?)).cmp(v)))),
        }
    }

    pub fn expr(&self, floats: FloatOrder) -> Expression {
        let mode = CompareMode::new(floats);
        match self {
            Self::Cmp(f, op, v) => {
                let value = match v {
                    V::I(i) => Scalar::from(*i),
                    V::F(f) => Scalar::from(f64::from_bits(*f)),
                    V::S(s) => Scalar::from(s.as_str()),
                };
                compare_with_mode(*op, mode, col(NAMES[*f]), lit(value))
            }
            Self::Pair(op) => compare_with_mode(*op, mode, col("a"), col("b")),
            Self::IsNull(f) => is_null(col(NAMES[*f])),
            Self::Not(x) => not(x.expr(floats)),
            Self::Or(x, y) => or(x.expr(floats), y.expr(floats)),
            Self::And(x, y) => and(x.expr(floats), y.expr(floats)),
            Self::Div(op, v) => {
                compare_with_mode(*op, mode, binary(NumericOperator::Div, lit(12_i64), col("a")), lit(*v))
            }
        }
    }
}

/// The evaluator above agrees with Vortex, apart from division, which has no unguarded meaning.
#[test]
fn predicates_mean_the_same_in_vortex() {
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let mut rng = Rng::new(11);
    for case in 0..400 {
        let table = Table::random(&mut rng, 200);
        let floats = rng.pick(&FLOAT_ORDERS);
        let pred = Pred::random(&mut rng, 2);
        let got = table
            .array()
            .apply_bound(&pred.expr(floats).bind(&root_dtype()).unwrap())
            .unwrap()
            .execute::<BoolArray>(&mut ctx)
            .unwrap()
            .to_mask_fill_null_false(&mut ctx)
            .unwrap();
        for row in 0..table.rows {
            let want = pred.eval(&table, row, floats) == Some(true);
            assert_eq!(got.value(row), want, "case {case} row {row} {floats:?} {pred:?}");
        }
    }
}
