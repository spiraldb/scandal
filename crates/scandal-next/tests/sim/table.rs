//! Tables, predicates and their brute-force meaning. Shares no evaluation code with the engine.

use std::cmp::Ordering;

use scandal_next::ArrayExprExt;
use scandal_next::plan::FieldOrdinal;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_expr::{Expression, and, binary, col, compare_with_mode, get_item, lit, not, or};
use vortex_functions::expr::{is_nan, is_null, like, select};

pub struct Rng {
    state: u64,
    pub choices: std::vec::IntoIter<u8>,
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5851_F42D_4C95_7F2D,
            choices: Vec::new().into_iter(),
        }
    }
    pub fn next(&mut self) -> u64 {
        if let Some(value) = self.choices.next() {
            return u64::from(value);
        }
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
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
    /// The fields of a struct.
    T(Vec<Option<V>>),
}

/// As stored. Below a struct that is null it may hold anything.
pub type Column = Vec<Option<V>>;

pub const ID: usize = 0;
pub const A: usize = 1;
pub const B: usize = 2;
pub const F: usize = 3;
pub const S: usize = 4;
pub const P: usize = 5;
/// `n.x`, `n.y`, `n.t.z` and `n.t.u`, where `n` and `t` are nullable structs, and `m.w`, where `m` is never null.
/// `n.x` itself is not nullable, so it is null only where `n` is.
pub const X: usize = 6;
pub const Y: usize = 7;
pub const Z: usize = 8;
pub const W: usize = 9;
pub const U: usize = 10;
/// `q.z` and `q.u`, where `q` holds what `n.t` does, so that one node may stand for both.
pub const QZ: usize = 11;
pub const QU: usize = 12;
/// Structs. The column of the same number says where they are not null.
pub const N: usize = 13;
pub const T: usize = 14;
pub const Q: usize = 15;
pub const M: usize = 16;
/// Fields without fields of their own come first.
pub const LEAVES: usize = 13;
pub const COLUMNS: usize = 16;
pub const FIELDS: usize = 17;

const ROOT: [usize; 9] = [ID, A, B, F, S, P, N, M, Q];

/// Fields of a struct, or of the root.
pub fn parts(of: Option<usize>) -> &'static [usize] {
    match of {
        None => &ROOT,
        Some(N) => &[X, Y, T],
        Some(T) => &[Z, U],
        Some(Q) => &[QZ, QU],
        Some(M) => &[W],
        Some(_) => &[],
    }
}

pub fn name(field: usize) -> &'static str {
    [
        "id", "a", "b", "f", "s", "p", "x", "y", "z", "w", "u", "z", "u", "n", "t", "q", "m",
    ][field]
}

/// The struct that a field is in.
pub fn around(field: usize) -> Option<usize> {
    [N, T, Q, M]
        .into_iter()
        .find(|of| parts(Some(*of)).contains(&field))
}

pub fn path(field: usize) -> Vec<FieldOrdinal> {
    let of = around(field);
    let at = parts(of).iter().position(|f| *f == field).unwrap();
    of.map_or(vec![], path)
        .into_iter()
        .chain([FieldOrdinal(at)])
        .collect()
}

/// The field without parts at a path.
pub fn leaf_at(wanted: &[FieldOrdinal]) -> Option<usize> {
    (0..LEAVES).find(|&field| path(field) == wanted)
}

fn struct_dtype(of: Option<usize>, nullable: Nullability) -> DType {
    let fields = parts(of);
    DType::Struct(
        StructFields::new(names(of), fields.iter().map(|f| field_dtype(*f)).collect()),
        nullable,
    )
}

fn names(of: Option<usize>) -> FieldNames {
    parts(of).iter().map(|f| name(*f)).collect()
}

pub fn field_dtype(field: usize) -> DType {
    let n = Nullability::Nullable;
    match field {
        X => DType::Primitive(PType::I64, Nullability::NonNullable),
        ID | A | B | Z | QZ => DType::Primitive(PType::I64, n),
        F | W | U | QU => DType::Primitive(PType::F64, n),
        N | T | Q => struct_dtype(Some(field), n),
        M => struct_dtype(Some(field), Nullability::NonNullable),
        _ => DType::Utf8(n),
    }
}

pub fn column_dtype(column: usize) -> DType {
    if column < LEAVES {
        field_dtype(column)
    } else {
        DType::Bool(Nullability::NonNullable)
    }
}

pub fn root_dtype() -> DType {
    nullable_root_dtype(false)
}

pub fn nullable_root_dtype(nullable: bool) -> DType {
    struct_dtype(None, nullable.into())
}

/// The same names and types with a different order at a random struct boundary.
pub fn reordered(rng: &mut Rng) -> DType {
    let parent = rng.pick(&[None, Some(N), Some(T)]);
    let build = |of, nested: Option<(usize, DType)>| {
        let mut fields = parts(of).to_vec();
        if of == parent {
            fields.reverse()
        }
        let names = fields.iter().map(|&f| name(f)).collect();
        let types = fields
            .iter()
            .map(|&f| match &nested {
                Some((child, dtype)) if f == *child => dtype.clone(),
                _ => field_dtype(f),
            })
            .collect();
        DType::Struct(
            StructFields::new(names, types),
            Nullability::from(of.is_some()),
        )
    };
    let t = build(Some(T), None);
    let n = build(Some(N), Some((T, t)));
    build(None, Some((N, n)))
}

pub struct Table {
    pub rows: usize,
    pub columns: Vec<Column>,
    /// Rows that are null as a whole, if the root is nullable.
    pub null_roots: Option<Vec<bool>>,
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
const STRINGS: [&str; 8] = ["", "a", "ab", "abc", "a\u{10ffff}", "b", "ba", "bab"];

/// One that a column may hold.
pub fn any_value(rng: &mut Rng, field: usize) -> V {
    match field {
        ID | A | X => V::I(rng.below(11) as i64),
        N | T | Q => V::I(rng.below(2) as i64),
        B | Z | QZ => V::I(rng.below(100) as i64),
        F | W | U | QU => V::F(rng.pick(&FLOATS).to_bits()),
        _ => V::S(rng.pick(&STRINGS).into()),
    }
}

pub fn id(row: usize) -> i64 {
    row as i64 * 3 + 7
}

impl Table {
    /// Values cluster by position so that zones differ.
    pub fn random(rng: &mut Rng, rows: usize) -> Self {
        let mut columns = vec![vec![]; COLUMNS];
        // Structs are null in runs of their own, and what is in them does not follow.
        let (mut gone, mut same) = ([0, 0], 0);
        let (mut base, mut width, mut nulls, mut left) = (0, 1, 0, 0);
        for row in 0..rows {
            if left == 0 {
                (base, width, nulls) = (rng.below(8), 1 + rng.below(4), rng.below(5));
                left = 1 + rng.below(40);
            }
            left -= 1;
            if same == 0 {
                (gone, same) = ([rng.below(5), rng.below(5)], 1 + rng.below(60));
            }
            same -= 1;
            let mut present = |gone| V::I(i64::from(!(gone == 4 || gone == 3 && rng.one_in(3))));
            let present = gone.map(&mut present);
            let [n, t] = present;
            let values = [
                V::I(id(row)),
                V::I((base + rng.below(width)) as i64),
                V::I((base * 10 + rng.below(width * 8)) as i64),
                V::F(FLOATS[(base + rng.below(width)) % 7].to_bits()),
                V::S(STRINGS[(base + rng.below(width)) % 8].into()),
                V::S(format!("payload-{}-{row}", "x".repeat(rng.below(30)))),
                V::I((base + rng.below(width)) as i64),
                V::S(STRINGS[(base + rng.below(width)) % 8].into()),
                V::I((base * 10 + rng.below(width * 8)) as i64),
                V::F(FLOATS[(base + rng.below(width)) % 7].to_bits()),
                V::F(FLOATS[(base + rng.below(width)) % 7].to_bits()),
            ];
            columns[N].push(Some(n));
            columns[T].push(Some(t));
            for (field, value) in values.into_iter().enumerate() {
                // 0 to 2: no nulls, 3: some, 4: all.
                let null = field != ID && field != X && (nulls == 4 || nulls == 3 && rng.one_in(3));
                columns[field].push((!null).then_some(value));
            }
        }
        for (field, twin) in [(Z, QZ), (U, QU), (T, Q)] {
            columns[twin] = columns[field].clone();
        }
        Self {
            rows,
            columns,
            null_roots: None,
        }
    }

    /// The value of a field, which is null wherever a struct around it is.
    pub fn value(&self, field: usize, row: usize) -> Option<V> {
        if self.null_roots.as_ref().is_some_and(|null| null[row]) {
            return None;
        }
        let mut of = Some(field);
        while let Some(f) = of {
            if (LEAVES..COLUMNS).contains(&f) && self.columns[f][row] == Some(V::I(0)) {
                return None;
            }
            of = around(f);
        }
        if field < LEAVES {
            return self.columns[field][row].clone();
        }
        Some(V::T(
            parts(Some(field))
                .iter()
                .map(|f| self.value(*f, row))
                .collect(),
        ))
    }

    /// Rows of a field, or of the root, as they are stored.
    pub fn stored(&self, field: Option<usize>, rows: &[usize]) -> ArrayRef {
        let column = |f: usize| array(f, rows.iter().map(|&r| self.columns[f][r].clone()));
        let validity = match field {
            Some(f) if f < LEAVES => return column(f),
            Some(f) if f < COLUMNS => Validity::Array(column(f)),
            Some(_) => Validity::NonNullable,
            None => self
                .present(rows)
                .map_or(Validity::NonNullable, Validity::Array),
        };
        let fields: Vec<_> = parts(field)
            .iter()
            .map(|f| self.stored(Some(*f), rows))
            .collect();
        StructArray::try_new(names(field), fields, rows.len(), validity)
            .unwrap()
            .into_array()
    }

    /// Null where a struct around the field is.
    pub fn seen(&self, field: usize, rows: &[usize]) -> ArrayRef {
        let (mut array, mut of) = (self.stored(Some(field), rows), around(field));
        while let Some(f) = of {
            if f < COLUMNS {
                array = array
                    .mask(self::array(
                        f,
                        rows.iter().map(|&r| self.columns[f][r].clone()),
                    ))
                    .unwrap();
            }
            of = around(f);
        }
        self.present(rows)
            .into_iter()
            .fold(array, |array, present| array.mask(present).unwrap())
    }

    /// Where the root is not null, if it may be.
    fn present(&self, rows: &[usize]) -> Option<ArrayRef> {
        self.null_roots
            .as_ref()
            .map(|null| BoolArray::from_iter(rows.iter().map(|&r| !null[r])).into_array())
    }

    pub fn array(&self) -> ArrayRef {
        self.stored(None, &(0..self.rows).collect::<Vec<_>>())
    }
}

pub fn array(field: usize, values: impl Iterator<Item = Option<V>>) -> ArrayRef {
    match field {
        N | T | Q => BoolArray::from_iter(values.map(|v| int(&v.unwrap()) == 1)).into_array(),
        X => PrimitiveArray::from_iter(values.map(|v| int(&v.expect("never null as stored"))))
            .into_array(),
        ID | A | B | Z | QZ => {
            PrimitiveArray::from_option_iter(values.map(|v| v.map(|v| int(&v)))).into_array()
        }
        F | W | U | QU => {
            PrimitiveArray::from_option_iter(values.map(|v| v.map(|v| float(&v)))).into_array()
        }
        _ => VarBinViewArray::from_iter_nullable_str(values.map(|v| match v {
            Some(V::S(s)) => Some(s),
            None => None,
            _ => panic!("not a string"),
        }))
        .into_array(),
    }
}

pub fn int(v: &V) -> i64 {
    let V::I(i) = v else {
        panic!("not an int: {v:?}")
    };
    *i
}
pub fn float(v: &V) -> f64 {
    let V::F(f) = v else {
        panic!("not a float: {v:?}")
    };
    f64::from_bits(*f)
}

pub fn values(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Column {
    match array.dtype() {
        DType::Primitive(PType::I64, _) => {
            let a = array.clone().execute::<PrimitiveArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            a.as_slice::<i64>()
                .iter()
                .zip(valid.iter())
                .map(|(&v, ok)| ok.then_some(V::I(v)))
                .collect()
        }
        DType::Primitive(PType::F64, _) => {
            let a = array.clone().execute::<PrimitiveArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            a.as_slice::<f64>()
                .iter()
                .zip(valid.iter())
                .map(|(&v, ok)| ok.then_some(V::F(v.to_bits())))
                .collect()
        }
        DType::Bool(Nullability::NonNullable) => {
            let a = array.clone().execute::<BoolArray>(ctx).unwrap();
            a.to_mask_fill_null_false(ctx)
                .unwrap()
                .iter()
                .map(|v| Some(V::I(v.into())))
                .collect()
        }
        DType::Utf8(_) => {
            let a = array.clone().execute::<VarBinViewArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            (0..a.len())
                .map(|i| {
                    valid.value(i).then(|| {
                        V::S(String::from_utf8(a.bytes_at(i).as_slice().to_vec()).unwrap())
                    })
                })
                .collect()
        }
        DType::Struct(..) => {
            let a = array.clone().execute::<StructArray>(ctx).unwrap();
            let valid = a.validity().unwrap().execute_mask(a.len(), ctx).unwrap();
            let fields: Vec<_> = (0..a.names().len())
                .map(|i| values(a.unmasked_field(i), ctx))
                .collect();
            (0..a.len())
                .map(|row| {
                    valid
                        .value(row)
                        .then(|| V::T(fields.iter().map(|f| f[row].clone()).collect()))
                })
                .collect()
        }
        other => panic!("unexpected {other}"),
    }
}

/// Rows of an output batch, one vector per projected field, in the order asked for.
pub fn batch_columns(
    batch: &ArrayRef,
    projection: &[usize],
    ctx: &mut ExecutionCtx,
) -> (usize, Vec<Column>) {
    let array = batch.clone().execute::<StructArray>(ctx).unwrap();
    let names: Vec<_> = array.names().iter().map(|n| n.to_string()).collect();
    let want: Vec<_> = projection.iter().map(|&f| name(f).to_string()).collect();
    assert_eq!(names, want, "batch fields");
    let columns = (0..names.len())
        .map(|i| values(array.unmasked_field(i), ctx))
        .collect();
    (array.len(), columns)
}

#[derive(Clone, Debug)]
pub enum Pred {
    Prefix(usize, &'static str),
    Cmp(usize, CompareOperator, V),
    /// Of two integers.
    Pair(usize, CompareOperator, usize),
    IsNull(usize),
    IsNan(usize),
    SelectedNull(usize, Vec<usize>),
    Not(Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    /// `12 / field op value`, an error where the field is zero.
    Div(usize, CompareOperator, i64),
}

pub const OPS: [CompareOperator; 6] = [
    CompareOperator::Eq,
    CompareOperator::NotEq,
    CompareOperator::Lt,
    CompareOperator::Lte,
    CompareOperator::Gt,
    CompareOperator::Gte,
];

pub const FLOAT_ORDERS: [FloatOrder; 4] = [
    FloatOrder::TotalOrder,
    FloatOrder::ZerosEqual,
    FloatOrder::Canonical,
    FloatOrder::Ieee754,
];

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
        match rng.below(11) {
            8 | 9 => Self::IsNan(rng.pick(&[F, W, U, U, QU])),
            10 => {
                let parent = rng.pick(&[N, T, Q, M]);
                let mut fields = parts(Some(parent)).to_vec();
                fields.rotate_left(rng.below(parts(Some(parent)).len()));
                fields.truncate(1 + rng.below(fields.len()));
                Self::SelectedNull(parent, fields)
            }
            0 => Self::IsNull(1 + rng.below(FIELDS - 1)),
            1 => rng.pick(&[
                Self::Pair(A, op, B),
                Self::Pair(X, op, Z),
                Self::Pair(A, op, X),
            ]),
            2 | 3 => Self::Cmp(
                rng.pick(&[F, W, U, QU]),
                op,
                V::F(rng.pick(&FLOATS).to_bits()),
            ),
            6 => Self::Prefix(rng.pick(&[S, Y]), rng.pick(&STRINGS)),
            4 => Self::Cmp(rng.pick(&[S, Y]), op, V::S(rng.pick(&STRINGS).into())),
            5 => Self::Cmp(rng.pick(&[B, Z, QZ]), op, V::I(rng.below(100) as i64)),
            _ => Self::Cmp(rng.pick(&[A, X]), op, V::I(rng.below(11) as i64)),
        }
    }

    pub fn eval(&self, table: &Table, row: usize, floats: FloatOrder) -> Option<bool> {
        let at = |f: usize| table.value(f, row);
        match self {
            Self::Prefix(f, prefix) => {
                let V::S(value) = at(*f)? else { unreachable!() };
                Some(value.starts_with(*prefix))
            }
            Self::Cmp(f, op, v) => Some(holds(*op, order(&at(*f)?, v, floats))),
            Self::Pair(x, op, y) => Some(holds(*op, order(&at(*x)?, &at(*y)?, floats))),
            Self::IsNull(f) | Self::SelectedNull(f, _) => Some(at(*f).is_none()),
            Self::IsNan(f) => Some(float(&at(*f)?).is_nan()),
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
            Self::Div(f, op, v) => Some(holds(*op, Some((12 / int(&at(*f)?)).cmp(v)))),
        }
    }

    pub fn expr(&self, floats: FloatOrder) -> Expression {
        let mode = CompareMode::new(floats);
        match self {
            Self::Prefix(f, prefix) => like(field_expr(*f), lit(format!("{prefix}%").as_str())),
            Self::Cmp(f, op, v) => {
                let value = match v {
                    V::I(i) => Scalar::from(*i),
                    V::F(f) => Scalar::from(f64::from_bits(*f)),
                    V::S(s) => Scalar::from(s.as_str()),
                    V::T(_) => unreachable!("structs are not compared"),
                };
                compare_with_mode(*op, mode, field_expr(*f), lit(value))
            }
            Self::Pair(x, op, y) => compare_with_mode(*op, mode, field_expr(*x), field_expr(*y)),
            Self::IsNull(f) => is_null(field_expr(*f)),
            Self::IsNan(f) => is_nan(field_expr(*f)),
            Self::SelectedNull(f, fields) => is_null(select(
                fields.iter().map(|i| name(*i)).collect::<Vec<_>>(),
                field_expr(*f),
            )),
            Self::Not(x) => not(x.expr(floats)),
            Self::Or(x, y) => or(x.expr(floats), y.expr(floats)),
            Self::And(x, y) => and(x.expr(floats), y.expr(floats)),
            Self::Div(f, op, v) => compare_with_mode(
                *op,
                mode,
                binary(NumericOperator::Div, lit(12_i64), field_expr(*f)),
                lit(*v),
            ),
        }
    }
}

pub fn field_expr(field: usize) -> Expression {
    match around(field) {
        None => col(name(field)),
        Some(of) => get_item(name(field), field_expr(of)),
    }
}

/// The evaluator above agrees with Vortex, apart from division, which has no unguarded meaning.
#[test]
fn predicates_mean_the_same_in_vortex() {
    let mut ctx = ExecutionCtx::new(scandal_next::session::new_scan_session());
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
            assert_eq!(
                got.value(row),
                want,
                "case {case} row {row} {floats:?} {pred:?}"
            );
        }
    }
}
