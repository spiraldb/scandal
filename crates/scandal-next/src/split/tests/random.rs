use super::*;
use vortex_expr::{Expression, get_item};

struct Rng(u64);

fn uint() -> DType { DType::Primitive(PType::U32, NonNullable) }

fn dict(values: Column, indices: Vec<Option<u32>>, n: Nullability) -> Column {
    let dtype = values.dtype.union_nullability(n);
    let flat = indices.iter().map(|i| match i {
        Some(i) => values.flat[*i as usize].cast(&dtype).unwrap(),
        None => Scalar::null(dtype.clone()),
    }).collect();
    let codes = Column::leaf(uint().with_nullability(n), indices.into_iter()
        .map(|i| i.map_or_else(|| Scalar::null(uint().as_nullable()), |x| Scalar::primitive(x, n))).collect());
    Column { dtype, flat, children: vec![(Child::Codes, codes), (Child::Values, values)] }
}

impl Rng {
    fn pick(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 32) as usize) % limit
    }

    fn nullable(&mut self) -> Nullability { if self.pick(2) == 0 { Nullable } else { NonNullable } }

    fn wrap(&mut self, mut col: Column, rows: usize) -> Column {
        for _ in 0..self.pick(3) {
            let n = self.nullable();
            let indices = (0..rows).map(|_| {
                if n == Nullable && self.pick(4) == 0 { None }
                else { Some(self.pick(col.flat.len()) as u32) }
            }).collect();
            col = dict(col, indices, n);
        }
        col
    }

    fn numbers(&mut self, rows: usize) -> Column {
        let n = self.nullable();
        let dtype = DType::Primitive(PType::I32, n);
        let vals: Vec<_> = (0..rows).map(|_| {
            if n == Nullable && self.pick(4) == 0 { Scalar::null(dtype.clone()) }
            else { Scalar::primitive(self.pick(5) as i32 - 2, n) }
        }).collect();
        let mut col = Column::leaf(dtype.clone(), vals);
        if self.pick(3) == 0 {
            let cut = self.pick(rows + 1);
            for slice in [&col.flat[..cut], &col.flat[cut..]] {
                col.children.push((Child::Each, Column::leaf(dtype.clone(), slice.to_vec())));
            }
        }
        self.wrap(col, rows)
    }

    fn validity(&mut self, rows: usize, n: Nullability, children: &mut Vec<(Child, Column)>) -> Vec<bool> {
        let bits: Vec<_> = (0..rows).map(|_| n == NonNullable || self.pick(4) != 0).collect();
        if n == Nullable {
            children.push((Child::Validity, Column::leaf(DType::Bool(NonNullable),
                bits.iter().copied().map(Scalar::from).collect())));
        }
        bits
    }

    fn structure(&mut self, rows: usize, lists: bool) -> Column {
        let n = self.nullable();
        let mut children = vec![(Child::Field(0), self.numbers(rows)), (Child::Field(1), self.numbers(rows))];
        let mut names = vec!["a", "b"];
        if lists {
            names.push("xs");
            children.push((Child::Field(2), self.lists(rows)));
        }
        let fields = StructFields::new(names.iter().copied().collect(), children.iter().map(|c| c.1.dtype.clone()).collect());
        let dtype = DType::Struct(fields, n);
        let bits = self.validity(rows, n, &mut children);
        let flat = (0..rows).map(|i| if bits[i] {
            Scalar::struct_(dtype.clone(), children[..names.len()].iter().map(|c| c.1.flat[i].clone()))
        } else { Scalar::null(dtype.clone()) }).collect();
        Column { dtype, flat, children }
    }

    fn lists(&mut self, rows: usize) -> Column {
        let n = self.nullable();
        let mut bounds = vec![0];
        for _ in 0..rows { bounds.push(bounds.last().unwrap() + self.pick(4)) }
        let elements = self.structure(bounds[rows], false);
        let offsets = Column::leaf(DType::Primitive(PType::U64, NonNullable),
            bounds.iter().map(|i| Scalar::from(*i as u64)).collect());
        let dt = elements.dtype.clone();
        let dtype = DType::List(dt.clone().into(), n);
        let mut children = vec![(Child::Offsets, offsets), (Child::Elements, elements)];
        let bits = self.validity(rows, n, &mut children);
        let flat = (0..rows).map(|i| if bits[i] {
            Scalar::list(dt.clone(), children[1].1.flat[bounds[i]..bounds[i+1]].to_vec(), n)
        } else { Scalar::null(dtype.clone()) }).collect();
        self.wrap(Column { dtype, flat, children }, rows)
    }

    fn predicate(&mut self, depth: usize) -> Expression {
        let name = if self.pick(2) == 0 { "a" } else { "b" };
        let k = self.pick(5) as i32 - 2;
        let xs = col("xs");
        match self.pick(if depth == 0 { 8 } else { 14 }) {
            0 => is_null(col(name)),
            1 => gt(col(name), lit(k)),
            2 => not_eq(col("a"), col("b")),
            3 => eq(col(name), lit(k)),
            4 => is_not_null(xs),
            5 => gt(list_length(xs), lit(self.pick(3) as u64)),
            t @ (6 | 7) => {
                let test = gt(get_item(name, var("x")), lit(k));
                let lambda = Lambda::new(["x"], test).unwrap();
                let any = in_list(lit(t == 6), list_transform(xs, lambda));
                if t == 6 { any } else { not(any) }
            }
            8 => not(self.predicate(depth - 1)),
            9 => case_when(self.predicate(depth - 1), self.predicate(depth - 1), self.predicate(depth - 1)),
            10 | 11 => or(self.predicate(depth - 1), self.predicate(depth - 1)),
            _ => and(self.predicate(depth - 1), self.predicate(depth - 1)),
        }
    }
}

#[test]
fn nested_splits_match_flat_arrays() {
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let mut failures = 0;
    for seed in 0..20_000 {
        let mut rng = Rng(seed);
        let len = 2 + rng.pick(6);
        let table = rng.structure(len, true);
        let expr = match rng.pick(12) {
            0 => binary(NumericOperator::Div, lit(12i32), col("a")),
            1 => case_when(rng.predicate(2), col("a"), col("b")),
            2 => list_length(col("xs")),
            3 => list_transform(col("xs"), Lambda::new(["x"], get_item("b", var("x"))).unwrap()),
            _ => rng.predicate(3),
        }.bind(&table.dtype).unwrap();
        let rows: Vec<_> = (0..len).filter(|_| rng.pick(3) != 0).collect();
        let run = table.compile(&mut Expressions::default(), &expr);
        let direct = table.direct(&rows, &expr, &mut ctx);
        let split = rows.iter().map(|&r| run.at(r, &mut ctx)).collect::<VortexResult<Vec<_>>>();
        match (direct, split) {
            (Ok(a), Ok(b)) => assert_eq!(a, b, "seed {seed} {expr}"),
            (Err(a), Err(b)) => {
                assert!(a.to_string().contains("zero") && b.to_string().contains("zero"), "seed {seed}: {a} / {b}");
                failures += 1;
            }
            (a,b) => panic!("seed {seed} {expr}: flat {a:?}, split {b:?}"),
        }
    }
    assert!(failures > 100);
    eprintln!("20,000 seeds, {failures} matched errors");
}

#[test]
fn guards_and_selection_exclude_bad_entries() {
    for (codes, rows) in [
        (vec![Some(1), Some(2)], vec![0, 1]),
        (vec![Some(0), None, Some(2)], vec![1, 2]),
    ] {
        let values = Column::leaf(DType::Primitive(PType::I32, NonNullable), [0i32, 2, 3].map(Scalar::from).into());
        let col = dict(values, codes, Nullable);
        let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
        let ratio = binary(NumericOperator::Div, lit(12i32), root());
        let mut ids = Expressions::default();
        let bound = ratio.bind(&col.dtype).unwrap();
        let run = col.compile(&mut ids, &bound);
        let expected = col.direct(&rows, &bound, &mut ctx).unwrap();
        for (row, value) in rows.into_iter().zip(expected) { assert_eq!(run.at(row, &mut ctx).unwrap(), value); }
        let zero = eq(root(), lit(0i32));
        let test = gt(ratio.clone(), lit(0i32));
        for guarded in [and(not(zero.clone()), test.clone()), or(zero.clone(), test),
                        case_when(zero, lit(0i32), ratio)] {
            let e = guarded.bind(&col.dtype).unwrap();
            let run = col.compile(&mut ids, &e);
            for row in 0..col.flat.len() { run.at(row, &mut ctx).unwrap(); }
        }
    }
}

#[test]
fn review_guarded_null_cast() {
    let dt = DType::Primitive(PType::I32, NonNullable);
    let col = dict(Column::leaf(dt.clone(), vec![7i32.into()]), vec![None, Some(0)], Nullable);
    let cast = vortex_expr::cast(root(), dt);
    let mut ids = Expressions::default();
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    let guarded = case_when(is_null(root()), lit(42i32), cast.clone()).bind(&col.dtype).unwrap();
    let run = col.compile(&mut ids, &guarded);
    assert_eq!(run.at(0, &mut ctx).unwrap(), 42i32.into());
    assert_eq!(run.at(1, &mut ctx).unwrap(), 7i32.into());
    assert!(col.compile(&mut ids, &cast.bind(&col.dtype).unwrap()).at(0, &mut ctx).is_err());
}
