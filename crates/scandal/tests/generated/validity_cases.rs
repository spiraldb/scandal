use super::*;
use scandal::plan::{Bound, Codec, Opening, Run, UnnestNullHandling, UnnestSpec};
use vortex_array::{ArrayRef, dtype::FieldPath};
use vortex_error::VortexResult;
use vortex_expr::{Lambda, pack, root, var};
use vortex_functions::expr::{list_contains, list_transform};

use vortex_array::arrays::{ListViewArray, listview::ListViewArraySlotsExt};
struct CountFlags(Arc<AtomicI64>);
impl Codec for CountFlags {
    type Inputs = Cell<ArrayRef>;
    type Opened = Arc<ArrayRef>;
    fn dtype(&self) -> DType {
        DType::Bool(Nullability::NonNullable)
    }
    fn open(&self, _: u32, flags: Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(flags, 0))
    }
    fn decode(&self, run: Run<'_, Self::Opened>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.0.fetch_add(1, Relaxed);
        assert!(
            !run.projected() && !run.reads_page_bytes(),
            "a flag must be usable before delivery"
        );
        let piece = run.iter().next().unwrap();
        piece
            .opened
            .as_ref()
            .clone()
            .slice(piece.rows.start as usize..piece.rows.end as usize)?
            .filter(piece.mask)
    }
}

fn ints(it: impl IntoIterator<Item = u64>) -> Arc<ColumnPlan> {
    ColumnPlan::resident(PrimitiveArray::from_iter(it).into_array())
}

fn list(
    offsets: Arc<ColumnPlan>,
    elements: Arc<ColumnPlan>,
    sizes: Option<Arc<ColumnPlan>>,
) -> VortexResult<Arc<ColumnPlan>> {
    Ok(Arc::new(ColumnPlan::list(
        DType::list(elements.dtype().clone(), Nullability::NonNullable),
        offsets,
        elements,
        sizes,
    )?))
}

fn read(p: Arc<Plan>, emit: Emit) -> VortexResult<Vec<vortex_array::scalar::Scalar>> {
    let q = Query {
        rows: None,
        ordered: true,
        filter: None,
        wanted: Wanted::All,
        emit,
    };
    let answer = image::scan(p, q, &SESSION, Default::default(), |_, _| unreachable!())?;
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut out = vec![];
    for batch in answer.batches {
        let a = batch.array.execute::<StructArray>(&mut ctx)?;
        for i in 0..a.len() {
            out.push(a.unmasked_field(0).execute_scalar(i, &mut ctx)?);
        }
    }
    Ok(out)
}

fn nested_lists(n: u64) -> VortexResult<()> {
    let children = vec![ints(0..n), ints(100..100 + n)];
    let dtype = schema(&["a", "b"], &children, Nullability::NonNullable);
    let values = Arc::new(ColumnPlan::structure(
        n,
        dtype,
        Children::resident(children),
        None,
    )?);
    let inner = list(ints(0..=n), values, None)?;
    let masks = |name: &'static str| Lambda::new(["item"], get_item(name, var("item"))).unwrap();
    let test = list_contains(list_transform(root(), masks("a")), lit(1u64)).bind(inner.dtype())?;
    let p = group(&["x"], vec![list(ints([0, n]), inner, None)?]);
    let path = FieldPath::from_name("x");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop)?;
    let projection = pack(
        [("v", list_transform(col("x"), masks("b")))],
        Nullability::NonNullable,
    )
    .bind(&row)?;
    let spec = UnnestSpec::new(path, projection).with_element_filter(test);
    let got = read(p, Emit::unnest(spec))?;
    assert_eq!(got.len(), 1);
    assert_eq!(
        got[0].as_list().elements().unwrap()[0]
            .as_primitive()
            .as_::<u64>(),
        Some(101)
    );
    Ok(())
}

pub(super) fn case(seed: u64) -> VortexResult<()> {
    let mut rng = Random(seed);
    let mode = seed % 8;
    let n = 2 + rng.draw(10);
    if seed % 16 == 7 {
        return shared_flags(n as u64);
    }
    if mode == 0 {
        return nested_lists(n as u64);
    }
    let mut present = vec![false, true];
    present.extend((2..n).map(|_| rng.yes()));
    let empty = seed > 6 && rng.draw(5) == 0;
    if empty {
        present.fill(false)
    }
    let codes = ints(present.iter().map(|&ok| if ok { 0 } else { 100 }));
    let mut child = match mode {
        3 | 5 => list(codes, ints([1]), Some(ints(vec![1; n])))?,
        6 => ints(vec![1; n]),
        7 => {
            let yes = ColumnPlan::resident(BoolArray::from_iter([true]).into_array());
            let flags = Arc::new(ColumnPlan::dict(codes, yes)?);
            Arc::new(ColumnPlan::nullable(ints(vec![1; n]), flags)?)
        }
        _ => Arc::new(ColumnPlan::dict(codes, ints((!empty).then_some(1)))?),
    };
    if seed > 6 && mode < 6 {
        if rng.yes() {
            child = Arc::new(ColumnPlan::concat(
                child.dtype().clone(),
                vec![child.clone(), child],
            )?);
            present.extend_from_within(..);
        }
        child = Arc::new(if rng.yes() {
            ColumnPlan::unopened(child.rows(), child.dtype().clone(), Cell::ready(child))
        } else {
            ColumnPlan::packed(child.rows(), child.dtype().clone(), Cell::ready(child))
        });
    }
    let struct_parent = matches!(mode, 2..=5 | 7);
    let column = if struct_parent {
        nested(child, present.clone())
    } else {
        let f = BoolArray::from_iter(present.iter().copied()).into_array();
        let valid = if mode == 6 {
            Arc::new(ColumnPlan::leaf(
                n as u64,
                Arc::new(CountFlags(Arc::default())).leaf(0, Cell::ready(f)),
            ))
        } else {
            ColumnPlan::resident(f)
        };
        Arc::new(ColumnPlan::nullable(child, valid)?)
    };
    if matches!(mode, 4 | 5) {
        let values = scandal::seam::load(&column.array_value()?, &SESSION, |_| unreachable!())?;
        let mut ctx = ExecutionCtx::new(SESSION.clone());
        for (i, ok) in present.iter().enumerate() {
            assert_eq!(values.execute_scalar(i, &mut ctx)?.is_null(), !*ok);
        }
        return Ok(());
    }
    let p = group(&["s"], vec![column]);
    let path = if struct_parent {
        Path::from(&[FieldOrdinal(0), FieldOrdinal(0)][..])
    } else {
        FieldOrdinal(0).into()
    };
    let emit = Path::project(p.dtype(), vec![path])?;
    let got = read(p, emit)?;
    assert_eq!(got.len(), present.len());
    for (v, ok) in got.iter().zip(present) {
        assert_eq!(v.is_null(), !ok);
        if ok {
            let value = if mode == 3 {
                v.as_list().elements().unwrap()[0].clone()
            } else {
                v.clone()
            };
            assert_eq!(value.as_primitive().as_::<u64>(), Some(1));
        }
    }
    Ok(())
}

fn shared_flags(n: u64) -> VortexResult<()> {
    let children = vec![ints(0..n), ints(0..n)];
    let dtype = schema(&["x", "y"], &children, Nullability::Nullable);
    let bits = ColumnPlan::resident(BoolArray::from_iter((0..n).map(|i| i != 0)).into_array());
    let unrelated = Arc::new(ColumnPlan::array(
        n,
        bits.dtype().clone(),
        Cell::ready(()),
        |_| panic!("decoded flags from an unrequested sibling"),
    ));
    let valid = ColumnPlan::struct_flags(vec![
        (vec![FieldOrdinal(0)], unrelated),
        (vec![FieldOrdinal(1)], bits),
    ])?;
    let s = Arc::new(ColumnPlan::structure(
        n,
        dtype.clone(),
        Children::resident(children),
        Some(valid),
    )?);
    let parts = Arc::new(ColumnPlan::concat(dtype, vec![s.clone(), s])?);
    let p = group(&["s"], vec![parts]);
    let path = Path::from(&[FieldOrdinal(0), FieldOrdinal(1)][..]);
    let emit = Path::project(p.dtype(), vec![path])?;
    let result = read(p, emit)?;
    assert_eq!(result.len() as u64, 2 * n);
    for (i, v) in result.iter().enumerate() {
        let x = i as u64 % n;
        assert_eq!(v.as_primitive().as_::<u64>(), (x != 0).then_some(x));
    }
    Ok(())
}

#[test]
fn nullable_leaf_reads_parent_flags_once() -> VortexResult<()> {
    let count = Arc::new(AtomicI64::new(0));
    let flags = |values: [bool; 3]| {
        let calls = count.clone();
        Arc::new(ColumnPlan::leaf(
            3,
            Arc::new(CountFlags(calls))
                .leaf(0, Cell::ready(BoolArray::from_iter(values).into_array())),
        ))
    };
    let values = PrimitiveArray::from_iter(0..3u64);
    let x = Arc::new(ColumnPlan::nullable(
        ColumnPlan::resident(values.clone().into_array()),
        flags([true, true, false]),
    )?);
    let s = ColumnPlan::structure(
        3,
        schema(&["x"], std::slice::from_ref(&x), Nullability::Nullable),
        Children::resident(vec![x]),
        Some(flags([true, false, true])),
    )?;
    let plan = group(&["s"], vec![Arc::new(s)]);
    let emit = Path::project(
        plan.dtype(),
        vec![Path::from(&[FieldOrdinal(0), FieldOrdinal(0)][..])],
    )?;
    let q = Query {
        rows: None,
        ordered: true,
        filter: None,
        wanted: Wanted::All,
        emit,
    };
    let answer = image::scan(plan, q, &SESSION, Default::default(), |_, _| unreachable!())?;
    let ctx = &mut ExecutionCtx::new(SESSION.clone());
    let out = answer.batches[0]
        .array
        .clone()
        .execute::<StructArray>(ctx)?
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(ctx)?;
    assert_eq!(
        out.validity()?
            .execute_mask(3, ctx)?
            .iter()
            .collect::<Vec<_>>(),
        [true, false, false]
    );
    assert_eq!(
        out.as_slice::<u64>().as_ptr(),
        values.as_slice::<u64>().as_ptr()
    );
    assert_eq!(count.load(Relaxed), 2);
    Ok(())
}

#[test]
fn null_lists_have_empty_ranges() -> VortexResult<()> {
    let x = list(ints([0, 1000, 1000, 1000, 1001]), ints(0..1001), None)?;
    let col = nested(x, vec![true, false, false, true]);
    let values = scandal::seam::load(&col.array_value()?, &SESSION, |_| unreachable!())?;
    let ctx = &mut ExecutionCtx::new(SESSION.clone());
    let a = values
        .as_ref()
        .clone()
        .execute::<StructArray>(ctx)?
        .unmasked_field(0)
        .clone()
        .execute::<ListViewArray>(ctx)?;
    assert_eq!(a.elements().len(), 1001);
    for i in [1, 2] {
        assert_eq!(
            a.sizes()
                .execute_scalar(i, ctx)?
                .as_primitive()
                .as_::<u64>(),
            Some(0)
        );
    }
    Ok(())
}
