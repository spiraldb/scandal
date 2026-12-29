//! Compare binding a file in storage order with a plain rewrite in table order.
use super::*;
use scandal::plan::{FieldIds, Names, SchemaEvolution, TargetField};
use vortex_array::ArrayRef;
use vortex_array::arrays::{FixedSizeListArray, ListViewArray, MapArray};
use vortex_array::dtype::{
    MapDType,
    Nullability::{NonNullable, Nullable},
};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_error::VortexResult;
use vortex_expr::eq;

fn scan(
    plan: Arc<Plan>,
    filter: Option<vortex_expr::Expression>,
    index: Option<usize>,
) -> VortexResult<Vec<Scalar>> {
    let path = match index {
        Some(i) => Path::from(&[FieldOrdinal(0), FieldOrdinal(0), FieldOrdinal(i)][..]),
        None => FieldOrdinal(0).into(),
    };
    let q = Query {
        filter: filter.map(|f| f.bind(plan.dtype())).transpose()?,
        emit: Path::project(plan.dtype(), vec![path])?,
        ordered: true,
        rows: None,
        wanted: Wanted::All,
    };
    let answer = image::scan(plan, q, &SESSION, Default::default(), |_, _| unreachable!())?;
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut out = vec![];
    for batch in answer.batches {
        for i in 0..batch.array.len() {
            out.push(batch.array.execute_scalar(i, &mut ctx)?);
        }
    }
    Ok(out)
}

pub(super) fn case(seed: u64) -> VortexResult<()> {
    let mut rng = Random(seed ^ 0x6543_21aa);
    let mode = seed % 6;
    let n = 2 * (2 + rng.draw(9));
    let valid: Vec<_> = (0..n).map(|i| i == 1 || i > 1 && rng.yes()).collect();
    let outer: Vec<_> = (0..n).map(|i| i < 2 || rng.yes()).collect();
    let codes: Vec<_> = (0..n).map(|_| rng.draw(4) as u32).collect();
    let nums = [-3i32, 0, 4, 19];
    let a: Vec<_> = codes.iter().map(|&c| nums[c as usize]).collect();
    let b: Vec<_> = (0..n)
        .map(|_| rng.yes().then(|| rng.draw(50) as i32))
        .collect();
    let fallback = rng.draw(15) as i64;
    let wrap = |names: &[&'static str],
                arrays: Vec<ArrayRef>,
                stored: bool|
     -> VortexResult<Arc<Plan>> {
        let bits = BoolArray::from_iter(valid.iter().copied()).into_array();
        let values = if mode < 3 {
            let mut cols = arrays
                .into_iter()
                .map(ColumnPlan::resident)
                .collect::<Vec<_>>();
            if stored && mode != 1 {
                let keys = ColumnPlan::resident(
                    PrimitiveArray::from_iter(codes.iter().copied()).into_array(),
                );
                let entries = ColumnPlan::resident(PrimitiveArray::from_iter(nums).into_array());
                cols[1] = Arc::new(ColumnPlan::dict(keys, entries)?);
            }
            let s = Arc::new(ColumnPlan::structure(
                n as u64,
                schema(names, &cols, Nullable),
                Children::resident(cols),
                Some(ColumnPlan::resident(bits)),
            )?);
            if mode < 2 {
                nested(s, outer.clone())
            } else {
                let list = Arc::new(ColumnPlan::list(
                    DType::list(s.dtype().clone(), NonNullable),
                    ColumnPlan::resident(
                        PrimitiveArray::from_iter((0..=n as u64).step_by(2)).into_array(),
                    ),
                    s,
                    None,
                )?);
                Arc::new(ColumnPlan::packed(
                    list.rows(),
                    list.dtype().clone(),
                    Cell::ready(list),
                ))
            }
        } else {
            let values = StructArray::try_new(
                names.iter().copied().collect(),
                arrays,
                n,
                Validity::Array(bits),
            )?
            .into_array();
            let data = if mode == 3 {
                FixedSizeListArray::try_new(values, 2, Validity::NonNullable, n / 2)?.into_array()
            } else {
                let map = (mode == 4)
                    .then(|| {
                        MapDType::try_new(
                            Scalar::from(1i32).dtype().clone(),
                            values.dtype().clone(),
                            false,
                        )
                    })
                    .transpose()?;
                let values = if let Some(map) = &map {
                    let keys = PrimitiveArray::from_iter(0..n as i32).into_array();
                    StructArray::try_new_with_dtype(
                        vec![keys, values],
                        map.entries_dtype().as_struct_fields().clone(),
                        n,
                        Validity::NonNullable,
                    )?
                    .into_array()
                } else {
                    values
                };
                let list = ListViewArray::try_new(
                    values,
                    PrimitiveArray::from_iter((0..n as u32).step_by(2)).into_array(),
                    PrimitiveArray::from_iter(vec![2u32; n / 2]).into_array(),
                    Validity::NonNullable,
                    &mut ExecutionCtx::new(SESSION.clone()),
                )?;
                match map {
                    Some(map) => MapArray::try_new(map, list)?.into_array(),
                    None => list.into_array(),
                }
            };
            ColumnPlan::resident(data)
        };
        Ok(group(&["s"], vec![values]))
    };
    let file = wrap(
        &["old_b", "old_a", "removed"],
        vec![
            PrimitiveArray::from_option_iter(b.iter().copied()).into_array(),
            PrimitiveArray::from_iter(a.iter().copied()).into_array(),
            PrimitiveArray::from_iter(0..n as i32).into_array(),
        ],
        true,
    )?;
    let plain = wrap(
        &["a", "missing", "b", "default"],
        vec![
            PrimitiveArray::from_iter(a.iter().copied().map(i64::from)).into_array(),
            PrimitiveArray::from_option_iter(vec![None::<i64>; n]).into_array(),
            PrimitiveArray::from_option_iter(b.iter().map(|v| v.map(i64::from))).into_array(),
            PrimitiveArray::from_iter(vec![fallback; n]).into_array(),
        ],
        false,
    )?;
    let mut target = TargetField::children_of(plain.dtype()).remove(0);
    let item = usize::from(mode == 4);
    let children = &mut target.children[item].children;
    let mut physical = FieldIds {
        children: vec![FieldIds::default(); item + 1],
        ..Default::default()
    };
    if rng.yes() {
        for (child, id) in children.iter_mut().zip([1, 4, 2, 5]) {
            child.field_id = Some(id);
        }
        physical.children[item].children = [2, 1, 3]
            .map(|id| FieldIds {
                id: Some(id),
                children: vec![],
            })
            .into();
    } else {
        children[0].physical_name = Some("old_a".into());
        children[2].physical_name = Some("old_b".into());
    }
    children[3].initial_default = Some(Scalar::from(fallback));
    let table = SchemaEvolution::from_fields(vec![target], NonNullable);
    let file = Arc::new(
        Arc::into_inner(file)
            .unwrap()
            .with_field_ids(vec![physical])?,
    );
    let bound = table.bind_file(&file, Names::Exact, &[])?;
    let filter = if mode <= 1 && rng.yes() {
        let value = get_item("a", get_item("x", col("s")));
        Some(eq(value, lit(i64::from(nums[rng.draw(4)]))))
    } else {
        None
    };
    let project = (mode == 1).then(|| rng.draw(4));
    assert_eq!(
        scan(bound, filter.clone(), project)?,
        scan(plain, filter, project)?,
        "seed {seed}"
    );
    Ok(())
}

#[test]
fn drop_last_element_field() -> VortexResult<()> {
    let array = StructArray::try_new(
        ["x"].into(),
        vec![PrimitiveArray::from_iter([1i32, 2]).into_array()],
        2,
        Validity::Array(BoolArray::from_iter([true, false]).into_array()),
    )?
    .into_array();
    let wrap = |array| -> VortexResult<_> {
        let list = FixedSizeListArray::try_new(array, 2, Validity::NonNullable, 1)?.into_array();
        Ok(group(&["s"], vec![ColumnPlan::resident(list)]))
    };
    let file = wrap(array)?;
    let expected = wrap(
        StructArray::try_new(
            Default::default(),
            vec![],
            2,
            Validity::Array(BoolArray::from_iter([true, false]).into_array()),
        )?
        .into_array(),
    )?;
    let bound =
        SchemaEvolution::new(expected.dtype().clone())?.bind_file(&file, Names::Exact, &[])?;
    assert_eq!(scan(bound, None, None)?, scan(expected, None, None)?);
    Ok(())
}
