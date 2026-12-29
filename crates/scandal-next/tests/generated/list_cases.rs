//! A row-at-a-time expansion, including the physical parent of each result.
use super::*;
use scandal_next::plan::{UnnestNullHandling, UnnestSpec};
use vortex_array::dtype::FieldPath;
use vortex_error::VortexResult;
use vortex_expr::{pack, root};
use vortex_scan::row_idx::row_idx;

#[derive(Clone, Copy, Debug)]
enum Case {
    Struct,
    Positions,
    ParentNulls,
    LiveElements,
    LivePost,
    Plain,
}

pub(super) fn case(seed: u64) -> VortexResult<()> {
    let modes = [
        Case::Struct,
        Case::Positions,
        Case::ParentNulls,
        Case::LiveElements,
        Case::LivePost,
        Case::Plain,
    ];
    let mode = modes[seed as usize % modes.len()];
    let mut rng = Random(seed);
    let n = 3 + rng.draw(8);
    let limit = 1 + rng.draw(6);
    let mut offsets = vec![0u64];
    for i in 0..n {
        let size = if i < 2 {
            limit + rng.draw(3)
        } else {
            rng.draw(8)
        };
        offsets.push(offsets[i] + size as u64);
    }
    let count = offsets[n] as usize;
    let mut valid = vec![true; count];
    let mut elements =
        ColumnPlan::resident(PrimitiveArray::from_iter(0..count as i64).into_array());
    let value = if matches!(mode, Case::Struct) {
        for flag in &mut valid[1..] {
            *flag = rng.yes();
        }
        elements = nested(elements, valid.clone());
        get_item("x", col("a"))
    } else {
        col("a")
    };
    let elem = elements.dtype().clone();
    let mut lists = Arc::new(ColumnPlan::list(
        DType::List(Arc::new(elem.clone()), Nullability::NonNullable),
        ColumnPlan::resident(PrimitiveArray::from_iter(offsets.iter().copied()).into_array()),
        elements,
        None,
    )?);
    let mut present = vec![true; n];
    if matches!(mode, Case::ParentNulls) {
        present[0] = false;
        for flag in &mut present[2..] {
            *flag = rng.yes();
        }
        if seed > 5 && rng.yes() {
            lists = Arc::new(ColumnPlan::concat(
                lists.dtype().clone(),
                vec![lists.clone(), lists],
            )?);
            present.extend_from_within(..);
        } else {
            lists = Arc::new(ColumnPlan::packed(
                lists.rows(),
                lists.dtype().clone(),
                Cell::ready(lists),
            ));
        }
        lists = Arc::new(ColumnPlan::nullable(
            lists,
            ColumnPlan::resident(BoolArray::from_iter(present.clone()).into_array()),
        )?);
    }
    let p = group(&["a"], vec![lists]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop)?;
    let position = matches!(mode, Case::Positions | Case::Plain);
    let proj = if position {
        pack(
            vec![("v", value), ("i", row_idx())],
            Nullability::NonNullable,
        )
    } else {
        pack(vec![("v", value)], Nullability::NonNullable)
    };
    let mut spec = UnnestSpec::new(path, proj.bind(&row)?);
    let calls = Arc::new(AtomicI64::new(0));
    let live = matches!(mode, Case::LiveElements | Case::LivePost);
    if live {
        let reads = calls.clone();
        let post = matches!(mode, Case::LivePost);
        let filter = dynamic(
            CompareOperator::Lt,
            move || {
                Some(
                    if reads.fetch_add(1, Relaxed) == 0 {
                        count as i64
                    } else {
                        0i64
                    }
                    .into(),
                )
            },
            elem.clone(),
            true,
            if post { col("a") } else { root() },
        );
        if post {
            spec = spec.with_post_filter(filter.bind(&row)?);
        } else {
            spec = spec.with_element_filter(filter.bind(&elem)?);
        }
    } else if matches!(mode, Case::Struct) {
        spec = spec.with_element_filter(lit(true).bind(&elem)?);
    }
    let start = if position { 1 + rng.draw(n - 1) } else { 0 };
    let plain = matches!(mode, Case::Plain);
    let mut selected = vec![true; n];
    let mut threshold = 0;
    if seed > 5 && position {
        for flag in &mut selected[start + 1..] {
            *flag = rng.yes()
        }
        if !plain && rng.yes() {
            threshold = 1 + rng.draw(n - 1);
            spec = spec.with_post_filter(gt(row_idx(), lit((threshold - 1) as u64)).bind(&row)?);
        }
    }
    let emit = if plain {
        Emit::Project(pack(vec![("i", row_idx())], Nullability::NonNullable).bind(p.dtype())?)
    } else {
        Emit::unnest(spec)
    };
    let take = if matches!(mode, Case::ParentNulls) || live || seed > 5 && rng.yes() {
        limit
    } else {
        usize::MAX
    };
    let q = Query {
        rows: position.then(|| {
            RowSet::from_ranges(
                (start..n)
                    .filter(|&i| selected[i])
                    .map(|i| i as u64..i as u64 + 1),
            )
        }),
        filter: None,
        emit,
        ordered: true,
        wanted: if take == usize::MAX {
            Wanted::All
        } else {
            Wanted::First(limit as u64)
        },
    };
    let batches = image::scan(
        p,
        q,
        &SESSION,
        image::Setup {
            batch: if live { 0 } else { 1 + rng.draw(6) },
            ..Default::default()
        },
        |_, _| unreachable!(),
    )?
    .batches;
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut got = vec![];
    for b in batches {
        let positions = b.positions();
        let a = b.array.execute::<StructArray>(&mut ctx)?;
        assert_eq!(positions.len(), a.len());
        for (i, id) in positions.into_iter().enumerate() {
            let x = if plain {
                None
            } else {
                a.unmasked_field(0)
                    .execute_scalar(i, &mut ctx)?
                    .as_primitive()
                    .as_::<i64>()
            };
            if position {
                let projected = a
                    .unmasked_field(usize::from(!plain))
                    .execute_scalar(i, &mut ctx)?
                    .as_primitive()
                    .as_::<u64>();
                assert_eq!(projected, Some(id), "{mode:?} seed {seed}");
            }
            got.push((x, id));
        }
    }
    let mut want = vec![];
    for (i, &exists) in present.iter().enumerate().skip(start.max(threshold)) {
        let j = i % n;
        if !selected[j] {
            continue;
        }
        if plain {
            want.push((None, i as u64));
        } else if exists {
            for k in offsets[j]..offsets[j + 1] {
                want.push((valid[k as usize].then_some(k as i64), i as u64));
            }
        }
    }
    want.truncate(take);
    assert_eq!(
        got,
        want,
        "{mode:?} seed {seed} reads {}",
        calls.load(Relaxed)
    );
    if live {
        assert_eq!(calls.load(Relaxed), 1, "{mode:?} seed {seed}");
    }
    Ok(())
}
