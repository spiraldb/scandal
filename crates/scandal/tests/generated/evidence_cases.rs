//! A file with distinct, lazily created statistics for each row group.
//! The host may keep the output but it has no use for the old zone tables.

use super::*;
use parking_lot::Mutex;
use vortex_array::dtype::PType;
use vortex_error::VortexResult;

pub(super) fn case(seed: u64) -> VortexResult<()> {
    let prefix = match seed % 16 {
        0 => false,
        1 => return overlong(seed),
        2 => return declared(seed),
        3 => true,
        _ => return Ok(()),
    };
    let mut rng = Random(seed ^ 0x82c4_3154);
    let n = 8 + rng.draw(12);
    let width = 2 + rng.draw(13) as u64;
    let cut = 1 + rng.draw(width as usize - 1);
    let ty = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![ty.clone(); 2]),
        Nullability::NonNullable,
    );
    let markers = Arc::new(Mutex::new(vec![]));
    let created = markers.clone();
    let ends = (1..=n as u64).map(|i| i * width).collect();
    let file = Plan::groups(root.clone(), ends, move |i, rows, schema| {
        let ends: Arc<[u64]> = [width].into();
        created.lock().push((i, Arc::downgrade(&ends)));
        let map = Cell::ready(ZoneTable::from_zones(
            ty.clone(),
            ends,
            &[Zone {
                min: Some(0_i64.into()),
                upper: Some(InclusiveUpper((width as i64 - 1).into())),
                ..Default::default()
            }],
            &mut ExecutionCtx::new(SESSION.clone()),
        )?);
        let column = |base| {
            Arc::new(ColumnPlan::array(
                width,
                ty.clone(),
                Span {
                    object: 0,
                    offset: base + i as u64 * 4096,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter(0..width as i64).into_array()),
            ))
        };
        let fields = Children::resident(vec![column(0), column(1_000_000)]);
        Ok(Plan::group(rows, schema, fields)?
            .with_evidence(Evidence::Zones(Arc::new(move |_| Some(map.clone())))))
    })?;
    let plan = Plan::unopened(width * n as u64, root.clone(), Cell::ready(Arc::new(file)));
    let query = Query {
        rows: None,
        filter: Some(lt(col("x"), lit(cut as i64)).bind(&root)?),
        emit: Path::project(&root, vec![FieldOrdinal(usize::from(prefix)).into()])?,
        ordered: true,
        wanted: if prefix {
            Wanted::First(1)
        } else {
            Wanted::All
        },
    };
    let mut delivered = 0;
    let mut seen = |batch: &Batch| {
        delivered += batch.array.len();
        let complete = delivered / cut;
        if complete > 0 && complete <= n / 2 {
            let markers = markers.lock();
            assert!(!markers.is_empty());
            for (i, table) in &*markers {
                if *i < complete {
                    assert_eq!(table.strong_count(), 0, "seed {seed}, retired group {i}");
                }
            }
        }
    };
    image::scan(
        Arc::new(plan),
        query,
        &SESSION,
        image::Setup {
            sources: image::one(b"table"),
            seen: Some(&mut seen),
            pick: Some(&mut |n| rng.draw(n)),
            ..Default::default()
        },
        |_, r| {
            // The prefix is settled before the projection requests its first page.
            if prefix && r.start == 1_000_000 {
                let markers = markers.lock();
                assert!(!markers.is_empty());
                for (i, table) in &*markers {
                    assert_eq!(table.strong_count(), 0, "seed {seed}, cut group {i}");
                }
            }
            Ok(vec![0; (r.end - r.start) as usize].into())
        },
    )?;
    assert_eq!(delivered, if prefix { 1 } else { cut * n });
    Ok(())
}

fn overlong(seed: u64) -> VortexResult<()> {
    let width = 1 + seed % 9;
    let ty = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![ty.clone()]),
        Nullability::NonNullable,
    );
    let file = Plan::groups(
        root.clone(),
        [width, 2 * width].into(),
        move |i, rows, schema| {
            let column = ColumnPlan::resident(
                PrimitiveArray::from_iter((0..width).map(move |_| 10_i64 + i as i64)).into_array(),
            );
            let group = Plan::group(rows, schema, Children::resident(vec![column]))?;
            if i == 0 {
                let map = Cell::ready(ZoneTable::from_zones(
                    ty.clone(),
                    [width * 2].into(),
                    &[Zone::from_constant(&10_i64.into(), 2 * width)],
                    &mut ExecutionCtx::new(SESSION.clone()),
                )?);
                return Ok(
                    group.with_evidence(Evidence::Zones(Arc::new(move |_| Some(map.clone()))))
                );
            }
            Ok(group)
        },
    )?;
    let plan = Plan::unopened(2 * width, root.clone(), Cell::ready(Arc::new(file)));
    let query = Query {
        rows: None,
        filter: None,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()])?,
        ordered: true,
        wanted: Wanted::All,
    };
    let output = image::scan(
        Arc::new(plan),
        query,
        &SESSION,
        Default::default(),
        |_, _| unreachable!(),
    )?;
    assert_eq!(
        output
            .batches
            .iter()
            .map(|batch| batch.array.len() as u64)
            .sum::<u64>(),
        2 * width
    );
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    for batch in output.batches {
        let values = batch.array.clone().execute::<StructArray>(&mut ctx)?;
        for (j, i) in batch.positions().into_iter().enumerate() {
            assert_eq!(
                values
                    .unmasked_field(0)
                    .execute_scalar(j, &mut ctx)?
                    .as_primitive()
                    .as_::<i64>(),
                Some(10_i64 + (i / width) as i64),
                "seed {seed}, row {i}"
            );
        }
    }
    Ok(())
}

fn declared(seed: u64) -> VortexResult<()> {
    let rows = 1 + seed % 17;
    let span = Span {
        object: 0,
        offset: seed,
        len: 1,
    };
    let ty = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![ty.clone()]),
        Nullability::NonNullable,
    );
    let column = Arc::new(ColumnPlan::array(rows, ty, span, move |_| {
        Ok(PrimitiveArray::from_iter(0..rows as i64).into_array())
    }));
    let hold = Cell::read(span, |_| Ok(Step::Ready((), 0)));
    let file =
        Arc::new(Plan::group(rows, root.clone(), Children::resident(vec![column]))?.holding(&hold));
    let plan = Plan::unopened(
        rows,
        root.clone(),
        Cell::read(span, move |_| Ok(Step::Ready(file.clone(), 0))),
    );
    let query = Query {
        rows: None,
        filter: None,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()])?,
        ordered: true,
        wanted: Wanted::All,
    };
    let output = image::scan(
        Arc::new(plan),
        query,
        &SESSION,
        image::Setup {
            sources: image::one(b"s"),
            ..Default::default()
        },
        |_, _| Ok(vec![1].into()),
    )?;
    assert_eq!(output.reads, 1, "seed {seed}");
    Ok(())
}
