//! A file with distinct, lazily created statistics for each row group.
//! The host may keep the output but it has no use for the old zone tables.

use super::*;
use parking_lot::Mutex;
use vortex_array::dtype::PType;
use vortex_error::VortexResult;

pub(super) fn case(seed: u64) -> VortexResult<()> {
    if !seed.is_multiple_of(16) {
        return Ok(());
    }
    let mut rng = Random(seed ^ 0x82c4_3154);
    let n = 8 + rng.draw(12);
    let width = 2 + rng.draw(13) as u64;
    let cut = 1 + rng.draw(width as usize - 1);
    let ty = DType::Primitive(PType::I64, Nullability::NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![ty.clone()]),
        Nullability::NonNullable,
    );
    let markers = Arc::new(Mutex::new(vec![]));
    let created = markers.clone();
    let ends = (1..=n as u64).map(|i| i * width).collect();
    let file = Plan::groups(root.clone(), ends, move |i| {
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
        let column = ColumnPlan::array(
            width,
            ty.clone(),
            Span {
                object: 0,
                offset: i as u64 * 4096,
                len: 1,
            },
            move |_| Ok(PrimitiveArray::from_iter(0..width as i64).into_array()),
        );
        Ok((
            Children::resident(vec![Arc::new(column)]),
            vec![Evidence::Zones(Arc::new(move |_| Some(map.clone())))],
        ))
    })?;
    let plan = Plan::unopened(width * n as u64, root.clone(), Cell::ready(Arc::new(file)));
    let query = Query {
        rows: None,
        filter: Some(lt(col("x"), lit(cut as i64)).bind(&root)?),
        emit: Path::project(&root, vec![FieldOrdinal(0).into()])?,
        ordered: true,
        wanted: Wanted::All,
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
        |_, r| Ok(vec![0; (r.end - r.start) as usize].into()),
    )?;
    assert_eq!(delivered, cut * n);
    Ok(())
}
