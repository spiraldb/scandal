use super::*;

fn sample(seed: u64, session: &VortexSession) -> (Bytes, RecordBatch) {
    let mut rng = Rng(seed);
    let rows = rng.pick(&[300, 2000, 4096]);
    let ids = Int32Array::from_iter_values((0..rows).map(|_| rng.below(1000) as i32));
    let words = StringArray::from_iter_values((0..rows).map(|_| format!("frequent {}", rng.below(4))));
    let mut columns = vec![("id", Arc::new(ids) as ArrayRef), ("text", Arc::new(words) as ArrayRef)];
    let types: Vec<_> = types().into_iter().filter(|t| !matches!(t, DataType::FixedSizeBinary(_))).collect();
    let dtype = &types[seed as usize % types.len()];
    columns.push(("value", column(&mut rng, dtype, rows, true)));
    if seed % 4 == 0 {
        let lists = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>(
            (0..rows).map(|_| (rng.below(4) != 0).then(|| vec![None, Some(rng.next() as i32)])),
        );
        columns.push(("list", Arc::new(lists)));
    } else {
        let mut inner = column(&mut rng, &DataType::Int32, rows, true);
        for _ in 0..1 + rng.below(3) {
            let field = Arc::new(Field::new("child", inner.data_type().clone(), true));
            let mask = Int32Array::from_iter((0..rows).map(|_| (rng.below(5) > 0).then_some(1)));
            inner = Arc::new(StructArray::new(vec![field].into(), vec![inner], mask.logical_nulls()));
        }
        columns.push(("nested", inner));
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    (write(&mut rng, &batch, session).unwrap(), batch)
}

#[test]
fn declarations_across_processes() {
    let session = session();
    readers::tree(open, &session, || sample(5, &session).0);
}

#[test]
fn layouts_and_types() {
    let session = session();
    let mut seen = BTreeMap::new();
    let mut total = readers::Totals::default();
    for seed in 0..100 {
        let (file, batch) = sample(seed, &session);
        layouts(&file, &session, &mut seen);
        let mut rng = Rng(seed ^ 92);
        let filter = gt(col("id"), lit(rng.below(950) as i32));
        let mut projection = [1, 2, 3];
        projection.rotate_left(rng.below(3));
        let want = expected(&batch, Some(&filter), &projection, &session);
        total.check(&mut rng, open, &file, &filter, &projection, &session, &want);
    }
    println!("{total:?} {seen:?}");
    for kind in ["vortex.struct", "vortex.flat", "vortex.chunked", "vortex.dict", "vortex.zoned"] {
        assert!(seen.contains_key(kind), "{kind}");
    }
}

#[test]
fn required_struct_keeps_its_last_field() {
    let session = session();
    let ids = Arc::new(Int32Array::from_iter_values(0..100)) as ArrayRef;
    let pair = StructArray::from(vec![
        (Arc::new(Field::new("x", DataType::Int32, false)), ids.clone()),
        (Arc::new(Field::new("y", DataType::Int32, false)), ids.clone()),
    ]);
    let batch = RecordBatch::try_from_iter([("id", ids), ("pair", Arc::new(pair) as ArrayRef)]).unwrap();
    let file = write(&mut Rng(1), &batch, &session).unwrap();
    let filter = gt(col("id"), lit(50_i32));
    let want = expected(&batch, Some(&filter), &[1], &session);
    readers::Totals::default().check(&mut Rng(1), open, &file, &filter, &[1], &session, &want);
}
