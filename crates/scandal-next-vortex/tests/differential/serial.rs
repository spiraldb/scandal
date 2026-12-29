use super::*;
use scandal_next::plan::Emit;
use scandal_next::scan::{Query, Wanted};
use vortex_expr::{Lambda, var};
use vortex_functions::expr::list_transform;

fn sample(seed: u64, session: &VortexSession) -> (Bytes, RecordBatch) {
    let mut rng = Rng(seed);
    let rows = rng.pick(&[300, 2000, 4096]);
    let ids = Int32Array::from_iter_values((0..rows).map(|_| rng.below(1000) as i32));
    let words =
        StringArray::from_iter_values((0..rows).map(|_| format!("frequent {}", rng.below(4))));
    let mut columns = vec![
        ("id", Arc::new(ids) as ArrayRef),
        ("text", Arc::new(words) as ArrayRef),
    ];
    let types: Vec<_> = types()
        .into_iter()
        .filter(|t| !matches!(t, DataType::FixedSizeBinary(_)))
        .collect();
    let dtype = &types[seed as usize % types.len()];
    columns.push(("value", column(&mut rng, dtype, rows, true)));
    if seed.is_multiple_of(4) {
        let lists = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>(
            (0..rows).map(|_| (rng.below(4) != 0).then(|| vec![None, Some(rng.next() as i32)])),
        );
        columns.push(("list", Arc::new(lists)));
    } else {
        let mut inner = column(&mut rng, &DataType::Int32, rows, true);
        for _ in 0..1 + rng.below(3) {
            let field = Arc::new(Field::new("child", inner.data_type().clone(), true));
            let mask = Int32Array::from_iter((0..rows).map(|_| (rng.below(5) > 0).then_some(1)));
            inner = Arc::new(StructArray::new(
                vec![field].into(),
                vec![inner],
                mask.logical_nulls(),
            ));
        }
        columns.push(("nested", inner));
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    (write(&mut rng, &batch, session).unwrap(), batch)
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
    for kind in [
        "vortex.struct",
        "vortex.flat",
        "vortex.chunked",
        "vortex.dict",
        "vortex.zoned",
    ] {
        assert!(seen.contains_key(kind), "{kind}");
    }
}

#[test]
fn required_struct_keeps_its_last_field() {
    let session = session();
    let ids = Arc::new(Int32Array::from_iter_values(0..100)) as ArrayRef;
    let pair = StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Int32, false)),
            ids.clone(),
        ),
        (
            Arc::new(Field::new("y", DataType::Int32, false)),
            ids.clone(),
        ),
    ]);
    let batch =
        RecordBatch::try_from_iter([("id", ids), ("pair", Arc::new(pair) as ArrayRef)]).unwrap();
    let file = write(&mut Rng(1), &batch, &session).unwrap();
    let filter = gt(col("id"), lit(50_i32));
    let want = expected(&batch, Some(&filter), &[1], &session);
    readers::Totals::default().check(&mut Rng(1), open, &file, &filter, &[1], &session, &want);
}

#[test]
fn shredded_lists() {
    let session = session();
    let lists = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(1), None]),
        None,
        Some(vec![]),
        Some(vec![Some(4)]),
    ]);
    let batch = RecordBatch::try_from_iter([("list", Arc::new(lists) as ArrayRef)]).unwrap();
    let file = shredded(&batch, &session);
    let mut seen = BTreeMap::new();
    layouts(&file, &session, &mut seen);
    assert!(seen.contains_key("vortex.list"), "{seen:?}");
    let want = expected(&batch, None, &[0], &session);
    let (got, _) =
        readers::ordered::ordered(&mut Rng(7), open, &file, None, &[0], &session, true).unwrap();
    assert!(same_rows(&concat(got, &want, &session), &want));
}

pub(super) fn shredded(batch: &RecordBatch, session: &VortexSession) -> Bytes {
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let a = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch.clone())), &schema)
        .unwrap();

    block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let flat = || Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()));
        let strategy = TableStrategy::new(flat(), flat()).with_list_layout();
        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(Arc::new(strategy))
            .write(&mut out, a.to_array_stream())
            .await
            .unwrap();
        Bytes::copy_from_slice(out.freeze().as_slice())
    })
}

#[path = "../../../scandal-next-parquet/tests/common/list_queries.rs"]
mod list_queries;

#[test]
fn arrow_list_queries() {
    let session = session();
    let count = std::env::var("LIST_FILES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(3);
    for i in 0..=count {
        let seed = 1000 + i;
        let measure = i == 0;
        let batch = list_queries::data(&mut Rng(seed), if measure { 32768 } else { 19 });
        let file = shredded(&batch, &session);
        list_queries::check(open, &file, &batch, &session, seed, 50, measure);
    }
}

#[test]
fn a_field_of_list_elements_skips_its_sibling() {
    let session = session();
    let batch = list_queries::data(&mut Rng(1234), 32768);
    let l = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let (_, offsets, x, nulls) = l.clone().into_parts();
    let y = Arc::new(Int32Array::from_iter_values(0..x.len() as i32)) as ArrayRef;
    let points = StructArray::from(vec![
        (Arc::new(Field::new("x", DataType::Int32, true)), x),
        (Arc::new(Field::new("y", DataType::Int32, false)), y),
    ]);
    let item = Arc::new(Field::new("item", points.data_type().clone(), false));
    let field = ListArray::new(item, offsets, Arc::new(points), nulls);
    let data = RecordBatch::try_from_iter([("l", Arc::new(field) as ArrayRef)]).unwrap();
    let file = shredded(&data, &session);
    let plan = common::resolve(
        &open(0, file.len() as u64, &session),
        &file,
        &mut Rng(1),
        &session,
    )
    .unwrap();
    let scan = |e| {
        let emit = Emit::Project(
            pack([("v", e)], Nullability::NonNullable)
                .bind(plan.dtype())
                .unwrap(),
        );
        let q = Query {
            rows: None,
            filter: None,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        list_queries::scan(&plan, &file, &session, q, 0)
    };
    let (_, whole) = scan(col("l"));
    let (actual, one) = scan(list_transform(
        col("l"),
        Lambda::new(["p"], get_item("x", var("p"))).unwrap(),
    ));
    println!("whole struct {whole:?}, x only {one:?}");
    assert!(one[1] < whole[1] && one[2] < whole[2]);
    assert_eq!(actual.len(), l.len());
    for (v, list) in actual.iter().zip(l.iter()) {
        let got = v.as_list().elements().map(|xs| {
            xs.iter()
                .map(|x| x.as_primitive().as_::<i32>())
                .collect::<Vec<_>>()
        });
        assert_eq!(
            got,
            list.map(|a| a
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
                .collect())
        );
    }
}
