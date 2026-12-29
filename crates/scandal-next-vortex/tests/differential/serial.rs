use super::*;
use scandal_next::plan::{Emit, UnnestNullHandling, UnnestSpec};
use scandal_next::scan::{Query, Wanted};
use vortex_array::dtype::FieldPath;
use vortex_expr::{Lambda, root, var};
use vortex_functions::expr::list_transform;
use vortex_layout::layouts::list::writer::ListLayoutStrategy;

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

#[test]
fn nested_statistics_exclude_the_whole_struct() {
    let session = session();
    let field = Arc::new(Field::new("x", DataType::Int32, false));
    let inner = StructArray::from(vec![(
        field,
        Arc::new(Int32Array::from_iter_values(0..4096)) as ArrayRef,
    )]);
    let batch = RecordBatch::try_from_iter([("s", Arc::new(inner) as ArrayRef)]).unwrap();
    let file = with_statistics(&batch, &session, None);
    let filter = gt(get_item("x", col("s")), lit(5000i32));
    let (rows, stats) = scan(&mut Rng(0), open, &file, Some(&filter), &[0], &session).unwrap();
    assert!(rows.iter().all(|batch| batch.is_empty()));
    assert_eq!(stats.pages_decoded, 0);
}

#[test]
fn unnest_excludes_out_of_range_elements() {
    let session = session();
    let batch = list_queries::data(&mut Rng(1234), 4096);
    let lists = batch.column(0).as_list::<i32>();
    let expected = lists
        .iter()
        .flatten()
        .flat_map(|a| {
            a.as_primitive::<arrow_array::types::Int32Type>()
                .iter()
                .flatten()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let array = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch)), &schema)
        .unwrap();
    let path = FieldPath::from_name("l");
    let file = block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let writer = WriteStrategyBuilder::from_session(&session)
            .with_row_block_size(512)
            .with_data_block_target_bytes(None)
            .build();
        let lists = ListLayoutStrategy::default()
            .with_elements(Arc::clone(&writer))
            .with_offsets(writer);
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_field_writer(path.clone(), Arc::new(lists))
            .build();
        let mut out = ByteBufferMut::empty();
        session
            .write_options()
            .disable_editions()
            .with_strategy(strategy)
            .write(&mut out, array.to_array_stream())
            .await
            .unwrap();
        Bytes::copy_from_slice(out.freeze().as_slice())
    });
    let plan = common::load(&mut Rng(0), open, &file, &session).unwrap();
    let row = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let elem = UnnestSpec::elem_dtype(plan.dtype(), &path).unwrap();
    let project = pack([("v", col("l"))], Nullability::NonNullable)
        .bind(&row)
        .unwrap();
    let run = |limit: i32| {
        let plan = common::load(&mut Rng(0), open, &file, &session).unwrap();
        let spec = UnnestSpec::new(path.clone(), project.clone())
            .with_element_filter(gt(root(), lit(limit)).bind(&elem).unwrap());
        let query = Query {
            rows: None,
            filter: None,
            emit: Emit::unnest(spec),
            ordered: true,
            wanted: Wanted::All,
        };
        list_queries::scan(&plan, &file, &session, query, 0)
    };
    let [all, partial, none] = [-1, 98, 100].map(|limit| {
        let (rows, work) = run(limit);
        let values = rows.iter().map(|v| v.as_primitive().as_::<i32>().unwrap());
        assert!(
            values.eq(expected.iter().copied().filter(|&x| x > limit)),
            "limit {limit}, work {work:?}"
        );
        work
    });
    assert!(
        partial[1] < all[1],
        "all {all:?}, partial {partial:?}, none {none:?}"
    );
    assert_eq!(
        none[0], 0,
        "all {all:?}, partial {partial:?}, none {none:?}"
    );
    assert!(
        none[2] < all[2],
        "all {all:?}, partial {partial:?}, none {none:?}"
    );
}
