//! What a list in a page reads.
use super::scheduler::tests::{Ask, ints, table};
use super::*;
use crate::condition::Advice;
use crate::plan::{Children, Plan};
use crate::plan::{Emit, UnnestSpec};
use crate::scan::Wanted;
use scandal_vortex_kernels::list_reduce::{ListReduce, Reduction};
use std::sync::atomic::{AtomicUsize, Ordering};
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_array::scalar::NumericOperator;
use vortex_array::{IntoArray, arrays::PrimitiveArray};
use vortex_expr::{Expression, ScalarFnExprExt, and, col, get_item, gt, lit, lt, pack};
use vortex_expr::{binary, root};
use vortex_functions::expr::list_length;

/// Lists of 0, 3, 2, 3, 0 and 4 elements. Their offsets are in two pages from byte 0 and the elements,
/// which count up from 0, in three pages of 4 from byte 100. The column b counts the rows.
fn plan() -> Arc<Plan> {
    let lists = DType::List(Arc::new(DType::from(PType::I64)), NonNullable);
    let lists = ColumnPlan::list(
        lists,
        ints([0, 0, 3, 5, 8, 8, 12], &[3, 7], 0),
        ints(0..12, &[4, 8, 12], 100),
        None,
    )
    .unwrap();
    table(vec![Arc::new(lists), ints(0..6, &[6], 200)])
}

fn run(
    workers: usize,
    emit: Expression,
    filter: Option<Expression>,
    wanted: Wanted,
    late: Option<u64>,
) -> (Vec<Vec<Option<i64>>>, Vec<u64>) {
    let plan = plan();
    let emit = Emit::Project(pack([("v", emit)], NonNullable).bind(plan.dtype()).unwrap());
    Ask {
        workers,
        plan,
        filter,
        rows: None,
        wanted,
        emit: Some(emit),
    }
    .reads(late)
    .unwrap()
}

#[test]
fn a_list_reads_its_offsets_and_then_the_elements_of_the_selected_rows() {
    for workers in [1, 3] {
        let run = |emit, filter| run(workers, emit, filter, Wanted::All, None);
        let some = |v: &[i64]| v.iter().copied().map(Some).collect::<Vec<_>>();
        // Both pages of rows need the elements 4 to 7.
        let (rows, reads) = run(col("a"), None);
        assert_eq!(
            rows,
            [
                &[0][..],
                &[3, 0, 1, 2],
                &[2, 3, 4],
                &[3, 5, 6, 7],
                &[0],
                &[4, 8, 9, 10, 11]
            ]
            .map(some)
        );
        assert_eq!(reads, [0, 6, 100, 108, 116], "{workers}");
        // Nor the first page of offsets.
        let (rows, reads) = run(
            col("a"),
            Some(and(gt(col("b"), lit(2i64)), lt(col("b"), lit(5i64)))),
        );
        assert_eq!(rows, [&[3, 5, 6, 7][..], &[0]].map(some));
        assert_eq!(reads, [6, 108, 200], "{workers}");
        // A length needs no element.
        let (rows, reads) = run(
            list_length(col("a")),
            Some(gt(list_length(col("a")), lit(2u64))),
        );
        assert_eq!(rows, [&[3][..], &[3], &[4]].map(some));
        assert_eq!(reads, [0, 6], "{workers}");
    }
}

#[test]
fn list_count_reads_nullable_codes_without_the_dictionary_values() {
    let codes = ColumnPlan::resident(
        PrimitiveArray::from_option_iter::<u32, _>([Some(0), None, Some(0), Some(1)]).into_array(),
    );
    let elements = ColumnPlan::dict(codes, ints([40, 60], &[2], 100)).unwrap();
    let list = ColumnPlan::list(
        DType::List(Arc::new(elements.dtype().clone()), NonNullable),
        ints([0, 2, 2, 4], &[4], 0),
        Arc::new(elements),
        None,
    )
    .unwrap();
    let plan = table(vec![Arc::new(list)]);
    let count = ListReduce.new_expr(Reduction::Count, [col("a")]);
    let emit = Emit::Project(
        pack([("n", count)], NonNullable)
            .bind(plan.dtype())
            .unwrap(),
    );
    let (rows, reads) = Ask {
        workers: 1,
        plan,
        filter: None,
        rows: None,
        wanted: Wanted::All,
        emit: Some(emit),
    }
    .reads(None)
    .unwrap();
    assert_eq!(rows, [vec![Some(1)], vec![Some(0)], vec![Some(2)]]);
    assert_eq!(reads, [0]);
}

#[test]
fn neighbours_share_the_elements_between_them() {
    // The first page of offsets comes when the second page of rows is done.
    let (rows, reads) = run(1, col("a"), None, Wanted::All, Some(0));
    assert_eq!((rows.len(), reads), (6, vec![0, 6, 100, 108, 116]));
}

#[test]
fn an_unnest_reads_what_its_element_filter_keeps() {
    let int = DType::from(PType::I64);
    let pair = DType::Struct(
        StructFields::new(["p", "q"].into(), vec![int; 2]),
        NonNullable,
    );
    let elements = ColumnPlan::structure(
        12,
        pair.clone(),
        Children::resident(vec![
            ints(0..12, &[4, 8, 12], 100),
            ints(20..32, &[4, 8, 12], 300),
        ]),
        None,
    )
    .unwrap();
    let lists = ColumnPlan::list(
        DType::List(Arc::new(pair.clone()), NonNullable),
        ints([0, 0, 3, 5, 8, 8, 12], &[7], 0),
        Arc::new(elements),
        None,
    )
    .unwrap();
    let plan = table(vec![Arc::new(lists), ints(0..6, &[6], 200)]);
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, Default::default()).unwrap();
    let out = pack(
        [("b", col("b")), ("q", get_item("q", col("a")))],
        NonNullable,
    )
    .bind(&row)
    .unwrap();
    let run = |least: i64, wanted| {
        let spec = UnnestSpec::new(path.clone(), out.clone())
            .with_element_filter(gt(col("p"), lit(least)).bind(&pair).unwrap());
        Ask {
            workers: 1,
            plan: plan.clone(),
            filter: None,
            rows: None,
            wanted,
            emit: Some(Emit::unnest(spec)),
        }
        .reads(None)
        .unwrap()
    };
    let row = |b, q| vec![Some(b), Some(q)];
    assert_eq!(
        run(9, Wanted::All),
        (
            vec![row(5, 30), row(5, 31)],
            vec![0, 100, 108, 116, 200, 316]
        )
    );
    // Rows that put nothing out need no other column.
    assert_eq!(run(99, Wanted::All), (vec![], vec![0, 100, 108, 116]));
    // A limit counts elements, also within a row.
    assert_eq!(
        run(1, Wanted::First(3)).0,
        [row(1, 22), row(2, 23), row(2, 24)]
    );
}

#[test]
fn adjacent_lists_share_a_whole_element_decode_even_if_the_first_offset_is_late() {
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let dtype = DType::from(PType::I64);
    let elements = ColumnPlan::array(
        12,
        dtype.clone(),
        Span {
            object: 0,
            offset: 100,
            len: 1,
        },
        move |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(PrimitiveArray::from_iter(0..12i64).into_array())
        },
    );
    let lists = ColumnPlan::list(
        DType::List(Arc::new(dtype), NonNullable),
        ints([0, 0, 3, 5, 8, 8, 12], &[3, 7], 0),
        Arc::new(elements),
        None,
    )
    .unwrap();
    let plan = table(vec![Arc::new(lists)]);
    let (rows, reads) = Ask {
        workers: 1,
        plan,
        filter: None,
        rows: None,
        wanted: Wanted::All,
        emit: None,
    }
    .reads(Some(0))
    .unwrap();
    assert_eq!(
        (rows.len(), reads, count.load(Ordering::Relaxed)),
        (6, vec![0, 6, 100], 1)
    );
}

#[test]
fn cold_advice_before_a_fallible_expansion() {
    let plan = plan();
    let path = FieldPath::from_name("a");
    let row = UnnestSpec::virtual_row_dtype(plan.dtype(), &path, Default::default()).unwrap();
    let elem = UnnestSpec::elem_dtype(plan.dtype(), &path).unwrap();
    let test = gt(binary(NumericOperator::Div, lit(12i64), root()), lit(1i64));
    let spec = UnnestSpec::new(
        path,
        pack([("a", col("a"))], NonNullable).bind(&row).unwrap(),
    )
    .with_element_filter(test.bind(&elem).unwrap());
    let advice = Advice::new(gt(col("b"), lit(1i64)).bind(plan.dtype()).unwrap()).unwrap();
    let rows = Ask {
        workers: 1,
        plan,
        filter: None,
        rows: None,
        wanted: Wanted::Candidates(vec![advice]),
        emit: Some(Emit::unnest(spec)),
    }
    .output()
    .unwrap();
    assert_eq!(rows, (3..=6).map(|v| vec![Some(v)]).collect::<Vec<_>>());
}

#[test]
fn zipped_lists_pad_before_filtering_and_counting_the_limit() {
    let list = |offsets: [i64; 5], base| {
        Arc::new(
            ColumnPlan::list(
                DType::List(Arc::new(DType::from(PType::I64)), NonNullable),
                ints(offsets, &[5], base),
                ints(1..5, &[4], base + 20),
                None,
            )
            .unwrap(),
        )
    };
    let plan = table(vec![
        list([0, 0, 0, 3, 4], 0),
        list([0, 0, 2, 3, 4], 100),
        ints(0..4, &[4], 200),
    ]);
    let a = FieldPath::from_name("a");
    let b = FieldPath::from_name("b");
    let row = UnnestSpec::virtual_row_dtype_zipped(
        plan.dtype(),
        &a,
        std::slice::from_ref(&b),
        Default::default(),
    )
    .unwrap();
    let spec = UnnestSpec::new(a, root().bind(&row).unwrap()).with_zip_paths(vec![b]);
    let run = |spec, wanted| {
        Ask {
            workers: 1,
            plan: plan.clone(),
            filter: None,
            rows: None,
            wanted,
            emit: Some(Emit::unnest(spec)),
        }
        .reads(None)
        .unwrap()
        .0
    };
    assert_eq!(
        run(spec.clone(), Wanted::All),
        [
            vec![None, Some(1), Some(1)],
            vec![None, Some(2), Some(1)],
            vec![Some(1), Some(3), Some(2)],
            vec![Some(2), None, Some(2)],
            vec![Some(3), None, Some(2)],
            vec![Some(4), Some(4), Some(3)],
        ]
    );
    // The unprojected sibling can extend the result, but only its offsets matter.
    let mut only_a = spec.clone();
    only_a.projection = pack([("a", col("a"))], NonNullable).bind(&row).unwrap();
    let (rows, reads) = Ask {
        workers: 1,
        plan: plan.clone(),
        filter: None,
        rows: None,
        wanted: Wanted::All,
        emit: Some(Emit::unnest(only_a)),
    }
    .reads(None)
    .unwrap();
    assert_eq!(rows.len(), 6);
    assert_eq!(reads, [0, 20, 100]);
    let spec = spec.with_post_filter(gt(col("a"), lit(1i64)).bind(&row).unwrap());
    assert_eq!(run(spec, Wanted::First(1)), [vec![Some(2), None, Some(2)]]);
}
