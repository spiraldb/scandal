//! An Arrow oracle for lists. File generation and footer resolution happen
//! before the scan.
#[path = "../../../scandal-next/tests/support/image.rs"]
mod image;

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{Array, Int32Array, ListArray, RecordBatch};
use bytes::Bytes;
use scandal_next::counters;
use scandal_next::kernel::RowSet;
use scandal_next::plan::Plan;
use scandal_next::plan::{AggRequest, Emit, UnnestNullHandling, UnnestSpec};
use scandal_next::scan::{Query, Wanted};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::Nullability::NonNullable;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_expr::{Lambda, col, gt, lit, not, pack, root, var};
use vortex_functions::expr::{
    case_when, in_list, is_null, list_contains, list_length, list_sum, list_transform,
};
use vortex_session::VortexSession;

use crate::common::{Open, Rng, resolve};

pub fn data(rng: &mut Rng, n: usize) -> RecordBatch {
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>((0..n + 4).map(|_| {
        (rng.below(5) != 0).then(|| {
            (0..rng.below(10))
                .map(|_| (rng.below(6) != 0).then(|| rng.below(100) as i32))
                .collect::<Vec<_>>()
        })
    }));
    RecordBatch::try_from_iter([("l", Arc::new(lists.slice(2, n)) as arrow_array::ArrayRef)])
        .unwrap()
}

pub fn scan(
    plan: &Arc<Plan>,
    file: &Bytes,
    session: &VortexSession,
    query: Query,
    batch: usize,
) -> (Vec<Scalar>, [u64; 3]) {
    let setup = image::Setup {
        sources: image::one(b"file"),
        batch,
        ..Default::default()
    };
    counters::take();
    let outcome = image::scan(plan.clone(), query, session, setup, |_, span| {
        Ok(ByteBuffer::from(
            file.slice(span.start as usize..span.end as usize),
        ))
    })
    .unwrap();
    let work = counters::take();
    let mut rows = vec![];
    let mut ctx = ExecutionCtx::new(session.clone());
    for result in outcome.batches {
        let a = result.array.execute::<StructArray>(&mut ctx).unwrap();
        let col = a.unmasked_field(0);
        for i in 0..a.len() {
            rows.push(col.execute_scalar(i, &mut ctx).unwrap());
        }
    }
    (rows, [outcome.reads, outcome.bytes, work.decodes])
}

pub fn check(
    open: Open,
    file: &Bytes,
    batch: &RecordBatch,
    session: &VortexSession,
    seed: u64,
    queries: usize,
    measure: bool,
) {
    let mut rng = Rng(seed);
    let plan = resolve(
        &open(0, file.len() as u64, session),
        file,
        &mut rng,
        session,
    )
    .unwrap();
    if measure {
        shares::lists(
            plan.clone(),
            file,
            session,
            "l",
            crate::common::list_source(batch, session),
        );
    }
    let dt = plan.dtype();
    let lists = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let source: Vec<Option<Vec<Option<i32>>>> = lists
        .iter()
        .map(|xs| {
            xs.map(|a| {
                a.as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .collect()
            })
        })
        .collect();
    let names = [
        "whole",
        "null",
        "length",
        "any",
        "all",
        "contains",
        "unnest",
        "sum_len",
        "length_test",
        "any_test",
        "in",
        "count_elements",
        "count_present",
        "null_test",
        "all_test",
        "contains_test",
    ];
    let mut baseline = None;
    for i in 0..if measure { names.len() } else { queries } {
        let kind = if measure { names[i] } else { rng.pick(&names) };
        let cutoff = if measure {
            50
        } else {
            rng.below(102) as i32 - 1
        };
        let start = if measure { 0 } else { rng.below(source.len()) };
        let end = if measure {
            source.len()
        } else {
            start + 1 + rng.below(source.len() - start)
        };
        let selected = &source[start..end];
        let limit = if measure { 32 } else { rng.below(15) };
        let mut wanted = Wanted::All;
        let mut filter = None;
        let project = |e| Emit::Project(pack([("v", e)], NonNullable).bind(dt).unwrap());
        let any = |is_any| {
            let lambda = Lambda::new(["x"], gt(var("x"), lit(cutoff))).unwrap();
            let test = in_list(lit(is_any), list_transform(col("l"), lambda));
            if is_any { test } else { not(test) }
        };
        let emit = match kind {
            "whole" => project(col("l")),
            "null" => project(is_null(col("l"))),
            "length" => project(list_length(col("l"))),
            "any" | "all" => project(any(kind == "any")),
            "contains" => project(list_contains(col("l"), lit(cutoff))),
            "unnest" => {
                let path = FieldPath::from_name("l");
                let row =
                    UnnestSpec::virtual_row_dtype(dt, &path, UnnestNullHandling::Drop).unwrap();
                let elem = UnnestSpec::elem_dtype(dt, &path).unwrap();
                let output = pack([("v", col("l"))], NonNullable).bind(&row).unwrap();
                wanted = Wanted::First(limit as u64);
                Emit::unnest(
                    UnnestSpec::new(path, output)
                        .with_element_filter(gt(root(), lit(cutoff)).bind(&elem).unwrap()),
                )
            }
            "sum_len" => Emit::scalar_aggregate(vec![AggRequest::expr(
                list_length(col("l")).bind(dt).unwrap(),
                Sum.bind(Default::default()),
            )]),
            "in" => project(in_list(lit(cutoff), col("l"))),
            "count_elements" | "count_present" => {
                let length = list_length(col("l"));
                let value = if kind == "count_elements" {
                    length.clone()
                } else {
                    let present = case_when(is_null(var("x")), lit(0u64), lit(1u64));
                    list_sum(list_transform(
                        col("l"),
                        Lambda::new(["x"], present).unwrap(),
                    ))
                };
                let count = case_when(gt(length, lit(0u64)), value, lit(0u64));
                Emit::scalar_aggregate(vec![AggRequest::expr(
                    count.bind(dt).unwrap(),
                    Sum.bind(Default::default()),
                )])
            }
            _ => {
                let test = match kind {
                    "length_test" => gt(list_length(col("l")), lit((cutoff as u64) % 6)),
                    "any_test" => any(true),
                    "all_test" => any(false),
                    "contains_test" => list_contains(col("l"), lit(cutoff)),
                    "null_test" => is_null(col("l")),
                    _ => unreachable!(),
                };
                filter = Some(test.bind(dt).unwrap());
                project(list_length(col("l")))
            }
        };
        let rows = Some(RowSet::from_range(start as u64..end as u64));
        let size = if measure {
            0
        } else {
            rng.pick(&[1, 3, 8, 1000])
        };
        let (actual, work) = scan(
            &plan,
            file,
            session,
            Query {
                rows,
                filter,
                emit,
                ordered: true,
                wanted,
            },
            size,
        );
        let case = format!("seed {seed} query {i} {} {start}..{end} {cutoff}", kind);
        if measure {
            println!("{} {} {work:?}", kind, actual.len());
            if kind == "whole" {
                baseline = Some(work);
            }
            if matches!(
                kind,
                "null" | "null_test" | "length" | "length_test" | "sum_len" | "count_elements"
            ) {
                assert!(work[2] < baseline.unwrap()[2], "{case}");
            }
        }
        let len = |v: &Scalar| v.as_primitive().as_::<u64>();
        let truth = |v: &Scalar| v.as_bool().value();
        match kind {
            "whole" => {
                let got: Vec<_> = actual
                    .iter()
                    .map(|v| {
                        v.as_list().elements().map(|xs| {
                            xs.iter()
                                .map(|x| x.as_primitive().as_::<i32>())
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                assert_eq!(got, selected, "{case}");
            }
            "length" | "length_test" | "any_test" | "all_test" | "contains_test" | "null_test" => {
                let want: Vec<_> = selected
                    .iter()
                    .filter(|l| match kind {
                        "length_test" => l
                            .as_ref()
                            .is_some_and(|xs| xs.len() as u64 > (cutoff as u64) % 6),
                        "any_test" => l
                            .as_ref()
                            .is_some_and(|xs| xs.iter().flatten().any(|&n| n > cutoff)),
                        "null_test" => l.is_none(),
                        "all_test" => l
                            .as_ref()
                            .is_some_and(|xs| xs.iter().all(|n| n.is_some_and(|n| n > cutoff))),
                        "contains_test" => l.as_ref().is_some_and(|xs| xs.contains(&Some(cutoff))),
                        _ => true,
                    })
                    .map(|l| l.as_ref().map(|xs| xs.len() as u64))
                    .collect();
                assert_eq!(actual.iter().map(len).collect::<Vec<_>>(), want, "{case}");
            }
            "unnest" => {
                let want: Vec<_> = selected
                    .iter()
                    .flatten()
                    .flatten()
                    .flatten()
                    .copied()
                    .filter(|v| *v > cutoff)
                    .take(limit)
                    .collect();
                assert_eq!(
                    actual
                        .iter()
                        .map(|v| v.as_primitive().as_::<i32>().unwrap())
                        .collect::<Vec<_>>(),
                    want,
                    "{case}"
                );
            }
            "count_elements" | "count_present" => {
                let want = selected
                    .iter()
                    .flatten()
                    .flatten()
                    .filter(|x| kind == "count_elements" || x.is_some())
                    .count();
                assert_eq!(
                    actual.iter().map(|v| len(v).unwrap()).reduce(|x, y| x + y),
                    Some(want as u64),
                    "{case}"
                );
            }
            "sum_len" => {
                // Sum exports additive partials, including a zero for all-null inputs.
                let want = selected
                    .iter()
                    .flatten()
                    .map(|xs| xs.len() as u64)
                    .sum::<u64>();
                assert_eq!(
                    actual.iter().map(|v| len(v).unwrap()).reduce(|x, y| x + y),
                    Some(want),
                    "{case}"
                );
            }
            _ => {
                let want: Vec<_> = selected
                    .iter()
                    .map(|l| {
                        if kind == "null" {
                            return Some(l.is_none());
                        }
                        let xs = l.as_ref()?;
                        if kind == "contains" {
                            return Some(xs.contains(&Some(cutoff)));
                        }
                        if kind == "in" {
                            return if xs.contains(&Some(cutoff)) {
                                Some(true)
                            } else if xs.contains(&None) {
                                None
                            } else {
                                Some(false)
                            };
                        }
                        let witness = kind == "any";
                        if xs.iter().flatten().any(|&n| (n > cutoff) == witness) {
                            Some(witness)
                        } else if xs.contains(&None) {
                            None
                        } else {
                            Some(!witness)
                        }
                    })
                    .collect();
                assert_eq!(actual.iter().map(truth).collect::<Vec<_>>(), want, "{case}");
            }
        }
    }
}

#[allow(dead_code)]
#[path = "../../../scandal-next/tests/support/shares.rs"]
mod shares;
