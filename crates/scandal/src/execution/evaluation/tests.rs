use super::*;
use crate::condition::{Advice, InclusiveUpper, Zone};
use crate::plan::IntegerSum;
use crate::plan::{AggRequest, Emit, FieldOrdinal, SumWidth};
use crate::plan::{
    Cell, Children, Codec, Cuts, FloatOrder, NullsOrder, Opening, Order, Plan, Run, SortDirection,
    SortKey, Span, Step,
};
use crate::scan::{Config, Progress, Scan};
use crate::scan::{Query, Wanted};
use crossbeam_queue::SegQueue;
use std::hash::{BuildHasher, RandomState};
#[expect(
    clippy::disallowed_types,
    reason = "Poisoned event logs invalidate the test."
)]
use std::sync::Mutex;
use std::sync::OnceLock;
use std::thread;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::arrays::{Dict, DictArray, dict::DictArraySlotsExt};
use vortex_array::dtype::{
    DType,
    Nullability::{NonNullable, Nullable},
    PType, StructFields,
};

use vortex_array::{
    IntoArray,
    arrays::{BoolArray, PrimitiveArray},
};
use vortex_expr::{col, lit, lt};

/// The state of one field of a single partial row.
pub(crate) fn partial(
    array: &ArrayRef,
    index: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<vortex_array::scalar::Scalar> {
    array
        .clone()
        .execute::<StructArray>(ctx)?
        .unmasked_field(index)
        .execute_scalar(0, ctx)
}

#[test]
#[expect(
    clippy::disallowed_types,
    reason = "Preserve poison detection in the threaded test harness."
)]
fn staggered_pages() {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["a", "b"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let column = |object, ends: Vec<u64>| {
        let mut start = 0;
        Plan::concat(
            dtype.clone(),
            ends.into_iter()
                .map(|end| {
                    let from = std::mem::replace(&mut start, end);
                    let span = Span {
                        object,
                        offset: from * 65536,
                        len: 1,
                    };
                    Arc::new(Plan::array(end - from, dtype.clone(), span, move |_| {
                        Ok(PrimitiveArray::from_iter(from as i64..end as i64).into_array())
                    }))
                })
                .collect(),
        )
        .unwrap()
    };
    let zone = |lo: i64, hi: i64| Zone {
        min: Some(lo.into()),
        upper: Some(InclusiveUpper(hi.into())),
        null_count: Some(0),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(
        dtype.clone(),
        [11, 24, 37].into(),
        &[zone(0, 10), zone(11, 23), zone(24, 36)],
        &mut ctx,
    )
    .unwrap();
    let a = column(0, vec![11, 24, 37]).with_zones(Cell::ready(table));
    let b = column(1, vec![7, 17, 27, 37]);
    let plan = Arc::new(
        Plan::group(
            37,
            root.clone(),
            Children::resident(vec![Arc::new(a), Arc::new(b)]),
        )
        .unwrap(),
    );
    let sum =
        AggRequest::top_field(&root, FieldOrdinal(1), IntegerSum.bind(SumWidth::Wide)).unwrap();
    let program = || {
        let filter = Some(lt(col("a"), lit(19i64)).bind(&root).unwrap());
        let query = Query {
            rows: None,
            filter,
            emit: Emit::scalar_aggregate(vec![sum.clone()]),
            ordered: false,
            wanted: Wanted::All,
        };
        let mut l = Fixture::new(plan.clone(), query, session.clone());
        l.config.objects = (0..2)
            .map(|i| crate::execution::Object {
                name: vec![i],
                revision: vec![0],
            })
            .collect();
        l.config.batch_rows = 3;
        l
    };
    let mut value = |a: &ArrayRef| {
        IntegerSum::wide_value(&partial(a, 0, &mut ctx).unwrap())
            .unwrap()
            .unwrap()
    };
    let expected = 171;
    for n in [1, 2, 8, 32] {
        let reads = Arc::new(Mutex::new(vec![]));
        let spans = reads.clone();
        let (mut poll, finish) = program().cursors(
            n,
            |_| {},
            move |s| {
                spans.lock().unwrap().push((s.object, s.offset / 65536));
                vec![0].into()
            },
        );
        let rng = RandomState::new();
        for i in 0..1000 {
            if matches!(
                poll[rng.hash_one(i) as usize % n](&|| 0),
                Poll::Ready(Ok(false))
            ) {
                break;
            }
        }
        drop(poll);
        assert_eq!(finish().iter().map(&mut value).sum::<i128>(), expected);
        let mut got = reads.lock().unwrap();
        got.sort_unstable();
        assert_eq!(*got, [(0, 11), (1, 0), (1, 7), (1, 17)]);
    }
}

use crate::fields::Path;
use crate::plan::{UnnestNullHandling, UnnestSpec};
use vortex_array::arrays::{StructArray, struct_::StructArrayExt};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar::Scalar;
use vortex_expr::{Expression, Lambda, and, var};
use vortex_functions::expr::{case_when, in_list, list_length, list_transform};

/// Marks 0, 0.1, 50, 99.9 or 100% of the rows. The two shares next to the ends are one row of these few.
pub(super) fn share(n: u64, pick: &mut dyn FnMut(u64) -> u64) -> Vec<bool> {
    let (kind, one) = (pick(5), pick(n));
    (0..n)
        .map(|i| match kind {
            0 => false,
            1 => i == one,
            2 => pick(2) == 0,
            3 => i != one,
            _ => true,
        })
        .collect()
}
pub(super) fn marked(flags: &[bool]) -> RowSet {
    RowSet::from_ranges(
        flags
            .iter()
            .enumerate()
            .filter(|(_, f)| **f)
            .map(|(i, _)| i as u64..i as u64 + 1),
    )
}

/// A column of any shape over the same values, each part with ends of its own.
/// Leaves of one codec, which decodes consecutive ones in one call. A part is its first row.
struct Joined {
    require_encoded: Option<bool>,
    values: Vec<i64>,
    codes: bool,
    whole: bool,
}

impl Codec for Joined {
    type Inputs = Span;
    type Opened = u32;
    fn dtype(&self) -> DType {
        DType::Primitive(if self.codes { PType::U8 } else { PType::I64 }, NonNullable)
    }
    fn cuts(&self, _: u32, _: Option<&u32>) -> Cuts {
        if self.whole {
            Cuts::Whole
        } else {
            Cuts::Anywhere
        }
    }
    fn open(&self, part: u32, _: &ByteBuffer) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(part, 0))
    }
    fn decode(&self, run: Run<'_, u32>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        if let Some(encoded) = self.require_encoded {
            assert_eq!(run.prefer_encoded(), encoded);
            assert!(run.all_selected());
        }
        let rows = run.iter().flat_map(|p| {
            let from = u64::from(*p.opened);
            (from + p.rows.start..from + p.rows.end)
                .enumerate()
                .filter(|&(i, _)| p.mask.value(i))
                .map(|(_, row)| self.values[row as usize])
                .collect::<Vec<_>>()
        });
        Ok(if self.codes {
            PrimitiveArray::from_iter(rows.map(|v| v as u8)).into_array()
        } else {
            PrimitiveArray::from_iter(rows).into_array()
        })
    }
}

#[test]
fn histogram_request_keeps_plain_whole_leaves_eager() {
    let codec = Arc::new(Joined {
        require_encoded: Some(false),
        values: vec![7, 9],
        codes: false,
        whole: true,
    });
    let span = Span {
        object: 0,
        offset: 0,
        len: 1,
    };
    let plan = Arc::new(ColumnPlan::leaf(2, codec.leaf(0, span)));
    let scope = crate::decode::scope::Scope::<()>::default();
    let ctx = ExecutionCtx::new(crate::session::new_scan_session());
    let arrived = crate::decode::Arrived::new(
        &|_| Some(Ok(crate::seam::Bytes::new(vec![0].into(), 0.))),
        &ctx,
        &scope,
    );
    let histogram = Default::default();
    let wanted = lists::Wanted {
        histogram: Some(&histogram),
        ..Default::default()
    };
    arrived
        .chunk(
            &plan,
            0,
            &RowSet::from_range(0..2),
            &wanted,
            &mut ctx.clone(),
        )
        .unwrap()
        .unwrap();
}

#[test]
fn unary_filter_requests_encoded_codes_through_concat() -> VortexResult<()> {
    unary_filter_through_concat(true)
}

#[test]
fn unary_filter_requests_encoded_leaf_through_concat() -> VortexResult<()> {
    unary_filter_through_concat(false)
}

fn unary_filter_through_concat(codes: bool) -> VortexResult<()> {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    // Select the second page in full. Both representations yield [9, 7, 8].
    let codec = Arc::new(Joined {
        require_encoded: Some(true),
        values: if codes {
            vec![0, 0, 0, 2, 0, 1]
        } else {
            vec![7, 7, 7, 9, 7, 8]
        },
        codes,
        whole: true,
    });
    let parts = [0, 3]
        .into_iter()
        .map(|start| {
            let span = Span {
                object: 0,
                offset: u64::from(start),
                len: 1,
            };
            Arc::new(ColumnPlan::leaf(3, codec.leaf(start, span)))
        })
        .collect();
    let mut column = ColumnPlan::concat(codec.dtype(), parts)?;
    if codes {
        let entries = ColumnPlan::resident(PrimitiveArray::from_iter([7i64, 8, 9]).into_array());
        column = ColumnPlan::dict(Arc::new(column), entries)?;
    }
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![column.dtype().clone()]),
        NonNullable,
    );
    let plan = Plan::group(6, root.clone(), Children::resident(vec![Arc::new(column)]))?;
    let sum = AggRequest::top_field(&root, FieldOrdinal(0), IntegerSum.bind(SumWidth::Wide))?;
    let query = Query {
        rows: Some(RowSet::from_range(3..6)),
        filter: Some(lt(col("x"), lit(9i64)).bind(&root)?),
        emit: Emit::scalar_aggregate(vec![sum]),
        ordered: false,
        wanted: Wanted::All,
    };
    let mut program = Fixture::new(Arc::new(plan), query, session);
    program.config.objects = vec![crate::execution::Object {
        name: vec![0],
        revision: vec![0],
    }]
    .into();
    let (mut poll, finish) = program.cursors(1, |_| {}, |span| vec![0; span.len as usize].into());
    while let Poll::Ready(Ok(true)) = poll[0](&|| 0) {}
    drop(poll);
    let state = partial(&finish()[0], 0, &mut ctx)?;
    assert_eq!(IntegerSum::wide_value(&state)?, Some(15));
    Ok(())
}

/// One page of several leaves, or of several dictionaries over the same entries.
fn joined(values: &[i64], pick: &mut dyn FnMut(u64) -> u64) -> VortexResult<ColumnPlan> {
    let codes = pick(2) == 0;
    let mut table = values.to_vec();
    table.sort_unstable();
    table.dedup();
    let values = values
        .iter()
        .map(|v| {
            if codes {
                table.binary_search(v).unwrap() as i64
            } else {
                *v
            }
        })
        .collect::<Vec<_>>();
    let mut span = || Span {
        object: 0,
        offset: 1 + pick(1 << 32),
        len: 1,
    };
    let entries = Arc::new(Plan::array(
        table.len() as u64,
        DType::Primitive(PType::I64, NonNullable),
        span(),
        move |_| Ok(PrimitiveArray::from_iter(table.clone()).into_array()),
    ));
    let n = values.len();
    let spans: [_; 3] = std::array::from_fn(|_| span());
    let codec = Arc::new(Joined {
        require_encoded: None,
        values,
        codes,
        whole: pick(2) == 0,
    });
    let mut ends: Vec<_> = (0..2)
        .map(|_| pick(n as u64) as usize)
        .chain([0, n])
        .collect();
    ends.sort_unstable();
    ends.dedup();
    let parts = ends
        .windows(2)
        .zip(spans)
        .map(|(w, span)| {
            let leaf = Arc::new(ColumnPlan::leaf(
                (w[1] - w[0]) as u64,
                codec.leaf(w[0] as u32, span),
            ));
            Ok(if codes {
                Arc::new(ColumnPlan::dict(leaf, entries.clone())?)
            } else {
                leaf
            })
        })
        .collect::<VortexResult<_>>()?;
    ColumnPlan::concat(DType::Primitive(PType::I64, NonNullable), parts)
}

fn shape(
    values: Vec<Option<i64>>,
    dtype: &DType,
    depth: usize,
    pick: &mut dyn FnMut(u64) -> u64,
) -> Arc<ColumnPlan> {
    let n = values.len() as u64;
    let spans: [_; 2] = std::array::from_fn(|_| Span {
        object: 0,
        offset: 1 + pick(1 << 32),
        len: 1,
    });
    let number = matches!(dtype, DType::Primitive(PType::I64, _));
    let plan = match if depth == 0 { 0 } else { pick(9) } {
        1 | 2 if n > 1 => {
            let mut parts = vec![];
            let mut left = &values[..];
            while !left.is_empty() {
                let (part, rest) = left.split_at(1 + pick(left.len() as u64) as usize);
                parts.push(shape(part.to_vec(), dtype, depth - 1, pick));
                left = rest;
            }
            ColumnPlan::concat(dtype.clone(), parts)
        }
        3 | 4 if dtype.is_nullable() => {
            let flags = values.iter().map(|v| Some(v.is_some() as i64)).collect();
            let values = values.iter().map(|v| Some(v.unwrap_or(1))).collect();
            ColumnPlan::nullable(
                shape(values, &dtype.as_nonnullable(), depth - 1, pick),
                shape(flags, &DType::Bool(NonNullable), depth - 1, pick),
            )
        }
        5 if number => {
            let mut table: Vec<_> = values.iter().flatten().copied().chain([0]).collect();
            table.sort_unstable();
            table.dedup();
            let codes = values
                .iter()
                .map(|v| v.map(|v| table.binary_search(&v).unwrap() as i64))
                .collect();
            let entries = Plan::array(
                table.len() as u64,
                dtype.as_nonnullable(),
                spans[0],
                move |_| Ok(PrimitiveArray::from_iter(table.clone()).into_array()),
            );
            ColumnPlan::dict(
                shape(
                    codes,
                    &DType::Primitive(PType::U8, dtype.nullability()),
                    depth - 1,
                    pick,
                ),
                Arc::new(entries),
            )
        }
        8 if n > 0 && number && !dtype.is_nullable() => {
            joined(&values.iter().map(|v| v.unwrap()).collect::<Vec<_>>(), pick)
        }
        k @ (6 | 7) => {
            let [first, second] = spans;
            let inner = shape(values, dtype, depth - 1, pick);
            let cell = Cell::read((first, None::<Span>), move |(_, more)| {
                Ok(match more {
                    None => Step::More(second),
                    Some(_) => Step::Ready(inner.clone(), 0),
                })
            });
            Ok(if k == 6 {
                ColumnPlan::unopened(n, dtype.clone(), cell)
            } else {
                ColumnPlan::packed(n, dtype.clone(), cell)
            })
        }
        _ => {
            let ty = dtype.clone();
            Ok(ColumnPlan::array(n, dtype.clone(), spans[0], move |_| {
                let null = ty.is_nullable();
                let all = || values.iter().map(|v| v.unwrap());
                Ok(match ty {
                    DType::Bool(_) => BoolArray::from_iter(all().map(|v| v != 0)).into_array(),
                    DType::Primitive(PType::U8, _) if null => {
                        PrimitiveArray::from_option_iter(values.iter().map(|v| v.map(|v| v as u8)))
                            .into_array()
                    }
                    DType::Primitive(PType::U8, _) => {
                        PrimitiveArray::from_iter(all().map(|v| v as u8)).into_array()
                    }
                    _ if null => {
                        PrimitiveArray::from_option_iter(values.iter().copied()).into_array()
                    }
                    _ => PrimitiveArray::from_iter(all()).into_array(),
                })
            }))
        }
    };
    Arc::new(plan.unwrap())
}

/// The fields p and q of an element, or only p.
type Element = (Option<i64>, i64);
type List = Option<Vec<Element>>;

fn elements(
    values: Vec<Element>,
    dtype: &DType,
    depth: usize,
    pick: &mut dyn FnMut(u64) -> u64,
) -> Arc<ColumnPlan> {
    let Some(fields) = dtype.as_struct_fields_opt() else {
        return shape(
            values.into_iter().map(|v| v.0).collect(),
            dtype,
            depth,
            pick,
        );
    };
    let columns = vec![
        shape(
            values.iter().map(|v| v.0).collect(),
            &fields.field_by_index(0).unwrap(),
            depth,
            pick,
        ),
        shape(
            values.iter().map(|v| Some(v.1)).collect(),
            &fields.field_by_index(1).unwrap(),
            depth,
            pick,
        ),
    ];
    Arc::new(
        ColumnPlan::structure(
            values.len() as u64,
            dtype.clone(),
            Children::resident(columns),
            None,
        )
        .unwrap(),
    )
}

/// Lists in any shape. A null list may span elements, and views stand in any order.
fn lists(
    rows: Vec<List>,
    dtype: &DType,
    depth: usize,
    pick: &mut dyn FnMut(u64) -> u64,
) -> Arc<ColumnPlan> {
    let n = rows.len() as u64;
    let DType::List(element, nullable) = dtype else {
        unreachable!()
    };
    Arc::new(match if depth == 0 { 0 } else { pick(5) } {
        1 | 2 if n > 1 => {
            let mut parts = vec![];
            let mut left = &rows[..];
            while !left.is_empty() {
                let (part, rest) = left.split_at(1 + pick(left.len() as u64) as usize);
                parts.push(lists(part.to_vec(), dtype, depth - 1, pick));
                left = rest;
            }
            ColumnPlan::concat(dtype.clone(), parts).unwrap()
        }
        3 => {
            let inner = lists(rows, dtype, depth - 1, pick);
            ColumnPlan::packed(
                n,
                dtype.clone(),
                Cell::read(
                    Span {
                        object: 0,
                        offset: 1 + pick(1 << 32),
                        len: 1,
                    },
                    move |_| Ok(Step::Ready(inner.clone(), 0)),
                ),
            )
        }
        _ => {
            let views = pick(2) == 0;
            let mut order: Vec<_> = (0..rows.len()).collect();
            if views {
                for i in 1..rows.len() {
                    order.swap(i, pick(i as u64 + 1) as usize)
                }
            }
            let mut values: Vec<Element> = (0..pick(3)).map(|i| (Some(-7), i as i64)).collect();
            let mut spans = vec![(0, 0); rows.len()];
            for i in order {
                let start = values.len() as i64;
                match &rows[i] {
                    Some(list) => values.extend(list),
                    None => values.extend((0..pick(3)).map(|_| (Some(-8), 0))),
                }
                spans[i] = (start, values.len() as i64 - start);
            }
            let end = values.len() as i64;
            values.extend((0..pick(3)).map(|_| (None, -9)));
            let int = DType::Primitive(PType::I64, NonNullable);
            let mut offsets: Vec<_> = spans.iter().map(|s| Some(s.0)).collect();
            if !views {
                offsets.push(Some(end))
            }
            let sizes =
                views.then(|| shape(spans.iter().map(|s| Some(s.1)).collect(), &int, 2, pick));
            let inner = ColumnPlan::list(
                dtype.as_nonnullable(),
                shape(offsets, &int, 2, pick),
                elements(values, element, 3, pick),
                sizes,
            )
            .unwrap();
            if nullable.is_nullable() {
                let flags = rows.iter().map(|r| Some(r.is_some() as i64)).collect();
                ColumnPlan::nullable(
                    Arc::new(inner),
                    shape(flags, &DType::Bool(NonNullable), 2, pick),
                )
                .unwrap()
            } else {
                inner
            }
        }
    })
}

/// Marks rows as deleted by a node, or by one below another. Each row goes in either or both.
fn delete(plan: Arc<Plan>, gone: &[bool], pick: &mut dyn FnMut(u64) -> u64) -> Arc<Plan> {
    if !gone.contains(&true) && pick(4) != 0 {
        return plan;
    }
    if pick(4) == 0 {
        let who: Vec<_> = gone
            .iter()
            .map(|g| if *g { 1 + pick(3) } else { 0 })
            .collect();
        let [low, high] = [1, 2].map(|bit| who.iter().map(|w| w & bit != 0).collect::<Vec<_>>());
        return delete(delete(plan, &low, pick), &high, pick);
    }
    // A set of positions, which has to be read, or a column of flags.
    Arc::new(
        if pick(2) == 0 {
            let set = marked(gone);
            Plan::deleting(
                plan,
                Cell::read(
                    Span {
                        object: 0,
                        offset: 1 + pick(1 << 32),
                        len: 1,
                    },
                    move |_| Ok(Step::Ready(set.clone(), 0)),
                ),
            )
        } else {
            let flags = gone.iter().map(|g| Some(*g as i64)).collect();
            Plan::deletes(plan, shape(flags, &DType::Bool(NonNullable), 3, pick))
        }
        .unwrap(),
    )
}

/// Rows x, y, s.a and s.b.c in random shapes, lists l and t.m, and what a filter over them leaves.
pub(super) struct Case {
    pub n: u64,
    pub plan: Arc<Plan>,
    pub filter: vortex_array::expr::BoundExpression,
    pub emit: Emit,
    pub given: Option<RowSet>,
    pub y: Vec<i64>,
    pub rows: Vec<(u64, Vec<Option<i64>>)>,
    /// The first row that the last test fails on. The rows are those before it.
    pub fails: Option<u64>,
}
pub(super) fn case(seed: usize, expand: bool, pick: &mut dyn FnMut(u64) -> u64) -> Case {
    let n = 1 + pick(137);
    let int = DType::Primitive(PType::I64, NonNullable);
    let null = int.as_nullable();
    let b = DType::Struct(
        StructFields::new(["c"].into(), vec![null.clone()]),
        Nullable,
    );
    let s = DType::Struct(
        StructFields::new(["a", "b"].into(), vec![int.clone(), b.clone()]),
        Nullable,
    );
    let root = DType::Struct(
        StructFields::new(["x", "y", "s", "l", "t"].into(), {
            let pair = DType::Struct(
                StructFields::new(["p", "q"].into(), vec![null.clone(), int.clone()]),
                NonNullable,
            );
            let t = StructFields::new(["m"].into(), vec![DType::List(Arc::new(pair), NonNullable)]);
            vec![
                null.clone(),
                int.clone(),
                s.clone(),
                DType::List(Arc::new(null.clone()), Nullable),
                DType::Struct(t, Nullable),
            ]
        }),
        NonNullable,
    );
    let mut nulls = || share(n, pick);
    let (nx, ns, nb, nc, nl, nt) = (nulls(), nulls(), nulls(), nulls(), nulls(), nulls());
    let mut listed = |nulls: &[bool]| {
        nulls
            .iter()
            .map(|null| {
                (!null).then(|| {
                    (0..pick(6))
                        .map(|_| ((pick(4) != 0).then(|| pick(9) as i64), pick(9) as i64))
                        .collect()
                })
            })
            .collect::<Vec<List>>()
    };
    let (l, m) = (listed(&nl), listed(&vec![false; n as usize]));
    let value = |i: u64, factor: u64, null: bool| (!null).then_some(((i * factor) % n) as i64);
    let sorted = seed.is_multiple_of(5) && !expand;
    let descending = seed.is_multiple_of(4) || seed % 4 == 1;
    let mut x: Vec<_> = (0..n).map(|i| value(i, 1, nx[i as usize])).collect();
    if sorted {
        for item in x.iter_mut().flatten() {
            *item /= 3;
        }
        if !seed.is_multiple_of(3) {
            x.sort_unstable();
        }
        if descending {
            x.reverse();
        }
    }
    let y: Vec<_> = (0..n).map(|i| value(i, 31, false)).collect();
    let a: Vec<_> = (0..n).map(|i| value(i, 7, false)).collect();
    let c: Vec<_> = (0..n).map(|i| value(i, 13, nc[i as usize])).collect();
    let flags = |nulls: &[bool], pick: &mut dyn FnMut(u64) -> u64| {
        Some(shape(
            nulls.iter().map(|n| Some(!n as i64)).collect(),
            &DType::Bool(NonNullable),
            2,
            pick,
        ))
    };
    let structs = |range: std::ops::Range<usize>, pick: &mut dyn FnMut(u64) -> u64| {
        let rows = range.len() as u64;
        let inner = ColumnPlan::structure(
            rows,
            b.clone(),
            Children::resident(vec![shape(c[range.clone()].to_vec(), &null, 3, pick)]),
            flags(&nb[range.clone()], pick),
        )
        .unwrap();
        let fields = vec![
            shape(a[range.clone()].to_vec(), &int, 3, pick),
            Arc::new(inner),
        ];
        Arc::new(
            ColumnPlan::structure(
                rows,
                s.clone(),
                Children::resident(fields),
                flags(&ns[range], pick),
            )
            .unwrap(),
        )
    };
    let gone = if pick(2) == 0 {
        vec![false; n as usize]
    } else {
        share(n, pick)
    };
    let top = if pick(4) == 0 {
        share(n, pick)
    } else {
        vec![false; n as usize]
    };
    let mut group = |range: std::ops::Range<usize>| {
        let cut = range.start + pick(range.len() as u64) as usize;
        let nested = if cut == range.start {
            structs(range.clone(), pick)
        } else {
            Arc::new(
                ColumnPlan::concat(
                    s.clone(),
                    vec![
                        structs(range.start..cut, pick),
                        structs(cut..range.end, pick),
                    ],
                )
                .unwrap(),
            )
        };
        let of = |i| root.as_struct_fields().field_by_index(i).unwrap();
        let t = ColumnPlan::structure(
            range.len() as u64,
            of(4),
            Children::resident(vec![lists(
                m[range.clone()].to_vec(),
                &of(4).as_struct_fields().field_by_index(0).unwrap(),
                2,
                pick,
            )]),
            flags(&nt[range.clone()], pick),
        )
        .unwrap();
        let fields = vec![
            shape(x[range.clone()].to_vec(), &null, 3, pick),
            shape(y[range.clone()].to_vec(), &int, 3, pick),
            nested,
            lists(l[range.clone()].to_vec(), &of(3), 2, pick),
            Arc::new(t),
        ];
        let mut plan =
            Plan::group(range.len() as u64, root.clone(), Children::resident(fields)).unwrap();
        if sorted {
            plan = plan.with_order(Order::Run(SortKey {
                field: FieldOrdinal(0),
                direction: if descending {
                    SortDirection::Descending
                } else {
                    SortDirection::Ascending
                },
                nulls: (!seed.is_multiple_of(3)).then_some(if descending {
                    NullsOrder::Last
                } else {
                    NullsOrder::First
                }),
                comparator: FloatOrder::TotalOrder,
            }));
        }
        delete(Arc::new(plan), &gone[range], pick)
    };
    // One group, two files, or a file of two groups behind its footer.
    let cut = n as usize / 2;
    let split = cut > 0 && seed % 2 == 1;
    let plan = if !split {
        group(0..n as usize)
    } else {
        let both = Arc::new(
            Plan::concat(root.clone(), vec![group(0..cut), group(cut..n as usize)]).unwrap(),
        );
        // The table may delete rows of its files, whatever they delete themselves.
        let both = delete(both, &top, pick);
        if seed.is_multiple_of(3) {
            both
        } else {
            Arc::new(Plan::unopened(
                n,
                root.clone(),
                Cell::read(
                    Span {
                        object: 0,
                        offset: 0,
                        len: 1,
                    },
                    move |_| Ok(Step::Ready(both.clone(), 0)),
                ),
            ))
        }
    };

    let given = (pick(2) == 0).then(|| share(n, pick));
    // Give the element tests parents to work on even when the general generator
    // would eliminate the whole input before expansion.
    let high = if expand {
        n
    } else {
        [0, 1, n / 2, n - 1, n, pick(n)][seed % 6]
    } as i64;
    let low = pick(n + 1) as i64;
    let mut kept: Vec<_> = (0..n as usize)
        .filter(|&i| !gone[i] && !(split && top[i]) && given.as_ref().is_none_or(|g| g[i]))
        .collect();
    let sa = || vortex_expr::get_item("a", col("s"));
    let sc = || vortex_expr::get_item("c", vortex_expr::get_item("b", col("s")));
    let mut filter = vortex_expr::lt(col("y"), lit(high));
    kept.retain(|&i| y[i].unwrap() < high);
    let mut also = |test, pass: &dyn Fn(usize) -> bool| {
        filter = and(filter.clone(), test);
        kept.retain(|&i| pass(i))
    };
    let sees = |i: usize| !ns[i] && !nb[i];
    if !expand {
        if seed.is_multiple_of(5) {
            let negated = seed.is_multiple_of(2);
            let count = if seed.is_multiple_of(125) { 32768 } else { 32 };
            let mut keys: Vec<_> = (0..count).map(|j| Scalar::from(2_i64 * (j / 2))).collect();
            if seed.is_multiple_of(3) {
                keys.reverse()
            }
            let expr = in_list(col("x"), lit(Scalar::list(int.clone(), keys, NonNullable)));
            also(
                if negated {
                    vortex_expr::not(expr)
                } else {
                    expr
                },
                &|i| x[i].is_some_and(|v| negated != (v < count && v % 2 == 0)),
            );
        }
        if pick(3) == 0 {
            also(lt(col("x"), lit(low)), &|i| x[i].is_some_and(|x| x < low))
        }
        if pick(3) == 0 {
            also(lt(col("y"), col("x")), &|i| {
                x[i].is_some_and(|x| y[i].unwrap() < x)
            })
        }
        if pick(4) == 0 {
            also(lt(sa(), lit(low)), &|i| !ns[i] && a[i].unwrap() < low)
        }
        if pick(4) == 0 {
            also(vortex_expr::is_not_null(col("s")), &|i| !ns[i])
        }
        if pick(4) == 0 {
            also(vortex_expr::not(vortex_expr::is_not_null(sc())), &|i| {
                !sees(i) || c[i].is_none()
            })
        }
    }
    let tm = || vortex_expr::get_item("m", col("t"));
    let least = pick(9) as i64;
    let any = |list, e| {
        in_list(
            lit(true),
            list_transform(
                list,
                Lambda::new(["e"], vortex_expr::gt(e, lit(least))).unwrap(),
            ),
        )
    };
    if expand && pick(2) == 0 {
        // A sibling must see the original list even if UNNEST filters its elements.
        also(vortex_expr::is_not_null(col("l")), &|i| l[i].is_some());
    }
    if pick(6) == 0 {
        also(vortex_expr::gt(list_length(col("l")), lit(2u64)), &|i| {
            l[i].as_ref().is_some_and(|l| l.len() > 2)
        })
    }
    if pick(6) == 0 {
        also(any(col("l"), var("e")), &|i| {
            l[i].iter().flatten().any(|e| e.0 > Some(least))
        })
    }
    if pick(6) == 0 {
        also(any(tm(), vortex_expr::get_item("q", var("e"))), &|i| {
            !nt[i] && m[i].iter().flatten().any(|e| e.1 > least)
        })
    }
    // A quotient that fails at one value of y, behind a test that keeps the value away from it, or not.
    let mut fails = None;
    let by = |op, a, b| vortex_expr::binary(op, a, b);
    let unnested = expand || pick(3) == 0;
    if !unnested && pick(3) == 0 {
        let zero = pick(n) as i64;
        if pick(3) != 0 {
            also(vortex_expr::gt(col("y"), lit(zero)), &|i| {
                y[i].unwrap() > zero
            })
        }
        let test = vortex_expr::gt(
            by(
                NumericOperator::Div,
                lit(100i64),
                by(NumericOperator::Sub, col("y"), lit(zero)),
            ),
            lit(3i64),
        );
        filter = and(filter, test);
        fails = kept.iter().position(|&i| y[i] == Some(zero)).map(|at| {
            let row = kept[at];
            kept.truncate(at);
            row as u64
        });
        kept.retain(|&i| 100 / (y[i].unwrap() - zero) > 3);
    }
    let filter = filter.bind(&root).unwrap();
    let (given, y0) = (
        given.map(|g| marked(&g)),
        y.iter().flatten().copied().collect(),
    );
    if unnested {
        // The elements of l or t.m beside other columns. An element is p and q, or p alone.
        let pair = pick(2) == 0;
        let path = vortex_array::dtype::FieldPath::from_iter(
            if pair { &["t", "m"][..] } else { &["l"] }
                .iter()
                .map(|&n| vortex_array::dtype::Field::from(n)),
        );
        let element = UnnestSpec::elem_dtype(&root, &path).unwrap();
        let nulls = [
            UnnestNullHandling::Drop,
            UnnestNullHandling::PreserveNulls,
            UnnestNullHandling::PreserveNullsAndEmpty,
        ][pick(3) as usize];
        let table = UnnestSpec::virtual_row_dtype(&root, &path, nulls).unwrap();
        let of = |e: Expression, name: &str| {
            if pair {
                vortex_expr::get_item(name.to_string(), e)
            } else {
                e
            }
        };
        let list = || if pair { tm() } else { col("l") };
        let last = if pair { "q" } else { "p" };
        let mut out = vec![("y", col("y")), ("a", sa()), ("p", of(list(), "p"))];
        let mixed = pick(2) == 0;
        if mixed {
            out.extend(
                [("q", of(list(), last)), ("n", list_length(col("l")))]
                    .into_iter()
                    .take(1 + pair as usize),
            )
        }
        let mut spec = UnnestSpec::new(
            path,
            vortex_expr::pack(out, NonNullable).bind(&table).unwrap(),
        );
        // What a test says of an element, or of no element.
        type Says = Box<dyn Fn(usize, Option<Element>) -> Option<bool>>;
        let mut tests: Vec<Says> = vec![];
        let value = move |e: Option<Element>| e.and_then(|e| if pair { Some(e.1) } else { e.0 });
        let zero = pick(9) as i64;
        let test = match pick(5) {
            0 | 1 => {
                tests.push(Box::new(move |_, e| {
                    Some(value(e).is_some_and(|v| v > least))
                }));
                Some(vortex_expr::gt(of(vortex_expr::root(), last), lit(least)))
            }
            2 => {
                tests.push(Box::new(|_, e| Some(e.and_then(|e| e.0).is_none())));
                Some(vortex_functions::expr::is_null(of(
                    vortex_expr::root(),
                    "p",
                )))
            }
            3 => {
                tests.push(Box::new(move |_, e| match value(e) {
                    None => Some(false),
                    Some(v) if v == zero => None,
                    Some(v) => Some(100 / (v - zero) > 3),
                }));
                Some(vortex_expr::gt(
                    by(
                        NumericOperator::Div,
                        lit(100i64),
                        by(
                            NumericOperator::Sub,
                            of(vortex_expr::root(), last),
                            lit(zero),
                        ),
                    ),
                    lit(3i64),
                ))
            }
            _ => None,
        };
        spec = spec.with_element_filter(test.map(|t| t.bind(&element).unwrap()));
        if pick(3) == 0 {
            let y: Vec<_> = y.clone();
            tests.push(Box::new(move |i, e| {
                Some(e.and_then(|e| e.0).is_some_and(|p| p < y[i].unwrap()))
            }));
            spec = spec.with_post_filter(lt(of(list(), "p"), col("y")).bind(&table).unwrap());
        }
        let mut rows = vec![];
        'rows: for i in kept {
            let lists = if pair {
                (!nt[i]).then(|| m[i].clone().unwrap())
            } else {
                l[i].clone()
            };
            let synthetic = match &lists {
                None => nulls.preserves_nulls(),
                Some(l) => l.is_empty() && nulls.expands_empty(),
            };
            let start = rows.len();
            for e in lists
                .into_iter()
                .flatten()
                .map(Some)
                .chain(synthetic.then_some(None))
            {
                let mut kept = true;
                for test in &tests {
                    let Some(hit) = test(i, e) else {
                        fails = Some(i as u64);
                        rows.truncate(start);
                        break 'rows;
                    };
                    kept &= hit;
                    if !kept {
                        break;
                    }
                }
                if !kept {
                    continue;
                }
                let mut row = vec![y[i], a[i].filter(|_| !ns[i]), e.and_then(|e| e.0)];
                if mixed {
                    row.push(if pair {
                        e.map(|e| e.1)
                    } else {
                        e.and_then(|e| e.0)
                    });
                    if pair {
                        row.push(l[i].as_ref().map(|l| l.len() as i64))
                    }
                }
                rows.push((i as u64, row));
            }
        }
        return Case {
            n,
            plan,
            filter,
            emit: Emit::unnest(spec.with_null_handling(nulls)),
            given,
            y: y0,
            rows,
            fails,
        };
    }
    let mut fields = vec![("y", col("y")), ("x", col("x")), ("a", sa()), ("c", sc())];
    let wide = pick(2) == 0;
    if wide {
        fields.extend([("n", list_length(col("l"))), ("l", col("l")), ("m", tm())])
    }
    let rows = kept
        .into_iter()
        .map(|i| {
            let mut row = vec![
                y[i],
                x[i],
                a[i].filter(|_| !ns[i]),
                c[i].filter(|_| sees(i)),
            ];
            if wide {
                row.push(l[i].as_ref().map(|l| l.len() as i64));
                row.push(l[i].as_ref().map(|l| l.len() as i64));
                row.extend(l[i].iter().flatten().map(|e| e.0));
                row.push((!nt[i]).then_some(m[i].as_ref().unwrap().len() as i64));
                if !nt[i] {
                    row.extend(m[i].iter().flatten().flat_map(|e| [e.0, Some(e.1)]))
                }
            }
            (i as u64, row)
        })
        .collect();
    let emit = Emit::Project(vortex_expr::pack(fields, NonNullable).bind(&root).unwrap());
    Case {
        n,
        plan,
        filter,
        emit,
        given,
        y: y0,
        rows,
        fails,
    }
}

/// Each row flat, a list as its length and its elements.
pub(super) fn values(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Vec<Vec<Option<i64>>> {
    fn flat(value: &Scalar, out: &mut Vec<Option<i64>>) {
        if let Some(list) = value.as_list_opt() {
            out.push((!value.is_null()).then_some(list.len() as i64));
            for e in list.elements().into_iter().flatten() {
                flat(&e, out)
            }
        } else if let Some(pair) = value.as_struct_opt() {
            for i in 0..value.dtype().as_struct_fields().nfields() {
                flat(&pair.field_by_idx(i).unwrap(), out)
            }
        } else {
            out.push(value.as_primitive().as_::<i64>())
        }
    }
    let batch = array.clone().execute::<StructArray>(ctx).unwrap();
    (0..batch.len())
        .map(|i| {
            let mut row = vec![];
            for j in 0..batch.names().len() {
                flat(
                    &batch.unmasked_field(j).execute_scalar(i, ctx).unwrap(),
                    &mut row,
                )
            }
            row
        })
        .collect()
}

#[test]
fn generated_cases() {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64, |s| s.parse().unwrap());
    let session = crate::session::new_scan_session();
    let first = std::env::var("SCANDAL_SEED").map_or(0usize, |s| s.parse().unwrap());
    'seeds: for seed in first..first + cases {
        let mut state = seed as u64 + 1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) % n
        };
        let workers = [1, 2, 8, 32][seed % 4];
        let mut case = case(seed, false, &mut pick);
        let reduce = seed.is_multiple_of(7) && matches!(case.emit, Emit::Project(_));
        if reduce {
            let bound = pick(case.n + 1) as i64;
            let other = if seed.is_multiple_of(3) {
                pick(case.n + 1) as i64
            } else {
                bound
            };
            let zero = seed.is_multiple_of(2).then_some(0i64);
            let value = vortex_expr::get_item("a", col("s"));
            let measure = |limit, default| {
                case_when(lt(col("x"), lit(limit)), value.clone(), lit(default))
                    .bind(case.plan.dtype())
                    .unwrap()
            };
            let sum = IntegerSum.bind(SumWidth::Wrapping);
            case.emit = Emit::scalar_aggregate(vec![
                AggRequest::expr(measure(bound, None), Count.bind(Default::default())),
                AggRequest::expr(measure(bound, None), sum.clone()),
                AggRequest::expr(measure(other, zero), sum),
            ]);
            for (_, row) in &mut case.rows {
                let matched = row[1].is_some_and(|x| x < bound);
                let value = row[2].filter(|_| matched);
                let last = if row[1].is_some_and(|x| x < other) {
                    row[2]
                } else {
                    zero
                };
                *row = vec![Some(i64::from(value.is_some())), value, last];
            }
        }
        let query = Query {
            rows: case.given,
            filter: Some(case.filter),
            emit: case.emit,
            ordered: false,
            wanted: Wanted::All,
        };
        let mut l = Fixture::new(case.plan, query, session.clone());
        l.config.objects = vec![crate::execution::Object {
            name: vec![0],
            revision: vec![],
        }]
        .into();
        l.config.batch_rows = 1 + pick(19) as usize;
        let (mut poll, finish) = l.cursors(workers, |_| {}, |s| vec![0; s.len as usize].into());
        for turn in 0..10_000 {
            match poll[pick(workers as u64) as usize](&|| 0) {
                Poll::Ready(Ok(true)) => (),
                Poll::Ready(Ok(false)) => {
                    assert_eq!(case.fails, None, "seed {seed}");
                    break;
                }
                Poll::Ready(Err(_)) if case.fails.is_some() => continue 'seeds,
                other => panic!("{other:?} at seed {seed}"),
            }
            assert!(turn < 9999, "seed {seed}");
        }
        drop(poll);
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut got: Vec<_> = finish().iter().flat_map(|a| values(a, &mut ctx)).collect();
        let mut expected: Vec<_> = case.rows.into_iter().map(|(_, row)| row).collect();
        if reduce {
            let merge = |rows: &[Vec<Option<i64>>]| {
                let total = |i: usize| rows.iter().filter_map(|r| r[i]).reduce(|a, b| a + b);
                let valid: i64 = rows.iter().map(|r| r[0].unwrap()).sum();
                (valid, total(1), total(2))
            };
            assert!(!got.is_empty(), "seed {seed}");
            assert_eq!(merge(&got), merge(&expected), "seed {seed}");
            continue;
        }
        got.sort_unstable();
        expected.sort_unstable();
        assert_eq!(got, expected, "seed {seed}");
    }
}

use std::sync::{Barrier, mpsc};

#[test]
fn idle_seat_waits_only_when_a_second_page_cannot_pay() {
    for overlap in [false, true] {
        stalled_first_read(overlap);
    }
}

fn stalled_first_read(overlap: bool) {
    let session = crate::session::new_scan_session();
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x", "y"].into(), vec![dtype.clone(); 2]),
        NonNullable,
    );
    let column = |object, values: [i64; 4]| {
        Arc::new(Plan::array(
            4,
            dtype.clone(),
            Span {
                object,
                offset: 0,
                len: 1,
            },
            move |_| Ok(PrimitiveArray::from_iter(values).into_array()),
        ))
    };
    let children = Children::resident(vec![column(0, [1, 2, 3, 4]), column(1, [4, 3, 2, 1])]);
    let plan = Arc::new(Plan::group(4, root.clone(), children).unwrap());
    let filter = and(lt(col("x"), lit(4i64)), lt(col("y"), lit(4i64)))
        .bind(&root)
        .unwrap();
    let emit = Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap();
    let query = Query {
        rows: None,
        filter: Some(filter),
        emit,
        ordered: false,
        wanted: Wanted::All,
    };
    let mut l = Fixture::new(plan, query, session.clone());
    // Both inputs cost a byte. Only a link with latency can repay
    // taking the second before the first predicate has answered.
    if !overlap {
        l.config.link.latency_ns = 0;
    }
    l.config.objects = (0..2)
        .map(|i| crate::execution::Object {
            name: vec![i],
            revision: vec![0],
        })
        .collect();

    let (tx, rx) = mpsc::channel();
    let release = Arc::new(Barrier::new(2));
    let paused = release.clone();
    let first = OnceLock::new();
    let (mut poll, finish) = l.cursors(
        2,
        |_| {},
        move |s| {
            let block = first.set(()).is_ok();
            tx.send(s.object).unwrap();
            if block {
                paused.wait();
            }
            vec![0].into()
        },
    );
    thread::scope(|scope| {
        let (a, b) = poll.split_at_mut(1);
        scope.spawn(
            move || {
                while matches!(a[0](&|| 0), Poll::Ready(Ok(true))) {}
            },
        );
        let a = rx.recv().unwrap();
        let mut result = b[0](&|| 0);
        while matches!(result, Poll::Ready(Ok(true))) {
            result = b[0](&|| 0)
        }
        let b = rx.try_recv();
        release.wait();
        assert!(result.is_pending());
        assert_eq!(b.is_ok(), overlap);
        assert_ne!(a, b.unwrap_or_else(|_| rx.recv().unwrap()));
    });
    drop(poll);
    assert!(
        rx.try_recv().is_err(),
        "projection read its test page twice"
    );
    let mut ctx = ExecutionCtx::new(session);
    // The scan is unordered and can cut between any two survivors.
    let mut rows: Vec<_> = finish().iter().flat_map(|a| values(a, &mut ctx)).collect();
    rows.sort_unstable();
    assert_eq!(rows, [vec![Some(2)], vec![Some(3)]]);
}

#[test]
#[expect(
    clippy::disallowed_types,
    reason = "Preserve poison detection in the threaded test harness."
)]
fn dense_prefix_refills_only_after_the_last_slice() {
    let session = crate::session::new_scan_session();
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let groups = (0..3)
        .map(|object| {
            let col = Plan::array(
                4,
                dtype.clone(),
                Span {
                    object,
                    offset: 0,
                    len: 1,
                },
                move |_| Ok(PrimitiveArray::from_iter(0..4i64).into_array()),
            );
            Arc::new(Plan::group(4, root.clone(), Children::resident(vec![Arc::new(col)])).unwrap())
        })
        .collect();
    let plan = Arc::new(Plan::concat(root.clone(), groups).unwrap());
    let emit = Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        emit,
        ordered: false,
        wanted: Wanted::All,
    };
    let mut l = Fixture::new(plan, query, session);
    l.config.objects = (0..3)
        .map(|i| crate::execution::Object {
            name: vec![i],
            revision: vec![0],
        })
        .collect();
    l.config.batch_rows = 3;
    let events = Arc::new(Mutex::new(vec![]));
    let issued = events.clone();
    let delivered = events.clone();
    // Two groups, each with a one-byte input and two four-i64 views.
    let mut poll = l
        .drive_workers(
            1,
            |_| {},
            move |span| {
                issued.lock().unwrap().push((u64::from(span.object), 0));
                vec![0].into()
            },
            Some((130, 1)),
        )
        .unwrap();
    loop {
        match poll[0](&|| 0).unwrap() {
            Progress::Output(batch) => delivered
                .lock()
                .unwrap()
                .push((batch.start, batch.array.len())),
            Progress::Continue => (),
            Progress::Done => break,
            _ => panic!("synchronous reads stalled"),
        }
    }
    assert_eq!(
        *events.lock().unwrap(),
        [
            (0, 0),
            (0, 3),
            (3, 1),
            (1, 0),
            (4, 3),
            (7, 1),
            (2, 0),
            (8, 3),
            (11, 1)
        ]
    );
}

type Drive = dyn FnMut(&dyn Fn() -> u64) -> VortexResult<Progress> + Send;

struct Fixture {
    plan: Arc<Plan>,
    query: Query,
    config: Config,
}

impl Fixture {
    fn new(plan: Arc<Plan>, query: Query, session: vortex_session::VortexSession) -> Self {
        Self {
            plan,
            query,
            config: Config::new(session),
        }
    }
    /// Image host. Reads complete in the issuing call, on the same scheduler path.
    fn drive_workers(
        self,
        workers: usize,
        ring: impl Fn(usize) + Send + Sync + 'static,
        read: impl Fn(Span) -> ByteBuffer + Sync + Send + 'static,
        budget: Option<(usize, usize)>,
    ) -> VortexResult<Vec<Box<Drive>>> {
        let mut config = self.config;
        config.workers = workers;
        if let Some((memory, reads)) = budget {
            config.memory = memory;
            config.reads = reads;
        }

        config.ring = Some(Arc::new(ring));
        let state = Arc::new(Scan::open(self.plan, self.query, config)?);
        let read = Arc::new(read);
        Ok((0..workers)
            .map(|_| {
                let mut driver = state.worker();
                let (state, read) = (state.clone(), read.clone());
                Box::new(move |now: &dyn Fn() -> u64| {
                    let progress = driver.step(now);
                    while let Some(flight) = state.next_read(now()) {
                        let bytes = read(flight.span());
                        flight.complete(now(), Ok(bytes))
                    }
                    progress
                }) as Box<Drive>
            })
            .collect())
    }

    #[expect(
        clippy::type_complexity,
        reason = "Keep the fixture and its expected values together."
    )]
    pub fn cursors(
        self,
        workers: usize,
        ring: impl Fn(usize) + Send + Sync + 'static,
        read: impl Fn(Span) -> ByteBuffer + Sync + Send + 'static,
    ) -> (
        Vec<
            impl FnMut(&dyn Fn() -> u64) -> Poll<Result<bool, Failure<vortex_error::VortexError>>>
            + Send,
        >,
        impl FnOnce() -> Vec<ArrayRef>,
    ) {
        let out = Arc::new(SegQueue::new());
        let finish = out.clone();
        let drivers = self
            .drive_workers(workers, ring, read, None)
            .unwrap()
            .into_iter()
            .map(|mut drive| {
                let out = out.clone();
                move |clock: &dyn Fn() -> u64| match drive(clock) {
                    Ok(Progress::Output(batch)) => {
                        out.push(batch.array);
                        Poll::Ready(Ok(true))
                    }
                    Ok(Progress::Continue) => Poll::Ready(Ok(true)),
                    Ok(Progress::Idle) => Poll::Pending,
                    Ok(Progress::Done) => Poll::Ready(Ok(false)),
                    Err(e) => Poll::Ready(Err(Failure::Format(e))),
                }
            })
            .collect();
        (drivers, move || {
            std::iter::from_fn(|| finish.pop()).collect()
        })
    }
}

#[test]
fn only_a_whole_proven_page_skips_its_input() {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let pages = (0..2)
        .map(|i| {
            Arc::new(Plan::array(
                3,
                dtype.clone(),
                Span {
                    object: 0,
                    offset: i,
                    len: 1,
                },
                move |_| {
                    assert_eq!(i, 1);
                    Ok(PrimitiveArray::from_iter([7i64, 8, 9]).into_array())
                },
            ))
        })
        .collect();
    let column = Arc::new(ColumnPlan::concat(dtype.clone(), pages).unwrap());
    let zone = Zone {
        min: Some(7i64.into()),
        upper: Some(InclusiveUpper(7i64.into())),
        ..Default::default()
    };
    let table =
        ZoneTable::from_zones(dtype, [4, 6].into(), &[zone, Zone::default()], &mut ctx).unwrap();
    let cell = Cell::ready(table);
    let plan = Plan::group(6, root.clone(), Children::resident(vec![column]))
        .unwrap()
        .with_field_zones(move |_| Some(cell.clone()));
    let sum =
        AggRequest::top_field(&root, FieldOrdinal(0), IntegerSum.bind(SumWidth::Wide)).unwrap();
    let query = Query {
        rows: Some(RowSet::from_range(1..6)),
        filter: None,
        emit: Emit::scalar_aggregate(vec![sum]),
        ordered: false,
        wanted: Wanted::All,
    };
    let mut program = Fixture::new(Arc::new(plan), query, session);
    program.config.objects = vec![crate::execution::Object {
        name: vec![0],
        revision: vec![0],
    }]
    .into();
    let (mut poll, finish) = program.cursors(
        1,
        |_| {},
        |s| {
            assert_eq!((s.offset, s.len), (1, 1));
            vec![0].into()
        },
    );
    while let Poll::Ready(Ok(true)) = poll[0](&|| 0) {}
    drop(poll);
    let state = partial(&finish()[0], 0, &mut ctx).unwrap();
    assert_eq!(IntegerSum::wide_value(&state).unwrap(), Some(38));
}

#[test]
fn footer_rejection_needs_neither_the_finer_map_nor_the_page() {
    let session = crate::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64, NonNullable);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        NonNullable,
    );
    let zone = Zone {
        min: Some(7i64.into()),
        upper: Some(InclusiveUpper(9i64.into())),
        ..Default::default()
    };
    let table = ZoneTable::from_zones(dtype.clone(), [3].into(), &[zone], &mut ctx).unwrap();
    let cell = Cell::ready(table);
    let map = Cell::read(
        Span {
            object: 0,
            offset: 0,
            len: 1,
        },
        |_| panic!("map"),
    );
    let column = Plan::array(
        3,
        dtype,
        Span {
            object: 0,
            offset: 1,
            len: 1,
        },
        |_| panic!("page"),
    )
    .with_zones(map);
    let plan = Plan::group(3, root.clone(), Children::resident(vec![Arc::new(column)]))
        .unwrap()
        .with_field_zones(move |_| Some(cell.clone()));
    let advice = Advice::new(lt(col("x"), lit(7i64)).bind(&root).unwrap()).unwrap();
    let query = Query {
        rows: None,
        filter: None,
        emit: Path::project(&root, vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: false,
        wanted: Wanted::Candidates(vec![advice]),
    };
    let mut program = Fixture::new(Arc::new(plan), query, session);
    program.config.objects = vec![crate::execution::Object {
        name: vec![0],
        revision: vec![0],
    }]
    .into();
    let (mut poll, finish) = program.cursors(1, |_| {}, |_| panic!("unnecessary read"));
    loop {
        match poll[0](&|| 0) {
            Poll::Ready(Ok(true)) => (),
            Poll::Ready(Ok(false)) => break,
            other => panic!("{other:?}"),
        }
    }
    drop(poll);
    assert!(finish().is_empty());
}

#[test]
fn row_pieces_keep_the_dictionary_and_select_only_codes() -> VortexResult<()> {
    let values = PrimitiveArray::from_iter([12i64, 31, 17]).into_array();
    let codes = PrimitiveArray::from_iter([1u8, 2, 0, 1, 0, 2]).into_array();
    let array = DictArray::try_new(codes, values.clone())?.into_array();
    let pages: Arc<[Page]> = Arc::from([Slot::new(0..6)]);
    let column: Column = (
        0,
        ColumnPlan::resident(array.clone()),
        pages,
        Default::default(),
    );
    column.2[0].land(
        decoded(RowSet::from_range(0..6), array, None),
        |_| unreachable!(),
    );
    let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
    for rows in [
        RowSet::from_range(1..5),
        RowSet::from_range(1..5).difference(&RowSet::from_range(2..4)),
    ] {
        let result = selected(&column, &(1..5), &rows)?;
        assert_eq!(result.as_::<Dict>().values().addr(), values.addr());
        let expected: &[i64] = if rows.len() == 4 {
            &[17, 12, 31, 12]
        } else {
            &[17, 12]
        };
        assert_eq!(
            result
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
            expected
        );
    }
    Ok(())
}
