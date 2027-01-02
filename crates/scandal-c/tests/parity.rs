#![allow(clippy::tests_outside_test_module, reason = "Integration test")]
//! The C descriptor and a separately constructed Rust query see the same resident plan.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "Fail tests on unexpected scan errors"
)]
use std::ffi::c_void;
use std::ptr::null_mut;
use std::sync::Arc;

use prost::Message;
use scandal::kernel::RowSet;
use scandal::plan::{AggRequest, Children, ColumnPlan, Emit, Plan, UnnestNullHandling, UnnestSpec};
use scandal::scan::{Batch, Config, Progress, Query, Scan, Wanted};
use scandal::session::new_scan_session;
use scandal_c::*;
use vortex_array::aggregate_fn::combined::PairOptions;
use vortex_array::aggregate_fn::fns::{count::Count, mean::Mean, sum::Sum};
use vortex_array::aggregate_fn::{
    AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts, fns::first::First,
};
use vortex_array::arrays::{FixedSizeListArray, PrimitiveArray};
use vortex_array::dtype::{DType, FieldPath, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex_expr::proto::ExprSerializeProtoExt;
use vortex_expr::{Expression, col, gt, lit, root};

#[path = "parity/nested.rs"]
mod nested;

fn encode(expr: Expression) -> Vec<u8> {
    expr.serialize_proto().unwrap().encode_to_vec()
}

fn fixture() -> scandal_plan {
    let ids = ColumnPlan::resident(PrimitiveArray::from_iter([8i64, 1, 6, 5, 0]).into_array());
    let elements = PrimitiveArray::from_iter(0i64..10).into_array();
    let lists = ColumnPlan::resident(
        FixedSizeListArray::try_new(elements, 2, Validity::NonNullable, 5)
            .unwrap()
            .into_array(),
    );
    let other = ColumnPlan::resident(
        FixedSizeListArray::try_new(
            PrimitiveArray::from_iter(20i64..25).into_array(),
            1,
            Validity::NonNullable,
            5,
        )
        .unwrap()
        .into_array(),
    );
    let dtype = DType::Struct(
        StructFields::new(
            ["id", "items", "other"].into(),
            vec![
                ids.dtype().clone(),
                lists.dtype().clone(),
                other.dtype().clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    scandal_plan {
        session: new_scan_session(),
        plan: Arc::new(Plan::group(5, dtype, Children::resident(vec![ids, lists, other])).unwrap()),
    }
}

#[test]
fn cloned_plan_retains_binding_until_last_handle_is_freed() {
    let binding = fixture();
    let plan = Arc::downgrade(&binding.plan);
    let original = Box::into_raw(Box::new(binding));
    // SAFETY: Each handle is used only while live and freed exactly once.
    unsafe {
        let retained = scandal_plan_clone(original);
        assert!(!retained.is_null());
        scandal_plan_free(original);
        assert!(plan.upgrade().is_some());
        assert_eq!(scandal_plan_positions(retained), 5);
        scandal_plan_free(retained);
    }
    assert!(plan.upgrade().is_none());
}

extern "C" fn now(_: *mut c_void) -> u64 {
    0
}

#[derive(Default, PartialEq, Debug)]
struct ResultRows {
    values: Vec<Scalar>,
    positions: Vec<u64>,
}

impl ResultRows {
    fn append(&mut self, batch: &Batch, ctx: &mut ExecutionCtx) {
        self.values
            .extend((0..batch.array.len()).map(|i| batch.array.execute_scalar(i, ctx).unwrap()));
        self.positions.extend(batch.positions());
    }
}

fn compare(plan: &scandal_plan, emit: Emit, descriptor: scandal_emit) {
    let filter = gt(col("id"), lit(1i64));
    let query = Query {
        rows: Some(RowSet::from_ranges([1..4, 2..5])),
        filter: Some(filter.bind(plan.plan.dtype()).unwrap()),
        emit,
        ordered: true,
        wanted: Wanted::First(3),
    };
    let mut config = Config::new(plan.session.clone());
    config.batch_rows = 2;
    let scan = Scan::open(Arc::clone(&plan.plan), query, config).unwrap();
    let mut worker = scan.worker();
    let mut expected = ResultRows::default();
    let mut ctx = plan.session.create_execution_ctx();
    loop {
        match worker.step(|| 0).unwrap() {
            Progress::Done => break,
            Progress::Output(batch) => expected.append(&batch, &mut ctx),
            Progress::Continue => {}
            Progress::Idle => assert!(scan.next_read(0).is_none()),
        }
    }
    assert!(!expected.values.is_empty());
    let ranges = [
        scandal_range { start: 2, end: 5 },
        scandal_range { start: 1, end: 4 },
    ];
    let rows = scandal_rows {
        ranges: ranges.as_ptr(),
        len: ranges.len(),
    };
    let bytes = encode(filter);
    let query = scandal_query {
        rows: &rows,
        filter: bytes.as_slice().into(),
        emit: descriptor,
        ordered: 1,
        wanted: scandal_wanted {
            kind: SCANDAL_FIRST,
            first: 3,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut actual = ResultRows::default();
    scan_batches(plan, &query, |batch| actual.append(&batch.batch, &mut ctx));
    assert_eq!(actual, expected);
}

fn scan_batches(
    plan: &scandal_plan,
    query: &scandal_query,
    mut consume: impl FnMut(&scandal_batch),
) {
    // SAFETY: the request owns all borrowed messages through open and the
    // test returns each handle once after the last use.
    unsafe {
        let mut err = null_mut();
        let host = scandal_host_new(
            &scandal_callbacks {
                clock: Some(now),
                ..Default::default()
            },
            &mut err,
        );
        assert!(err.is_null(), "{:?}", get(err));
        let config = scandal_config {
            resources: scandal_resources {
                host,
                ..Default::default()
            },
            batch_rows: 2,
            ..Default::default()
        };
        let output = scandal_query_dtype(plan, query, &mut err);
        assert!(err.is_null(), "{:?}", get(err));
        let scan = scandal_scan_open(plan, query, &config, &mut err);
        scandal_host_free(host);
        assert!(err.is_null(), "{:?}", get(err));
        let worker = scandal_scan_worker(scan, &mut err);
        assert!(err.is_null(), "{:?}", get(err));
        loop {
            let mut batch = null_mut();
            match scandal_worker_step(worker, &mut batch, &mut err) {
                SCANDAL_DONE => break,
                SCANDAL_CONTINUE => {}
                SCANDAL_IDLE => assert!(scandal_scan_next_read(scan).is_null()),
                SCANDAL_OUTPUT => {
                    assert_eq!(
                        get(output),
                        &encode_dtype(get(batch).batch.array.dtype()).unwrap()
                    );
                    consume(get(batch));
                    scandal_batch_free(batch);
                }
                _ => panic!("worker failed: {:?}", err.as_ref()),
            }
        }
        scandal_message_free(output);
        scandal_worker_free(worker);
        scandal_scan_free(scan);
    }
}

#[test]
fn all_emit_kinds_preserve_values_and_positions() {
    let plan = fixture();
    let dtype = plan.plan.dtype();
    let id = encode(col("id"));
    compare(
        &plan,
        Emit::Project(col("id").bind(dtype).unwrap()),
        scandal_emit {
            projection: id.as_slice().into(),
            ..Default::default()
        },
    );
    let count = scandal_agg_request::default();
    compare(
        &plan,
        Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        scandal_emit {
            kind: SCANDAL_AGGREGATE,
            measures: &count,
            measures_len: 1,
            ..Default::default()
        },
    );
    let key = id.as_slice().into();
    compare(
        &plan,
        Emit::grouped_aggregate(
            vec![col("id").bind(dtype).unwrap()],
            vec![AggRequest::row_count()],
        )
        .unwrap(),
        scandal_emit {
            kind: SCANDAL_AGGREGATE,
            keys: &key,
            keys_len: 1,
            measures: &count,
            measures_len: 1,
            ..Default::default()
        },
    );
    let path = FieldPath::from_name("items");
    let element = UnnestSpec::elem_dtype(dtype, &path).unwrap();
    let row = UnnestSpec::virtual_row_dtype(dtype, &path, UnnestNullHandling::Drop).unwrap();
    let filter = gt(root(), lit(0i64));
    let unnest = UnnestSpec::new(path, col("items").bind(&row).unwrap())
        .with_element_filter(filter.bind(&element).unwrap());
    let name = "items".into();
    let items = encode(col("items"));
    let element_filter = encode(filter);
    let spec = scandal_unnest {
        list_path: &name,
        list_path_len: 1,
        element_filter: element_filter.as_slice().into(),
        projection: items.as_slice().into(),
        ..Default::default()
    };
    compare(
        &plan,
        Emit::unnest(unnest),
        scandal_emit {
            kind: SCANDAL_UNNEST,
            unnest: &spec,
            ..Default::default()
        },
    );
}

#[test]
fn zipped_unnest_preserves_parent_positions_and_padding() {
    let plan = fixture();
    let path = FieldPath::from_name("items");
    let zip = vec![FieldPath::from_name("other")];
    let row = UnnestSpec::virtual_row_dtype_zipped(
        plan.plan.dtype(),
        &path,
        &zip,
        UnnestNullHandling::Drop,
    )
    .unwrap();
    let unnest = UnnestSpec::new(path, col("other").bind(&row).unwrap()).with_zip_paths(zip);
    let name = "items".into();
    let sibling = "other".into();
    let other = encode(col("other"));
    let additional = scandal_list_path {
        names: &sibling,
        len: 1,
    };
    let spec = scandal_zipped_unnest {
        first: scandal_unnest {
            list_path: &name,
            list_path_len: 1,
            projection: other.as_slice().into(),
            ..Default::default()
        },
        zip_paths: &additional,
        zip_paths_len: 1,
    };
    compare(
        &plan,
        Emit::unnest(unnest),
        scandal_emit {
            kind: SCANDAL_ZIPPED_UNNEST,
            unnest: std::ptr::from_ref(&spec).cast(),
            ..Default::default()
        },
    );
}

#[test]
fn equal_measures_have_independent_merge_permissions() {
    let plan = fixture();
    let id = encode(col("id"));
    let first = First
        .bind(EmptyOptions)
        .serialize_proto()
        .unwrap()
        .encode_to_vec();
    for permissions in [[1, 0], [0, 1], [2, 255]] {
        let measures = permissions.map(|accept_reordered| scandal_agg_request {
            input: id.as_slice().into(),
            function: first.as_slice().into(),
            accept_reordered,
        });
        let query = scandal_query {
            ordered: 1,
            emit: scandal_emit {
                kind: SCANDAL_AGGREGATE,
                measures: measures.as_ptr(),
                measures_len: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        // SAFETY: the plan and all descriptors outlive merger construction.
        unsafe {
            let mut err = null_mut();
            let merger = scandal_merger_new(&plan, &query, &mut err);
            assert_eq!(merger.is_null(), !permissions.iter().all(|&flag| flag != 0));
            assert_ne!(merger.is_null(), err.is_null());
            scandal_merger_free(merger);
            scandal_error_free(err);
        }
    }
}

#[test]
fn reassociated_mean_and_repeated_sum_preserve_merge_slots() {
    let values = PrimitiveArray::from_option_iter([Some(2.0f64), None, Some(5.0), Some(8.0)]);
    let column = ColumnPlan::resident(values.into_array());
    let dtype = DType::struct_([("x", column.dtype().clone())], Nullability::NonNullable);
    let plan = scandal_plan {
        session: new_scan_session(),
        plan: Arc::new(Plan::group(4, dtype, Children::resident(vec![column])).unwrap()),
    };
    let input = encode(col("x"));
    let opts = NumericalAggregateOpts::default();
    let [mean, sum, count] = [
        Mean::combined().bind(PairOptions(opts, opts)),
        Sum.bind(opts),
        Count.bind(opts),
    ]
    .map(|f| f.serialize_proto().unwrap().encode_to_vec());
    let measures = [&mean, &sum, &count, &sum].map(|function| scandal_agg_request {
        input: input.as_slice().into(),
        function: function.as_slice().into(),
        accept_reordered: 1,
    });
    let mut query = scandal_query {
        emit: scandal_emit {
            kind: SCANDAL_AGGREGATE,
            measures: measures.as_ptr(),
            measures_len: measures.len(),
            ..Default::default()
        },
        ..Default::default()
    };
    // SAFETY: descriptors live through binding. Each partial is borrowed by merge
    // before being freed, and finish consumes the merger.
    unsafe {
        let mut err = null_mut();
        let merger = scandal_merger_new(&plan, &query, &mut err);
        assert!(err.is_null(), "{:?}", get(err));
        // One non-null row in the first half, two in the second.
        for start in [0, 2] {
            let range = scandal_range {
                start,
                end: start + 2,
            };
            let rows = scandal_rows {
                ranges: &range,
                len: 1,
            };
            query.rows = &rows;
            scan_batches(&plan, &query, |batch| {
                assert!(
                    scandal_merger_merge(merger, batch, &mut err),
                    "{:?}",
                    get(err)
                );
            });
        }
        let result = scandal_merger_finish(merger, &mut err);
        assert!(err.is_null(), "{:?}", get(err));
        let (batch, mut ctx) = take(result).into_parts();
        let row = batch.array.execute_scalar(0, &mut ctx).unwrap();
        let fields = row.as_struct();
        let values = fields.fields_iter().unwrap().collect::<Vec<_>>();
        assert_eq!(values.len(), 4);
        for (i, expected) in [(0, 5.0), (1, 15.0), (3, 15.0)] {
            assert_eq!(values[i].as_primitive().as_::<f64>(), Some(expected));
        }
        assert_eq!(values[2].as_primitive().as_::<u64>(), Some(3));
    }
}

#[test]
fn having_binds_to_grouped_output_and_keeps_unsupported_groups() {
    let column = ColumnPlan::resident(PrimitiveArray::from_iter([1i64, 2]).into_array());
    let dtype = DType::struct_([("id", column.dtype().clone())], Nullability::NonNullable);
    let plan = scandal_plan {
        session: new_scan_session(),
        plan: Arc::new(Plan::group(2, dtype, Children::resident(vec![column])).unwrap()),
    };
    let id = encode(col("id"));
    let key = id.as_slice().into();
    let count = scandal_agg_request::default();
    // Each group has one row. The reversed comparison leaves both groups
    // for the host to check when the engine cannot prune it.
    for (expr, expected) in [(gt(col("a0"), lit(1u64)), 0), (gt(lit(1u64), col("a0")), 2)] {
        let bytes = encode(expr);
        let predicate = bytes.as_slice().into();
        let query = scandal_query {
            emit: scandal_emit {
                kind: SCANDAL_AGGREGATE,
                keys: &key,
                keys_len: 1,
                measures: &count,
                measures_len: 1,
                ..Default::default()
            },
            wanted: scandal_wanted {
                kind: SCANDAL_HAVING,
                advice: &predicate,
                advice_len: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut rows = 0;
        scan_batches(&plan, &query, |batch| rows += batch.batch.array.len());
        assert_eq!(rows, expected);
    }
}
