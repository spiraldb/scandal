// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::scan::agg::AccumulatorSet;
use std::sync::Arc;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::Nullability;

use futures::FutureExt;
use futures::future::BoxFuture;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::{BoolArray, DictArray, VarBinViewArray};
use vortex_expr::{get_item, root};
use vortex_session::VortexSession;

use crate::compile::ZoneStats;
use crate::io::IoRequest;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    DecodeContext, Emit, FieldMask, FieldMaskExt, FieldSource, IoContext, LeafNode, Plan,
    ReadBuffers, RowSet, ShareId, ZoneBounds, ZoneSelection, ZoneSource,
};
use crate::scan::{Scan, ScanOrder, ScanWorkerProgress};

use super::*;

mod boolean;
mod delivery;
mod fused;
mod narrow;
mod packed;
mod stream;

/// Merge through the same typed partial contract used by downstream consumers.
fn finish_sum(input: DType, partial: Scalar) -> VortexResult<Scalar> {
    let req = AggRequest::root(input, SumV2.bind(NumericalAggregateOpts::default()));
    assert_eq!(Some(partial.dtype()), req.partial_dtype().as_ref());
    let mut state = AccumulatorSet::try_new(&[req])?;
    state.merge_planned_partial(0, &partial)?;
    Ok(state.finish()?.remove(0))
}

#[derive(Debug)]
struct PanicLeaf {
    rows: u64,
    dtype: DType,
}

impl LeafNode for PanicLeaf {
    fn row_count(&self) -> u64 {
        self.rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        panic!("PanicLeaf::reads must never be called on 0-I/O fast path");
    }

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        panic!("PanicLeaf::decode must never be called on 0-I/O fast path");
    }
}

#[derive(Debug)]
struct InMemLeaf {
    arr: ArrayRef,
}

impl LeafNode for InMemLeaf {
    fn row_count(&self) -> u64 {
        u64::try_from(self.arr.len()).unwrap_or(0)
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(
        &self,
        _rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if rows.len() == self.row_count() {
            return Ok(self.arr.clone());
        }
        let idx: Vec<u32> = rows
            .to_runs_vec()
            .into_iter()
            .flat_map(|r| r.map(|v| u32::try_from(v).unwrap()))
            .collect();
        self.arr.take(PrimitiveArray::from_iter(idx).into_array())
    }
}

#[derive(Debug)]
struct ColZoneEvidence {
    bounds: ZoneBounds,
    col_dtype: DType,
    zones: Vec<ZoneStats>,
}

impl ZoneSource for ColZoneEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [crate::plan::ZoneStatRequest<'a>],
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let opts: Vec<Option<ZoneStats>> = self.zones.iter().cloned().map(Some).collect();
        let res = requests
            .iter()
            .map(|req| {
                ZoneStats::bind_stat_array(
                    &opts,
                    &self.bounds,
                    &self.col_dtype,
                    req.agg,
                    req.stat_dtype,
                )
            })
            .collect();
        async move { res }.boxed()
    }

    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let out = reqs
            .iter()
            .map(|req| {
                live_zones
                    .ordinals()
                    .map(|z| {
                        let zr = self.bounds.zone_row_range(z).unwrap();
                        req.try_satisfy_from_zone_stats(
                            self.zones.get(z),
                            zr.end - zr.start,
                            Some(&self.col_dtype),
                        )
                    })
                    .collect()
            })
            .collect();
        async move { Ok(out) }.boxed()
    }
}

#[derive(Debug)]
struct TwoColStruct {
    dtype: DType,
    c0: Arc<Plan>,
    c1: Arc<Plan>,
}

impl FieldSource for TwoColStruct {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            match idx {
                0 => out.push((0, Arc::clone(&self.c0))),
                1 => out.push((1, Arc::clone(&self.c1))),
                _ => {}
            }
        }
        Ok(out)
    }
}

#[test]
fn dict_group_by_and_distinct_match_exact_results() -> VortexResult<()> {
    let session = VortexSession::empty();
    let mut ctx = ExecutionCtx::new(session);

    // Dictionary: ["alpha", "beta", "gamma"] with codes [0, 2, 0, NULL, 2]
    let values = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
    let codes = PrimitiveArray::from_option_iter([Some(0u16), Some(2), Some(0), None, Some(2)])
        .into_array();
    let dict_col = DictArray::try_new(codes, values)?.into_array();
    let vals_col = PrimitiveArray::from_iter([10i16, 20, 30, 5, 40]).into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["k", "v"]),
        vec![dict_col, vals_col],
        5,
        Validity::NonNullable,
    )?
    .into_array();
    let dt = batch.dtype().clone();
    let k_expr = get_item("k", root()).bind(&dt)?;
    let v_expr = get_item("v", root()).bind(&dt)?;

    // 1. DISTINCT (aggs = []) -> ["alpha", "gamma", NULL] (3 rows, skips unused "beta")
    let distinct_out = eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &[], &mut ctx)?;
    assert_eq!(distinct_out.len(), 3);

    // 2. GROUP BY k: COUNT(*), SUM(v)
    let aggs = vec![
        AggRequest::row_count(),
        AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
    ];
    let gb_out = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?;
    assert_eq!(gb_out.len(), 3);
    let st = gb_out.execute::<StructArray>(&mut ctx)?;
    let counts = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let sums = st.unmasked_field(2);
    // Hit order: code 0 ("alpha"): count=2, sum=40; code 2 ("gamma"): count=2, sum=60; NULL: count=1, sum=5.
    assert_eq!(counts.as_slice::<u64>(), &[2, 2, 1]);
    for (row, expected) in [40i64, 60, 5].into_iter().enumerate() {
        let value = finish_sum(
            DType::Primitive(PType::I16, Nullability::NonNullable),
            sums.execute_scalar(row, &mut ctx)?,
        )?;
        assert_eq!(value, Scalar::primitive(expected, Nullability::Nullable));
    }
    Ok(())
}

#[test]
fn constant_zone_group_by_folds_with_zero_leaf_io() -> VortexResult<()> {
    let k_dt = DType::Utf8(Nullability::Nullable);
    let v_dt = DType::Primitive(PType::I32, Nullability::Nullable);
    let struct_dt = DType::struct_(
        [("k", k_dt.clone()), ("v", v_dt.clone())],
        Nullability::NonNullable,
    );

    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 100,
        row_count: 200,
    };
    let k_zones = vec![
        ZoneStats {
            min: Some(Scalar::utf8("const_a", Nullability::Nullable)),
            max: Some(Scalar::utf8("const_a", Nullability::Nullable)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        },
        ZoneStats {
            min: None,
            max: None,
            null_count: Some(100),
            nan_count: Some(0),
            is_exact: true,
        },
    ];
    let v_zones = vec![
        ZoneStats {
            min: Some(Scalar::primitive(7i32, Nullability::Nullable)),
            max: Some(Scalar::primitive(7i32, Nullability::Nullable)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        },
        ZoneStats {
            min: None,
            max: None,
            null_count: Some(100),
            nan_count: Some(0),
            is_exact: true,
        },
    ];

    let k_plan = Arc::new(Plan::zoned(
        Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
            rows: 200,
            dtype: k_dt.clone(),
        }))),
        Arc::new(ColZoneEvidence {
            bounds: bounds.clone(),
            col_dtype: k_dt,
            zones: k_zones,
        }),
    ));
    let v_plan = Arc::new(Plan::zoned(
        Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
            rows: 200,
            dtype: v_dt.clone(),
        }))),
        Arc::new(ColZoneEvidence {
            bounds,
            col_dtype: v_dt.clone(),
            zones: v_zones,
        }),
    ));
    let root_plan = Arc::new(Plan::Struct {
        row_count: 200,
        fields: Arc::new(TwoColStruct {
            dtype: struct_dt.clone(),
            c0: k_plan,
            c1: v_plan,
        }),
    });

    let k_expr = get_item("k", root()).bind(&struct_dt)?;
    let v_expr = get_item("v", root()).bind(&struct_dt)?;
    let request = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![k_expr],
            measures: vec![
                AggRequest::row_count(),
                AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
            ],
        },
    );

    let scan = Scan::open(root_plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                panic!("unexpected I/O block on resident zone aggregation")
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches.len(), 1);
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(st.len(), 2);
    let k_col = st.unmasked_field(0).clone();
    assert_eq!(
        k_col.execute_scalar(0, &mut ctx)?,
        Scalar::utf8("const_a", Nullability::Nullable)
    );
    assert!(k_col.execute_scalar(1, &mut ctx)?.is_null());
    let cnt_col = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(cnt_col.as_slice::<u64>(), &[100, 100]);
    let sum_col = st.unmasked_field(2).clone();
    assert_eq!(
        finish_sum(v_dt.clone(), sum_col.execute_scalar(0, &mut ctx)?)?,
        Scalar::primitive(700i64, Nullability::Nullable)
    );
    assert!(finish_sum(v_dt, sum_col.execute_scalar(1, &mut ctx)?)?.is_null());
    Ok(())
}

#[test]
fn distinct_rechecks_coverage_when_either_child_changes() -> VortexResult<()> {
    let leaf = |arr| Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr })));
    let unused = || leaf(PrimitiveArray::from_iter([0u16, 0]).into_array());
    let full = || leaf(PrimitiveArray::from_iter([10i32, 20]).into_array());
    for replace_codes in [true, false] {
        let (original_codes, original_values) = if replace_codes {
            (
                leaf(PrimitiveArray::from_iter([0u16, 1]).into_array()),
                full(),
            )
        } else {
            (
                unused(),
                leaf(PrimitiveArray::from_iter([10i32]).into_array()),
            )
        };
        // SAFETY: both original code streams reference every original value.
        let mut dict =
            unsafe { Plan::dict_with_full_coverage(original_codes, original_values, ShareId(1)) };
        let Plan::Dict { codes, values, .. } = &mut dict else {
            unreachable!()
        };
        if replace_codes {
            *codes = unused()
        } else {
            *values = full()
        }
        let dtype = DType::struct_([("region", dict.dtype().clone())], Nullability::NonNullable);
        let key = get_item("region", root()).bind(&dtype)?;
        let plan = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(TwoColStruct {
                dtype,
                c0: Arc::new(dict),
                c1: unused(),
            }),
        });
        let request = ScanRequest::new(
            None,
            Emit::Aggregate {
                keys: vec![key],
                measures: vec![],
            },
        );
        let scan = Scan::open(plan, request, ScanOrder::Unordered)?;
        let mut worker = scan.worker();
        let mut count = 0;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Batch(batch) => count += batch.len(),
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => panic!("resident dictionary blocked"),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(count, 1);
    }
    Ok(())
}

#[test]
fn dict_all_values_referenced_distinct_skips_codes_io() -> VortexResult<()> {
    let codes_dt = DType::Primitive(PType::U16, Nullability::NonNullable);
    let vals_arr = VarBinViewArray::from_iter_str(["north", "south", "west"]).into_array();
    let vals_dt = vals_arr.dtype().clone();
    let struct_dt = DType::struct_([("region", vals_dt)], Nullability::NonNullable);

    let dict_plan = Arc::new(
        // SAFETY: this fixture models a complete code stream referencing every value.
        unsafe {
            Plan::dict_with_full_coverage(
                Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
                    rows: 1_000,
                    dtype: codes_dt,
                }))),
                Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: vals_arr }))),
                ShareId(1),
            )
        },
    );
    let dummy_v = Arc::new(Plan::Leaf(Arc::new(PanicLeaf {
        rows: 1_000,
        dtype: DType::Primitive(PType::I32, Nullability::NonNullable),
    })));
    let root_plan = Arc::new(Plan::Struct {
        row_count: 1_000,
        fields: Arc::new(TwoColStruct {
            dtype: struct_dt.clone(),
            c0: dict_plan,
            c1: dummy_v,
        }),
    });

    let k_expr = get_item("region", root()).bind(&struct_dt)?;
    let request = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![k_expr],
            measures: Vec::new(),
        },
    );

    let scan = Scan::open(root_plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                panic!("unexpected I/O block on 0-codes Dict DISTINCT")
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches.len(), 1);
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(st.len(), 3);
    let k_col = st.unmasked_field(0).clone();
    assert_eq!(
        k_col.execute_scalar(0, &mut ctx)?,
        Scalar::utf8("north", Nullability::NonNullable)
    );
    assert_eq!(
        k_col.execute_scalar(1, &mut ctx)?,
        Scalar::utf8("south", Nullability::NonNullable)
    );
    assert_eq!(
        k_col.execute_scalar(2, &mut ctx)?,
        Scalar::utf8("west", Nullability::NonNullable)
    );
    Ok(())
}

#[derive(Debug)]
struct NullableTwoColStruct {
    dtype: DType,
    c0: Arc<Plan>,
    c1: Arc<Plan>,
    val: Arc<Plan>,
}

impl FieldSource for NullableTwoColStruct {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            match idx {
                0 => out.push((0, Arc::clone(&self.c0))),
                1 => out.push((1, Arc::clone(&self.c1))),
                _ => {}
            }
        }
        Ok(out)
    }

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(Some(Arc::clone(&self.val)))
    }
}

#[test]
fn sum_i64_and_u64_overflow_returns_err() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());

    // 1. Signed i64 overflow on Dict group key
    {
        let values = VarBinViewArray::from_iter_str(["g0"]).into_array();
        let codes = PrimitiveArray::from_iter([0u16, 0]).into_array();
        let dict_col = DictArray::try_new(codes, values)?.into_array();
        let vals_col = PrimitiveArray::from_iter([i64::MAX, 1i64]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![dict_col, vals_col],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;
        let aggs = vec![AggRequest::expr(
            v_expr,
            SumV2.bind(NumericalAggregateOpts::default()),
        )];
        let groups = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let state = groups.unmasked_field(1).execute_scalar(0, &mut ctx)?;
        let err = finish_sum(aggs[0].input_dtype(), state).unwrap_err();
        assert!(
            err.to_string()
                .contains("Arithmetic overflow in SUM aggregate"),
            "unexpected error: {err}"
        );
    }

    // 2. Unsigned u64 overflow on Primitive group key
    {
        let keys_col = PrimitiveArray::from_iter([7u32, 7]).into_array();
        let vals_col = PrimitiveArray::from_iter([u64::MAX, 1u64]).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![keys_col, vals_col],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;
        let aggs = vec![AggRequest::expr(
            v_expr,
            SumV2.bind(NumericalAggregateOpts::default()),
        )];
        let groups = eval_group_by_chunk(&batch, &[k_expr], &aggs, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        let state = groups.unmasked_field(1).execute_scalar(0, &mut ctx)?;
        let err = finish_sum(aggs[0].input_dtype(), state).unwrap_err();
        assert!(
            err.to_string()
                .contains("Arithmetic overflow in SUM aggregate"),
            "unexpected error: {err}"
        );
    }
    Ok(())
}

#[test]
fn nullable_struct_declines_unmasked_child_zone_stats() -> VortexResult<()> {
    let k_dt = DType::Utf8(Nullability::NonNullable);
    let v_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let struct_dt = DType::struct_(
        [("k", k_dt.clone()), ("v", v_dt.clone())],
        Nullability::Nullable,
    );
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 4,
        row_count: 4,
    };
    let k_zones = vec![ZoneStats {
        min: Some(Scalar::utf8("const_a", Nullability::NonNullable)),
        max: Some(Scalar::utf8("const_a", Nullability::NonNullable)),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    }];
    let v_zones = vec![ZoneStats {
        min: Some(Scalar::primitive(10i32, Nullability::NonNullable)),
        max: Some(Scalar::primitive(10i32, Nullability::NonNullable)),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    }];
    let k_arr = VarBinViewArray::from_iter_str(["const_a"; 4]).into_array();
    let v_arr = PrimitiveArray::from_iter([10i32; 4]).into_array();
    let val_arr = BoolArray::from_iter([true, false, true, false]).into_array();

    let k_plan = Arc::new(Plan::zoned(
        Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: k_arr }))),
        Arc::new(ColZoneEvidence {
            bounds: bounds.clone(),
            col_dtype: k_dt,
            zones: k_zones,
        }),
    ));
    let v_plan = Arc::new(Plan::zoned(
        Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: v_arr }))),
        Arc::new(ColZoneEvidence {
            bounds,
            col_dtype: v_dt.clone(),
            zones: v_zones,
        }),
    ));
    let val_plan = Arc::new(Plan::Leaf(Arc::new(InMemLeaf { arr: val_arr })));
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(NullableTwoColStruct {
            dtype: struct_dt.clone(),
            c0: k_plan,
            c1: v_plan,
            val: val_plan,
        }),
    });

    let k_expr = get_item("k", root()).bind(&struct_dt)?;
    let v_expr = get_item("v", root()).bind(&struct_dt)?;
    let request = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![k_expr],
            measures: vec![
                AggRequest::row_count(),
                AggRequest::expr(v_expr, SumV2.bind(NumericalAggregateOpts::default())),
            ],
        },
    );

    let scan = Scan::open(root_plan, request, ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => panic!("unexpected I/O block"),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches.len(), 1);
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    // Must NOT fold into 1 group of ("const_a", count=4, sum=40)!
    let mut non_null_sum = 0i64;
    let mut null_key_rows = 0u64;
    let k_col = st.unmasked_field(0).clone();
    let cnt_col = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let sum_col = st.unmasked_field(2).clone();
    for i in 0..st.len() {
        let k_sc = k_col.execute_scalar(i, &mut ctx)?;
        let cnt = cnt_col.as_slice::<u64>()[i];
        let s_sc = finish_sum(v_dt.as_nullable(), sum_col.execute_scalar(i, &mut ctx)?)?;
        if k_sc.is_null() {
            null_key_rows += cnt;
            assert!(s_sc.is_null());
        } else {
            non_null_sum += s_sc.as_primitive().typed_value::<i64>().unwrap();
        }
    }
    assert_eq!(non_null_sum, 20);
    assert_eq!(null_key_rows, 2);
    Ok(())
}

#[test]
fn float_min_max_sum_nan_and_skip_nans_are_order_independent() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());

    for vals in [[1.0f64, f64::NAN], [f64::NAN, 1.0f64]] {
        let keys_col = PrimitiveArray::from_iter([1i32, 1]).into_array();
        let vals_col = PrimitiveArray::from_iter(vals).into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["k", "v"]),
            vec![keys_col, vals_col],
            2,
            Validity::NonNullable,
        )?
        .into_array();
        let dt = batch.dtype().clone();
        let k_expr = get_item("k", root()).bind(&dt)?;
        let v_expr = get_item("v", root()).bind(&dt)?;

        // 1. skip_nans = false -> NaN propagates deterministically regardless of row order.
        let aggs_nan = vec![
            AggRequest::expr(
                v_expr.clone(),
                Min.bind(NumericalAggregateOpts { skip_nans: false }),
            ),
            AggRequest::expr(
                v_expr.clone(),
                Max.bind(NumericalAggregateOpts { skip_nans: false }),
            ),
            AggRequest::expr(
                v_expr.clone(),
                SumV2.bind(NumericalAggregateOpts { skip_nans: false }),
            ),
        ];
        let out_nan =
            eval_group_by_chunk(&batch, std::slice::from_ref(&k_expr), &aggs_nan, &mut ctx)?
                .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out_nan.len(), 1);
        for col_idx in [1usize, 2, 3] {
            let sc = out_nan
                .unmasked_field(col_idx)
                .execute_scalar(0, &mut ctx)?;
            let mut state = AccumulatorSet::try_new(&aggs_nan[col_idx - 1..col_idx])?;
            state.merge_planned_partial(0, &sc)?;
            let sc = state.finish()?.remove(0);
            assert!(
                sc.as_primitive().typed_value::<f64>().unwrap().is_nan(),
                "expected NaN at col {col_idx} for order {vals:?}, got {sc}"
            );
        }

        // 2. skip_nans = true -> ignores NaN and returns 1.0 in both orders.
        let aggs_skip = vec![
            AggRequest::expr(
                v_expr.clone(),
                Min.bind(NumericalAggregateOpts { skip_nans: true }),
            ),
            AggRequest::expr(
                v_expr.clone(),
                Max.bind(NumericalAggregateOpts { skip_nans: true }),
            ),
            AggRequest::expr(
                v_expr,
                SumV2.bind(NumericalAggregateOpts { skip_nans: true }),
            ),
        ];
        let out_skip = eval_group_by_chunk(&batch, &[k_expr], &aggs_skip, &mut ctx)?
            .execute::<StructArray>(&mut ctx)?;
        assert_eq!(out_skip.len(), 1);
        for col_idx in [1usize, 2, 3] {
            let sc = out_skip
                .unmasked_field(col_idx)
                .execute_scalar(0, &mut ctx)?;
            let mut state = AccumulatorSet::try_new(&aggs_skip[col_idx - 1..col_idx])?;
            state.merge_planned_partial(0, &sc)?;
            let sc = state.finish()?.remove(0);
            assert_eq!(sc.as_primitive().typed_value::<f64>(), Some(1.0));
        }
    }
    Ok(())
}

#[test]
fn peeled_constant_key_hits_dict_fast_path_and_all_constant_folds_to_one_group() -> VortexResult<()>
{
    let values = VarBinViewArray::from_iter_str(["a", "b", "c"]).into_array();
    let codes = PrimitiveArray::from_iter([0u16, 2, 0, 1, 2, 0]).into_array();
    let dict = DictArray::try_new(codes, values)?.into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["url"]),
        vec![dict],
        6,
        Validity::NonNullable,
    )?
    .into_array();

    let session = VortexSession::empty();
    let mut ctx = ExecutionCtx::new(session);
    let k_const = vortex_expr::lit(1i32).bind(batch.dtype())?;
    let k_url = get_item("url", root()).bind(batch.dtype())?;
    let aggs = vec![AggRequest::row_count()];

    // GROUP BY 1, url -> 3 rows (one per distinct dict value), k0 = 1, exact counts.
    let out = eval_group_by_chunk(&batch, &[k_const.clone(), k_url], &aggs, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out.len(), 3);
    let mut pairs = Vec::new();
    for row in 0..out.len() {
        let k0 = out.unmasked_field(0).execute_scalar(row, &mut ctx)?;
        assert_eq!(k0.as_primitive().typed_value::<i32>(), Some(1));
        let k1 = out
            .unmasked_field(1)
            .execute_scalar(row, &mut ctx)?
            .as_utf8()
            .value()
            .unwrap()
            .to_string();
        let cnt = out
            .unmasked_field(2)
            .execute_scalar(row, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>()
            .unwrap();
        pairs.push((k1, cnt));
    }
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            ("a".to_string(), 3),
            ("b".to_string(), 1),
            ("c".to_string(), 2),
        ]
    );

    // All-constant keys: GROUP BY 1, 'x' -> single group with count = 6.
    let k_const2 = vortex_expr::lit("x").bind(batch.dtype())?;
    let out_all_const = eval_group_by_chunk(&batch, &[k_const, k_const2], &aggs, &mut ctx)?
        .execute::<StructArray>(&mut ctx)?;
    assert_eq!(out_all_const.len(), 1);
    assert_eq!(
        out_all_const
            .unmasked_field(0)
            .execute_scalar(0, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>(),
        Some(1)
    );
    assert_eq!(
        out_all_const
            .unmasked_field(1)
            .execute_scalar(0, &mut ctx)?
            .as_utf8()
            .value()
            .unwrap()
            .as_str(),
        "x"
    );
    assert_eq!(
        out_all_const
            .unmasked_field(2)
            .execute_scalar(0, &mut ctx)?
            .as_primitive()
            .typed_value::<u64>(),
        Some(6)
    );
    Ok(())
}

#[test]
fn sparse_views_release_unselected_strings() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let strings = VarBinViewArray::from_iter_str((0..4096).map(|i| format!("outlined string {i}")))
        .into_array()
        .slice(0..64)?;
    let batch = StructArray::try_new(
        FieldNames::from(["key"]),
        vec![strings],
        64,
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("key", root()).bind(batch.dtype())?;
    let out = eval_grouped_partials(
        &batch,
        &[key],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 64);
    assert!(out.nbytes() < 4096, "retained {} bytes", out.nbytes());
    Ok(())
}

#[test]
fn sparse_dictionary_groups_only_referenced_codes() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let values = VarBinViewArray::from_iter_str((0..4096).map(|i| format!("outlined string {i}")))
        .into_array();
    let key = DictArray::try_new(
        PrimitiveArray::from_iter([2u32, 1, 2, 1]).into_array(),
        values,
    )?
    .into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["key"]),
        vec![key],
        4,
        Validity::NonNullable,
    )?
    .into_array();
    let key = get_item("key", root()).bind(batch.dtype())?;
    let out = eval_grouped_partials(
        &batch,
        &[key],
        &[AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 2);
    assert!(out.nbytes() < 1024);
    Ok(())
}

#[test]
fn short_scattered_tuple_reduces_wide_partial_states() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let n = 8192;
    let a = VarBinViewArray::from_iter_str(["N", "R", "A"].into_iter().cycle().take(n));
    let b = VarBinViewArray::from_iter_str(["F", "O"].into_iter().cycle().take(n));
    let batch = StructArray::try_new(
        FieldNames::from(["a", "b", "price"]),
        vec![
            a.into_array(),
            b.into_array(),
            PrimitiveArray::from_iter(0..n as i32).into_array(),
        ],
        n,
        Validity::NonNullable,
    )?
    .into_array();
    let keys = ["a", "b"].map(|name| get_item(name, root()).bind(batch.dtype()).unwrap());
    let sum = AggRequest::expr(
        get_item("price", root()).bind(batch.dtype())?,
        SumV2.bind(NumericalAggregateOpts::default()),
    );
    let out = eval_grouped_partials(
        &batch,
        &keys,
        &[sum, AggRequest::row_count()],
        &mut GroupScratch::default(),
        &mut ctx,
    )?;
    assert_eq!(out.len(), 6);
    assert!(out.nbytes() < 1024);
    Ok(())
}
