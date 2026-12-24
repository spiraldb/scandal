// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! High-signal unit and differential tests for `crate::cache`.

use std::fmt;
use std::sync::Arc;
#[cfg(feature = "tokio")]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "tokio")]
use std::time::Duration;
#[cfg(feature = "tokio")]
use std::time::Instant;

use futures::future::BoxFuture;
#[cfg(feature = "tokio")]
use parking_lot::Mutex;
use roaring::RoaringTreemap;
#[cfg(feature = "tokio")]
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::arrays::{BoolArray, ListArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::{DType, DecimalDType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;

use crate::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectRevision, ObjectSpec};
use crate::kernel::{ObjectLatencyProfile, RowSet};
use crate::plan::{
    AggRequest, CompareOperator, ConstantEvidenceSource, DecodeContext, DeleteSource,
    DynamicExpressionSource, Emit, FieldPath, IoContext, IoRequest, LeafNode,
    NumericalAggregateOpts, Plan, ReadBuffers, bound, col, dynamic, dynamic_expression, eq, gt,
    lit, lt, select,
};

use super::fingerprint::is_deterministic_scalar_fn as pure;
use super::{
    AlwaysStorePolicy, CacheKey, CacheLookupCandidate, CacheNamespace, CachePolicy,
    CacheStoreCandidate, CanonicalFingerprint, CostBenefitPolicy, PlanCacheIdentity,
    ReadOnlyPolicy, SecondHitPolicy, StoreDecision, decode_aggregate_partials, decode_array,
    decode_row_set, encode_aggregate_partials, encode_array, encode_row_set,
};
#[cfg(feature = "tokio")]
use super::{CacheWritePayload, KvCache, MemoryKvCache, NullKvCache, ScanKvCache};
use crate::operator::scan::ScanRequest;

fn test_session() -> VortexSession {
    let session = VortexSession::empty();
    vortex_array::initialize(&session);
    vortex_functions::initialize(&session);
    session
}

#[derive(Debug, Default)]
struct DummyDynamicSource;

impl fmt::Display for DummyDynamicSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("dummy_dyn")
    }
}

impl DynamicExpressionSource for DummyDynamicSource {
    fn generation(&self) -> u64 {
        1
    }

    fn current(&self, scope: &DType) -> VortexResult<crate::plan::BoundExpression> {
        lit(true).bind(scope)
    }
}

#[test]
fn revision_roles_and_validator_boundaries_isolate_every_cache() -> VortexResult<()> {
    let validated = |tag, version| {
        ObjectRevision::validated(tag, version)
            .ok_or_else(|| vortex_error::vortex_err!("expected validators"))
    };
    let revisions = [
        ObjectRevision::Unversioned,
        ObjectRevision::immutable("x"),
        validated(Some("x"), None)?,
        validated(None, Some("x"))?,
        validated(Some("x"), Some("y:z"))?,
        validated(Some("x:y"), Some("z"))?,
    ];
    let scheduler = IoScheduler::new(IoLimits::default(), None);
    let mut keys = Vec::new();
    for revision in revisions {
        let identity = ObjectIdentity::named("path").with_revision(revision);
        let id = scheduler.register(ObjectSpec::new(identity.clone(), 1, None, None));
        let metadata = CanonicalFingerprint::metadata_key(&identity, "footer");
        let block = CanonicalFingerprint::block_key(&identity, Some(8192), 0, 4096);
        let plan = PlanCacheIdentity::new("vortex", identity.clone(), 0..4);
        assert_eq!(plan.has_version_token(), !keys.is_empty());
        let fingerprint = plan.fingerprint_bytes();
        for (other_id, other_metadata, other_block, other_plan) in &keys {
            assert_ne!(id, *other_id);
            assert_ne!(metadata, *other_metadata);
            assert_ne!(block, *other_block);
            assert_ne!(fingerprint, *other_plan);
        }
        keys.push((id, metadata, block, fingerprint));
    }
    Ok(())
}

#[test]
fn opaque_scope_survives_latency_overrides_and_isolates_caches() {
    let scheduler = IoScheduler::new(IoLimits::default(), None);
    let plain = ObjectIdentity::immutable("file", "v1");
    let scoped = ObjectIdentity {
        // This is exactly the shape formerly reserved for a latency override.
        scope: Arc::from(&b"0123456789abcdefSCLAT001"[..]),
        ..plain.clone()
    };
    let plain_id = scheduler.register(ObjectSpec::new(plain.clone(), 1, None, None));
    let spec = ObjectSpec::new(scoped.clone(), 1, None, None);
    let backend = ObjectLatencyProfile::nvme();
    let id = scheduler.register_with_default_latency(spec.clone(), backend);
    assert_ne!(id, plain_id);
    assert_eq!(
        scheduler.latency_profile_by_identity(&scoped),
        Some(backend)
    );

    let custom = ObjectLatencyProfile::object_store();
    assert_eq!(scheduler.register(spec.with_latency_profile(custom)), id);
    let registered = scheduler.registration(id).expect("registered object");
    assert_eq!(registered.identity, scoped);
    assert_eq!(registered.latency_profile(), custom);
    assert_eq!(scheduler.latency_profile_by_identity(&scoped), Some(custom));

    let cache = scheduler.metadata_cache();
    assert!(cache.insert(scoped.clone(), Arc::new(42_u32)).is_none());
    assert!(cache.get::<u32>(&plain).is_none());
    assert_eq!(cache.get::<u32>(&registered.identity).as_deref(), Some(&42));
    assert_ne!(
        CanonicalFingerprint::metadata_key(&plain, "footer"),
        CanonicalFingerprint::metadata_key(&scoped, "footer")
    );
    assert_ne!(
        CanonicalFingerprint::block_key(&plain, Some(8192), 0, 4096),
        CanonicalFingerprint::block_key(&scoped, Some(8192), 0, 4096)
    );
    assert_ne!(
        PlanCacheIdentity::new("vortex", plain, 0..10).fingerprint_bytes(),
        PlanCacheIdentity::new("vortex", scoped, 0..10).fingerprint_bytes()
    );
}

#[test]
fn canonical_fingerprinting_commutativity_types_versions_and_dynamic_rejection() -> VortexResult<()>
{
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b", "c"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::Nullable),
                DType::Utf8(Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let obj_v1 = ObjectIdentity::immutable("s3://bucket/table/part-0.vortex", "etag-v1");
    let obj_v2 = ObjectIdentity::immutable("s3://bucket/table/part-0.vortex", "etag-v2");

    let plan_v1 = PlanCacheIdentity::new("vortex", obj_v1, 0..10_000);
    let plan_v2 = PlanCacheIdentity::new("vortex", obj_v2, 0..10_000);
    assert!(plan_v1.has_version_token());
    assert_ne!(plan_v1.fingerprint_bytes(), plan_v2.fingerprint_bytes());

    // 1. Commutativity of `a AND b == b AND a` both as slice order and nested `Boolean::And`.
    let pred_a = gt(col("a"), lit(10_i32)).bind(&root_dt)?;
    let pred_b = lt(col("b"), lit(500_i64)).bind(&root_dt)?;
    let pred_c = eq(col("c"), lit("urgent")).bind(&root_dt)?;
    let emit_proj = Emit::project_fields(&root_dt, ["a", "c"])?;
    let nested_and = bound::and(pred_b.clone(), bound::and(pred_c.clone(), pred_a.clone()));
    let request = ScanRequest::new(Some(nested_and), emit_proj.clone());
    let k_nested = CanonicalFingerprint::scan_result_key(&plan_v1, &request, &root_dt)
        .expect("nested AND scan_result_key");
    let advisory = ScanRequest::new_with_advisory_filter(
        Some(bound::and(pred_a.clone(), pred_b.clone())),
        Some(pred_c.clone()),
        emit_proj.clone(),
        &test_session(),
    );
    assert!(CanonicalFingerprint::scan_result_key(&plan_v1, &advisory, &root_dt).is_none());
    let residual = |filters: &[crate::plan::BoundExpression]| {
        CanonicalFingerprint::residual_result_key(
            &plan_v1,
            filters.iter(),
            &request.program,
            &root_dt,
        )
        .expect("static residual key")
    };
    let k_abc = residual(&[pred_a.clone(), pred_b.clone(), pred_c.clone()]);
    let k_cba = residual(&[pred_c.clone(), pred_b.clone(), pred_a.clone()]);
    assert_ne!(k_nested, residual(&[pred_a.clone(), pred_b.clone()]));
    assert_eq!(k_abc.namespace, CacheNamespace::ScanResult);
    assert_eq!(k_abc, k_cba);
    assert_eq!(k_abc, k_nested);
    assert_eq!(k_abc.to_hex_string().len(), 66);

    // Commutative OR inside a single conjunct key: `a > 10 OR c = 'urgent'` == `c = 'urgent' OR a > 10`.
    let or_1 = bound::or(pred_a.clone(), pred_c.clone());
    let or_2 = bound::or(pred_c, pred_a.clone());
    assert_eq!(
        CanonicalFingerprint::conjunct_key(&plan_v1, &or_1, &root_dt),
        CanonicalFingerprint::conjunct_key(&plan_v1, &or_2, &root_dt)
    );

    // 2. Different literal types (`i32(42)` vs `i64(42)`) and `-0.0` vs `+0.0` MUST produce distinct keys!
    let proj_lit_i32 = ScanRequest::new(None, Emit::Project(lit(42_i32).bind(&root_dt)?));
    let proj_lit_i64 = ScanRequest::new(None, Emit::Project(lit(42_i64).bind(&root_dt)?));
    assert_ne!(
        CanonicalFingerprint::scan_result_key(&plan_v1, &proj_lit_i32, &root_dt),
        CanonicalFingerprint::scan_result_key(&plan_v1, &proj_lit_i64, &root_dt),
        "i32(42) and i64(42) literals must never collide"
    );

    let proj_neg_zero = ScanRequest::new(None, Emit::Project(lit(-0.0_f64).bind(&root_dt)?));
    let proj_pos_zero = ScanRequest::new(None, Emit::Project(lit(0.0_f64).bind(&root_dt)?));
    assert_ne!(
        CanonicalFingerprint::scan_result_key(&plan_v1, &proj_neg_zero, &root_dt),
        CanonicalFingerprint::scan_result_key(&plan_v1, &proj_pos_zero, &root_dt),
        "-0.0 and +0.0 literals must have distinct IEEE-754 bit fingerprints"
    );

    // 3. Version change and delete-digest change produce distinct keys.
    let k_v2 = CanonicalFingerprint::scan_result_key(&plan_v2, &request, &root_dt).expect("v2 key");
    assert_ne!(k_abc, k_v2);

    let del_rs_1 = RowSet::from_indices(vec![5, 19, 42]).unwrap();
    let del_rs_2 = RowSet::from_ranges([5..6, 19..20, 42..43]);
    assert_eq!(
        CanonicalFingerprint::delete_rowset_digest(&del_rs_1, false),
        CanonicalFingerprint::delete_rowset_digest(&del_rs_2, false),
        "equivalent RowSet representations must produce identical delete digest"
    );
    assert_ne!(
        CanonicalFingerprint::delete_rowset_digest(&del_rs_1, false),
        CanonicalFingerprint::delete_rowset_digest(&del_rs_1, true),
        "excluded delete mask vs included keep mask must never collide"
    );
    let plan_with_del = plan_v1
        .clone()
        .with_delete_digest(CanonicalFingerprint::delete_rowset_digest(&del_rs_1, false));
    assert_ne!(
        CanonicalFingerprint::conjunct_key(&plan_v1, &pred_a, &root_dt),
        CanonicalFingerprint::conjunct_key(&plan_with_del, &pred_a, &root_dt)
    );

    // An unbound request cannot infer placement from a plan identity, even
    // when the delete source exposes its own digest.
    for digest in [None, Some([0xAB; 32])] {
        let pending = request
            .clone()
            .with_deletes(Arc::new(StubDeletes { digest }));
        assert!(CanonicalFingerprint::scan_result_key(&plan_v1, &pending, &root_dt).is_none());
    }
    let bound = CanonicalFingerprint::scan_result_key(&plan_with_del, &request, &root_dt)
        .expect("bound deletes belong to the plan identity");
    assert_ne!(bound, k_abc);

    // 4. Aggregate emit routes to `CacheNamespace::AggregatePartial`.
    let sum_req = AggRequest::column(
        &root_dt,
        &FieldPath::from_name("b"),
        SumV2.bind(NumericalAggregateOpts::default()),
    )?;
    let agg_key = CanonicalFingerprint::scan_result_key(
        &plan_v1,
        &ScanRequest::new(
            Some(pred_a.clone()),
            Emit::scalar_aggregate(vec![AggRequest::row_count(), sum_req]),
        ),
        &root_dt,
    )
    .expect("agg key");
    assert_eq!(agg_key.namespace, CacheNamespace::AggregatePartial);

    let fp = AggRequest::expr(
        lit(0.1_f64).bind(&root_dt)?,
        SumV2.bind(NumericalAggregateOpts::default()),
    );
    let strict = ScanRequest::new(None, Emit::scalar_aggregate(vec![fp]));
    let loose = strict
        .clone()
        .with_reorderable_aggregates(AggRequest::is_floating_sum);
    let key = |request: &ScanRequest| {
        CanonicalFingerprint::scan_result_key(&plan_v1, request, &root_dt)
            .expect("cacheable reduction")
    };
    assert_ne!(key(&strict), key(&loose));
    assert_eq!(
        key(&strict),
        key(&loose.with_reorderable_aggregates(|_| false))
    );

    // 5. Dynamic expressions (`DynamicExpression` and `DynamicComparison`) MUST return `false` / `None`.
    let dyn_expr = dynamic_expression(
        Arc::new(DummyDynamicSource) as Arc<dyn DynamicExpressionSource>,
        [col("a")],
    )
    .bind(&root_dt)?;
    let dyn_cmp = dynamic(
        CompareOperator::Lt,
        || Some(100_i32.into()),
        DType::Primitive(PType::I32, Nullability::NonNullable),
        true,
        col("a"),
    )
    .bind(&root_dt)?;

    assert!(CanonicalFingerprint::conjunct_key(&plan_v1, &dyn_expr, &root_dt).is_none());
    assert!(CanonicalFingerprint::conjunct_key(&plan_v1, &dyn_cmp, &root_dt).is_none());
    let filtered = ScanRequest::new(Some(bound::and(pred_a, dyn_expr)), emit_proj);
    let projected = ScanRequest::new(None, Emit::Project(dyn_cmp));
    for request in [filtered, projected] {
        assert!(CanonicalFingerprint::scan_result_key(&plan_v1, &request, &root_dt).is_none());
    }
    Ok(())
}

#[test]
fn codec_roundtrips_row_set_arrays_aggregate_partials_and_rejects_corruption() -> VortexResult<()> {
    let session = test_session();
    let mut ctx = session.create_execution_ctx();

    // 1. RowSet roundtrips: Empty, SingleRange, multi-run (<= 64), and checkerboard Roaring (> 64 runs + > 2^32).
    let mut checkerboard = RoaringTreemap::new();
    for i in (0..2_000u64).step_by(2) {
        checkerboard.insert(i);
    }
    checkerboard.insert((1u64 << 33) + 77);

    let row_sets = [
        RowSet::empty(),
        RowSet::from_range(100..9_500),
        RowSet::from_ranges([0..10, 25..40, 100..101, 5_000..6_000]),
        RowSet::from_roaring(checkerboard).unwrap(),
    ];
    for rs in &row_sets {
        let encoded = encode_row_set(rs)?;
        let decoded = decode_row_set(encoded.as_slice())?;
        assert_eq!(&decoded, rs);
    }

    // 2. ArrayRef roundtrips: Int32, Float64 with `-0.0` & `NaN`, Utf8, Nullable Struct, List, and lazy ScalarFn!
    let i32_arr =
        PrimitiveArray::from_option_iter([Some(-10_i32), None, Some(0), Some(999)]).into_array();
    let rt_i32 = decode_array(encode_array(&i32_arr, &session)?, i32_arr.dtype(), &session)?;
    assert_eq!(rt_i32.len(), 4);
    for idx in 0..4 {
        assert_eq!(
            rt_i32.execute_scalar(idx, &mut ctx)?,
            i32_arr.execute_scalar(idx, &mut ctx)?
        );
    }

    let f64_vals = [-0.0_f64, 0.0_f64, f64::NAN, f64::INFINITY, -42.5];
    let f64_arr = PrimitiveArray::from_iter(f64_vals).into_array();
    let rt_f64 = decode_array(encode_array(&f64_arr, &session)?, f64_arr.dtype(), &session)?
        .execute::<PrimitiveArray>(&mut ctx)?;
    for (got, expected) in rt_f64.as_slice::<f64>().iter().zip(f64_vals.iter()) {
        if expected.is_nan() {
            assert!(got.is_nan());
        } else {
            assert_eq!(got.to_bits(), expected.to_bits());
        }
    }

    let utf8_dt = DType::Utf8(Nullability::Nullable);
    let utf8_arr = VarBinViewArray::from_iter(
        [
            Some("short"),
            None,
            Some("a-much-longer-non-inlined-german-string-view-value-123456"),
        ],
        utf8_dt.clone(),
    )
    .into_array();
    let rt_utf8 = decode_array(encode_array(&utf8_arr, &session)?, &utf8_dt, &session)?;
    for idx in 0..3 {
        assert_eq!(
            rt_utf8.execute_scalar(idx, &mut ctx)?,
            utf8_arr.execute_scalar(idx, &mut ctx)?
        );
    }

    // Nullable Struct + List + lazy projected `Select` array (exercises `RecursiveCanonical` fallback).
    let list_elems = PrimitiveArray::from_iter([1_i64, 2, 3, 4, 5]).into_array();
    let list_offsets = PrimitiveArray::from_iter([0_u32, 2, 2, 5]).into_array();
    let list_arr =
        ListArray::try_new(list_elems, list_offsets, Validity::NonNullable, &mut ctx)?.into_array();
    let struct_validity = Validity::Array(BoolArray::from_iter([true, false, true]).into_array());
    let struct_arr = StructArray::try_new(
        FieldNames::from(["s", "items"]),
        vec![utf8_arr.clone(), list_arr],
        3,
        struct_validity,
    )?
    .into_array();

    let rt_struct = decode_array(
        encode_array(&struct_arr, &session)?,
        struct_arr.dtype(),
        &session,
    )?;
    assert_eq!(rt_struct.len(), 3);
    assert!(rt_struct.execute_scalar(1, &mut ctx)?.is_null());
    assert_eq!(
        rt_struct.execute_scalar(0, &mut ctx)?,
        struct_arr.execute_scalar(0, &mut ctx)?
    );
    assert_eq!(
        rt_struct.execute_scalar(2, &mut ctx)?,
        struct_arr.execute_scalar(2, &mut ctx)?
    );

    // Lazy ScalarFnArray (from `apply_bound`) must also encode & decode cleanly.
    let sel_expr = select(["items"], crate::plan::root()).bind(struct_arr.dtype())?;
    let lazy_arr = crate::plan::ArrayExprExt::apply_bound(struct_arr, &sel_expr)?;
    let rt_lazy = decode_array(
        encode_array(&lazy_arr, &session)?,
        lazy_arr.dtype(),
        &session,
    )?;
    let expected_lazy = lazy_arr.execute::<Canonical>(&mut ctx)?.into_array();
    assert_eq!(
        rt_lazy.execute_scalar(2, &mut ctx)?,
        expected_lazy.execute_scalar(2, &mut ctx)?
    );

    // 3. AggregatePartials roundtrip: mixed `None`, `Some(null)`, `Decimal`, `-0.0`, `NaN`, `Utf8`, `Struct`.
    let dec_dt = DecimalDType::new(18, 4);
    let struct_partial_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["sum", "is_empty"]),
            vec![
                DType::Primitive(PType::I64, Nullability::Nullable),
                DType::Bool(Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let partials: Vec<Option<Scalar>> = vec![
        Some(Scalar::primitive(42_u64, Nullability::NonNullable)),
        None,
        Some(Scalar::null(DType::Primitive(
            PType::I64,
            Nullability::Nullable,
        ))),
        Some(Scalar::decimal(
            DecimalValue::I128(-987_654_321),
            dec_dt,
            Nullability::Nullable,
        )),
        Some(Scalar::primitive(-0.0_f64, Nullability::Nullable)),
        Some(Scalar::primitive(f64::NAN, Nullability::Nullable)),
        Some(Scalar::utf8("max_str_value", Nullability::Nullable)),
        Some(Scalar::struct_(
            struct_partial_dt.clone(),
            vec![
                Scalar::primitive(12_345_i64, Nullability::Nullable),
                Scalar::bool(false, Nullability::NonNullable),
            ],
        )),
    ];
    let expected_dtypes = vec![
        DType::Primitive(PType::U64, Nullability::NonNullable),
        DType::Primitive(PType::I64, Nullability::Nullable),
        DType::Primitive(PType::I64, Nullability::Nullable),
        DType::Decimal(dec_dt, Nullability::Nullable),
        DType::Primitive(PType::F64, Nullability::Nullable),
        DType::Primitive(PType::F64, Nullability::Nullable),
        DType::Utf8(Nullability::Nullable),
        struct_partial_dt,
    ];

    let enc_partials = encode_aggregate_partials(&partials, &session)?;
    let dec_partials = decode_aggregate_partials(enc_partials.clone(), &expected_dtypes, &session)?;
    assert_eq!(dec_partials.len(), partials.len());
    assert_eq!(dec_partials[0], partials[0]);
    assert_eq!(dec_partials[1], None);
    assert!(dec_partials[2].as_ref().is_some_and(Scalar::is_null));
    assert_eq!(dec_partials[3], partials[3]);
    let neg_zero_bits = dec_partials[4]
        .as_ref()
        .and_then(|s| s.as_primitive_opt())
        .and_then(|p| p.as_::<f64>());
    assert_eq!(neg_zero_bits.map(f64::to_bits), Some((-0.0_f64).to_bits()));
    let nan_val = dec_partials[5]
        .as_ref()
        .and_then(|s| s.as_primitive_opt())
        .and_then(|p| p.as_::<f64>());
    assert!(nan_val.is_some_and(f64::is_nan));
    assert_eq!(dec_partials[6], partials[6]);
    assert_eq!(dec_partials[7], partials[7]);

    // 4. Corrupt / wrong-kind / truncated bytes return clean `Err` without panicking.
    assert!(decode_row_set(b"").is_err());
    assert!(decode_row_set(b"BAD!01").is_err());
    assert!(decode_row_set(b"SCKV\x02\x01\x00").is_err());
    assert!(decode_row_set(enc_partials.as_slice()).is_err());
    assert!(
        decode_array(
            ByteBuffer::copy_from(b"SCKV\x01\x02\xff"),
            &utf8_dt,
            &session
        )
        .is_err()
    );
    assert!(decode_aggregate_partials(enc_partials, &expected_dtypes[..2], &session).is_err());
    Ok(())
}

#[test]
fn policies_cost_benefit_second_hit_always_store_and_read_only() {
    let key_for = |i: u64, ns: CacheNamespace| -> CacheKey {
        let mut h = blake3::Hasher::new();
        h.update(&i.to_le_bytes());
        CacheKey::new(ns, *h.finalize().as_bytes())
    };

    let policy = CostBenefitPolicy::new().with_default_ttl_secs(Some(300));
    let s3_rtt = 30_000_000; // 30 ms
    let nvme_rtt = 50_000; // 50 us (< 1 ms default threshold)

    // Lookup boundaries: requires version token and >= 1ms RTT.
    assert!(policy.should_lookup(&CacheLookupCandidate {
        namespace: CacheNamespace::ScanResult,
        object_rtt_ns: s3_rtt,
        row_count: 100_000,
        has_version_token: true,
    }));
    assert!(!policy.should_lookup(&CacheLookupCandidate {
        namespace: CacheNamespace::ScanResult,
        object_rtt_ns: nvme_rtt,
        row_count: 100_000,
        has_version_token: true,
    }));
    assert!(!policy.should_lookup(&CacheLookupCandidate {
        namespace: CacheNamespace::Metadata,
        object_rtt_ns: s3_rtt,
        row_count: 100_000,
        has_version_token: false,
    }));

    let base_cand = CacheStoreCandidate {
        namespace: CacheNamespace::ScanResult,
        key: key_for(1, CacheNamespace::ScanResult),
        object_rtt_ns: s3_rtt,
        storage_bytes_read: 64 * 1024,
        rows_scanned: 10_000,
        rows_output: 1_000, // 10x reduction >= 4x
        estimated_bytes: 64 * 1024,
        has_version_token: true,
    };
    assert_eq!(
        policy.should_store(&base_cand),
        StoreDecision::Store {
            ttl_secs: Some(300),
            priority: 1,
        }
    );

    // Unselective ScanResult (1.25x row reduction and < 2x byte reduction) -> Skip!
    let unselective = CacheStoreCandidate {
        rows_output: 8_000,
        storage_bytes_read: 80 * 1024,
        estimated_bytes: 64 * 1024,
        ..base_cand
    };
    assert_eq!(policy.should_store(&unselective), StoreDecision::Skip);

    // Unselective rows BUT >= 2x byte reduction (e.g. wide column pruning / projection) -> Store!
    let wide_pruned = CacheStoreCandidate {
        rows_output: 10_000,
        storage_bytes_read: 512 * 1024,
        estimated_bytes: 128 * 1024,
        ..base_cand
    };
    assert!(policy.should_store(&wide_pruned).is_store());

    // Oversized (> 4 MiB) -> Skip even for AggregatePartial.
    let oversized = CacheStoreCandidate {
        namespace: CacheNamespace::AggregatePartial,
        estimated_bytes: 5 * 1024 * 1024,
        ..base_cand
    };
    assert_eq!(policy.should_store(&oversized), StoreDecision::Skip);

    // PredicateBitmap & AggregatePartial always admit when version, RTT, and size pass.
    let agg_cand = CacheStoreCandidate {
        namespace: CacheNamespace::AggregatePartial,
        rows_output: 10_000,
        estimated_bytes: 128,
        ..base_cand
    };
    assert_eq!(
        policy.should_store(&agg_cand),
        StoreDecision::Store {
            ttl_secs: Some(300),
            priority: 2,
        }
    );

    // SecondHitPolicy: skips 1st sight, admits 2nd sight, and auto-clears above 50% fill without saturating!
    let second_hit = SecondHitPolicy::with_expected_keys(AlwaysStorePolicy::new(), 64); // 256 bits
    assert_eq!(second_hit.total_bits(), 256);

    let k_hot = key_for(999_999, CacheNamespace::PredicateBitmap);
    let mut cand_hot = CacheStoreCandidate {
        namespace: CacheNamespace::PredicateBitmap,
        key: k_hot,
        estimated_bytes: 256,
        ..base_cand
    };
    assert_eq!(second_hit.should_store(&cand_hot), StoreDecision::Skip);
    assert!(second_hit.should_store(&cand_hot).is_store());

    // Flood 500 distinct one-hit-wonder keys through the 256-bit filter: fill must reset when > 128 bits
    // so new unique keys continue to be rejected on 1st sight rather than 100% false-positive admitting!
    let mut first_sight_skips = 0usize;
    for i in 1..=500u64 {
        cand_hot.key = key_for(i * 7_919, CacheNamespace::PredicateBitmap);
        if second_hit.should_store(&cand_hot) == StoreDecision::Skip {
            first_sight_skips += 1;
        }
        assert!(
            second_hit.bits_set() <= second_hit.total_bits() / 2 + 2,
            "SecondHitPolicy Bloom filter must auto-clear past 50% occupancy"
        );
    }
    assert!(
        first_sight_skips > 400,
        "expected >80% of 1st-sight keys to be skipped even across auto-clears, got {first_sight_skips}/500"
    );

    // ReadOnlyPolicy: allows lookup, never stores.
    let ro = ReadOnlyPolicy::new().with_min_rtt_ns(1_000_000);
    assert!(ro.should_lookup(&CacheLookupCandidate {
        namespace: CacheNamespace::Metadata,
        object_rtt_ns: s3_rtt,
        row_count: 10,
        has_version_token: true,
    }));
    assert_eq!(ro.should_store(&agg_cand), StoreDecision::Skip);
}

#[cfg(feature = "tokio")]
#[derive(Debug)]
struct SlowMockKvCache {
    get_calls: AtomicUsize,
    put_calls: AtomicUsize,
    put_delay: Duration,
    get_delay: Duration,
    fail_gets: bool,
    store: Mutex<FxHashMap<CacheKey, ByteBuffer>>,
}

#[cfg(feature = "tokio")]
impl SlowMockKvCache {
    fn new(get_delay: Duration, put_delay: Duration) -> Self {
        Self {
            get_calls: AtomicUsize::new(0),
            put_calls: AtomicUsize::new(0),
            put_delay,
            get_delay,
            fail_gets: false,
            store: Mutex::new(FxHashMap::default()),
        }
    }
}

#[cfg(feature = "tokio")]
impl KvCache for SlowMockKvCache {
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        Box::pin(async move {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
            if !self.get_delay.is_zero() {
                async_delay(self.get_delay).await;
            }
            if self.fail_gets {
                vortex_bail!("simulated backend outage");
            }
            Ok(self.store.lock().get(&key).cloned())
        })
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        _ttl_secs: Option<u64>,
        _priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        Box::pin(async move {
            self.put_calls.fetch_add(1, Ordering::SeqCst);
            if !self.put_delay.is_zero() {
                async_delay(self.put_delay).await;
            }
            self.store.lock().insert(key, value);
            Ok(())
        })
    }

    fn name(&self) -> &'static str {
        "slow_mock_kv"
    }
}

#[cfg(feature = "tokio")]
async fn async_delay(duration: Duration) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        std::thread::sleep(duration);
        let _ = tx.send(());
    });
    let _ = rx.await;
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn out_of_band_writer_never_blocks_readers_and_drops_cleanly_when_full() -> VortexResult<()> {
    let backend = Arc::new(SlowMockKvCache::new(
        Duration::ZERO,
        Duration::from_millis(100),
    ));
    let cache = ScanKvCache::new(Arc::clone(&backend) as Arc<dyn KvCache>)
        .with_policy(Arc::new(
            AlwaysStorePolicy::new().with_require_version_token(false),
        ))
        .with_write_queue_limits(2, 1024 * 1024);

    let bg = cache.spawn_background_writer_with_concurrency(&tokio::runtime::Handle::current(), 1);

    let make_cand = |seed: u8| -> CacheStoreCandidate {
        CacheStoreCandidate {
            namespace: CacheNamespace::PredicateBitmap,
            key: CacheKey::new(CacheNamespace::PredicateBitmap, [seed; 32]),
            object_rtt_ns: 30_000_000,
            storage_bytes_read: 4096,
            rows_scanned: 1000,
            rows_output: 50,
            estimated_bytes: 64,
            has_version_token: false,
        }
    };

    // Enqueue 8 jobs rapidly while the 1-worker background writer sleeps 100ms per `put`:
    // ALL 8 `maybe_enqueue_write` calls together MUST return in under 20ms without waiting for backend service,
    // and excess jobs beyond queue capacity (2) MUST be dropped cleanly (`writes_dropped_full > 0`).
    let t0 = Instant::now();
    let mut accepted = 0usize;
    for i in 0..8u8 {
        let ok = cache.maybe_enqueue_write(&make_cand(i), || {
            CacheWritePayload::RowSet(RowSet::from_range(0..u64::from(i) + 1))
        });
        if ok {
            accepted += 1;
        }
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(20),
        "maybe_enqueue_write blocked for {elapsed:?} despite out-of-band queue!"
    );
    assert!((2..8).contains(&accepted));
    assert!(cache.stats().writes_dropped_full > 0);

    // Close sink and await clean background drain.
    cache.write_sink().close();
    bg.await
        .map_err(|e| vortex_error::vortex_err!("join: {e}"))?;

    let st = cache.stats();
    assert_eq!(st.writes_admitted, 8);
    assert_eq!(
        st.writes_completed + st.writes_dropped_full,
        8,
        "every admitted write must either complete or be counted in writes_dropped_full"
    );
    assert!(st.bytes_written > 0);

    // Verify deterministic `drain_writes_for_test` with `MemoryKvCache`.
    let mem_backend = Arc::new(MemoryKvCache::new(1024 * 1024));
    let mem_cache = ScanKvCache::new(Arc::clone(&mem_backend) as Arc<dyn KvCache>).with_policy(
        Arc::new(AlwaysStorePolicy::new().with_require_version_token(false)),
    );
    let cand = make_cand(42);
    assert!(mem_cache.maybe_enqueue_write(&cand, || {
        CacheWritePayload::RowSet(RowSet::from_range(10..50))
    }));
    mem_cache.drain_writes_for_test().await;
    let raw = mem_cache
        .get_single_flight(cand.key)
        .await
        .expect("cached bitmap");
    assert_eq!(decode_row_set(raw.as_slice())?, RowSet::from_range(10..50));
    assert!(mem_backend.resident_bytes() > 0);

    // NullKvCache always misses cleanly.
    let null_cache = ScanKvCache::new(Arc::new(NullKvCache));
    assert!(null_cache.get_single_flight(cand.key).await.is_none());
    Ok(())
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_flight_deduplicates_concurrent_gets_and_degrades_errors_cleanly() {
    let backend = Arc::new(SlowMockKvCache::new(
        Duration::from_millis(40),
        Duration::ZERO,
    ));
    let key = CacheKey::new(CacheNamespace::Metadata, [7u8; 32]);
    let expected = ByteBuffer::copy_from(b"footer-payload-bytes");
    backend.store.lock().insert(key, expected.clone());

    let cache = Arc::new(ScanKvCache::new(Arc::clone(&backend) as Arc<dyn KvCache>));
    let barrier = Arc::new(tokio::sync::Barrier::new(8));

    let mut handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let c = Arc::clone(&cache);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            c.get_single_flight(key).await
        }));
    }

    for h in handles {
        let res = h.await.expect("task join");
        assert_eq!(res, Some(expected.clone()));
    }

    assert_eq!(
        backend.get_calls.load(Ordering::SeqCst),
        1,
        "8 concurrent get_single_flight calls for the same key must hit backend.get() ONCE"
    );
    let st = cache.stats();
    assert_eq!(st.lookups, 8);
    assert_eq!(st.hits, 8);
    assert_eq!(st.single_flight_coalesced, 7);

    // Subsequent non-overlapping lookup MUST NOT stay permanently pinned in `FlightTable`
    // (it must consult `backend.get()` again so backend TTL/eviction is respected!).
    let second = cache.get_single_flight(key).await;
    assert_eq!(second, Some(expected));
    assert_eq!(backend.get_calls.load(Ordering::SeqCst), 2);

    // Backend failure degrades to `None` + increments `stats.errors`.
    let failing = Arc::new(SlowMockKvCache {
        get_calls: AtomicUsize::new(0),
        put_calls: AtomicUsize::new(0),
        put_delay: Duration::ZERO,
        get_delay: Duration::from_millis(20),
        fail_gets: true,
        store: Mutex::new(FxHashMap::default()),
    });
    let err_cache = ScanKvCache::new(failing);
    assert_eq!(err_cache.get_single_flight(key).await, None);
    assert_eq!(err_cache.stats().errors, 1);
    assert_eq!(err_cache.stats().misses, 1);
}

#[derive(Debug)]
struct IdentLeaf {
    dt: DType,
    id: Option<PlanCacheIdentity>,
}

impl LeafNode for IdentLeaf {
    fn row_count(&self) -> u64 {
        100
    }

    fn dtype(&self) -> &DType {
        &self.dt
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
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("stub")
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        self.id.clone()
    }
}

#[derive(Debug)]
struct StubDeletes {
    digest: Option<[u8; 32]>,
}

impl DeleteSource for StubDeletes {
    fn fetch_deleted(
        &self,
        _surviving: &RowSet,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        Box::pin(async { Ok(RowSet::empty()) })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        self.digest
    }
}

#[test]
fn plan_cache_identity_propagates_through_indexed_and_fails_closed_on_deleted() {
    let dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let base_id = PlanCacheIdentity::new(
        "parquet",
        ObjectIdentity::immutable("s3://b/f.parquet", "v1"),
        0..100,
    );
    let leaf_plan = Arc::new(Plan::Leaf(Arc::new(IdentLeaf {
        dt,
        id: Some(base_id.clone()),
    })));
    assert_eq!(leaf_plan.cache_identity(), Some(base_id.clone()));

    let indexed = ConstantEvidenceSource::wrap(Arc::clone(&leaf_plan), []);
    assert_eq!(indexed.cache_identity(), Some(base_id.clone()));

    // Deleted with `cache_digest() == None` MUST fail closed (`None`)!
    let deleted_opaque = Plan::deleted(
        Arc::clone(&leaf_plan),
        Arc::new(StubDeletes { digest: None }),
    );
    assert!(deleted_opaque.cache_identity().is_none());

    // Deleted with explicit `cache_digest` combines cleanly and alters fingerprint.
    let deleted_known = Plan::deleted(
        leaf_plan,
        Arc::new(StubDeletes {
            digest: Some([0xAB; 32]),
        }),
    );
    let combined = deleted_known.cache_identity().expect("combined identity");
    assert_eq!(combined.delete_digest, Some([0xAB; 32]));
    assert_ne!(combined.fingerprint_bytes(), base_id.fingerprint_bytes());
}

/// Upgrading Vortex can change evaluated values and add scalar functions. This fails until
/// someone reviews new functions for determinism, updates `EVAL_SEMANTICS_VORTEX_REV`, and bumps
/// `EVAL_SEMANTICS_EPOCH` if any evaluated value can differ.
#[test]
fn eval_semantics_epoch_is_reviewed_for_the_pinned_vortex_revision() {
    let manifest = include_str!("../../../../Cargo.toml");
    let pinned = manifest
        .lines()
        .find(|line| line.trim_start().starts_with("vortex-array ="))
        .and_then(|line| line.split("rev = \"").nth(1))
        .and_then(|rest| rest.split('"').next())
        .expect("workspace pins vortex-array by rev");
    assert_eq!(
        pinned,
        super::fingerprint::EVAL_SEMANTICS_VORTEX_REV,
        "Vortex revision changed: review new scalar functions for determinism, update \
         EVAL_SEMANTICS_VORTEX_REV and bump EVAL_SEMANTICS_EPOCH if evaluation can differ"
    );
}

#[test]
fn only_pure_vortex_builtins_are_deterministic() {
    for id in [
        "vortex.compare",
        "vortex.like",
        "vortex.cast",
        "vortex.list.contains",
    ] {
        assert!(pure(id), "{id}");
    }
    for id in [
        "vortex.row_idx",
        "vortex.row_count",
        "vortex.plan.take",
        "vortex.dynamic",
        "vortex.dynamic_expression",
        "vortex.datafusion.residual_predicate",
        "vortex.test.counter",
        "host.coalesce_zero_eq",
        "spiral.blob_read",
        "vortexish.compare",
    ] {
        assert!(!pure(id), "{id}");
    }
}
