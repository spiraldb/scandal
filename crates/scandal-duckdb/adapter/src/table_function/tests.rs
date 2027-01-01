// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use super::{Cardinality, ColumnFacts, cardinality};
use prost::Message;
use scandal::condition::membership::integer_in_list;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::dtype::StructFields;
use vortex::error::VortexResult;
use vortex::error::vortex_err;
use vortex::expr::col;
use vortex::expr::gt;
use vortex::expr::lit;
use vortex::expr::pack;
use vortex::expr::proto::ExprSerializeProtoExt;
use vortex::expr::root;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::operators::{CompareMode, FloatOrder};

use super::reduction::{Measure, Reduction};
use crate::projection::extract_schema_from_dtype;

use super::BindState;
use super::extract::Extract;
use super::serde::SerializedBindState;
use super::serde::deserialize;
use super::serde::serialize;

#[test]
fn pushed_sum_requires_the_original_physical_schema() -> VortexResult<()> {
    let bind = |names: [&str; 2], ptype: PType| -> VortexResult<BindState> {
        let fields = StructFields::from_iter(
            names.map(|name| (name, DType::Primitive(ptype, Nullability::Nullable))),
        );
        let mut bind = BindState::empty();
        bind.dtype = DType::Struct(fields, Nullability::NonNullable);
        bind.columns = extract_schema_from_dtype(&bind.dtype)?;
        Ok(bind)
    };

    for (original, replacement) in [(PType::I64, PType::F64), (PType::F64, PType::I64)] {
        let mut source = bind(["a", "b"], original)?;
        let sum = Measure {
            kind: "sum".into(),
            column: Some(0),
            expr: None,
        };
        assert!(Reduction::new(&source, vec![], vec![sum], None)?.bind(&mut source)?);
        let bytes = serialize(&source)?;
        deserialize(&mut bind(["a", "b"], original)?, &bytes, &[])?;

        // Each replacement independently supports SUM at ordinal zero.
        // Neither preserves the original aggregate's binding.
        for mut changed in [bind(["a", "b"], replacement)?, bind(["b", "a"], original)?] {
            assert!(deserialize(&mut changed, &bytes, &[]).is_err());
            assert!(changed.aggregates().is_empty());
        }
        let mut legacy = SerializedBindState::decode(bytes.as_slice())
            .map_err(|e| vortex_err!("failed to decode test bind state: {e}"))?;
        legacy.reduction.as_mut().unwrap().schema = None;
        let mut same = bind(["a", "b"], original)?;
        assert!(deserialize(&mut same, &legacy.encode_to_vec(), &[]).is_err());
    }
    Ok(())
}

#[test]
fn test_bind_state_clone_preserves_filters_and_mode() -> VortexResult<()> {
    let mut state = BindState::empty();
    state.filters.required = vec![gt(col("a"), lit(10i32))];
    state.filters.advisory = vec![gt(col("a"), lit(20i32))];
    state.extension_mode = Some(4);

    let cloned = state.clone();
    assert_eq!(cloned.filters.required, state.filters.required);
    assert_eq!(cloned.filters.advisory, state.filters.advisory);
    assert_eq!(cloned.extension_mode, Some(4));

    let bytes = serialize(&state)?;
    let mut decoded = BindState::empty();
    decoded.extension_mode = None;
    deserialize(&mut decoded, &bytes, &[])?;
    assert_eq!(decoded.extension_mode, Some(4));
    assert_eq!(decoded.filters.required, state.filters.required);
    assert_eq!(decoded.filters.advisory, state.filters.advisory);
    Ok(())
}

#[test]
fn join_search_reuses_long_membership_until_filters_change() -> VortexResult<()> {
    let ty = DType::Primitive(PType::I32, Nullability::NonNullable);
    let mut state = BindState::empty();
    state.dtype = DType::Struct(
        StructFields::from_iter([("a", ty.clone())]),
        Nullability::NonNullable,
    );
    state.first_cardinality = Cardinality::Exact(200_000);
    let facts = |_| {
        ColumnFacts::from_zones(
            &ty,
            Some(0),
            [Some((Scalar::from(0i32), Scalar::from(199_999i32)))],
        )
    };
    state.required_mut().push(integer_in_list(
        col("a"),
        (0..100_000).map(|i| i * 2).collect(),
        CompareMode::new(FloatOrder::Canonical),
    )?);
    assert_eq!(cardinality(&state, 1, facts).rows(), 100_000);
    assert_eq!(
        cardinality(&state.clone(), 1, |_| unreachable!()).rows(),
        100_000
    );
    assert_eq!(cardinality(&state, 2, facts).rows(), 200_000);
    state.required_mut().push(gt(col("a"), lit(99_998i32)));
    assert_eq!(cardinality(&state, 1, facts).rows(), 50_000);
    state.required_mut().push(gt(col("a"), lit(199_990i32)));
    assert_eq!(cardinality(&state, 1, facts).rows(), 4);
    Ok(())
}

#[test]
fn replay_replaces_only_the_cloned_scans_null_proof() -> VortexResult<()> {
    let mut bind = BindState::empty();
    bind.dtype = DType::struct_(
        [("k", DType::Primitive(PType::I32, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let rejects = |state: &BindState| {
        state
            .estimate(Cardinality::Estimate(10), |_| ColumnFacts::default())
            .rejects_null(scandal::plan::FieldOrdinal(0))
    };
    let filter = gt(col("k"), lit(0i32));
    bind.filters.advisory.push(filter.clone());
    let advisory = serialize(&bind)?;
    assert!(!rejects(&bind));
    bind.required_mut().push(filter);
    assert!(rejects(&bind));
    let mut replay = bind.clone();
    deserialize(&mut replay, &advisory, &[])?;
    assert!(!rejects(&replay));
    assert!(rejects(&bind));
    Ok(())
}

#[test]
fn replay_rebinds_computed_order_and_preserves_boundary_ties() -> VortexResult<()> {
    let mut bind = BindState::empty();
    bind.dtype = DType::Struct(
        StructFields::from_iter([("a", DType::Primitive(PType::I32, Nullability::Nullable))]),
        Nullability::NonNullable,
    );
    let mut replay = bind.clone();
    bind.top_n = Some(super::Ranking {
        keys: vec![super::SortKey {
            expr: gt(col("a"), lit(3i32)).serialize_proto()?,
            descending: true,
            nulls_first: false,
        }],
        limit: 7,
        offset: 4,
        complete: false,
    });
    let bytes = serialize(&bind)?;
    deserialize(&mut replay, &bytes, &[])?;
    let top = replay.top_n.as_ref().unwrap().bind(&replay)?;
    assert_eq!((top.limit, top.offset, top.complete), (7, 4, false));
    assert!(top.keys[0].descending && !top.keys[0].nulls_first);
    assert_eq!(top.keys[0].expr, gt(col("a"), lit(3i32)).bind(&bind.dtype)?);
    Ok(())
}

#[test]
fn float_reassociation_follows_scalar_and_grouped_avg_binding() -> VortexResult<()> {
    for grouped in [false, true] {
        let mut bind = BindState::empty();
        bind.dtype = DType::struct_(
            [
                ("x", DType::Primitive(PType::F64, Nullability::Nullable)),
                ("k", DType::Primitive(PType::I32, Nullability::NonNullable)),
            ],
            Nullability::NonNullable,
        );
        bind.columns = extract_schema_from_dtype(&bind.dtype)?;
        let (keys, measures) = if grouped {
            let x = col("x").serialize_proto()?;
            let measures = ["sum", "count"].map(|kind| Measure {
                kind: kind.into(),
                expr: Some(x.clone()),
                column: None,
            });
            (vec![col("k").serialize_proto()?], measures)
        } else {
            let measures = ["sum", "mean"].map(|kind| Measure {
                kind: kind.into(),
                expr: None,
                column: Some(0),
            });
            (vec![], measures)
        };
        assert!(Reduction::new(&bind, keys, measures.into(), None)?.bind(&mut bind)?);
        let emit = super::init::bind_aggregates(&bind)?;
        let requests = emit.aggregates();
        assert!(requests[0].allows_float_reassociation());
        assert_eq!(requests[1].allows_float_reassociation(), !grouped);
    }
    Ok(())
}

#[test]
fn struct_export_preserves_list_buffers_and_skips_unused_siblings() -> VortexResult<()> {
    let nullable = Nullability::Nullable;
    let text = DType::Utf8(nullable);
    let item = DType::Struct(
        StructFields::from_iter([("name", text.clone()), ("comment", text.clone())]),
        nullable,
    );
    let dtype = DType::Struct(
        StructFields::from_iter([
            ("unused", text.clone()),
            ("lines", DType::List(item.clone().into(), nullable)),
            ("location", item),
        ]),
        nullable,
    );
    // A whole location dominates a second use of just its name. Reading
    // through the list must not construct a per-element transform.
    let demand = Extract::from_paths(&[&[1, 0, 0], &[2, 0], &[2]])?;
    let expected = pack(
        [
            ("unused", lit(Scalar::null(text))),
            ("lines", col("lines")),
            ("location", col("location")),
        ],
        nullable,
    );
    assert_eq!(demand.project(root(), &dtype)?, expected);
    let nested = Extract::from_paths(&[&[2, 0]])?.project(root(), &dtype)?;
    let tree = Extract::from_tree(1, &mut &[[2, 1], [0, 0]][..])?;
    assert_eq!(nested, tree.project(root(), &dtype)?);
    Ok(())
}
