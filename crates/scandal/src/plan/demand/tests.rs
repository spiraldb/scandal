// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::sync::Arc;

use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::VortexResult;
use vortex_functions::expr::list_sum;

use crate::compile::EvidenceEvaluator;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    AggRequest, AggregateFnVTableExt, BoundExpression, Emit, FieldPath, LeafNode,
    NumericalAggregateOpts, Plan, ShareId, UnnestNullHandling, UnnestSpec, bound, col, get_item,
    gt, gt_eq, is_not_null, list_contains, lit, lt, mask, pack, root, select, select_exclude,
};

#[derive(Debug)]
struct StubLeaf(DType);

impl LeafNode for StubLeaf {
    fn row_count(&self) -> u64 {
        4
    }

    fn dtype(&self) -> &DType {
        &self.0
    }

    fn reads(
        &self,
        _rows: &crate::plan::RowSet,
        _: &crate::plan::ReadBuffers,
        _out: &mut Vec<crate::io::IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _rows: &crate::plan::RowSet,
        _bufs: &crate::plan::ReadBuffers,
        _cx: &mut crate::plan::DecodeContext<'_>,
    ) -> VortexResult<vortex_array::ArrayRef> {
        vortex_error::vortex_bail!("stub")
    }
}

#[test]
fn narrow_struct_field_lowers_emit_unnest_to_project_preserving_post_filter_fields()
-> VortexResult<()> {
    let elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["val", "flag"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let nested_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "gate", "unused"]),
            vec![
                list_dt.clone(),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(FieldNames::from(["nested"]), vec![nested_dt.clone()]),
        Nullability::NonNullable,
    );
    let unnested_nested_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "gate", "unused"]),
            vec![
                elem_dt.clone(),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let virtual_dt = DType::Struct(
        StructFields::new(FieldNames::from(["nested"]), vec![unnested_nested_dt]),
        Nullability::NonNullable,
    );

    let elem_filter = gt(col("flag"), lit(0_i64)).bind(&elem_dt)?;
    // `post_filter` reads `nested.gate > 10` while `projection` only projects `nested.items.val`!
    let post_filter = gt(get_item("gate", col("nested")), lit(10_i64)).bind(&virtual_dt)?;
    let projection = pack(
        [("out_val", get_item("val", get_item("items", col("nested"))))],
        Nullability::NonNullable,
    )
    .bind(&virtual_dt)?;

    let spec = UnnestSpec::new(
        FieldPath::from_iter([
            vortex_array::dtype::Field::from("nested"),
            vortex_array::dtype::Field::from("items"),
        ]),
        projection,
    )
    .with_element_filter(elem_filter.clone())
    .with_post_filter(post_filter)
    .with_null_handling(UnnestNullHandling::Drop);
    let demand = ScanRequest::new(None, Emit::unnest(spec))
        .for_expansion(EvidenceEvaluator::default_session())
        .demand_for(&root_dt);
    assert!(!demand.emit().expect("emit").is_aggregate());

    let narrowed = demand.narrow_struct_field("nested", &nested_dt);
    // Must lower to `Emit::Project` (NOT mutilated `Emit::Unnest` dropping `post_filter`)
    // AND retain both `items` (from projection) and `gate` (from `post_filter`) while pruning `unused`!
    let Some(Emit::Project(child_proj)) = narrowed.emit() else {
        panic!(
            "expected Some(Emit::Project) on child struct, got {:?}",
            narrowed.output
        );
    };
    let proj_sf = child_proj
        .dtype()
        .as_struct_fields_opt()
        .expect("projected struct dtype");
    assert!(proj_sf.find("items").is_some(), "must retain items list");
    assert!(
        proj_sf.find("gate").is_some(),
        "must retain post_filter sibling field `gate`"
    );
    assert!(
        proj_sf.find("unused").is_none(),
        "must prune unreferenced field `unused`"
    );

    // Stepping further into `items` -> `narrow_list_elements_for_layout` MUST still deliver
    // `element_filter` into `elem_demand.filters` for element zone pruning!
    let elem_demand = narrowed
        .narrow_struct_field("items", &list_dt)
        .narrow_list_elements_for_layout(&elem_dt, true);
    assert!(elem_demand.row_predicates().is_empty());
    assert_eq!(elem_demand.element_hints()[0].expression, elem_filter);
    assert!(elem_demand.has_opaque_filters);
    Ok(())
}

#[test]
fn plan_dict_unions_codes_nullability() {
    let codes = Arc::new(Plan::Leaf(Arc::new(StubLeaf(DType::Primitive(
        PType::U16,
        Nullability::Nullable,
    )))));
    let values = Arc::new(Plan::Leaf(Arc::new(StubLeaf(DType::Utf8(
        Nullability::NonNullable,
    )))));
    let dict = Plan::dict(codes, values, ShareId(7));
    assert_eq!(dict.dtype(), &DType::Utf8(Nullability::Nullable));
}

fn nested_schema() -> (DType, DType, DType, DType) {
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let utf8_dt = DType::Utf8(Nullability::NonNullable);
    let a_dt = DType::struct_(
        [("k", utf8_dt), ("x", i64_dt.clone())],
        Nullability::NonNullable,
    );
    let b_dt = DType::struct_([("y", i64_dt.clone())], Nullability::NonNullable);
    let root_dt = DType::struct_(
        [
            ("a", a_dt.clone()),
            ("b", b_dt.clone()),
            ("c", i64_dt.clone()),
        ],
        Nullability::Nullable,
    );

    (root_dt, a_dt, b_dt, i64_dt)
}

#[test]
fn masked_selection_keeps_only_local_predicates_and_selected_outputs() -> VortexResult<()> {
    let (root_dt, a_dt, b_dt, i64_dt) = nested_schema();
    let f_single_a = gt_eq(get_item("x", col("a")), lit(10_i64)).bind(&root_dt)?;
    let f_single_b = lt(get_item("y", col("b")), lit(99_i64)).bind(&root_dt)?;
    let f_cross = lt(get_item("x", col("a")), get_item("y", col("b"))).bind(&root_dt)?;

    // `Mask(Select::Exclude(["c"], Root), IsNotNull(Root))` includes `a` & `b` and excludes `c`.
    let masked_select = mask(select_exclude(["c"], root()), is_not_null(root())).bind(&root_dt)?;
    let demand_proj = ScanRequest::new(
        Some(bound::and(f_single_a, bound::and(f_single_b, f_cross))),
        Emit::Project(masked_select),
    )
    .for_expansion(EvidenceEvaluator::default_session())
    .demand_for(&root_dt);

    let narrowed_a = demand_proj.narrow_struct_field("a", &a_dt);
    assert!(narrowed_a.has_opaque_filters());
    assert_eq!(narrowed_a.row_predicates().len(), 1);
    assert_eq!(
        narrowed_a.row_predicates()[0].expression,
        gt_eq(get_item("x", root()), lit(10_i64)).bind(&a_dt)?
    );
    assert_eq!(
        narrowed_a.emit(),
        Some(&Emit::Project(BoundExpression::new_root(a_dt.clone())))
    );

    let narrowed_c = demand_proj.narrow_struct_field("c", &i64_dt);
    assert!(narrowed_c.row_predicates().is_empty());
    assert!(narrowed_c.has_opaque_filters());
    assert_eq!(narrowed_c.emit(), None);

    // `Select::Include(["b"])` includes `b` and excludes `a`.
    let demand_inc = ScanRequest::new(None, Emit::Project(select(["b"], root()).bind(&root_dt)?))
        .for_expansion(EvidenceEvaluator::default_session())
        .demand_for(&root_dt);
    assert!(
        !demand_inc
            .narrow_struct_field("b", &b_dt)
            .has_opaque_filters()
    );
    assert_eq!(demand_inc.narrow_struct_field("a", &a_dt).emit(), None);
    assert_eq!(
        demand_inc.narrow_struct_field("b", &b_dt).emit(),
        Some(&Emit::Project(BoundExpression::new_root(b_dt.clone())))
    );

    Ok(())
}

#[test]
fn grouped_measures_require_all_grouping_keys_in_the_same_subtree() -> VortexResult<()> {
    let (root_dt, a_dt, b_dt, i64_dt) = nested_schema();
    let sum_fn = SumV2.bind(NumericalAggregateOpts::default());
    let demand_gb = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![get_item("k", col("a")).bind(&root_dt)?],
            measures: vec![
                AggRequest::expr(get_item("x", col("a")).bind(&root_dt)?, sum_fn.clone()),
                AggRequest::expr(get_item("y", col("b")).bind(&root_dt)?, sum_fn.clone()),
            ],
        },
    )
    .for_expansion(EvidenceEvaluator::default_session())
    .demand_for(&root_dt);

    let gb_a = demand_gb.narrow_struct_field("a", &a_dt);
    assert_eq!(
        gb_a.emit(),
        Some(&Emit::Aggregate {
            keys: vec![get_item("k", root()).bind(&a_dt)?],
            measures: vec![AggRequest::expr(get_item("x", root()).bind(&a_dt)?, sum_fn)],
        })
    );
    let gb_ax = gb_a.narrow_struct_field("x", &i64_dt);
    assert_eq!(
        gb_ax.emit(),
        Some(&Emit::Project(BoundExpression::new_root(i64_dt.clone()))),
    );
    assert_eq!(
        demand_gb.narrow_struct_field("b", &b_dt).emit(),
        Some(&Emit::Project(get_item("y", root()).bind(&b_dt)?)),
    );
    assert_eq!(demand_gb.narrow_struct_field("c", &i64_dt).emit(), None);

    // Neither subtree can group by keys spread across both siblings.
    let demand_multi_gb = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![
                get_item("k", col("a")).bind(&root_dt)?,
                get_item("y", col("b")).bind(&root_dt)?,
            ],
            measures: Vec::new(),
        },
    )
    .for_expansion(EvidenceEvaluator::default_session())
    .demand_for(&root_dt);
    assert_eq!(
        demand_multi_gb.narrow_struct_field("a", &a_dt).emit(),
        Some(&Emit::Project(get_item("k", root()).bind(&a_dt)?)),
    );

    Ok(())
}

#[test]
fn list_sum_requires_complete_unfiltered_element_coverage() -> VortexResult<()> {
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let sum_fn = SumV2.bind(NumericalAggregateOpts::default());
    let list_i64_dt = DType::List(Arc::new(i64_dt.clone()), Nullability::NonNullable);
    let output = Emit::scalar_aggregate(vec![AggRequest::expr(
        list_sum(root()).bind(&list_i64_dt)?,
        sum_fn.clone(),
    )]);
    let demand_list_sum = ScanRequest::new(None, output.clone())
        .for_expansion(EvidenceEvaluator::default_session())
        .demand_for(&list_i64_dt);
    let clean_list_elem = demand_list_sum.narrow_list_elements_for_layout(&i64_dt, true);
    assert!(!clean_list_elem.has_opaque_filters());
    assert_eq!(
        clean_list_elem.emit(),
        Some(&Emit::scalar_aggregate(vec![AggRequest::expr(
            BoundExpression::new_root(i64_dt.clone()),
            sum_fn
        )]))
    );

    let listview_or_nullable_elem = demand_list_sum.narrow_list_elements_for_layout(&i64_dt, false);
    assert!(listview_or_nullable_elem.has_opaque_filters());
    assert_eq!(
        listview_or_nullable_elem.emit(),
        Some(&Emit::Project(BoundExpression::new_root(i64_dt.clone())))
    );

    let demand_filtered_list_sum = ScanRequest::new(
        Some(list_contains(root(), lit(10_i64)).bind(&list_i64_dt)?),
        output,
    )
    .for_expansion(EvidenceEvaluator::default_session())
    .demand_for(&list_i64_dt);
    let filtered_list_elem =
        demand_filtered_list_sum.narrow_list_elements_for_layout(&i64_dt, true);
    assert!(filtered_list_elem.has_opaque_filters());
    assert_eq!(
        filtered_list_elem.emit(),
        Some(&Emit::Project(BoundExpression::new_root(i64_dt))),
    );

    Ok(())
}
