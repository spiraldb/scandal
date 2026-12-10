//! Nested `Struct` subfield projection pushdown rule ([`NestedFieldProjectionRule`]) over
//! [`ScandalExec`].

use std::any::Any;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use rustc_hash::FxHashMap;
use scandal::plan::{FieldMask, FieldPath};

use crate::exec::ScandalExec;
use crate::expr::remap_physical_expr_to_table;
use crate::optimizer::{downcast_plan, peel_coop};
use crate::provider::ScandalFormat;
use vortex_array::dtype::{FieldName, Nullability};
use vortex_arrow::ArrowSessionExt;
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};
use vortex_expr::{Expression, pack};

/// Narrows nested `Struct` [`FieldMask`]s on [`ScandalExec`] beneath `ProjectionExec` when SQL
/// projects struct sub-fields via `get_field(col, 'sub')` / `col['sub']['leaf']`, avoiding all
/// physical I/O and decompression on unreferenced sibling struct fields while preserving the exact
/// `RecordBatch` schema expected by upstream `ProjectionExec`.
#[derive(Debug, Default, Clone)]
pub struct NestedFieldProjectionRule;

impl NestedFieldProjectionRule {
    /// Creates a new [`NestedFieldProjectionRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for NestedFieldProjectionRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            if let Some(proj) = downcast_plan::<ProjectionExec>(&node) {
                let mut expr_roots: Vec<Arc<dyn PhysicalExpr>> =
                    proj.expr().iter().map(|pe| Arc::clone(&pe.expr)).collect();
                let Some(new_input) =
                    try_narrow_scandal_nested_fields(Arc::clone(proj.input()), &mut expr_roots)?
                else {
                    return Ok(Transformed::no(node));
                };
                let updated = node.replace_children(
                    vec![new_input],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                return Ok(Transformed::yes(updated));
            }
            if let Some(agg) = downcast_plan::<AggregateExec>(&node)
                && matches!(
                    *agg.mode(),
                    AggregateMode::Partial
                        | AggregateMode::Single
                        | AggregateMode::SinglePartitioned
                )
            {
                let mut expr_roots: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
                for (ge, _) in agg.group_expr().expr() {
                    expr_roots.push(Arc::clone(ge));
                }
                for ae in agg.aggr_expr() {
                    expr_roots.extend(ae.expressions());
                    for ob in ae.order_bys() {
                        expr_roots.push(Arc::clone(&ob.expr));
                    }
                }
                for fe in agg.filter_expr().iter().flatten() {
                    expr_roots.push(Arc::clone(fe));
                }
                let Some(new_input) =
                    try_narrow_scandal_nested_fields(Arc::clone(agg.input()), &mut expr_roots)?
                else {
                    return Ok(Transformed::no(node));
                };
                let updated = node.replace_children(
                    vec![new_input],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                return Ok(Transformed::yes(updated));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &str {
        "scandal_nested_field_projection"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug, Default)]
enum NestedSlotUsage {
    #[default]
    Unused,
    Narrowed(Vec<Vec<String>>),
    Full,
}

impl NestedSlotUsage {
    fn merge_path(&mut self, path: Vec<String>) {
        if path.is_empty() {
            *self = Self::Full;
            return;
        }
        match self {
            Self::Full => {}
            Self::Unused => {
                *self = Self::Narrowed(vec![path]);
            }
            Self::Narrowed(paths) => {
                if !paths.contains(&path) {
                    paths.push(path);
                }
            }
        }
    }

    fn merge_other(&mut self, other: Self) {
        match other {
            Self::Unused => {}
            Self::Full => *self = Self::Full,
            Self::Narrowed(paths) => {
                for p in paths {
                    self.merge_path(p);
                }
            }
        }
    }
}

fn try_narrow_scandal_nested_fields(
    plan: Arc<dyn ExecutionPlan>,
    expr_roots: &mut Vec<Arc<dyn PhysicalExpr>>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scandal) = downcast_plan::<ScandalExec>(&plan) {
        return Ok(narrow_scandal_exec(scandal, expr_roots));
    }

    if plan.children().len() != 1 {
        return Ok(None);
    }
    let child = Arc::clone(plan.children()[0]);
    if plan.schema() != child.schema() {
        return Ok(None);
    }

    if matches!(
        plan.name(),
        "CooperativeExec"
            | "BufferExec"
            | "CoalesceBatchesExec"
            | "CoalescePartitionsExec"
            | "GlobalLimitExec"
            | "LocalLimitExec"
    ) {
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(filter) = downcast_plan::<FilterExec>(&plan) {
        if filter.projection().is_some() {
            return Ok(None);
        }
        expr_roots.push(Arc::clone(filter.predicate()));
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(rep) = downcast_plan::<RepartitionExec>(&plan) {
        if let Partitioning::Hash(hash_exprs, _) = rep.partitioning() {
            expr_roots.extend(hash_exprs.iter().cloned());
        }
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(sort) = downcast_plan::<SortExec>(&plan) {
        expr_roots.extend(sort.expr().iter().map(|se| Arc::clone(&se.expr)));
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(spm) = downcast_plan::<SortPreservingMergeExec>(&plan) {
        expr_roots.extend(spm.expr().iter().map(|se| Arc::clone(&se.expr)));
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    Ok(None)
}

fn narrow_scandal_exec(
    scandal: &ScandalExec,
    expr_roots: &[Arc<dyn PhysicalExpr>],
) -> Option<Arc<dyn ExecutionPlan>> {
    if scandal.nested_field_masks().is_some() || scandal.projection().is_empty() {
        return None;
    }
    let proj_schema = scandal.schema();
    if !proj_schema.fields().iter().any(|f| {
        matches!(f.data_type(), DataType::Struct(_))
            && !matches!(
                f.extension_type_name(),
                Some("arrow.parquet.variant" | "parquet.variant")
            )
    }) {
        return None;
    }

    let mut slot_usage = vec![NestedSlotUsage::Unused; proj_schema.fields().len()];
    for expr in expr_roots {
        record_nested_expr_usage(expr, proj_schema.as_ref(), &mut slot_usage);
    }
    for dyn_expr in scandal.dynamic_filters() {
        record_nested_expr_usage(dyn_expr, proj_schema.as_ref(), &mut slot_usage);
    }

    let mut table_usage: FxHashMap<usize, NestedSlotUsage> = FxHashMap::default();
    for (slot_idx, &tbl_idx) in scandal.projection().iter().enumerate() {
        if let Some(u) = slot_usage.get(slot_idx).cloned() {
            table_usage.entry(tbl_idx).or_default().merge_other(u);
        }
    }

    let mut sorted_tbl_cols = scandal.projection().to_vec();
    sorted_tbl_cols.sort_unstable();
    sorted_tbl_cols.dedup();

    let mut any_narrowed = false;
    let mut masks = Vec::with_capacity(sorted_tbl_cols.len());
    for tbl_idx in sorted_tbl_cols {
        let field = scandal.table_schema().fields().get(tbl_idx)?;
        let col_name = field.name().as_str();
        match (field.data_type(), table_usage.get(&tbl_idx)) {
            (DataType::Struct(_), Some(NestedSlotUsage::Narrowed(paths)))
                if field.extension_type_name() != Some("parquet.variant")
                    && !paths.is_empty()
                    && can_pad_unreferenced_siblings(field.data_type(), paths) =>
            {
                any_narrowed = true;
                for sub_path in paths {
                    let mut fp = FieldPath::from_name(col_name);
                    for seg in sub_path {
                        fp = fp.push(seg.as_str());
                    }
                    masks.push(FieldMask::Prefix(fp));
                }
            }
            _ => {
                masks.push(FieldMask::Prefix(FieldPath::from_name(col_name)));
            }
        }
    }

    if !any_narrowed {
        return None;
    }
    Some(Arc::new(scandal.clone_with_nested_field_masks(masks)))
}

pub(crate) fn can_pad_unreferenced_siblings(
    struct_dt: &DataType,
    kept_paths: &[Vec<String>],
) -> bool {
    let DataType::Struct(subfields) = struct_dt else {
        return true;
    };
    if kept_paths.iter().any(Vec::is_empty) {
        return true;
    }
    for sf in subfields {
        let mut child_paths: Vec<Vec<String>> = Vec::new();
        let mut matched = false;
        for p in kept_paths {
            if let Some((first, rest)) = p.split_first()
                && first == sf.name()
            {
                matched = true;
                child_paths.push(rest.to_vec());
            }
        }
        if !matched {
            if !crate::exec::can_construct_placeholder_field(sf.as_ref()) {
                return false;
            }
        } else if !can_pad_unreferenced_siblings(sf.data_type(), &child_paths) {
            return false;
        }
    }
    true
}

fn record_nested_expr_usage(
    expr: &Arc<dyn PhysicalExpr>,
    proj_schema: &Schema,
    usage: &mut [NestedSlotUsage],
) {
    if let Some((slot_idx, path, _)) = try_resolve_get_field_chain(expr, proj_schema) {
        if let Some(slot) = usage.get_mut(slot_idx) {
            slot.merge_path(path);
        }
        return;
    }
    for child in expr.children() {
        record_nested_expr_usage(child, proj_schema, usage);
    }
}

fn try_resolve_get_field_chain<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    proj_schema: &'a Schema,
) -> Option<(usize, Vec<String>, &'a DataType)> {
    let any_expr = expr.as_ref() as &dyn Any;
    if let Some(col) = any_expr.downcast_ref::<Column>() {
        let idx = col.index();
        let field = proj_schema.fields().get(idx)?;
        return Some((idx, Vec::new(), field.data_type()));
    }
    let sfe = any_expr.downcast_ref::<ScalarFunctionExpr>()?;
    if !sfe.fun().name().eq_ignore_ascii_case("get_field") || sfe.args().len() < 2 {
        return None;
    }
    let (slot_idx, mut path, mut cur_dt) =
        try_resolve_get_field_chain(&sfe.args()[0], proj_schema)?;
    for arg in &sfe.args()[1..] {
        let field_name = extract_utf8_literal(arg)?;
        let DataType::Struct(subfields) = cur_dt else {
            return None;
        };
        let sub_field = subfields.iter().find(|f| f.name() == field_name)?;
        path.push(field_name.to_owned());
        cur_dt = sub_field.data_type();
    }
    Some((slot_idx, path, cur_dt))
}

fn extract_utf8_literal(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    let lit = (expr.as_ref() as &dyn Any).downcast_ref::<Literal>()?;
    match lit.value() {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StructArray as ArrowStructArray};
    use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit, UnionFields, UnionMode};
    use datafusion::common::Result as DFResult;

    use super::can_pad_unreferenced_siblings;
    use crate::exec::reconcile_batch;

    #[test]
    fn non_nullable_complex_siblings_pad_cleanly_and_union_falls_back() -> DFResult<()> {
        let map_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Int64, false),
                ]
                .into(),
            ),
            false,
        ));
        let fsl_elem = Arc::new(Field::new("item", DataType::Float32, false));
        let target_subfields: Fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("dur", DataType::Duration(TimeUnit::Microsecond), false),
            Field::new("coords", DataType::FixedSizeList(fsl_elem, 2), false),
            Field::new("tags", DataType::Map(map_entries, false), false),
            Field::new(
                "dict_cat",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]
        .into();
        let struct_dt = DataType::Struct(target_subfields);
        let kept = vec![vec!["zip".to_owned()]];
        assert!(can_pad_unreferenced_siblings(&struct_dt, &kept));

        let pruned_fields: Fields = vec![Field::new("zip", DataType::Int32, true)].into();
        let pruned_struct = ArrowStructArray::try_new(
            pruned_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![
                Some(94107),
                None,
                Some(10001),
            ]))],
            None,
        )?;
        let pruned_schema = Arc::new(Schema::new(vec![Field::new(
            "user",
            DataType::Struct(pruned_fields),
            true,
        )]));
        let pruned_batch = RecordBatch::try_new(pruned_schema, vec![Arc::new(pruned_struct)])?;
        let target_schema = Arc::new(Schema::new(vec![Field::new("user", struct_dt, true)]));
        let reconciled = reconcile_batch(pruned_batch, &target_schema, &[0], true)?;
        assert_eq!(reconciled.num_rows(), 3);
        assert_eq!(reconciled.schema(), target_schema);

        let union_fields = UnionFields::from_fields(vec![Field::new("a", DataType::Int32, false)]);
        let unsupported_dt = DataType::Struct(
            vec![
                Field::new("zip", DataType::Int32, true),
                Field::new(
                    "exotic_union",
                    DataType::Union(union_fields, UnionMode::Dense),
                    false,
                ),
            ]
            .into(),
        );
        assert!(!can_pad_unreferenced_siblings(&unsupported_dt, &kept));

        let kept_with_union = vec![vec!["zip".to_owned()], vec!["exotic_union".to_owned()]];
        assert!(can_pad_unreferenced_siblings(
            &unsupported_dt,
            &kept_with_union
        ));

        let zero_fsl_dt = DataType::Struct(
            vec![
                Field::new("zip", DataType::Int32, true),
                Field::new(
                    "zero_coords",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, false)),
                        0,
                    ),
                    false,
                ),
            ]
            .into(),
        );
        assert!(!can_pad_unreferenced_siblings(&zero_fsl_dt, &kept));
        Ok(())
    }
}

fn is_parquet_variant_field(field: &arrow_schema::Field) -> bool {
    field
        .metadata()
        .get("ARROW:extension:name")
        .is_some_and(|n| n == "arrow.parquet.variant" || n == "parquet.variant")
}

/// Checks whether `expr` accesses Variant columns ONLY via `try_variant_get(...)` and returns
/// `(saw_try_variant_get, saw_raw_variant_ref)`.
fn inspect_variant_proj_expr(
    expr: &Arc<dyn PhysicalExpr>,
    input_schema: &Schema,
) -> (bool, bool) {
    if let Some(sf) = (expr.as_ref() as &dyn Any).downcast_ref::<ScalarFunctionExpr>()
        && sf.name() == "try_variant_get"
        && let Some(arg0) = sf.args().first()
        && let Some(col) = (arg0.as_ref() as &dyn Any).downcast_ref::<Column>()
        && input_schema
            .fields()
            .get(col.index())
            .is_some_and(|f| is_parquet_variant_field(f))
    {
        return (true, false);
    }
    if let Some(col) = (expr.as_ref() as &dyn Any).downcast_ref::<Column>() {
        if input_schema
            .fields()
            .get(col.index())
            .is_some_and(|f| is_parquet_variant_field(f))
        {
            return (false, true);
        }
        return (false, false);
    }
    let mut saw_vg = false;
    let mut saw_raw = false;
    for child in expr.children() {
        let (vg, raw) = inspect_variant_proj_expr(child, input_schema);
        saw_vg |= vg;
        saw_raw |= raw;
    }
    (saw_vg, saw_raw)
}

/// Fuses `ProjectionExec` containing `try_variant_get(payload, ...)` directly into an underlying
/// Vortex [`ScandalExec`] via `Emit::Project(pack(...))`, allowing `VariantLowerer` to skip `core`
/// storage and all unreferenced shredded columns completely (including when `dynamic_filters` or
/// `zone_sort_order` are attached).
pub(crate) fn try_fuse_variant_projection_into_scandal(
    proj: &ProjectionExec,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let raw_input = Arc::clone(proj.input());
    let peeled = peel_coop(&raw_input);
    let has_coop = !Arc::ptr_eq(&raw_input, &peeled);
    let Some(scandal) = downcast_plan::<ScandalExec>(&peeled) else {
        return Ok(None);
    };
    if scandal.format() != ScandalFormat::Vortex
        || scandal.has_row_address()
        || scandal.pushed_output_exprs().is_some()
        || scandal.projected_expr().is_some()
        || scandal.nested_field_masks().is_some()
        || scandal.order_mode() != scandal::scan::OrderMode::Unordered
        || scandal.projection().is_empty()
    {
        return Ok(None);
    }

    let input_schema = scandal.schema();
    let mut any_variant_get = false;
    for pe in proj.expr() {
        let (vg, raw) = inspect_variant_proj_expr(&pe.expr, input_schema.as_ref());
        if raw {
            return Ok(None);
        }
        any_variant_get |= vg;
    }
    if !any_variant_get {
        return Ok(None);
    }

    let table_schema = scandal.table_schema();
    let session = scandal.vortex_session();
    let Ok(table_dtype) = session.arrow().from_arrow_schema(table_schema.as_ref()) else {
        return Ok(None);
    };
    let converter = DefaultExpressionConverter::new(session.clone());
    let mut packed_fields: Vec<(FieldName, Expression)> = Vec::with_capacity(proj.expr().len());
    for pe in proj.expr() {
        let Some(remapped) =
            remap_physical_expr_to_table(&pe.expr, scandal.projection(), table_schema.as_ref())
        else {
            return Ok(None);
        };
        let Ok(Some(vx_expr)) = converter.try_convert(&remapped, table_schema.as_ref()) else {
            return Ok(None);
        };
        packed_fields.push((FieldName::from(pe.alias.as_str()), vx_expr));
    }
    let pack_expr = pack(packed_fields, Nullability::NonNullable);
    if pack_expr.bind(&table_dtype).is_err() {
        return Ok(None);
    }

    let fused: Arc<dyn ExecutionPlan> =
        Arc::new(scandal.clone_with_projected_expr(pack_expr, proj.schema()));
    if has_coop {
        Ok(Some(raw_input.replace_children(
            vec![fused],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?))
    } else {
        Ok(Some(fused))
    }
}
