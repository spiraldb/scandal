use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, Column as PhysicalColumn, DynamicFilterPhysicalExpr,
    Literal as PhysicalLiteral,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, PhysicalExpr, split_conjunction as split_physical_conjunction,
};
use datafusion::physical_expr_common::physical_expr::{
    is_volatile, snapshot_generation, snapshot_physical_expr,
};
use datafusion::physical_plan::joins::HashTableLookupExpr;
use scandal::compile::membership::prepare_membership;
use scandal::plan::FieldOrdinal;
use scandal::plan::ScalarFnExprExt;
use std::fmt;
use std::sync::Arc;
use vortex::expr::dynamic_expression;
use vortex::functions::between::find_between;
use vortex::functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_expr::traversal::{NodeExt, Transformed as VortexTransformed};
use vortex_expr::{Expression, and_collect, get_item, lit, root};
use vortex_session::VortexSession;

use super::opaque::{DataFusionExprFn, input_indices, physical_expr_options};
use super::topk::extract_topk_lex_prefix_bound;
use super::{
    PushedPredicate, TranslatedFilter, and_pushed_predicates, expr_any, hash_lookup,
    remap_physical_expr_to_table, translate_leaf, translate_physical_expr,
};

/// Returns `true` iff `expr` contains a DataFusion runtime `DynamicFilterPhysicalExpr`.
#[must_use]
pub fn contains_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    DynamicFilterTracking::classify(expr).contains_dynamic_filter()
}

/// Returns `true` iff every top-level conjunct in `expr` is purely a DataFusion runtime
/// `DynamicFilterPhysicalExpr` (with zero residual static filter conjuncts).
#[must_use]
pub fn is_pure_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let conjuncts = split_physical_conjunction(expr);
    !conjuncts.is_empty()
        && conjuncts
            .into_iter()
            .all(|c| expr_any(c).is::<DynamicFilterPhysicalExpr>())
}

/// Only independent live leaves are advisory. DataFusion retains the
/// complete parent expression and evaluates static and volatile siblings.
pub(crate) fn dynamic_conjuncts(
    expr: &Arc<dyn PhysicalExpr>,
) -> impl Iterator<Item = &Arc<dyn PhysicalExpr>> {
    split_physical_conjunction(expr)
        .into_iter()
        .filter(|leaf| expr_any(leaf).is::<DynamicFilterPhysicalExpr>() && !is_volatile(leaf))
}

/// Extracts sorted, deduplicated table [`FieldOrdinal`]s referenced by `dynamic_exprs` (whose column
/// indices refer to `projection` into `table_schema`).
#[must_use]
pub fn extract_dynamic_field_ordinals(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
) -> Vec<FieldOrdinal> {
    let mut ids = Vec::new();
    for expr in dynamic_exprs {
        for col in collect_columns(expr) {
            if let Some(&table_idx) = projection.get(col.index())
                && table_idx < table_schema.fields().len()
            {
                ids.push(FieldOrdinal(table_idx));
            }
        }
    }
    ids.sort_unstable_by_key(|f| f.0);
    ids.dedup();
    ids
}

/// Host decisions that can be made before opening any files. The compiled
/// query supplies all filter snapshots used by formats and workers.
#[derive(Clone, Debug, Default)]
pub(crate) struct OpenTimeDynamicPruning {
    pub always_false: bool,
}

#[must_use]
pub(crate) fn extract_open_time_dynamic_pruning(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
) -> OpenTimeDynamicPruning {
    let mut out = OpenTimeDynamicPruning::default();
    for expr in dynamic_exprs {
        if snapshot_generation(expr) == 0 {
            continue;
        }
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(expr)) else {
            continue;
        };
        if let Some(lit) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(lit.value(), ScalarValue::Boolean(Some(false) | None))
        {
            out.always_false = true;
            return out;
        }
    }
    out
}

struct ScandalDynamicFilterSource {
    expression: Arc<dyn PhysicalExpr>,
    projection: Arc<[usize]>,
    table_schema: SchemaRef,
    projected_schema: SchemaRef,
    /// Table [`FieldOrdinal`]s passed as inputs (`input_0`, `input_1`, ...).
    cols: Arc<[FieldOrdinal]>,

    session: VortexSession,
}

impl ScandalDynamicFilterSource {
    // An opaque snapshot conjunct (e.g. a hash probe) should materialize
    // only its own columns, even if the live source declares more inputs.
    fn opaque_predicate(&self, conj: &Arc<dyn PhysicalExpr>) -> Option<Expression> {
        let indices = input_indices(conj);
        if indices.is_empty() {
            return None;
        }
        let mut fields = Vec::with_capacity(indices.len());
        let mut inputs = Vec::with_capacity(indices.len());
        for &index in &indices {
            let table_index = *self.projection.get(index)?;
            let field = self.projected_schema.fields().get(index)?;
            fields.push(field.as_ref().clone().with_nullable(true));
            inputs.push(get_item(
                self.table_schema.fields().get(table_index)?.name().as_str(),
                root(),
            ));
        }
        let mut options = physical_expr_options(
            conj,
            &Arc::new(Schema::new(fields)),
            &indices.into(),
            Arc::new(Field::new("predicate", DataType::Boolean, true)),
            DType::Bool(Nullability::Nullable),
        )?;
        options.dynamic_hash_lookup = expr_any(conj).is::<HashTableLookupExpr>();
        Some(DataFusionExprFn.new_expr(options, inputs))
    }
}

impl fmt::Debug for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expression, f)
    }
}

impl fmt::Display for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expression, f)
    }
}

impl DynamicExpressionSource for ScandalDynamicFilterSource {
    fn generation(&self) -> u64 {
        snapshot_generation(&self.expression)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(&self.expression)) else {
            return lit(true).bind(scope);
        };
        if let Some(l) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(l.value(), ScalarValue::Boolean(Some(false) | None))
        {
            return lit(false).bind(scope);
        }

        let mut scope_override_schema: Option<Schema> = None;
        if let Some(sf) = scope.as_struct_fields_opt() {
            let mut need_override = false;
            let mut override_fields: Vec<Arc<Field>> = self.table_schema.fields().to_vec();
            for (slot_idx, &col_id) in self.cols.iter().enumerate() {
                if let (Some(actual_dt), Some(orig_f)) =
                    (sf.field_by_index(slot_idx), override_fields.get(col_id.0))
                    && matches!(actual_dt, DType::Binary(_))
                    && matches!(orig_f.data_type(), DataType::FixedSizeBinary(_))
                {
                    override_fields[col_id.0] = Arc::new(Field::new(
                        orig_f.name(),
                        DataType::Binary,
                        orig_f.is_nullable(),
                    ));
                    need_override = true;
                }
            }
            if need_override {
                scope_override_schema = Some(Schema::new_with_metadata(
                    override_fields,
                    self.table_schema.metadata().clone(),
                ));
            }
        }
        let eff_table_schema: &Schema = scope_override_schema
            .as_ref()
            .unwrap_or_else(|| self.table_schema.as_ref());

        let table_dtype = self
            .session
            .arrow()
            .from_arrow_schema(eff_table_schema)
            .ok();
        let mut parts: Vec<Expression> = Vec::new();
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) || is_volatile(conj) {
                continue;
            }
            if let Some(l) = expr_any(conj).downcast_ref::<PhysicalLiteral>() {
                match l.value() {
                    ScalarValue::Boolean(Some(true)) => continue,
                    ScalarValue::Boolean(Some(false) | None) => return lit(false).bind(scope),
                    _ => {}
                }
            }
            // Preserve join-filter provenance before the generic converter
            // wraps this as an ordinary required DataFusion expression.
            if expr_any(conj)
                .downcast_ref::<HashTableLookupExpr>()
                .is_some_and(|lookup| lookup.pruning_bitmap().is_some())
                && let Some(predicate) = self.opaque_predicate(conj)
            {
                parts.push(predicate);
                continue;
            }
            let translated = table_dtype.as_ref().and_then(|dtype| {
                let remapped =
                    remap_physical_expr_to_table(conj, &self.projection, eff_table_schema)?;
                Some(translate_leaf(
                    &remapped,
                    eff_table_schema,
                    dtype,
                    &self.session,
                ))
            });
            match translated.unwrap_or(TranslatedFilter::Unsupported) {
                TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) => {
                    parts.push(pred.expr().clone());
                    continue;
                }
                TranslatedFilter::Unsupported => {}
            }
            if let Some(or_bin) = expr_any(conj).downcast_ref::<PhysicalBinaryExpr>()
                && *or_bin.op() == Operator::Or
                && let Some((col, proj_idx, relaxed_op, sv)) = extract_topk_lex_prefix_bound(
                    or_bin,
                    &self.projection,
                    self.table_schema.as_ref(),
                )
            {
                let col_name = self.table_schema.field(col.0).name();
                let synthetic: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    Arc::new(PhysicalColumn::new(col_name, proj_idx)),
                    relaxed_op,
                    Arc::new(PhysicalLiteral::new(sv)),
                ));
                if let TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) =
                    translate_physical_expr(
                        &synthetic,
                        &self.projection,
                        self.table_schema.as_ref(),
                        &self.session,
                    )
                {
                    parts.push(pred.expr().clone());
                    continue;
                }
            }

            if let Some(predicate) = self.opaque_predicate(conj) {
                parts.push(predicate);
            }
        }

        // Bind all table names simultaneously. Sequential replacements
        // alias a real column named "0" with the first dynamic input.
        let expr = and_collect(parts)
            .unwrap_or_else(|| lit(true))
            .transform_down(|node| {
                if let Some(name) = node.as_opt::<GetItem>()
                    && node.child(0).is_root()
                    && let Some(slot) = self
                        .cols
                        .iter()
                        .position(|c| self.table_schema.field(c.0).name().as_str() == name.as_ref())
                {
                    return Ok(VortexTransformed::yes(get_item(
                        input_field_name(slot),
                        root(),
                    )));
                }
                Ok(VortexTransformed::no(node))
            })?
            .into_inner();
        find_between(expr.bind(scope)?).map(prepare_membership)
    }
}

/// Bridges a DataFusion runtime [`DynamicFilterPhysicalExpr`] into a Vortex `dynamic_expression`
/// [`PushedPredicate`] supporting live zone pruning (TopK / HashJoin bounds) and row-level
/// evaluation (including opaque `HashTableLookupExpr` runtime probes).
#[must_use]
pub(crate) fn convert_dynamic_filter_to_vortex(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    hash_lookup::register(session);
    // Split only the stable physical tree. A live source can replace
    // its snapshot, so its declared inputs must survive every update.
    let projection = Arc::<[usize]>::from(projection);
    dynamic_conjuncts(dyn_expr)
        .filter_map(|leaf| dynamic_leaf(leaf, &projection, table_schema, projected_schema, session))
        .reduce(and_pushed_predicates)
}

fn dynamic_leaf(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &Arc<[usize]>,
    table_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    let cols = extract_dynamic_field_ordinals(
        std::slice::from_ref(dyn_expr),
        projection,
        table_schema.as_ref(),
    );
    if cols.is_empty() {
        return None;
    }
    let inputs: Vec<Expression> = cols
        .iter()
        .map(|c| get_item(table_schema.field(c.0).name().as_str(), root()))
        .collect();
    let source = ScandalDynamicFilterSource {
        expression: Arc::clone(dyn_expr),
        projection: Arc::clone(projection),
        table_schema: Arc::clone(table_schema),
        projected_schema: Arc::clone(projected_schema),
        cols: Arc::from(cols.as_slice()),
        session: session.clone(),
    };
    let vx_expr = dynamic_expression(Arc::new(source), inputs);
    Some(PushedPredicate::new(vx_expr, cols))
}
