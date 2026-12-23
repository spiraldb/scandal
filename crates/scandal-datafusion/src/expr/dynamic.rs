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
use parking_lot::Mutex;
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

use super::opaque::{DataFusionExprFn, SelectivityGate, input_indices, physical_expr_options};
use super::topk::extract_topk_lex_prefix_bound;
use super::{
    PushedPredicate, TranslatedFilter, and_pushed_predicates, expr_any, hash_lookup,
    remap_physical_expr_to_table, translate_leaf,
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

#[derive(Clone)]
struct CachedSnapshot {
    generation: u64,
    override_mask: u64,
    native: Expression,
    opaque: Expression,
    gate: Arc<SelectivityGate>,
}

#[derive(Default)]
struct DynamicCache {
    /// Highest generation observed and its single shared selectivity gate.
    latest_gate: Option<(u64, Arc<SelectivityGate>)>,
    /// Most recent translated snapshot (never regresses to an older generation).
    snapshot: Option<CachedSnapshot>,
}

struct SharedDynamicState {
    expression: Arc<dyn PhysicalExpr>,
    /// Maps each projected column index to its slot in `compact_schema` (`usize::MAX` if absent).
    compact_projection: Arc<[usize]>,
    /// Compact Arrow schema containing only `cols` (never clones the full table schema).
    compact_schema: SchemaRef,
    /// Precomputed Vortex `DType` for `compact_schema`.
    compact_dtype: Option<DType>,
    projected_schema: SchemaRef,
    session: VortexSession,
    cached: Mutex<DynamicCache>,
}

impl SharedDynamicState {
    fn new(
        expression: Arc<dyn PhysicalExpr>,
        projection: &[usize],
        table_schema: &SchemaRef,
        projected_schema: &SchemaRef,
        cols: &[FieldOrdinal],
        session: &VortexSession,
    ) -> Self {
        let compact_fields: Vec<Arc<Field>> = cols
            .iter()
            .map(|c| Arc::clone(&table_schema.fields()[c.0]))
            .collect();
        let compact_schema = Arc::new(Schema::new_with_metadata(
            compact_fields,
            table_schema.metadata().clone(),
        ));
        let compact_dtype = session.arrow().from_arrow_schema(&compact_schema).ok();
        let compact_projection: Vec<usize> = projection
            .iter()
            .map(|&table_idx| {
                cols.iter()
                    .position(|c| c.0 == table_idx)
                    .unwrap_or(usize::MAX)
            })
            .collect();
        Self {
            expression,
            compact_projection: Arc::from(compact_projection),
            compact_schema,
            compact_dtype,
            projected_schema: Arc::clone(projected_schema),
            session: session.clone(),
            cached: Mutex::new(DynamicCache::default()),
        }
    }

    fn is_gate_disabled(&self, generation: u64) -> bool {
        self.cached
            .lock()
            .latest_gate
            .as_ref()
            .is_some_and(|(g, gate)| *g == generation && gate.is_disabled())
    }

    fn gate_for_generation(&self, generation: u64) -> Arc<SelectivityGate> {
        let mut cache = self.cached.lock();
        if let Some((g, gate)) = &cache.latest_gate {
            if *g == generation {
                return Arc::clone(gate);
            }
            if *g > generation {
                // Stale generation: never regress `latest_gate`.
                return Arc::new(SelectivityGate::default());
            }
        }
        let gate = Arc::new(SelectivityGate::default());
        cache.latest_gate = Some((generation, Arc::clone(&gate)));
        gate
    }

    fn store_snapshot(&self, snap: CachedSnapshot) -> CachedSnapshot {
        let mut cache = self.cached.lock();
        if let Some(existing) = &cache.snapshot {
            if existing.generation > snap.generation {
                // Never overwrite a newer generation with a stale snapshot.
                return snap;
            }
            if existing.generation == snap.generation
                && existing.override_mask == snap.override_mask
            {
                return existing.clone();
            }
        }
        cache.snapshot = Some(snap.clone());
        snap
    }

    // An opaque snapshot conjunct (e.g. a hash probe) should materialize
    // only its own columns, even if the live source declares more inputs.
    fn opaque_predicate(
        &self,
        conj: &Arc<dyn PhysicalExpr>,
        gate: &Arc<SelectivityGate>,
    ) -> Option<Expression> {
        let indices = input_indices(conj);
        if indices.is_empty() {
            return None;
        }
        let mut fields = Vec::with_capacity(indices.len());
        let mut inputs = Vec::with_capacity(indices.len());
        for &index in &indices {
            let compact_slot = *self.compact_projection.get(index)?;
            let compact_field = self.compact_schema.fields().get(compact_slot)?;
            let field = self.projected_schema.fields().get(index)?;
            fields.push(field.as_ref().clone().with_nullable(true));
            inputs.push(get_item(compact_field.name().as_str(), root()));
        }
        let mut options = physical_expr_options(
            conj,
            &Arc::new(Schema::new(fields)),
            &indices.into(),
            Arc::new(Field::new("predicate", DataType::Boolean, true)),
            DType::Bool(Nullability::Nullable),
        )?;
        let is_hash_lookup = expr_any(conj).is::<HashTableLookupExpr>();
        options.dynamic_hash_lookup = is_hash_lookup;
        if is_hash_lookup {
            options.selectivity_gate = Some(Arc::clone(gate));
        }
        Some(DataFusionExprFn.new_expr(options, inputs))
    }

    fn rewrite_to_inputs(&self, expr: Expression) -> VortexResult<Expression> {
        // Bind all column names simultaneously. Sequential replacements
        // alias a real column named "0" with the first dynamic input.
        Ok(expr
            .transform_down(|node| {
                if let Some(name) = node.as_opt::<GetItem>()
                    && node.child(0).is_root()
                    && let Some(slot) = self
                        .compact_schema
                        .fields()
                        .iter()
                        .position(|f| f.name().as_str() == name.as_ref())
                {
                    return Ok(VortexTransformed::yes(get_item(
                        input_field_name(slot),
                        root(),
                    )));
                }
                Ok(VortexTransformed::no(node))
            })?
            .into_inner())
    }

    fn snapshot(&self, scope: &DType) -> VortexResult<CachedSnapshot> {
        let generation = snapshot_generation(&self.expression);
        let mut override_mask = 0u64;
        if let Some(sf) = scope.as_struct_fields_opt() {
            for (slot_idx, orig_f) in self.compact_schema.fields().iter().enumerate() {
                if slot_idx < 64
                    && let Some(actual_dt) = sf.field_by_index(slot_idx)
                    && matches!(actual_dt, DType::Binary(_))
                    && matches!(orig_f.data_type(), DataType::FixedSizeBinary(_))
                {
                    override_mask |= 1u64 << slot_idx;
                }
            }
        }
        {
            let guard = self.cached.lock();
            if let Some(cached) = guard.snapshot.as_ref()
                && cached.generation == generation
                && cached.override_mask == override_mask
            {
                return Ok(cached.clone());
            }
        }

        let gate = self.gate_for_generation(generation);

        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(&self.expression)) else {
            return Ok(self.store_snapshot(CachedSnapshot {
                generation,
                override_mask,
                native: lit(true),
                opaque: lit(true),
                gate,
            }));
        };
        if let Some(l) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(l.value(), ScalarValue::Boolean(Some(false) | None))
        {
            return Ok(self.store_snapshot(CachedSnapshot {
                generation,
                override_mask,
                native: lit(false),
                opaque: lit(true),
                gate,
            }));
        }

        let scope_override = (override_mask != 0).then(|| {
            let override_fields: Vec<Arc<Field>> = self
                .compact_schema
                .fields()
                .iter()
                .enumerate()
                .map(|(slot_idx, orig_f)| {
                    if slot_idx < 64 && (override_mask & (1u64 << slot_idx)) != 0 {
                        Arc::new(Field::new(
                            orig_f.name(),
                            DataType::Binary,
                            orig_f.is_nullable(),
                        ))
                    } else {
                        Arc::clone(orig_f)
                    }
                })
                .collect();
            let schema =
                Schema::new_with_metadata(override_fields, self.compact_schema.metadata().clone());
            let dtype = self.session.arrow().from_arrow_schema(&schema).ok();
            (schema, dtype)
        });
        let (eff_schema, eff_dtype): (&Schema, Option<&DType>) = match &scope_override {
            Some((schema, dtype)) => (schema, dtype.as_ref()),
            None => (self.compact_schema.as_ref(), self.compact_dtype.as_ref()),
        };

        let mut native_parts: Vec<Expression> = Vec::new();
        let mut opaque_parts: Vec<Expression> = Vec::new();
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) || is_volatile(conj) {
                continue;
            }
            if let Some(l) = expr_any(conj).downcast_ref::<PhysicalLiteral>() {
                match l.value() {
                    ScalarValue::Boolean(Some(true)) => continue,
                    ScalarValue::Boolean(Some(false) | None) => {
                        return Ok(self.store_snapshot(CachedSnapshot {
                            generation,
                            override_mask,
                            native: lit(false),
                            opaque: lit(true),
                            gate,
                        }));
                    }
                    _ => {}
                }
            }
            // Keep HashTableLookupExpr in the separate opaque conjunct so
            // Scandal's EWMA filter ordering evaluates cheap native bounds first
            // and the selectivity circuit breaker can disable probing cleanly.
            if expr_any(conj).is::<HashTableLookupExpr>()
                && let Some(predicate) = self.opaque_predicate(conj, &gate)
            {
                opaque_parts.push(predicate);
                continue;
            }
            // For multi-key TopK (`(a > k) OR (a = k AND b < m)`), always emit the
            // single-column relaxed bound (`a >= k`) alongside the exact `OR` so zone
            // pruning and early filtering can eliminate non-qualifying rows on `a`
            // without reading `b`.
            let mut emitted_prefix = false;
            if let Some(or_bin) = expr_any(conj).downcast_ref::<PhysicalBinaryExpr>()
                && *or_bin.op() == Operator::Or
                && let Some((col, relaxed_op, sv)) =
                    extract_topk_lex_prefix_bound(or_bin, &self.compact_projection, eff_schema)
                && let Some(dtype) = eff_dtype
            {
                let col_name = eff_schema.field(col.0).name();
                let synthetic: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    Arc::new(PhysicalColumn::new(col_name, col.0)),
                    relaxed_op,
                    Arc::new(PhysicalLiteral::new(sv)),
                ));
                if let TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) =
                    translate_leaf(&synthetic, eff_schema, dtype, &self.session)
                {
                    native_parts.push(pred.expr().clone());
                    emitted_prefix = true;
                }
            }
            let translated = eff_dtype.and_then(|dtype| {
                let remapped =
                    remap_physical_expr_to_table(conj, &self.compact_projection, eff_schema)?;
                Some(translate_leaf(&remapped, eff_schema, dtype, &self.session))
            });
            match translated.unwrap_or(TranslatedFilter::Unsupported) {
                TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) => {
                    native_parts.push(pred.expr().clone());
                    continue;
                }
                TranslatedFilter::Unsupported => {
                    if emitted_prefix {
                        continue;
                    }
                }
            }

            if let Some(predicate) = self.opaque_predicate(conj, &gate) {
                opaque_parts.push(predicate);
            }
        }

        let native =
            self.rewrite_to_inputs(and_collect(native_parts).unwrap_or_else(|| lit(true)))?;
        let opaque =
            self.rewrite_to_inputs(and_collect(opaque_parts).unwrap_or_else(|| lit(true)))?;
        Ok(self.store_snapshot(CachedSnapshot {
            generation,
            override_mask,
            native,
            opaque,
            gate,
        }))
    }
}

#[derive(Copy, Clone, Debug)]
enum DynamicFilterKind {
    /// Cheap native comparisons / `BETWEEN` / TopK bounds.
    NativeBounds,
    /// Expensive opaque probes (`HashTableLookupExpr`) with selectivity circuit breaker.
    OpaqueLookup,
}

struct ScandalDynamicFilterSource {
    shared: Arc<SharedDynamicState>,
    kind: DynamicFilterKind,
}

impl fmt::Debug for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}({})", self.kind, self.shared.expression)
    }
}

impl fmt::Display for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.shared.expression, f)
    }
}

impl DynamicExpressionSource for ScandalDynamicFilterSource {
    fn generation(&self) -> u64 {
        let base = snapshot_generation(&self.shared.expression);
        match self.kind {
            DynamicFilterKind::NativeBounds => base,
            DynamicFilterKind::OpaqueLookup => {
                base.wrapping_mul(2) | u64::from(self.shared.is_gate_disabled(base))
            }
        }
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let snap = self.shared.snapshot(scope)?;
        match self.kind {
            DynamicFilterKind::NativeBounds => {
                find_between(snap.native.bind(scope)?).map(prepare_membership)
            }
            DynamicFilterKind::OpaqueLookup => {
                if snap.gate.is_disabled() {
                    return lit(true).bind(scope);
                }
                snap.opaque.bind(scope)
            }
        }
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
    let shared = Arc::new(SharedDynamicState::new(
        Arc::clone(dyn_expr),
        projection,
        table_schema,
        projected_schema,
        &cols,
        session,
    ));
    let native = PushedPredicate::new(
        dynamic_expression(
            Arc::new(ScandalDynamicFilterSource {
                shared: Arc::clone(&shared),
                kind: DynamicFilterKind::NativeBounds,
            }),
            inputs.clone(),
        ),
        cols.clone(),
    );
    let opaque = PushedPredicate::new(
        dynamic_expression(
            Arc::new(ScandalDynamicFilterSource {
                shared,
                kind: DynamicFilterKind::OpaqueLookup,
            }),
            inputs,
        ),
        cols,
    );
    Some(and_pushed_predicates(native, opaque))
}
