use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::Schema;
use arrow_schema::{FieldRef, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::{Column as PhysicalColumn, InListExpr, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::joins::HashTableLookupExpr;
use datafusion_functions::core::r#struct::StructFunc;
use parking_lot::Mutex;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::DType;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::Expression;
use vortex_expr::ScalarFnExprExt;
use vortex_expr::{get_item, root};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use super::expr_any;

/// Probe rows evaluated before a non-selective dynamic `HashTableLookupExpr`
/// short-circuits. Matches `vortex-datafusion` (`SAMPLE_ROWS = 1 << 20`).
pub(super) const HASH_LOOKUP_SAMPLE_ROWS: usize = 1 << 20;

/// Throwaway batches created to evaluate a DataFusion expression never need
/// string buffer compaction.
static OPAQUE_EXPORT_OPTS: LazyLock<ArrowExportOptions> =
    LazyLock::new(|| ArrowExportOptions::default().with(CompactBuffers(false)));

/// Advisory selectivity circuit breaker shared across workers for one dynamic
/// `HashTableLookupExpr` generation. Once tripped (>50% pass rate after
/// `HASH_LOOKUP_SAMPLE_ROWS`), row-level hash probing stops so we don't double-probe
/// alongside DataFusion's `HashJoinExec`.
#[derive(Default)]
pub(super) struct SelectivityGate {
    counts: Mutex<(usize, usize)>,
    disabled: AtomicBool,
}

impl SelectivityGate {
    #[inline]
    pub(super) fn is_disabled(&self) -> bool {
        self.disabled.load(Ordering::Relaxed)
    }

    pub(super) fn record(&self, seen: usize, kept: usize) {
        if self.is_disabled() || seen == 0 {
            return;
        }
        let mut counts = self.counts.lock();
        counts.0 = counts.0.saturating_add(seen);
        counts.1 = counts.1.saturating_add(kept);
        if counts.0 >= HASH_LOOKUP_SAMPLE_ROWS && counts.1 > counts.0 / 2 {
            self.disabled.store(true, Ordering::Relaxed);
        }
    }
}

pub(crate) fn opaque_expr(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    session: &VortexSession,
) -> DFResult<Option<Expression>> {
    let indices = input_indices(expr);
    let compact = Arc::new(schema.project(&indices)?);
    let field = expr.return_field(schema)?;
    let Ok(dtype) = session.arrow().from_arrow_field(field.as_ref()) else {
        return Ok(None);
    };
    let Some(options) = physical_expr_options(expr, &compact, &indices.into(), field, dtype) else {
        return Ok(None);
    };
    let inputs = compact
        .fields()
        .iter()
        .map(|field| get_item(field.name().as_str(), root()))
        .collect::<Vec<_>>();
    Ok(Some(DataFusionExprFn.new_expr(options, inputs)))
}

pub(super) fn input_indices(expr: &Arc<dyn PhysicalExpr>) -> Vec<usize> {
    let mut indices = collect_columns(expr)
        .into_iter()
        .map(|col| col.index())
        .collect::<Vec<_>>();
    indices.sort_unstable();
    indices.dedup();
    indices
}

#[derive(Clone)]
pub(super) struct PhysicalExprOptions {
    /// Remapped `PhysicalExpr` whose `Column` indices point directly into `0..eval_schema.fields().len()`.
    pub(super) expr: Arc<dyn PhysicalExpr>,
    /// Compact schema containing only the referenced columns.
    pub(super) eval_schema: SchemaRef,
    field: FieldRef,
    dtype: DType,
    /// Only a positive dynamic join filter may discard hash collisions.
    pub(super) dynamic_hash_lookup: bool,
    /// Optional selectivity circuit breaker for advisory `HashTableLookupExpr` probes.
    pub(super) selectivity_gate: Option<Arc<SelectivityGate>>,
    /// Original `PhysicalExpr` retained alive for ABA-safe `Arc::ptr_eq` / `Hash` identity.
    orig_expr: Arc<dyn PhysicalExpr>,
    input_proj_indices: Arc<[usize]>,
}

impl fmt::Debug for PhysicalExprOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PhysicalExprOptions")
            .field("expr", &format_args!("{}", self.expr))
            .field("input_proj_indices", &self.input_proj_indices)
            .finish()
    }
}

impl fmt::Display for PhysicalExprOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expr, f)
    }
}

impl PartialEq for PhysicalExprOptions {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.orig_expr, &other.orig_expr)
            && self.dynamic_hash_lookup == other.dynamic_hash_lookup
            && self.selectivity_gate.as_ref().map(Arc::as_ptr)
                == other.selectivity_gate.as_ref().map(Arc::as_ptr)
            && self.input_proj_indices == other.input_proj_indices
            && self.eval_schema == other.eval_schema
            && self.field == other.field
            && self.dtype == other.dtype
    }
}

impl Eq for PhysicalExprOptions {}

impl Hash for PhysicalExprOptions {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.orig_expr) as *const () as usize).hash(state);
        self.input_proj_indices.hash(state);
        self.dynamic_hash_lookup.hash(state);
        self.selectivity_gate
            .as_ref()
            .map(|gate| Arc::as_ptr(gate) as usize)
            .hash(state);
    }
}

pub(super) fn physical_expr_options(
    conj: &Arc<dyn PhysicalExpr>,
    eval_schema: &SchemaRef,
    input_proj_indices: &Arc<[usize]>,
    field: FieldRef,
    dtype: DType,
) -> Option<PhysicalExprOptions> {
    let mut valid = true;
    let remapped = Arc::clone(conj)
        .transform_down(|node| {
            if let Some(col) = expr_any(&node).downcast_ref::<PhysicalColumn>() {
                let Some(compact_idx) = input_proj_indices.iter().position(|&p| p == col.index())
                else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let new_col: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(col.name(), compact_idx));
                return Ok(Transformed::yes(new_col));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    valid.then(|| PhysicalExprOptions {
        expr: remapped.data,
        dynamic_hash_lookup: false,
        selectivity_gate: None,
        eval_schema: Arc::clone(eval_schema),
        field,
        dtype,
        orig_expr: Arc::clone(conj),
        input_proj_indices: Arc::clone(input_proj_indices),
    })
}

#[derive(Clone, Debug)]
pub(super) struct DataFusionExprFn;

/// Returns `true` if any node in `expr` is an opaque [`DataFusionExprFn`] that would require an
/// Arrow↔Vortex roundtrip per batch.
pub(crate) fn expr_contains_opaque(expr: &Expression) -> bool {
    expr.contains::<DataFusionExprFn>().unwrap_or(false)
}

impl ScalarFnVTable for DataFusionExprFn {
    type Options = PhysicalExprOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.df.physical_expr");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("DataFusionExprFn is an in-memory host function")
    }

    fn arity(&self, options: &Self::Options) -> Arity {
        Arity::Exact(options.eval_schema.fields().len())
    }

    fn child_name(&self, _options: &Self::Options, child_idx: usize) -> ChildName {
        ChildName::from(Arc::<str>::from(format!("col_{child_idx}")))
    }

    fn return_dtype(&self, options: &Self::Options, _arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(options.dtype.clone())
    }

    fn supports(&self, _supports: SupportsFn<'_>, options: &Self::Options, args: &[DType]) -> bool {
        args.len() == options.eval_schema.fields().len()
    }

    /// DataFusion probes a build table or a literal set of key tuples.
    /// Only direct keys are safe to evaluate ahead of their join.
    fn is_infallible(&self, options: &Self::Options) -> bool {
        let column = |key: &Arc<dyn PhysicalExpr>| key.is::<PhysicalColumn>();
        if let Some(lookup) = options.expr.downcast_ref::<HashTableLookupExpr>() {
            return lookup.children().into_iter().all(column);
        }
        if let Some(list) = options.expr.downcast_ref::<InListExpr>()
            && let Some(tuple) =
                ScalarFunctionExpr::try_downcast_func::<StructFunc>(list.expr().as_ref())
        {
            return tuple.args().iter().all(column)
                && list.list().iter().all(|value| value.is::<Literal>());
        }
        false
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        if let Some(gate) = &options.selectivity_gate
            && gate.is_disabled()
        {
            return Ok(
                ConstantArray::new(Scalar::bool(true, options.dtype.nullability()), len)
                    .into_array(),
            );
        }
        let fields = options.eval_schema.fields();
        let mut columns: Vec<arrow_array::ArrayRef> = Vec::with_capacity(fields.len());
        for (arg_idx, target_field) in fields.iter().enumerate() {
            let vx_arr = args.get(arg_idx)?;
            columns.push(vx_arr.execute_arrow_with_options(
                Some(target_field.as_ref()),
                &OPAQUE_EXPORT_OPTS,
                ctx,
            )?);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&options.eval_schema),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(len)),
        )
        .map_err(|e| vortex_err!("DataFusion expression RecordBatch build failed: {e}"))?;
        let result = options
            .expr
            .evaluate(&batch)
            .and_then(|value| value.into_array_of_size(len))
            .map_err(|e| vortex_err!("DataFusion expression evaluation failed: {e}"))?;
        if let Some(gate) = &options.selectivity_gate
            && let Some(bools) = result.as_boolean_opt()
        {
            gate.record(len, bools.true_count());
        }
        ctx.session()
            .arrow()
            .from_arrow_array(result, options.field.as_ref())
    }
}
