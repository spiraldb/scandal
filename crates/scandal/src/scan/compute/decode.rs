use vortex_array::arrays::StructArray;
use vortex_array::dtype::{FieldNames, FieldPath};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

mod layout;
mod structure;

use super::DecodeCache;
use crate::compile::ScanProgram;
use crate::morsel::CanonicalSlots;
use crate::plan::{
    ColumnSelection, DecodeContext, FieldMask, FieldMaskExt, Plan, ReadBuffers, RowSet,
};
use crate::scan::planner::expansion::DeleteAction;

use super::{ComputeSnapshot, MorselExecution, PlanPath, PlanStep, masks_for_plan};

pub(crate) fn decode_column_plan(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    decode_plan_with_masks(
        execution,
        snapshot,
        plan,
        rows,
        buffers,
        &[FieldMask::All],
        false,
        exec_ctx,
    )
}

/// No fields are owed. Supply just the cardinality for expressions
/// such as constants that can be evaluated without physical inputs.
pub(super) fn rows_only(rows: &RowSet) -> VortexResult<ArrayRef> {
    Ok(StructArray::try_new(
        FieldNames::empty(),
        Vec::new(),
        usize::try_from(rows.len())?,
        Validity::NonNullable,
    )?
    .into_array())
}

pub(super) fn decode_plan_with_cols(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    rows: &RowSet,
    buffers: &ReadBuffers,
    project_cols: &ColumnSelection,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let plan = execution.morsel.plan.as_ref();
    // A projected struct can still owe its parent validity. For other
    // roots an empty selection didn't request any physical inputs.
    if project_cols.is_empty() && !matches!(plan, Plan::Struct { .. }) {
        return rows_only(rows);
    }
    let masks = masks_for_plan(plan, project_cols);
    let root_path = FieldPath::root();
    let plan_path = PlanPath::root();
    decode_selection(
        &mut execution.decode_cache,
        DecodeBindings {
            // Projection consumes the final decoded struct. Aggregates can
            // reuse inputs across multiple independently scoped projections.
            cache_root_fields: !matches!(
                snapshot.bindings.program.emit(),
                crate::plan::Emit::Project(_)
            ),
            ..DecodeBindings::scan(snapshot)
                .with_shared_owner(execution.morsel.subtree_context.owner_span_start.is_some())
        },
        plan,
        rows,
        buffers,
        &masks,
        &plan_path,
        Some(&root_path),
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_plan_with_masks(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    masks: &[FieldMask],
    is_root: bool,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let root_path = FieldPath::root();
    let plan_path = if is_root {
        PlanPath::root()
    } else {
        PlanPath::sub_root()
    };
    decode_plan_at_plan_path(
        execution,
        snapshot,
        plan,
        rows,
        buffers,
        masks,
        &plan_path,
        is_root.then_some(&root_path),
        exec_ctx,
    )
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_plan_at_plan_path(
    execution: &mut MorselExecution,
    snapshot: &ComputeSnapshot,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    cur_path: Option<&FieldPath>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    decode_selection(
        &mut execution.decode_cache,
        DecodeBindings::scan(snapshot)
            .with_shared_owner(execution.morsel.subtree_context.owner_span_start.is_some()),
        plan,
        rows,
        buffers,
        masks,
        plan_path,
        cur_path,
        exec_ctx,
    )
}

/// Scans bind logical slots and expression-specific dictionary policy.
/// Positional consumers only need the physical dictionary cache.
#[derive(Clone, Copy)]
pub(super) struct DecodeBindings<'a> {
    cache_root_fields: bool,
    shared_owner: bool,
    pub(super) skip_root_validity: bool,
    pub(super) canonical_slots: Option<&'a CanonicalSlots>,
    pub(super) program: Option<&'a ScanProgram>,
}

impl<'a> DecodeBindings<'a> {
    pub(super) fn scan(snapshot: &'a ComputeSnapshot) -> Self {
        Self {
            cache_root_fields: true,
            shared_owner: false,
            skip_root_validity: false,
            canonical_slots: Some(&snapshot.bindings.dictionaries.values),
            program: Some(&snapshot.bindings.program),
        }
    }

    pub(super) const fn with_shared_owner(mut self, shared_owner: bool) -> Self {
        self.shared_owner = shared_owner;
        self
    }

    #[cfg(feature = "merge")]
    pub(super) const fn without_root_validity(mut self) -> Self {
        self.skip_root_validity = true;
        self
    }

    fn project_leaf(
        self,
        array: ArrayRef,
        masks: &[FieldMask],
        is_root: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if self.program.is_some() {
            return crate::plan::projection::project_leaf(array, masks, is_root, ctx);
        }
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(array);
        }
        let output = masks.project_dtype(array.dtype());
        crate::plan::projection::project_array(array, &output, true, ctx)
    }

    #[cfg(any(feature = "probe", feature = "merge"))]
    pub(super) fn positional() -> Self {
        Self {
            canonical_slots: None,
            cache_root_fields: false,
            shared_owner: false,
            skip_root_validity: false,
            program: None,
        }
    }
}

#[expect(clippy::too_many_arguments)]
pub(super) fn decode_selection(
    decode_cache: &mut DecodeCache,
    bindings: DecodeBindings<'_>,
    plan: &Plan,
    rows: &RowSet,
    buffers: &ReadBuffers,
    masks: &[FieldMask],
    plan_path: &PlanPath,
    cur_path: Option<&FieldPath>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut decoder = Decoder {
        cache: decode_cache,
        bindings,
        buffers,
        ctx: exec_ctx,
    };
    decoder.decode(
        plan,
        DecodeScope {
            rows,
            masks,
            path: plan_path,
            field: cur_path,
        },
    )
}

/// Resources shared across one traversal, including across changes of row domain.
struct Decoder<'a> {
    cache: &'a mut DecodeCache,
    bindings: DecodeBindings<'a>,
    buffers: &'a ReadBuffers,
    ctx: &'a mut ExecutionCtx,
}

/// Physical cache identity follows the plan path. Logical field paths exist
/// only where the scan can associate an expression with this projection.
#[derive(Clone, Copy)]
struct DecodeScope<'a> {
    rows: &'a RowSet,
    masks: &'a [FieldMask],
    path: &'a PlanPath,
    field: Option<&'a FieldPath>,
}

impl<'a> DecodeScope<'a> {
    fn is_root(self) -> bool {
        self.field.is_some_and(FieldPath::is_root)
    }

    /// Validity, dictionary codes and dictionary values are physical inputs.
    /// They have no independent expression or nested canonicalization policy.
    fn physical(rows: &'a RowSet, masks: &'a [FieldMask], path: &'a PlanPath) -> Self {
        Self {
            rows,
            masks,
            path,
            field: None,
        }
    }
}

impl Decoder<'_> {
    fn decode(&mut self, plan: &Plan, scope: DecodeScope<'_>) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Empty { dtype } => {
                let array = Canonical::try_empty(dtype)?.into_array();
                self.bindings
                    .project_leaf(array, scope.masks, scope.is_root(), self.ctx)
            }
            Plan::Leaf(leaf) => {
                let mut cx = DecodeContext::new(&mut self.cache.col_cache)
                    .with_shared_owner(self.bindings.shared_owner);
                let array = leaf.decode(scope.rows, self.buffers, &mut cx)?;
                self.bindings
                    .project_leaf(array, scope.masks, scope.is_root(), self.ctx)
            }
            Plan::Struct { fields, row_count } => {
                self.structure(scope, fields.as_ref(), *row_count)
            }
            Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Preloaded(restriction),
            } => {
                restriction.validate(data)?;
                if restriction.apply(scope.rows).len() != scope.rows.len() {
                    vortex_bail!("Nested request selection cannot shift positions within a column")
                }
                self.decode(data, scope)
            }
            Plan::Visibility {
                data,
                visibility: crate::plan::RowVisibility::Deferred(deletes),
            } => {
                if !matches!(
                    DeleteAction::choose(deletes.preloaded(), scope.rows),
                    DeleteAction::Keep(kept) if kept.len() == scope.rows.len()
                ) {
                    vortex_bail!(
                        "Nested deletes cannot remove or shift selected positions within a column"
                    )
                }
                self.decode(data, scope)
            }
            Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => self.decode(data, scope),
            Plan::Concat(seq) => self.concat(scope, seq),
            Plan::Dict {
                codes,
                values,
                coverage,
                share_id,
                ..
            } => self.dictionary(
                scope,
                codes,
                values,
                *share_id,
                coverage.covers(codes, values),
            ),
            Plan::List {
                row_count,
                dtype,
                elements,
                ..
            } => self.list(scope, *row_count, dtype, elements),
            Plan::AsyncLeaf(_) => {
                if let Some(arr) = self.cache.async_leaf(scope.path, scope.rows, scope.masks) {
                    return Ok(arr.clone());
                }
                vortex_bail!("Internal error: AsyncLeafNode cache miss in ComputeWork::execute")
            }
            Plan::Lazy(_) => {
                vortex_bail!("A lazy child must be expanded before positional column decoding")
            }
        }
    }
}
