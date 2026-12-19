//! Dynamic column-parallel decode fallback for low-row-concurrency projections.
//!
//! One projection read batch can feed several independent column decoders.
//! Participating tasks dynamically claim columns via an atomic cursor (avoiding
//! static cost-blind striding), and the final participant continues projection.
//! Supports `Plan::Leaf`, `Plan::Concat`, `Plan::Zoned`, `Plan::Indexed`, and
//! `Plan::Dict` root columns.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use vortex_array::dtype::FieldPath;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use super::decode::{DecodeBindings, decode_selection};
use super::fields::ProjectedFields;
use super::{
    ComputeOutcome, ComputeOutput, ComputeSnapshot, ComputeTask, DecodeCache, MorselExecution,
    PlanPath, PlanStep, ReadyCompute, dtype_contains_list, masks_for_plan,
};
use crate::plan::{ColumnSelection, FieldMask, PartitionSequence, Plan, ReadBuffers, SlotId};

struct Column {
    index: usize,
    slot: SlotId,
    plan: Arc<Plan>,
    path: Option<FieldPath>,
    output: OnceLock<ArrayRef>,
}

struct Projection {
    snapshot: ComputeSnapshot,
    execution: MorselExecution,
    buffers: ReadBuffers,
    columns: Vec<Column>,
    next_column: AtomicUsize,
}

pub(in crate::scan) struct ColumnTask {
    projection: Arc<Projection>,
}

impl ColumnTask {
    pub(super) fn session(&self) -> &VortexSession {
        &self.projection.snapshot.bindings.session
    }

    pub(super) fn execute(self, ctx: &mut ExecutionCtx) -> VortexResult<ComputeOutput> {
        let shared = &self.projection;
        let rows = &shared.execution.morsel.live_rows;
        let shared_owner = shared
            .execution
            .morsel
            .subtree_context
            .owner_span_start
            .is_some();
        loop {
            let idx = shared.next_column.fetch_add(1, Ordering::Relaxed);
            let Some(field) = shared.columns.get(idx) else {
                break;
            };
            let array = match decode_selection(
                &mut DecodeCache::default(),
                DecodeBindings::scan(&shared.snapshot).with_shared_owner(shared_owner),
                &field.plan,
                rows,
                &shared.buffers,
                &[FieldMask::All],
                &PlanPath::root().push(PlanStep::Field(field.index)),
                field.path.as_ref(),
                true,
                ctx,
            ) {
                Ok(array) => array,
                Err(err) => {
                    // Stop sibling workers from decoding remaining columns of a failed morsel.
                    shared.next_column.store(usize::MAX, Ordering::Relaxed);
                    return Err(err);
                }
            };
            field
                .output
                .set(array)
                .map_err(|_| vortex_err!("duplicate column decode"))?;
        }

        // All task handles exist before publication. Exactly one successful
        // participant can take the projection, even on concurrent completion.
        let Some(Projection {
            snapshot,
            mut execution,
            buffers,
            columns,
            ..
        }) = Arc::into_inner(self.projection)
        else {
            return Ok(ComputeOutput {
                expansion_permit: None,
                storage_bytes_read: 0,
                outcome: Box::new(ComputeOutcome::ColumnReady),
            });
        };
        for column in columns {
            let Some(array) = column.output.into_inner() else {
                // A failed sibling owns its error. Never replace it with
                // a secondary assembly error or emit a partial batch.
                return Ok(ComputeOutput {
                    expansion_permit: None,
                    storage_bytes_read: 0,
                    outcome: Box::new(ComputeOutcome::ColumnReady),
                });
            };
            execution.decode_cache.col_cache.insert(
                column.slot,
                execution.morsel.live_rows.clone(),
                array,
            );
        }
        Ok(ComputeOutput {
            expansion_permit: execution
                .morsel
                .subtree_context
                .resources
                .expansion_permit
                .clone(),
            storage_bytes_read: execution.storage_bytes_read,
            outcome: Box::new(execution.decode_output(&snapshot, &buffers, ctx)?),
        })
    }
}

fn is_independently_decodable(plan: &Plan) -> bool {
    match plan {
        Plan::Leaf(_) => true,
        Plan::Concat(PartitionSequence::Stored(list)) => list
            .iter()
            .all(|child| is_independently_decodable(child.as_ref())),
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => is_independently_decodable(data),
        Plan::Dict { codes, values, .. } => {
            is_independently_decodable(codes) && is_independently_decodable(values)
        }
        _ => false,
    }
}

impl ReadyCompute {
    /// Only independently decodable, complete root columns can enter the
    /// slot cache. Preserve the normal traversal for partial or packed fields,
    /// multi-stage lists and any projection with unresolved predicates.
    pub(in crate::scan) fn column_tasks(
        snapshot: ComputeSnapshot,
        execution: MorselExecution,
        buffers: ReadBuffers,
        selection: &ColumnSelection,
        workers: usize,
    ) -> VortexResult<Vec<Self>> {
        let columns = Self::independent_columns(&snapshot, &execution, selection)?;
        let participants = columns.len().min(workers);
        if participants < 2 {
            return Ok(vec![Self::new(
                snapshot,
                execution,
                buffers,
                super::MorselOperation::Decode,
            )]);
        }
        let delivery_row_start = execution.morsel.delivery_row_range().start;
        let projection = Arc::new(Projection {
            snapshot,
            execution,
            buffers,
            columns,
            next_column: AtomicUsize::new(0),
        });
        Ok((0..participants)
            .map(|_| Self {
                unlocks_io: false,
                delivery_row_start,
                task: ComputeTask::Columns(ColumnTask {
                    projection: Arc::clone(&projection),
                }),
            })
            .collect())
    }

    fn independent_columns(
        snapshot: &ComputeSnapshot,
        execution: &MorselExecution,
        selection: &ColumnSelection,
    ) -> VortexResult<Vec<Column>> {
        let Plan::Struct { fields, row_count } = execution.morsel.plan.as_ref() else {
            return Ok(Vec::new());
        };
        let masks = masks_for_plan(&execution.morsel.plan, selection);
        let root = FieldPath::root();
        let projected = ProjectedFields::resolve(
            fields.as_ref(),
            *row_count,
            &masks,
            Some(&root),
            Some(&snapshot.bindings.program),
        )?;
        let mut columns = Vec::new();
        for (index, child) in &projected.singles {
            let field = projected.field(*index)?;
            let Some(slot) = field.slot else { continue };
            if execution
                .decode_cache
                .col_cache
                .has(slot, &execution.morsel.live_rows)
                || dtype_contains_list(child.dtype())
                || !is_independently_decodable(child.as_ref())
                || super::ReadGoal::Decode.needs_stage(child, &field.masks)
            {
                continue;
            }
            columns.push(Column {
                index: *index,
                slot,
                plan: Arc::clone(child),
                path: field.path,
                output: OnceLock::new(),
            });
        }
        Ok(columns)
    }
}
