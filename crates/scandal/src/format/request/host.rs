//! Cloneable host input, independent of physical snapshot and execution.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use super::{ExpansionRequest, ScanHints, ScanRequirements};
use crate::compile::{ScanMasks, ScanProgram};
use crate::plan::{
    AggRequest, BoundExpression, ColumnSelection, DeleteSource, Emit, FieldMask, FieldMaskExt,
    FieldOrdinal,
};

/// Request semantics that survive a restart. The compiled expression tree owns
/// every filter, output expression and projection dependency. A table type
/// resolves names when a file exposes a different schema.
#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub(crate) program: Arc<ScanProgram>,
    pub(super) table_dtype: Option<DType>,
    /// What the engine needs of the plan: a format honours each or fails the plan.
    pub requirements: ScanRequirements,
    /// How the engine would like the plan laid out: a format may ignore any of it.
    pub hints: ScanHints,
    /// Rows deleted from the file by something outside it (an Iceberg deletion vector, say), as
    /// zero-based physical ordinals in the original file, before any filtering.
    ///
    /// A format applies them to whatever part of the file it plans, wrapping each chunk it keeps
    /// in a [`crate::plan::Plan::deleted`] over [`ChunkDeletes`] so pruning still works. A format
    /// that cannot place its chunks in file rows must fail the plan rather than ignore them.
    ///
    /// [`ChunkDeletes`]: crate::plan::ChunkDeletes
    pub deletes: Option<Arc<dyn DeleteSource>>,
}

impl ScanRequest {
    pub(crate) fn from_program(program: Arc<ScanProgram>) -> Self {
        Self {
            program,
            table_dtype: None,
            requirements: ScanRequirements::default(),
            hints: ScanHints::default(),
            deletes: None,
        }
    }

    /// Compile once with the default expression rules. Clones share the
    /// compiled program and its dynamic inputs, with independent snapshot options.
    ///
    /// ```
    /// use scandal::format::DirectorySnapshot;
    /// use scandal::operator::scan::{PreparedScan, ScanOrder, ScanRequest};
    /// use scandal::plan::{BoundExpression, Emit};
    /// use vortex_error::VortexResult;
    ///
    /// fn prepare(snapshot: &DirectorySnapshot, filter: Option<BoundExpression>, emit: Emit)
    ///     -> VortexResult<PreparedScan>
    /// {
    ///     snapshot.prepare(ScanRequest::new(filter, emit), ScanOrder::Unordered)
    /// }
    /// ```
    #[must_use]
    pub fn new(filter: Option<BoundExpression>, emit: Emit) -> Self {
        Self::from_program(Arc::new(ScanProgram::compile_emit(filter, emit)))
    }

    /// Compile with extension rules registered on this session. Execution
    /// resources arrive at start. The planner captures predicates on demand.
    #[must_use]
    pub fn new_with_session(
        filter: Option<BoundExpression>,
        emit: Emit,
        session: &VortexSession,
    ) -> Self {
        Self::from_program(Arc::new(ScanProgram::compile_emit_with_session(
            filter, emit, session,
        )))
    }

    /// Compile with session rules and an explicit host recheck contract.
    /// For projections the host must recheck `advisory` on returned rows.
    /// Aggregation and unnesting always enforce both filters.
    /// Required terms always win, including duplicates and dynamic predicates.
    #[must_use]
    pub fn new_with_advisory_filter(
        required: Option<BoundExpression>,
        advisory: Option<BoundExpression>,
        emit: Emit,
        session: &VortexSession,
    ) -> Self {
        Self::from_program(Arc::new(ScanProgram::compile_with_advisory_filter(
            required, advisory, emit, session,
        )))
    }

    /// Preserve explicit input column masks when deriving a projection.
    pub fn project_columns(
        dtype: &DType,
        filter: Option<BoundExpression>,
        columns: ColumnSelection,
    ) -> VortexResult<Self> {
        Ok(Self::from_program(Arc::new(ScanProgram::compile_columns(
            dtype, filter, columns, None,
        )?)))
    }

    /// Project columns with the expression rules registered on this session.
    pub fn project_columns_with_session(
        dtype: &DType,
        filter: Option<BoundExpression>,
        columns: ColumnSelection,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        Ok(Self::from_program(Arc::new(ScanProgram::compile_columns(
            dtype,
            filter,
            columns,
            Some(session),
        )?)))
    }

    /// Preserve explicit nested field masks when deriving a projection.
    pub fn project_masks(
        dtype: &DType,
        filter: Option<BoundExpression>,
        masks: &[FieldMask],
    ) -> VortexResult<Self> {
        Ok(Self::from_program(Arc::new(ScanProgram::compile_masks(
            dtype, filter, masks, None,
        )?)))
    }

    /// Project masks with the expression rules registered on this session.
    pub fn project_masks_with_session(
        dtype: &DType,
        filter: Option<BoundExpression>,
        masks: &[FieldMask],
        session: &VortexSession,
    ) -> VortexResult<Self> {
        Ok(Self::from_program(Arc::new(ScanProgram::compile_masks(
            dtype,
            filter,
            masks,
            Some(session),
        )?)))
    }

    /// Permit arbitrary merge order only for measures the host accepts under
    /// all evaluation trees, including combinations of metadata and decoded rows.
    /// Floating sums can change even between finite, infinite and NaN results.
    /// The accumulator width and handling of empty input are unchanged.
    #[must_use]
    pub fn with_reorderable_aggregates(mut self, accepts: impl Fn(&AggRequest) -> bool) -> Self {
        Arc::make_mut(&mut self.program).set_reorderable_aggregates(accepts);
        self
    }

    /// The normalized output, including any scalar or grouped measures.
    #[must_use]
    pub fn emit(&self) -> &Emit {
        self.program.emit()
    }

    /// Default batch schema. Scalar reductions deliver batches only with `start_partials`.
    #[must_use]
    pub fn expected_output_dtype(&self) -> Option<DType> {
        self.program.expected_output_dtype()
    }

    /// Input dependencies for hosts that plan read-ahead. Each filter mask
    /// corresponds to one conjunct, including predicates with no field reads.
    #[must_use]
    pub fn input_masks(&self) -> &ScanMasks {
        self.program.masks()
    }

    /// Input columns needed to decode this output after filtering.
    #[must_use]
    pub fn decode_columns(&self) -> &ColumnSelection {
        &self.program.masks().output_cols
    }

    /// Top-level columns referenced by dynamic filter conjuncts. Hosts can
    /// request per-zone statistics on these columns before expansion.
    #[must_use]
    pub fn dynamic_filter_columns(&self) -> Vec<FieldOrdinal> {
        let dtype = self.program.root_dtype().or(self.table_dtype.as_ref());
        let mut columns = Vec::new();
        for (conjunct, update) in self
            .program
            .conjuncts()
            .iter()
            .zip(self.program.dyn_updates().iter())
        {
            if update.is_none() {
                continue;
            }
            if let Some(ids) = conjunct.filter_cols.indices() {
                columns.extend_from_slice(ids);
            } else if let Some(dtype) = dtype {
                let masks = conjunct.filter_cols.to_field_masks(dtype);
                columns.extend(
                    masks
                        .resolve_struct_indices(dtype)
                        .into_iter()
                        .map(FieldOrdinal),
                );
            }
        }
        columns.sort_unstable();
        columns.dedup();
        columns
    }

    /// Resolve the compiled dependencies against a table schema before file expansion.
    #[must_use]
    pub fn with_table_dtype(mut self, dtype: DType) -> Self {
        self.table_dtype = Some(dtype);
        self
    }

    /// Replaces what the request needs of the plan.
    #[must_use]
    pub fn with_requirements(mut self, requirements: ScanRequirements) -> Self {
        self.requirements = requirements;
        self
    }

    /// Replaces how the request would like the plan laid out.
    #[must_use]
    pub fn with_hints(mut self, hints: ScanHints) -> Self {
        self.hints = hints;
        self
    }

    /// Deletes `deletes`, in file row ordinals, from the planned file.
    #[must_use]
    pub fn with_deletes(mut self, deletes: Arc<dyn DeleteSource>) -> Self {
        self.deletes = Some(deletes);
        self
    }

    /// Both direct execution and a standalone expansion must preserve
    /// input ordinals when the output expression reads them.
    pub(crate) fn require_output_positions(&mut self) {
        self.requirements.row_address |= self.program.emit.depends_on_row_idx();
    }

    /// Snapshot predicates for a standalone format operation, outside a scan.
    /// Reuse the result for every file in the operation. Call again to see
    /// later dynamic updates. Regular scans capture their own generations.
    #[must_use]
    pub fn for_expansion(&self, session: &VortexSession) -> ExpansionRequest {
        let mut request = self.clone();
        request.require_output_positions();
        let mut expansion = request.for_execution(session);
        expansion.snapshot_predicates();
        expansion
    }

    /// Workers bind the open predicates when planning the first subtree
    /// of a generation. Do not read a live predicate just to discard it.
    pub(crate) fn for_execution(self, session: &VortexSession) -> ExpansionRequest {
        ExpansionRequest {
            require_exact_schema: false,
            require_field_sources: false,
            open: None,
            session: session.clone(),
            request: self,
            demand: None,
            bound_merge_strategies: None,
            index_probes: None,
            evidence_policy: Default::default(),
            pruned: None,
            extensions: Arc::default(),
        }
    }
}
