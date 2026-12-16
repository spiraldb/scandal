//! Select the physical fields and legal shortcuts at the current proof boundary.

use std::borrow::Cow;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::metadata_aggregates::ResidualAggregateRows;
use crate::compile::program::ResidualConjuncts;
use crate::compile::{ScanMasks, ScanProgram};
use crate::plan::{ColumnSelection, Emit, FieldMaskOps, PartitionSequence, Plan};
use crate::scan::Morsel;
use crate::scan::compute::{dtype_contains_list, peel_dict_plan, resolve_path_in_plan};
use crate::scan::unnest::{UnnestListTarget, try_resolve_unnest_list_target};

/// A shortcut may decline at execution time. The fallback always reads `columns`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum Projection {
    Decode,
    RowsOnly,
    MetadataAggregates,
    MetadataGroups,
}

/// A resolved physical list keeps its cursor even if a new generation
/// requires decoding the parent first. The purpose travels with the I/O.
#[derive(Debug)]
pub(crate) enum ProjectInput {
    Output(ColumnSelection),
    Parents {
        columns: ColumnSelection,
        target: Box<UnnestListTarget>,
    },
}

impl ProjectInput {
    pub(in crate::scan) fn columns(&self) -> &ColumnSelection {
        match self {
            Self::Output(columns) | Self::Parents { columns, .. } => columns,
        }
    }
}

pub(in crate::scan) struct FieldDemand {
    pub(in crate::scan) columns: ColumnSelection,
    pub(in crate::scan) projection: Projection,
}

impl FieldDemand {
    /// Look ahead only to measures still owed by this subtree. Rebuild the
    /// union from surviving expressions so shared inputs remain available.
    pub(in crate::scan) fn payload<'a>(
        program: &'a ScanProgram,
        morsel: &Morsel,
    ) -> Cow<'a, ColumnSelection> {
        Self::payload_for(
            program,
            morsel.plan.dtype(),
            &morsel.subtree_context.residual_aggregate_rows,
        )
    }

    pub(super) fn payload_for<'a>(
        program: &'a ScanProgram,
        dtype: &DType,
        demand: &ResidualAggregateRows,
    ) -> Cow<'a, ColumnSelection> {
        if demand.uses_common_selection() {
            return Cow::Borrowed(&program.masks.output_cols);
        }
        Cow::Owned(ScanMasks::aggregate_columns(
            program
                .aggregates()
                .iter()
                .enumerate()
                .filter_map(|(slot, request)| demand.outstanding(slot).then_some(request)),
            dtype,
        ))
    }

    pub(in crate::scan) fn filter_first(plan: &Plan, residual: bool) -> bool {
        residual
            && (matches!(
                plan,
                Plan::Struct { .. } | Plan::Leaf(_) | Plan::AsyncLeaf(_)
            ) || peel_dict_plan(plan).is_some())
    }

    pub(in crate::scan) fn physical_list(
        program: &ScanProgram,
        plan: &Arc<Plan>,
        residuals: ResidualConjuncts<'_>,
    ) -> VortexResult<Option<(UnnestListTarget, Option<ColumnSelection>)>> {
        let Some(spec) = program.unnest_spec() else {
            return Ok(None);
        };
        let Some(target) = try_resolve_unnest_list_target(plan, &spec.list_path)? else {
            return Ok(None);
        };
        let parents = residuals.any_remaining().then(|| {
            program.masks.with_filters(
                &ColumnSelection::from_indices(Vec::new()),
                plan.dtype(),
                residuals.remaining(),
            )
        });
        Ok(Some((target, parents)))
    }

    /// Keep projection reads and decoded fallback on the same field mask.
    /// Only a mix of discharged and outstanding slots needs a new union.
    pub(in crate::scan) fn residual_columns<'a>(
        program: &'a ScanProgram,
        dtype: &DType,
        residuals: ResidualConjuncts<'_>,
    ) -> Cow<'a, ColumnSelection> {
        if residuals.has_discharged() {
            Cow::Owned(program.masks.with_filters(
                &program.masks.output_cols,
                dtype,
                residuals.remaining(),
            ))
        } else {
            Cow::Borrowed(&program.masks.total_cols)
        }
    }

    pub(in crate::scan) fn choose(
        program: &ScanProgram,
        dtype: &DType,
        residuals: ResidualConjuncts<'_>,
    ) -> Self {
        if residuals.any_remaining() {
            return Self {
                columns: Self::residual_columns(program, dtype, residuals).into_owned(),
                projection: Projection::Decode,
            };
        }

        let columns = program.masks.output_cols.clone();
        let projection = match program.emit() {
            Emit::Aggregate { keys, .. } if !keys.is_empty() => Projection::MetadataGroups,
            Emit::Aggregate { .. } if columns.is_empty() => Projection::RowsOnly,
            Emit::Aggregate { .. } => Projection::MetadataAggregates,
            Emit::Project(_) | Emit::Unnest(_) => Projection::Decode,
        };
        Self {
            columns,
            projection,
        }
    }

    /// Recheck coverage after zone aggregation, which may already have consumed some rows.
    /// A DISTINCT on values alone is valid only when every value is referenced by a live code.
    pub(in crate::scan) fn distinct_values(
        program: &ScanProgram,
        plan: &Arc<Plan>,
        live_rows: u64,
    ) -> VortexResult<Option<(Arc<Plan>, DType)>> {
        if !program.conjuncts.is_empty()
            || live_rows == 0
            || plan.row_domain().exact_rows() != Some(live_rows)
        {
            return Ok(None);
        }
        let Some((keys, aggs)) = program.group_by() else {
            return Ok(None);
        };
        if keys.len() != 1 || !aggs.is_empty() {
            return Ok(None);
        }
        let key_expr = &keys[0];
        let Some(fp) = FieldMaskOps::pure_field_path(key_expr) else {
            return Ok(None);
        };
        let Some(resolved) = resolve_path_in_plan(plan, &fp)? else {
            return Ok(None);
        };
        if resolved.any_ancestor_nullable {
            return Ok(None);
        }
        let col_plan = resolved.leaf_plan;

        let mut cur = &col_plan;
        while let Plan::Zoned { data, .. } | Plan::Indexed { data, .. } = cur.as_ref() {
            cur = data;
        }
        let Plan::Dict {
            codes,
            values,
            coverage,
            ..
        } = cur.as_ref()
        else {
            return Ok(None);
        };
        if !coverage.covers(codes, values)
            || codes.dtype().is_nullable()
            || values
                .row_domain()
                .exact_rows()
                .is_none_or(|rows| rows == 0)
            || plan_contains_list_or_lazy(values)
        {
            return Ok(None);
        }
        Ok(Some((Arc::clone(values), key_expr.dtype().clone())))
    }
}

fn plan_contains_list_or_lazy(plan: &Plan) -> bool {
    match plan {
        Plan::List { .. } | Plan::Lazy(_) => true,
        Plan::Leaf(_) | Plan::AsyncLeaf(_) | Plan::Empty { .. } => false,
        Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => plan_contains_list_or_lazy(data),
        Plan::Dict { codes, values, .. } => {
            plan_contains_list_or_lazy(codes) || plan_contains_list_or_lazy(values)
        }
        Plan::Concat(PartitionSequence::Stored(children)) => {
            children.iter().any(|c| plan_contains_list_or_lazy(c))
        }
        Plan::Concat(PartitionSequence::OnDemand(seq)) => dtype_contains_list(seq.dtype()),
        Plan::Struct { .. } => true,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::aggregate_fn::fns::first::First;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions};
    use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
    use vortex_error::VortexResult;

    use super::{FieldDemand, Projection};
    use crate::compile::{EvidenceEvaluator, ScanProgram};
    use crate::operator::scan::ScanRequest;
    use crate::plan::{AggRequest, ConjunctSatisfaction, Emit, Plan, RowSet, col, eq, lit};
    use crate::scan::Morsel;
    use crate::scan::planner::{Planner, Selection};
    use vortex_array::ExecutionCtx;

    #[test]
    fn covered_measures_match_recompiling_only_outstanding_expressions() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["a", "b", "c"]),
                vec![DType::Bool(Nullability::NonNullable); 3],
            ),
            Nullability::NonNullable,
        );
        let predicate = col("a").bind(&dtype)?;
        let requests = [col("a"), eq(col("a"), col("b")), col("c")]
            .into_iter()
            .map(|expr| {
                Ok(AggRequest::expr(
                    expr.bind(&dtype)?,
                    First.bind(EmptyOptions),
                ))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let program = Arc::new(ScanProgram::compile_aggregates(
            Some(predicate.clone()),
            requests.clone(),
        ));
        let session = EvidenceEvaluator::default_session();
        let mut planner = Planner::new(
            Arc::new(
                ScanRequest::from_program(Arc::clone(&program))
                    .for_expansion(crate::compile::EvidenceEvaluator::default_session()),
            ),
            session,
            &mut ExecutionCtx::new(session.clone()),
        );
        let plan = Arc::new(Plan::Empty {
            dtype: dtype.clone(),
        });
        for covered in 0..7 {
            let mut morsel = Morsel::new(0..0, RowSet::empty(), Arc::clone(&plan));
            let mut remaining = Vec::new();
            for (slot, request) in requests.iter().enumerate() {
                if covered & (1 << slot) == 0 {
                    remaining.push(request.clone());
                } else {
                    morsel
                        .subtree_context
                        .residual_aggregate_rows
                        .consume_whole(slot, requests.len());
                }
            }
            let expected = ScanProgram::compile_aggregates(Some(predicate.clone()), remaining);
            let subtree_request = planner.subtree_request(
                &dtype,
                &[],
                false,
                &morsel.subtree_context.residual_aggregate_rows,
            );
            assert_eq!(subtree_request.aggregates(), expected.aggregates());
            assert_eq!(
                subtree_request.field_masks(),
                expected.masks.total_cols.to_field_masks(&dtype)
            );
            let slots: Vec<_> = (0..requests.len())
                .filter(|slot| covered & (1 << slot) == 0)
                .collect();
            for (local, slot) in slots.iter().enumerate() {
                assert_eq!(subtree_request.aggregate_slot(local), Some(*slot));
            }
            let c =
                subtree_request.narrow_struct_field("c", &DType::Bool(Nullability::NonNullable));
            // A sibling filter prevents a metadata answer even when this measure
            // is the only one that remains.
            assert!(c.aggregates().is_empty());
            let proven = planner.subtree_request(
                &dtype,
                &[ConjunctSatisfaction::All],
                false,
                &morsel.subtree_context.residual_aggregate_rows,
            );
            let c = proven.narrow_struct_field("c", &DType::Bool(Nullability::NonNullable));
            assert_eq!(c.aggregate_slot(0), (covered & 4 == 0).then_some(2));
            if covered & 3 == 0 {
                let a = proven.narrow_struct_field("a", &DType::Bool(Nullability::NonNullable));
                assert!(
                    a.projection().is_some(),
                    "another measure still needs the original a"
                );
            }
            let payload = FieldDemand::payload(&program, &morsel);
            assert_eq!(*payload, expected.masks.output_cols);
            assert_eq!(
                program
                    .masks
                    .with_filters(&payload, &dtype, program.residuals(&[]).remaining()),
                expected.masks.total_cols,
            );
        }
        Ok(())
    }

    #[test]
    fn surviving_proofs_match_row_by_row_evaluation() {
        // Sparse evidence, sibling exclusions, and survivors beyond the proof.
        for known in 0..64_u64 {
            for live in 1..64_u64 {
                let rows = |bits: u64| {
                    RowSet::from_indices(
                        (0..6_u64)
                            .filter(|&i| bits & (1_u64 << i) != 0)
                            .map(|i| 3 * i + 9)
                            .collect(),
                    )
                    .unwrap()
                };
                let active = rows(live);
                let mut proofs = [
                    ConjunctSatisfaction::Partial(rows(known)),
                    ConjunctSatisfaction::AllAtGen(8),
                ];
                for idx in 0..=2 {
                    Selection::new(&active, &mut proofs).promote(idx);
                }
                assert_eq!(proofs[0].is_all(), live & !known == 0);
                assert_eq!(proofs[0].unsatisfied_rows(&active), rows(live & !known));
                assert_eq!(proofs[1], ConjunctSatisfaction::AllAtGen(8));
            }
        }
    }

    #[test]
    fn partial_proof_keeps_filter_input_even_for_count_star() -> VortexResult<()> {
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["active", "key"]),
                vec![DType::Bool(Nullability::NonNullable); 2],
            ),
            Nullability::NonNullable,
        );
        let pred = eq(col("active"), lit(true)).bind(&dtype)?;
        let count =
            ScanProgram::compile_aggregates(Some(pred.clone()), vec![AggRequest::row_count()]);
        let groups = ScanProgram::compile_emit(
            Some(pred),
            Emit::Aggregate {
                keys: vec![col("key").bind(&dtype)?],
                measures: vec![],
            },
        );
        let partial = [ConjunctSatisfaction::Partial(RowSet::from_range(1..4))];
        for program in [&count, &groups] {
            for proofs in [&[][..], &partial[..]] {
                let fallback = FieldDemand::choose(program, &dtype, program.residuals(proofs));
                assert_eq!(fallback.projection, Projection::Decode);
                assert_eq!(fallback.columns, program.masks.total_cols);
                assert!(!fallback.columns.is_empty());
            }
        }
        let all = [ConjunctSatisfaction::All];
        let rows = FieldDemand::choose(&count, &dtype, count.residuals(&all));
        assert_eq!(rows.projection, Projection::RowsOnly);
        assert!(rows.columns.is_empty());
        let keys = FieldDemand::choose(&groups, &dtype, groups.residuals(&all));
        assert_eq!(keys.projection, Projection::MetadataGroups);
        assert_eq!(keys.columns, groups.masks.output_cols);
        assert_ne!(keys.columns, groups.masks.total_cols);
        Ok(())
    }
}
