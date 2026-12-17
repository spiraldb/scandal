//! Lower zone proofs once to the smallest input scope Vortex can evaluate.

use std::sync::Arc;

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::dtype::{DType, FieldName, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::ArrayExprExt;
use vortex_expr::bound::get_item;
use vortex_expr::lambda::row_count::RowCount;
use vortex_expr::stats::bind::{StatBinder, bind_stats};
use vortex_expr::stats::stat_fn::StatFn;
use vortex_expr::traversal::{NodeExt, Transformed, TraversalOrder, pre_order_visit_down};
use vortex_mask::Mask;

use super::EvidenceEvaluator;
use crate::plan::{DynamicExprUpdates, ZoneBounds};

type Columns = SmallVec<[ArrayRef; 2]>;

struct ProofBinder<'a> {
    scope: &'a DType,
    direct: bool,
    names: FxHashMap<(ExactBoundExpr, AggregateFnRef), FieldName>,
}

impl ProofBinder<'_> {
    fn column(&self, name: FieldName) -> BoundExpression {
        let root = BoundExpression::new_root(self.scope.clone());
        if self.direct {
            root
        } else {
            get_item(name, root)
        }
    }
}

impl StatBinder for ProofBinder<'_> {
    fn bind_aggregate(
        &self,
        input: &BoundExpression,
        aggregate_fn: &AggregateFnRef,
        _stat_dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        let key = (ExactBoundExpr(input.clone()), aggregate_fn.clone());
        Ok(self.names.get(&key).map(|name| self.column(name.clone())))
    }
}

/// A pre-compiled stat slot extracted from a proof expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledStatSlot {
    pub input: BoundExpression,
    pub agg: AggregateFnRef,
    pub stat_dtype: DType,
    pub nullable_stat_dtype: DType,
    pub field_name: FieldName,
    pub(crate) shareable: bool,
}

/// A proof and the exact statistics it needs from a zone source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledProof {
    pub raw_proof: BoundExpression,
    pub stat_slots: Arc<[CompiledStatSlot]>,
    /// The sole input's dtype, or a struct of inputs for other arities.
    pub stats_scope: DType,
    pub lowered_expr: BoundExpression,
    needs_row_count: bool,
}

impl CompiledProof {
    /// Bind each distinct aggregate once. Row counts belong to the physical
    /// partition, so they never become requests to a statistics source.
    pub fn compile(proof: BoundExpression) -> VortexResult<Self> {
        let mut stat_slots = Vec::new();
        #[allow(clippy::mutable_key_type)]
        let mut names = FxHashMap::default();
        let mut needs_row_count = false;
        pre_order_visit_down(&proof, |node: &BoundExpression| {
            if let Some(opts) = node.as_opt::<StatFn>() {
                let input = node.child(0);
                let agg = opts.aggregate_fn();
                let key = (ExactBoundExpr(input.clone()), agg.clone());
                names.entry(key).or_insert_with(|| {
                    let field_name = FieldName::from(format!("__s_{}", stat_slots.len()));
                    stat_slots.push(CompiledStatSlot {
                        input: input.clone(),
                        agg: agg.clone(),
                        stat_dtype: node.dtype().clone(),
                        nullable_stat_dtype: node.dtype().as_nullable(),
                        field_name: field_name.clone(),
                        shareable: DynamicExprUpdates::new(input).is_none(),
                    });
                    field_name
                });
                return Ok(TraversalOrder::Skip);
            }
            // A row-level input outside a statistic has no zone-level value.
            // In particular it must never alias a sole bound statistic.
            vortex_ensure!(!node.is_root(), "unbound row input in zone proof");
            needs_row_count |= node.is::<RowCount>();
            Ok(TraversalOrder::Continue)
        })?;

        let width = stat_slots.len() + usize::from(needs_row_count);
        let count_type = DType::Primitive(PType::U64, Nullability::NonNullable);
        let count_name = || FieldName::from("__rows");
        let stats_scope = if width == 1 {
            stat_slots
                .first()
                .map_or(count_type, |slot| slot.nullable_stat_dtype.clone())
        } else {
            let mut fields = Vec::with_capacity(width);
            let mut types = Vec::with_capacity(width);
            for slot in &stat_slots {
                fields.push(slot.field_name.clone());
                types.push(slot.nullable_stat_dtype.clone());
            }
            if needs_row_count {
                fields.push(count_name());
                types.push(count_type);
            }
            DType::Struct(
                StructFields::new(FieldNames::from(fields), types),
                Nullability::NonNullable,
            )
        };
        let binder = ProofBinder {
            scope: &stats_scope,
            direct: width == 1,
            names,
        };
        let mut lowered_expr = bind_stats(proof.clone(), &binder)?;
        if needs_row_count {
            let counts = binder.column(count_name());
            lowered_expr = lowered_expr
                .transform_down(|node| {
                    Ok(if node.is::<RowCount>() {
                        Transformed::yes(counts.clone())
                    } else {
                        Transformed::no(node)
                    })
                })?
                .into_inner();
        }
        Ok(Self {
            raw_proof: proof,
            stat_slots: stat_slots.into(),
            stats_scope,
            lowered_expr,
            needs_row_count,
        })
    }

    pub(super) fn columns(&self) -> Columns {
        Columns::with_capacity(self.stat_slots.len() + usize::from(self.needs_row_count))
    }

    pub(super) fn apply(
        &self,
        mut fields: Columns,
        bounds: &ZoneBounds,
        row_counts: &mut Option<ArrayRef>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        if let Some(literal) = self.lowered_expr.as_opt::<Literal>() {
            let proven = literal
                .as_bool_opt()
                .is_some_and(|b| b.value() == Some(true));
            return Ok(if proven {
                Mask::new_true(bounds.len())
            } else {
                Mask::new_false(bounds.len())
            });
        }
        if self.needs_row_count {
            let counts =
                row_counts.get_or_insert_with(|| EvidenceEvaluator::build_row_counts(bounds));
            fields.push(counts.clone());
        }
        let stats = if fields.len() == 1 {
            fields.swap_remove(0)
        } else {
            let DType::Struct(schema, _) = &self.stats_scope else {
                unreachable!("multi-input proof requires a struct");
            };
            StructArray::try_new_with_dtype(
                fields,
                schema.clone(),
                bounds.len(),
                Validity::NonNullable,
            )?
            .into_array()
        };
        let applied = stats.apply_bound(&self.lowered_expr)?;
        if !matches!(applied.dtype(), DType::Bool(_)) {
            return Ok(Mask::new_false(bounds.len()));
        }
        // Execution can reduce the whole partition to a single constant.
        // Preserve it through the boolean-to-selection boundary.
        match applied.execute::<Columnar>(ctx)? {
            Columnar::Canonical(array) => array.into_bool().to_mask_fill_null_false(ctx),
            Columnar::Constant(array) => Ok(if array.scalar().as_bool().value() == Some(true) {
                Mask::new_true(bounds.len())
            } else {
                Mask::new_false(bounds.len())
            }),
        }
    }
}
