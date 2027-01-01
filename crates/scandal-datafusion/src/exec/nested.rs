//! Trace fields observed above an expansion back to the scan's output slots.
//! Operators keep their original schemas. Only the physical read demand changes.
use super::{ScanEmit, ScandalExec};
use crate::rules::downcast_plan;
use crate::rules::unnest::{is_pass_through, match_field_chain_ast};
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use scandal::plan::Emit;
use std::sync::Arc;
use vortex_array::dtype::{Field, FieldPath};

type Plan = Arc<dyn ExecutionPlan>;

/// Paths relative to each output slot. A root path requires the entire value.
/// Unknown consumers and slots with no known use also retain the whole value.
#[derive(Default)]
struct Demand(Vec<Vec<FieldPath>>);

impl Demand {
    fn input(plan: &Plan) -> Self {
        Self(vec![Vec::new(); plan.schema().fields().len()])
    }

    fn paths(&self, slot: usize) -> &[FieldPath] {
        self.0.get(slot).map_or(&[], Vec::as_slice)
    }

    fn observe(&mut self, slot: usize, prefix: &[Field], paths: &[FieldPath]) {
        if paths.is_empty() {
            self.0[slot].push(FieldPath::from(prefix.to_vec()));
        }
        for suffix in paths {
            self.0[slot].push(prefix.iter().chain(suffix.parts()).cloned().collect());
        }
    }

    fn expression(&mut self, expr: &PhysicalExprRef, paths: &[FieldPath]) {
        if let Some((slot, names)) = match_field_chain_ast(expr) {
            let prefix = names
                .into_iter()
                .map(|name| Field::Name(name.into()))
                .collect::<Vec<_>>();
            self.observe(slot, &prefix, paths);
        } else {
            // A function can inspect every part of its arguments. Keep tracing
            // extractions inside it, but do not pass its output paths to them.
            for child in expr.children() {
                self.expression(child, &[]);
            }
        }
    }

    fn through_unnest(&self, unnest: &UnnestExec) -> Self {
        if !unnest.struct_column_indices().is_empty() {
            return Self::default();
        }
        let mut input = Self::input(unnest.input());
        let mut output = 0;
        for slot in 0..input.0.len() {
            // DataFusion emits all expansions of one slot in expression
            // order. A slot expanded to two depths has two different uses.
            let start = output;
            for list in unnest
                .list_column_indices()
                .iter()
                .filter(|l| l.index_in_input_schema == slot)
            {
                input.observe(
                    slot,
                    &vec![Field::ElementType; list.depth],
                    self.paths(output),
                );
                output += 1;
            }
            if output == start {
                input.observe(slot, &[], self.paths(output));
                output += 1;
            }
        }
        if output != unnest.schema().fields().len() {
            return Self::default();
        }
        input
    }

    fn push(self, plan: Plan) -> Result<Transformed<Plan>> {
        let mut next = if let Some(scan) = downcast_plan::<ScandalExec>(&plan) {
            if let ScanEmit::Unnest(output) = &scan.emit {
                let fields = self.output_fields(scan)?;
                if fields != output.output_fields {
                    let mut output = output.clone();
                    output.output_fields = fields;
                    let mut updated = scan.fresh();
                    updated.emit = ScanEmit::Unnest(output);
                    return Ok(Transformed::yes(Arc::new(updated)));
                }
            }
            return Ok(Transformed::no(plan));
        } else if let Some(projection) = downcast_plan::<ProjectionExec>(&plan) {
            let mut input = Self::input(projection.input());
            for (i, output) in projection.expr().iter().enumerate() {
                input.expression(&output.expr, self.paths(i));
            }
            input
        } else if let Some(unnest) = downcast_plan::<UnnestExec>(&plan) {
            self.through_unnest(unnest)
        } else if let Some(filter) = downcast_plan::<FilterExec>(&plan) {
            let mut input = Self::input(filter.input());
            for i in 0..filter.schema().fields().len() {
                let slot = filter.projection().as_ref().map_or(i, |p| p[i]);
                input.observe(slot, &[], self.paths(i));
            }
            input.expression(filter.predicate(), &[]);
            input
        } else if is_pass_through(&plan) {
            self
        } else {
            // Other operators can inspect their inputs in ways we cannot map.
            return plan.map_children(|child| Self::default().push(child));
        };
        plan.map_children(|child| std::mem::take(&mut next).push(child))
    }

    fn output_fields(&self, scan: &ScandalExec) -> Result<Vec<FieldPath>> {
        if !self
            .0
            .iter()
            .flatten()
            .any(|path| path.parts().iter().any(|f| matches!(f, Field::Name(_))))
        {
            return Ok(Vec::new());
        }
        let Emit::Unnest(spec) = scan.bind_output()? else {
            return Ok(Vec::new());
        };
        let dtype = spec.projection.dtype();
        let Some(fields) = dtype.as_struct_fields_opt() else {
            return Ok(Vec::new());
        };
        if fields.nfields() != self.0.len() {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        for (slot, name) in fields.names().iter().enumerate() {
            if self.paths(slot).is_empty() {
                result.push(FieldPath::from_name(name.clone()));
            }
            for path in self.paths(slot) {
                let field = FieldPath::from_iter(
                    std::iter::once(Field::Name(name.clone())).chain(path.parts().iter().cloned()),
                );
                if !field.exists_in(dtype.clone()) {
                    return Ok(Vec::new());
                }
                result.push(field);
            }
        }
        Ok(result)
    }
}

impl ScandalExec {
    pub(crate) fn expands_lists(&self) -> bool {
        matches!(self.emit, ScanEmit::Unnest(_))
    }

    pub(crate) fn project_nested(plan: Plan) -> Result<Plan> {
        Demand::default().push(plan).map(|t| t.data)
    }
}
