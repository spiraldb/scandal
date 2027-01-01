//! Carry subfield demand from a second expansion into the scan.
use super::{ScanEmit, ScandalExec};
use crate::rules::unnest::match_field_chain_ast;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use scandal::plan::{Emit, UnnestSpec};
use std::sync::Arc;
use vortex_array::scalar_fn::builtin::{get_item::GetItem, pack::Pack};

impl ScandalExec {
    pub(crate) fn project_nested(
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(proj) = plan.downcast_ref::<ProjectionExec>() else {
            return Ok(Transformed::no(plan));
        };
        let Some(outer) = proj.input().downcast_ref::<UnnestExec>() else {
            return Ok(Transformed::no(plan));
        };
        let [list] = outer.list_column_indices() else {
            return Ok(Transformed::no(plan));
        };
        let Some(scan) = outer.input().downcast_ref::<Self>() else {
            return Ok(Transformed::no(plan));
        };
        let ScanEmit::Unnest(inner) = &scan.emit else {
            return Ok(Transformed::no(plan));
        };
        if list.depth != 1
            || !outer.struct_column_indices().is_empty()
            || outer.schema().fields().len() != scan.schema.fields().len()
            || !inner.scan_projection.is::<Pack>()
        {
            return Ok(Transformed::no(plan));
        }
        let slot = list.index_in_input_schema;
        let Some(expr) = inner
            .scan_projection
            .children()
            .get(slot)
            .filter(|e| e.is::<GetItem>())
        else {
            return Ok(Transformed::no(plan));
        };
        let Emit::Unnest(spec) = scan.bind_output()? else {
            return Ok(Transformed::no(plan));
        };
        let Some(dtype) = spec
            .projection
            .dtype()
            .as_struct_fields()
            .field_by_index(slot)
        else {
            return Ok(Transformed::no(plan));
        };
        let Some(fields) = dtype
            .as_list_element_opt()
            .and_then(|e| e.as_struct_fields_opt())
        else {
            return Ok(Transformed::no(plan));
        };
        let mut needed = vec![];
        for output in proj.expr() {
            let mut whole = false;
            output.expr.apply(|e| {
                if let Some((i, path)) = match_field_chain_ast(e)
                    && i == slot
                {
                    let Some(index) = path.first().and_then(|name| fields.find(name.as_str()))
                    else {
                        whole = true;
                        return Ok(TreeNodeRecursion::Stop);
                    };
                    if !needed.contains(&index) {
                        needed.push(index);
                    }
                    return Ok(TreeNodeRecursion::Jump);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            if whole {
                return Ok(Transformed::no(plan));
            }
        }
        let Some(narrow) = UnnestSpec::project_list_fields(expr.clone(), &dtype, &needed) else {
            return Ok(Transformed::no(plan));
        };
        let mut children = inner.scan_projection.children().to_vec();
        children[slot] = narrow;
        let mut output = inner.clone();
        output.scan_projection = inner
            .scan_projection
            .clone()
            .with_children(children)
            .map_err(crate::to_df)?;
        if output.bind(scan.table.0.plan.dtype()).is_err() {
            return Ok(Transformed::no(plan));
        }
        let mut next = scan.fresh();
        next.emit = ScanEmit::Unnest(output);
        let recompute = || ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        let unnest =
            Arc::clone(proj.input()).replace_children(vec![Arc::new(next)], recompute())?;
        Ok(Transformed::yes(
            plan.replace_children(vec![unnest], recompute())?,
        ))
    }
}
