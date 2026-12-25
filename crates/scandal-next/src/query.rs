//! Bind every consumer to the same fields and physical columns at scan open.

use std::sync::Arc;

use scandal::compile::{ScanMasks, ScanProgram};
use scandal::kernel::RowSet;
use scandal::plan::{Emit, UnnestSpec};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::aggregate::Measure;
use crate::condition::{Conditions, fields_read};
use crate::fields::{Field, Fields, Input};
use crate::scan::{Query, Wanted};

pub(crate) enum Output {
    Project(BoundExpression),
    Unnest(Box<ScanProgram>),
}

#[derive(Default)]
pub(crate) struct BoundQuery {
    pub(crate) rows: Option<RowSet>,
    pub(crate) conditions: Conditions,
    pub(crate) projection: Option<(Input, Output)>,
    pub(crate) measures: Vec<Measure>,
    pub(crate) output_names: FieldNames,
    pub(crate) columns: Vec<Arc<Field>>,
    pub(crate) projected: usize,
    /// Projected columns plus required filter dependencies. Advice can use only what is available.
    pub(crate) demanded: usize,
}

impl BoundQuery {
    pub(crate) fn expands(&self) -> bool {
        matches!(self.projection, Some((_, Output::Unnest(_))))
    }

    pub(crate) fn bind(root: &DType, query: Query, mut measures: Vec<Measure>, session: &VortexSession) -> VortexResult<(Self, u64)> {
        vortex_ensure!(root.is_struct() && !root.is_nullable(), "a scan needs a non-nullable struct root");
        let (limit, advice) = match query.wanted {
            Wanted::All => (u64::MAX, vec![]),
            Wanted::First(rows) => (rows, vec![]),
            Wanted::Candidates(advice) => (u64::MAX, advice),
        };
        let mut fields = Fields::new(root);
        let projection = Some(match query.emit {
            Emit::Project(expr) => {
                vortex_ensure!(expr.is_root_bound_to(root), "projection is bound to a different root dtype");
                let masks = ScanMasks::compute_for_emit(&[], &Emit::Project(expr.clone()));
                let dependencies = fields_read(&mut fields, masks.output_cols.to_field_masks(root))?;
                (fields.input(&dependencies, &expr)?, Output::Project(expr))
            }
            Emit::Unnest(spec) => {
                let element = UnnestSpec::elem_dtype(root, &spec.list_path)?;
                let row = UnnestSpec::virtual_row_dtype(root, &spec.list_path, spec.null_handling)?;
                for (filter, dtype) in [(&spec.element_filter, &element), (&spec.post_filter, &row)] {
                    if let Some(expr) = filter {
                        vortex_ensure!(expr.is_root_bound_to(dtype) && matches!(expr.dtype(), DType::Bool(_)), "invalid UNNEST filter");
                    }
                }
                vortex_ensure!(spec.projection.is_root_bound_to(&row), "invalid UNNEST projection");
                let masks = ScanMasks::split_unnest_masks(&spec);
                let dependencies = fields_read(&mut fields, masks.physical_root_masks)?;
                let input = fields.input(&dependencies, &BoundExpression::new_root(root.clone()))?;
                let program = ScanProgram::compile_emit_with_session(None, Emit::Unnest(spec), session);
                (input, Output::Unnest(Box::new(program)))
            }
            Emit::Aggregate { .. } => vortex_error::vortex_bail!("unsupported output"),
        });
        for measure in &mut measures { measure.bind(&mut fields)?; }
        let output_names = (0..measures.len()).map(|i| format!("m{i}")).collect();
        let projected = fields.columns.len();
        let (conditions, demanded) = Conditions::bind(&mut fields, query.filter.as_ref(), &advice, session)?;
        Ok((Self { rows: query.rows, conditions, projection, measures, columns: fields.columns, projected, demanded, output_names }, limit))
    }
}
