//! Bind every consumer to the same fields and physical columns at scan open.

use std::sync::Arc;

use scandal::compile::ScanMasks;
use scandal::plan::Emit;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::aggregate::Measure;
use crate::condition::{Conditions, fields_read};
use crate::fields::{Field, Fields, Input};
use crate::scan::{Query, Wanted};

#[derive(Default)]
pub(crate) struct BoundQuery {
    pub(crate) conditions: Conditions,
    pub(crate) projection: Option<(Input, BoundExpression)>,
    pub(crate) measures: Vec<Measure>,
    pub(crate) output_names: FieldNames,
    pub(crate) columns: Vec<Arc<Field>>,
    pub(crate) projected: usize,
    /// Projected columns plus required filter dependencies. Advice can use only what is available.
    pub(crate) demanded: usize,
}

impl BoundQuery {
    pub(crate) fn bind(root: &DType, query: Query, mut measures: Vec<Measure>, session: &VortexSession) -> VortexResult<(Self, u64)> {
        vortex_ensure!(root.is_struct() && !root.is_nullable(), "a scan needs a non-nullable struct root");
        let (limit, advice) = match query.wanted {
            Wanted::All => (u64::MAX, vec![]),
            Wanted::First(rows) => (rows, vec![]),
            Wanted::Candidates(advice) => (u64::MAX, advice),
        };
        let mut fields = Fields::new(root);
        let Emit::Project(expr) = &query.emit else { vortex_error::vortex_bail!("unsupported output") };
        vortex_ensure!(expr.is_root_bound_to(root), "projection is bound to a different root dtype");
        let masks = ScanMasks::compute_for_emit(&[], &query.emit);
        let dependencies = fields_read(&mut fields, masks.output_cols.to_field_masks(root))?;
        let projection = Some((fields.input(&dependencies, expr)?, expr.clone()));
        for measure in &mut measures { measure.bind(&mut fields)?; }
        let output_names = (0..measures.len()).map(|i| format!("m{i}")).collect();
        let projected = fields.columns.len();
        let (conditions, demanded) = Conditions::bind(&mut fields, query.filter.as_ref(), &advice, session)?;
        Ok((Self { conditions, projection, measures, columns: fields.columns, projected, demanded, output_names }, limit))
    }
}
