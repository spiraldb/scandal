//! Bind every consumer to the same fields and physical columns at scan open.

use std::sync::Arc;

use vortex_array::dtype::{DType, FieldNames};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::aggregate::Measure;
use crate::condition::Conditions;
use crate::fields::{Field, Fields, Input};
use crate::scan::{Query, Wanted};

#[derive(Default)]
pub(crate) struct BoundQuery {
    pub(crate) conditions: Conditions,
    pub(crate) projection: Vec<Input>,
    pub(crate) measures: Vec<Measure>,
    pub(crate) columns: Vec<Arc<Field>>,
    pub(crate) projected: Vec<usize>,
    /// Projected columns plus required filter dependencies. Advice can use only what is available.
    pub(crate) demanded: Vec<usize>,
    pub(crate) output_names: FieldNames,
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
        let mut names = Vec::new();
        let mut projection = Vec::new();
        for path in query.projection {
            vortex_ensure!(!path.is_empty(), "the root itself is not a field");
            let field = fields.get(&path)?;
            names.push(field.name.clone());
            projection.push(fields.project(&field)?);
        }
        for (index, measure) in measures.iter_mut().enumerate() {
            measure.bind(&mut fields)?;
            names.push(format!("m{index}").into());
        }
        let projected: Vec<_> = (0..fields.columns.len()).collect();
        let conditions = Conditions::bind(&mut fields, query.filter.as_ref(), &advice, session)?;
        let mut demanded = projected.clone();
        demanded.extend(conditions.iter().filter(|c| !c.is_advice()).flat_map(|c| &c.input.columns));
        demanded.sort_unstable();
        demanded.dedup();
        Ok((Self { conditions, projection, measures, columns: fields.columns, projected, demanded, output_names: names.into() }, limit))
    }
}
