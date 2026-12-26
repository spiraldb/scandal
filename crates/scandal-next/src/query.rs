//! Bind every consumer to the same fields and physical columns at scan open.

use std::sync::Arc;

use scandal::compile::{ScanMasks, ScanProgram};
use scandal::kernel::{AccumulatorSet, RowSet};
use scandal::plan::{AggRequest, BoundFieldExt, Emit, FieldOrdinal, UnnestSpec};
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{col, eq, lit};

use vortex_session::VortexSession;

use crate::condition::{Conditions, fields_read};
use crate::fields::{Field, Fields, Input, Path};
use vortex_array::scalar::Scalar;
use crate::scan::{Query, Wanted};

pub(crate) struct Argument {
    pub field: Option<FieldOrdinal>,
    pub paths: Vec<Path>,
    pub validity_only: bool,
}

pub(crate) enum Output {
    Project(BoundExpression),
    Unnest(Box<ScanProgram>),
    Aggregate {
        keys: Vec<BoundExpression>,
        requests: Vec<AggRequest>,
        key_fields: Vec<Option<FieldOrdinal>>,
        arguments: Vec<Argument>,
        tables: Vec<FieldOrdinal>,
        identity: Vec<Option<Scalar>>,
        pack: BoundExpression,
    },
}

#[derive(Default)]
pub(crate) struct BoundQuery {
    pub(crate) rows: Option<RowSet>,
    pub(crate) conditions: Conditions,
    pub(crate) projection: Option<(Input, Output)>,
    /// Scalar slots only, when zone answers can make their input rows differ.
    pub(crate) measures: Vec<Input>,
    /// Upper bound on contributions to any checked sum, including across cuts.
    pub(crate) row_bound: u64,
    pub(crate) columns: Vec<Arc<Field>>,
    pub(crate) projected: usize,
    /// The last column flags the rows that are gone, and the first condition drops them.
    pub(crate) deletes: bool,
    /// What the cursor makes of an UNNEST.
    pub(crate) unnest: Option<crate::lattice::cursor::unnest::Unnest>,
    /// Projected columns plus required filter dependencies. Advice can use only what is available.
    pub(crate) demanded: usize,
}

impl BoundQuery {
    pub(crate) fn aggregate(&self) -> Option<&Output> {
        match &self.projection {
            Some((_, out @ Output::Aggregate { .. })) => Some(out),
            _ => None,
        }
    }

    pub(crate) fn expression(&self) -> Option<&BoundExpression> {
        match &self.projection {
            Some((_, Output::Project(expr) | Output::Aggregate { pack:expr, .. })) => Some(expr),
            _ => None,
        }
    }

    /// One more required test, for a plan that may mark rows as deleted.
    pub(crate) fn drop_deleted(&mut self) -> VortexResult<()> {
        let flag = StructFields::new(["deleted"].into(), vec![DType::Bool(Nullability::NonNullable)]);
        let root = DType::Struct(flag, Nullability::NonNullable);
        let mut fields = Fields::new(&root);
        fields.columns = std::mem::take(&mut self.columns);
        self.conditions.precede(&mut fields, eq(col("deleted"), lit(false)).bind(&root)?)?;
        self.columns = fields.columns;
        self.deletes = true;
        Ok(())
    }

    pub(crate) fn expands(&self) -> bool {
        matches!(self.projection, Some((_, Output::Unnest(_))))
    }

    pub(crate) fn bind(root: &DType, query: Query, session: &VortexSession) -> VortexResult<(Self, u64)> {
        vortex_ensure!(root.is_struct() && !root.is_nullable(), "a scan needs a non-nullable struct root");
        let (limit, mut advice) = match query.wanted {
            Wanted::All => (u64::MAX, vec![]),
            Wanted::First(rows) => (rows, vec![]),
            Wanted::Candidates(advice) => (u64::MAX, advice),
        };
        let mut fields = Fields::new(root);
        let mut measures = vec![];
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
            Emit::Aggregate { keys, measures: mut requests } => {
                // A partial loses the individual rows the host would have
                // to recheck. Only the required filter may exclude them.
                advice.clear();
                for expr in keys.iter().chain(requests.iter().filter_map(AggRequest::input)) {
                    vortex_ensure!(expr.is_root_bound_to(root), "aggregate bound to a different root dtype");
                }
                for req in &mut requests {
                    if req.func().is::<Count>() && req.top_field_ordinal().is_some()
                        && !req.input_dtype().is_nullable() && !req.input_dtype().is_float()
                    {
                        *req = AggRequest::row_count();
                    }
                }
                vortex_ensure!(AccumulatorSet::expected_partial_dtypes(&requests).is_some(), "aggregate has no partial state");
                let identity = AccumulatorSet::try_new(&requests)?.export_partials()?;
                let pack = Output::pack(root,&keys,&requests)?;
                let key_fields: Vec<_> = keys.iter().map(BoundFieldExt::top_field_ordinal).collect();
                let mut tables: Vec<_> = key_fields.iter().flatten().copied().collect();
                let mut arguments = Vec::with_capacity(requests.len());
                let mut masks = keys.iter().flat_map(ScanMasks::referenced_field_masks).collect::<Vec<_>>();
                let zones = keys.is_empty() && requests.iter().any(crate::aggregate::uses_stats);
                let root_expr = BoundExpression::new_root(root.clone());
                for req in &requests {
                    let refs = req.referenced_field_masks();
                    let dependencies = fields_read(&mut fields, refs.clone())?;
                    let field = req.top_field_ordinal();
                    if let Some(i) = field && !req.is_floating_sum() { tables.push(i); }
                    arguments.push(Argument {
                        field, paths: dependencies.iter().map(|f| f.path.clone()).collect(),
                        validity_only: Output::only_validity(req),
                    });
                    if zones {
                        measures.push(fields.input(&dependencies, &root_expr)?);
                    }
                    masks.extend(refs);
                }
                let dependencies = fields_read(&mut fields, masks)?;
                let input = fields.input(&dependencies, &root_expr)?;
                (input, Output::Aggregate { keys, requests, key_fields, arguments, tables, identity, pack })
            }
        });
        let projected = fields.columns.len();
        let (conditions, demanded) = Conditions::bind(&mut fields, query.filter.as_ref(), &advice)?;
        Ok((Self { rows: query.rows, conditions, projection, measures, row_bound: u64::MAX, columns: fields.columns, projected, deletes: false, unnest: None, demanded }, limit))
    }
}
