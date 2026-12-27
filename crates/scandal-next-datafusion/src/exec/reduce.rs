//! Preserve input coordinates while removing row operators below a reduction.
use std::sync::{Arc, OnceLock};

use arrow_schema::Schema;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use scandal_datafusion::rules::aggregate::AggregateSource;
use scandal_datafusion::{TranslatedFilter, translate_physical_expr};
use scandal_next::plan::{Children, ColumnPlan, Plan, Shape, Span};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_error::{VortexResult, vortex_bail};

use super::NextExec;
use crate::table::Inner;

impl NextExec {
    pub(super) fn exact_input(
        self: Arc<Self>,
        rows: Option<std::ops::Range<usize>>,
        filter: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<Arc<Self>> {
        let mut next = self.fresh();
        if self.positioned() {
            next.include_positions()?;
        }
        if let Some(expr) = filter {
            if self.limit.is_some() {
                return None;
            }
            let table = &next.table.0;
            let TranslatedFilter::Exact(predicate) =
                translate_physical_expr(expr, &next.projection, &table.schema, &table.session)
            else {
                return None;
            };
            predicate.bind(table.plan.dtype()).ok()?;
            // The full residual is still in the FilterExec chain. Once
            // that chain binds exactly, its loose copies are redundant.
            next.filters.retain(|p| !p.has_residual());
            next.filters.push(predicate);
        }
        // A row cap belongs to the input. Never expose it as a fetch
        // on the partials, which have a different cardinality.
        if let Some(range) = rows.or_else(|| self.limit.map(|n| 0..n)) {
            let end = range.end.min(self.limit.unwrap_or(usize::MAX)) as u64;
            let end = end.min(next.table.0.plan.rows());
            next.aggregate_rows = Some((range.start as u64).min(end)..end);
            next.limit = None;
        }
        next.can_reduce().then(|| Arc::new(next))
    }

    pub(super) fn needs_survivor_limit(&self) -> bool {
        let Some(range) = &self.aggregate_rows else {
            return false;
        };
        if !self.filters.is_empty() {
            return true;
        }
        if self.exact_rows().is_some() || range.start == 0 {
            return false;
        }
        // An offset is a physical address only through the known dense prefix.
        self.table
            .0
            .plan
            .dense_prefix()
            .is_none_or(|end| range.start > end)
    }

    fn include_positions(&mut self) -> Option<()> {
        let table = &self.table.0;
        let address = Arc::clone(self.schema().fields().last()?);
        if table.schema.field_with_name(address.name()).is_ok() {
            return None;
        }
        let fields = table.plan.dtype().as_struct_fields();
        let names = fields
            .names()
            .iter()
            .cloned()
            .chain([address.name().as_str().into()])
            .collect();
        let types = fields
            .fields()
            .chain([DType::Primitive(PType::U64, NonNullable)])
            .collect();
        let dtype = DType::Struct(StructFields::new(names, types), NonNullable);
        let plan = positions(&table.plan, &dtype, 0).ok()?;
        let mut schema = table.schema.fields().to_vec();
        self.projection.push(schema.len());
        schema.push(address);
        self.table.0 = Arc::new(Inner {
            files: Arc::clone(&table.files),
            plan,
            schema: Arc::new(Schema::new(schema)),
            session: table.session.clone(),
            zones: Arc::clone(&table.zones),
            columns: table
                .columns
                .as_ref()
                .map(|_| vec![OnceLock::new(); table.schema.fields().len() + 1]),
        });
        Some(())
    }
}

/// The new field uses the original address, even after filtering or deletes.
/// Generate it lazily in bounded leaves, never a vector the size of the file.
fn positions(plan: &Arc<Plan>, dtype: &DType, base: u64) -> VortexResult<Arc<Plan>> {
    let rows = plan.rows();
    let mut result = match plan.shape() {
        Shape::Concat { row_ends, .. } => {
            let source = Arc::clone(plan);
            let ends = Arc::clone(row_ends);
            let child = dtype.clone();
            Plan::lazy(dtype.clone(), Arc::clone(&ends), move |i| {
                let start = if i == 0 { 0 } else { ends[i - 1] };
                positions(&source.get(i)?, &child, base + start)
            })?
        }
        Shape::Deletes { child, deleted } => {
            Plan::deletes(positions(child, dtype, base)?, Arc::clone(deleted))?
        }
        Shape::Struct { .. } => {
            let source = Arc::clone(plan);
            let slot = plan.dtype().as_struct_fields().nfields();
            let fields = Children::new(move |i| {
                if i != slot {
                    return source.field(i);
                }
                let ty = DType::Primitive(PType::U64, NonNullable);
                const PAGE: u64 = 1 << 16;
                let ends = (1..=rows.div_ceil(PAGE))
                    .map(|i| (i * PAGE).min(rows))
                    .collect();
                let pages =
                    ColumnPlan::lazy(ty.clone(), ends, move |i| {
                        let from = i as u64 * PAGE;
                        let n = (rows - from).min(PAGE);
                        Ok(Arc::new(ColumnPlan::array(
                            n,
                            ty.clone(),
                            Vec::<Span>::new(),
                            move |_| {
                                Ok(PrimitiveArray::from_iter(base + from..base + from + n)
                                    .into_array())
                            },
                        )))
                    })?;
                Ok(Arc::new(pages))
            });
            Plan::group(rows, dtype.clone(), fields)?
        }
        _ => vortex_bail!("unresolved row coordinates"),
    };
    for evidence in plan.evidence() {
        result = result.with_evidence(evidence.clone());
    }
    Ok(Arc::new(result))
}
