//! Bind logical fields once per footer. Keep group and column construction lazy.
use std::sync::Arc;

use parquet::file::metadata::ParquetMetaData;
use scandal::kernel::RowSet;
use scandal::plan::{FieldMapping, SchemaEvolution};
use scandal_iceberg::metadata::NameMapping;
use scandal_next::plan::{Cell, Children, Codec, Evidence, Inputs, Leaf, Need, Opened, Piece, Plan, Shape, Step};
use vortex_array::arrays::ConstantArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

pub fn bind(
    file: Arc<Plan>,
    metadata: &ParquetMetaData,
    table: &SchemaEvolution,
    mapping: Option<&NameMapping>,
    deletes: Option<Cell<RowSet>>,
) -> VortexResult<Arc<Plan>> {
    let schema = metadata.file_metadata().schema_descr().root_schema();
    let embedded = schema.get_fields().iter().map(|field| {
        let info = field.get_basic_info();
        info.has_id().then(|| info.id())
    }).collect();
    let ids = NameMapping::physical_ids(mapping, &file.dtype, Some(embedded), |id| table.missing_default(id).is_some())?;
    let columns = if ids.iter().all(Option::is_none) {
        // Every field was explicitly ignored. Never fall back to matching by name.
        table.resolve_mappings(&DType::Struct(StructFields::empty(), Nullability::NonNullable), None)?
    } else {
        table.resolve_mappings(&file.dtype, Some(&ids))?
    };
    let columns = Arc::new(columns.into_iter().zip(table.fields()).map(|(mapping, field)| {
        (mapping, field.dtype.clone())
    }).collect::<Vec<_>>());
    let Some(Shape::Concat { row_ends, children }) = &file.shape else { vortex_bail!("expected Parquet groups") };
    let mut plan = Plan::concat(table.table_dtype().clone(), row_ends.clone(), {
        let (groups, ends, dtype) = (children.clone(), row_ends.clone(), table.table_dtype().clone());
        let (columns, deletes) = (columns.clone(), deletes.clone());
        Children::new(move |i| {
            let group = groups.get(i)?;
            let Some(Shape::Struct { fields, validity: None, deletes: None }) = &group.shape else {
                vortex_bail!("expected plain Parquet row group")
            };
            let end = ends[i];
            let rows = group.rows;
            let local = deletes.as_ref().map(|set| {
                Cell::new(vec![Need::Value(set.erase())], move |inputs| {
                    let start = end - rows;
                    let local = inputs.value::<RowSet>(0).intersect(&RowSet::from_range(start..end)).shifted_back(start);
                    let weight = local.len() as usize * size_of::<u64>();
                    Ok(Step::Ready(local, weight))
                })
            });
            let (fields, columns) = (fields.clone(), columns.clone());
            let logical = Children::new(move |index| {
                let (mapping, dtype) = &columns[index];
                match mapping {
                    FieldMapping::Physical(field) => promote(fields.get(field.0)?, dtype),
                    FieldMapping::Constant(value) => {
                        vortex_ensure!(!dtype.is_nested(), "nested Iceberg constants unsupported");
                        let codec = Arc::new(Constant(value.clone()));
                        let leaf = Leaf { part: 0, inputs: Default::default(), likely: Default::default(), codec };
                        Ok(Arc::new(Plan::leaf(rows, dtype.clone(), leaf)))
                    }
                    _ => vortex_bail!("unsupported Iceberg field mapping"),
                }
            });
            Ok(Arc::new(Plan::structure(rows, dtype.clone(), logical, None, local)))
        })
    });
    if let Some(set) = deletes {
        plan = plan.holding(&set);
    }
    // Reuse physical row-group statistics only in unchanged value domains.
    for evidence in &file.evidence {
        if let Evidence::Zones(get) = evidence {
            let (get, columns, physical) = (get.clone(), columns.clone(), file.dtype.clone());
            plan = plan.with_evidence(Evidence::Zones(Arc::new(move |path| {
                let [index] = path else { return None };
                let (FieldMapping::Physical(source), target) = columns.get(index.0)? else { return None };
                let dtype = physical.as_struct_fields_opt()?.field_by_index(source.0)?;
                if &dtype != target { return None }
                get(&[*source])
            })));
        }
    }
    Ok(Arc::new(plan))
}

struct Constant(Scalar);

impl Codec for Constant {
    fn open(&self, _: u32, _: &Inputs) -> VortexResult<Step<Opened>> {
        Ok(Step::Ready(Arc::new(()), 0))
    }

    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let len = run.iter().map(|piece| piece.mask.true_count()).sum();
        Ok(ConstantArray::new(self.0.clone(), len).into_array())
    }
}

struct Cast(Arc<dyn Codec>, DType);

impl Codec for Cast {
    fn open(&self, part: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.0.open(part, inputs)
    }

    fn decode(&self, run: &[Piece], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.0.decode(run, ctx)?.cast(self.1.clone())
    }
}

fn promote(source: Arc<Plan>, target: &DType) -> VortexResult<Arc<Plan>> {
    if &source.dtype == target {
        return Ok(source);
    }
    let mut refinement = source.refine.as_ref().map(|refine| {
        let dtype = target.clone();
        Cell::new(vec![Need::Value(refine.erase())], move |inputs| {
            let pages = inputs.value::<Arc<Plan>>(0);
            Ok(Step::Ready(promote(Arc::clone(&pages), &dtype)?, 0))
        })
    });
    let mut plan = match &source.shape {
        Some(Shape::Leaf(leaf)) => {
            let mut leaf = leaf.clone();
            leaf.codec = Arc::new(Cast(leaf.codec, target.clone()));
            Plan::leaf(source.rows, target.clone(), leaf)
        }
        Some(Shape::Concat { row_ends, children }) => {
            let (children, dtype) = (children.clone(), target.clone());
            let pages = Children::new(move |i| promote(children.get(i)?, &dtype));
            Plan::concat(target.clone(), row_ends.clone(), pages)
        }
        None => Plan::unopened(source.rows, target.clone(),
            refinement.take().ok_or_else(|| vortex_err!("unopened column lacks refinement"))?),
        _ => vortex_bail!("nested Iceberg promotion unsupported"),
    };
    plan.held = source.held.clone();
    if let Some(refine) = refinement {
        plan = plan.with_refine(refine);
    }
    Ok(Arc::new(plan))
}
