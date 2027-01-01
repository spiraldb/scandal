//! Apply one resolved schema to the row tree and each selected column.
use std::sync::Arc;

use crate::condition::{Dictionary, ZoneTable};
use crate::kernel::RowSet;
use smallvec::SmallVec;
use vortex_array::arrays::{
    ConstantArray, FixedSizeListArray, ListViewArray, MapArray, StructArray,
};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{
    Cell, Children, ColumnPlan, Cuts, ErasedCodec, Fact, FieldMapping, FieldOrdinal, FieldPath,
    FieldZones, Inputs, Opened, Order, Piece, Plan, SchemaEvolution, Shape, Step,
};

type Mapping = [FieldMapping];

impl FieldMapping {
    fn column(
        &self,
        rows: u64,
        ty: &DType,
        get: impl FnOnce(usize, Option<&DType>) -> VortexResult<Arc<ColumnPlan>>,
    ) -> VortexResult<Arc<ColumnPlan>> {
        match self {
            Self::Incompatible(error) => Err(vortex_err!("{error}")),
            Self::Constant(value) => Ok(Arc::new(ColumnPlan::constant(rows, value.clone()))),
            Self::Physical(j) => get(j.0, Some(ty))?.promote(ty),
            Self::Nested(j, fields) => get(j.0, None)?.mapped(ty, fields),
        }
    }

    fn path(map: &Mapping, path: &FieldPath, reverse: bool) -> Option<SmallVec<[FieldOrdinal; 4]>> {
        let mut fields = Some(map);
        path.iter()
            .map(|&field| {
                let Some(map) = fields else {
                    return Some(field);
                };
                let i = if reverse {
                    map.iter().position(|m| m.source() == Some(field))?
                } else {
                    field.0
                };
                let child = map.get(i)?;
                fields = child.children().map(AsRef::as_ref);
                if reverse {
                    Some(FieldOrdinal(i))
                } else {
                    child.source()
                }
            })
            .collect()
    }
}

impl<const R: bool> Plan<R> {
    pub(super) fn project(
        self: &Arc<Self>,
        ty: &DType,
        map: &Arc<Mapping>,
    ) -> VortexResult<Arc<Self>> {
        let source = self.clone();
        let fields = map.clone();
        let target = ty.clone();
        let rows = self.rows();
        let shape = match self.shape() {
            Shape::Struct { .. } => Shape::Struct {
                fields: Children::new(move |i| {
                    let ty = target
                        .as_struct_fields()
                        .field_by_index(i)
                        .expect("mapped field");
                    fields[i].column(rows, &ty, |j, ty| source.field_as(j, ty))
                }),
            },
            Shape::Concat { children, row_ends } => {
                let group = move |i| source.get(i)?.project(&target, &fields);
                let children = if R && !self.dense && matches!(children, Children::Resident(_)) {
                    Children::resident(
                        (0..row_ends.len())
                            .map(group)
                            .collect::<VortexResult<_>>()?,
                    )
                } else {
                    Children::new(group)
                };
                Shape::Concat {
                    children,
                    row_ends: row_ends.clone(),
                }
            }
            Shape::Deletes { child, deleted } => Shape::Deletes {
                child: child.project(ty, map)?,
                deleted: deleted.clone(),
            },
            Shape::Unopened(cell) => Shape::Unopened(cell.project(ty, map)),
            Shape::Packed(cell) => Shape::Packed(cell.project(ty, map)),
            Shape::Validity { child, valid } => Shape::Validity {
                child: child.project(&ty.as_nonnullable(), map)?,
                valid: valid.project_flags(map)?,
            },
            Shape::List {
                offsets,
                sizes,
                elements,
            } => {
                let DType::List(item, _) = ty else {
                    return Err(vortex_err!("expected list"));
                };
                let elements = map[0].column(elements.rows(), item, |_, _| Ok(elements.clone()))?;
                Shape::List {
                    offsets: offsets.clone(),
                    sizes: sizes.clone(),
                    elements,
                }
            }
            Shape::Dict { codes, values } => {
                let dtype = target.with_nullability(values.dtype().nullability());
                let to = dtype.clone();
                let entries = Cell::bind(values.entries().clone(), move |d, session| {
                    Dictionary::finish(project_array(
                        d.array.as_ref().clone(),
                        &to,
                        &fields,
                        &mut ColumnPlan::context(session),
                    )?)
                });
                Shape::Dict {
                    codes: codes.clone(),
                    values: ColumnPlan::from_entries(dtype, entries),
                }
            }
            Shape::Leaf(leaf) => {
                let mut leaf = leaf.clone();
                leaf.codec = Arc::new(Convert {
                    inner: leaf.codec,
                    target,
                    fields,
                });
                Shape::Leaf(leaf)
            }
        };
        let mut result = Self::new(rows, ty.clone(), shape);
        result.dense = self.dense;
        result.objects = self.objects.clone();
        result.held.clone_from(&self.held);
        if let Shape::Dict { values, .. } = result.shape() {
            let cell = values.entries().erase();
            result.held.push(cell);
        }
        if let Some(counts) = self.file_metadata.as_ref().and_then(|f| f.counts.clone()) {
            result.file_metadata.get_or_insert_default().counts = Some(counts);
        }
        result.finer = self.finer.as_ref().map(|c| c.project(ty, map));
        for offer in &self.facts {
            result.facts.push(match offer {
                Fact::Zones(get) => Fact::Zones(zones(get, self.dtype(), ty, map)),
                Fact::Membership(get) => Fact::Membership(zones(get, self.dtype(), ty, map)),
                Fact::Index(_) | Fact::ListLevels(..) => continue,
            });
        }
        for order in self.orders() {
            let mapped = match order {
                Order::Run(key) => {
                    let Some(field) = map.iter().position(|m| m.source() == Some(key.field)) else {
                        continue;
                    };
                    let mut key = *key;
                    key.field = FieldOrdinal(field);
                    Order::Run(key)
                }
                Order::ByField(get) => {
                    let map = map.clone();
                    let get = get.clone();
                    Order::ByField(Arc::new(move |field| {
                        let mut key = get(map.get(field.0)?.source()?)?;
                        key.field = field;
                        Some(key)
                    }))
                }
            };
            result = result.with_order(mapped);
        }
        Ok(Arc::new(result))
    }
}

impl<const R: bool> Cell<Arc<Plan<R>>> {
    fn project(&self, ty: &DType, map: &Arc<Mapping>) -> Self {
        let (ty, map) = (ty.clone(), map.clone());
        Cell::read(self.clone(), move |node| {
            Ok(Step::Ready(node.project(&ty, &map)?, 0))
        })
    }
}

impl ColumnPlan {
    /// A physical binding can expose a narrower scalar type.
    pub fn promote(self: Arc<Self>, ty: &DType) -> VortexResult<Arc<Self>> {
        if self.dtype() == ty {
            return Ok(self);
        }
        vortex_ensure!(
            SchemaEvolution::is_safe_promotion(self.dtype(), ty),
            "cannot promote {} to {ty}",
            self.dtype()
        );
        self.mapped(ty, &Arc::default())
    }

    fn mapped(self: Arc<Self>, ty: &DType, map: &Arc<Mapping>) -> VortexResult<Arc<Self>> {
        if ty.is_nullable() && !self.dtype().is_nullable() {
            let required = ty.as_nonnullable();
            let child = if map.is_empty() && self.dtype() == &required {
                self
            } else {
                self.project(&required, map)?
            };
            let flags = crate::fields::all_valid(child.rows());
            let facts = child.facts.clone();
            let orders = child.orders().iter().cloned().collect::<SmallVec<[_; 1]>>();
            let mut widened = Self::nullable(child, flags)?;
            widened.facts = facts;
            if !orders.is_empty() {
                widened.file_metadata.get_or_insert_default().orders = orders;
            }
            return Ok(Arc::new(widened));
        }
        self.project(ty, map)
    }

    fn project_flags(self: &Arc<Self>, map: &Mapping) -> VortexResult<Arc<Self>> {
        let Some(meta) = &self.file_metadata else {
            return Ok(self.clone());
        };
        let sources: Vec<_> = meta
            .validity_sources
            .iter()
            .filter_map(|(path, flags)| {
                Some((
                    FieldMapping::path(map, path, true)?.into_vec(),
                    flags.clone(),
                ))
            })
            .collect();
        if sources.is_empty() {
            Ok(self.clone())
        } else {
            Self::struct_flags(sources)
        }
    }
}

fn zones(get: &FieldZones, from: &DType, to: &DType, map: &Arc<Mapping>) -> FieldZones {
    let (get, from, to, map) = (get.clone(), from.clone(), to.clone(), map.clone());
    Arc::new(move |path: &FieldPath| {
        let physical = FieldMapping::path(&map, path, false)?;
        let at = |dtype: DType, path: &FieldPath| {
            path.iter().try_fold(dtype, |ty, i| {
                ty.as_struct_fields_opt()?.field_by_index(i.0)
            })
        };
        let source = at(from.clone(), &physical)?;
        let target = at(to.clone(), path)?;
        Some(get(&physical)?.promote(&source, &target))
    })
}

impl Cell<ZoneTable> {
    /// A typed decoder can supply wider values than its physical statistics.
    pub fn promote(self, source: &DType, target: &DType) -> Self {
        if source.eq_ignore_nullability(target) {
            return self;
        }
        let target = target.clone();
        Cell::bind(self, move |zones, session| {
            let target = target.union_nullability(zones.dtype().nullability());
            let table = zones.widen(&target, &mut ColumnPlan::context(session))?;
            let weight = table.weight();
            Ok(Step::Ready(table, weight))
        })
    }
}

// Keep the input recipe and row selection of an indivisible physical leaf.
struct Convert {
    inner: Arc<dyn ErasedCodec>,
    target: DType,
    fields: Arc<Mapping>,
}

impl ErasedCodec for Convert {
    fn output_type(&self) -> DType {
        self.target.clone()
    }
    fn array_cell(&self) -> Option<&Cell<ArrayRef>> {
        self.inner.array_cell()
    }
    fn cuts(&self, part: u32, opened: Option<&Opened>) -> Cuts {
        self.inner.cuts(part, opened)
    }
    fn block_end(&self, part: u32, row: u64) -> Option<u64> {
        self.inner.block_end(part, row)
    }
    fn open_erased(&self, part: u32, layout: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        self.inner.open_erased(part, layout, inputs)
    }
    fn decode_erased_with_preference(
        &self,
        run: &[Piece<Opened, RowSet>],
        prefer_encoded: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        project_array(
            self.inner
                .decode_erased_with_preference(run, prefer_encoded, ctx)?,
            &self.target,
            &self.fields,
            ctx,
        )
    }
}

fn project_array(
    array: ArrayRef,
    ty: &DType,
    map: &Mapping,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if map.is_empty() {
        return array.cast(ty.clone());
    }
    let len = array.len();
    let valid = |v: vortex_array::validity::Validity| v.union_nullability(ty.nullability());
    let child = |arrays: &[ArrayRef],
                 len: usize,
                 ty: &DType,
                 m: &FieldMapping,
                 ctx: &mut ExecutionCtx| match m {
        FieldMapping::Incompatible(error) => Err(vortex_err!("{error}")),
        FieldMapping::Constant(v) => Ok(ConstantArray::new(v.clone(), len).into_array()),
        FieldMapping::Physical(i) => arrays[i.0].clone().cast(ty.clone()),
        FieldMapping::Nested(i, children) => project_array(arrays[i.0].clone(), ty, children, ctx),
    };
    Ok(match ty {
        DType::Struct(fields, _) => {
            let data = array.execute::<StructArray>(ctx)?.into_data_parts();
            let columns = map
                .iter()
                .zip(fields.fields())
                .map(|(m, t)| child(&data.fields, len, &t, m, ctx))
                .collect::<VortexResult<Vec<_>>>()?;
            StructArray::try_new_with_dtype(columns, fields.clone(), len, valid(data.validity))?
                .into_array()
        }
        DType::FixedSizeList(item, width, _) => {
            let data = array.execute::<FixedSizeListArray>(ctx)?.into_data_parts();
            FixedSizeListArray::try_new(
                child(
                    std::slice::from_ref(&data.elements),
                    data.elements.len(),
                    item,
                    &map[0],
                    ctx,
                )?,
                *width,
                valid(data.validity),
                len,
            )?
            .into_array()
        }
        DType::List(..) | DType::Map(..) => {
            let data = if ty.is_map() {
                array.execute::<MapArray>(ctx)?.into_data_parts().entries
            } else {
                array.execute::<ListViewArray>(ctx)?
            }
            .into_data_parts();
            let elements = match ty {
                DType::List(item, _) => child(
                    std::slice::from_ref(&data.elements),
                    data.elements.len(),
                    item,
                    &map[0],
                    ctx,
                )?,
                DType::Map(entries, _) => {
                    project_array(data.elements, &entries.entries_dtype(), map, ctx)?
                }
                _ => unreachable!(),
            };
            let list = ListViewArray::try_new(
                elements,
                data.offsets,
                data.sizes,
                valid(data.validity),
                ctx,
            )?;
            match ty {
                DType::Map(entries, _) => MapArray::try_new(entries.clone(), list)?.into_array(),
                _ => list.into_array(),
            }
        }
        _ => array.cast(ty.clone())?,
    })
}
