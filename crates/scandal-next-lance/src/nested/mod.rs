//! A field tree in the output schema's order. Only struct fields above
//! repetition share the file's row coordinates. Every path through one of
//! those structs carries an independent copy of its validity.
mod blocks;
mod levels;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use blocks::Column;
pub(crate) use blocks::Leaf;
pub(crate) use blocks::{Block, Blocks};
pub(crate) use levels::Parts;
use levels::Path;
use scandal_next::plan::{Cell, Children, ColumnPlan as Plan, FieldOrdinal, Step};
use vortex_array::arrays::{FixedSizeListArray, ListViewArray, MapArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::page::Pages;

impl Pages {
    pub fn required(&self) -> Self {
        if self.dtype == DType::Null {
            return self.clone();
        }
        Self {
            dtype: self.dtype.as_nonnullable(),
            field: self.field.clone().with_nullable(false),
            ..self.clone()
        }
    }
}

struct Node {
    dtype: DType,
    children: Vec<Node>,
    /// First present physical path below this node, in the column's local order.
    source: Option<usize>,
    session: VortexSession,
}

type Witness = (Vec<FieldOrdinal>, Cell<Column>);

fn absent(dtype: &DType, rows: u64) -> VortexResult<Plan> {
    vortex_ensure!(
        dtype.is_nullable(),
        "missing required Lance field of type {dtype}"
    );
    Ok(Plan::constant(rows, Scalar::null(dtype.clone())))
}

pub(crate) struct Binding<'a> {
    pub session: &'a VortexSession,
    pub rows: u64,
    pub leaf: &'a mut dyn FnMut(&DType) -> VortexResult<Option<Leaf>>,
}

impl Binding<'_> {
    pub fn bind(&mut self, dtype: &DType) -> VortexResult<Plan> {
        let (plan, _) = self.field(dtype, 0)?;
        plan.ok_or_else(|| vortex_err!("no Lance columns for {dtype}"))
    }

    fn field(&mut self, dtype: &DType, depth: usize) -> VortexResult<(Option<Plan>, Vec<Witness>)> {
        let rows = self.rows;
        if let DType::Struct(fields, nulls) = dtype {
            let mut witnesses = Vec::new();
            let mut children = Vec::new();
            for (i, ty) in fields.fields().enumerate() {
                let (child, sources) = self.field(&ty, depth + 1)?;
                children.push((ty, child.map(Arc::new)));
                for (mut path, source) in sources {
                    path.insert(0, FieldOrdinal(i));
                    witnesses.push((path, source));
                }
            }
            if witnesses.is_empty() {
                return Ok((None, vec![]));
            }
            let flags = if nulls.is_nullable() {
                let sources = witnesses
                    .iter()
                    .map(|(path, source)| {
                        let get = Cell::read(source.clone(), move |column| {
                            Ok(Step::Ready(Arc::clone(&column.flags[depth]), 0))
                        });
                        (
                            path.clone(),
                            Arc::new(Plan::unopened(rows, DType::Bool(NonNullable), get)),
                        )
                    })
                    .collect();
                Some(Plan::struct_flags(sources)?)
            } else {
                None
            };
            let children = Children::new(move |i| {
                let (ty, child) = &children[i];
                match child {
                    Some(child) => Ok(Arc::clone(child)),
                    None => absent(ty, rows).map(Arc::new),
                }
            });
            let plan = Plan::structure(rows, dtype.clone(), children, flags)?;
            return Ok((Some(plan), witnesses));
        }
        let mut leaves = Vec::new();
        let node = self.node(dtype, &mut vec![None; depth], &mut leaves)?;
        if leaves.is_empty() {
            return Ok((None, vec![]));
        }
        let column = Column::open(node, leaves, depth, rows);
        let get = Cell::read(column.clone(), |column| {
            Ok(Step::Ready(Arc::clone(&column.values), 0))
        });
        Ok((
            Some(Plan::unopened(rows, dtype.clone(), get)),
            vec![(vec![], column)],
        ))
    }

    fn node(
        &mut self,
        dtype: &DType,
        sizes: &mut Vec<Option<usize>>,
        leaves: &mut Vec<Leaf>,
    ) -> VortexResult<Node> {
        let mut children = Vec::new();
        let first = leaves.len();
        let width = match dtype {
            DType::FixedSizeList(child, width, _) if child.is_struct() => Some(*width as usize),
            _ => None,
        };
        sizes.push(width);
        match dtype {
            DType::Struct(fields, _) => {
                for ty in fields.fields() {
                    children.push(self.node(&ty, sizes, leaves)?);
                }
            }
            DType::List(item, _) => children.push(self.node(item, sizes, leaves)?),
            DType::FixedSizeList(item, _, _) if width.is_some() => {
                children.push(self.node(item, sizes, leaves)?)
            }
            DType::Map(map, _) => children.push(self.node(&map.entries_dtype(), sizes, leaves)?),
            _ => {
                if let Some(mut leaf) = (self.leaf)(dtype)? {
                    leaf.sizes.clone_from(sizes);
                    leaves.push(leaf);
                }
            }
        }
        sizes.pop();
        Ok(Node {
            dtype: dtype.clone(),
            children,
            source: (leaves.len() > first).then_some(first),
            session: self.session.clone(),
        })
    }
}

impl Node {
    fn assemble(&self, paths: &[Path], depth: usize, rows: u64) -> VortexResult<Arc<Plan>> {
        let Some(source) = self.source else {
            return absent(&self.dtype, rows).map(Arc::new);
        };
        let path = &paths[source];
        let layer = &path.layers[depth];
        vortex_ensure!(
            layer.valid.len() as u64 == rows,
            "Lance layer {depth} has {} rows, expected {rows}",
            layer.valid.len()
        );
        if self.children.is_empty() {
            return Ok(Arc::clone(&path.values));
        }
        let flags = || self.dtype.is_nullable().then(|| layer.flags());
        let ty = self.dtype.as_nonnullable();
        let required = match &ty {
            DType::Struct(..) => {
                // Equal item counts can still place the same elements in
                // different rows when siblings come from different files.
                for i in self.children.iter().filter_map(|child| child.source) {
                    if paths[i].object != path.object {
                        vortex_ensure!(
                            paths[i].layers[..=depth] == path.layers[..=depth],
                            "Lance files disagree on shared offsets or validity"
                        );
                    }
                }
                let children = self
                    .children
                    .iter()
                    .map(|node| node.assemble(paths, depth + 1, rows))
                    .collect::<VortexResult<_>>()?;
                Plan::structure(rows, ty, Children::resident(children), None)?
            }
            DType::FixedSizeList(_, width, _) => {
                let width = *width;
                let elements =
                    self.children[0].assemble(paths, depth + 1, rows * u64::from(width))?;
                Plan::array(rows, ty, elements.array_value()?, move |a| {
                    Ok(FixedSizeListArray::try_new(
                        a.as_ref().clone(),
                        width,
                        Validity::NonNullable,
                        usize::try_from(rows)?,
                    )?
                    .into_array())
                })
            }
            _ => {
                let count = *layer
                    .offsets
                    .last()
                    .ok_or_else(|| vortex_err!("missing Lance offsets"))?;
                let elements = self.children[0].assemble(paths, depth + 1, count)?;
                if let DType::Map(map, _) = &ty {
                    let map = map.clone();
                    let offsets = PrimitiveArray::from_iter(
                        layer.offsets[..usize::try_from(rows)?].iter().copied(),
                    )
                    .into_array();
                    let sizes =
                        PrimitiveArray::from_iter(layer.offsets.windows(2).map(|w| w[1] - w[0]))
                            .into_array();
                    let session = self.session.clone();
                    Plan::array(rows, ty, elements.array_value()?, move |a| {
                        let entries = ListViewArray::try_new(
                            a.as_ref().clone(),
                            offsets.clone(),
                            sizes.clone(),
                            Validity::NonNullable,
                            &mut session.create_execution_ctx(),
                        )?;
                        Ok(MapArray::try_new(map.clone(), entries)?.into_array())
                    })
                } else {
                    let offsets = Plan::resident(
                        PrimitiveArray::from_iter(layer.offsets.iter().copied()).into_array(),
                    );
                    Plan::list(ty, offsets, elements, None)?
                }
            }
        };
        match flags() {
            Some(flags) => Plan::nullable(Arc::new(required), flags).map(Arc::new),
            None => Ok(Arc::new(required)),
        }
    }
}
