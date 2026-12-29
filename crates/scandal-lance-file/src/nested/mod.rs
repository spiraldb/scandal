//! A field tree in the output schema's order. Only struct fields above
//! repetition share the file's row coordinates. Every path through one of
//! those structs carries an independent copy of its validity.
mod blocks;
mod levels;
#[cfg(test)]
mod tests;

use std::sync::Arc;

pub(crate) use blocks::Leaf;
pub(crate) use blocks::{Block, Blocks};
pub(crate) use levels::Parts;
use levels::Path;
use scandal::plan::{Ancestors, Children, ColumnPlan as Plan, PhysicalPath, SchemaEvolution};
use vortex_array::arrays::{FixedSizeListArray, ListViewArray, MapArray, PrimitiveArray};
use vortex_array::dtype::DType;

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

pub(crate) struct Binding<'a> {
    pub session: &'a VortexSession,
    pub rows: u64,
    pub leaf: &'a mut dyn FnMut(&DType) -> VortexResult<Option<Leaf>>,
}

impl Binding<'_> {
    pub fn bind(&mut self, dtype: &DType) -> VortexResult<Arc<Plan>> {
        PhysicalPath::bind(dtype, self.rows, |path, ty| self.path(ty, path))
    }

    pub fn path(&mut self, dtype: &DType, path: &Ancestors) -> VortexResult<Option<PhysicalPath>> {
        let mut leaves = Vec::new();
        let depth = path.len();
        let mut layers = path.iter().map(|(_, n)| (None, n.is_nullable())).collect();
        let node = self.node(dtype, &mut layers, &mut leaves, true)?;
        if leaves.is_empty() {
            return Ok(None);
        }
        Ok(Some(PhysicalPath::unopened(
            self.rows,
            dtype.clone(),
            depth,
            node.open(leaves, depth, self.rows),
        )?))
    }

    fn node(
        &mut self,
        dtype: &DType,
        sizes: &mut Vec<(Option<usize>, bool)>,
        leaves: &mut Vec<Leaf>,
        root: bool,
    ) -> VortexResult<Node> {
        let mut children = Vec::new();
        let first = leaves.len();
        let width = match dtype {
            DType::FixedSizeList(child, width, _) if child.is_struct() => Some(*width as usize),
            _ => None,
        };
        sizes.push((width, dtype.is_nullable()));
        match dtype {
            DType::List(item, _) => children.push(self.node(item, sizes, leaves, false)?),
            DType::FixedSizeList(item, _, _) if width.is_some() => {
                children.push(self.node(item, sizes, leaves, false)?)
            }
            DType::Map(map, _) => {
                children.push(self.node(&map.entries_dtype(), sizes, leaves, false)?)
            }
            _ => {
                if let Some(mut leaf) = (self.leaf)(dtype)? {
                    leaf.sizes.clone_from(sizes);
                    leaves.push(leaf);
                } else if !root && let DType::Struct(fields, _) = dtype {
                    for ty in fields.fields() {
                        children.push(self.node(&ty, sizes, leaves, false)?);
                    }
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
            return Ok(Arc::new(Plan::constant(
                rows,
                SchemaEvolution::missing(&self.dtype)?,
            )));
        };
        let path = &paths[source];
        let layer = &path.layers[depth];
        vortex_ensure!(
            layer.valid.len() as u64 == rows,
            "Lance layer {depth} has {} rows, expected {rows}",
            layer.valid.len()
        );
        if self.children.is_empty() {
            return Arc::clone(&path.values).promote(&self.dtype);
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
