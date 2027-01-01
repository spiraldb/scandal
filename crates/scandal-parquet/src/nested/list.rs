//! The smallest leaf below each node supplies its boundaries by default.
//! A requested leaf can supply every enclosing list boundary along its path.
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{DataType, Field};
use bytes::Bytes;
use parquet::file::metadata::RowGroupMetaData;
use scandal::plan::{Buffer, Cell, Children, ColumnPlan as Plan, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Field as Part, FieldPath};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure};

use super::{Footer, Pack, Reader, Window, streams::Column, values::Values};
use crate::dictionary::Dictionary;
use crate::levels::{Node, Path};
use crate::pages::ParquetPageDecoder;
use crate::pages::decompress::PageHead;

pub(super) struct Split {
    pub root: Arc<Branch>,
    paths: Vec<Leaf>,
}

pub(super) struct Leaf {
    pub path: Path,
    pub values: Arc<Values>,
    /// Ancestors before this depth get their levels from a sibling.
    pub first: usize,
    outer_list: Option<usize>,
}

pub(super) struct Branch {
    pub dtype: DType,
    pub anchor: usize,
    pub depth: usize,
    leaves: Range<usize>,
    pub children: Vec<Arc<Self>>,
}

impl Split {
    pub fn new(
        footer: &Footer,
        group: usize,
        leaves: &[usize],
        field: &Field,
        dtype: &DType,
        ancestors: Vec<Node>,
    ) -> Option<Self> {
        let mut binding = Binding {
            group: footer.metadata.row_group(group),
            leaves,
            nodes: ancestors,
            paths: Vec::new(),
        };
        let root = binding.bind(field, dtype)?;
        let mut paths = binding.paths;
        paths[root.anchor].first = 0;
        (paths.len() == leaves.len()).then_some(Self { root, paths })
    }
}

struct Binding<'a> {
    group: &'a RowGroupMetaData,
    leaves: &'a [usize],
    nodes: Vec<Node>,
    paths: Vec<Leaf>,
}

impl Binding<'_> {
    fn bind(&mut self, field: &Field, dtype: &DType) -> Option<Arc<Branch>> {
        let depth = self.nodes.len();
        let first = self.paths.len();
        let nullable = field.is_nullable();
        let mut children = vec![];
        match (field.data_type(), dtype) {
            (
                DataType::List(item)
                | DataType::LargeList(item)
                | DataType::ListView(item)
                | DataType::LargeListView(item),
                DType::List(element, _),
            ) => {
                self.nodes.push(Node::List(nullable));
                children.push(self.bind(item, element)?);
            }
            (DataType::Struct(fields), DType::Struct(types, _)) => {
                self.nodes.push(Node::Struct(nullable));
                for (i, child) in fields.iter().enumerate() {
                    children.push(self.bind(child, &types.field_by_index(i)?)?);
                }
            }
            _ => {
                self.nodes.push(Node::Leaf(nullable));
                let column = self
                    .group
                    .column(*self.leaves.get(first)?)
                    .column_descr_ptr();
                let path = Path::new(&self.nodes).ok()?;
                if !path.matches(column.max_rep_level(), column.max_def_level())
                    || !ParquetPageDecoder::supports_dtype(&column, dtype)
                {
                    return None;
                }
                // A scalar under an outer struct exposes validity separately.
                let dtype = if path.thresholds().is_empty() {
                    dtype.as_nonnullable()
                } else {
                    dtype.clone()
                };
                self.paths.push(Leaf {
                    path,
                    first: depth,
                    outer_list: self.nodes.iter().position(|n| matches!(n, Node::List(_))),
                    values: Arc::new(Values { column, dtype }),
                });
            }
        }
        self.nodes.pop();
        let anchor = (first..self.paths.len())
            .min_by_key(|&i| self.group.column(self.leaves[i]).compressed_size())?;
        self.paths[anchor].first = depth;
        Some(Arc::new(Branch {
            dtype: dtype.clone(),
            anchor,
            depth,
            leaves: first..self.paths.len(),
            children,
        }))
    }
}

struct Source {
    values: Cell<Column>,
    with_levels: Option<Cell<Column>>,
}

impl Branch {
    /// The enclosing list supplies the child count. The next list's count
    /// is known once its own anchor arrives, even without a page index.
    fn packed(
        self: &Arc<Self>,
        rows: u64,
        paths: Arc<[Source]>,
        allocator: BufferAllocatorRef,
    ) -> Plan {
        let open = |anchor, column: &Cell<Column>| {
            let branch = Arc::clone(self);
            let paths = Arc::clone(&paths);
            let allocator = allocator.clone();
            Cell::read(column.clone(), move |column| {
                let plan = branch.plan(rows, anchor, &column, &paths, &allocator)?;
                Ok(Step::Ready(plan, 0))
            })
        };
        let default = open(self.anchor, &paths[self.anchor].values);
        let mut plan = Plan::packed(rows, self.dtype.clone(), default);
        if self.leaves.len() > 1 {
            self.visit_leaves(&mut Vec::new(), &mut |path, leaf| {
                if leaf != self.anchor {
                    let source = &paths[leaf];
                    let levels = source.with_levels.as_ref().unwrap_or(&source.values);
                    plan.add_list_levels(FieldPath::from(path.to_vec()), open(leaf, levels));
                }
            });
        }
        plan
    }

    fn visit_leaves(&self, path: &mut Vec<Part>, visit: &mut impl FnMut(&[Part], usize)) {
        if self.children.is_empty() {
            visit(path, self.anchor);
            return;
        }
        for (i, child) in self.children.iter().enumerate() {
            path.push(match &self.dtype {
                DType::Struct(fields, _) => Part::Name(fields.names()[i].clone()),
                _ => Part::ElementType,
            });
            child.visit_leaves(path, visit);
            path.pop();
        }
    }

    fn plan(
        &self,
        rows: u64,
        anchor: usize,
        column: &Column,
        paths: &Arc<[Source]>,
        allocator: &BufferAllocatorRef,
    ) -> VortexResult<Arc<Plan>> {
        let flags = || {
            self.dtype
                .is_nullable()
                .then(|| Arc::clone(column.valid(self.depth)))
        };
        let plan = match &self.dtype {
            DType::List(..) => {
                let offsets = column.offsets(self.depth);
                vortex_ensure!(
                    offsets.len() as u64 == rows + 1,
                    "inconsistent list lengths"
                );
                let count = offsets[offsets.len() - 1];
                let values = self.children[0].plan(count, anchor, column, paths, allocator)?;
                let offsets = Plan::resident(
                    PrimitiveArray::new(
                        allocator.copy_from(offsets).freeze(),
                        Validity::NonNullable,
                    )
                    .into_array(),
                );
                self.list(offsets, values, None, flags())?
            }
            DType::Struct(..) => {
                let fields = self
                    .children
                    .iter()
                    .map(|child| {
                        if child.leaves.contains(&anchor) {
                            child.plan(rows, anchor, column, paths, allocator)
                        } else {
                            Ok(Arc::new(child.packed(
                                rows,
                                Arc::clone(paths),
                                allocator.clone(),
                            )))
                        }
                    })
                    .collect::<VortexResult<_>>()?;
                Plan::structure(
                    rows,
                    self.dtype.clone(),
                    Children::resident(fields),
                    flags(),
                )?
            }
            _ => {
                vortex_ensure!(column.values.rows() == rows, "inconsistent element count");
                return Ok(Arc::clone(&column.values));
            }
        };
        Ok(Arc::new(plan))
    }

    pub(super) fn list(
        &self,
        offsets: Arc<Plan>,
        elements: Arc<Plan>,
        sizes: Option<Arc<Plan>>,
        flags: Option<Arc<Plan>>,
    ) -> VortexResult<Plan> {
        let list = Plan::list(self.dtype.as_nonnullable(), offsets, elements, sizes)?;
        match flags {
            Some(valid) => Plan::nullable(Arc::new(list), valid),
            None => Ok(list),
        }
    }
}

impl Pack {
    pub(super) fn split(&self) -> &Split {
        let Reader::Split(split) = &self.reader else {
            unreachable!("bound Parquet leaf paths")
        };
        split
    }

    pub(super) fn path(&self, i: usize) -> &Leaf {
        &self.split().paths[i]
    }

    pub(super) fn dictionary(
        &self,
        i: usize,
        range: Range<u64>,
        embedded: Option<(PageHead, Bytes)>,
    ) -> VortexResult<Dictionary> {
        let values = &self.path(i).values;
        let leaf = self.leaves[i];
        Ok(Dictionary::new(
            self.footer.need(&range)?,
            embedded.map(Cell::ready),
            self.footer.ordinal(self.group, leaf),
            self.footer.metadata.row_group(self.group).column(leaf),
            &values.dtype,
            &values.dtype,
            &self.footer.session,
        ))
    }
}

impl Window {
    pub(super) fn apart(
        self,
        inputs: Vec<Buffer<Cell<Bytes>>>,
        ranges: Vec<Range<u64>>,
        dictionaries: &[Option<Dictionary>],
    ) -> (Plan, Cell<Column>) {
        let window = Arc::new(self);
        let pack = &window.pack;
        let rows = window.rows.end - window.rows.start;
        let mut paths = Vec::new();
        let mut parts = inputs.into_iter().zip(ranges).peekable();
        for (i, chunk) in pack.chunks.iter().enumerate() {
            let mut inputs = Vec::new();
            let mut ranges = Vec::new();
            while let Some((input, range)) =
                parts.next_if(|(_, range)| chunk.contains(&range.start))
            {
                inputs.push(input);
                ranges.push(range);
            }
            let make = |inputs: Vec<Buffer<Cell<Bytes>>>, first| {
                let window = Arc::clone(&window);
                let ranges = ranges.clone();
                let dictionary = dictionaries.get(i).cloned().flatten();
                Cell::read(inputs, move |inputs| {
                    let slices = ranges
                        .iter()
                        .cloned()
                        .zip(inputs.map(|input| match input {
                            Buffer::Read(bytes) => bytes.clone().into_bytes(),
                            Buffer::Shared(bytes) => Bytes::clone(&bytes),
                        }))
                        .collect::<Vec<_>>();
                    let (column, weight) =
                        window.column(i, &slices, dictionary.clone(), None, first)?;
                    Ok(Step::Ready(column, weight))
                })
            };
            let leaf = pack.path(i);
            let with_levels = leaf
                .outer_list
                .filter(|&d| d < leaf.first)
                .map(|depth| make(inputs.clone(), depth));
            paths.push(Source {
                values: make(inputs, leaf.first),
                with_levels,
            });
        }
        let root = &pack.split().root;
        let anchor = paths[root.anchor].values.clone();
        if !pack.dtype.is_list() {
            let child = Column::values(anchor.clone(), rows, pack.dtype.as_nonnullable());
            let plan = if pack.dtype.is_nullable() {
                let valid = Column::flags(anchor.clone(), pack.depth, rows);
                Plan::nullable(Arc::new(child), Arc::new(valid))
                    .vortex_expect("matching level stream")
            } else {
                child
            };
            return (plan, anchor);
        }
        (
            root.packed(rows, paths.into(), pack.footer.session.allocator()),
            anchor,
        )
    }
}
