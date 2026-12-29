//! Row ranges are in file coordinates above the first repeated layer.
//! Page and chunk boundaries can differ between sibling leaves.
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use lance_encoding::decoder::{ColumnInfo, PageEncoding};
use lance_encoding::format::metadata::page_layout::Layout;
use scandal_next::plan::{Cell, ColumnPlan as Plan, Step};
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::{Node, Parts, levels::Path};
use crate::page::Pages;
use crate::{constant, full_zip, mini_block};

pub(crate) struct Block {
    /// Both the first and last row may continue in another block.
    pub rows: Range<u64>,
    pub parts: Cell<Parts>,
}

pub(crate) enum Blocks {
    Chunks(Vec<Block>),
    Records(Box<dyn Fn(Range<u64>) -> VortexResult<Cell<Parts>> + Send + Sync>),
}

impl Blocks {
    fn select(
        &self,
        range: Range<u64>,
        inputs: &mut Vec<Cell<Parts>>,
    ) -> VortexResult<Range<usize>> {
        let offset = match self {
            Self::Records(read) => {
                inputs.push(read(range.clone())?);
                range.start
            }
            Self::Chunks(chunks) => {
                let first = chunks.partition_point(|b| b.rows.end <= range.start);
                let last = chunks.partition_point(|b| b.rows.start < range.end);
                let selected = chunks
                    .get(first..last)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| vortex_err!("missing Lance chunk"))?;
                inputs.extend(selected.iter().map(|b| b.parts.clone()));
                // A partial first row has no start marker in this chunk.
                let row = selected[0].rows.start;
                row + u64::from(first > 0 && chunks[first - 1].rows.end > row)
            }
        };
        vortex_ensure!(range.start >= offset, "missing Lance row start");
        Ok(usize::try_from(range.start - offset)?..usize::try_from(range.end - offset)?)
    }
}

pub(crate) struct Leaf {
    pub pages: Pages,
    pub sizes: Vec<Option<usize>>,
    pub metadata: Cell<Arc<ColumnInfo>>,
}

struct Page {
    start: u64,
    end: u64,
    blocks: Cell<Blocks>,
}

impl Leaf {
    fn stride(&self) -> u64 {
        self.sizes.iter().flatten().map(|&n| n as u64).product()
    }

    fn pages(&self, info: &ColumnInfo, rows: u64) -> VortexResult<Vec<Page>> {
        let mut pages = Vec::new();
        let mut start = 0;
        let stride = self.stride();
        for page in info.page_infos.iter() {
            let PageEncoding::Structural(layout) = &page.encoding else {
                vortex_bail!("expected structural Lance pages")
            };
            let blocks = match &layout.layout {
                Some(Layout::MiniBlockLayout(l)) => mini_block::nested(&self.pages, page, l)?,
                Some(Layout::ConstantLayout(l)) => Cell::ready(Blocks::Chunks(vec![Block {
                    rows: 0..page.num_rows,
                    parts: constant::nested(&self.pages, page, l)?,
                }])),
                Some(Layout::FullZipLayout(l)) => full_zip::nested(&self.pages, page, l)?,
                _ => vortex_bail!("unsupported nested Lance encoding"),
            };
            vortex_ensure!(
                stride > 0 && page.num_rows % stride == 0,
                "incomplete fixed-size Lance page"
            );
            let end = start + page.num_rows / stride;
            pages.push(Page { start, end, blocks });
            start = end;
        }
        vortex_ensure!(start == rows, "Lance column covers {start} of {rows} rows");
        Ok(pages)
    }
}

/// One value column with the validity of every enclosing row struct.
pub(super) struct Column {
    pub values: Arc<Plan>,
    pub flags: Vec<Arc<Plan>>,
}

impl Column {
    fn packed(node: &Node, depth: usize, rows: u64, cell: Cell<Self>) -> Self {
        let build = |ty, flag: Option<usize>| {
            let get = Cell::read(cell.clone(), move |column| {
                let part = flag.map_or(&column.values, |i| &column.flags[i]);
                Ok(Step::Ready(Arc::clone(part), 0))
            });
            Arc::new(Plan::packed(rows, ty, get))
        };
        Self {
            values: build(node.dtype.clone(), None),
            flags: (0..depth)
                .map(|j| build(DType::Bool(NonNullable), Some(j)))
                .collect(),
        }
    }

    fn concat(node: &Node, depth: usize, parts: Vec<(u64, Cell<Self>)>) -> VortexResult<Self> {
        let mut flags = vec![vec![]; depth];
        let mut values = Vec::new();
        for (rows, cell) in parts {
            let column = Self::packed(node, depth, rows, cell);
            for (out, flag) in flags.iter_mut().zip(column.flags) {
                out.push(flag);
            }
            values.push(column.values);
        }
        Ok(Self {
            values: Arc::new(Plan::concat(node.dtype.clone(), values)?),
            flags: flags
                .into_iter()
                .map(|parts| Plan::concat(DType::Bool(NonNullable), parts).map(Arc::new))
                .collect::<VortexResult<_>>()?,
        })
    }

    pub fn open(node: Node, leaves: Vec<Leaf>, depth: usize, rows: u64) -> Cell<Self> {
        let metadata = leaves
            .iter()
            .map(|leaf| leaf.metadata.clone())
            .collect::<Vec<_>>();
        let leaves: Arc<[_]> = leaves.into();
        let node = Arc::new(node);
        Cell::read(metadata, move |infos| {
            let pages = infos
                .zip(leaves.iter())
                .map(|(info, leaf)| leaf.pages(&info, rows))
                .collect::<VortexResult<Vec<_>>>()?;
            let mut parts = vec![];
            let mut start = 0;
            while start < rows {
                let group = pages
                    .iter()
                    .map(|pages| &pages[pages.partition_point(|p| p.end <= start)])
                    .collect::<Vec<_>>();
                let end = group
                    .iter()
                    .map(|p| p.end)
                    .min()
                    .ok_or_else(|| vortex_err!("empty Lance group"))?;
                let bases = group.iter().map(|p| p.start).collect::<Vec<_>>();
                let indexes = group.iter().map(|p| p.blocks.clone()).collect::<Vec<_>>();
                let (node, leaves) = (Arc::clone(&node), Arc::clone(&leaves));
                let cell = Cell::read(indexes, move |indexes| {
                    let group = Group {
                        node: Arc::clone(&node),
                        leaves: Arc::clone(&leaves),
                        bases: bases.clone(),
                        indexes: indexes.collect(),
                        depth,
                    };
                    let column = group.windows(start..end)?;
                    Ok(Step::Ready(column, 0))
                });
                parts.push((end - start, cell));
                start = end;
            }
            Ok(Step::Ready(Self::concat(&node, depth, parts)?, 0))
        })
    }
}

/// One page per physical path, clipped to the same interval of rows.
struct Group {
    node: Arc<Node>,
    leaves: Arc<[Leaf]>,
    bases: Vec<u64>,
    indexes: Vec<Arc<Blocks>>,
    depth: usize,
}

impl Group {
    fn windows(self, range: Range<u64>) -> VortexResult<Column> {
        let mut cuts = vec![range.start, range.end];
        for ((index, leaf), &base) in self.indexes.iter().zip(self.leaves.iter()).zip(&self.bases) {
            let Blocks::Chunks(chunks) = index.as_ref() else {
                return self.records(range);
            };
            let stride = leaf.stride();
            for block in chunks {
                for edge in [
                    base + block.rows.start / stride,
                    base + block.rows.end.div_ceil(stride),
                ] {
                    if range.contains(&edge) {
                        cuts.push(edge);
                    }
                }
            }
        }
        cuts.sort_unstable();
        cuts.dedup();
        let windows = cuts
            .windows(2)
            .map(|w| Ok((w[1] - w[0], self.window(w[0]..w[1])?)))
            .collect::<VortexResult<_>>()?;
        Column::concat(&self.node, self.depth, windows)
    }

    /// A zipped page has one address per row. Construct recipes only for
    /// selected rows and share each recipe across values and parent masks.
    fn records(self, range: Range<u64>) -> VortexResult<Column> {
        let n = range.end - range.start;
        let ends: Arc<[u64]> = (1..=n).collect();
        let slots: Arc<[OnceLock<Column>]> = (0..n).map(|_| OnceLock::new()).collect();
        let group = Arc::new(self);
        let build = |dtype, flag: Option<usize>| {
            let slots = Arc::clone(&slots);
            let group = Arc::clone(&group);
            Plan::lazy(dtype, Arc::clone(&ends), move |i| {
                let slot = &slots[i];
                if slot.get().is_none() {
                    let row = range.start + i as u64;
                    let cell = group.window(row..row + 1)?;
                    let column = Column::packed(&group.node, group.depth, 1, cell);
                    let _ = slot.set(column);
                }
                let column = slot.get().ok_or_else(|| vortex_err!("missing Lance row"))?;
                Ok(Arc::clone(
                    flag.map_or(&column.values, |j| &column.flags[j]),
                ))
            })
            .map(Arc::new)
        };
        Ok(Column {
            values: build(group.node.dtype.clone(), None)?,
            flags: (0..group.depth)
                .map(|j| build(DType::Bool(NonNullable), Some(j)))
                .collect::<VortexResult<_>>()?,
        })
    }

    fn window(&self, range: Range<u64>) -> VortexResult<Cell<Column>> {
        let mut inputs = Vec::new();
        let mut paths = Vec::new();
        let rows = range.end - range.start;
        for ((index, leaf), &base) in self.indexes.iter().zip(self.leaves.iter()).zip(&self.bases) {
            let stride = leaf.stride();
            let start = (range.start - base) * stride;
            let from = inputs.len();
            let local = index.select(start..start + rows * stride, &mut inputs)?;
            paths.push((from..inputs.len(), local));
        }
        let (node, leaves, depth) = (Arc::clone(&self.node), Arc::clone(&self.leaves), self.depth);
        Ok(Cell::read(inputs, move |inputs| {
            let inputs = inputs.collect::<Vec<_>>();
            let paths = paths
                .iter()
                .zip(leaves.iter())
                .map(|((blocks, range), leaf)| {
                    Path::decode(
                        &inputs[blocks.clone()],
                        range.clone(),
                        &leaf.sizes,
                        &leaf.pages,
                    )
                })
                .collect::<VortexResult<Vec<_>>>()?;
            let flags = paths[0].layers[..depth].iter().map(|l| l.flags()).collect();
            let values = node.assemble(&paths, depth, rows)?;
            Ok(Step::Ready(
                Column { values, flags },
                usize::try_from(rows)? * (depth + 1),
            ))
        }))
    }
}
