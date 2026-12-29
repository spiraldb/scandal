//! Row ranges are in file coordinates above the first repeated layer.
//! Page and chunk boundaries can differ between sibling leaves.
use std::ops::Range;
use std::sync::Arc;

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

pub(crate) struct Blocks(pub Vec<Block>);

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
                Some(Layout::ConstantLayout(l)) => Cell::ready(Blocks(vec![Block {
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
    fn concat(node: &Node, depth: usize, parts: Vec<(u64, Cell<Self>)>) -> VortexResult<Self> {
        let build = |ty: DType, flag: Option<usize>| {
            let children = parts
                .iter()
                .map(|(rows, cell)| {
                    let get = Cell::read(cell.clone(), move |column| {
                        let part = flag.map_or(&column.values, |i| &column.flags[i]);
                        Ok(Step::Ready(Arc::clone(part), 0))
                    });
                    Arc::new(Plan::packed(*rows, ty.clone(), get))
                })
                .collect();
            Ok::<_, vortex_error::VortexError>(Arc::new(Plan::concat(ty, children)?))
        };
        Ok(Self {
            values: build(node.dtype.clone(), None)?,
            flags: (0..depth)
                .map(|i| build(DType::Bool(NonNullable), Some(i)))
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
                    let blocks = indexes.collect::<Vec<_>>();
                    let mut cuts = vec![start, end];
                    for ((index, leaf), &base) in blocks.iter().zip(leaves.iter()).zip(&bases) {
                        let stride = leaf.stride();
                        for block in &index.0 {
                            for edge in [
                                base + block.rows.start / stride,
                                base + block.rows.end.div_ceil(stride),
                            ] {
                                if edge > start && edge < end {
                                    cuts.push(edge);
                                }
                            }
                        }
                    }
                    cuts.sort_unstable();
                    cuts.dedup();
                    let mut windows = Vec::new();
                    for range in cuts.windows(2) {
                        let rows = range[1] - range[0];
                        let mut inputs = Vec::new();
                        let mut paths = Vec::new();
                        for ((index, leaf), &base) in blocks.iter().zip(leaves.iter()).zip(&bases) {
                            let stride = leaf.stride();
                            let start = (range[0] - base) * stride;
                            let end = start + rows * stride;
                            let first = index.0.partition_point(|b| b.rows.end <= start);
                            let last = index.0.partition_point(|b| b.rows.start < end);
                            let selected = index
                                .0
                                .get(first..last)
                                .filter(|s| !s.is_empty())
                                .ok_or_else(|| vortex_err!("missing Lance chunk"))?;
                            let first_row = selected[0].rows.start;
                            let offset = first_row
                                + u64::from(first > 0 && index.0[first - 1].rows.end > first_row);
                            let from = inputs.len();
                            inputs.extend(selected.iter().map(|b| b.parts.clone()));
                            paths.push((
                                from..inputs.len(),
                                usize::try_from(start - offset)?..usize::try_from(end - offset)?,
                            ));
                        }
                        let (node, leaves) = (Arc::clone(&node), Arc::clone(&leaves));
                        let cell = Cell::read(inputs, move |inputs| {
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
                            let flags =
                                paths[0].layers[..depth].iter().map(|l| l.flags()).collect();
                            let values = node.assemble(&paths, depth, rows)?;
                            Ok(Step::Ready(
                                Self { values, flags },
                                rows as usize * (depth + 1),
                            ))
                        });
                        windows.push((rows, cell));
                    }
                    Ok(Step::Ready(Self::concat(&node, depth, windows)?, 0))
                });
                parts.push((end - start, cell));
                start = end;
            }
            Ok(Step::Ready(Self::concat(&node, depth, parts)?, 0))
        })
    }
}
