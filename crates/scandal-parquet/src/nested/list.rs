//! The cheapest physical path supplies the shared list boundaries and struct flags.
//! Each other path has its own page inputs. Its values are needed only when
//! that field of the elements is requested.
use std::ops::Range;
use std::sync::Arc;
use vortex_error::VortexExpect;

use arrow_schema::DataType;
use bytes::Bytes;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use scandal::plan::{Buffer, Cell, Children, ColumnPlan as Plan, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_error::{VortexResult, vortex_err};

use super::{Pack, Window, streams::Column, values::Values};
use crate::dictionary::Dictionary;
use crate::levels::{Node, Path};

impl Pack {
    pub(super) fn path(&self, i: usize) -> Option<(Path, Values)> {
        let mut nodes = self.ancestors.clone();
        let (field, dtype) =
            if let (DataType::List(item) | DataType::LargeList(item), DType::List(element, _)) =
                (self.field.data_type(), &self.dtype)
            {
                nodes.push(Node::List(self.field.is_nullable()));
                match (item.data_type(), element.as_ref()) {
                    (DataType::Struct(children), DType::Struct(fields, _)) => {
                        nodes.push(Node::Struct(item.is_nullable()));
                        (Arc::clone(children.get(i)?), fields.field_by_index(i)?)
                    }
                    _ => (Arc::clone(item), element.as_ref().clone()),
                }
            } else {
                (
                    Arc::new(self.field.as_ref().clone().with_nullable(false)),
                    self.dtype.as_nonnullable(),
                )
            };
        // Other physical conversions stay with the general Arrow reader.
        if !matches!(
            field.data_type(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
        ) {
            return None;
        }
        nodes.push(Node::Leaf(if self.dtype.is_list() {
            field.is_nullable()
        } else {
            self.field.is_nullable()
        }));
        let column = self
            .footer
            .metadata
            .row_group(self.group)
            .column(self.leaves[i])
            .column_descr_ptr();
        let repeated = self.dtype.is_list();
        let defined = usize::from(repeated)
            + nodes
                .iter()
                .filter(|node| {
                    matches!(
                        node,
                        Node::Struct(true) | Node::List(true) | Node::Leaf(true)
                    )
                })
                .count();
        if column.max_rep_level() != i16::from(repeated)
            || column.max_def_level() != i16::try_from(defined).ok()?
        {
            return None;
        }
        Some((
            Path::new(&nodes).ok()?,
            Values {
                column,
                field,
                dtype,
                session: self.footer.session.clone(),
            },
        ))
    }

    pub(super) fn splittable(&self) -> bool {
        (0..self.leaves.len()).all(|i| self.path(i).is_some())
    }

    pub(super) fn dictionary(&self, i: usize, range: Range<u64>) -> VortexResult<Dictionary> {
        let (_, values) = self.path(i).ok_or_else(|| vortex_err!("no element path"))?;
        let leaf = self.leaves[i];
        Ok(Dictionary::new(
            self.footer.need(&range)?,
            None,
            self.footer.ordinal(self.group, leaf),
            self.footer.metadata.row_group(self.group).column(leaf),
            &values.dtype,
            &values.dtype,
            self.footer.session.allocator(),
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
            let window = Arc::clone(&window);
            let dictionary = dictionaries.get(i).cloned().flatten();
            let path = Cell::read(inputs, move |inputs| {
                let slices = ranges
                    .iter()
                    .cloned()
                    .zip(inputs.map(|input| match input {
                        Buffer::Read(bytes) => bytes.clone().into_bytes(),
                        Buffer::Shared(bytes) => Bytes::clone(&bytes),
                    }))
                    .collect::<Vec<_>>();
                let (column, weight) = window.column(i, &slices, dictionary.clone())?;
                Ok(Step::Ready(column, weight))
            });
            paths.push(path);
        }
        let dtype = pack.dtype.clone();
        let index = pack.anchor;
        let anchor = paths[index].clone();
        if !pack.dtype.is_list() {
            let values = Cell::read(anchor.clone(), |column| {
                Ok(Step::Ready(Arc::clone(&column.values), 0))
            });
            let child = Plan::packed(rows, dtype.as_nonnullable(), values);
            let plan = if dtype.is_nullable() {
                let valid = Column::flags(anchor.clone(), pack.ancestors.len(), rows);
                Plan::nullable(Arc::new(child), Arc::new(valid))
                    .vortex_expect("matching level stream")
            } else {
                child
            };
            return (plan, anchor);
        }
        let allocator = pack.footer.session.allocator();
        let lists = Cell::read(anchor.clone(), move |first| {
            let DType::List(element, _) = &dtype else {
                unreachable!()
            };
            let count = first.values.rows();
            let values = if let DType::Struct(fields, nulls) = element.as_ref() {
                let mut children = Vec::with_capacity(paths.len());
                for (i, path) in paths.iter().enumerate() {
                    if i == index {
                        children.push(Arc::clone(&first.values));
                        continue;
                    }
                    let dtype = fields
                        .field_by_index(i)
                        .ok_or_else(|| vortex_err!("missing element field"))?;
                    let child = Cell::read(path.clone(), |path| {
                        Ok(Step::Ready(Arc::clone(&path.values), 0))
                    });
                    children.push(Arc::new(Plan::packed(count, dtype, child)));
                }
                let flags = nulls
                    .is_nullable()
                    .then(|| first.struct_valid.clone())
                    .flatten();
                Arc::new(Plan::structure(
                    count,
                    element.as_ref().clone(),
                    Children::resident(children),
                    flags,
                )?)
            } else {
                Arc::clone(&first.values)
            };
            let offsets = Plan::resident(
                PrimitiveArray::new(
                    allocator.copy_from(&first.lists.offsets).freeze(),
                    Validity::NonNullable,
                )
                .into_array(),
            );
            let lists = Plan::list(dtype.as_nonnullable(), offsets, values, None)?;
            let plan = if dtype.is_nullable() {
                Plan::nullable(
                    Arc::new(lists),
                    Plan::resident(first.valid(allocator.clone())),
                )?
            } else {
                lists
            };
            Ok(Step::Ready(Arc::new(plan), 0))
        });
        (Plan::packed(rows, pack.dtype.clone(), lists), anchor)
    }
}

impl Pack {
    /// A definition at or above the repeated group's threshold contributes one
    /// element, even for a null item. Thus each leaf can keep its own page cuts.
    pub(super) fn indexed(
        self: &Arc<Self>,
        indexes: &Arc<[Arc<[PageLocation]>]>,
        columns: &[Arc<ColumnIndexMetaData>],
    ) -> VortexResult<Option<Plan>> {
        let DType::List(element, _) = &self.dtype else {
            return Ok(None);
        };
        let threshold = 1
            + usize::from(self.field.is_nullable())
            + self
                .ancestors
                .iter()
                .filter(|n| matches!(n, Node::Struct(true)))
                .count();
        let index = DType::Primitive(PType::U64, NonNullable);
        let boolean = DType::Bool(NonNullable);
        let (mut starts, mut sizes, mut flags) = (vec![], vec![], vec![]);
        let (mut fields, mut shared, mut dictionaries) = (vec![], vec![], vec![]);
        let mut struct_flags = vec![];
        for (i, (pages, column)) in indexes.iter().zip(columns).enumerate() {
            if column.num_pages() != pages.len() as u64 {
                return Ok(None);
            }
            let (_, values) = self.path(i).vortex_expect("declared field path");
            let prefix = self.chunks[i].start..pages[0].offset as u64;
            let dictionary = (!prefix.is_empty())
                .then(|| self.dictionary(i, prefix))
                .transpose()?;
            let mut parts = vec![];
            let mut base = 0;
            for (j, page) in pages.iter().enumerate() {
                let Some(hist) = column.definition_level_histogram(j) else {
                    return Ok(None);
                };
                let count = u64::try_from(hist[threshold..].iter().sum::<i64>())?;
                let end = pages
                    .get(j + 1)
                    .map_or(self.rows, |p| p.first_row_index as u64);
                let rows = page.first_row_index as u64..end;
                let parents = rows.end - rows.start;
                let start = page.offset as u64;
                let range = start..start + page.compressed_page_size as u64;
                let span = self.footer.need(&range)?;
                let window = Window {
                    pack: Arc::clone(self),
                    rows,
                    indexes: Arc::clone(indexes),
                };
                let dict = dictionary.clone();
                let path = Cell::read(span, move |bytes| {
                    let slices = [(range.clone(), bytes.clone().into_bytes())];
                    let (column, weight) = window.column(i, &slices, dict.clone())?;
                    Ok(Step::Ready(column, weight))
                });
                if i == self.anchor {
                    // Sizes avoid asking for the next page at a page boundary.
                    let allocator = self.footer.session.allocator();
                    starts.push(Arc::new(Plan::array(
                        parents,
                        index.clone(),
                        path.clone(),
                        move |c| {
                            let count = usize::try_from(parents)?;
                            let mut offsets = allocator.with_capacity(count);
                            offsets.extend(c.lists.offsets.iter().take(count).map(|&o| base + o));
                            Ok(PrimitiveArray::new(offsets.freeze(), Validity::NonNullable)
                                .into_array())
                        },
                    )));
                    let allocator = self.footer.session.allocator();
                    sizes.push(Arc::new(Plan::array(
                        parents,
                        index.clone(),
                        path.clone(),
                        move |c| {
                            let mut sizes = allocator.with_capacity(usize::try_from(parents)?);
                            sizes.extend(c.lists.offsets.windows(2).map(|w| w[1] - w[0]));
                            Ok(PrimitiveArray::new(sizes.freeze(), Validity::NonNullable)
                                .into_array())
                        },
                    )));
                    if self.dtype.is_nullable() {
                        let allocator = self.footer.session.allocator();
                        flags.push(Arc::new(Plan::array(
                            parents,
                            boolean.clone(),
                            path.clone(),
                            move |c| Ok(c.valid(allocator.clone())),
                        )));
                    }
                    if count != 0 && element.is_struct() && element.is_nullable() {
                        let valid = Cell::read(path.clone(), |c| {
                            Ok(Step::Ready(
                                c.struct_valid
                                    .clone()
                                    .vortex_expect("struct validity was requested"),
                                0,
                            ))
                        });
                        struct_flags.push(Arc::new(Plan::packed(count, boolean.clone(), valid)));
                    }
                    shared.push(path.clone());
                }
                if count != 0 {
                    let contents = Cell::read(path, |c| Ok(Step::Ready(Arc::clone(&c.values), 0)));
                    parts.push(Arc::new(Plan::packed(
                        count,
                        values.dtype.clone(),
                        contents,
                    )));
                }
                base += count;
            }
            fields.push(Arc::new(Plan::concat(values.dtype, parts)?));
            dictionaries.extend(dictionary);
        }
        let elements = if element.is_struct() {
            let valid = element
                .is_nullable()
                .then(|| Plan::concat(boolean.clone(), struct_flags).map(Arc::new))
                .transpose()?;
            Arc::new(Plan::structure(
                fields[0].rows(),
                element.as_ref().clone(),
                Children::resident(fields),
                valid,
            )?)
        } else {
            fields.pop().vortex_expect("one child")
        };
        let starts = Arc::new(Plan::concat(index.clone(), starts)?);
        let sizes = Arc::new(Plan::concat(index, sizes)?);
        let mut plan = Plan::list(self.dtype.as_nonnullable(), starts, elements, Some(sizes))?;
        if self.dtype.is_nullable() {
            plan = Plan::nullable(Arc::new(plan), Arc::new(Plan::concat(boolean, flags)?))?;
        }
        for cell in shared {
            plan = plan.holding(&cell);
        }
        for dict in dictionaries {
            plan = plan.holding_column(&dict.values)?;
        }
        Ok(Some(plan))
    }
}
