//! The cheapest physical path supplies the shared list boundaries and struct flags.
//! Each other path has its own page inputs. Its values are needed only when
//! that field of the elements is requested.
use std::ops::Range;
use std::sync::Arc;
use vortex_error::VortexExpect;

use arrow_schema::DataType;
use bytes::Bytes;
use parquet::column::page::Page;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use scandal::kernel::RowSet;
use scandal_next::plan::{Buffer, Cell, Children, ColumnPlan as Plan, Step};
use scandal_parquet::pages::decompress::FastPageDecompressor as Fast;
use scandal_parquet::pages::{PageValidity, SparseChunkReader};
use scandal_parquet::shredded_pack::nested_pages;
use vortex_array::IntoArray;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{
    Pack, Window,
    values::{Payload, Values},
};
use crate::dictionary::Dictionary;
use crate::levels::{Carry, Layer, Node, Path};

impl Pack {
    fn path(&self, i: usize) -> Option<(Path, Values)> {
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
        let meta = self
            .footer
            .metadata
            .row_group(self.group)
            .column(self.leaves[i]);
        Ok(Dictionary::new(
            self.footer.need(&range)?,
            None,
            self.group
                * self
                    .footer
                    .metadata
                    .file_metadata()
                    .schema_descr()
                    .num_columns()
                + self.leaves[i],
            meta,
            &values.dtype,
            &values.dtype,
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
                Ok(Step::Ready(column.values.clone(), 0))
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
                PrimitiveArray::from_iter(first.lists.offsets.iter().copied()).into_array(),
            );
            let lists = Plan::list(dtype.as_nonnullable(), offsets, values, None)?;
            let plan = if dtype.is_nullable() {
                Plan::nullable(Arc::new(lists), Plan::resident(first.valid()))?
            } else {
                lists
            };
            Ok(Step::Ready(Arc::new(plan), 0))
        });
        (Plan::packed(rows, pack.dtype.clone(), lists), anchor)
    }

    fn column(
        &self,
        i: usize,
        slices: &[(Range<u64>, Bytes)],
        mut dictionary: Option<Dictionary>,
    ) -> VortexResult<(Column, usize)> {
        let pack = &self.pack;
        let leaf = pack.leaves[i];
        let (path, values) = pack.path(i).ok_or_else(|| vortex_err!("no element path"))?;
        let values = Arc::new(values);
        // Keep the general reader for headers the fast parser cannot locate.
        let mut pages = Vec::new();
        let mut raw_pages = Vec::new();
        let mut complete = true;
        for (range, bytes) in slices {
            let mut at = 0;
            while at < bytes.len() {
                let Some(head) = Fast::page_head(&bytes[at..])
                    .filter(|h| h.len > 0 && h.len <= bytes.len() - at)
                else {
                    complete = false;
                    break;
                };
                let raw = bytes.slice(at..at + head.len);
                let offset = range.start + at as u64;
                at += head.len;
                if let Some(count) = head.values {
                    raw_pages.push((offset, raw, count));
                } else {
                    let meta = pack.footer.metadata.row_group(pack.group).column(leaf);
                    let owner = meta.clone();
                    let page = Cell::read(Vec::<scandal_next::plan::Span>::new(), move |_| {
                        let page = Dictionary::page(&raw, offset, &owner)?;
                        let weight = page.buffer().len();
                        Ok(Step::Ready(page, weight))
                    });
                    dictionary = Some(Dictionary::from_page(
                        page,
                        meta,
                        &values.dtype,
                        &values.dtype,
                    ));
                }
            }
        }
        // Without repetition each header gives a complete parent interval.
        // Expose these cuts even when there is no offset index.
        if complete && !pack.dtype.is_list() && raw_pages.len() > 1 {
            let mut start = self.rows.start;
            let mut parts = vec![];
            let flags = pack.ancestors.len() + usize::from(pack.dtype.is_nullable());
            let mut validity = vec![vec![]; flags];
            let dtype = values.dtype.clone();
            for (offset, raw, count) in raw_pages {
                let rows = u64::from(count);
                let window = Window {
                    pack: pack.clone(),
                    rows: start..start + rows,
                    indexes: Arc::from([]),
                };
                let dict = dictionary.clone();
                start += rows;
                let path = Cell::read(Vec::<scandal_next::plan::Span>::new(), move |_| {
                    let (c, w) = window.column(
                        i,
                        &[(offset..offset + raw.len() as u64, raw.clone())],
                        dict.clone(),
                    )?;
                    Ok(Step::Ready(c, w))
                });
                for (depth, columns) in validity.iter_mut().enumerate() {
                    columns.push(Arc::new(Column::flags(path.clone(), depth, rows)));
                }
                let page = Cell::read(path, |p| Ok(Step::Ready(p.values.clone(), 0)));
                parts.push(Arc::new(Plan::packed(rows, dtype.clone(), page)));
            }
            vortex_ensure!(start == self.rows.end, "inconsistent scalar page lengths");
            let parents = validity
                .into_iter()
                .map(|cols| Plan::concat(DType::Bool(NonNullable), cols).map(Arc::new))
                .collect::<VortexResult<_>>()?;
            return Ok((
                Column {
                    parents,
                    lists: Layer {
                        valid: vec![],
                        offsets: vec![],
                    },
                    struct_valid: None,
                    values: Arc::new(Plan::concat(dtype, parts)?),
                },
                0,
            ));
        }
        for (offset, raw, _) in raw_pages {
            if let Some(page) = Fast::v2_levels(&raw)? {
                let prefix = page.buffer().len();
                let footer = pack.footer.clone();
                let group = pack.group;
                let inflate: Arc<dyn Fn() -> VortexResult<Bytes> + Send + Sync> =
                    Arc::new(move || {
                        let meta = footer.metadata.row_group(group).column(leaf);
                        let page = Fast::try_decode_page(&raw, offset, meta)?
                            .ok_or_else(|| vortex_err!("invalid V2 page"))?;
                        Ok(page.buffer().slice(prefix..))
                    });
                pages.push((page, Some(inflate)));
            } else {
                let meta = pack.footer.metadata.row_group(pack.group).column(leaf);
                let Some(page) = Fast::try_decode_page(&raw, offset, meta)? else {
                    complete = false;
                    break;
                };
                pages.push((page, None));
            }
        }
        if !complete {
            pages.clear();
            let reader = Arc::new(SparseChunkReader::from_slices(pack.footer.len, slices)?);
            let mut chunks = nested_pages(
                reader,
                Arc::clone(&pack.footer.metadata),
                pack.group,
                leaf,
                self.indexes.get(i),
                self.rows.clone(),
            )
            .map_err(|e| vortex_err!("{e}"))?;
            let mut reader = chunks
                .next()
                .transpose()
                .map_err(|e| vortex_err!("{e}"))?
                .ok_or_else(|| vortex_err!("missing nested pages"))?;
            while let Some(page) = reader.get_next_page().map_err(|e| vortex_err!("{e}"))? {
                pages.push((page, None));
            }
        }
        let rows = self.rows.end - self.rows.start;
        let keep = RowSet::from_range(0..rows);
        let mut carry = Carry::default();
        let mut lists = Layer {
            valid: vec![],
            offsets: vec![0],
        };
        let mut parents = vec![
            Vec::new();
            pack.ancestors.len()
                + usize::from(!pack.dtype.is_list() && pack.dtype.is_nullable())
        ];
        let mut flags = None::<Vec<bool>>;
        let mut parts = Vec::new();
        let mut weight = 0;
        for (page, inflate) in pages {
            weight += page.buffer().len();
            if matches!(page, Page::DictionaryPage { .. }) {
                let meta = pack.footer.metadata.row_group(pack.group).column(leaf);
                dictionary = Some(Dictionary::from_page(
                    Cell::ready(page),
                    meta,
                    &values.dtype,
                    &values.dtype,
                ));
                continue;
            }
            let mut piece = path
                .decode(&page, carry, &keep)
                .map_err(|e| vortex_err!("Parquet levels: {e}"))?;
            carry = piece.carry;
            let present = piece
                .layers
                .pop()
                .vortex_expect("repeated field has a list layer")
                .valid;
            for (bits, layer) in parents
                .iter_mut()
                .zip(piece.layers.drain(..pack.ancestors.len()))
            {
                bits.extend(layer.valid);
            }
            if pack.dtype.is_list() {
                lists.append(piece.layers.remove(0));
            }
            if let Some(layer) = piece.layers.pop() {
                flags.get_or_insert_default().extend(layer.valid)
            }
            if !pack.dtype.is_list() && pack.dtype.is_nullable() {
                parents[pack.ancestors.len()].extend_from_slice(&present);
            }
            if !present.is_empty() {
                let data = if inflate.is_some() {
                    Bytes::new()
                } else {
                    page.buffer().slice_ref(piece.data)
                };
                let present_count = present.iter().filter(|&&b| b).count();
                let validity = if present_count == present.len() {
                    PageValidity::AllValid(present_count)
                } else {
                    PageValidity::Nullable {
                        valid: present.into_iter().collect(),
                        present_count,
                    }
                };
                parts.push(Payload {
                    encoding: page.encoding(),
                    bytes: data,
                    inflate,
                    validity,
                });
            }
        }
        let values = values.plan(&parts, dictionary.as_ref())?;
        vortex_ensure!(
            carry.next_row() == rows
                && (if pack.dtype.is_list() {
                    lists.offsets.last() == Some(&values.rows())
                } else {
                    values.rows() == rows
                }),
            "inconsistent Parquet levels"
        );
        weight += lists.offsets.len() * 8 + lists.valid.len() + flags.as_ref().map_or(0, Vec::len);
        let valid = |bits| Plan::resident(BoolArray::from_iter(bits).into_array());
        weight += parents.iter().map(Vec::len).sum::<usize>();
        let column = Column {
            parents: parents.into_iter().map(valid).collect(),
            lists,
            struct_valid: flags.map(valid),
            values,
        };
        Ok((column, weight))
    }
}

pub(super) struct Column {
    parents: Vec<Arc<Plan>>,
    lists: Layer,
    struct_valid: Option<Arc<Plan>>,
    values: Arc<Plan>,
}

impl Column {
    pub(super) fn flags(path: Cell<Self>, depth: usize, rows: u64) -> Plan {
        Plan::packed(
            rows,
            DType::Bool(NonNullable),
            Cell::read(path, move |path| {
                Ok(Step::Ready(path.parents[depth].clone(), 0))
            }),
        )
    }

    fn valid(&self) -> vortex_array::ArrayRef {
        BoolArray::from_iter(self.lists.valid.iter().copied()).into_array()
    }
}

impl Pack {
    /// A definition at or above the repeated group's threshold contributes one
    /// element, even for a null item. Thus each leaf can keep its own page cuts.
    pub(super) fn indexed(
        self: &Arc<Self>,
        indexes: &Arc<[Arc<[PageLocation]>]>,
        columns: &[ColumnIndexMetaData],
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
                    starts.push(Arc::new(Plan::array(
                        parents,
                        index.clone(),
                        path.clone(),
                        move |c| {
                            Ok(PrimitiveArray::from_iter(
                                c.lists
                                    .offsets
                                    .iter()
                                    .take(usize::try_from(parents)?)
                                    .map(|&o| base + o),
                            )
                            .into_array())
                        },
                    )));
                    sizes.push(Arc::new(Plan::array(
                        parents,
                        index.clone(),
                        path.clone(),
                        |c| {
                            Ok(PrimitiveArray::from_iter(
                                c.lists.offsets.windows(2).map(|w| w[1] - w[0]),
                            )
                            .into_array())
                        },
                    )));
                    if self.dtype.is_nullable() {
                        flags.push(Arc::new(Plan::array(
                            parents,
                            boolean.clone(),
                            path.clone(),
                            |c| Ok(c.valid()),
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
