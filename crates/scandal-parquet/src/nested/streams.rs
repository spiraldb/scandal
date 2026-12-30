//! Split page headers, parent validity, list boundaries and deferred payloads.
use std::ops::Range;
use std::sync::Arc;

use crate::pages::decompress::FastPageDecompressor as Fast;
use crate::pages::{PageValidity, SparseChunkReader};
use crate::shredded_pack::nested_pages;
use bytes::Bytes;
use parquet::column::page::Page;
use scandal::kernel::RowSet;
use scandal::plan::{Cell, ColumnPlan as Plan, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Window, values::Payload};
use crate::dictionary::Dictionary;
use crate::levels::{Carry, Layer};

impl Window {
    pub(super) fn column(
        &self,
        i: usize,
        slices: &[(Range<u64>, Bytes)],
        mut dictionary: Option<Dictionary>,
    ) -> VortexResult<(Column, usize)> {
        let pack = &self.pack;
        let leaf = pack.leaves[i];
        let binding = pack.path(i);
        let values = &binding.values;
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
                    dictionary = Some(Dictionary::new(
                        pack.footer.need(&(offset..offset + raw.len() as u64))?,
                        Some(Cell::ready((head, raw))),
                        pack.footer.ordinal(pack.group, leaf),
                        meta,
                        &values.dtype,
                        &values.dtype,
                        &pack.footer.session,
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
                    pack: Arc::clone(pack),
                    rows: start..start + rows,
                    indexes: Arc::from([]),
                };
                let dict = dictionary.clone();
                start += rows;
                let path = Cell::read(Vec::<scandal::plan::Span>::new(), move |_| {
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
                let page = Cell::read(path, |p| Ok(Step::Ready(Arc::clone(&p.values), 0)));
                parts.push(Arc::new(Plan::packed(rows, dtype.clone(), page)));
            }
            vortex_ensure!(start == self.rows.end, "inconsistent scalar page lengths");
            let parents = validity
                .into_iter()
                .map(|cols| Plan::concat(DType::Bool(NonNullable), cols).map(Arc::new))
                .collect::<VortexResult<_>>()?;
            return Ok((
                Column {
                    first: 0,
                    parents,
                    offsets: vec![],
                    values: Arc::new(Plan::concat(dtype, parts)?),
                },
                0,
            ));
        }
        for (offset, raw, _) in raw_pages {
            if let Some(page) = Fast::v2_levels(&raw)? {
                let prefix = page.buffer().len();
                let footer = Arc::clone(&pack.footer);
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
        // The complete stream establishes the parent count, checked below.
        let keep = RowSet::from_range(0..u64::MAX);
        let mut carry = Carry::default();
        let mut layers: Vec<Layer> = vec![];
        let mut scalar_valid = vec![];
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
                    &pack.footer.session,
                ));
                continue;
            }
            let (piece, validity) = binding
                .path
                .decode_page(&page, carry, &keep, binding.first)
                .map_err(|e| vortex_err!("Parquet levels: {e}"))?;
            carry = piece.carry;
            if layers.is_empty() {
                layers = piece.layers;
            } else {
                for (layer, next) in layers.iter_mut().zip(piece.layers) {
                    layer.append(next);
                }
            }
            if !pack.dtype.is_list() && pack.dtype.is_nullable() {
                match &validity {
                    PageValidity::Nullable { valid, .. } => scalar_valid.extend(valid.iter()),
                    _ => scalar_valid.resize(scalar_valid.len() + validity.logical_len(), true),
                }
            }
            if validity.logical_len() != 0 {
                let data = if inflate.is_some() {
                    Bytes::new()
                } else {
                    page.buffer().slice_ref(piece.data)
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
        vortex_ensure!(carry.next_row() == rows, "inconsistent Parquet row count");
        let mut count = if binding.first == 0 {
            rows
        } else {
            layers
                .first()
                .map_or(values.rows(), |layer| layer.valid.len() as u64)
        };
        let mut parents = vec![];
        let mut offsets = vec![];
        let valid = |bits: &[bool]| Plan::resident(validity(bits, pack.footer.session.allocator()));
        for layer in layers {
            vortex_ensure!(
                layer.valid.len() as u64 == count,
                "inconsistent Parquet layer"
            );
            if let Some(&end) = layer.offsets.last() {
                count = end;
            }
            weight += layer.offsets.len() * 8 + layer.valid.len().div_ceil(8);
            parents.push(valid(&layer.valid));
            offsets.push(layer.offsets);
        }
        vortex_ensure!(count == values.rows(), "inconsistent Parquet levels");
        if !pack.dtype.is_list() && pack.dtype.is_nullable() {
            parents.push(valid(&scalar_valid));
        }
        let column = Column {
            first: binding.first,
            parents,
            offsets,
            values,
        };
        Ok((column, weight))
    }
}

pub(super) struct Column {
    first: usize,
    parents: Vec<Arc<Plan>>,
    offsets: Vec<Vec<u64>>,
    pub(super) values: Arc<Plan>,
}

impl Column {
    pub(super) fn offsets(&self, depth: usize) -> &[u64] {
        &self.offsets[depth - self.first]
    }

    pub(super) fn valid(&self, depth: usize) -> &Arc<Plan> {
        &self.parents[depth - self.first]
    }

    pub(super) fn flags(path: Cell<Self>, depth: usize, rows: u64) -> Plan {
        Plan::packed(
            rows,
            DType::Bool(NonNullable),
            Cell::read(path, move |path| {
                Ok(Step::Ready(Arc::clone(path.valid(depth)), 0))
            }),
        )
    }
}

fn validity(bits: &[bool], allocator: BufferAllocatorRef) -> vortex_array::ArrayRef {
    // A reduction allows vectorization even when the entire mask is true.
    if bits.iter().fold(true, |all, &v| all & v) {
        ConstantArray::new(true, bits.len()).into_array()
    } else {
        BoolArray::new(
            BitBuffer::collect_bool_in(bits.len(), |i| bits[i], allocator),
            Validity::NonNullable,
        )
        .into_array()
    }
}
