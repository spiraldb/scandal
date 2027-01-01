//! Split page headers, parent validity, list boundaries and deferred payloads.
use std::ops::Range;
use std::sync::Arc;

use crate::pages::decompress::FastPageDecompressor as Fast;
use crate::pages::{PageValidity, SparseChunkReader};
use crate::shredded_pack::nested_pages;
use bytes::Bytes;
use parquet::column::page::Page;
use scandal::plan::{Cell, ColumnPlan as Plan, Step};
use vortex_array::IntoArray;
use vortex_array::arrays::{BoolArray, ConstantArray};
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_array::memory::MemorySessionExt;
use vortex_array::validity::Validity;
use vortex_buffer::{BitBuffer, BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{Window, values::Payload};
use crate::chunk::Data;
use crate::dictionary::Dictionary;
use crate::levels::Carry;

impl Window {
    pub(super) fn column(
        &self,
        i: usize,
        slices: &[(Range<u64>, Bytes)],
        mut dictionary: Option<Dictionary>,
        expected: Option<(u64, &[u64])>,
        first: usize,
    ) -> VortexResult<(Column, usize)> {
        let pack = &self.pack;
        let leaf = pack.leaves[i];
        let binding = pack.path(i);
        let values = &binding.values;
        let meta = pack.footer.metadata.row_group(pack.group).column(leaf);
        let mut pages = Vec::new();
        let mut raw_pages = Vec::new();
        let mut complete = true;
        'chunks: for (range, bytes) in slices {
            let mut rest = bytes.clone();
            while !rest.is_empty() {
                let offset = range.end - rest.len() as u64;
                let Some(Data { head, raw }) = Data::take(&mut rest) else {
                    complete = false;
                    break 'chunks;
                };
                if let Some(count) = head.values {
                    raw_pages.push((offset, raw, count, head));
                } else {
                    let prefix = offset..offset + raw.len() as u64;
                    dictionary = Some(pack.dictionary(i, prefix, Some((head, raw)))?);
                }
            }
        }
        // Without repetition each header gives a complete parent interval.
        // Expose these cuts even when there is no offset index.
        if complete && !pack.dtype.is_list() && raw_pages.len() > 1 {
            let mut start = self.rows.start;
            let mut parts = vec![];
            let flags = pack.depth + usize::from(pack.dtype.is_nullable());
            let mut validity = vec![vec![]; flags];
            let dtype = values.dtype.clone();
            for (offset, raw, count, _) in raw_pages {
                let rows = u64::from(count);
                vortex_ensure!(rows <= self.rows.end - start, "too many scalar rows");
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
                        None,
                        first,
                    )?;
                    Ok(Step::Ready(c, w))
                });
                for (depth, columns) in validity.iter_mut().enumerate() {
                    columns.push(Arc::new(Column::flags(path.clone(), depth, rows)));
                }
                parts.push(Arc::new(Column::values(path, rows, dtype.clone())));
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
        let compression = meta.compression();
        for (offset, raw, _, head) in raw_pages {
            let allocator = pack.footer.session.allocator();
            if let Some(page) = Fast::v2_levels(&raw)? {
                let prefix = page.buffer().len();
                let inflate: Arc<dyn Fn() -> VortexResult<ByteBuffer> + Send + Sync> =
                    Arc::new(move || {
                        let page = head.decode(&raw, offset, compression, &allocator)?;
                        Ok(ByteBuffer::from(page.buffer().clone()).slice(prefix..))
                    });
                pages.push((page, Some(inflate)));
            } else {
                pages.push((head.decode(&raw, offset, compression, &allocator)?, None));
            }
        }
        if !complete {
            pages.clear();
            let reader = Arc::new(SparseChunkReader::from_slices_in(
                pack.footer.len,
                slices,
                pack.footer.session.allocator(),
            )?);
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
        let mut carry = Carry::default();
        let mut layers = binding.path.layers(first);
        let mut remaining = u64::try_from(meta.num_values())?;
        let mut parts = Vec::new();
        let mut weight = 0;
        for (page, inflate) in pages {
            weight += page.buffer().len();
            if matches!(page, Page::DictionaryPage { .. }) {
                dictionary = Some(Dictionary::from_page(
                    Cell::ready(page),
                    meta,
                    &values.dtype,
                    &values.dtype,
                    &pack.footer.session,
                ));
                continue;
            }
            let entries = u64::from(page.num_values());
            remaining = remaining
                .checked_sub(entries)
                .ok_or_else(|| vortex_err!("page exceeds chunk count"))?;
            vortex_ensure!(
                expected.is_none_or(|(n, _)| n == entries),
                "page disagrees with histogram"
            );
            let (data, bits) = binding
                .path
                .decode_page(&page, &mut carry, rows, &mut layers, None)
                .map_err(|e| vortex_err!("Parquet levels: {e}"))?;
            let validity = bits.finish();
            if validity.logical_len() != 0 {
                let data = if inflate.is_some() {
                    ByteBuffer::empty()
                } else {
                    ByteBuffer::from(page.buffer().clone()).slice_ref(data)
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
        let mut parents = vec![];
        let mut offsets = vec![];
        let valid = |bits| Plan::resident(validity(bits, pack.footer.session.allocator()));
        // The last offset is the size of the next coordinate space.
        let depth = binding.path.thresholds().len()
            - layers.iter().filter(|l| !l.offsets.is_empty()).count();
        let mut counts = expected.map(|(_, counts)| counts[depth..].iter());
        let mut count = counts.as_mut().and_then(|p| p.next().copied());
        for layer in layers {
            let len = layer.valid.len;
            vortex_ensure!(
                count.is_none_or(|n| n == len as u64),
                "inconsistent Parquet layer"
            );
            weight += layer.offsets.len() * 8 + len.div_ceil(8);
            parents.push(valid(layer.valid.finish()));
            if let Some(&end) = layer.offsets.last() {
                vortex_ensure!(
                    layer.offsets.len() == len + 1
                        && counts.as_mut().is_none_or(|p| p.next() == Some(&end)),
                    "inconsistent Parquet offsets"
                );
                count = Some(end);
            }
            offsets.push(layer.offsets);
        }
        vortex_ensure!(
            count.is_none_or(|n| n == values.rows()),
            "inconsistent Parquet elements"
        );
        if !pack.dtype.is_list() && pack.dtype.is_nullable() {
            let flags = parts.into_iter().map(|p| valid(p.validity)).collect();
            parents.push(Arc::new(Plan::concat(DType::Bool(NonNullable), flags)?));
        }
        let column = Column {
            first,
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
    pub(super) fn values(path: Cell<Self>, rows: u64, dtype: DType) -> Plan {
        let values = Cell::read(path, |p| Ok(Step::Ready(Arc::clone(&p.values), 0)));
        Plan::packed(rows, dtype, values)
    }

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

fn validity(bits: PageValidity, allocator: BufferAllocatorRef) -> vortex_array::ArrayRef {
    match bits {
        PageValidity::Nullable { valid, .. } => BoolArray::new(
            BitBuffer::new(
                allocator.copy_from(valid.inner().as_slice()).freeze(),
                valid.len(),
            ),
            Validity::NonNullable,
        )
        .into_array(),
        all => ConstantArray::new(true, all.logical_len()).into_array(),
    }
}
