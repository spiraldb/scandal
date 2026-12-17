//! Build views only for the live rows of fragmented required byte-array pages.
use parquet::basic::Encoding;
use parquet::column::page::PageReader;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::pages::{DefLevelSplitter, PageValidity, ParquetDictDecoder, PlainDecoder};
use scandal::plan::RowSet;

use super::SingleColumnRowGroup;
use crate::pages::hybrid_codes::SelectedCodes;

impl SingleColumnRowGroup<'_> {
    #[allow(deprecated)]
    pub(super) fn selected_views(
        &self,
        rows: &RowSet,
        dtype: &DType,
        count: usize,
        mut start: u64,
    ) -> VortexResult<Option<ArrayRef>> {
        let mut reader = self.page_reader().map_err(|e| vortex_err!("{e}"))?;
        let mut views = BufferMut::<BinaryView>::with_capacity(count);
        let mut dict = BufferMut::<BinaryView>::empty();
        let mut backing = Vec::<ByteBuffer>::new();
        while start < self.last_needed_row {
            let Some(meta) = reader.peek_next_page().map_err(|e| vortex_err!("{e}"))? else {
                break;
            };
            if meta.is_dict {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            }
            let Some(n) = meta.num_rows.or(meta.num_levels) else {
                return Ok(None);
            };
            vortex_ensure!(
                n > 0 && n as u64 <= self.rg_rows - start,
                "Invalid required page count"
            );
            let end = start + n as u64;
            let lo = start.max(self.first_needed_row);
            let hi = end.min(self.last_needed_row);
            let offset = usize::try_from(lo.saturating_sub(start))?;
            start = end;
            let mask = (lo < hi)
                .then(|| {
                    rows.slice_to_mask(lo - self.window_range.start..hi - self.window_range.start)
                })
                .flatten();
            let Some(mask) = mask.filter(|m| !m.all_false()) else {
                reader.skip_next_page().map_err(|e| vortex_err!("{e}"))?;
                continue;
            };
            let page = reader
                .get_next_page()
                .map_err(|e| vortex_err!("{e}"))?
                .ok_or_else(|| vortex_err!("Missing selected data page"))?;
            vortex_ensure!(
                page.is_data_page() && page.num_values() as usize == n,
                "Parquet page row count mismatch"
            );
            let (bytes, _) = DefLevelSplitter::split_flat_page(&page, 0)?;
            let bits = mask.to_bit_buffer();
            let indices = bits.set_indices().map(|i| offset + i);
            match page.encoding() {
                Encoding::PLAIN => {
                    PlainDecoder::append_selected_views(
                        &bytes,
                        indices,
                        u32::try_from(backing.len())?,
                        dtype.is_utf8(),
                        &mut views,
                    )?;
                    backing.push(ByteBuffer::from(bytes));
                }
                Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY => {
                    if n as u64 > self.window_range.end - self.window_range.start {
                        return Ok(None);
                    }
                    if dict.is_empty() {
                        let page = reader
                            .take_deferred_dictionary()
                            .map_err(|e| vortex_err!("{e}"))?
                            .ok_or_else(|| vortex_err!("Missing dictionary"))?;
                        let (values, len) = ParquetDictDecoder::dictionary_payload(&page)?;
                        vortex_ensure!(len <= values.len() / 4, "Truncated dictionary lengths");
                        PlainDecoder::append_plain_views_fused(
                            values,
                            &PageValidity::NonNullable(len),
                            u32::try_from(backing.len())?,
                            false,
                            &mut dict,
                        )?;
                        backing.push(ByteBuffer::from(values.clone()));
                    }
                    let mut validated = if dtype.is_utf8() {
                        vec![0u64; dict.len().div_ceil(64)]
                    } else {
                        Vec::new()
                    };
                    let mut codes = SelectedCodes::new(&bytes, n)?;
                    for i in indices {
                        let code = codes.code(i)? as usize;
                        let view = dict
                            .get(code)
                            .ok_or_else(|| vortex_err!("Invalid dictionary index {code}"))?;
                        if dtype.is_utf8() {
                            let word = code >> 6;
                            let bit = 1u64 << (code & 63);
                            if (validated[word] & bit) == 0 {
                                let bytes = if view.is_inlined() {
                                    view.as_inlined().value()
                                } else {
                                    let v = view.as_view();
                                    let start = v.offset as usize;
                                    &backing[v.buffer_index as usize]
                                        [start..start + v.size as usize]
                                };
                                vortex_ensure!(
                                    PlainDecoder::is_valid_utf8_slice(bytes),
                                    "Invalid UTF-8 at dictionary index {code}"
                                );
                                validated[word] |= bit;
                            }
                        }
                        views.push(*view);
                    }
                }
                _ => return Ok(None),
            }
        }
        vortex_ensure!(views.len() == count, "Selected Parquet view count mismatch");
        let validity = if dtype.is_nullable() {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        // SAFETY: Both paths validate offsets and UTF-8 against buffers retained in backing.
        Ok(Some(
            unsafe {
                VarBinViewArray::new_unchecked(
                    views.freeze(),
                    backing.into(),
                    dtype.clone(),
                    validity,
                )
            }
            .into_array(),
        ))
    }
}
