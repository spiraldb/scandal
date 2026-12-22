//! Expose compressed Vortex buffers and canonical children to sorted probes.

use std::borrow::Cow;
use std::ops::Range;

use scandal::kernel::{
    AlpExponents, AlpF64Chunk, CompressedProbe, FsstChunk, FsstSymbolTable, ParsedProbeKeys,
    SortedNullSpan,
};
use scandal::plan::{KeySlice, ReadBuffers, RowSet, SortOrder};
use vortex_alp::{ALP, ALPArrayExt};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::{Dict, PrimitiveArray, RunEnd};
use vortex_array::dtype::{DType, PType};
use vortex_array::{
    ArrayRef, ArrayView, Canonical, ExecutionCtx, VortexSessionExecute, match_each_integer_ptype,
};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::VortexFlatLeaf;

impl VortexFlatLeaf {
    pub(super) fn probe_sorted_inner(
        &self,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let mut raw = self.decode_raw_segment(None, false, bufs)?;
        let mut exec_ctx = self.session.create_execution_ctx();
        let window = usize::try_from(self.row_window.start)?..usize::try_from(self.row_window.end)?;
        let indexed = ParsedProbeKeys::supports(raw.dtype());
        // A logical slice can hide the encoding and expand validity to one
        // bit per row. Probe only the physical runs intersecting this leaf.
        if indexed && let Some(re) = raw.as_opt::<RunEnd>() {
            return Self::probe_runend_raw(&re, window, keys, order, &mut exec_ctx);
        }

        // The sort guarantee applies only inside this logical leaf.
        if self.row_window != (0..self.full_row_count) {
            raw = raw.slice(window)?;
        }
        let nulls = if raw.dtype().is_nullable() {
            let mask = raw.validity()?.execute_mask(raw.len(), &mut exec_ctx)?;
            SortedNullSpan {
                row_count: raw.len(),
                null_count: mask.false_count(),
            }
        } else {
            SortedNullSpan::non_null(raw.len())
        };

        let enc_id = raw.encoding_id();
        if enc_id.as_ref() == "vortex.alp" && matches!(raw.dtype(), DType::Primitive(PType::F64, _))
        {
            Self::probe_alp_f64_raw(&raw, nulls, keys, order, &mut exec_ctx)
        } else if enc_id.as_ref() == "vortex.fsst"
            && matches!(raw.dtype(), DType::Utf8(_) | DType::Binary(_))
        {
            Self::probe_fsst_raw(&raw, nulls, keys, order, &mut exec_ctx)
        } else if indexed && let Some(dict) = raw.as_opt::<Dict>() {
            Self::probe_dict_raw(&dict, nulls, keys, order, &mut exec_ctx)
        } else {
            Self::probe_canonical_or_clamped(&raw, nulls, keys, order, &mut exec_ctx)
        }
    }

    fn probe_alp_f64_raw(
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let f64_keys = keys.decode_fixed(f64::from_le_bytes)?;
        let alp = raw
            .as_opt::<ALP>()
            .ok_or_else(|| vortex_err!("expected ALP array"))?;
        let exponents = alp.exponents();

        let encoded_arr = raw
            .slots()
            .first()
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.alp missing encoded slot 0"))?
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;
        if encoded_arr.ptype() != PType::I64 || encoded_arr.len() != nulls.row_count {
            vortex_bail!("invalid ALP encoded values");
        }
        let encoded = encoded_arr.as_slice::<i64>();

        let patch_values;
        let (p_indices, p_values) = if let Some(patches) = alp.patches() {
            let indices = patches
                .indices()
                .clone()
                .execute::<PrimitiveArray>(exec_ctx)?;
            patch_values = patches
                .values()
                .clone()
                .execute::<PrimitiveArray>(exec_ctx)?;
            if patch_values.ptype() != PType::F64 || patch_values.len() != indices.len() {
                vortex_bail!("invalid ALP patch values");
            }
            let relative = patch_window(&indices, patches.offset() as u64, encoded.len() as u64)?;
            (relative, patch_values.as_slice::<f64>())
        } else {
            (Vec::new(), &[][..])
        };

        let chunk = AlpF64Chunk {
            encoded,
            exponents: AlpExponents::new(exponents.e, exponents.f),
            patch_indices: &p_indices,
            patch_values: p_values,
            nulls,
        };
        Ok(CompressedProbe::probe_alp_f64_fast(
            &chunk, &f64_keys, false, order,
        ))
    }

    fn probe_fsst_raw(
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let utf8_keys = keys.decode_bytes()?;
        let bufs = raw.buffers();
        if bufs.len() < 3 {
            vortex_bail!("vortex.fsst expected 3 buffers, got {}", bufs.len());
        }
        let sym_bytes = bufs[0].as_slice();
        let sym_lens = bufs[1].as_slice();
        let codes_bytes = bufs[2].as_slice();

        let mut symbols = [0u64; 256];
        let n_sym = sym_lens.len().min(256).min(sym_bytes.len() / 8);
        for (i, chunk) in sym_bytes.as_chunks::<8>().0.iter().take(n_sym).enumerate() {
            symbols[i] = u64::from_le_bytes(*chunk);
        }

        let uncomp_prim = raw
            .slots()
            .first()
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.fsst missing uncompressed_lengths slot 0"))?
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;
        let offsets_prim = raw
            .slots()
            .get(1)
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.fsst missing codes_offsets slot 1"))?
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;

        let uncomp_u32 = prim_to_u32_cow(&uncomp_prim)?;
        let offsets_u32 = prim_to_u32_cow(&offsets_prim)?;

        let chunk = FsstChunk {
            table: FsstSymbolTable::new(&symbols[..n_sym], &sym_lens[..n_sym]),
            compressed_bytes: codes_bytes,
            offsets: &offsets_u32,
            uncompressed_lengths: &uncomp_u32,
            nulls,
        };
        CompressedProbe::probe_fsst_utf8(&chunk, &utf8_keys, false, order).map(|(rows, _)| rows)
    }

    fn probe_runend_raw(
        re: &ArrayView<'_, RunEnd>,
        window: Range<usize>,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        if window.is_empty() || window.end > re.len() {
            vortex_bail!("invalid RunEnd probe window {window:?}");
        }
        let stop = re
            .offset()
            .checked_add(window.end)
            .ok_or_else(|| vortex_err!("RunEnd probe window overflow"))?;
        let offset = re.offset() + window.start;
        let runs = re.find_physical_range(window.clone(), exec_ctx)?;
        let ends = re
            .ends()
            .slice(runs.clone())?
            .execute::<PrimitiveArray>(exec_ctx)?;
        let vals_ref = re.values().slice(runs)?;

        let valid_mask = if vals_ref.dtype().is_nullable() {
            Some(
                vals_ref
                    .validity()?
                    .execute_mask(vals_ref.len(), exec_ctx)?,
            )
        } else {
            None
        };
        let canon = vals_ref.execute::<Canonical>(exec_ctx)?;
        CompressedProbe::probe_run_array(
            &ends,
            offset as u64..stop as u64,
            canon,
            valid_mask.as_ref(),
            keys,
            order,
        )
    }

    fn probe_dict_raw(
        dict: &ArrayView<'_, Dict>,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let codes_prim = dict.codes().clone().execute::<PrimitiveArray>(exec_ctx)?;
        let vals_canon = dict.values().clone().execute::<Canonical>(exec_ctx)?;
        CompressedProbe::probe_dict_array(&codes_prim, nulls, vals_canon, keys, order)
    }

    fn probe_canonical_or_clamped(
        raw: &ArrayRef,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let (_, valid_range) = nulls.split_ranges(order.nulls);
        if valid_range.is_empty() {
            keys.validate_exact(raw.dtype())?;
            return Ok(RowSet::empty());
        }

        if !raw.is_canonical()
            && keys.disjoint_from_integer_endpoints(raw.dtype(), order, || {
                Ok((
                    raw.execute_scalar(valid_range.start, exec_ctx)?,
                    raw.execute_scalar(valid_range.end - 1, exec_ctx)?,
                ))
            })?
        {
            return Ok(RowSet::empty());
        }

        let canon = raw.clone().execute::<Canonical>(exec_ctx)?;
        CompressedProbe::probe_array(&canon, nulls, keys, order, exec_ctx)
    }
}

fn checked_u32(value: impl TryInto<u32>) -> VortexResult<u32> {
    value
        .try_into()
        .map_err(|_| vortex_err!("FSST offset or length outside u32 range"))
}

fn prim_to_u32_cow(prim: &PrimitiveArray) -> VortexResult<Cow<'_, [u32]>> {
    if prim.ptype() == PType::U32 {
        return Ok(Cow::Borrowed(prim.as_slice::<u32>()));
    }
    if !prim.ptype().is_int() {
        vortex_bail!("expected integer FSST offset or length");
    }
    match_each_integer_ptype!(prim.ptype(), |T| {
        prim.as_slice::<T>()
            .iter()
            .copied()
            .map(checked_u32)
            .collect::<VortexResult<Vec<_>>>()
            .map(Cow::Owned)
    })
}

// Vortex slices both patch children. Each position must remain paired
// with the value at the same rank after subtracting the slice offset.
fn patch_window(indices: &PrimitiveArray, offset: u64, len: u64) -> VortexResult<Vec<u64>> {
    if !indices.ptype().is_int() {
        vortex_bail!("expected integer ALP patch positions");
    }
    match_each_integer_ptype!(indices.ptype(), |T| {
        relative_patches(indices.as_slice::<T>(), offset, len)
    })
}

fn relative_patches<T: Copy + TryInto<u64>>(
    indices: &[T],
    offset: u64,
    len: u64,
) -> VortexResult<Vec<u64>> {
    let mut relative = Vec::with_capacity(indices.len());
    for &index in indices {
        let Some(row) = index.try_into().ok().and_then(|i| i.checked_sub(offset)) else {
            vortex_bail!("invalid ALP patch position");
        };
        if row >= len || relative.last().is_some_and(|&previous| previous >= row) {
            vortex_bail!("unordered or out-of-bounds ALP patch position");
        }
        relative.push(row);
    }
    Ok(relative)
}

#[cfg(test)]
mod tests {
    use vortex_error::VortexResult;

    use super::relative_patches;

    #[test]
    fn sliced_patch_positions_must_remain_ordered_and_in_bounds() -> VortexResult<()> {
        assert_eq!(relative_patches(&[5_u16, 9], 5, 5)?, [0, 4]);
        for pair in [[4_i32, 9], [6, 6], [7, 6], [5, 10], [-1, 5]] {
            assert!(relative_patches(&pair, 5, 5).is_err());
        }
        Ok(())
    }
}
