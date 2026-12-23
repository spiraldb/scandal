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
        let is_sliced = self.row_window != (0..self.full_row_count);
        let indexed = ParsedProbeKeys::supports(raw.dtype());
        // A logical slice can hide the encoding and expand validity to one
        // bit per row. Probe only the physical runs intersecting this leaf.
        if indexed && let Some(re) = raw.as_opt::<RunEnd>() {
            return Self::probe_runend_raw(&re, window, keys, order, &mut exec_ctx);
        }

        // Compute null span for `window` without wrapping `raw` in `SliceArray`,
        // keeping `ALP`, `FSST`, and `Dict` encodings directly visible to compressed probes.
        let nulls = if raw.dtype().is_nullable() {
            let validity = if is_sliced {
                raw.validity()?.slice(window.clone())?
            } else {
                raw.validity()?
            };
            let mask = validity.execute_mask(window.len(), &mut exec_ctx)?;
            SortedNullSpan {
                row_count: window.len(),
                null_count: mask.false_count(),
            }
        } else {
            SortedNullSpan::non_null(window.len())
        };

        let enc_id = raw.encoding_id();
        if enc_id.as_ref() == "vortex.alp" && matches!(raw.dtype(), DType::Primitive(PType::F64, _))
        {
            Self::probe_alp_f64_raw(&raw, window, nulls, keys, order, &mut exec_ctx)
        } else if enc_id.as_ref() == "vortex.fsst"
            && matches!(raw.dtype(), DType::Utf8(_) | DType::Binary(_))
        {
            Self::probe_fsst_raw(&raw, window, nulls, keys, order, &mut exec_ctx)
        } else if indexed && let Some(dict) = raw.as_opt::<Dict>() {
            Self::probe_dict_raw(&dict, window, nulls, keys, order, &mut exec_ctx)
        } else {
            // The sort guarantee applies only inside this logical leaf.
            if is_sliced {
                raw = raw.slice(window)?;
            }
            Self::probe_canonical_or_clamped(&raw, nulls, keys, order, &mut exec_ctx)
        }
    }

    fn probe_alp_f64_raw(
        raw: &ArrayRef,
        window: Range<usize>,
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
        let is_sliced = window.start != 0 || window.end != raw.len();

        let encoded_slot = raw
            .slots()
            .first()
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.alp missing encoded slot 0"))?;
        let encoded_view = if is_sliced {
            encoded_slot.slice(window.clone())?
        } else {
            encoded_slot.clone()
        };
        let encoded_arr = encoded_view.execute::<PrimitiveArray>(exec_ctx)?;
        if encoded_arr.ptype() != PType::I64 || encoded_arr.len() != nulls.row_count {
            vortex_bail!("invalid ALP encoded values");
        }
        let encoded = encoded_arr.as_slice::<i64>();

        let sliced_patches = match alp.patches() {
            Some(patches) if is_sliced => patches.slice(window, exec_ctx)?,
            Some(patches) => Some(patches.clone()),
            None => None,
        };
        let patch_values;
        let (p_indices, p_values) = if let Some(patches) = sliced_patches {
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
        window: Range<usize>,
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

        let is_sliced = window.start != 0 || window.end != raw.len();
        let uncomp_slot = raw
            .slots()
            .first()
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.fsst missing uncompressed_lengths slot 0"))?;
        let offsets_slot = raw
            .slots()
            .get(1)
            .and_then(Option::as_ref)
            .ok_or_else(|| vortex_err!("vortex.fsst missing codes_offsets slot 1"))?;

        let uncomp_view = if is_sliced {
            uncomp_slot.slice(window.clone())?
        } else {
            uncomp_slot.clone()
        };
        let offsets_view = if is_sliced {
            offsets_slot.slice(window.start..window.end + 1)?
        } else {
            offsets_slot.clone()
        };

        let uncomp_prim = uncomp_view.execute::<PrimitiveArray>(exec_ctx)?;
        let offsets_prim = offsets_view.execute::<PrimitiveArray>(exec_ctx)?;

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
        window: Range<usize>,
        nulls: SortedNullSpan,
        keys: &KeySlice<'_>,
        order: SortOrder,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<RowSet> {
        let codes_view = if window.start != 0 || window.end != dict.len() {
            dict.codes().slice(window)?
        } else {
            dict.codes().clone()
        };
        let codes_prim = codes_view.execute::<PrimitiveArray>(exec_ctx)?;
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
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;

    use scandal::io::ObjectId;
    use scandal::kernel::SortOrder;
    use scandal::plan::{KeySlice, Plan, ReadBuffers, RowSet};
    use vortex_alp::alp_encode;
    use vortex_array::arrays::{DictArray, PrimitiveArray, StructArray, VarBinViewArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::{ArrayContext, ArrayRef, IntoArray, VortexSessionExecute};
    use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
    use vortex_error::VortexResult;
    use vortex_file::{OpenOptionsSessionExt, SegmentSpec, WriteOptionsSessionExt};
    use vortex_io::runtime::single::block_on as vx_block_on;
    use vortex_io::session::RuntimeSessionExt;
    use vortex_layout::layouts::flat::FlatLayout;
    use vortex_layout::segments::SegmentId;
    use vortex_session::registry::ReadContext;

    use crate::tests::make_vortex_session;
    use crate::{VortexLowerCx, VortexSharedState, builtin_lowerer_registry};

    use super::relative_patches;

    #[test]
    fn sliced_patch_positions_must_remain_ordered_and_in_bounds() -> VortexResult<()> {
        assert_eq!(relative_patches(&[5_u16, 9], 5, 5)?, [0, 4]);
        for pair in [[4_i32, 9], [6, 6], [7, 6], [5, 10], [-1, 5]] {
            assert!(relative_patches(&pair, 5, 5).is_err());
        }
        Ok(())
    }

    fn flat_leaf_for_array(
        arr: &ArrayRef,
        session: &vortex_session::VortexSession,
    ) -> VortexResult<Arc<dyn scandal::plan::LeafNode>> {
        let ctx = ArrayContext::empty();
        let parts = arr.serialize(&ctx, session, &Default::default())?;
        let mut buf = ByteBufferMut::empty();
        for p in parts {
            buf.extend_from_slice(p.as_slice());
        }
        let seg_bytes = buf.freeze();
        let spec = SegmentSpec {
            offset: 0,
            length: u32::try_from(seg_bytes.len()).unwrap(),
            alignment: Alignment::new(1),
        };
        let layout = FlatLayout::new(
            arr.len() as u64,
            arr.dtype().clone(),
            SegmentId::from(0_u32),
            ReadContext::new(ctx.to_ids()),
        )
        .into_layout();
        let mut preloaded = rustc_hash::FxHashMap::default();
        preloaded.insert(0_u32, BufferHandle::new_host(seg_bytes));
        let state = Arc::new(VortexSharedState::with_preloaded_segments(preloaded));
        let lower_cx = VortexLowerCx::with_state(
            builtin_lowerer_registry(),
            Arc::from([spec]),
            session,
            ObjectId(1),
            Arc::new(AtomicU64::new(1)),
            state,
        );
        let plan = lower_cx.lower(&layout)?;
        let Plan::Leaf(leaf) = plan.as_ref() else {
            panic!("expected Plan::Leaf");
        };
        Ok(Arc::clone(leaf))
    }

    #[test]
    fn sliced_probe_sorted_matches_oracle_for_alp_fsst_and_dict() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = make_vortex_session().with_handle(handle);
            let mut exec_ctx = session.create_execution_ctx();
            let order = SortOrder::ascending_total();
            let bufs = ReadBuffers::default();

            // 1. ALP f64 (strictly sorted, including outlier patches)
            let f64_vals: Vec<f64> = (0..128)
                .map(|i| {
                    if i == 30 || i == 90 {
                        (i as f64) * 0.25 + 0.012_345_678_912_3
                    } else {
                        (i as f64) * 0.25
                    }
                })
                .collect();
            let prim_f64 = PrimitiveArray::from_iter(f64_vals.iter().copied());
            let alp_arr = alp_encode(prim_f64.as_view(), None, &mut exec_ctx)?.into_array();
            assert_eq!(alp_arr.encoding_id().as_ref(), "vortex.alp");
            let alp_leaf = flat_leaf_for_array(&alp_arr, &session)?;
            let sliced_alp = alp_leaf.slice_window(20..100).unwrap();
            let probe_f64 = [5.0_f64, 7.512_345_678_912_3, 24.75, 999.0];
            let mut key_bytes = Vec::new();
            for k in probe_f64 {
                key_bytes.extend_from_slice(&k.to_le_bytes());
            }
            let got_alp = sliced_alp
                .probe_sorted(
                    &KeySlice {
                        data: &key_bytes,
                        len: probe_f64.len(),
                    },
                    &order,
                    &bufs,
                )
                .unwrap()?;
            let expected_alp: Vec<u64> = (0..80)
                .filter(|&rel| probe_f64.contains(&f64_vals[20 + rel]))
                .map(|rel| rel as u64)
                .collect();
            assert_eq!(got_alp, RowSet::from_indices(expected_alp)?);

            // 2. FSST Utf8 via a real Vortex-written FlatLayout segment
            let strings: Vec<String> = (0..256)
                .map(|i| {
                    format!(
                        "https://storage.vortex.dev/tenant_{:03}/object_key_{:05}_payload",
                        i / 64,
                        i
                    )
                })
                .collect();
            let st = StructArray::from_fields(&[(
                "s",
                VarBinViewArray::from_iter_str(strings.iter().map(String::as_str)).into_array(),
            )])?
            .into_array();
            let mut file_buf = ByteBufferMut::empty();
            session
                .write_options()
                .disable_editions()
                .write(&mut file_buf, st.to_array_stream())
                .await?;
            let file_bytes = file_buf.freeze();
            let footer = session
                .open_options()
                .open_buffer(file_bytes.clone())?
                .footer()
                .clone();
            let mut preloaded = rustc_hash::FxHashMap::default();
            for (idx, spec) in footer.segment_map().iter().enumerate() {
                let start = usize::try_from(spec.offset).unwrap();
                let end = start + spec.length as usize;
                preloaded.insert(
                    u32::try_from(idx).unwrap(),
                    BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                        &file_bytes.as_slice()[start..end],
                        spec.alignment,
                    )),
                );
            }
            let lower_cx = VortexLowerCx::with_state(
                builtin_lowerer_registry(),
                Arc::clone(footer.segment_map()),
                &session,
                ObjectId(2),
                Arc::new(AtomicU64::new(1)),
                Arc::new(VortexSharedState::with_preloaded_segments(preloaded)),
            );
            let mut node = lower_cx.lower(&footer.layout().slot(1)?.unwrap())?;
            while let Plan::Zoned { data, .. } = node.as_ref() {
                node = Arc::clone(data);
            }
            let Plan::Leaf(fsst_leaf) = node.as_ref() else {
                panic!("expected single FlatLayout leaf for 256-row string column");
            };
            let sliced_fsst = fsst_leaf.slice_window(15..200).unwrap();
            let probe_strs = [
                strings[15].as_str(),
                strings[100].as_str(),
                strings[199].as_str(),
                "zzz_missing",
            ];
            let mut str_key_bytes = Vec::new();
            for s in probe_strs {
                str_key_bytes.extend_from_slice(&u32::try_from(s.len()).unwrap().to_le_bytes());
                str_key_bytes.extend_from_slice(s.as_bytes());
            }
            let got_fsst = sliced_fsst
                .probe_sorted(
                    &KeySlice {
                        data: &str_key_bytes,
                        len: probe_strs.len(),
                    },
                    &order,
                    &bufs,
                )
                .unwrap()?;
            let expected_fsst: Vec<u64> = (0..185)
                .filter(|&rel| probe_strs.contains(&strings[15 + rel].as_str()))
                .map(|rel| rel as u64)
                .collect();
            assert_eq!(got_fsst, RowSet::from_indices(expected_fsst)?);

            // 3. DictArray (sorted codes over sorted values)
            let dict_vals = PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array();
            let dict_codes: Vec<u32> = (0..128_u32).map(|i| i / 32).collect();
            let dict_arr = DictArray::try_new(
                PrimitiveArray::from_iter(dict_codes.clone()).into_array(),
                dict_vals,
            )?
            .into_array();
            let dict_leaf = flat_leaf_for_array(&dict_arr, &session)?;
            let sliced_dict = dict_leaf.slice_window(25..105).unwrap();
            let probe_i64 = [10_i64, 30, 50];
            let mut i64_bytes = Vec::new();
            for k in probe_i64 {
                i64_bytes.extend_from_slice(&k.to_le_bytes());
            }
            let got_dict = sliced_dict
                .probe_sorted(
                    &KeySlice {
                        data: &i64_bytes,
                        len: probe_i64.len(),
                    },
                    &order,
                    &bufs,
                )
                .unwrap()?;
            let expected_dict: Vec<u64> = (0..80)
                .filter(|&rel| {
                    let val = [10_i64, 20, 30, 40][dict_codes[25 + rel] as usize];
                    probe_i64.contains(&val)
                })
                .map(|rel| rel as u64)
                .collect();
            assert_eq!(got_dict, RowSet::from_indices(expected_dict)?);
            Ok(())
        })
    }
}
