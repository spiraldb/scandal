//! Winning-row interleave and `PayloadCombineMode` folding across $K$ sorted runs (`Merge`).

use std::sync::Arc;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    BoolArray, Chunked, ChunkedArray, DecimalArray, FixedSizeListArray, NullArray, PrimitiveArray,
    StructArray, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{
    DType, DecimalDType, FieldNames, NativeDecimalType, Nullability, PType, i256,
};
use vortex_array::match_each_decimal_value_type;
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{Alignment, BitBuffer, BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::state::PayloadCombineMode;

const COMBINED_TAG: u64 = 1u64 << 63;

#[inline]
#[allow(clippy::cast_possible_truncation)]
fn rebase_binary_view(view: BinaryView, buf_offset: u32) -> BinaryView {
    let raw = view.as_u128();
    if (raw as u32) <= 12 || buf_offset == 0 {
        view
    } else {
        BinaryView::from(raw.wrapping_add(u128::from(buf_offset) << 64))
    }
}

/// Cache-resident merge recipe (`20x` smaller `u32` span stream for pure-span windows;
/// general `u64` op stream when `Combine` folds multi-stream groups).
///
/// - **Pure-span fast path (`ops.is_empty()`)**: `span_ops: Vec<u32>` packs `(stream_idx: u8) << 24 | (len: u24)`
///   = **4 bytes per span** (`1.25 MB` in L2 cache!). `start_pos` is tracked per stream via an `O(K)` running cursor!
/// - **General op (`ops: Vec<u64>`)**: supports arbitrary stream counts and `Combined` multi-run folding.
#[derive(Clone, Debug, Default)]
pub(crate) struct MergeRecipe {
    span_ops: Vec<u32>,
    ops: Vec<u64>,
    combined_entries: Vec<(u32, u32)>,
    out_len: usize,
}

impl MergeRecipe {
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self {
            span_ops: Vec::with_capacity(cap),
            ops: Vec::new(),
            combined_entries: Vec::new(),
            out_len: 0,
        }
    }

    #[inline]
    pub(crate) const fn out_len(&self) -> usize {
        self.out_len
    }

    #[inline]
    fn spill_to_u64(&mut self) {
        if self.ops.is_empty() && !self.span_ops.is_empty() {
            self.ops.reserve(self.span_ops.len() + 16);
            for &sop in &self.span_ops {
                let s = u64::from(sop >> 24);
                let l = u64::from(sop & 0x00FF_FFFF);
                self.ops.push((s << 32) | l);
            }
            self.span_ops.clear();
        }
    }

    #[inline]
    pub(crate) fn push_span(&mut self, stream_idx: usize, len: u32) {
        if len == 0 {
            return;
        }
        self.out_len += len as usize;
        if self.ops.is_empty()
            && let Ok(s_u8) = u8::try_from(stream_idx)
            && len <= 0x00FF_FFFF
        {
            let s_tag = u32::from(s_u8) << 24;
            if let Some(last) = self.span_ops.last_mut()
                && (*last & 0xFF00_0000) == s_tag
            {
                let prev_len = *last & 0x00FF_FFFF;
                if prev_len + len <= 0x00FF_FFFF {
                    *last = s_tag | (prev_len + len);
                    return;
                }
            }
            self.span_ops.push(s_tag | len);
            return;
        }
        self.spill_to_u64();
        let s_u64 = (u64::try_from(stream_idx).unwrap_or(0)) & 0x7FFF_FFFF;
        if let Some(last) = self.ops.last_mut()
            && (*last & COMBINED_TAG) == 0
            && ((*last >> 32) & 0x7FFF_FFFF) == s_u64
        {
            let prev_len = *last & 0xFFFF_FFFF;
            if let Some(merged_len) = u32::try_from(prev_len)
                .ok()
                .and_then(|p| p.checked_add(len))
            {
                *last = (s_u64 << 32) | u64::from(merged_len);
                return;
            }
        }
        self.ops.push((s_u64 << 32) | u64::from(len));
    }

    /// Record contributors before fetching payloads. A null struct sorts with
    /// a valid struct whose keys are all null, but its children cannot be folded
    /// into the valid struct. Keep the newest null if the whole group is null.
    pub(crate) fn push_group(
        &mut self,
        rows: impl Iterator<Item = (usize, usize)>,
        validity: &[Option<BoolArray>],
        counts: &mut [usize],
        indices: &mut [Vec<u64>],
        entries: &mut Vec<(u32, u32)>,
    ) {
        entries.clear();
        let mut fallback = None;
        for (stream, row) in rows {
            if validity[stream]
                .as_ref()
                .is_some_and(|bits| !bits.bit_buffer_view().value(row))
            {
                fallback = Some((stream, row));
                continue;
            }
            entries.push((
                u32::try_from(stream).unwrap_or(0),
                u32::try_from(counts[stream]).unwrap_or(0),
            ));
            counts[stream] += 1;
            indices[stream].push(row as u64);
        }
        match entries.as_slice() {
            [] => {
                if let Some((stream, row)) = fallback {
                    counts[stream] += 1;
                    indices[stream].push(row as u64);
                    self.push_span(stream, 1);
                }
            }
            [(stream, _)] => self.push_span(*stream as usize, 1),
            _ => self.push_combined(entries),
        }
    }

    #[inline]
    pub(crate) fn push_combined(&mut self, entries: &[(u32, u32)]) {
        if entries.is_empty() {
            return;
        }
        self.spill_to_u64();
        let offset = u64::try_from(self.combined_entries.len()).unwrap_or(0) & 0x7FFF_FFFF;
        let arity = u64::try_from(entries.len()).unwrap_or(0) & 0xFFFF_FFFF;
        self.combined_entries.extend_from_slice(entries);
        self.ops.push(COMBINED_TAG | (offset << 32) | arity);
        self.out_len += 1;
    }

    #[inline]
    fn is_pure_spans(&self) -> bool {
        self.ops.is_empty()
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    fn combined_slice(&self, op: u64) -> &[(u32, u32)] {
        let off = ((op >> 32) & 0x7FFF_FFFF) as usize;
        let arity = (op & 0xFFFF_FFFF) as usize;
        &self.combined_entries[off..off + arity]
    }
}

/// Zero-state assembler that gathers and folds per-stream winning column chunks into merged batches.
pub(crate) struct MergeBatchAssembler;

impl MergeBatchAssembler {
    /// Assembles a merged `StructArray` (or single-column `ArrayRef`) directly from per-stream
    /// leaf column chunk lists (`stream_col_chunks[stream_idx][col_idx]`) according to `recipe`.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn assemble_from_chunks(
        field_names: Option<&FieldNames>,
        col_dtypes: &[DType],
        key_positions_in_proj: &[usize],
        stream_col_chunks: &[Vec<Vec<ArrayRef>>],
        stream_struct_valid: &[Option<BoolArray>],
        struct_nullable: bool,
        recipe: &MergeRecipe,
        payload_combine_mode: PayloadCombineMode,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let out_len = recipe.out_len();
        let num_cols = col_dtypes.len();
        let mut built_cols = Vec::with_capacity(num_cols);

        for (col_i, dtype) in col_dtypes.iter().enumerate() {
            let is_key_col = key_positions_in_proj.contains(&col_i);
            let mode = if is_key_col {
                PayloadCombineMode::LatestNonNull
            } else {
                payload_combine_mode
            };
            let per_stream_chunks: Vec<&[ArrayRef]> = stream_col_chunks
                .iter()
                .map(|cols| cols.get(col_i).map_or(&[][..], Vec::as_slice))
                .collect();
            built_cols.push(assemble_column(
                dtype,
                &per_stream_chunks,
                recipe,
                out_len,
                mode,
                ctx,
            )?);
        }

        let Some(names) = field_names else {
            return built_cols
                .into_iter()
                .next()
                .ok_or_else(|| vortex_err!("Empty single-column Merge output"));
        };

        let validity =
            assemble_struct_validity(stream_struct_valid, struct_nullable, recipe, out_len);
        Ok(StructArray::try_new(names.clone(), built_cols, out_len, validity)?.into_array())
    }
}

#[allow(clippy::cast_possible_truncation)]
fn assemble_struct_validity(
    stream_struct_valid: &[Option<BoolArray>],
    struct_nullable: bool,
    recipe: &MergeRecipe,
    out_len: usize,
) -> Validity {
    if !struct_nullable {
        return Validity::NonNullable;
    }
    if stream_struct_valid.iter().all(Option::is_none) {
        return Validity::AllValid;
    }
    let bit_bufs: Vec<Option<BitBuffer>> = stream_struct_valid
        .iter()
        .map(|opt| opt.as_ref().map(BoolArrayExt::to_bit_buffer))
        .collect();
    let mut cursors = vec![0usize; stream_struct_valid.len()];
    let mut bits = BitBufferMut::with_capacity(out_len);
    let mut any_null = false;

    if recipe.is_pure_spans() {
        for &sop in &recipe.span_ops {
            let s = (sop >> 24) as usize;
            let len = (sop & 0x00FF_FFFF) as usize;
            let start = cursors[s];
            cursors[s] = start + len;
            match bit_bufs.get(s).and_then(Option::as_ref) {
                Some(bb) => {
                    for p in start..(start + len) {
                        let valid = bb.value(p);
                        if !valid {
                            any_null = true;
                        }
                        bits.append(valid);
                    }
                }
                None => bits.append_n(true, len),
            }
        }
    } else {
        for &op in &recipe.ops {
            if (op & COMBINED_TAG) == 0 {
                let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                let len = (op & 0xFFFF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                match bit_bufs.get(s).and_then(Option::as_ref) {
                    Some(bb) => {
                        for p in start..(start + len) {
                            let valid = bb.value(p);
                            if !valid {
                                any_null = true;
                            }
                            bits.append(valid);
                        }
                    }
                    None => bits.append_n(true, len),
                }
            } else {
                let entries = recipe.combined_slice(op);
                let mut valid = false;
                for &(s_u32, p_u32) in entries {
                    let s = s_u32 as usize;
                    let p = p_u32 as usize;
                    cursors[s] = p + 1;
                    let v = match bit_bufs.get(s).and_then(Option::as_ref) {
                        Some(bb) => bb.value(p),
                        None => true,
                    };
                    if v {
                        valid = true;
                    }
                }
                if !valid {
                    any_null = true;
                }
                bits.append(valid);
            }
        }
    }
    if !any_null {
        Validity::AllValid
    } else {
        Validity::from(bits.freeze())
    }
}

fn assemble_column(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    match dtype {
        DType::Primitive(ptype, nullability) => {
            let nullable = matches!(nullability, Nullability::Nullable);
            match ptype {
                PType::I8 => assemble_prim::<i8>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::I16 => assemble_prim::<i16>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::I32 => assemble_prim::<i32>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::I64 => assemble_prim::<i64>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::U8 => assemble_prim::<u8>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::U16 => assemble_prim::<u16>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::U32 => assemble_prim::<u32>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::U64 => assemble_prim::<u64>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a.wrapping_add(b),
                ),
                PType::F32 => assemble_prim::<f32>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a + b,
                ),
                PType::F64 => assemble_prim::<f64>(
                    per_stream_chunks,
                    recipe,
                    out_len,
                    nullable,
                    mode,
                    ctx,
                    |a, b| a + b,
                ),
                other => vortex_bail!("Unsupported Merge primitive PType {other}"),
            }
        }
        DType::Bool(nullability) => assemble_bool(
            per_stream_chunks,
            recipe,
            out_len,
            matches!(nullability, Nullability::Nullable),
            ctx,
        ),
        DType::Utf8(_) | DType::Binary(_) => {
            assemble_varbin(dtype, per_stream_chunks, recipe, out_len, ctx)
        }
        DType::Null => Ok(NullArray::new(out_len).into_array()),
        DType::Decimal(dec_dtype, nullability) => assemble_decimal(
            *dec_dtype,
            matches!(nullability, Nullability::Nullable),
            per_stream_chunks,
            recipe,
            out_len,
            mode,
            ctx,
        ),
        DType::Struct(sf, nullability) => assemble_nested_struct(
            sf,
            matches!(nullability, Nullability::Nullable),
            per_stream_chunks,
            recipe,
            out_len,
            mode,
            ctx,
        ),
        DType::FixedSizeList(..) => {
            assemble_fixed_size_list(dtype, per_stream_chunks, recipe, out_len, mode, ctx)
        }
        other => assemble_generic_via_builder(other, per_stream_chunks, recipe, out_len, ctx),
    }
}

fn flatten_prim_chunks<T>(
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<(PrimitiveArray, Mask)>
where
    T: vortex_array::dtype::NativePType + Copy,
{
    if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
        let arr = &chunks[0];
        let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let prim = arr.clone().execute::<PrimitiveArray>(ctx)?;
        return Ok((prim, mask));
    }

    let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
    let mut buf = BufferMut::<T>::with_capacity(total_len);
    let mut all_true = true;
    let mut chunk_masks: Vec<Mask> = Vec::with_capacity(chunks.len());

    for raw_ch in chunks {
        if let Some(chunked) = raw_ch.as_opt::<Chunked>() {
            for sub in chunked.iter_chunks() {
                let m = sub.validity()?.execute_mask(sub.len(), ctx)?;
                if !m.all_true() {
                    all_true = false;
                }
                chunk_masks.push(m);
                let p = sub.clone().execute::<PrimitiveArray>(ctx)?;
                buf.extend_from_slice(p.as_slice::<T>());
            }
        } else {
            let m = raw_ch.validity()?.execute_mask(raw_ch.len(), ctx)?;
            if !m.all_true() {
                all_true = false;
            }
            chunk_masks.push(m);
            let p = raw_ch.clone().execute::<PrimitiveArray>(ctx)?;
            buf.extend_from_slice(p.as_slice::<T>());
        }
    }

    let mask = if all_true {
        Mask::new_true(total_len)
    } else {
        let mut bits = BitBufferMut::with_capacity(total_len);
        for m in chunk_masks {
            if m.all_true() {
                bits.append_n(true, m.len());
            } else if m.all_false() {
                bits.append_n(false, m.len());
            } else {
                for i in 0..m.len() {
                    bits.append(m.value(i));
                }
            }
        }
        Mask::from_buffer(bits.freeze())
    };
    let validity = if all_true {
        Validity::AllValid
    } else {
        Validity::from(mask.to_bit_buffer())
    };
    Ok((PrimitiveArray::new(buf.freeze(), validity), mask))
}

#[allow(clippy::cast_possible_truncation)]
fn assemble_prim<T>(
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    nullable: bool,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
    add_fn: fn(T, T) -> T,
) -> VortexResult<ArrayRef>
where
    T: vortex_array::dtype::NativePType + Copy + Default,
{
    let num_streams = per_stream_chunks.len();
    let mut executed: Vec<Option<(PrimitiveArray, Mask)>> = Vec::with_capacity(num_streams);
    let mut all_valid = true;

    for &chunks in per_stream_chunks {
        if !chunks.is_empty() {
            let (prim, mask) = flatten_prim_chunks::<T>(chunks, ctx)?;
            if !mask.all_true() {
                all_valid = false;
            }
            executed.push(Some((prim, mask)));
        } else {
            executed.push(None);
        }
    }

    let slices: Vec<&[T]> = executed
        .iter()
        .map(|opt| opt.as_ref().map_or(&[][..], |(p, _)| p.as_slice::<T>()))
        .collect();

    if all_valid {
        let mut out = BufferMut::<T>::with_capacity(out_len);
        let mut cursors = vec![0usize; num_streams];
        if recipe.is_pure_spans() {
            for &sop in &recipe.span_ops {
                let s = (sop >> 24) as usize;
                let len = (sop & 0x00FF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                out.extend_from_slice(&slices[s][start..start + len]);
            }
        } else {
            for &op in &recipe.ops {
                if (op & COMBINED_TAG) == 0 {
                    let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                    let len = (op & 0xFFFF_FFFF) as usize;
                    let start = cursors[s];
                    cursors[s] = start + len;
                    out.extend_from_slice(&slices[s][start..start + len]);
                } else {
                    let entries = recipe.combined_slice(op);
                    match mode {
                        PayloadCombineMode::SumNumeric => {
                            let (s0, p0) = entries[0];
                            cursors[s0 as usize] = (p0 as usize) + 1;
                            let mut acc = slices[s0 as usize][p0 as usize];
                            for &(s_u32, p_u32) in &entries[1..] {
                                let s = s_u32 as usize;
                                let p = p_u32 as usize;
                                cursors[s] = p + 1;
                                acc = add_fn(acc, slices[s][p]);
                            }
                            out.push(acc);
                        }
                        PayloadCombineMode::LatestNonNull => {
                            for &(s_u32, p_u32) in entries {
                                cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                            }
                            if let Some(&(s_u32, p_u32)) = entries.last() {
                                out.push(slices[s_u32 as usize][p_u32 as usize]);
                            }
                        }
                    }
                }
            }
        }
        let validity = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        return Ok(PrimitiveArray::new(out.freeze(), validity).into_array());
    }

    let mut out = BufferMut::<T>::zeroed(out_len);
    let dst = out.as_mut_slice();
    let mut cursors = vec![0usize; num_streams];
    let mut write_pos = 0usize;
    let mut bits = BitBufferMut::with_capacity(if nullable { out_len } else { 0 });
    let mut any_null = false;

    let read_slot = |s: usize, p: usize| -> Option<T> {
        let (_, mask) = executed.get(s)?.as_ref()?;
        if mask.value(p) {
            Some(slices[s][p])
        } else {
            None
        }
    };

    if recipe.is_pure_spans() {
        for &sop in &recipe.span_ops {
            let s = (sop >> 24) as usize;
            let len = (sop & 0x00FF_FFFF) as usize;
            let start = cursors[s];
            cursors[s] = start + len;
            if let Some((_, mask)) = executed.get(s).and_then(Option::as_ref) {
                let s_slice = slices[s];
                if mask.all_true() {
                    dst[write_pos..write_pos + len].copy_from_slice(&s_slice[start..start + len]);
                    if nullable {
                        bits.append_n(true, len);
                    }
                } else {
                    for rel in 0..len {
                        let p = start + rel;
                        if mask.value(p) {
                            dst[write_pos + rel] = s_slice[p];
                            if nullable {
                                bits.append(true);
                            }
                        } else {
                            any_null = true;
                            if nullable {
                                bits.append(false);
                            }
                        }
                    }
                }
            } else {
                any_null = true;
                if nullable {
                    bits.append_n(false, len);
                }
            }
            write_pos += len;
        }
    } else {
        for &op in &recipe.ops {
            if (op & COMBINED_TAG) == 0 {
                let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                let len = (op & 0xFFFF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                if let Some((_, mask)) = executed.get(s).and_then(Option::as_ref) {
                    let s_slice = slices[s];
                    if mask.all_true() {
                        dst[write_pos..write_pos + len]
                            .copy_from_slice(&s_slice[start..start + len]);
                        if nullable {
                            bits.append_n(true, len);
                        }
                    } else {
                        for rel in 0..len {
                            let p = start + rel;
                            if mask.value(p) {
                                dst[write_pos + rel] = s_slice[p];
                                if nullable {
                                    bits.append(true);
                                }
                            } else {
                                any_null = true;
                                if nullable {
                                    bits.append(false);
                                }
                            }
                        }
                    }
                } else {
                    any_null = true;
                    if nullable {
                        bits.append_n(false, len);
                    }
                }
                write_pos += len;
            } else {
                let entries = recipe.combined_slice(op);
                for &(s_u32, p_u32) in entries {
                    cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                }
                let val_opt = match mode {
                    PayloadCombineMode::SumNumeric => {
                        let mut acc: Option<T> = None;
                        for &(s_u32, p_u32) in entries {
                            if let Some(v) = read_slot(s_u32 as usize, p_u32 as usize) {
                                acc = Some(match acc {
                                    Some(cur) => add_fn(cur, v),
                                    None => v,
                                });
                            }
                        }
                        acc
                    }
                    PayloadCombineMode::LatestNonNull => {
                        let mut chosen: Option<T> = None;
                        for &(s_u32, p_u32) in entries.iter().rev() {
                            if let Some(v) = read_slot(s_u32 as usize, p_u32 as usize) {
                                chosen = Some(v);
                                break;
                            }
                        }
                        chosen
                    }
                };
                match val_opt {
                    Some(v) => {
                        dst[write_pos] = v;
                        if nullable {
                            bits.append(true);
                        }
                    }
                    None => {
                        any_null = true;
                        if nullable {
                            bits.append(false);
                        }
                    }
                }
                write_pos += 1;
            }
        }
    }

    let validity = if !nullable {
        Validity::NonNullable
    } else if !any_null {
        Validity::AllValid
    } else {
        Validity::from(bits.freeze())
    };
    Ok(PrimitiveArray::new(out.freeze(), validity).into_array())
}

fn flatten_bool_chunks(
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<(BitBuffer, Mask)> {
    if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
        let arr = &chunks[0];
        let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let b = arr.clone().execute::<BoolArray>(ctx)?;
        return Ok((b.to_bit_buffer(), mask));
    }
    let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
    let mut vals = BitBufferMut::with_capacity(total_len);
    let mut valid = BitBufferMut::with_capacity(total_len);
    let mut all_valid = true;
    for ch in chunks {
        let m = ch.validity()?.execute_mask(ch.len(), ctx)?;
        let b = ch.clone().execute::<BoolArray>(ctx)?;
        let bb = b.to_bit_buffer();
        for i in 0..ch.len() {
            vals.append(bb.value(i));
            let v = m.value(i);
            if !v {
                all_valid = false;
            }
            valid.append(v);
        }
    }
    let mask = if all_valid {
        Mask::new_true(total_len)
    } else {
        Mask::from_buffer(valid.freeze())
    };
    Ok((vals.freeze(), mask))
}

#[allow(clippy::cast_possible_truncation)]
fn assemble_bool(
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    nullable: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let num_streams = per_stream_chunks.len();
    let mut executed: Vec<Option<(BitBuffer, Mask)>> = Vec::with_capacity(num_streams);
    for &chunks in per_stream_chunks {
        if !chunks.is_empty() {
            executed.push(Some(flatten_bool_chunks(chunks, ctx)?));
        } else {
            executed.push(None);
        }
    }

    let mut cursors = vec![0usize; num_streams];
    let mut vals = BitBufferMut::with_capacity(out_len);
    let mut valid_bits = BitBufferMut::with_capacity(if nullable { out_len } else { 0 });
    let mut any_null = false;

    let read_slot = |s: usize, p: usize| -> Option<bool> {
        let (bb, mask) = executed.get(s)?.as_ref()?;
        if mask.value(p) {
            Some(bb.value(p))
        } else {
            None
        }
    };

    if recipe.is_pure_spans() {
        for &sop in &recipe.span_ops {
            let s = (sop >> 24) as usize;
            let len = (sop & 0x00FF_FFFF) as usize;
            let start = cursors[s];
            cursors[s] = start + len;
            for p in start..(start + len) {
                match read_slot(s, p) {
                    Some(v) => {
                        vals.append(v);
                        if nullable {
                            valid_bits.append(true);
                        }
                    }
                    None => {
                        any_null = true;
                        vals.append(false);
                        if nullable {
                            valid_bits.append(false);
                        }
                    }
                }
            }
        }
    } else {
        for &op in &recipe.ops {
            if (op & COMBINED_TAG) == 0 {
                let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                let len = (op & 0xFFFF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                for p in start..(start + len) {
                    match read_slot(s, p) {
                        Some(v) => {
                            vals.append(v);
                            if nullable {
                                valid_bits.append(true);
                            }
                        }
                        None => {
                            any_null = true;
                            vals.append(false);
                            if nullable {
                                valid_bits.append(false);
                            }
                        }
                    }
                }
            } else {
                let entries = recipe.combined_slice(op);
                for &(s_u32, p_u32) in entries {
                    cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                }
                let mut res = None;
                for &(s_u32, p_u32) in entries.iter().rev() {
                    if let Some(v) = read_slot(s_u32 as usize, p_u32 as usize) {
                        res = Some(v);
                        break;
                    }
                }
                match res {
                    Some(v) => {
                        vals.append(v);
                        if nullable {
                            valid_bits.append(true);
                        }
                    }
                    None => {
                        any_null = true;
                        vals.append(false);
                        if nullable {
                            valid_bits.append(false);
                        }
                    }
                }
            }
        }
    }

    let validity = if !nullable {
        Validity::NonNullable
    } else if !any_null {
        Validity::AllValid
    } else {
        Validity::from(valid_bits.freeze())
    };
    Ok(BoolArray::new(vals.freeze(), validity).into_array())
}

enum StreamViews {
    Empty,
    Single { vbv: VarBinViewArray, off: u32 },
    PreRebased(BufferMut<BinaryView>),
}

impl StreamViews {
    #[inline]
    fn as_slice(&self) -> &[BinaryView] {
        match self {
            Self::Empty => &[],
            Self::Single { vbv, .. } => vbv.views(),
            Self::PreRebased(buf) => buf.as_slice(),
        }
    }

    #[inline]
    const fn residual_offset(&self) -> u32 {
        match self {
            Self::Single { off, .. } => *off,
            Self::Empty | Self::PreRebased(_) => 0,
        }
    }
}

/// Single-pass `VarBinViewArray` assembly: shares all $K$ streams' & chunks' `BufferHandle`s in ONE
/// buffer table, pre-rebases multi-chunk stream views via `u128` add (`residual_offset == 0`), and
/// gathers with uninitialized `with_capacity_aligned` (eliminating `10.75 MB` of page-zeroing!).
#[allow(clippy::cast_possible_truncation)]
fn assemble_varbin(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let nullable = dtype.is_nullable();
    let num_streams = per_stream_chunks.len();
    let mut stream_views: Vec<StreamViews> = Vec::with_capacity(num_streams);
    let mut stream_masks: Vec<Option<Mask>> = Vec::with_capacity(num_streams);
    let mut combined_buffers: Vec<BufferHandle> = Vec::new();
    let mut all_valid = true;

    for &chunks in per_stream_chunks {
        if chunks.is_empty() {
            stream_views.push(StreamViews::Empty);
            stream_masks.push(None);
            continue;
        }
        if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
            let arr = &chunks[0];
            let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
            if !mask.all_true() {
                all_valid = false;
            }
            let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
            let off = u32::try_from(combined_buffers.len())
                .map_err(|_| vortex_err!("VarBinView buffer count exceeds u32::MAX"))?;
            combined_buffers.extend(vbv.data_buffers().iter().cloned());
            stream_views.push(StreamViews::Single { vbv, off });
            stream_masks.push(Some(mask));
            continue;
        }

        let total_s_len: usize = chunks.iter().map(ArrayRef::len).sum();
        let mut s_views = BufferMut::<BinaryView>::with_capacity_aligned(
            total_s_len,
            Alignment::of::<BinaryView>(),
        );
        let mut s_all_true = true;
        let mut c_masks: Vec<Mask> = Vec::with_capacity(chunks.len());

        let mut append_leaf = |leaf: &ArrayRef| -> VortexResult<()> {
            let m = leaf.validity()?.execute_mask(leaf.len(), ctx)?;
            if !m.all_true() {
                s_all_true = false;
                all_valid = false;
            }
            c_masks.push(m);
            let vbv = leaf.clone().execute::<VarBinViewArray>(ctx)?;
            let off = u32::try_from(combined_buffers.len())
                .map_err(|_| vortex_err!("VarBinView buffer count exceeds u32::MAX"))?;
            combined_buffers.extend(vbv.data_buffers().iter().cloned());
            let src = vbv.views();
            if off == 0 {
                s_views.extend_from_slice(src);
            } else {
                for &v in src {
                    s_views.push(rebase_binary_view(v, off));
                }
            }
            Ok(())
        };

        for raw_ch in chunks {
            if let Some(chunked) = raw_ch.as_opt::<Chunked>() {
                for sub in chunked.iter_chunks() {
                    append_leaf(sub)?;
                }
            } else {
                append_leaf(raw_ch)?;
            }
        }

        let mask = if s_all_true {
            Mask::new_true(total_s_len)
        } else {
            let mut bits = BitBufferMut::with_capacity(total_s_len);
            for m in c_masks {
                if m.all_true() {
                    bits.append_n(true, m.len());
                } else if m.all_false() {
                    bits.append_n(false, m.len());
                } else {
                    for i in 0..m.len() {
                        bits.append(m.value(i));
                    }
                }
            }
            Mask::from_buffer(bits.freeze())
        };
        stream_views.push(StreamViews::PreRebased(s_views));
        stream_masks.push(Some(mask));
    }

    let view_slices: Vec<&[BinaryView]> = stream_views.iter().map(StreamViews::as_slice).collect();
    let res_offsets: Vec<u32> = stream_views
        .iter()
        .map(StreamViews::residual_offset)
        .collect();

    if all_valid {
        let mut out_views =
            BufferMut::<BinaryView>::with_capacity_aligned(out_len, Alignment::of::<BinaryView>());
        let mut cursors = vec![0usize; num_streams];
        if recipe.is_pure_spans() {
            for &sop in &recipe.span_ops {
                let s = (sop >> 24) as usize;
                let len = (sop & 0x00FF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                let off = res_offsets[s];
                let src = &view_slices[s][start..start + len];
                if off == 0 {
                    out_views.extend_from_slice(src);
                } else {
                    for &v in src {
                        out_views.push(rebase_binary_view(v, off));
                    }
                }
            }
        } else {
            for &op in &recipe.ops {
                if (op & COMBINED_TAG) == 0 {
                    let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                    let len = (op & 0xFFFF_FFFF) as usize;
                    let start = cursors[s];
                    cursors[s] = start + len;
                    let off = res_offsets[s];
                    let src = &view_slices[s][start..start + len];
                    if off == 0 {
                        out_views.extend_from_slice(src);
                    } else {
                        for &v in src {
                            out_views.push(rebase_binary_view(v, off));
                        }
                    }
                } else {
                    let entries = recipe.combined_slice(op);
                    for &(s_u32, p_u32) in entries {
                        cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                    }
                    if let Some(&(s_u32, p_u32)) = entries.last() {
                        let s = s_u32 as usize;
                        let p = p_u32 as usize;
                        out_views.push(rebase_binary_view(view_slices[s][p], res_offsets[s]));
                    }
                }
            }
        }
        let validity = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        let views_handle = BufferHandle::new_host(out_views.freeze().into_byte_buffer());
        let buffers_arc: Arc<[BufferHandle]> = Arc::from(combined_buffers);
        return Ok(
            VarBinViewArray::new_handle(views_handle, buffers_arc, dtype.clone(), validity)
                .into_array(),
        );
    }

    let mut out_views =
        BufferMut::<BinaryView>::zeroed_aligned(out_len, Alignment::of::<BinaryView>());
    let dst = out_views.as_mut_slice();
    let mut cursors = vec![0usize; num_streams];
    let mut write_pos = 0usize;
    let mut valid_bits = BitBufferMut::with_capacity(if nullable { out_len } else { 0 });
    let mut any_null = false;

    if recipe.is_pure_spans() {
        for &sop in &recipe.span_ops {
            let s = (sop >> 24) as usize;
            let len = (sop & 0x00FF_FFFF) as usize;
            let start = cursors[s];
            cursors[s] = start + len;
            if let Some(mask) = stream_masks.get(s).and_then(Option::as_ref) {
                let off = res_offsets[s];
                let src = &view_slices[s][start..start + len];
                if mask.all_true() {
                    if off == 0 {
                        dst[write_pos..write_pos + len].copy_from_slice(src);
                    } else {
                        for (i, &v) in src.iter().enumerate() {
                            dst[write_pos + i] = rebase_binary_view(v, off);
                        }
                    }
                    if nullable {
                        valid_bits.append_n(true, len);
                    }
                } else {
                    for (rel, &v) in src.iter().enumerate() {
                        if mask.value(start + rel) {
                            dst[write_pos + rel] = rebase_binary_view(v, off);
                            if nullable {
                                valid_bits.append(true);
                            }
                        } else {
                            any_null = true;
                            if nullable {
                                valid_bits.append(false);
                            }
                        }
                    }
                }
            } else {
                any_null = true;
                if nullable {
                    valid_bits.append_n(false, len);
                }
            }
            write_pos += len;
        }
    } else {
        for &op in &recipe.ops {
            if (op & COMBINED_TAG) == 0 {
                let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                let len = (op & 0xFFFF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                if let Some(mask) = stream_masks.get(s).and_then(Option::as_ref) {
                    let off = res_offsets[s];
                    let src = &view_slices[s][start..start + len];
                    if mask.all_true() {
                        if off == 0 {
                            dst[write_pos..write_pos + len].copy_from_slice(src);
                        } else {
                            for (i, &v) in src.iter().enumerate() {
                                dst[write_pos + i] = rebase_binary_view(v, off);
                            }
                        }
                        if nullable {
                            valid_bits.append_n(true, len);
                        }
                    } else {
                        for (rel, &v) in src.iter().enumerate() {
                            if mask.value(start + rel) {
                                dst[write_pos + rel] = rebase_binary_view(v, off);
                                if nullable {
                                    valid_bits.append(true);
                                }
                            } else {
                                any_null = true;
                                if nullable {
                                    valid_bits.append(false);
                                }
                            }
                        }
                    }
                } else {
                    any_null = true;
                    if nullable {
                        valid_bits.append_n(false, len);
                    }
                }
                write_pos += len;
            } else {
                let entries = recipe.combined_slice(op);
                for &(s_u32, p_u32) in entries {
                    cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                }
                let mut wrote = false;
                for &(s_u32, p_u32) in entries.iter().rev() {
                    let s = s_u32 as usize;
                    let p = p_u32 as usize;
                    if let Some(mask) = stream_masks.get(s).and_then(Option::as_ref)
                        && mask.value(p)
                    {
                        dst[write_pos] = rebase_binary_view(view_slices[s][p], res_offsets[s]);
                        if nullable {
                            valid_bits.append(true);
                        }
                        wrote = true;
                        break;
                    }
                }
                if !wrote {
                    any_null = true;
                    if nullable {
                        valid_bits.append(false);
                    }
                }
                write_pos += 1;
            }
        }
    }

    let validity = if !nullable {
        Validity::NonNullable
    } else if !any_null {
        Validity::AllValid
    } else {
        Validity::from(valid_bits.freeze())
    };
    let views_handle = BufferHandle::new_host(out_views.freeze().into_byte_buffer());
    let buffers_arc: Arc<[BufferHandle]> = Arc::from(combined_buffers);
    Ok(
        VarBinViewArray::new_handle(views_handle, buffers_arc, dtype.clone(), validity)
            .into_array(),
    )
}

fn assemble_decimal(
    dec_dtype: DecimalDType,
    nullable: bool,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let values_type = dec_dtype.canonical_values_type();
    match_each_decimal_value_type!(values_type, |D| {
        assemble_decimal_typed::<D>(
            dec_dtype,
            nullable,
            per_stream_chunks,
            recipe,
            out_len,
            mode,
            ctx,
            <D as DecimalAddOp>::add_val,
        )
    })
}

trait DecimalAddOp: NativeDecimalType + Copy + Default {
    fn add_val(a: Self, b: Self) -> Self;
}

impl DecimalAddOp for i8 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.saturating_add(b)
    }
}

impl DecimalAddOp for i16 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.saturating_add(b)
    }
}

impl DecimalAddOp for i32 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.saturating_add(b)
    }
}

impl DecimalAddOp for i64 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.saturating_add(b)
    }
}

impl DecimalAddOp for i128 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.saturating_add(b)
    }
}

impl DecimalAddOp for i256 {
    #[inline]
    fn add_val(a: Self, b: Self) -> Self {
        a.wrapping_add(b)
    }
}

fn flatten_decimal_chunks<D: NativeDecimalType + Copy>(
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<(vortex_buffer::Buffer<D>, Mask)> {
    if chunks.len() == 1 && chunks[0].as_opt::<Chunked>().is_none() {
        let arr = &chunks[0];
        let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
        let dec = arr.clone().execute::<DecimalArray>(ctx)?;
        return Ok((dec.buffer::<D>(), mask));
    }

    let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
    let mut buf = BufferMut::<D>::with_capacity(total_len);
    let mut all_true = true;
    let mut chunk_masks: Vec<Mask> = Vec::with_capacity(chunks.len());

    let mut append_leaf = |leaf: &ArrayRef| -> VortexResult<()> {
        let m = leaf.validity()?.execute_mask(leaf.len(), ctx)?;
        if !m.all_true() {
            all_true = false;
        }
        chunk_masks.push(m);
        let d = leaf.clone().execute::<DecimalArray>(ctx)?;
        buf.extend_from_slice(d.buffer::<D>().as_slice());
        Ok(())
    };

    for raw_ch in chunks {
        if let Some(chunked) = raw_ch.as_opt::<Chunked>() {
            for sub in chunked.iter_chunks() {
                append_leaf(sub)?;
            }
        } else {
            append_leaf(raw_ch)?;
        }
    }

    let mask = if all_true {
        Mask::new_true(total_len)
    } else {
        let mut bits = BitBufferMut::with_capacity(total_len);
        for m in chunk_masks {
            if m.all_true() {
                bits.append_n(true, m.len());
            } else if m.all_false() {
                bits.append_n(false, m.len());
            } else {
                for i in 0..m.len() {
                    bits.append(m.value(i));
                }
            }
        }
        Mask::from_buffer(bits.freeze())
    };
    Ok((buf.freeze(), mask))
}

#[allow(clippy::cast_possible_truncation, clippy::too_many_arguments)]
fn assemble_decimal_typed<D>(
    dec_dtype: DecimalDType,
    nullable: bool,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
    add_fn: fn(D, D) -> D,
) -> VortexResult<ArrayRef>
where
    D: NativeDecimalType + Copy + Default,
{
    let num_streams = per_stream_chunks.len();
    let mut executed: Vec<Option<(vortex_buffer::Buffer<D>, Mask)>> =
        Vec::with_capacity(num_streams);
    let mut all_valid = true;

    for &chunks in per_stream_chunks {
        if !chunks.is_empty() {
            let (buf, mask) = flatten_decimal_chunks::<D>(chunks, ctx)?;
            if !mask.all_true() {
                all_valid = false;
            }
            executed.push(Some((buf, mask)));
        } else {
            executed.push(None);
        }
    }

    let slices: Vec<&[D]> = executed
        .iter()
        .map(|opt| opt.as_ref().map_or(&[][..], |(b, _)| b.as_slice()))
        .collect();

    if all_valid {
        let mut out = BufferMut::<D>::with_capacity(out_len);
        let mut cursors = vec![0usize; num_streams];
        if recipe.is_pure_spans() {
            for &sop in &recipe.span_ops {
                let s = (sop >> 24) as usize;
                let len = (sop & 0x00FF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                out.extend_from_slice(&slices[s][start..start + len]);
            }
        } else {
            for &op in &recipe.ops {
                if (op & COMBINED_TAG) == 0 {
                    let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                    let len = (op & 0xFFFF_FFFF) as usize;
                    let start = cursors[s];
                    cursors[s] = start + len;
                    out.extend_from_slice(&slices[s][start..start + len]);
                } else {
                    let entries = recipe.combined_slice(op);
                    match mode {
                        PayloadCombineMode::SumNumeric => {
                            let (s0, p0) = entries[0];
                            cursors[s0 as usize] = (p0 as usize) + 1;
                            let mut acc = slices[s0 as usize][p0 as usize];
                            for &(s_u32, p_u32) in &entries[1..] {
                                let s = s_u32 as usize;
                                let p = p_u32 as usize;
                                cursors[s] = p + 1;
                                acc = add_fn(acc, slices[s][p]);
                            }
                            out.push(acc);
                        }
                        PayloadCombineMode::LatestNonNull => {
                            for &(s_u32, p_u32) in entries {
                                cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                            }
                            if let Some(&(s_u32, p_u32)) = entries.last() {
                                out.push(slices[s_u32 as usize][p_u32 as usize]);
                            }
                        }
                    }
                }
            }
        }
        let validity = if nullable {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        let frozen = out.freeze();
        // SAFETY: `frozen` is a typed `Buffer<D>` at `dec_dtype.canonical_values_type()` and `validity` matches `out_len`.
        return Ok(
            unsafe { DecimalArray::new_unchecked(frozen, dec_dtype, validity) }.into_array(),
        );
    }

    let mut out = BufferMut::<D>::zeroed(out_len);
    let dst = out.as_mut_slice();
    let mut cursors = vec![0usize; num_streams];
    let mut write_pos = 0usize;
    let mut bits = BitBufferMut::with_capacity(if nullable { out_len } else { 0 });
    let mut any_null = false;

    let read_slot = |s: usize, p: usize| -> Option<D> {
        let (_, mask) = executed.get(s)?.as_ref()?;
        if mask.value(p) {
            Some(slices[s][p])
        } else {
            None
        }
    };

    if recipe.is_pure_spans() {
        for &sop in &recipe.span_ops {
            let s = (sop >> 24) as usize;
            let len = (sop & 0x00FF_FFFF) as usize;
            let start = cursors[s];
            cursors[s] = start + len;
            if let Some((_, mask)) = executed.get(s).and_then(Option::as_ref) {
                let s_slice = slices[s];
                if mask.all_true() {
                    dst[write_pos..write_pos + len].copy_from_slice(&s_slice[start..start + len]);
                    if nullable {
                        bits.append_n(true, len);
                    }
                } else {
                    for rel in 0..len {
                        let p = start + rel;
                        if mask.value(p) {
                            dst[write_pos + rel] = s_slice[p];
                            if nullable {
                                bits.append(true);
                            }
                        } else {
                            any_null = true;
                            if nullable {
                                bits.append(false);
                            }
                        }
                    }
                }
            } else {
                any_null = true;
                if nullable {
                    bits.append_n(false, len);
                }
            }
            write_pos += len;
        }
    } else {
        for &op in &recipe.ops {
            if (op & COMBINED_TAG) == 0 {
                let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                let len = (op & 0xFFFF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                if let Some((_, mask)) = executed.get(s).and_then(Option::as_ref) {
                    let s_slice = slices[s];
                    if mask.all_true() {
                        dst[write_pos..write_pos + len]
                            .copy_from_slice(&s_slice[start..start + len]);
                        if nullable {
                            bits.append_n(true, len);
                        }
                    } else {
                        for rel in 0..len {
                            let p = start + rel;
                            if mask.value(p) {
                                dst[write_pos + rel] = s_slice[p];
                                if nullable {
                                    bits.append(true);
                                }
                            } else {
                                any_null = true;
                                if nullable {
                                    bits.append(false);
                                }
                            }
                        }
                    }
                } else {
                    any_null = true;
                    if nullable {
                        bits.append_n(false, len);
                    }
                }
                write_pos += len;
            } else {
                let entries = recipe.combined_slice(op);
                for &(s_u32, p_u32) in entries {
                    cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                }
                let val_opt = match mode {
                    PayloadCombineMode::SumNumeric => {
                        let mut acc: Option<D> = None;
                        for &(s_u32, p_u32) in entries {
                            if let Some(v) = read_slot(s_u32 as usize, p_u32 as usize) {
                                acc = Some(match acc {
                                    Some(cur) => add_fn(cur, v),
                                    None => v,
                                });
                            }
                        }
                        acc
                    }
                    PayloadCombineMode::LatestNonNull => {
                        let mut chosen: Option<D> = None;
                        for &(s_u32, p_u32) in entries.iter().rev() {
                            if let Some(v) = read_slot(s_u32 as usize, p_u32 as usize) {
                                chosen = Some(v);
                                break;
                            }
                        }
                        chosen
                    }
                };
                match val_opt {
                    Some(v) => {
                        dst[write_pos] = v;
                        if nullable {
                            bits.append(true);
                        }
                    }
                    None => {
                        any_null = true;
                        if nullable {
                            bits.append(false);
                        }
                    }
                }
                write_pos += 1;
            }
        }
    }

    let validity = if !nullable {
        Validity::NonNullable
    } else if !any_null {
        Validity::AllValid
    } else {
        Validity::from(bits.freeze())
    };
    let frozen = out.freeze();
    // SAFETY: `frozen` has `out_len` elements of canonical width `D`, matching `validity`.
    Ok(unsafe { DecimalArray::new_unchecked(frozen, dec_dtype, validity) }.into_array())
}

fn flatten_single_canonical(
    dtype: &DType,
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    if chunks.is_empty() {
        return Ok(None);
    }
    if chunks.len() == 1 {
        return Ok(Some(chunks[0].clone()));
    }
    Ok(Some(
        ChunkedArray::try_new(chunks.to_vec(), dtype.clone())?
            .into_array()
            .execute::<Canonical>(ctx)?
            .into_array(),
    ))
}

fn assemble_nested_struct(
    sf: &vortex_array::dtype::StructFields,
    nullable: bool,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if !recipe.is_pure_spans() {
        let dt = DType::Struct(
            sf.clone(),
            if nullable {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        );
        return assemble_generic_via_builder(&dt, per_stream_chunks, recipe, out_len, ctx);
    }
    let num_streams = per_stream_chunks.len();
    let nfields = sf.nfields();
    let mut stream_structs: Vec<Option<StructArray>> = Vec::with_capacity(num_streams);
    let mut stream_valid: Vec<Option<BoolArray>> = Vec::with_capacity(num_streams);
    let dt = DType::Struct(
        sf.clone(),
        if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        },
    );

    for &chunks in per_stream_chunks {
        if let Some(arr) = flatten_single_canonical(&dt, chunks, ctx)? {
            let st = arr.execute::<StructArray>(ctx)?;
            if nullable {
                let m = st.as_ref().validity()?.execute_mask(st.len(), ctx)?;
                if m.all_true() {
                    stream_valid.push(None);
                } else {
                    stream_valid.push(Some(BoolArray::new(
                        m.to_bit_buffer(),
                        Validity::NonNullable,
                    )));
                }
            } else {
                stream_valid.push(None);
            }
            stream_structs.push(Some(st));
        } else {
            stream_structs.push(None);
            stream_valid.push(None);
        }
    }

    let mut built_fields = Vec::with_capacity(nfields);
    for f_idx in 0..nfields {
        let f_dt = sf
            .field_by_index(f_idx)
            .ok_or_else(|| vortex_err!("Struct field {f_idx} out of bounds"))?;
        let per_stream_field: Vec<Vec<ArrayRef>> = stream_structs
            .iter()
            .map(|opt| match opt {
                Some(st) => vec![st.unmasked_field(f_idx).clone()],
                None => Vec::new(),
            })
            .collect();
        let refs: Vec<&[ArrayRef]> = per_stream_field.iter().map(Vec::as_slice).collect();
        built_fields.push(assemble_column(&f_dt, &refs, recipe, out_len, mode, ctx)?);
    }

    let validity = assemble_struct_validity(&stream_valid, nullable, recipe, out_len);
    Ok(StructArray::try_new(sf.names().clone(), built_fields, out_len, validity)?.into_array())
}

fn assemble_fixed_size_list(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let DType::FixedSizeList(elem_dt, list_size, nullability) = dtype else {
        return Err(vortex_err!("expected FixedSizeList DType"));
    };
    let list_size = *list_size;
    let nullable = matches!(nullability, Nullability::Nullable);
    if !recipe.is_pure_spans() {
        return assemble_generic_via_builder(dtype, per_stream_chunks, recipe, out_len, ctx);
    }
    let num_streams = per_stream_chunks.len();
    let mut stream_elems: Vec<Vec<ArrayRef>> = Vec::with_capacity(num_streams);
    let mut stream_valid: Vec<Option<BoolArray>> = Vec::with_capacity(num_streams);

    for &chunks in per_stream_chunks {
        if let Some(arr) = flatten_single_canonical(dtype, chunks, ctx)? {
            let fsl = arr.execute::<FixedSizeListArray>(ctx)?;
            if nullable {
                let m = fsl.as_ref().validity()?.execute_mask(fsl.len(), ctx)?;
                if m.all_true() {
                    stream_valid.push(None);
                } else {
                    stream_valid.push(Some(BoolArray::new(
                        m.to_bit_buffer(),
                        Validity::NonNullable,
                    )));
                }
            } else {
                stream_valid.push(None);
            }
            stream_elems.push(vec![fsl.elements().clone()]);
        } else {
            stream_elems.push(Vec::new());
            stream_valid.push(None);
        }
    }

    let validity = assemble_struct_validity(&stream_valid, nullable, recipe, out_len);
    if list_size == 0 {
        let empty_elems = Canonical::try_empty(elem_dt)?.into_array();
        return Ok(FixedSizeListArray::try_new(empty_elems, 0, validity, out_len)?.into_array());
    }

    let mut elem_recipe = MergeRecipe::with_capacity(recipe.span_ops.len());
    for &sop in &recipe.span_ops {
        let s = (sop >> 24) as usize;
        let len = sop & 0x00FF_FFFF;
        let scaled = len
            .checked_mul(list_size)
            .ok_or_else(|| vortex_err!("FixedSizeList element span overflow"))?;
        elem_recipe.push_span(s, scaled);
    }
    let refs: Vec<&[ArrayRef]> = stream_elems.iter().map(Vec::as_slice).collect();
    let out_elems = assemble_column(
        elem_dt,
        &refs,
        &elem_recipe,
        out_len * (list_size as usize),
        mode,
        ctx,
    )?;
    Ok(FixedSizeListArray::try_new(out_elems, list_size, validity, out_len)?.into_array())
}

#[allow(clippy::cast_possible_truncation)]
fn assemble_generic_via_builder(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let num_streams = per_stream_chunks.len();
    let mut stream_arrays: Vec<Option<ArrayRef>> = Vec::with_capacity(num_streams);
    for &chunks in per_stream_chunks {
        stream_arrays.push(flatten_single_canonical(dtype, chunks, ctx)?);
    }
    let mut builder = builder_with_capacity_in(dtype, out_len, BufferAllocatorRef::static_ref());
    let mut cursors = vec![0usize; num_streams];

    if recipe.is_pure_spans() {
        for &sop in &recipe.span_ops {
            let s = (sop >> 24) as usize;
            let len = (sop & 0x00FF_FFFF) as usize;
            let start = cursors[s];
            cursors[s] = start + len;
            if let Some(arr) = stream_arrays.get(s).and_then(Option::as_ref) {
                for p in start..(start + len) {
                    let sc = arr.execute_scalar(p, ctx)?;
                    builder.append_scalar(&sc)?;
                }
            } else {
                builder.append_nulls(len);
            }
        }
    } else {
        for &op in &recipe.ops {
            if (op & COMBINED_TAG) == 0 {
                let s = ((op >> 32) & 0x7FFF_FFFF) as usize;
                let len = (op & 0xFFFF_FFFF) as usize;
                let start = cursors[s];
                cursors[s] = start + len;
                if let Some(arr) = stream_arrays.get(s).and_then(Option::as_ref) {
                    for p in start..(start + len) {
                        let sc = arr.execute_scalar(p, ctx)?;
                        builder.append_scalar(&sc)?;
                    }
                } else {
                    builder.append_nulls(len);
                }
            } else {
                let entries = recipe.combined_slice(op);
                for &(s_u32, p_u32) in entries {
                    cursors[s_u32 as usize] = (p_u32 as usize) + 1;
                }
                let mut chosen = None;
                for &(s_u32, p_u32) in entries.iter().rev() {
                    if let Some(arr) = stream_arrays.get(s_u32 as usize).and_then(Option::as_ref) {
                        let sc = arr.execute_scalar(p_u32 as usize, ctx)?;
                        if !sc.is_null() {
                            chosen = Some(sc);
                            break;
                        }
                    }
                }
                match chosen {
                    Some(sc) => builder.append_scalar(&sc)?,
                    None => builder.append_null(),
                }
            }
        }
    }
    Ok(builder.finish())
}
