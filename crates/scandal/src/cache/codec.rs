// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Version-tagged binary codecs (`b"SCKV"`, `VERSION = 1`) for [`RowSet`], [`ArrayRef`], and
//! aggregate partial scalar vectors (`&[Option<Scalar>]`).
//!
//! Every encoded payload carries an explicit magic header, version byte, and payload-kind tag so
//! stale, truncated, or corrupted cache blobs fail cleanly with `VortexError` without panicking.

use crate::kernel::row_set::RowSetRepr;
use roaring::RoaringTreemap;
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::serde::{SerializeOptions, SerializedArray};
use vortex_array::session::ArraySessionExt;
use vortex_array::{
    ArrayContext, ArrayId, ArrayRef, ExecutionCtx, IntoArray, RecursiveCanonical,
    VortexSessionExecute,
};
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;

use crate::kernel::RowSet;

const MAGIC: [u8; 4] = *b"SCKV";
const VERSION: u8 = 1;

const KIND_ROW_SET: u8 = 1;
const KIND_ARRAY: u8 = 2;
const KIND_AGGREGATE_PARTIALS: u8 = 3;

const ROW_SET_TAG_EMPTY: u8 = 0;
const ROW_SET_TAG_SINGLE_RANGE: u8 = 1;
const ROW_SET_TAG_RUNS: u8 = 2;
const ROW_SET_TAG_ROARING: u8 = 3;

const MAX_INLINE_RUNS: usize = 64;

#[inline]
fn write_header(buf: &mut ByteBufferMut, kind: u8) {
    buf.extend_from_slice(&MAGIC);
    buf.push(VERSION);
    buf.push(kind);
}

#[inline]
fn verify_header(bytes: &[u8], expected_kind: u8) -> VortexResult<&[u8]> {
    if bytes.len() < 6 {
        vortex_bail!(
            "SCKV header truncated: expected at least 6 bytes, got {}",
            bytes.len()
        );
    }
    if bytes[0..4] != MAGIC {
        vortex_bail!("SCKV invalid magic header: {:?}", &bytes[0..4]);
    }
    let ver = bytes[4];
    if ver != VERSION {
        vortex_bail!("SCKV unsupported codec version {ver} (expected {VERSION})");
    }
    let kind = bytes[5];
    if kind != expected_kind {
        vortex_bail!("SCKV payload kind mismatch: expected {expected_kind}, got {kind}");
    }
    Ok(&bytes[6..])
}

#[inline]
fn read_u16_le(cursor: &mut &[u8]) -> VortexResult<u16> {
    if cursor.len() < 2 {
        vortex_bail!("SCKV truncated u16 field");
    }
    let mut b = [0u8; 2];
    b.copy_from_slice(&cursor[..2]);
    *cursor = &cursor[2..];
    Ok(u16::from_le_bytes(b))
}

#[inline]
fn read_u32_le(cursor: &mut &[u8]) -> VortexResult<u32> {
    if cursor.len() < 4 {
        vortex_bail!("SCKV truncated u32 field");
    }
    let mut b = [0u8; 4];
    b.copy_from_slice(&cursor[..4]);
    *cursor = &cursor[4..];
    Ok(u32::from_le_bytes(b))
}

#[inline]
fn read_u64_le(cursor: &mut &[u8]) -> VortexResult<u64> {
    if cursor.len() < 8 {
        vortex_bail!("SCKV truncated u64 field");
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&cursor[..8]);
    *cursor = &cursor[8..];
    Ok(u64::from_le_bytes(b))
}

/// Encodes a [`RowSet`] into a compact version-tagged [`ByteBuffer`]:
/// - Tag `0`: `Empty`
/// - Tag `1`: `SingleRange(start, end)`
/// - Tag `2`: `Runs(count, [(start, end); count])` when `<= 64` disjoint runs
/// - Tag `3`: `RoaringTreemap` portable binary serialization for sparse or fragmented sets
pub fn encode_row_set(rows: &RowSet) -> VortexResult<ByteBuffer> {
    if rows.is_empty() {
        let mut buf = ByteBufferMut::with_capacity(7);
        write_header(&mut buf, KIND_ROW_SET);
        buf.push(ROW_SET_TAG_EMPTY);
        return Ok(buf.freeze());
    }

    if let RowSetRepr::Range(r) = rows.repr() {
        let mut buf = ByteBufferMut::with_capacity(7 + 16);
        write_header(&mut buf, KIND_ROW_SET);
        buf.push(ROW_SET_TAG_SINGLE_RANGE);
        buf.extend_from_slice(&r.start.to_le_bytes());
        buf.extend_from_slice(&r.end.to_le_bytes());
        return Ok(buf.freeze());
    }

    let runs: std::borrow::Cow<'_, [std::ops::Range<u64>]> = match rows.repr() {
        RowSetRepr::Roaring(tree) => return encode_roaring(tree),
        RowSetRepr::Runs { runs, .. } => std::borrow::Cow::Borrowed(runs),
        RowSetRepr::Indices(_) => std::borrow::Cow::Owned(rows.to_runs_vec()),
    };
    if runs.is_empty() {
        let mut buf = ByteBufferMut::with_capacity(7);
        write_header(&mut buf, KIND_ROW_SET);
        buf.push(ROW_SET_TAG_EMPTY);
        return Ok(buf.freeze());
    }
    if runs.len() == 1 {
        let r = &runs[0];
        let mut buf = ByteBufferMut::with_capacity(7 + 16);
        write_header(&mut buf, KIND_ROW_SET);
        buf.push(ROW_SET_TAG_SINGLE_RANGE);
        buf.extend_from_slice(&r.start.to_le_bytes());
        buf.extend_from_slice(&r.end.to_le_bytes());
        return Ok(buf.freeze());
    }
    if runs.len() <= MAX_INLINE_RUNS
        && let Ok(count_u32) = u32::try_from(runs.len())
    {
        let mut buf = ByteBufferMut::with_capacity(7 + 4 + runs.len() * 16);
        write_header(&mut buf, KIND_ROW_SET);
        buf.push(ROW_SET_TAG_RUNS);
        buf.extend_from_slice(&count_u32.to_le_bytes());
        for r in &runs {
            buf.extend_from_slice(&r.start.to_le_bytes());
            buf.extend_from_slice(&r.end.to_le_bytes());
        }
        return Ok(buf.freeze());
    }

    let mut treemap = RoaringTreemap::new();
    for r in runs {
        treemap.insert_range(r);
    }
    encode_roaring(&treemap)
}

fn encode_roaring(treemap: &RoaringTreemap) -> VortexResult<ByteBuffer> {
    let ser_size = treemap.serialized_size();
    let mut vec = Vec::with_capacity(7 + 8 + ser_size);
    vec.extend_from_slice(&MAGIC);
    vec.push(VERSION);
    vec.push(KIND_ROW_SET);
    vec.push(ROW_SET_TAG_ROARING);
    let len_pos = vec.len();
    vec.extend_from_slice(&0u64.to_le_bytes());
    let payload_start = vec.len();
    treemap
        .serialize_into(&mut vec)
        .map_err(|e| vortex_err!("SCKV RoaringTreemap serialize failed: {e}"))?;
    let payload_len = u64::try_from(vec.len() - payload_start)
        .map_err(|e| vortex_err!("SCKV RoaringTreemap payload length overflow: {e}"))?;
    vec[len_pos..len_pos + 8].copy_from_slice(&payload_len.to_le_bytes());
    Ok(ByteBuffer::from(vec))
}

/// Decodes a [`RowSet`] from a [`encode_row_set`] payload.
pub fn decode_row_set(bytes: &[u8]) -> VortexResult<RowSet> {
    let mut cursor = verify_header(bytes, KIND_ROW_SET)?;
    if cursor.is_empty() {
        vortex_bail!("SCKV RowSet missing variant tag");
    }
    let tag = cursor[0];
    cursor = &cursor[1..];

    match tag {
        ROW_SET_TAG_EMPTY => {
            vortex_ensure!(
                cursor.is_empty(),
                "SCKV Empty RowSet has {} trailing bytes",
                cursor.len()
            );
            Ok(RowSet::empty())
        }
        ROW_SET_TAG_SINGLE_RANGE => {
            let start = read_u64_le(&mut cursor)?;
            let end = read_u64_le(&mut cursor)?;
            vortex_ensure!(
                cursor.is_empty(),
                "SCKV SingleRange RowSet has {} trailing bytes",
                cursor.len()
            );
            vortex_ensure!(
                start < end,
                "SCKV SingleRange RowSet invalid interval {start}..{end}"
            );
            Ok(RowSet::from_range(start..end))
        }
        ROW_SET_TAG_RUNS => {
            let count = usize::try_from(read_u32_le(&mut cursor)?)
                .map_err(|e| vortex_err!("SCKV Runs count overflow: {e}"))?;
            vortex_ensure!(
                count > 0 && count <= MAX_INLINE_RUNS,
                "SCKV Runs count {count} outside 1..={MAX_INLINE_RUNS}"
            );
            let required = count
                .checked_mul(16)
                .ok_or_else(|| vortex_err!("SCKV Runs byte length overflow"))?;
            vortex_ensure!(
                cursor.len() == required,
                "SCKV Runs expected {required} payload bytes, got {}",
                cursor.len()
            );
            let mut runs = Vec::with_capacity(count);
            let mut prev_end = 0u64;
            for idx in 0..count {
                let start = read_u64_le(&mut cursor)?;
                let end = read_u64_le(&mut cursor)?;
                vortex_ensure!(start < end, "SCKV Runs[{idx}] invalid {start}..{end}");
                if idx > 0 {
                    vortex_ensure!(
                        prev_end < start,
                        "SCKV Runs[{idx}] not strictly disjoint/sorted ({prev_end} >= {start})"
                    );
                }
                prev_end = end;
                runs.push(start..end);
            }
            Ok(RowSet::from_ranges(runs))
        }
        ROW_SET_TAG_ROARING => {
            let payload_len = usize::try_from(read_u64_le(&mut cursor)?)
                .map_err(|e| vortex_err!("SCKV Roaring length overflow: {e}"))?;
            vortex_ensure!(
                cursor.len() == payload_len,
                "SCKV Roaring expected {payload_len} bytes, got {}",
                cursor.len()
            );
            let treemap = RoaringTreemap::deserialize_from(cursor)
                .map_err(|e| vortex_err!("SCKV RoaringTreemap deserialize failed: {e}"))?;
            RowSet::from_roaring(treemap)
        }
        other => vortex_bail!("SCKV unknown RowSet tag {other}"),
    }
}

fn ensure_array_serializable(array: &ArrayRef, session: &VortexSession) -> VortexResult<ArrayRef> {
    if is_tree_serializable(array, session) {
        return Ok(array.clone());
    }
    let mut ctx = session.create_execution_ctx();
    Ok(array
        .clone()
        .execute::<RecursiveCanonical>(&mut ctx)?
        .0
        .into_array())
}

fn is_tree_serializable(array: &ArrayRef, session: &VortexSession) -> bool {
    let Ok(Some(_)) = session.array_serialize(array) else {
        return false;
    };
    array
        .children_iter()
        .all(|child| is_tree_serializable(child, session))
}

fn write_serialized_array_body(
    out: &mut ByteBufferMut,
    array: &ArrayRef,
    session: &VortexSession,
) -> VortexResult<()> {
    let clean = ensure_array_serializable(array, session)?;
    let ctx = ArrayContext::empty();
    let chunks = clean.serialize(&ctx, session, &SerializeOptions::default())?;
    let ids = ctx.to_ids();

    let len_u64 = u64::try_from(clean.len()).map_err(|e| vortex_err!("array len overflow: {e}"))?;
    let num_ids =
        u32::try_from(ids.len()).map_err(|e| vortex_err!("ArrayContext id count overflow: {e}"))?;
    let payload_bytes: usize = chunks.iter().map(ByteBuffer::len).sum();
    let payload_len_u64 =
        u64::try_from(payload_bytes).map_err(|e| vortex_err!("payload len overflow: {e}"))?;

    out.extend_from_slice(&len_u64.to_le_bytes());
    out.extend_from_slice(&num_ids.to_le_bytes());
    for id in &ids {
        let s = id.as_ref().as_bytes();
        let id_len = u16::try_from(s.len())
            .map_err(|e| vortex_err!("ArrayId too long ({}): {e}", s.len()))?;
        out.extend_from_slice(&id_len.to_le_bytes());
        out.extend_from_slice(s);
    }
    out.extend_from_slice(&payload_len_u64.to_le_bytes());
    for chunk in chunks {
        out.extend_from_slice(chunk.as_slice());
    }
    Ok(())
}

fn read_serialized_array_body(
    buf: &ByteBuffer,
    offset: &mut usize,
    expected_dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let bytes = buf.as_slice();
    if *offset > bytes.len() {
        vortex_bail!("SCKV array body offset out of bounds");
    }
    let mut cursor = &bytes[*offset..];
    let start_rem = cursor.len();

    let len_u64 = read_u64_le(&mut cursor)?;
    let len = usize::try_from(len_u64).map_err(|e| vortex_err!("SCKV array len overflow: {e}"))?;
    let num_ids = usize::try_from(read_u32_le(&mut cursor)?)
        .map_err(|e| vortex_err!("SCKV num_ids overflow: {e}"))?;

    if num_ids > 65_535 {
        vortex_bail!("SCKV array num_ids {num_ids} exceeds u16::MAX");
    }
    if num_ids.saturating_mul(2) > cursor.len() {
        vortex_bail!(
            "SCKV array num_ids {num_ids} exceeds remaining buffer length {}",
            cursor.len()
        );
    }

    let registry = session.arrays();
    let mut ids = Vec::with_capacity(num_ids);
    for _ in 0..num_ids {
        let id_len = usize::from(read_u16_le(&mut cursor)?);
        if cursor.len() < id_len {
            vortex_bail!("SCKV truncated ArrayId string");
        }
        let id_str = std::str::from_utf8(&cursor[..id_len])
            .map_err(|e| vortex_err!("SCKV invalid UTF-8 in ArrayId: {e}"))?;
        cursor = &cursor[id_len..];

        let array_id = ArrayId::new(id_str);
        if registry.registry().get(&array_id).is_none() && !session.allows_unknown() {
            vortex_bail!("SCKV unknown array encoding id '{id_str}' in session registry");
        }
        ids.push(array_id);
    }

    let payload_len = usize::try_from(read_u64_le(&mut cursor)?)
        .map_err(|e| vortex_err!("SCKV array payload_len overflow: {e}"))?;
    if cursor.len() < payload_len {
        vortex_bail!(
            "SCKV truncated array payload: expected {payload_len} bytes, got {}",
            cursor.len()
        );
    }

    let header_consumed = start_rem - cursor.len();
    let payload_start = *offset + header_consumed;
    let payload_end = payload_start + payload_len;
    *offset = payload_end;

    let payload_buf = buf.slice(payload_start..payload_end);
    let read_ctx = ReadContext::new(ids);
    let parts = SerializedArray::try_from(payload_buf)?;
    let arr = parts.decode(expected_dtype, len, &read_ctx, session)?;
    vortex_ensure!(
        arr.dtype() == expected_dtype && arr.len() == len,
        "SCKV decoded array mismatch: expected dtype={expected_dtype} len={len}, got dtype={} len={}",
        arr.dtype(),
        arr.len()
    );
    Ok(arr)
}

/// Serializes an [`ArrayRef`] into a self-contained version-tagged [`ByteBuffer`] carrying its
/// row count, interned [`ArrayId`] table, and `SerializedArray` FlatBuffer + data buffers.
pub fn encode_array(array: &ArrayRef, session: &VortexSession) -> VortexResult<ByteBuffer> {
    let approx = usize::try_from(array.nbytes()).unwrap_or(0);
    let mut out = ByteBufferMut::with_capacity(64 + approx);
    write_header(&mut out, KIND_ARRAY);
    write_serialized_array_body(&mut out, array, session)?;
    Ok(out.freeze())
}

/// Deserializes an [`ArrayRef`] of `expected_dtype` from an [`encode_array`] payload.
pub fn decode_array(
    bytes: ByteBuffer,
    expected_dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let _ = verify_header(bytes.as_slice(), KIND_ARRAY)?;
    let mut offset = 6usize;
    let arr = read_serialized_array_body(&bytes, &mut offset, expected_dtype, session)?;
    vortex_ensure!(
        offset == bytes.len(),
        "SCKV array payload has {} trailing bytes",
        bytes.len().saturating_sub(offset)
    );
    Ok(arr)
}

/// Encodes a slice of optional partial aggregate scalars (`&[Option<Scalar>]`), preserving both
/// `None` (uncomputed/empty slot) vs `Some(Scalar::null(..))` (SQL `NULL` scalar) and 100% of
/// Vortex `DType` fidelity (Primitives, IEEE-754 `-0.0` / `NaN` bit patterns, Decimals, Utf8,
/// Binary, Structs, Lists, Unions) via 1-row [`ConstantArray`] serialization.
pub fn encode_aggregate_partials(
    partials: &[Option<Scalar>],
    session: &VortexSession,
) -> VortexResult<ByteBuffer> {
    let count_u32 = u32::try_from(partials.len())
        .map_err(|e| vortex_err!("too many aggregate partials ({}): {e}", partials.len()))?;
    let bitmap_bytes = partials.len().div_ceil(8);
    let mut out = ByteBufferMut::with_capacity(6 + 4 + bitmap_bytes + partials.len() * 48);
    write_header(&mut out, KIND_AGGREGATE_PARTIALS);
    out.extend_from_slice(&count_u32.to_le_bytes());

    let mut presence = vec![0u8; bitmap_bytes];
    for (idx, item) in partials.iter().enumerate() {
        if item.is_some() {
            presence[idx / 8] |= 1u8 << (idx % 8);
        }
    }
    out.extend_from_slice(&presence);

    for scalar in partials.iter().flatten() {
        let one_row = ConstantArray::new(scalar.clone(), 1).into_array();
        write_serialized_array_body(&mut out, &one_row, session)?;
    }

    Ok(out.freeze())
}

/// Decodes a vector of optional partial aggregate scalars against `expected_dtypes` (1-to-1 with
/// the encoded slice).
pub fn decode_aggregate_partials(
    bytes: ByteBuffer,
    expected_dtypes: &[DType],
    session: &VortexSession,
) -> VortexResult<Vec<Option<Scalar>>> {
    decode_aggregate_partials_with_ctx(
        bytes,
        expected_dtypes,
        session,
        &mut session.create_execution_ctx(),
    )
}

pub(crate) fn decode_aggregate_partials_with_ctx(
    bytes: ByteBuffer,
    expected_dtypes: &[DType],
    session: &VortexSession,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<Option<Scalar>>> {
    let mut cursor = verify_header(bytes.as_slice(), KIND_AGGREGATE_PARTIALS)?;
    let count = usize::try_from(read_u32_le(&mut cursor)?)
        .map_err(|e| vortex_err!("SCKV partials count overflow: {e}"))?;
    vortex_ensure!(
        count == expected_dtypes.len(),
        "SCKV aggregate partials count mismatch: encoded {count}, expected {}",
        expected_dtypes.len()
    );

    let bitmap_bytes = count.div_ceil(8);
    if cursor.len() < bitmap_bytes {
        vortex_bail!("SCKV aggregate partials presence bitmap truncated");
    }
    let presence = &cursor[..bitmap_bytes];
    // Verify unused high bits in the final bitmap byte are zero to catch corruption.
    let rem_bits = count % 8;
    if rem_bits != 0
        && let Some(&last_byte) = presence.last()
    {
        let unused_mask = !((1u8 << rem_bits) - 1);
        vortex_ensure!(
            (last_byte & unused_mask) == 0,
            "SCKV aggregate partials corrupt unused bitmap bits"
        );
    }

    let mut offset = 6 + 4 + bitmap_bytes;
    let mut out = Vec::with_capacity(count);

    for (idx, expected_dt) in expected_dtypes.iter().enumerate() {
        let is_present = (presence[idx / 8] & (1u8 << (idx % 8))) != 0;
        if !is_present {
            out.push(None);
            continue;
        }
        let arr = read_serialized_array_body(&bytes, &mut offset, expected_dt, session)?;
        vortex_ensure!(
            arr.len() == 1,
            "SCKV aggregate partial[{idx}] expected 1-row array, got {}",
            arr.len()
        );
        let scalar = if let Some(s) = arr.as_constant() {
            s.clone()
        } else {
            arr.execute_scalar(0, exec_ctx)?
        };
        out.push(Some(scalar));
    }

    vortex_ensure!(
        offset == bytes.len(),
        "SCKV aggregate partials has {} trailing bytes",
        bytes.len().saturating_sub(offset)
    );
    Ok(out)
}
