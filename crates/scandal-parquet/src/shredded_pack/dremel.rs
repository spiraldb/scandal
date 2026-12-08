//! General arbitrary-depth zero-Arrow Dremel decoder & bottom-up Vortex array reconstructor
//! (`Struct` up to 16+ levels `S3`, `List<List<...>>`, `List<Struct<50>>` with `ColumnCache`
//! shell sharing `S4`, `FixedSizeList` `S5`, and `ParquetVariant` `S1`/`R14`).

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::primitive::PrimitiveArrayExt;
use vortex_array::arrays::varbin::{VarBinArrayExt, VarBinArraySlotsExt};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    Bool, BoolArray, Decimal, DecimalArray, Dict, DictArray, Extension, ExtensionArray,
    FixedSizeList, FixedSizeListArray, ListArray, ListViewArray, MapArray, Primitive,
    PrimitiveArray, StructArray, VarBin, VarBinArray, VarBinView, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
#[allow(deprecated)]
use vortex_array::builders::builder_with_capacity;
use vortex_array::dtype::{DType, DecimalType, NativePType, Nullability, PType, i256};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_parquet_variant::ParquetVariant;
use vortex_session::VortexSession;

use scandal::morsel::ColumnCache;
use scandal::plan::RowSet;

use super::super::chunk::SharedRowGroupDictCache;
use super::super::pages::decompress::SparseChunkReader;
use super::super::pages::dict::DecodedDictValues;
use super::super::pages::hybrid_codes::{HybridRleDecoder, PageValidity};
use super::super::pages::plain::PlainDecoder;
use super::DremelCacheStats;
use super::page_io::{LoadedNestedPage, decode_levels_u16, is_dict_encoding, load_leaf_pages};
use super::schema::{DremelNode, LeafSpec};

/// Decoded morsel-filtered `(rep, def)` level stream + present non-null values for one leaf.
struct DecodedLeafStream {
    rep: Vec<u16>,
    def: Vec<u16>,
    present_values: ArrayRef,
}

/// Shared Dremel cache tags for a `ShreddedPack` root field (`S4`).
pub(crate) struct DremelShellCache<'a> {
    pub col_cache: &'a mut ColumnCache,
    pub rows: &'a RowSet,
    pub offsets_tag: u64,
    pub validity_tag: u64,
    pub stats: &'a DremelCacheStats,
}

/// Decodes `node` over parent `rg_runs` (`0..rg_rows`) from `reader` directly into a Vortex `ArrayRef`
/// with zero `parquet::arrow` calls.
#[expect(clippy::too_many_arguments)]
pub(crate) fn decode_dremel_tree(
    node: &DremelNode,
    proj_dtype: &DType,
    metadata: &ParquetMetaData,
    row_group_idx: usize,
    file_len: u64,
    rg_rows: u64,
    rg_runs: &[Range<u64>],
    reader: &Arc<SparseChunkReader>,
    shared_dicts: Option<&SharedRowGroupDictCache>,
    shell_cache: Option<DremelShellCache<'_>>,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let expected_parents: usize = rg_runs
        .iter()
        .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
        .sum();
    if expected_parents == 0 {
        return empty_nested_array(node, proj_dtype);
    }

    let mut leaf_specs = Vec::new();
    collect_leaf_specs(node, &mut leaf_specs);

    let parquet_schema = metadata.file_metadata().schema_descr();
    let mut streams: FxHashMap<usize, DecodedLeafStream> =
        FxHashMap::with_capacity_and_hasher(leaf_specs.len(), Default::default());

    for spec in &leaf_specs {
        let dict_slot = shared_dicts.map(|sd| sd.fallback_slot(spec.leaf_idx));
        let loader_dt = if fixed_len_u8_fsl_size(&spec.dtype).is_some() {
            DType::Binary(Nullability::NonNullable)
        } else {
            spec.dtype.clone()
        };
        let (pages, dict) = load_leaf_pages(
            metadata,
            row_group_idx,
            spec.leaf_idx,
            &loader_dt,
            file_len,
            rg_rows,
            rg_runs,
            reader,
            dict_slot.as_deref(),
        )?;
        let descr = parquet_schema.column(spec.leaf_idx);
        let stream =
            extract_morsel_leaf_stream(spec, &descr, &pages, rg_runs, dict.as_ref(), session)?;
        streams.insert(spec.leaf_idx, stream);
    }

    let mut exec_ctx = ExecutionCtx::new(session.clone());
    reconstruct_node(
        node,
        proj_dtype,
        0,
        0,
        expected_parents,
        &streams,
        shell_cache,
        &mut exec_ctx,
    )
}

fn collect_leaf_specs<'a>(node: &'a DremelNode, out: &mut Vec<&'a LeafSpec>) {
    match node {
        DremelNode::Leaf(spec) => out.push(spec),
        DremelNode::Struct { fields, .. } => {
            for f in fields {
                collect_leaf_specs(f, out);
            }
        }
        DremelNode::List { elem, .. }
        | DremelNode::Map { elem, .. }
        | DremelNode::FixedSizeList { elem, .. } => {
            collect_leaf_specs(elem, out);
        }
        DremelNode::Variant {
            metadata,
            value,
            typed_value,
            ..
        } => {
            collect_leaf_specs(metadata, out);
            if let Some(v) = value {
                collect_leaf_specs(v, out);
            }
            if let Some(tv) = typed_value {
                collect_leaf_specs(tv, out);
            }
        }
    }
}

fn extract_morsel_leaf_stream(
    spec: &LeafSpec,
    descr: &ColumnDescPtr,
    pages: &[LoadedNestedPage],
    rg_runs: &[Range<u64>],
    dict: Option<&Arc<DecodedDictValues>>,
    session: &VortexSession,
) -> VortexResult<DecodedLeafStream> {
    let non_null_dt = spec.dtype.as_nonnullable();
    let mut morsel_rep: Vec<u16> = Vec::new();
    let mut morsel_def: Vec<u16> = Vec::new();
    let mut value_chunks: Vec<ArrayRef> = Vec::new();

    // Sequential parent tracking state used ONLY when `OffsetIndex` is absent (`indexed_selection.is_none()`).
    let mut unindexed_parent_row: Option<u64> = None;
    let mut unindexed_run_cursor: usize = 0;
    let last_needed_row = rg_runs.last().map_or(0, |r| r.end);

    for p in pages {
        let count = p.split.num_values;
        if count == 0 {
            continue;
        }

        // Fast full-page path when `OffsetIndex` proves all parent rows in this page are selected!
        if p.full_indexed_parent_rows().is_some() {
            let page_rep = decode_levels_u16(
                &p.split.rep_bytes,
                p.split.rep_encoding,
                spec.max_rep,
                count,
            )?;
            let page_def = decode_levels_u16(
                &p.split.def_bytes,
                p.split.def_encoding,
                spec.max_def,
                count,
            )?;
            let present_count = page_def.iter().filter(|&&d| d == spec.max_def).count();
            morsel_rep.extend_from_slice(&page_rep);
            morsel_def.extend_from_slice(&page_def);
            if present_count > 0 {
                let page_vals = decode_present_page_values(
                    descr,
                    &non_null_dt,
                    p.split.val_encoding,
                    &p.split.val_bytes,
                    present_count,
                    dict,
                )?;
                value_chunks.push(page_vals);
            }
            continue;
        }

        let page_rep = decode_levels_u16(
            &p.split.rep_bytes,
            p.split.rep_encoding,
            spec.max_rep,
            count,
        )?;
        let page_def = decode_levels_u16(
            &p.split.def_bytes,
            p.split.def_encoding,
            spec.max_def,
            count,
        )?;

        let mut present_total = 0usize;
        let mut selected_present_runs: Vec<Range<usize>> = Vec::new();

        if let Some((_, ref local_runs)) = p.indexed_selection {
            // `OffsetIndex`-backed partial page: `local_runs` are in `0..page_parent_rows`!
            let mut local_parent: Option<usize> = None;
            let mut run_idx = 0usize;
            for i in 0..count {
                let r = page_rep[i];
                let d = page_def[i];
                if spec.max_rep == 0 {
                    local_parent = Some(i);
                } else if r == 0 {
                    local_parent = Some(match local_parent {
                        None => 0,
                        Some(prev) => prev + 1,
                    });
                }
                let p_row = local_parent.unwrap_or(0);
                while run_idx < local_runs.len() && local_runs[run_idx].end <= p_row {
                    run_idx += 1;
                }
                let is_sel = run_idx < local_runs.len() && local_runs[run_idx].start <= p_row;
                if is_sel {
                    morsel_rep.push(r);
                    morsel_def.push(d);
                }
                if d == spec.max_def {
                    if is_sel {
                        push_index_to_runs(&mut selected_present_runs, present_total);
                    }
                    present_total += 1;
                }
            }
        } else {
            // Unindexed page: track absolute RowGroup parent row via `r == 0` transitions!
            if unindexed_parent_row.is_some_and(|r| r >= last_needed_row)
                && page_rep.first().copied() == Some(0)
            {
                break;
            }
            for i in 0..count {
                let r = page_rep[i];
                let d = page_def[i];
                if spec.max_rep == 0 || r == 0 {
                    unindexed_parent_row = Some(match unindexed_parent_row {
                        None => 0,
                        Some(prev) => prev + 1,
                    });
                }
                let abs_row = unindexed_parent_row.unwrap_or(0);
                while unindexed_run_cursor < rg_runs.len()
                    && rg_runs[unindexed_run_cursor].end <= abs_row
                {
                    unindexed_run_cursor += 1;
                }
                let is_sel = unindexed_run_cursor < rg_runs.len()
                    && rg_runs[unindexed_run_cursor].start <= abs_row;
                if is_sel {
                    morsel_rep.push(r);
                    morsel_def.push(d);
                }
                if d == spec.max_def {
                    if is_sel {
                        push_index_to_runs(&mut selected_present_runs, present_total);
                    }
                    present_total += 1;
                }
            }
        }

        if !selected_present_runs.is_empty() && present_total > 0 {
            let full_vals = decode_present_page_values(
                descr,
                &non_null_dt,
                p.split.val_encoding,
                &p.split.val_bytes,
                present_total,
                dict,
            )?;
            if selected_present_runs.len() == 1 && selected_present_runs[0] == (0..present_total) {
                value_chunks.push(full_vals);
            } else {
                for r in selected_present_runs {
                    value_chunks.push(slice_present_direct(&full_vals, r)?);
                }
            }
        }
    }

    let present_values = match value_chunks.len() {
        0 => empty_leaf_array_for_spec(spec, &non_null_dt)?,
        1 => value_chunks.swap_remove(0),
        _ => concat_present_chunks(value_chunks, &non_null_dt, session)?,
    };

    Ok(DecodedLeafStream {
        rep: morsel_rep,
        def: morsel_def,
        present_values,
    })
}

fn fixed_len_u8_fsl_size(dt: &DType) -> Option<u32> {
    match dt {
        DType::FixedSizeList(elem, sz, _)
            if matches!(elem.as_ref(), DType::Primitive(PType::U8, _)) =>
        {
            Some(*sz)
        }
        DType::Extension(ext) => fixed_len_u8_fsl_size(ext.storage_dtype()),
        _ => None,
    }
}

fn decode_present_page_values(
    descr: &ColumnDescPtr,
    non_null_dt: &DType,
    encoding: Encoding,
    val_bytes: &bytes::Bytes,
    present_count: usize,
    dict: Option<&Arc<DecodedDictValues>>,
) -> VortexResult<ArrayRef> {
    if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
        && let Some(list_size) = fixed_len_u8_fsl_size(non_null_dt)
    {
        let width = usize::try_from(list_size)
            .map_err(|e| vortex_err!("FixedSizeBinary width overflow: {e}"))?;
        let byte_total = present_count
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("FixedSizeBinary total byte overflow"))?;
        let u8_buf: Buffer<u8> = if is_dict_encoding(encoding) {
            let dict_vals = dict.ok_or_else(|| {
                vortex_err!("Dictionary-encoded FixedSizeBinary page missing DictionaryPage")
            })?;
            let (&bw, code_stream) = val_bytes
                .split_first()
                .ok_or_else(|| vortex_err!("Empty FixedSizeBinary dictionary code stream"))?;
            let codes = HybridRleDecoder::decode_u32(code_stream, bw, present_count)?;
            let dict_arr = dict_vals.resolve_values_for_codes(codes.as_slice())?;
            let storage = match dict_arr.as_opt::<Extension>() {
                Some(ext) => ext.storage_array().clone(),
                None => dict_arr,
            };
            let mut out = BufferMut::<u8>::with_capacity(byte_total);
            if let Some(fsl) = storage.as_opt::<FixedSizeList>() {
                let d_len = fsl.len();
                let u8_prim = fsl.elements().as_opt::<Primitive>().ok_or_else(|| {
                    vortex_err!("Expected u8 Primitive inside FixedSizeList dict")
                })?;
                let raw_u8 = u8_prim.as_slice::<u8>();
                for &code in codes.as_slice() {
                    let idx = usize::try_from(code).unwrap_or(usize::MAX);
                    vortex_ensure!(idx < d_len, "FixedSizeBinary dict code {code} >= {d_len}");
                    out.extend_from_slice(&raw_u8[idx * width..(idx + 1) * width]);
                }
            } else if let Some(vb) = storage.as_opt::<VarBin>() {
                let d_len = vb.len();
                let raw = vb.bytes().as_slice();
                for &code in codes.as_slice() {
                    let idx = usize::try_from(code).unwrap_or(usize::MAX);
                    vortex_ensure!(idx < d_len, "FixedSizeBinary dict code {code} >= {d_len}");
                    out.extend_from_slice(&raw[idx * width..(idx + 1) * width]);
                }
            } else if let Some(vbv) = storage.as_opt::<VarBinView>() {
                let d_len = vbv.len();
                for &code in codes.as_slice() {
                    let idx = usize::try_from(code).unwrap_or(usize::MAX);
                    vortex_ensure!(idx < d_len, "FixedSizeBinary dict code {code} >= {d_len}");
                    let item_bytes = vbv.bytes_at(idx);
                    vortex_ensure!(
                        item_bytes.len() == width,
                        "FixedSizeBinary dict item len {} != {width}",
                        item_bytes.len()
                    );
                    out.extend_from_slice(item_bytes.as_slice());
                }
            } else {
                vortex_bail!(
                    "Unexpected dictionary storage {} for FixedSizeList<u8>",
                    storage.encoding_id()
                );
            }
            out.freeze()
        } else {
            let decoded = PlainDecoder::decode_fixed_len_raw_bytes(
                encoding,
                width,
                val_bytes,
                present_count,
            )?;
            Buffer::<u8>::from_byte_buffer(ByteBuffer::from(decoded))
        };
        let u8_arr = PrimitiveArray::new(u8_buf, Validity::NonNullable).into_array();
        let fsl_arr =
            FixedSizeListArray::try_new(u8_arr, list_size, Validity::NonNullable, present_count)?
                .into_array();
        if let DType::Extension(ext) = non_null_dt {
            return Ok(ExtensionArray::try_new(ext.clone(), fsl_arr)?.into_array());
        }
        return Ok(fsl_arr);
    }

    if descr.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
        && matches!(non_null_dt, DType::Binary(_))
        && is_dict_encoding(encoding)
    {
        let width = usize::try_from(descr.type_length())
            .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length: {e}"))?;
        let dict_vals = dict.ok_or_else(|| {
            vortex_err!("Dictionary-encoded FixedSizeBinary nested page missing DictionaryPage")
        })?;
        let (&bw, code_stream) = val_bytes
            .split_first()
            .ok_or_else(|| vortex_err!("Empty FixedSizeBinary nested dictionary code stream"))?;
        let codes = HybridRleDecoder::decode_u32(code_stream, bw, present_count)?;
        let dict_arr = dict_vals.resolve_values_for_codes(codes.as_slice())?;
        let vb = dict_arr
            .as_opt::<VarBin>()
            .ok_or_else(|| vortex_err!("Expected VarBin dictionary for FixedSizeBinary"))?;
        let d_len = vb.len();
        let raw = vb.bytes().as_slice();
        let mut out = Vec::with_capacity(present_count.saturating_mul(width));
        for &code in codes.as_slice() {
            let idx = usize::try_from(code).unwrap_or(usize::MAX);
            vortex_ensure!(idx < d_len, "FixedSizeBinary dict code {code} >= {d_len}");
            out.extend_from_slice(&raw[idx * width..(idx + 1) * width]);
        }
        return PlainDecoder::build_fixed_len_varbin_array(
            bytes::Bytes::from(out),
            width,
            &PageValidity::NonNullable(present_count),
            false,
        );
    }

    let pv = PageValidity::NonNullable(present_count);
    if is_dict_encoding(encoding) {
        let dict_vals = dict
            .ok_or_else(|| vortex_err!("Dictionary-encoded nested page missing DictionaryPage"))?;
        let (&bw, code_stream) = val_bytes
            .split_first()
            .ok_or_else(|| vortex_err!("Empty nested dictionary code stream"))?;
        let codes = HybridRleDecoder::decode_u32(code_stream, bw, present_count)?;
        let d_len = dict_vals.len();
        vortex_ensure!(
            codes
                .as_slice()
                .iter()
                .copied()
                .max()
                .is_none_or(|c| usize::try_from(c).unwrap_or(usize::MAX) < d_len),
            "Nested Parquet dictionary code exceeds dictionary length {d_len}"
        );
        let values = dict_vals.resolve_values_for_codes(codes.as_slice())?;
        let codes_arr = PrimitiveArray::new(codes, Validity::NonNullable).into_array();
        let dict_arr = DictArray::try_new(codes_arr, values)?.into_array();
        if let DType::Extension(ext) = non_null_dt {
            // `values` resolved to storage dtype; wrap in `ExtensionArray` if needed.
            if !matches!(dict_arr.dtype(), DType::Extension(_)) {
                return Ok(ExtensionArray::try_new(ext.clone(), dict_arr)?.into_array());
            }
        }
        Ok(dict_arr)
    } else {
        PlainDecoder::decode_values_with_validity(
            encoding,
            descr.physical_type(),
            descr.type_length(),
            val_bytes,
            &pv,
            non_null_dt,
        )
    }
}

#[allow(deprecated)]
#[expect(clippy::too_many_arguments)]
fn reconstruct_node(
    node: &DremelNode,
    target_dtype: &DType,
    parent_def_threshold: u16,
    max_visible_rep: u16,
    expected_len: usize,
    streams: &FxHashMap<usize, DecodedLeafStream>,
    shell_cache: Option<DremelShellCache<'_>>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if expected_len == 0 {
        return empty_nested_array(node, target_dtype);
    }

    match node {
        DremelNode::Leaf(spec) => {
            let stream = streams
                .get(&spec.leaf_idx)
                .ok_or_else(|| vortex_err!("Missing decoded leaf stream {}", spec.leaf_idx))?;
            reconstruct_leaf(spec, parent_def_threshold, expected_len, stream, exec_ctx)
        }
        DremelNode::Struct {
            def_level,
            rep_level,
            names,
            fields,
            nullable,
        } => {
            let DType::Struct(sf, _) = target_dtype else {
                vortex_bail!("Expected DType::Struct, got {target_dtype}");
            };
            if fields.is_empty() {
                let validity = if *nullable {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                return Ok(StructArray::try_new(
                    names.clone(),
                    Vec::new(),
                    expected_len,
                    validity,
                )?
                .into_array());
            }
            let first = node
                .first_leaf()
                .and_then(|s| streams.get(&s.leaf_idx))
                .ok_or_else(|| vortex_err!("Empty Struct in Dremel reconstructor"))?;

            let validity = if *nullable {
                let mut bits = BitBufferMut::with_capacity(expected_len);
                let mut all_valid = true;
                for (&r, &d) in first.rep.iter().zip(first.def.iter()) {
                    if d >= parent_def_threshold && r <= *rep_level {
                        let is_v = d >= *def_level;
                        all_valid &= is_v;
                        bits.append(is_v);
                    }
                }
                vortex_ensure!(
                    bits.len() == expected_len,
                    "Struct Dremel validity length {} != expected {expected_len}",
                    bits.len()
                );
                if all_valid {
                    Validity::AllValid
                } else {
                    Validity::from(bits.freeze())
                }
            } else {
                Validity::NonNullable
            };

            let mut cols = Vec::with_capacity(fields.len());
            for (idx, child_node) in fields.iter().enumerate() {
                let child_dt = sf
                    .field_by_index(idx)
                    .ok_or_else(|| vortex_err!("Missing struct child dtype {idx}"))?;
                cols.push(reconstruct_node(
                    child_node,
                    &child_dt,
                    parent_def_threshold,
                    *rep_level,
                    expected_len,
                    streams,
                    None,
                    exec_ctx,
                )?);
            }

            Ok(StructArray::try_new(names.clone(), cols, expected_len, validity)?.into_array())
        }
        DremelNode::List {
            outer_def,
            item_def,
            item_rep,
            elem,
            nullable,
        } => {
            let DType::List(elem_dt, _) = target_dtype else {
                vortex_bail!("Expected DType::List, got {target_dtype}");
            };
            let first = node
                .first_leaf()
                .and_then(|s| streams.get(&s.leaf_idx))
                .ok_or_else(|| vortex_err!("Empty List in Dremel reconstructor"))?;

            // Fast `S4` Dremel `ColumnCache` shell reuse at root level (`parent_def_threshold == 0`):
            if parent_def_threshold == 0
                && let Some(cache_ctx) = shell_cache
            {
                if let Some(cached_offsets) = cache_ctx
                    .col_cache
                    .get_shared(cache_ctx.offsets_tag, cache_ctx.rows)
                    .cloned()
                {
                    cache_ctx.stats.hits.fetch_add(1, Ordering::Relaxed);
                    let list_validity = if !*nullable {
                        Validity::NonNullable
                    } else if let Some(val_arr) = cache_ctx
                        .col_cache
                        .get_shared(cache_ctx.validity_tag, cache_ctx.rows)
                        .cloned()
                    {
                        Validity::Array(val_arr)
                    } else {
                        Validity::AllValid
                    };
                    let child_len = first
                        .rep
                        .iter()
                        .zip(first.def.iter())
                        .filter(|&(&r, &d)| d >= *item_def && r <= *item_rep)
                        .count();
                    let elements = reconstruct_node(
                        elem, elem_dt, *item_def, *item_rep, child_len, streams, None, exec_ctx,
                    )?;
                    // SAFETY: `cached_offsets` was produced by `build_list_shell` for these exact
                    // `(rep, def)` levels (non-null monotonic `i32` offsets of length `expected_len + 1`
                    // ending at `child_len`), `elements.len() == child_len`, and `list_validity` matches
                    // `expected_len` and `*nullable`.
                    let rebuilt = unsafe {
                        ListArray::new_unchecked(elements, cached_offsets, list_validity)
                    };
                    return Ok(rebuilt.into_array());
                }

                let (offsets_arr, list_validity, child_len) = build_list_shell(
                    &first.rep,
                    &first.def,
                    parent_def_threshold,
                    max_visible_rep,
                    *outer_def,
                    *item_def,
                    *item_rep,
                    *nullable,
                    expected_len,
                )?;
                cache_ctx.stats.misses.fetch_add(1, Ordering::Relaxed);
                cache_ctx.col_cache.insert_shared(
                    cache_ctx.offsets_tag,
                    cache_ctx.rows.clone(),
                    offsets_arr.clone(),
                );
                if let Validity::Array(ref val_arr) = list_validity {
                    cache_ctx.col_cache.insert_shared(
                        cache_ctx.validity_tag,
                        cache_ctx.rows.clone(),
                        val_arr.clone(),
                    );
                }
                let elements = reconstruct_node(
                    elem, elem_dt, *item_def, *item_rep, child_len, streams, None, exec_ctx,
                )?;
                // SAFETY: `build_list_shell` constructs non-null monotonic `i32` offsets of length
                // `expected_len + 1` bounded by `child_len`, `reconstruct_node` returns `elements`
                // of length `child_len`, and `list_validity` matches `expected_len`.
                let rebuilt =
                    unsafe { ListArray::new_unchecked(elements, offsets_arr, list_validity) };
                return Ok(rebuilt.into_array());
            }

            let (offsets_arr, list_validity, child_len) = build_list_shell(
                &first.rep,
                &first.def,
                parent_def_threshold,
                max_visible_rep,
                *outer_def,
                *item_def,
                *item_rep,
                *nullable,
                expected_len,
            )?;
            let elements = reconstruct_node(
                elem, elem_dt, *item_def, *item_rep, child_len, streams, None, exec_ctx,
            )?;
            // SAFETY: `build_list_shell` constructs non-null monotonic `i32` offsets of length
            // `expected_len + 1` bounded by `child_len`, `reconstruct_node` returns `elements`
            // of length `child_len`, and `list_validity` matches `expected_len`.
            let rebuilt = unsafe { ListArray::new_unchecked(elements, offsets_arr, list_validity) };
            Ok(rebuilt.into_array())
        }
        DremelNode::Map {
            outer_def,
            item_def,
            item_rep,
            map_dtype,
            elem,
            nullable,
        } => {
            vortex_ensure!(
                matches!(target_dtype, DType::Map(..)),
                "Expected DType::Map, got {target_dtype}"
            );
            let first = node
                .first_leaf()
                .and_then(|s| streams.get(&s.leaf_idx))
                .ok_or_else(|| vortex_err!("Empty Map in Dremel reconstructor"))?;
            let (lv_offsets, lv_sizes, map_validity, child_len) = build_listview_shell(
                &first.rep,
                &first.def,
                parent_def_threshold,
                max_visible_rep,
                *outer_def,
                *item_def,
                *item_rep,
                *nullable,
                expected_len,
            )?;
            let entries_dt = map_dtype.entries_dtype();
            let elements = reconstruct_node(
                elem,
                &entries_dt,
                *item_def,
                *item_rep,
                child_len,
                streams,
                None,
                exec_ctx,
            )?;
            // SAFETY: `build_listview_shell` constructs contiguous non-overlapping `[offset, size)`
            // spans starting at `0` and ending at `child_len == elements.len()`, satisfying both
            // `ListViewArray::new_unchecked` and `with_zero_copy_to_list(true)` invariants.
            let list_view = unsafe {
                ListViewArray::new_unchecked(elements, lv_offsets, lv_sizes, map_validity)
                    .with_zero_copy_to_list(true)
            };
            Ok(MapArray::try_new(map_dtype.clone(), list_view)?.into_array())
        }
        DremelNode::FixedSizeList {
            outer_def,
            item_def,
            item_rep,
            list_size,
            elem,
            nullable,
        } => {
            let DType::FixedSizeList(elem_dt, _, _) = target_dtype else {
                vortex_bail!("Expected DType::FixedSizeList, got {target_dtype}");
            };
            let first = node
                .first_leaf()
                .and_then(|s| streams.get(&s.leaf_idx))
                .ok_or_else(|| vortex_err!("Empty FixedSizeList in Dremel reconstructor"))?;

            let list_sz_usize = usize::try_from(*list_size)
                .map_err(|e| vortex_err!("FixedSizeList size overflow: {e}"))?;
            let mut valid_lists = Vec::with_capacity(expected_len);
            let mut all_valid = true;
            let mut child_len = 0usize;

            for (&r, &d) in first.rep.iter().zip(first.def.iter()) {
                if d < parent_def_threshold {
                    continue;
                }
                if r <= max_visible_rep {
                    let is_v = !*nullable || d >= *outer_def;
                    all_valid &= is_v;
                    valid_lists.push(is_v);
                }
                if d >= *item_def && r <= *item_rep {
                    child_len += 1;
                }
            }
            vortex_ensure!(
                valid_lists.len() == expected_len,
                "FixedSizeList row count {} != expected {expected_len}",
                valid_lists.len()
            );

            let raw_elements = reconstruct_node(
                elem, elem_dt, *item_def, *item_rep, child_len, streams, None, exec_ctx,
            )?;

            if all_valid {
                let validity = if *nullable {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                return Ok(FixedSizeListArray::try_new(
                    raw_elements,
                    *list_size,
                    validity,
                    expected_len,
                )?
                .into_array());
            }

            // Pad `list_size` null/default slots under null FSL rows so `elements.len() == expected_len * list_size`.
            let total_padded = expected_len
                .checked_mul(list_sz_usize)
                .ok_or_else(|| vortex_err!("FixedSizeList padded element count overflow"))?;
            let nullable_elem_dt = elem_dt.as_nullable();
            let nullable_elements = if raw_elements.dtype().is_nullable() {
                raw_elements
            } else {
                with_all_valid_leaf(&raw_elements, &nullable_elem_dt)?
            };
            let mut builder = builder_with_capacity(&nullable_elem_dt, total_padded);
            let mut elem_cursor = 0usize;
            for &is_v in &valid_lists {
                if is_v {
                    let slice =
                        nullable_elements.slice(elem_cursor..elem_cursor + list_sz_usize)?;
                    slice.append_to_builder(builder.as_mut(), exec_ctx)?;
                    elem_cursor += list_sz_usize;
                } else {
                    builder.append_nulls(list_sz_usize);
                }
            }
            let padded_raw = builder.finish();
            let padded = if elem_dt.is_nullable() {
                padded_raw
            } else {
                strip_to_non_nullable(padded_raw, elem_dt)?
            };
            let validity = Validity::from(BitBuffer::from(valid_lists.as_slice()));
            Ok(
                FixedSizeListArray::try_new(padded, *list_size, validity, expected_len)?
                    .into_array(),
            )
        }
        DremelNode::Variant {
            variant_def,
            rep_level,
            metadata,
            value,
            typed_value,
            nullable,
        } => {
            let first = metadata
                .first_leaf()
                .and_then(|s| streams.get(&s.leaf_idx))
                .ok_or_else(|| vortex_err!("Missing Variant metadata stream"))?;

            let validity = if *nullable {
                let mut bits = BitBufferMut::with_capacity(expected_len);
                let mut all_valid = true;
                for (&r, &d) in first.rep.iter().zip(first.def.iter()) {
                    if d >= parent_def_threshold && r <= *rep_level {
                        let is_v = d >= *variant_def;
                        all_valid &= is_v;
                        bits.append(is_v);
                    }
                }
                vortex_ensure!(
                    bits.len() == expected_len,
                    "Variant validity length {} != expected {expected_len}",
                    bits.len()
                );
                if all_valid {
                    Validity::AllValid
                } else {
                    Validity::from(bits.freeze())
                }
            } else {
                Validity::NonNullable
            };

            let meta_dt = DType::Binary(Nullability::NonNullable);
            let metadata_arr = reconstruct_node(
                metadata,
                &meta_dt,
                parent_def_threshold,
                *rep_level,
                expected_len,
                streams,
                None,
                exec_ctx,
            )?;

            let value_arr = match value {
                Some(v_node) => {
                    let v_dt = node_dtype_from_tree(v_node)?;
                    Some(reconstruct_node(
                        v_node,
                        &v_dt,
                        parent_def_threshold,
                        *rep_level,
                        expected_len,
                        streams,
                        None,
                        exec_ctx,
                    )?)
                }
                None => {
                    if typed_value.is_none() {
                        // Shredded Variant whose `typed_value` was pruned by `FieldMask` when `value`
                        // was omitted in the Parquet schema: supply an all-null Binary placeholder so
                        // `ParquetVariant::try_new` invariant (`value.is_some() || typed_value.is_some()`) holds!
                        let mut b = builder_with_capacity(
                            &DType::Binary(Nullability::Nullable),
                            expected_len,
                        );
                        b.append_nulls(expected_len);
                        Some(b.finish())
                    } else {
                        None
                    }
                }
            };

            let typed_arr = match typed_value {
                Some(tv_node) => {
                    let tv_dt = node_dtype_from_tree(tv_node)?;
                    Some(reconstruct_node(
                        tv_node,
                        &tv_dt,
                        parent_def_threshold,
                        *rep_level,
                        expected_len,
                        streams,
                        None,
                        exec_ctx,
                    )?)
                }
                None => None,
            };

            Ok(ParquetVariant::try_new(validity, metadata_arr, value_arr, typed_arr)?.into_array())
        }
    }
}

#[expect(clippy::too_many_arguments)]
fn build_list_shell(
    rep: &[u16],
    def: &[u16],
    parent_def_threshold: u16,
    max_visible_rep: u16,
    outer_def: u16,
    item_def: u16,
    item_rep: u16,
    nullable: bool,
    expected_len: usize,
) -> VortexResult<(ArrayRef, Validity, usize)> {
    let mut offsets_usize = Vec::with_capacity(expected_len + 1);
    let mut valid_bits = if nullable {
        Some(BitBufferMut::with_capacity(expected_len))
    } else {
        None
    };
    let mut all_valid = true;
    let mut cur_items = 0usize;

    for (&r, &d) in rep.iter().zip(def.iter()) {
        if d < parent_def_threshold {
            continue;
        }
        if r <= max_visible_rep {
            offsets_usize.push(cur_items);
            if let Some(ref mut bits) = valid_bits {
                let is_v = d >= outer_def;
                all_valid &= is_v;
                bits.append(is_v);
            }
        }
        if d >= item_def && r <= item_rep {
            cur_items += 1;
        }
    }
    offsets_usize.push(cur_items);

    vortex_ensure!(
        offsets_usize.len() == expected_len + 1,
        "Dremel List boundary count {} != expected {}",
        offsets_usize.len(),
        expected_len + 1
    );

    let offsets_arr = if i32::try_from(cur_items).is_ok() {
        let mut buf = BufferMut::<i32>::with_capacity(offsets_usize.len());
        for &o in &offsets_usize {
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            buf.push(o as i32);
        }
        PrimitiveArray::new(buf.freeze(), Validity::NonNullable).into_array()
    } else {
        let mut buf = BufferMut::<i64>::with_capacity(offsets_usize.len());
        for &o in &offsets_usize {
            buf.push(o as i64);
        }
        PrimitiveArray::new(buf.freeze(), Validity::NonNullable).into_array()
    };

    let validity = if !nullable {
        Validity::NonNullable
    } else if all_valid {
        Validity::AllValid
    } else if let Some(bits) = valid_bits {
        Validity::from(bits.freeze())
    } else {
        Validity::AllValid
    };

    Ok((offsets_arr, validity, cur_items))
}

#[expect(clippy::too_many_arguments)]
fn build_listview_shell(
    rep: &[u16],
    def: &[u16],
    parent_def_threshold: u16,
    max_visible_rep: u16,
    outer_def: u16,
    item_def: u16,
    item_rep: u16,
    nullable: bool,
    expected_len: usize,
) -> VortexResult<(ArrayRef, ArrayRef, Validity, usize)> {
    let mut offsets_usize = Vec::with_capacity(expected_len + 1);
    let mut valid_bits = if nullable {
        Some(BitBufferMut::with_capacity(expected_len))
    } else {
        None
    };
    let mut all_valid = true;
    let mut cur_items = 0usize;

    for (&r, &d) in rep.iter().zip(def.iter()) {
        if d < parent_def_threshold {
            continue;
        }
        if r <= max_visible_rep {
            offsets_usize.push(cur_items);
            if let Some(ref mut bits) = valid_bits {
                let is_v = d >= outer_def;
                all_valid &= is_v;
                bits.append(is_v);
            }
        }
        if d >= item_def && r <= item_rep {
            cur_items += 1;
        }
    }
    offsets_usize.push(cur_items);

    vortex_ensure!(
        offsets_usize.len() == expected_len + 1,
        "Dremel Map boundary count {} != expected {}",
        offsets_usize.len(),
        expected_len + 1
    );

    let (lv_offsets, lv_sizes) = if i32::try_from(cur_items).is_ok() {
        let mut offs = BufferMut::<i32>::with_capacity(expected_len);
        let mut szs = BufferMut::<i32>::with_capacity(expected_len);
        for i in 0..expected_len {
            let s = offsets_usize[i];
            let e = offsets_usize[i + 1];
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            {
                offs.push(s as i32);
                szs.push((e - s) as i32);
            }
        }
        (
            PrimitiveArray::new(offs.freeze(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(szs.freeze(), Validity::NonNullable).into_array(),
        )
    } else {
        let mut offs = BufferMut::<i64>::with_capacity(expected_len);
        let mut szs = BufferMut::<i64>::with_capacity(expected_len);
        for i in 0..expected_len {
            let s = offsets_usize[i];
            let e = offsets_usize[i + 1];
            #[allow(clippy::cast_possible_wrap)]
            {
                offs.push(s as i64);
                szs.push((e - s) as i64);
            }
        }
        (
            PrimitiveArray::new(offs.freeze(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(szs.freeze(), Validity::NonNullable).into_array(),
        )
    };

    let validity = if !nullable {
        Validity::NonNullable
    } else if all_valid {
        Validity::AllValid
    } else if let Some(bits) = valid_bits {
        Validity::from(bits.freeze())
    } else {
        Validity::AllValid
    };

    Ok((lv_offsets, lv_sizes, validity, cur_items))
}

fn reconstruct_leaf(
    spec: &LeafSpec,
    parent_def_threshold: u16,
    expected_len: usize,
    stream: &DecodedLeafStream,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut valid_flags: Vec<bool> = Vec::with_capacity(expected_len);
    let mut present_count = 0usize;

    for &d in &stream.def {
        if d >= parent_def_threshold {
            let is_present = d == spec.max_def;
            present_count += usize::from(is_present);
            valid_flags.push(is_present);
        }
    }

    vortex_ensure!(
        valid_flags.len() == expected_len && present_count == stream.present_values.len(),
        "Dremel leaf {} count mismatch: valid_flags={} (expected {expected_len}), present={present_count} (values={})",
        spec.leaf_idx,
        valid_flags.len(),
        stream.present_values.len()
    );

    // Zero-copy fast path when every leaf slot in `expected_len` is present!
    if present_count == expected_len {
        if spec.dtype.is_nullable() {
            return with_all_valid_leaf(&stream.present_values, &spec.dtype);
        }
        return Ok(stream.present_values.clone());
    }

    // Scatter `present_values` (`0..present_count`) into `expected_len` slots using `valid_flags`:
    let nullable_dt = spec.dtype.as_nullable();
    let scattered_nullable = scatter_present_array(
        &stream.present_values,
        &valid_flags,
        present_count,
        &nullable_dt,
        exec_ctx,
    )?;
    if spec.dtype.is_nullable() {
        Ok(scattered_nullable)
    } else {
        // Required child under a nullable ancestor Struct/Variant: retain zero/empty padding slots
        // and mark child `Validity::NonNullable` (ancestor carries the null bit!).
        strip_to_non_nullable(scattered_nullable, &spec.dtype)
    }
}

#[allow(deprecated)]
fn scatter_present_array(
    present: &ArrayRef,
    valid: &[bool],
    present_count: usize,
    nullable_dt: &DType,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let validity = Validity::from(BitBuffer::from(valid));
    if let Some(prim) = present.as_opt::<Primitive>() {
        return scatter_primitive(&prim, valid, validity);
    }
    if let Some(vb) = present.as_opt::<VarBin>() {
        let offs_prim = vb
            .offsets()
            .as_opt::<Primitive>()
            .ok_or_else(|| vortex_err!("Expected Primitive VarBin offsets"))?;
        let new_offsets = match offs_prim.ptype() {
            PType::I32 => {
                let src = offs_prim.as_slice::<i32>();
                let mut out = BufferMut::<i32>::with_capacity(valid.len() + 1);
                let mut cur = *src.first().unwrap_or(&0);
                out.push(cur);
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        p_idx += 1;
                        cur = src[p_idx];
                    }
                    out.push(cur);
                }
                PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array()
            }
            PType::I64 => {
                let src = offs_prim.as_slice::<i64>();
                let mut out = BufferMut::<i64>::with_capacity(valid.len() + 1);
                let mut cur = *src.first().unwrap_or(&0);
                out.push(cur);
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        p_idx += 1;
                        cur = src[p_idx];
                    }
                    out.push(cur);
                }
                PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array()
            }
            other => vortex_bail!("Unsupported VarBin offset ptype {other}"),
        };
        // SAFETY: `new_offsets` is monotonic non-negative, starts at `src[0]` and ends at
        // `src[present_count] <= vb.bytes().len()`, reusing `vb.bytes_handle()` zero-copy.
        let arr = unsafe {
            VarBinArray::new_unchecked_from_handle(
                new_offsets,
                vb.bytes_handle().clone(),
                nullable_dt.clone(),
                validity,
            )
        };
        return Ok(arr.into_array());
    }
    if let Some(vbv) = present.as_opt::<VarBinView>() {
        let src_views = vbv.views();
        let mut out_views = BufferMut::<BinaryView>::with_capacity(valid.len());
        let mut p_idx = 0usize;
        for &is_v in valid {
            if is_v {
                out_views.push(src_views[p_idx]);
                p_idx += 1;
            } else {
                out_views.push(BinaryView::default());
            }
        }
        let views_handle = BufferHandle::new_host(out_views.freeze().into_byte_buffer());
        let arr = VarBinViewArray::new_handle(
            views_handle,
            Arc::clone(vbv.data_buffers()),
            nullable_dt.clone(),
            validity,
        );
        return Ok(arr.into_array());
    }
    if let Some(b_arr) = present.as_opt::<Bool>() {
        let src_bits = b_arr.to_bit_buffer();
        let mut out_bits = BitBufferMut::with_capacity(valid.len());
        let mut p_idx = 0usize;
        for &is_v in valid {
            if is_v {
                out_bits.append(src_bits.value(p_idx));
                p_idx += 1;
            } else {
                out_bits.append(false);
            }
        }
        return Ok(BoolArray::new(out_bits.freeze(), validity).into_array());
    }
    if let Some(dict_arr) = present.as_opt::<Dict>() {
        let codes_prim = dict_arr
            .codes()
            .as_opt::<Primitive>()
            .ok_or_else(|| vortex_err!("Expected Primitive dictionary codes"))?;
        let scattered_codes = scatter_primitive(&codes_prim, valid, validity)?;
        return Ok(DictArray::try_new(scattered_codes, dict_arr.values().clone())?.into_array());
    }
    if let Some(dec_arr) = present.as_opt::<Decimal>() {
        return Ok(scatter_decimal(&dec_arr, valid, validity));
    }
    if let Some(ext_arr) = present.as_opt::<Extension>()
        && let DType::Extension(ext_dt) = nullable_dt
    {
        let storage = scatter_present_array(
            ext_arr.storage_array(),
            valid,
            present_count,
            &ext_dt.storage_dtype().as_nullable(),
            exec_ctx,
        )?;
        return Ok(ExtensionArray::try_new(ext_dt.clone(), storage)?.into_array());
    }

    // General builder scatter (`FixedSizeList`, `SliceArray`, etc.):
    // Ensure `present` carries `nullable_dt` before `append_to_builder` so Vortex's strict
    // `builder.dtype() == slice.dtype()` assertion holds even when `present` is `NonNullable`!
    let mut builder = builder_with_capacity(nullable_dt, valid.len());
    if present_count == 0 {
        builder.append_nulls(valid.len());
        return Ok(builder.finish());
    }
    let nullable_present = if present.dtype() == nullable_dt {
        present.clone()
    } else {
        with_all_valid_leaf(present, nullable_dt)?
    };
    let mut idx = 0usize;
    let mut p_cursor = 0usize;
    while idx < valid.len() {
        if valid[idx] {
            let start = idx;
            while idx < valid.len() && valid[idx] {
                idx += 1;
            }
            let run_len = idx - start;
            let slice = nullable_present.slice(p_cursor..p_cursor + run_len)?;
            slice.append_to_builder(builder.as_mut(), exec_ctx)?;
            p_cursor += run_len;
        } else {
            let start = idx;
            while idx < valid.len() && !valid[idx] {
                idx += 1;
            }
            builder.append_nulls(idx - start);
        }
    }
    Ok(builder.finish())
}

fn scatter_primitive(
    prim: &vortex_array::ArrayView<'_, Primitive>,
    valid: &[bool],
    validity: Validity,
) -> VortexResult<ArrayRef> {
    fn scatter_t<T: NativePType + Copy + Default>(
        src: &[T],
        valid: &[bool],
        validity: Validity,
    ) -> ArrayRef {
        let mut out = BufferMut::<T>::with_capacity(valid.len());
        let mut p = 0usize;
        for &is_v in valid {
            if is_v {
                out.push(src[p]);
                p += 1;
            } else {
                out.push(T::default());
            }
        }
        PrimitiveArray::new(out.freeze(), validity).into_array()
    }

    Ok(match prim.ptype() {
        PType::I8 => scatter_t::<i8>(prim.as_slice::<i8>(), valid, validity),
        PType::I16 => scatter_t::<i16>(prim.as_slice::<i16>(), valid, validity),
        PType::I32 => scatter_t::<i32>(prim.as_slice::<i32>(), valid, validity),
        PType::I64 => scatter_t::<i64>(prim.as_slice::<i64>(), valid, validity),
        PType::U8 => scatter_t::<u8>(prim.as_slice::<u8>(), valid, validity),
        PType::U16 => scatter_t::<u16>(prim.as_slice::<u16>(), valid, validity),
        PType::U32 => scatter_t::<u32>(prim.as_slice::<u32>(), valid, validity),
        PType::U64 => scatter_t::<u64>(prim.as_slice::<u64>(), valid, validity),
        PType::F16 => scatter_t::<vortex_array::dtype::half::f16>(
            prim.as_slice::<vortex_array::dtype::half::f16>(),
            valid,
            validity,
        ),
        PType::F32 => scatter_t::<f32>(prim.as_slice::<f32>(), valid, validity),
        PType::F64 => scatter_t::<f64>(prim.as_slice::<f64>(), valid, validity),
    })
}

fn with_all_valid_leaf(arr: &ArrayRef, nullable_dt: &DType) -> VortexResult<ArrayRef> {
    if arr.dtype().is_nullable() {
        return Ok(arr.clone());
    }
    if let Some(prim) = arr.as_opt::<Primitive>() {
        return Ok(retag_primitive(&prim, Validity::AllValid));
    }
    if let Some(vb) = arr.as_opt::<VarBin>() {
        // SAFETY: `vb` is an already-validated non-nullable `VarBinArray` (so every slice in
        // `vb.offsets()`/`vb.bytes_handle()` is in-bounds and UTF-8 valid when `nullable_dt` is
        // `Utf8`); promoting `Validity::NonNullable` -> `Validity::AllValid` with `nullable_dt`
        // preserves all buffer and UTF-8 invariants.
        let out = unsafe {
            VarBinArray::new_unchecked_from_handle(
                vb.offsets().clone(),
                vb.bytes_handle().clone(),
                nullable_dt.clone(),
                Validity::AllValid,
            )
        };
        return Ok(out.into_array());
    }
    if let Some(vbv) = arr.as_opt::<VarBinView>() {
        let out = VarBinViewArray::new_handle(
            vbv.views_handle().clone(),
            Arc::clone(vbv.data_buffers()),
            nullable_dt.clone(),
            Validity::AllValid,
        );
        return Ok(out.into_array());
    }
    if let Some(b) = arr.as_opt::<Bool>() {
        return Ok(BoolArray::new(b.to_bit_buffer(), Validity::AllValid).into_array());
    }
    if let Some(d) = arr.as_opt::<Dict>() {
        let nullable_codes = with_all_valid_leaf(d.codes(), &d.codes().dtype().as_nullable())?;
        return Ok(DictArray::try_new(nullable_codes, d.values().clone())?.into_array());
    }
    if let Some(dec) = arr.as_opt::<Decimal>() {
        return Ok(retag_decimal(&dec, Validity::AllValid));
    }
    if let Some(fsl) = arr.as_opt::<FixedSizeList>() {
        return Ok(FixedSizeListArray::try_new(
            fsl.elements().clone(),
            fsl.list_size(),
            Validity::AllValid,
            arr.len(),
        )?
        .into_array());
    }
    if let Some(ext) = arr.as_opt::<Extension>()
        && let DType::Extension(ext_dt) = nullable_dt
    {
        let inner = with_all_valid_leaf(ext.storage_array(), ext_dt.storage_dtype())?;
        return Ok(ExtensionArray::try_new(ext_dt.clone(), inner)?.into_array());
    }
    vortex_bail!(
        "Unsupported non-null -> AllValid leaf retag on {}",
        arr.dtype()
    )
}

fn strip_to_non_nullable(arr: ArrayRef, non_null_dt: &DType) -> VortexResult<ArrayRef> {
    if !arr.dtype().is_nullable() {
        return Ok(arr);
    }
    if let Some(prim) = arr.as_opt::<Primitive>() {
        return Ok(retag_primitive(&prim, Validity::NonNullable));
    }
    if let Some(vb) = arr.as_opt::<VarBin>() {
        // SAFETY: Called only on present (non-null) Dremel leaf values; `vb.offsets()` and
        // `vb.bytes_handle()` come from a validated `VarBinArray` where all present slices are
        // in-bounds and UTF-8 valid when `non_null_dt` is `Utf8`.
        let out = unsafe {
            VarBinArray::new_unchecked_from_handle(
                vb.offsets().clone(),
                vb.bytes_handle().clone(),
                non_null_dt.clone(),
                Validity::NonNullable,
            )
        };
        return Ok(out.into_array());
    }
    if let Some(vbv) = arr.as_opt::<VarBinView>() {
        let out = VarBinViewArray::new_handle(
            vbv.views_handle().clone(),
            Arc::clone(vbv.data_buffers()),
            non_null_dt.clone(),
            Validity::NonNullable,
        );
        return Ok(out.into_array());
    }
    if let Some(b) = arr.as_opt::<Bool>() {
        return Ok(BoolArray::new(b.to_bit_buffer(), Validity::NonNullable).into_array());
    }
    if let Some(d) = arr.as_opt::<Dict>() {
        let nn_codes =
            strip_to_non_nullable(d.codes().clone(), &d.codes().dtype().as_nonnullable())?;
        return Ok(DictArray::try_new(nn_codes, d.values().clone())?.into_array());
    }
    if let Some(dec) = arr.as_opt::<Decimal>() {
        return Ok(retag_decimal(&dec, Validity::NonNullable));
    }
    if let Some(fsl) = arr.as_opt::<FixedSizeList>() {
        let elem_len = fsl.elements().len();
        return Ok(FixedSizeListArray::try_new(
            fsl.elements().clone(),
            fsl.list_size(),
            Validity::NonNullable,
            if fsl.list_size() == 0 {
                0
            } else {
                elem_len / (fsl.list_size() as usize)
            },
        )?
        .into_array());
    }
    if let Some(ext) = arr.as_opt::<Extension>()
        && let DType::Extension(ext_dt) = non_null_dt
    {
        let inner = strip_to_non_nullable(ext.storage_array().clone(), ext_dt.storage_dtype())?;
        return Ok(ExtensionArray::try_new(ext_dt.clone(), inner)?.into_array());
    }
    vortex_bail!("Unsupported nullable -> NonNullable strip on {non_null_dt}")
}

fn retag_primitive(prim: &vortex_array::ArrayView<'_, Primitive>, validity: Validity) -> ArrayRef {
    match prim.ptype() {
        PType::I8 => PrimitiveArray::new(prim.to_buffer::<i8>(), validity).into_array(),
        PType::I16 => PrimitiveArray::new(prim.to_buffer::<i16>(), validity).into_array(),
        PType::I32 => PrimitiveArray::new(prim.to_buffer::<i32>(), validity).into_array(),
        PType::I64 => PrimitiveArray::new(prim.to_buffer::<i64>(), validity).into_array(),
        PType::U8 => PrimitiveArray::new(prim.to_buffer::<u8>(), validity).into_array(),
        PType::U16 => PrimitiveArray::new(prim.to_buffer::<u16>(), validity).into_array(),
        PType::U32 => PrimitiveArray::new(prim.to_buffer::<u32>(), validity).into_array(),
        PType::U64 => PrimitiveArray::new(prim.to_buffer::<u64>(), validity).into_array(),
        PType::F16 => {
            PrimitiveArray::new(prim.to_buffer::<vortex_array::dtype::half::f16>(), validity)
                .into_array()
        }
        PType::F32 => PrimitiveArray::new(prim.to_buffer::<f32>(), validity).into_array(),
        PType::F64 => PrimitiveArray::new(prim.to_buffer::<f64>(), validity).into_array(),
    }
}

fn retag_decimal(dec: &vortex_array::ArrayView<'_, Decimal>, validity: Validity) -> ArrayRef {
    let dt = dec.decimal_dtype();
    // SAFETY: `dec` is an already-validated `DecimalArray` whose backing buffer matches
    // `dec.values_type()` and precision `dt`; `validity` is `AllValid` or `NonNullable` (no
    // length mismatch with `dec.len()`).
    unsafe {
        match dec.values_type() {
            DecimalType::I8 => {
                DecimalArray::new_unchecked(dec.buffer::<i8>(), dt, validity).into_array()
            }
            DecimalType::I16 => {
                DecimalArray::new_unchecked(dec.buffer::<i16>(), dt, validity).into_array()
            }
            DecimalType::I32 => {
                DecimalArray::new_unchecked(dec.buffer::<i32>(), dt, validity).into_array()
            }
            DecimalType::I64 => {
                DecimalArray::new_unchecked(dec.buffer::<i64>(), dt, validity).into_array()
            }
            DecimalType::I128 => {
                DecimalArray::new_unchecked(dec.buffer::<i128>(), dt, validity).into_array()
            }
            DecimalType::I256 => {
                DecimalArray::new_unchecked(dec.buffer::<i256>(), dt, validity).into_array()
            }
        }
    }
}

pub(crate) fn empty_nested_array(node: &DremelNode, dtype: &DType) -> VortexResult<ArrayRef> {
    match node {
        DremelNode::Leaf(spec) => empty_leaf_array_for_spec(spec, dtype),
        DremelNode::Struct {
            names,
            fields,
            nullable,
            ..
        } => {
            let DType::Struct(sf, _) = dtype else {
                vortex_bail!("Expected DType::Struct for empty_nested_array, got {dtype}");
            };
            let mut cols = Vec::with_capacity(fields.len());
            for (idx, f) in fields.iter().enumerate() {
                let f_dt = sf
                    .field_by_index(idx)
                    .ok_or_else(|| vortex_err!("Missing struct field {idx}"))?;
                cols.push(empty_nested_array(f, &f_dt)?);
            }
            let validity = if *nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            Ok(StructArray::try_new(names.clone(), cols, 0, validity)?.into_array())
        }
        DremelNode::List { elem, nullable, .. } => {
            let DType::List(elem_dt, _) = dtype else {
                vortex_bail!("Expected DType::List for empty_nested_array, got {dtype}");
            };
            let empty_elems = empty_nested_array(elem, elem_dt)?;
            let mut offs = BufferMut::<i32>::with_capacity(1);
            offs.push(0);
            let offsets_arr =
                PrimitiveArray::new(offs.freeze(), Validity::NonNullable).into_array();
            let validity = if *nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            // SAFETY: 0-row `ListArray` has `offsets_arr = [0i32]` (length `0 + 1`, non-null,
            // bounded by `empty_elems.len() == 0`) and `validity` compatible with `*nullable`.
            let arr = unsafe { ListArray::new_unchecked(empty_elems, offsets_arr, validity) };
            Ok(arr.into_array())
        }
        DremelNode::Map {
            map_dtype,
            elem,
            nullable,
            ..
        } => {
            vortex_ensure!(
                matches!(dtype, DType::Map(..)),
                "Expected DType::Map for empty_nested_array, got {dtype}"
            );
            let empty_elems = empty_nested_array(elem, &map_dtype.entries_dtype())?;
            let lv_offsets =
                PrimitiveArray::new(Buffer::<i32>::empty(), Validity::NonNullable).into_array();
            let lv_sizes =
                PrimitiveArray::new(Buffer::<i32>::empty(), Validity::NonNullable).into_array();
            let validity = if *nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            // SAFETY: 0-row `ListViewArray` has `lv_offsets.len() == 0`, `lv_sizes.len() == 0`,
            // `empty_elems.len() == 0` (vacuously sorted/disjoint for `with_zero_copy_to_list`),
            // and `validity` compatible with `*nullable`.
            let list_view = unsafe {
                ListViewArray::new_unchecked(empty_elems, lv_offsets, lv_sizes, validity)
                    .with_zero_copy_to_list(true)
            };
            Ok(MapArray::try_new(map_dtype.clone(), list_view)?.into_array())
        }
        DremelNode::FixedSizeList {
            elem,
            list_size,
            nullable,
            ..
        } => {
            let DType::FixedSizeList(elem_dt, _, _) = dtype else {
                vortex_bail!("Expected DType::FixedSizeList for empty_nested_array, got {dtype}");
            };
            let empty_elems = empty_nested_array(elem, elem_dt)?;
            let validity = if *nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            Ok(FixedSizeListArray::try_new(empty_elems, *list_size, validity, 0)?.into_array())
        }
        DremelNode::Variant {
            metadata,
            value,
            typed_value,
            nullable,
            ..
        } => {
            let meta_arr = empty_nested_array(metadata, &DType::Binary(Nullability::NonNullable))?;
            let val_arr = match value {
                Some(v) => Some(empty_nested_array(v, &node_dtype_from_tree(v)?)?),
                None => {
                    if typed_value.is_none() {
                        Some(empty_leaf_array(&DType::Binary(Nullability::Nullable))?)
                    } else {
                        None
                    }
                }
            };
            let tv_arr = match typed_value {
                Some(tv) => Some(empty_nested_array(tv, &node_dtype_from_tree(tv)?)?),
                None => None,
            };
            let validity = if *nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            Ok(ParquetVariant::try_new(validity, meta_arr, val_arr, tv_arr)?.into_array())
        }
    }
}

fn empty_leaf_array_for_spec(spec: &LeafSpec, dtype: &DType) -> VortexResult<ArrayRef> {
    if let Some(width) = spec.fixed_binary_len {
        let pv = if dtype.is_nullable() {
            PageValidity::AllValid(0)
        } else {
            PageValidity::NonNullable(0)
        };
        return PlainDecoder::build_fixed_len_varbin_array(
            bytes::Bytes::new(),
            width,
            &pv,
            dtype.is_nullable(),
        );
    }
    empty_leaf_array(dtype)
}

#[allow(deprecated)]
fn empty_leaf_array(dtype: &DType) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = dtype {
        let storage = empty_leaf_array(ext.storage_dtype())?;
        return Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array());
    }
    if matches!(dtype, DType::Utf8(_) | DType::Binary(_)) {
        let validity = if dtype.is_nullable() {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        // SAFETY: 0-row `VarBinViewArray` has empty `views` and empty `buffers`, matching `dtype`
        // (`Utf8` or `Binary`) and `validity` nullability.
        let arr = unsafe {
            VarBinViewArray::new_unchecked(
                Buffer::<BinaryView>::empty(),
                Arc::from([] as [ByteBuffer; 0]),
                dtype.clone(),
                validity,
            )
        };
        return Ok(arr.into_array());
    }
    Ok(builder_with_capacity(dtype, 0).finish())
}

pub(crate) fn node_dtype_from_tree(node: &DremelNode) -> VortexResult<DType> {
    let nullability = |n: bool| {
        if n {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        }
    };
    Ok(match node {
        DremelNode::Leaf(spec) => spec.dtype.clone(),
        DremelNode::Struct {
            names,
            fields,
            nullable,
            ..
        } => {
            let mut types = Vec::with_capacity(fields.len());
            for f in fields {
                types.push(node_dtype_from_tree(f)?);
            }
            DType::Struct(
                vortex_array::dtype::StructFields::new(names.clone(), types),
                nullability(*nullable),
            )
        }
        DremelNode::List { elem, nullable, .. } => DType::List(
            Arc::new(node_dtype_from_tree(elem)?),
            nullability(*nullable),
        ),
        DremelNode::Map {
            map_dtype,
            nullable,
            ..
        } => DType::Map(map_dtype.clone(), nullability(*nullable)),
        DremelNode::FixedSizeList {
            elem,
            list_size,
            nullable,
            ..
        } => DType::FixedSizeList(
            Arc::new(node_dtype_from_tree(elem)?),
            *list_size,
            nullability(*nullable),
        ),
        DremelNode::Variant { nullable, .. } => DType::Variant(nullability(*nullable)),
    })
}

#[inline]
fn push_index_to_runs(runs: &mut Vec<Range<usize>>, idx: usize) {
    if let Some(last) = runs.last_mut()
        && last.end == idx
    {
        last.end = idx + 1;
        return;
    }
    runs.push(idx..idx + 1);
}

fn slice_present_direct(arr: &ArrayRef, range: Range<usize>) -> VortexResult<ArrayRef> {
    if range.start == 0 && range.end == arr.len() {
        return Ok(arr.clone());
    }
    if let Some(prim) = arr.as_opt::<Primitive>() {
        let validity = prim.validity()?.slice(range.clone())?;
        return Ok(match prim.ptype() {
            PType::I8 => {
                PrimitiveArray::new(prim.to_buffer::<i8>().slice(range), validity).into_array()
            }
            PType::I16 => {
                PrimitiveArray::new(prim.to_buffer::<i16>().slice(range), validity).into_array()
            }
            PType::I32 => {
                PrimitiveArray::new(prim.to_buffer::<i32>().slice(range), validity).into_array()
            }
            PType::I64 => {
                PrimitiveArray::new(prim.to_buffer::<i64>().slice(range), validity).into_array()
            }
            PType::U8 => {
                PrimitiveArray::new(prim.to_buffer::<u8>().slice(range), validity).into_array()
            }
            PType::U16 => {
                PrimitiveArray::new(prim.to_buffer::<u16>().slice(range), validity).into_array()
            }
            PType::U32 => {
                PrimitiveArray::new(prim.to_buffer::<u32>().slice(range), validity).into_array()
            }
            PType::U64 => {
                PrimitiveArray::new(prim.to_buffer::<u64>().slice(range), validity).into_array()
            }
            PType::F16 => PrimitiveArray::new(
                prim.to_buffer::<vortex_array::dtype::half::f16>()
                    .slice(range),
                validity,
            )
            .into_array(),
            PType::F32 => {
                PrimitiveArray::new(prim.to_buffer::<f32>().slice(range), validity).into_array()
            }
            PType::F64 => {
                PrimitiveArray::new(prim.to_buffer::<f64>().slice(range), validity).into_array()
            }
        });
    }
    if let Some(vb) = arr.as_opt::<VarBin>() {
        let validity = vb.varbin_validity().slice(range.clone())?;
        let offs_prim = vb
            .offsets()
            .as_opt::<Primitive>()
            .ok_or_else(|| vortex_err!("Expected Primitive VarBin offsets"))?;
        let (new_offsets, sliced_bytes) = match offs_prim.ptype() {
            PType::I32 => {
                let src = offs_prim.as_slice::<i32>();
                let base = src[range.start];
                let end = src[range.end];
                let mut out = BufferMut::<i32>::with_capacity(range.len() + 1);
                for &o in &src[range.start..=range.end] {
                    out.push(o - base);
                }
                let lo = usize::try_from(base)
                    .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                let hi = usize::try_from(end)
                    .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                (
                    PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array(),
                    vb.bytes().slice(lo..hi),
                )
            }
            PType::I64 => {
                let src = offs_prim.as_slice::<i64>();
                let base = src[range.start];
                let end = src[range.end];
                let mut out = BufferMut::<i64>::with_capacity(range.len() + 1);
                for &o in &src[range.start..=range.end] {
                    out.push(o - base);
                }
                let lo = usize::try_from(base)
                    .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                let hi = usize::try_from(end)
                    .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                (
                    PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array(),
                    vb.bytes().slice(lo..hi),
                )
            }
            other => vortex_bail!("Unsupported VarBin offset ptype {other}"),
        };
        // SAFETY: `new_offsets` shifts `vb`'s validated monotonic offsets `[range.start..=range.end]`
        // down by `base = src[range.start]` (`0..=end-base`, length `range.len() + 1`), matching
        // `sliced_bytes = vb.bytes().slice(base..end)` (preserving UTF-8 when `arr.dtype()` is `Utf8`)
        // and `validity` sliced to `range.len()`.
        let out = unsafe {
            VarBinArray::new_unchecked(new_offsets, sliced_bytes, arr.dtype().clone(), validity)
        };
        return Ok(out.into_array());
    }
    if let Some(vbv) = arr.as_opt::<VarBinView>() {
        let validity = vbv.validity()?.slice(range.clone())?;
        let sliced_views: Buffer<BinaryView> =
            Buffer::from_iter(vbv.views()[range].iter().copied());
        let views_handle = BufferHandle::new_host(sliced_views.into_byte_buffer());
        let out = VarBinViewArray::new_handle(
            views_handle,
            Arc::clone(vbv.data_buffers()),
            arr.dtype().clone(),
            validity,
        );
        return Ok(out.into_array());
    }
    if let Some(b) = arr.as_opt::<Bool>() {
        let validity = b.validity()?.slice(range.clone())?;
        return Ok(BoolArray::new(b.to_bit_buffer().slice(range), validity).into_array());
    }
    if let Some(d) = arr.as_opt::<Dict>() {
        let codes = slice_present_direct(d.codes(), range)?;
        return Ok(DictArray::try_new(codes, d.values().clone())?.into_array());
    }
    if let Some(dec) = arr.as_opt::<Decimal>() {
        let validity = dec.validity()?.slice(range.clone())?;
        let dt = dec.decimal_dtype();
        // SAFETY: Both `dec.buffer::<T>().slice(range)` and `validity` are sliced from the same
        // validated `DecimalArray` over `range`, preserving `dt` precision bounds and length.
        let out = unsafe {
            match dec.values_type() {
                DecimalType::I8 => {
                    DecimalArray::new_unchecked(dec.buffer::<i8>().slice(range), dt, validity)
                        .into_array()
                }
                DecimalType::I16 => {
                    DecimalArray::new_unchecked(dec.buffer::<i16>().slice(range), dt, validity)
                        .into_array()
                }
                DecimalType::I32 => {
                    DecimalArray::new_unchecked(dec.buffer::<i32>().slice(range), dt, validity)
                        .into_array()
                }
                DecimalType::I64 => {
                    DecimalArray::new_unchecked(dec.buffer::<i64>().slice(range), dt, validity)
                        .into_array()
                }
                DecimalType::I128 => {
                    DecimalArray::new_unchecked(dec.buffer::<i128>().slice(range), dt, validity)
                        .into_array()
                }
                DecimalType::I256 => {
                    DecimalArray::new_unchecked(dec.buffer::<i256>().slice(range), dt, validity)
                        .into_array()
                }
            }
        };
        return Ok(out);
    }
    if let Some(fsl) = arr.as_opt::<FixedSizeList>() {
        let sz = fsl.list_size() as usize;
        let validity = fsl.validity()?.slice(range.clone())?;
        let elems = slice_present_direct(fsl.elements(), (range.start * sz)..(range.end * sz))?;
        return Ok(
            FixedSizeListArray::try_new(elems, fsl.list_size(), validity, range.len())?
                .into_array(),
        );
    }
    if let Some(ext) = arr.as_opt::<Extension>() {
        let inner = slice_present_direct(ext.storage_array(), range)?;
        return Ok(ExtensionArray::try_new(ext.ext_dtype().clone(), inner)?.into_array());
    }
    arr.slice(range)
}

#[allow(deprecated)]
fn concat_present_chunks(
    chunks: Vec<ArrayRef>,
    non_null_dt: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let total_len: usize = chunks.iter().map(ArrayRef::len).sum();
    if chunks.iter().all(|c| c.as_opt::<Primitive>().is_some())
        && let DType::Primitive(ptype, _) = non_null_dt
    {
        fn concat_prim_t<T: NativePType + Copy>(chunks: &[ArrayRef], total_len: usize) -> ArrayRef {
            let mut out = BufferMut::<T>::with_capacity(total_len);
            for c in chunks {
                if let Some(p) = c.as_opt::<Primitive>() {
                    out.extend_from_slice(p.as_slice::<T>());
                }
            }
            PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array()
        }
        return Ok(match ptype {
            PType::I8 => concat_prim_t::<i8>(&chunks, total_len),
            PType::I16 => concat_prim_t::<i16>(&chunks, total_len),
            PType::I32 => concat_prim_t::<i32>(&chunks, total_len),
            PType::I64 => concat_prim_t::<i64>(&chunks, total_len),
            PType::U8 => concat_prim_t::<u8>(&chunks, total_len),
            PType::U16 => concat_prim_t::<u16>(&chunks, total_len),
            PType::U32 => concat_prim_t::<u32>(&chunks, total_len),
            PType::U64 => concat_prim_t::<u64>(&chunks, total_len),
            PType::F16 => concat_prim_t::<vortex_array::dtype::half::f16>(&chunks, total_len),
            PType::F32 => concat_prim_t::<f32>(&chunks, total_len),
            PType::F64 => concat_prim_t::<f64>(&chunks, total_len),
        });
    }

    if chunks.iter().all(|c| c.is::<VarBin>()) {
        let total_bytes: usize = chunks
            .iter()
            .filter_map(|c| c.as_opt::<VarBin>())
            .map(|vb| vb.bytes().len())
            .sum();
        let mut bytes_out = Vec::with_capacity(total_bytes);
        if i32::try_from(total_bytes).is_ok() {
            let mut offs_out = BufferMut::<i32>::with_capacity(total_len + 1);
            offs_out.push(0);
            let mut base = 0i32;
            for c in &chunks {
                let Some(vb) = c.as_opt::<VarBin>() else {
                    continue;
                };
                let raw = vb.bytes().as_slice();
                let offs_prim = vb
                    .offsets()
                    .as_opt::<Primitive>()
                    .ok_or_else(|| vortex_err!("Expected Primitive VarBin offsets"))?;
                match offs_prim.ptype() {
                    PType::I32 => {
                        let s = offs_prim.as_slice::<i32>();
                        let start = *s.first().unwrap_or(&0);
                        let end = *s.last().unwrap_or(&0);
                        let lo = usize::try_from(start)
                            .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                        let hi = usize::try_from(end)
                            .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                        bytes_out.extend_from_slice(&raw[lo..hi]);
                        for &o in &s[1..] {
                            offs_out.push(base + (o - start));
                        }
                        base += end - start;
                    }
                    PType::I64 => {
                        let s = offs_prim.as_slice::<i64>();
                        let start = *s.first().unwrap_or(&0);
                        let end = *s.last().unwrap_or(&0);
                        let lo = usize::try_from(start)
                            .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                        let hi = usize::try_from(end)
                            .map_err(|e| vortex_err!("VarBin offset overflow: {e}"))?;
                        bytes_out.extend_from_slice(&raw[lo..hi]);
                        for &o in &s[1..] {
                            #[allow(clippy::cast_possible_truncation)]
                            offs_out.push(base + ((o - start) as i32));
                        }
                        #[allow(clippy::cast_possible_truncation)]
                        {
                            base += (end - start) as i32;
                        }
                    }
                    other => vortex_bail!("Unsupported VarBin offset ptype {other}"),
                }
            }
            let offsets_arr =
                PrimitiveArray::new(offs_out.freeze(), Validity::NonNullable).into_array();
            // SAFETY: `offs_out` starts at `0`, monotonically appends each validated chunk's
            // non-negative deltas (`total_len + 1` non-null `i32` entries, guarded by
            // `i32::try_from(total_bytes).is_ok()`), ends at `bytes_out.len()`, and preserves UTF-8
            // across concatenated `VarBin` chunks for `non_null_dt`.
            let out = unsafe {
                VarBinArray::new_unchecked(
                    offsets_arr,
                    ByteBuffer::from(bytes_out),
                    non_null_dt.clone(),
                    Validity::NonNullable,
                )
            };
            return Ok(out.into_array());
        }
    }

    let mut builder = builder_with_capacity(non_null_dt, total_len);
    let mut ctx = ExecutionCtx::new(session.clone());
    for c in chunks {
        c.append_to_builder(builder.as_mut(), &mut ctx)?;
    }
    Ok(builder.finish())
}

fn scatter_decimal(
    dec: &vortex_array::ArrayView<'_, Decimal>,
    valid: &[bool],
    validity: Validity,
) -> ArrayRef {
    fn scatter_dec_t<T: vortex_array::dtype::NativeDecimalType + Copy + Default>(
        src: &[T],
        dt: vortex_array::dtype::DecimalDType,
        valid: &[bool],
        validity: Validity,
    ) -> ArrayRef {
        let mut out = BufferMut::<T>::with_capacity(valid.len());
        let mut p = 0usize;
        for &is_v in valid {
            if is_v {
                out.push(src[p]);
                p += 1;
            } else {
                out.push(T::default());
            }
        }
        // SAFETY: `out` has exact length `valid.len()` matching `validity`; valid slots copy
        // precision-validated elements from `dec` and null slots store `T::default()` (`0`, valid
        // for every `DecimalDType` precision).
        unsafe { DecimalArray::new_unchecked(out.freeze(), dt, validity).into_array() }
    }
    let dt = dec.decimal_dtype();
    match dec.values_type() {
        DecimalType::I8 => scatter_dec_t::<i8>(dec.buffer::<i8>().as_slice(), dt, valid, validity),
        DecimalType::I16 => {
            scatter_dec_t::<i16>(dec.buffer::<i16>().as_slice(), dt, valid, validity)
        }
        DecimalType::I32 => {
            scatter_dec_t::<i32>(dec.buffer::<i32>().as_slice(), dt, valid, validity)
        }
        DecimalType::I64 => {
            scatter_dec_t::<i64>(dec.buffer::<i64>().as_slice(), dt, valid, validity)
        }
        DecimalType::I128 => {
            scatter_dec_t::<i128>(dec.buffer::<i128>().as_slice(), dt, valid, validity)
        }
        DecimalType::I256 => {
            scatter_dec_t::<i256>(dec.buffer::<i256>().as_slice(), dt, valid, validity)
        }
    }
}
