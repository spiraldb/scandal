//! Sorted-column binary/gallop probing (`DuckDbSortedProber`).

use crate::DuckDbSession;
use crate::codec::DuckDbColumnDecoder;
use crate::plan::DuckDbColumnLeaf;
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbStats};
use scandal::kernel::{
    CompressedProbe, ParsedProbeKeys, ProbeAccess, ProbeBounds, SegmentProbe, SortOrder,
};
use scandal::plan::{KeySlice, LeafNode, ReadBuffers, RowSet};
use vortex_array::arrays::ExtensionArray;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_error::VortexResult;

/// Stateless sorted key-stream prober implementing [`scandal::plan::LeafNode::probe_sorted`] for [`DuckDbColumnLeaf`].
pub struct DuckDbSortedProber;

impl DuckDbSortedProber {
    /// Probes `keys` against sorted `leaf`, pruning disjoint intra-RowGroup `ColumnSegment`s via
    /// segment `DuckDbStats` before galloping (`ZoneGallop::partition_point_from`) over surviving segments.
    pub fn probe_leaf(
        leaf: &DuckDbColumnLeaf,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        let storage_dtype = probe_storage_dtype(leaf.dtype())?;
        if (keys.len == 0 && keys.data.is_empty()) || leaf.rg_rows() == 0 {
            return Some(Ok(RowSet::empty()));
        }
        Some(Self::probe_leaf_inner(
            leaf,
            storage_dtype,
            keys,
            order,
            bufs,
        ))
    }

    fn probe_leaf_inner(
        leaf: &DuckDbColumnLeaf,
        storage_dtype: &DType,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let parsed_keys = ParsedProbeKeys::parse(storage_dtype, keys)?;

        let mut candidate_segs = Vec::new();
        let mut candidate_ranges = Vec::new();
        let mut matched_runs = Vec::new();
        for seg in &leaf.segments().data {
            if seg.tuple_count == 0
                || (seg.compression != DuckDbCompression::Empty && !seg.stats.has_no_null)
            {
                continue;
            }
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            let access = match seg.compression {
                DuckDbCompression::Constant => ProbeAccess::Constant,
                DuckDbCompression::BitPacking | DuckDbCompression::Uncompressed => {
                    ProbeAccess::Direct
                }
                _ => ProbeAccess::Bulk,
            };
            let null_free = || {
                seg.stats.has_no_null
                    && !seg.stats.has_null
                    && leaf
                        .segments()
                        .validity
                        .iter()
                        .filter(|v| {
                            v.row_start < seg_end
                                && v.row_start.saturating_add(v.tuple_count) > seg.row_start
                        })
                        .all(|v| v.stats.has_no_null && !v.stats.has_null)
            };

            let strategy = parsed_keys.segment_probe(
                seg.tuple_count,
                probe_bounds(&seg.stats),
                access,
                order,
                null_free,
            );
            let rows = seg.row_start..seg_end;
            match strategy {
                SegmentProbe::Skip => continue,
                SegmentProbe::All => matched_runs.push(rows),
                SegmentProbe::Points | SegmentProbe::Decode => {
                    candidate_ranges.push(rows);
                    candidate_segs.push((seg, strategy));
                }
            }
        }

        if candidate_segs.is_empty() {
            return Ok(RowSet::from_ranges(matched_runs));
        }

        let candidate_rows = RowSet::from_ranges(candidate_ranges);
        let block_map = leaf.build_block_payload_map(&candidate_rows, bufs)?;
        let session = DuckDbSession::new();
        let mut ctx = session.create_execution_ctx();
        for (seg, strategy) in candidate_segs {
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            if strategy == SegmentProbe::Points {
                let mut point = |row| {
                    let decoded = DuckDbColumnDecoder::decode_column(
                        leaf.col_def(),
                        leaf.segments(),
                        &block_map,
                        &RowSet::from_range(row..row + 1),
                    )?;
                    peel_extension_storage(decoded, &mut ctx)?.execute_scalar(0, &mut ctx)
                };
                let range = seg.row_start..seg_end;
                let hits = match &parsed_keys {
                    ParsedProbeKeys::Signed(ks) => {
                        CompressedProbe::probe_sparse_ord(range, ks, order, &mut point)?
                    }
                    ParsedProbeKeys::Unsigned(ks) => {
                        CompressedProbe::probe_sparse_ord(range, ks, order, &mut point)?
                    }
                    _ => unreachable!(),
                };
                matched_runs.extend(hits);
                continue;
            }

            let seg_range = seg.row_start..seg_end;
            let seg_rs = RowSet::from_range(seg_range);
            let decoded = DuckDbColumnDecoder::decode_column(
                leaf.col_def(),
                leaf.segments(),
                &block_map,
                &seg_rs,
            )?;
            let storage_arr = peel_extension_storage(decoded, &mut ctx)?;
            let local_matches = parsed_keys.probe_decoded(storage_arr, order, &mut ctx)?;
            for r in local_matches {
                matched_runs.push((seg.row_start + r.start)..(seg.row_start + r.end));
            }
        }

        Ok(RowSet::from_ranges(matched_runs))
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    match dtype {
        _ if ParsedProbeKeys::supports(dtype) => Some(dtype),
        DType::Extension(ext) => match ext.storage_dtype() {
            st @ DType::Primitive(PType::I32 | PType::I64, _) => Some(st),
            _ => None,
        },
        _ => None,
    }
}

fn peel_extension_storage(
    arr: ArrayRef,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if matches!(arr.dtype(), DType::Extension(_)) {
        let ext = arr.execute::<ExtensionArray>(ctx)?;
        Ok(ext.storage_array().clone())
    } else {
        Ok(arr)
    }
}

fn probe_bounds(stats: &DuckDbStats) -> ProbeBounds {
    if !stats.min_is_exact || !stats.max_is_exact {
        return ProbeBounds::Unknown;
    }
    match (&stats.min_val, &stats.max_val) {
        (Some(DuckDbStatValue::I64(a)), Some(DuckDbStatValue::I64(b))) => {
            ProbeBounds::Signed(*a, *b)
        }
        (Some(DuckDbStatValue::U64(a)), Some(DuckDbStatValue::U64(b))) => {
            ProbeBounds::Unsigned(*a, *b)
        }
        _ => ProbeBounds::Unknown,
    }
}
