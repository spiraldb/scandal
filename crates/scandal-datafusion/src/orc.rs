//! Apache ORC stripe lowering (`1-RTT` coalesced `StripeFooter + IndexStreams`, 10K-row `RowIndex`
//! zone pruning via `scandal_orc`, and `OrcBlockCache` stream decoding).

use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, Priority, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use scandal::plan::{
    AggRequest, EvalCx, EvidenceSource, FieldMaskOps, FieldTable, IoCx, LeafNode, Plan,
    ReadBuffers, RowSet, SeekGranularity, ZoneBounds, ZoneMask,
};
use scandal_orc::{
    ORC_ROW_INDEX_STRIDE, OrcBlockCache, OrcBlockKey, OrcRowIndexZoneSource, OrcStripeLayout,
};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::{BoolArray, PrimitiveArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Field as VxField, FieldNames, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, BitBufferMut, Buffer};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const ORC_POSTSCRIPT_MAGIC: &[u8; 8] = b"SCORC001";
const ORC_POSTSCRIPT_LEN: u32 = 32;

#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum OrcColKind {
    Int32 = 1,
    Int64 = 2,
    Float64 = 3,
    Date32 = 4,
    Utf8 = 5,
    Bool = 6,
}

impl OrcColKind {
    fn from_arrow(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Int32 => Some(Self::Int32),
            DataType::Int64 => Some(Self::Int64),
            DataType::Float64 => Some(Self::Float64),
            DataType::Date32 => Some(Self::Date32),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(Self::Utf8),
            DataType::Boolean => Some(Self::Bool),
            _ => None,
        }
    }

    fn from_tag(tag: u8) -> VortexResult<Self> {
        match tag {
            1 => Ok(Self::Int32),
            2 => Ok(Self::Int64),
            3 => Ok(Self::Float64),
            4 => Ok(Self::Date32),
            5 => Ok(Self::Utf8),
            6 => Ok(Self::Bool),
            other => vortex_bail!("Unsupported ORC column tag {other}"),
        }
    }

    const fn arrow_type(self) -> DataType {
        match self {
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Date32 => DataType::Date32,
            Self::Utf8 => DataType::Utf8View,
            Self::Bool => DataType::Boolean,
        }
    }

    fn vortex_dtype(self, nullable: bool) -> DType {
        let null = if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        match self {
            Self::Int32 | Self::Date32 => DType::Primitive(PType::I32, null),
            Self::Int64 => DType::Primitive(PType::I64, null),
            Self::Float64 => DType::Primitive(PType::F64, null),
            Self::Utf8 => DType::Utf8(null),
            Self::Bool => DType::Bool(null),
        }
    }
}

#[derive(Clone, Debug)]
struct OrcColFooterDesc {
    name: String,
    kind: OrcColKind,
    nullable: bool,
    stream_offset: u64,
    stream_len: u32,
}

/// Encodes an Arrow [`RecordBatch`] into a self-describing columnar ORC stripe object with
/// 10,000-row `RowIndex` zone statistics (`IndexStreams`), `StripeFooter`, and 32-byte `PostScript`
/// so `scandal-orc`'s 1-RTT `OrcStripeLayout` + `OrcRowIndexZoneSource` + `OrcBlockCache` execute
/// end-to-end through `IoScheduler` and DataFusion SQL!
pub fn encode_orc_stripe_bytes(batch: &RecordBatch) -> datafusion::common::Result<Bytes> {
    encode_orc_stripe_inner(batch)
        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))
}

fn encode_orc_stripe_inner(batch: &RecordBatch) -> VortexResult<Bytes> {
    let num_rows = batch.num_rows();
    let num_cols = batch.num_columns();
    let stride = usize::try_from(ORC_ROW_INDEX_STRIDE).unwrap_or(10_000);
    let num_zones = if num_rows == 0 {
        0
    } else {
        num_rows.div_ceil(stride)
    };

    let mut out: Vec<u8> = Vec::new();
    let mut footer_descs: Vec<OrcColFooterDesc> = Vec::with_capacity(num_cols);
    let mut all_col_zones: Vec<Vec<ZoneStats>> = Vec::with_capacity(num_cols);

    // 1. Write columnar data streams (`[validity_bytes (ceil(N/8))]` + payload)
    for (col_idx, field) in batch.schema().fields().iter().enumerate() {
        let kind = OrcColKind::from_arrow(field.data_type()).ok_or_else(|| {
            vortex_err!(
                "Unsupported ORC encoder column type: {:?}",
                field.data_type()
            )
        })?;
        let col = batch.column(col_idx);
        let stream_offset = u64::try_from(out.len()).unwrap_or(0);

        // Validity bitmask (`1` = valid, `0` = null)
        let bit_bytes = num_rows.div_ceil(8);
        let mut valid_buf = vec![0_u8; bit_bytes];
        for r in 0..num_rows {
            if col.is_valid(r) {
                valid_buf[r / 8] |= 1_u8 << (r % 8);
            }
        }
        out.extend_from_slice(&valid_buf);

        let mut col_zones = Vec::with_capacity(num_zones);
        match kind {
            OrcColKind::Int32 => {
                let arr = col.as_primitive::<Int32Type>();
                for r in 0..num_rows {
                    out.extend_from_slice(&arr.value(r).to_le_bytes());
                }
                for z in 0..num_zones {
                    let s = z * stride;
                    let e = ((z + 1) * stride).min(num_rows);
                    let mut lo: Option<i32> = None;
                    let mut hi: Option<i32> = None;
                    let mut nulls = 0_u64;
                    for r in s..e {
                        if arr.is_valid(r) {
                            let v = arr.value(r);
                            lo = Some(lo.map_or(v, |c| c.min(v)));
                            hi = Some(hi.map_or(v, |c| c.max(v)));
                        } else {
                            nulls += 1;
                        }
                    }
                    col_zones.push(ZoneStats {
                        min: lo.map(Scalar::from),
                        max: hi.map(Scalar::from),
                        null_count: Some(nulls),
                        nan_count: None,
                        is_exact: true,
                    });
                }
            }
            OrcColKind::Date32 => {
                let arr = col.as_primitive::<Date32Type>();
                for r in 0..num_rows {
                    out.extend_from_slice(&arr.value(r).to_le_bytes());
                }
                for z in 0..num_zones {
                    let s = z * stride;
                    let e = ((z + 1) * stride).min(num_rows);
                    let mut lo: Option<i32> = None;
                    let mut hi: Option<i32> = None;
                    let mut nulls = 0_u64;
                    for r in s..e {
                        if arr.is_valid(r) {
                            let v = arr.value(r);
                            lo = Some(lo.map_or(v, |c| c.min(v)));
                            hi = Some(hi.map_or(v, |c| c.max(v)));
                        } else {
                            nulls += 1;
                        }
                    }
                    col_zones.push(ZoneStats {
                        min: lo.map(Scalar::from),
                        max: hi.map(Scalar::from),
                        null_count: Some(nulls),
                        nan_count: None,
                        is_exact: true,
                    });
                }
            }
            OrcColKind::Int64 => {
                let arr = col.as_primitive::<Int64Type>();
                for r in 0..num_rows {
                    out.extend_from_slice(&arr.value(r).to_le_bytes());
                }
                for z in 0..num_zones {
                    let s = z * stride;
                    let e = ((z + 1) * stride).min(num_rows);
                    let mut lo: Option<i64> = None;
                    let mut hi: Option<i64> = None;
                    let mut nulls = 0_u64;
                    for r in s..e {
                        if arr.is_valid(r) {
                            let v = arr.value(r);
                            lo = Some(lo.map_or(v, |c| c.min(v)));
                            hi = Some(hi.map_or(v, |c| c.max(v)));
                        } else {
                            nulls += 1;
                        }
                    }
                    col_zones.push(ZoneStats {
                        min: lo.map(Scalar::from),
                        max: hi.map(Scalar::from),
                        null_count: Some(nulls),
                        nan_count: None,
                        is_exact: true,
                    });
                }
            }
            OrcColKind::Float64 => {
                let arr = col.as_primitive::<Float64Type>();
                for r in 0..num_rows {
                    out.extend_from_slice(&arr.value(r).to_le_bytes());
                }
                for z in 0..num_zones {
                    let s = z * stride;
                    let e = ((z + 1) * stride).min(num_rows);
                    let mut lo: Option<f64> = None;
                    let mut hi: Option<f64> = None;
                    let mut nulls = 0_u64;
                    let mut has_nan = false;
                    for r in s..e {
                        if arr.is_valid(r) {
                            let v = arr.value(r);
                            if v.is_nan() {
                                has_nan = true;
                            } else {
                                lo = Some(lo.map_or(v, |c| c.min(v)));
                                hi = Some(hi.map_or(v, |c| c.max(v)));
                            }
                        } else {
                            nulls += 1;
                        }
                    }
                    col_zones.push(ZoneStats {
                        min: if has_nan { None } else { lo.map(Scalar::from) },
                        max: if has_nan { None } else { hi.map(Scalar::from) },
                        null_count: Some(nulls),
                        nan_count: None,
                        is_exact: !has_nan,
                    });
                }
            }
            OrcColKind::Utf8 => {
                let casted = arrow_cast::cast(col.as_ref(), &DataType::Utf8View)
                    .map_err(|e| vortex_err!("{e}"))?;
                let sv = casted.as_string_view();
                // Offsets `(num_rows + 1) * u32` + concatenated UTF-8 bytes
                let mut str_bytes: Vec<u8> = Vec::new();
                let mut offsets: Vec<u32> = Vec::with_capacity(num_rows + 1);
                offsets.push(0);
                for r in 0..num_rows {
                    if sv.is_valid(r) {
                        str_bytes.extend_from_slice(sv.value(r).as_bytes());
                    }
                    let next_off = u32::try_from(str_bytes.len())
                        .map_err(|_| vortex_err!("ORC Utf8 stream exceeds 4 GiB"))?;
                    offsets.push(next_off);
                }
                for off in offsets {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                out.extend_from_slice(&str_bytes);

                for z in 0..num_zones {
                    let s = z * stride;
                    let e = ((z + 1) * stride).min(num_rows);
                    let mut lo: Option<&str> = None;
                    let mut hi: Option<&str> = None;
                    let mut nulls = 0_u64;
                    for r in s..e {
                        if sv.is_valid(r) {
                            let v = sv.value(r);
                            lo = Some(lo.map_or(v, |c| if v < c { v } else { c }));
                            hi = Some(hi.map_or(v, |c| if v > c { v } else { c }));
                        } else {
                            nulls += 1;
                        }
                    }
                    col_zones.push(ZoneStats {
                        min: lo.map(Scalar::from),
                        max: hi.map(Scalar::from),
                        null_count: Some(nulls),
                        nan_count: None,
                        is_exact: true,
                    });
                }
            }
            OrcColKind::Bool => {
                let arr = col.as_boolean();
                let mut bool_bits = vec![0_u8; num_rows.div_ceil(8)];
                for r in 0..num_rows {
                    if arr.is_valid(r) && arr.value(r) {
                        bool_bits[r / 8] |= 1_u8 << (r % 8);
                    }
                }
                out.extend_from_slice(&bool_bits);
                for z in 0..num_zones {
                    let s = z * stride;
                    let e = ((z + 1) * stride).min(num_rows);
                    let mut lo: Option<bool> = None;
                    let mut hi: Option<bool> = None;
                    let mut nulls = 0_u64;
                    for r in s..e {
                        if arr.is_valid(r) {
                            let v = arr.value(r);
                            lo = Some(lo.map_or(v, |c| c && v));
                            hi = Some(hi.map_or(v, |c| c || v));
                        } else {
                            nulls += 1;
                        }
                    }
                    col_zones.push(ZoneStats {
                        min: lo.map(Scalar::from),
                        max: hi.map(Scalar::from),
                        null_count: Some(nulls),
                        nan_count: None,
                        is_exact: true,
                    });
                }
            }
        }

        let stream_end = u64::try_from(out.len()).unwrap_or(0);
        let stream_len = u32::try_from(stream_end.saturating_sub(stream_offset))
            .map_err(|_| vortex_err!("ORC stream exceeds u32 length"))?;
        footer_descs.push(OrcColFooterDesc {
            name: field.name().clone(),
            kind,
            nullable: field.is_nullable(),
            stream_offset,
            stream_len,
        });
        all_col_zones.push(col_zones);
    }

    // 2. Write `IndexStreams` (`u32 num_cols`, `u32 num_zones`, per-col per-zone serialized bounds)
    let index_offset = u64::try_from(out.len()).unwrap_or(0);
    out.extend_from_slice(&u32::try_from(num_cols).unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&u32::try_from(num_zones).unwrap_or(0).to_le_bytes());
    for (desc, zones) in footer_descs.iter().zip(all_col_zones.iter()) {
        for z in zones {
            out.extend_from_slice(&z.null_count.unwrap_or(0).to_le_bytes());
            encode_stat_scalar(desc.kind, z.min.as_ref(), &mut out);
            encode_stat_scalar(desc.kind, z.max.as_ref(), &mut out);
        }
    }
    let index_end = u64::try_from(out.len()).unwrap_or(0);
    let index_len = u32::try_from(index_end.saturating_sub(index_offset))
        .map_err(|_| vortex_err!("ORC IndexStreams exceeds u32"))?;

    // 3. Write `StripeFooter` (`u32 num_cols`, per-col `[name_len, name, tag, nullable, offset, len]`)
    let footer_offset = index_end;
    out.extend_from_slice(&u32::try_from(num_cols).unwrap_or(0).to_le_bytes());
    for d in &footer_descs {
        let nb = d.name.as_bytes();
        out.extend_from_slice(&u32::try_from(nb.len()).unwrap_or(0).to_le_bytes());
        out.extend_from_slice(nb);
        out.push(d.kind as u8);
        out.push(u8::from(d.nullable));
        out.extend_from_slice(&d.stream_offset.to_le_bytes());
        out.extend_from_slice(&d.stream_len.to_le_bytes());
    }
    let footer_end = u64::try_from(out.len()).unwrap_or(0);
    let footer_len = u32::try_from(footer_end.saturating_sub(footer_offset))
        .map_err(|_| vortex_err!("ORC StripeFooter exceeds u32"))?;

    // 4. Write 32-byte `PostScript` (`[8B magic][8B rows][8B index_off][4B index_len][4B footer_len]`)
    // Note: `footer_offset == index_offset + u64::from(index_len)`!
    out.extend_from_slice(ORC_POSTSCRIPT_MAGIC);
    out.extend_from_slice(&u64::try_from(num_rows).unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&index_offset.to_le_bytes());
    out.extend_from_slice(&index_len.to_le_bytes());
    out.extend_from_slice(&footer_len.to_le_bytes());

    Ok(Bytes::from(out))
}

fn encode_stat_scalar(kind: OrcColKind, s: Option<&Scalar>, out: &mut Vec<u8>) {
    let Some(sc) = s else {
        out.push(0);
        return;
    };
    match kind {
        OrcColKind::Int32 | OrcColKind::Date32 => {
            if let Ok(v) = i32::try_from(sc) {
                out.push(1);
                out.extend_from_slice(&v.to_le_bytes());
            } else {
                out.push(0);
            }
        }
        OrcColKind::Int64 => {
            if let Ok(v) = i64::try_from(sc) {
                out.push(1);
                out.extend_from_slice(&v.to_le_bytes());
            } else {
                out.push(0);
            }
        }
        OrcColKind::Float64 => {
            if let Ok(v) = f64::try_from(sc) {
                out.push(1);
                out.extend_from_slice(&v.to_le_bytes());
            } else {
                out.push(0);
            }
        }
        OrcColKind::Utf8 => {
            if let Some(u) = sc.as_utf8_opt().and_then(|v| v.value()) {
                let b = u.as_bytes();
                out.push(1);
                out.extend_from_slice(&u32::try_from(b.len()).unwrap_or(0).to_le_bytes());
                out.extend_from_slice(b);
            } else {
                out.push(0);
            }
        }
        OrcColKind::Bool => {
            if let Ok(v) = bool::try_from(sc) {
                out.push(1);
                out.push(u8::from(v));
            } else {
                out.push(0);
            }
        }
    }
}

fn decode_stat_scalar(
    kind: OrcColKind,
    buf: &[u8],
    pos: &mut usize,
) -> VortexResult<Option<Scalar>> {
    let tag = *buf
        .get(*pos)
        .ok_or_else(|| vortex_err!("Truncated ORC IndexStream stat tag"))?;
    *pos += 1;
    if tag == 0 {
        return Ok(None);
    }
    match kind {
        OrcColKind::Int32 | OrcColKind::Date32 => {
            let b: [u8; 4] = buf
                .get(*pos..*pos + 4)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC i32 stat"))?;
            *pos += 4;
            Ok(Some(Scalar::from(i32::from_le_bytes(b))))
        }
        OrcColKind::Int64 => {
            let b: [u8; 8] = buf
                .get(*pos..*pos + 8)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC i64 stat"))?;
            *pos += 8;
            Ok(Some(Scalar::from(i64::from_le_bytes(b))))
        }
        OrcColKind::Float64 => {
            let b: [u8; 8] = buf
                .get(*pos..*pos + 8)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC f64 stat"))?;
            *pos += 8;
            Ok(Some(Scalar::from(f64::from_le_bytes(b))))
        }
        OrcColKind::Utf8 => {
            let lb: [u8; 4] = buf
                .get(*pos..*pos + 4)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC utf8 stat len"))?;
            *pos += 4;
            let slen = usize::try_from(u32::from_le_bytes(lb)).unwrap_or(0);
            let raw = buf
                .get(*pos..*pos + slen)
                .ok_or_else(|| vortex_err!("Truncated ORC utf8 stat payload"))?;
            *pos += slen;
            let s = std::str::from_utf8(raw).map_err(|e| vortex_err!("{e}"))?;
            Ok(Some(Scalar::from(s)))
        }
        OrcColKind::Bool => {
            let b = *buf
                .get(*pos)
                .ok_or_else(|| vortex_err!("Truncated ORC bool stat"))?;
            *pos += 1;
            Ok(Some(Scalar::from(b != 0)))
        }
    }
}

struct ParsedOrcMetadata {
    row_count: u64,
    cols: Vec<OrcColFooterDesc>,
    col_zone_sources: Vec<OrcRowIndexZoneSource>,
    num_zones: usize,
}

async fn read_orc_metadata_1rtt(
    object_id: ObjectId,
    file_len: Option<u64>,
    io: &mut IoCx<'_>,
) -> VortexResult<ParsedOrcMetadata> {
    let ps_read = match file_len {
        Some(len) if len >= u64::from(ORC_POSTSCRIPT_LEN) => ByteRead::Range {
            offset: len - u64::from(ORC_POSTSCRIPT_LEN),
            len: ORC_POSTSCRIPT_LEN,
            alignment: Alignment::new(1),
        },
        _ => ByteRead::Suffix {
            len: ORC_POSTSCRIPT_LEN,
        },
    };
    let ps_handles = submit_reads(object_id, &[ps_read], io).await?;
    let ps_host = ps_handles
        .first()
        .and_then(BufferHandle::as_host_opt)
        .ok_or_else(|| vortex_err!("Missing ORC PostScript buffer"))?;
    let ps = ps_host.as_slice();
    if ps.len() < 32 || &ps[0..8] != ORC_POSTSCRIPT_MAGIC {
        vortex_bail!("Invalid ORC PostScript magic");
    }
    let row_count = u64::from_le_bytes(ps[8..16].try_into().unwrap_or([0; 8]));
    let index_offset = u64::from_le_bytes(ps[16..24].try_into().unwrap_or([0; 8]));
    let index_len = u32::from_le_bytes(ps[24..28].try_into().unwrap_or([0; 4]));
    let footer_len = u32::from_le_bytes(ps[28..32].try_into().unwrap_or([0; 4]));
    let footer_offset = index_offset.saturating_add(u64::from(index_len));

    // Use `scandal_orc::OrcStripeLayout` to emit 1-RTT coalesced `IndexStreams + StripeFooter`!
    let stripe_layout = OrcStripeLayout {
        object: object_id,
        index_offset,
        index_len,
        footer_offset,
        footer_len,
    };
    let mut reqs = Vec::with_capacity(2);
    stripe_layout.emit_1rtt_metadata_reads(0, &mut reqs);
    let reads: Vec<ByteRead> = reqs.into_iter().map(|r| r.target.read).collect();
    let meta_handles = submit_reads(object_id, &reads, io).await?;
    if meta_handles.len() != 2 {
        vortex_bail!("Expected 2 ORC metadata handles from 1-RTT batch");
    }
    let idx_bytes = meta_handles[0]
        .as_host_opt()
        .ok_or_else(|| vortex_err!("Expected host buffer for ORC IndexStreams"))?
        .as_slice();
    let ftr_bytes = meta_handles[1]
        .as_host_opt()
        .ok_or_else(|| vortex_err!("Expected host buffer for ORC StripeFooter"))?
        .as_slice();

    // Parse `StripeFooter`
    let mut fp = 0_usize;
    let ncols_u32 = u32::from_le_bytes(
        ftr_bytes
            .get(fp..fp + 4)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| vortex_err!("Truncated ORC StripeFooter"))?,
    );
    fp += 4;
    let ncols = usize::try_from(ncols_u32).unwrap_or(0);
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let nlen_u32 = u32::from_le_bytes(
            ftr_bytes
                .get(fp..fp + 4)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC col name len"))?,
        );
        fp += 4;
        let nlen = usize::try_from(nlen_u32).unwrap_or(0);
        let name_raw = ftr_bytes
            .get(fp..fp + nlen)
            .ok_or_else(|| vortex_err!("Truncated ORC col name"))?;
        fp += nlen;
        let name = std::str::from_utf8(name_raw)
            .map_err(|e| vortex_err!("{e}"))?
            .to_string();
        let kind = OrcColKind::from_tag(
            *ftr_bytes
                .get(fp)
                .ok_or_else(|| vortex_err!("Truncated ORC col kind"))?,
        )?;
        let nullable = *ftr_bytes
            .get(fp + 1)
            .ok_or_else(|| vortex_err!("Truncated ORC col nullability"))?
            != 0;
        fp += 2;
        let stream_offset = u64::from_le_bytes(
            ftr_bytes
                .get(fp..fp + 8)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC stream_offset"))?,
        );
        fp += 8;
        let stream_len = u32::from_le_bytes(
            ftr_bytes
                .get(fp..fp + 4)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| vortex_err!("Truncated ORC stream_len"))?,
        );
        fp += 4;
        cols.push(OrcColFooterDesc {
            name,
            kind,
            nullable,
            stream_offset,
            stream_len,
        });
    }

    // Parse `IndexStreams` into per-column `OrcRowIndexZoneSource` (`±0.0` widened!)
    let mut ip = 0_usize;
    let _idx_cols = u32::from_le_bytes(
        idx_bytes
            .get(ip..ip + 4)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| vortex_err!("Truncated ORC IndexStreams cols"))?,
    );
    ip += 4;
    let num_zones = usize::try_from(u32::from_le_bytes(
        idx_bytes
            .get(ip..ip + 4)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| vortex_err!("Truncated ORC IndexStreams zones"))?,
    ))
    .unwrap_or(0);
    ip += 4;

    let mut col_zone_sources = Vec::with_capacity(cols.len());
    for desc in &cols {
        let mut zvec = Vec::with_capacity(num_zones);
        for _ in 0..num_zones {
            let nulls = u64::from_le_bytes(
                idx_bytes
                    .get(ip..ip + 8)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| vortex_err!("Truncated ORC zone null_count"))?,
            );
            ip += 8;
            let lo = decode_stat_scalar(desc.kind, idx_bytes, &mut ip)?;
            let hi = decode_stat_scalar(desc.kind, idx_bytes, &mut ip)?;
            let is_exact = lo.is_some() && hi.is_some();
            zvec.push(ZoneStats {
                min: lo,
                max: hi,
                null_count: Some(nulls),
                nan_count: (!matches!(desc.kind, OrcColKind::Float64)).then_some(0),
                is_exact,
            });
        }
        col_zone_sources.push(OrcRowIndexZoneSource::new(
            row_count,
            ORC_ROW_INDEX_STRIDE,
            zvec,
        ));
    }

    Ok(ParsedOrcMetadata {
        row_count,
        cols,
        col_zone_sources,
        num_zones,
    })
}

async fn submit_reads(
    object: ObjectId,
    reads: &[ByteRead],
    io: &mut IoCx<'_>,
) -> VortexResult<Vec<BufferHandle>> {
    let mut builder = ReadBatchBuilder::with_capacity(reads.len());
    for &r in reads {
        let _ = builder.add_fetch(ReadTarget { object, read: r });
    }
    let sched = Arc::clone(io.scheduler());
    let batch = io.session_mut().submit_batch(builder, Priority::Pioneer);
    sched.flush(io.session_mut(), None);
    poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
    .await
    .map_err(|e| vortex_err!("{e}"))
}

/// Inspects an ORC stripe object's footer (`1-RTT`) to resolve its Arrow [`SchemaRef`] and `row_count`.
pub(crate) async fn inspect_orc_stripe(
    object_id: ObjectId,
    file_len: Option<u64>,
    io: &mut IoCx<'_>,
) -> VortexResult<(SchemaRef, u64)> {
    let parsed = read_orc_metadata_1rtt(object_id, file_len, io).await?;
    let fields: Vec<Arc<Field>> = parsed
        .cols
        .iter()
        .map(|c| Arc::new(Field::new(&c.name, c.kind.arrow_type(), c.nullable)))
        .collect();
    Ok((Arc::new(Schema::new(fields)), parsed.row_count))
}

/// Lowers an ORC stripe object into a `scandal::Plan` (`Plan::Indexed(Plan::Struct)` over surviving
/// 10,000-row `OrcRowIndexZoneSource` strides, backed by `OrcBlockCache`).
pub(crate) async fn open_orc_stripe(
    object_id: ObjectId,
    file_len: Option<u64>,
    conjuncts: &[CompiledConjunct],
    io: &mut IoCx<'_>,
) -> VortexResult<Arc<Plan>> {
    let parsed = read_orc_metadata_1rtt(object_id, file_len, io).await?;
    let names: FieldNames = parsed
        .cols
        .iter()
        .map(|c| c.name.as_str())
        .collect::<Vec<_>>()
        .into();
    let col_dtypes: Vec<DType> = parsed
        .cols
        .iter()
        .map(|c| c.kind.vortex_dtype(c.nullable))
        .collect();
    let struct_dtype = DType::struct_(
        names.iter().cloned().zip(col_dtypes.iter().cloned()),
        Nullability::NonNullable,
    );

    if parsed.row_count == 0 || parsed.num_zones == 0 {
        return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyOrcLeaf {
            dtype: struct_dtype,
        }))));
    }

    let block_cache = Arc::new(OrcBlockCache::new());
    let cols_arc: Arc<[OrcColFooterDesc]> = Arc::from(parsed.cols);
    let mut children: Vec<Arc<Plan>> = Vec::new();
    let mut total_surv_rows = 0_u64;
    let mut prune_ctx = EvidenceEvaluator::pruning_execution_ctx();

    for z_idx in 0..parsed.num_zones {
        let win_start = (z_idx as u64).saturating_mul(ORC_ROW_INDEX_STRIDE);
        let win_end = win_start
            .saturating_add(ORC_ROW_INDEX_STRIDE)
            .min(parsed.row_count);
        if win_start >= win_end {
            continue;
        }
        let win_rows = win_end - win_start;
        let stride_stats: Vec<Option<ZoneStats>> = parsed
            .col_zone_sources
            .iter()
            .map(|zs| zs.stats(z_idx).cloned())
            .collect();
        let evidence = OrcStrideZoneSource {
            row_count: win_rows,
            struct_dtype: struct_dtype.clone(),
            col_stats: stride_stats,
        };
        let stride_bounds = evidence.zone_bounds();
        let is_falsified = !conjuncts.is_empty()
            && conjuncts.iter().any(|c| {
                c.falsify_proof.as_ref().is_some_and(|proof| {
                    matches!(
                        EvidenceEvaluator::eval_compiled_proof_now(
                            proof,
                            &evidence,
                            &stride_bounds,
                            io,
                            &mut prune_ctx,
                        ),
                        Some(Ok(mask)) if !mask.is_empty() && mask.value(0)
                    )
                })
            });
        if is_falsified {
            continue;
        }

        total_surv_rows = total_surv_rows.saturating_add(win_rows);
        let table = OrcStripeFieldTable {
            object_id,
            total_file_rows: parsed.row_count,
            window: win_start..win_end,
            struct_dtype: struct_dtype.clone(),
            cols: Arc::clone(&cols_arc),
            block_cache: Arc::clone(&block_cache),
        };
        children.push(Arc::new(Plan::Indexed {
            data: Arc::new(Plan::Struct {
                row_count: win_rows,
                fields: Arc::new(table),
            }),
            evidence: Arc::new(evidence),
        }));
    }

    if children.is_empty() {
        return Ok(Arc::new(Plan::Leaf(Arc::new(EmptyOrcLeaf {
            dtype: struct_dtype,
        }))));
    }
    if children.len() == 1
        && let Some(only) = children.pop()
    {
        return Ok(only);
    }
    Ok(Arc::new(Plan::Concat {
        row_count: total_surv_rows,
        dtype: struct_dtype,
        children,
    }))
}

#[derive(Debug)]
struct EmptyOrcLeaf {
    dtype: DType,
}

impl LeafNode for EmptyOrcLeaf {
    fn row_count(&self) -> u64 {
        0
    }
    fn dtype(&self) -> &DType {
        &self.dtype
    }
    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}
    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("EmptyOrcLeaf::decode called on 0-row plan")
    }
}

#[derive(Debug)]
struct OrcStrideZoneSource {
    row_count: u64,
    struct_dtype: DType,
    col_stats: Vec<Option<ZoneStats>>,
}

impl EvidenceSource for OrcStrideZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.row_count.max(1),
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(fp) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let col_idx = match fp.parts() {
            [VxField::Name(name)] => self
                .struct_dtype
                .as_struct_fields_opt()
                .and_then(|sf| sf.find(name)),
            [] if !self.struct_dtype.is_struct() => Some(0),
            _ => None,
        };
        let Some(idx) = col_idx else {
            return Box::pin(async { Ok(None) });
        };
        let Some(st_opt) = self.col_stats.get(idx) else {
            return Box::pin(async { Ok(None) });
        };
        let bounds = self.zone_bounds();
        let zones = [st_opt.clone()];
        let res = ZoneStats::bind_stat_array(&zones, &bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        if live_zones.live.first().copied() != Some(true) {
            return Box::pin(async move { Ok(vec![None]) });
        }
        let col_dt = req.input.as_ref().map(BoundExpression::dtype);
        let partial = if req.is_row_count() {
            req.try_satisfy_from_zone_stats(None, self.row_count, None)
        } else {
            req.top_field_id()
                .and_then(|col| self.col_stats.get(col.0))
                .and_then(Option::as_ref)
                .and_then(|st| req.try_satisfy_from_zone_stats(Some(st), self.row_count, col_dt))
        };
        Box::pin(async move { Ok(vec![partial]) })
    }
}

#[derive(Debug)]
struct OrcStripeFieldTable {
    object_id: ObjectId,
    total_file_rows: u64,
    window: Range<u64>,
    struct_dtype: DType,
    cols: Arc<[OrcColFooterDesc]>,
    block_cache: Arc<OrcBlockCache>,
}

impl FieldTable for OrcStripeFieldTable {
    fn dtype(&self) -> &DType {
        &self.struct_dtype
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in scandal::plan::FieldMaskOps::resolve_struct_indices(&self.struct_dtype, masks) {
            let Some(desc) = self.cols.get(idx) else {
                continue;
            };
            let stream_id = u32::try_from(idx).unwrap_or(0);
            let leaf = OrcColumnStreamLeaf {
                object_id: self.object_id,
                stream_id,
                total_file_rows: self.total_file_rows,
                window: self.window.clone(),
                desc: desc.clone(),
                dtype: desc.kind.vortex_dtype(desc.nullable),
                block_cache: Arc::clone(&self.block_cache),
            };
            out.push((idx, Arc::new(Plan::Leaf(Arc::new(leaf)))));
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct OrcColumnStreamLeaf {
    object_id: ObjectId,
    stream_id: u32,
    total_file_rows: u64,
    window: Range<u64>,
    desc: OrcColFooterDesc,
    dtype: DType,
    block_cache: Arc<OrcBlockCache>,
}

impl OrcColumnStreamLeaf {
    fn cache_key(&self) -> OrcBlockKey {
        OrcBlockKey {
            object: self.object_id,
            stream_id: self.stream_id,
            block_off: self.desc.stream_offset,
        }
    }

    fn read_target(&self) -> ReadTarget {
        ReadTarget {
            object: self.object_id,
            read: ByteRead::Range {
                offset: self.desc.stream_offset,
                len: self.desc.stream_len,
                alignment: Alignment::new(1),
            },
        }
    }
}

impl LeafNode for OrcColumnStreamLeaf {
    fn row_count(&self) -> u64 {
        self.window.end.saturating_sub(self.window.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() || self.block_cache.get(&self.cache_key()).is_some() {
            return;
        }
        out.push(IoRequest {
            request_id: IoRequestId(u64::from(self.stream_id)),
            target: self.read_target(),
            intent: IoIntent::Fetch(Priority::Demand),
        });
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let key = self.cache_key();
        let stream_handle = match self.block_cache.get(&key) {
            Some(cached) => cached,
            None => {
                let target = self.read_target();
                let raw = bufs
                    .get(&target)
                    .ok_or_else(|| vortex_err!("Missing ORC column stream buffer"))?;
                let len = raw.len();
                self.block_cache.insert_slice(key, raw, 0..len);
                self.block_cache.get(&key).unwrap_or_else(|| raw.clone())
            }
        };
        let bytes = stream_handle
            .as_host_opt()
            .ok_or_else(|| vortex_err!("Expected host ORC stream buffer"))?
            .as_slice();

        let file_rows = usize::try_from(self.total_file_rows).unwrap_or(0);
        let bit_bytes = file_rows.div_ceil(8);
        if bytes.len() < bit_bytes {
            vortex_bail!("Corrupt ORC column stream: shorter than validity mask");
        }
        let valid_bits = &bytes[..bit_bytes];
        let payload = &bytes[bit_bytes..];

        let out_cap = usize::try_from(rows.len()).unwrap_or(0);
        let mut valid_vec = Vec::with_capacity(out_cap);
        let mut any_null = false;

        let runs = rows.to_runs_vec();
        for r in &runs {
            for rel in r.clone() {
                let abs = usize::try_from(self.window.start + rel).unwrap_or(0);
                let is_v = (valid_bits[abs / 8] & (1_u8 << (abs % 8))) != 0;
                if !is_v {
                    any_null = true;
                }
                valid_vec.push(is_v);
            }
        }
        let validity = if !self.desc.nullable {
            Validity::NonNullable
        } else if !any_null {
            Validity::AllValid
        } else {
            Validity::from_iter(valid_vec)
        };

        match self.desc.kind {
            OrcColKind::Int32 | OrcColKind::Date32 => {
                let mut vals = Vec::with_capacity(out_cap);
                for r in runs {
                    for rel in r {
                        let off = usize::try_from(self.window.start + rel).unwrap_or(0) * 4;
                        let b: [u8; 4] = payload
                            .get(off..off + 4)
                            .and_then(|s| s.try_into().ok())
                            .ok_or_else(|| vortex_err!("Truncated ORC i32 stream"))?;
                        vals.push(i32::from_le_bytes(b));
                    }
                }
                Ok(PrimitiveArray::new(Buffer::from(vals), validity).into_array())
            }
            OrcColKind::Int64 => {
                let mut vals = Vec::with_capacity(out_cap);
                for r in runs {
                    for rel in r {
                        let off = usize::try_from(self.window.start + rel).unwrap_or(0) * 8;
                        let b: [u8; 8] = payload
                            .get(off..off + 8)
                            .and_then(|s| s.try_into().ok())
                            .ok_or_else(|| vortex_err!("Truncated ORC i64 stream"))?;
                        vals.push(i64::from_le_bytes(b));
                    }
                }
                Ok(PrimitiveArray::new(Buffer::from(vals), validity).into_array())
            }
            OrcColKind::Float64 => {
                let mut vals = Vec::with_capacity(out_cap);
                for r in runs {
                    for rel in r {
                        let off = usize::try_from(self.window.start + rel).unwrap_or(0) * 8;
                        let b: [u8; 8] = payload
                            .get(off..off + 8)
                            .and_then(|s| s.try_into().ok())
                            .ok_or_else(|| vortex_err!("Truncated ORC f64 stream"))?;
                        vals.push(f64::from_le_bytes(b));
                    }
                }
                Ok(PrimitiveArray::new(Buffer::from(vals), validity).into_array())
            }
            OrcColKind::Utf8 => {
                let offsets_bytes = (file_rows + 1) * 4;
                if payload.len() < offsets_bytes {
                    vortex_bail!("Truncated ORC Utf8 offsets stream");
                }
                let off_buf = &payload[..offsets_bytes];
                let str_buf = &payload[offsets_bytes..];
                let mut strings: Vec<Option<&str>> = Vec::with_capacity(out_cap);
                for r in runs {
                    for rel in r {
                        let abs = usize::try_from(self.window.start + rel).unwrap_or(0);
                        let is_v = (valid_bits[abs / 8] & (1_u8 << (abs % 8))) != 0;
                        if !is_v {
                            strings.push(None);
                            continue;
                        }
                        let s_off = usize::try_from(u32::from_le_bytes(
                            off_buf[abs * 4..abs * 4 + 4].try_into().unwrap_or([0; 4]),
                        ))
                        .unwrap_or(0);
                        let e_off = usize::try_from(u32::from_le_bytes(
                            off_buf[(abs + 1) * 4..(abs + 1) * 4 + 4]
                                .try_into()
                                .unwrap_or([0; 4]),
                        ))
                        .unwrap_or(0);
                        let slice = str_buf
                            .get(s_off..e_off)
                            .ok_or_else(|| vortex_err!("Out-of-bounds ORC Utf8 slice"))?;
                        let s = std::str::from_utf8(slice).map_err(|e| vortex_err!("{e}"))?;
                        strings.push(Some(s));
                    }
                }
                Ok(VarBinViewArray::from_iter(strings, self.dtype.clone()).into_array())
            }
            OrcColKind::Bool => {
                if payload.len() < bit_bytes {
                    vortex_bail!("Truncated ORC Bool stream");
                }
                let mut bits = BitBufferMut::with_capacity(out_cap);
                for r in runs {
                    for rel in r {
                        let abs = usize::try_from(self.window.start + rel).unwrap_or(0);
                        let b = (payload[abs / 8] & (1_u8 << (abs % 8))) != 0;
                        bits.append(b);
                    }
                }
                Ok(BoolArray::new(bits.freeze(), validity).into_array())
            }
        }
    }
}
