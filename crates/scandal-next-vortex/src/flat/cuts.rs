//! Read the encoding tree only. Frames count stored values, so a stream
//! with omitted nulls needs a rank map before its ends are row positions.
use prost::Message;
use scandal_next::plan::Cuts;
use vortex_array::dtype::{DType, PType};
use vortex_array::serde::SerializedArray;
use vortex_session::registry::ReadContext;

// The pinned plugins keep their counts private. Project just the fields
// used by ZstdData::frame_n_values and PcoData::decompress_values_typed.
#[derive(Message)]
struct Dictionary {
    #[prost(uint32, tag = "1")]
    values_len: u32,
    #[prost(int32, tag = "2")]
    codes_ptype: i32,
}

#[derive(Message)]
struct Frames {
    #[prost(message, repeated, tag = "2")]
    frames: Vec<Frame>,
}

#[derive(Message)]
struct Frame {
    #[prost(uint64, tag = "1")]
    bytes: u64,
    #[prost(uint64, tag = "2")]
    values: u64,
}

#[derive(Message)]
struct Chunks {
    #[prost(message, repeated, tag = "2")]
    chunks: Vec<Chunk>,
}

#[derive(Message)]
struct Chunk {
    #[prost(message, repeated, tag = "1")]
    pages: Vec<Page>,
}

#[derive(Message)]
struct Page {
    #[prost(uint32, tag = "1")]
    values: u32,
}

fn boundaries(rows: u64, counts: impl Iterator<Item = u64>) -> Cuts {
    let mut ends = Vec::new();
    let mut at = 0u64;
    for n in counts {
        if n == 0 || n > rows - at {
            return Cuts::Whole;
        }
        at += n;
        if at < rows {
            ends.push(at);
        }
    }
    if at == rows && !ends.is_empty() {
        Cuts::At(ends.into())
    } else {
        Cuts::Whole
    }
}

pub(super) fn tree(node: &SerializedArray, ctx: &ReadContext, dtype: &DType, rows: u64) -> Cuts {
    let Some(id) = ctx.resolve(node.encoding_id()) else {
        return Cuts::Whole;
    };
    let cuts = match id.as_str() {
        // Slices share the encoded table, but executing each gather
        // can decompress it again. Table frame ends are in entry
        // coordinates, so only the codes can contribute row ends.
        "vortex.dict" if node.nchildren() == 2 => {
            let Ok(meta) = Dictionary::decode(node.metadata()) else {
                return Cuts::Whole;
            };
            if tree(&node.child(1), ctx, dtype, u64::from(meta.values_len)) != Cuts::Anywhere {
                return Cuts::Whole;
            }
            let Ok(p) = PType::try_from(meta.codes_ptype) else {
                return Cuts::Whole;
            };
            return tree(
                &node.child(0),
                ctx,
                &DType::Primitive(p, dtype.nullability()),
                rows,
            );
        }
        "vortex.zstd" => {
            let Ok(meta) = Frames::decode(node.metadata()) else {
                return Cuts::Whole;
            };
            boundaries(
                rows,
                meta.frames.iter().map(|frame| match dtype {
                    // Legacy primitive frames can have a stale or zero count.
                    DType::Primitive(p, _) => frame.bytes / p.byte_width() as u64,
                    _ => frame.values,
                }),
            )
        }
        "vortex.pco" => {
            let Ok(meta) = Chunks::decode(node.metadata()) else {
                return Cuts::Whole;
            };
            boundaries(
                rows,
                meta.chunks
                    .iter()
                    .flat_map(|c| c.pages.iter().map(|p| u64::from(p.values))),
            )
        }
        // Buffer views, computed sequences and slices delegated to children.
        "vortex.null"
        | "vortex.constant"
        | "vortex.primitive"
        | "vortex.decimal"
        | "vortex.bool"
        | "vortex.bytebool"
        | "vortex.varbin"
        | "vortex.varbinview"
        | "vortex.fixed_size_binary"
        | "vortex.fixed_size_list"
        | "vortex.list"
        | "vortex.listview"
        | "vortex.ext"
        | "vortex.struct"
        | "vortex.masked"
        | "vortex.runend"
        | "vortex.sequence"
        | "vortex.zigzag"
        | "vortex.sparse"
        | "vortex.alp"
        | "vortex.alprd"
        | "vortex.fsst"
        | "vortex.datetimeparts"
        | "vortex.onpair"
        | "vortex.decimal_byte_parts"
        | "vortex.decimal_byte_parts.v2"
        | "fastlanes.bitpacked"
        | "fastlanes.bitpacked.v2"
        | "fastlanes.for"
        | "fastlanes.for.v2"
        | "fastlanes.delta"
        | "fastlanes.rle" => Cuts::Anywhere,
        // In particular ZstdBuffers reconstructs every inner buffer.
        _ => return Cuts::Whole,
    };
    for i in 0..node.nchildren() {
        if tree(&node.child(i), ctx, dtype, rows) != Cuts::Anywhere {
            return Cuts::Whole;
        }
    }
    cuts
}
