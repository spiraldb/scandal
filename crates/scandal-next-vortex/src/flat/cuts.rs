//! A cheap slice requires every child to support it. Frame-compressed
//! encodings and unknown plugins require a whole page.
use scandal_next::plan::Cuts;
use vortex_array::serde::SerializedArray;
use vortex_session::registry::ReadContext;

pub(super) fn tree(node: &SerializedArray, ctx: &ReadContext) -> Cuts {
    let Some(id) = ctx.resolve(node.encoding_id()) else {
        return Cuts::Whole;
    };
    match id.as_str() {
        "vortex.dict" if node.nchildren() == 2 => {}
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
        | "fastlanes.rle" => {}
        // In particular ZstdBuffers reconstructs every inner buffer.
        _ => return Cuts::Whole,
    };
    for i in 0..node.nchildren() {
        if tree(&node.child(i), ctx) != Cuts::Anywhere {
            return Cuts::Whole;
        }
    }
    Cuts::Anywhere
}
