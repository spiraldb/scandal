//! Little-endian Arrow IPC files. Supply the schema dtype to Directory::plan
//! and one open cell per file. Only the scan requests bytes.
mod codec;
mod layout;

use std::collections::HashMap;
use std::sync::Arc;

use arrow_ipc::{Block, Endianness, Message, root_as_footer, root_as_message};
use arrow_schema::DataType;
use scandal_next::plan::{Cell, Children, Need, Plan, Span, Step};
use vortex_array::VortexSessionExecute;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use layout::Layout;

/// Read the trailer, then footer, then message headers. IPC puts row counts
/// in the headers, so dense batch boundaries require all record headers.
#[allow(deprecated)] // Arrow preserves dictionary IDs for IPC.
pub fn open(object: u32, size: u64, session: VortexSession) -> VortexResult<Cell<Arc<Plan>>> {
    vortex_ensure!(size >= 16, "short IPC file");
    let trailer = Span { object, offset: size - 10, len: 10 };
    Ok(Cell::new(vec![Need::Bytes(trailer)], move |inputs| {
        let end = inputs.bytes(0);
        vortex_ensure!(end.get(4..) == Some(b"ARROW1"), "bad IPC trailer");
        let (size_bytes, _) = end.split_first_chunk::<4>().ok_or_else(|| vortex_err!("short trailer"))?;
        let len = u32::from_le_bytes(*size_bytes);
        vortex_ensure!(len > 0 && u64::from(len) <= size - 16, "bad IPC footer length");
        let offset = trailer.offset - u64::from(len);
        if inputs.len() == 1 {
            return Ok(Step::More(vec![Need::Bytes(Span { object, offset, len })]));
        }
        let footer = root_as_footer(inputs.bytes(1)).map_err(|e| vortex_err!("{e}"))?;
        let dictionaries = footer.dictionaries().into_iter().flatten();
        let records = footer.recordBatches().into_iter().flatten();
        let blocks: Vec<_> = dictionaries.chain(records).collect();
        if inputs.len() == 2 && !blocks.is_empty() {
            let mut needs = Vec::with_capacity(blocks.len());
            for block in blocks {
                let start = block.offset();
                let meta = block.metaDataLength();
                vortex_ensure!(start >= 6 && meta > 4 && block.bodyLength() >= 0
                    && start as u128 + meta as u128 + block.bodyLength() as u128 <= offset as u128, "bad IPC block");
                needs.push(Need::Bytes(Span { object, offset: start as u64, len: meta as u32 }));
            }
            return Ok(Step::More(needs));
        }

        let schema = footer.schema().ok_or_else(|| vortex_err!("missing IPC schema"))?;
        vortex_ensure!(schema.endianness() == Endianness::Little && cfg!(target_endian = "little"), "unsupported byte order");
        let schema = arrow_ipc::convert::try_fb_to_schema(schema).map_err(|e| vortex_err!("{e}"))?;
        let dtype = session.arrow().from_arrow_schema(&schema)?;
        let mut ctx = session.create_execution_ctx();
        let mut dicts = HashMap::new();
        let mut groups = Vec::new();
        let mut ends = Vec::new();
        let mut rows = 0u64;
        let mut weight = len as usize;
        for (i, block) in blocks.into_iter().enumerate() {
            let header = message(block, inputs.bytes(i + 2))?;
            weight += block.metaDataLength() as usize;
            if i < footer.dictionaries().map_or(0, |d| d.len()) {
                let dict = header.header_as_dictionary_batch().ok_or_else(|| vortex_err!("expected dictionary"))?;
                let data = dict.data().ok_or_else(|| vortex_err!("missing dictionary data"))?;
                let field = schema.fields_with_dict_id(dict.id()).into_iter().next().ok_or_else(|| vortex_err!("unknown dictionary"))?;
                let DataType::Dictionary(_, ty) = field.data_type() else { return Err(vortex_err!("expected dictionary type")) };
                let base = dicts.get(&dict.id());
                vortex_ensure!(dict.isDelta() == base.is_some(), "invalid IPC dictionary delta");
                let values = Layout::new(data, block, object, &session, &mut ctx)?.dictionary(ty, base)?;
                dicts.insert(dict.id(), values);
            } else {
                let batch = header.header_as_record_batch().ok_or_else(|| vortex_err!("expected record batch"))?;
                let mut layout = Layout::new(batch, block, object, &session, &mut ctx)?;
                if batch.length() == 0 { continue }
                let fields = layout.fields(schema.fields(), &dicts)?;
                let n = batch.length() as u64;
                groups.push(Arc::new(Plan::structure(n, dtype.clone(), fields, None, None)));
                rows = rows.checked_add(n).ok_or_else(|| vortex_err!("IPC row count overflow"))?;
                ends.push(rows);
            }
        }
        let mut plan = Plan::concat(dtype, ends.into(), Children::resident(groups));
        for dict in dicts.values() {
            plan = plan.holding(&dict.values);
        }
        Ok(Step::Ready(Arc::new(plan), weight))
    }))
}

fn message<'a>(block: &Block, bytes: &'a [u8]) -> VortexResult<Message<'a>> {
    let bytes = bytes.strip_prefix(&[255; 4]).unwrap_or(bytes);
    let (len, data) = bytes.split_first_chunk::<4>().ok_or_else(|| vortex_err!("short IPC header"))?;
    let data = data.get(..u32::from_le_bytes(*len) as usize).ok_or_else(|| vortex_err!("bad IPC message size"))?;
    let message = root_as_message(data).map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(message.bodyLength() == block.bodyLength(), "IPC block size mismatch");
    Ok(message)
}
