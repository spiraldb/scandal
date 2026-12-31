//! Little-endian Arrow IPC files. Record headers give dense row boundaries.
//! Dictionary headers are shared dependencies of dictionary values only.
mod codec;
mod layout;

use hashbrown::HashMap;
use std::borrow::Cow;
use std::sync::Arc;
use vortex_error::VortexExpect;

use arrow_ipc::{
    Block, Endianness, convert::MessageBuffer, reader::read_footer_length, root_as_footer,
};
use arrow_schema::{DataType, Field};
use scandal::format::FileFormat;
use scandal::plan::{Cell, ColumnPlan, Plan, Span, Step};
use vortex_array::dtype::{DType, Nullability};
use vortex_array::{IntoArray, arrays::ChunkedArray};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use codec::Column;
use layout::{Batch, Dictionaries, Layout, Position};

#[derive(Debug, Clone, Copy)]
pub struct Arrow;

impl FileFormat for Arrow {
    fn name(&self) -> &str {
        "arrow"
    }
    fn extensions(&self) -> &[&str] {
        &["arrow", "ipc", "feather"]
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        open_tail(tail, session)
    }
    fn dense(&self) -> bool {
        true
    }
}

pub fn open(object: u32, size: u64, session: VortexSession) -> VortexResult<Cell<Arc<Plan>>> {
    vortex_ensure!(size >= 16, "short IPC file");
    Ok(open_tail(
        Span {
            object,
            offset: size - 10,
            len: 10,
        },
        &session,
    ))
}

#[allow(deprecated)] // IPC dictionary IDs are part of the file schema.
pub fn open_tail(tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
    let object = tail.object;
    let size = tail.offset + u64::from(tail.len);
    let session = session.clone();
    Cell::read((tail, Vec::<Span>::new()), move |(end, mut inputs)| {
        vortex_ensure!(size >= 16, "short IPC file");
        let (_, trailer) = end
            .split_last_chunk::<10>()
            .ok_or_else(|| vortex_err!("short IPC trailer"))?;
        let len = u32::try_from(read_footer_length(*trailer)?)?;
        vortex_ensure!(
            len > 0 && u64::from(len) <= size - 16,
            "bad IPC footer length"
        );
        // Both the footer and a record header can straddle the suffix.
        // Ask for their uncovered prefixes in declaration order.
        let mut missing = Vec::new();
        let mut read = |span: Span| {
            let len = u32::try_from(tail.offset.saturating_sub(span.offset))
                .map_or(span.len, |prefix| prefix.min(span.len));
            if len == 0 {
                let start =
                    usize::try_from(span.offset - tail.offset).vortex_expect("within the suffix");
                return Some(Cow::Borrowed(&end[start..start + span.len as usize]));
            }
            let Some(prefix) = inputs.next() else {
                missing.push(Span { len, ..span });
                return None;
            };
            Some(if len == span.len {
                Cow::Borrowed(prefix.as_slice())
            } else {
                Cow::Owned([prefix.as_slice(), &end[..(span.len - len) as usize]].concat())
            })
        };
        let offset = size - 10 - u64::from(len);
        let Some(bytes) = read(Span {
            object,
            offset,
            len,
        }) else {
            return Ok(Step::More(missing));
        };
        let footer = root_as_footer(&bytes).map_err(|e| vortex_err!("{e}"))?;
        let span = |block: &Block| {
            let start = block.offset();
            let meta = block.metaDataLength();
            vortex_ensure!(
                start >= 6
                    && meta > 4
                    && block.bodyLength() >= 0
                    && start as u128 + meta as u128 + block.bodyLength() as u128 <= offset as u128,
                "bad IPC block"
            );
            Ok(Span {
                object,
                offset: start as u64,
                len: meta as u32,
            })
        };
        let mut records = Vec::new();
        for block in footer.recordBatches().into_iter().flatten() {
            if let Some(bytes) = read(span(block)?) {
                records.push((block, bytes));
            }
        }
        if !missing.is_empty() {
            return Ok(Step::More(missing));
        }
        let schema = footer
            .schema()
            .ok_or_else(|| vortex_err!("missing IPC schema"))?;
        vortex_ensure!(
            schema.endianness() == Endianness::Little && cfg!(target_endian = "little"),
            "unsupported byte order"
        );
        let schema = arrow_ipc::convert::try_fb_to_schema(schema)?;
        let fields = Position::default().fields(schema.fields());
        let dtype = DType::Struct(Layout::schema(&fields, &session), Nullability::NonNullable);
        let blocks: Vec<_> = footer
            .dictionaries()
            .into_iter()
            .flatten()
            .copied()
            .collect();
        let spans = blocks.iter().map(span).collect::<VortexResult<Vec<_>>>()?;
        // Holding order numbers the declarations shared by record batches.
        let mut dicts = Dictionaries::new();
        let mut values = HashMap::<i64, Field>::new();
        for field in schema.flattened_fields() {
            if let (Some(id), DataType::Dictionary(_, ty)) = (field.dict_id(), field.data_type()) {
                if ty.is_nested() || matches!(ty.as_ref(), DataType::Dictionary(..)) {
                    continue;
                }
                let value = field.clone().with_data_type(*ty.clone());
                if let Some(previous) = values.insert(id, value.clone()) {
                    vortex_ensure!(
                        previous.with_name(value.name()) == value,
                        "incompatible shared dictionary fields"
                    );
                }
            }
        }
        let source = values.clone();
        let headers = Cell::read(spans, move |inputs| {
            let mut parts = HashMap::<i64, Vec<Column>>::new();
            let mut weight = 0;
            for (block, bytes) in blocks.iter().zip(inputs) {
                let header = message(block, bytes)?;
                let dict = header
                    .as_ref()
                    .header_as_dictionary_batch()
                    .ok_or_else(|| vortex_err!("expected dictionary"))?;
                let data = dict
                    .data()
                    .ok_or_else(|| vortex_err!("missing dictionary data"))?;
                let Some(field) = source.get(&dict.id()) else {
                    continue;
                };
                let fragments = parts.entry(dict.id()).or_default();
                vortex_ensure!(
                    dict.isDelta() != fragments.is_empty(),
                    "invalid IPC dictionary delta"
                );
                fragments.push(
                    Position::default()
                        .column(
                            field.data_type(),
                            data,
                            block,
                            object,
                            &Position::offsets(data)?,
                        )?
                        .0,
                );
                weight += bytes.len();
            }
            Ok(Step::Ready(parts, weight))
        });
        for (id, field) in values {
            let session = session.clone();
            let Ok(dtype) = session.arrow().from_arrow_field(&field) else {
                continue;
            };
            let values = ColumnPlan::read_entries(
                dtype.clone(),
                (headers.clone(), Vec::<Span>::new()),
                move |(parts, mut bytes)| {
                    let columns = parts
                        .get(&id)
                        .ok_or_else(|| vortex_err!("missing dictionary"))?;
                    if bytes.len() == 0 {
                        let needs: Vec<_> = columns.iter().flat_map(Column::spans).collect();
                        if !needs.is_empty() {
                            return Ok(Step::More(needs));
                        }
                    }
                    let mut arrays = columns
                        .iter()
                        .map(|c| c.values(&mut bytes, &field, &session, true))
                        .collect::<VortexResult<Vec<_>>>()?;
                    let values = if arrays.len() == 1 {
                        arrays.remove(0)
                    } else {
                        ChunkedArray::try_new(arrays, dtype.clone())?.into_array()
                    };
                    let weight = usize::try_from(values.nbytes())
                        .vortex_expect("buffer fits the address space");
                    Ok(Step::Ready(values, weight))
                },
            );
            dicts.insert(id, values);
        }
        let dicts = Arc::new(dicts);
        let mut groups = Vec::new();
        let mut weight = len as usize;
        for (block, bytes) in records {
            let message = message(block, &bytes)?;
            let batch = message
                .as_ref()
                .header_as_record_batch()
                .ok_or_else(|| vortex_err!("expected record batch"))?;
            let n =
                u64::try_from(batch.length()).map_err(|_| vortex_err!("negative IPC row count"))?;
            if n == 0 {
                continue;
            }
            weight += bytes.len();
            let offsets = Position::offsets(batch)?;
            let batch = Arc::new(Batch {
                message,
                offsets,
                block: *block,
                object,
                session: session.clone(),
                dicts: Arc::clone(&dicts),
            });
            groups.push(Arc::new(Plan::group(
                n,
                dtype.clone(),
                batch.fields(Arc::clone(&fields)),
            )?));
        }
        let mut plan = Plan::concat(dtype, groups)?.holding(&headers);
        for dict in dicts.values() {
            plan = plan.holding_column(dict)?
        }
        let payload = usize::try_from(offset.saturating_sub(tail.offset))?;
        if payload > 0 {
            plan = plan.holding_bytes(object, tail.offset, end.slice_unaligned(..payload));
        }
        Ok(Step::Ready(Arc::new(plan), weight + payload))
    })
}

fn message(block: &Block, bytes: &[u8]) -> VortexResult<MessageBuffer> {
    let bytes = bytes.strip_prefix(&[255; 4]).unwrap_or(bytes);
    let (len, data) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(|| vortex_err!("short IPC header"))?;
    let data = data
        .get(..u32::from_le_bytes(*len) as usize)
        .ok_or_else(|| vortex_err!("bad IPC message size"))?;
    let message = MessageBuffer::try_new(data.into())?;
    vortex_ensure!(
        message.as_ref().bodyLength() == block.bodyLength(),
        "IPC block size mismatch"
    );
    Ok(message)
}
