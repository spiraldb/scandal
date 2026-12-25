//! One leaf per scalar column per record batch. The struct bitmap is a boolean leaf.
use std::io::Read;
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArray, NullArray, make_array};
use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use arrow_ipc::CompressionType;
use arrow_schema::DataType;
use arrow_select::take::{TakeOptions, take};
use lz4_flex::frame::FrameDecoder;
use scandal_next::plan::{Cell, Codec, Inputs, Leaf, Need, Opened, Piece, Step};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

pub(crate) struct Column {
    pub physical: DataType,
    pub rows: usize,
    pub nullable: bool,
    pub has_nulls: bool,
    pub compression: Option<CompressionType>,
    // None denotes a zero-length buffer, which has no corresponding input.
    pub buffers: Vec<Option<Need>>,
    pub dictionary: Option<Cell<ArrowArray>>,
    pub session: VortexSession,
}

impl Column {
    fn needs(&self) -> Vec<Need> {
        let mut needs: Vec<_> = self.buffers.iter().flatten().cloned().collect();
        if let Some(dict) = &self.dictionary {
            needs.push(Need::Value(dict.erase()));
        }
        needs
    }

    pub fn leaf(self) -> Leaf {
        Leaf {
            part: 0,
            inputs: self.needs().into(),
            likely: Default::default(),
            codec: Arc::new(self),
        }
    }

    pub fn dictionary(self, previous: Option<Cell<ArrowArray>>) -> Cell<ArrowArray> {
        let mut needs = self.needs();
        if let Some(base) = &previous {
            needs.push(Need::Value(base.erase()));
        }
        Cell::new(needs, move |inputs| {
            let mut array = self.array(inputs)?;
            if previous.is_some() {
                let base = inputs.value::<ArrowArray>(inputs.len() - 1);
                array = arrow_select::concat::concat(&[base.as_ref().as_ref(), array.as_ref()])
                    .map_err(|e| vortex_err!("{e}"))?;
            }
            let weight = array.get_buffer_memory_size();
            Ok(Step::Ready(array, weight))
        })
    }

    fn array(&self, inputs: &Inputs) -> VortexResult<ArrowArray> {
        if self.physical == DataType::Null {
            return Ok(Arc::new(NullArray::new(self.rows)));
        }
        let mut index = 0;
        let mut buffers = Vec::new();
        for need in &self.buffers {
            buffers.push(if need.is_some() {
                let bytes = inputs.bytes(index);
                index += 1;
                unpack(bytes, self.compression)?
            } else {
                Buffer::default()
            });
        }
        let validity = self.has_nulls.then(|| buffers.remove(0));
        let data = ArrayData::builder(self.physical.clone())
            .len(self.rows)
            .null_bit_buffer(validity)
            .buffers(buffers)
            .align_buffers(true)
            .build().map_err(|e| vortex_err!("{e}"))?;
        let array = make_array(data);
        if self.dictionary.is_some() {
            let values = inputs.value::<ArrowArray>(index);
            return take(values.as_ref().as_ref(), array.as_ref(), Some(TakeOptions { check_bounds: true }))
                .map_err(|e| vortex_err!("{e}"));
        }
        Ok(array)
    }
}

impl Codec for Column {
    fn open(&self, _: u32, inputs: &Inputs) -> VortexResult<Step<Opened>> {
        let array = self.session.arrow().from_arrow_array(self.array(inputs)?, self.nullable)?;
        let weight = array.nbytes() as usize;
        Ok(Step::Ready(Arc::new(array), weight))
    }

    fn decode(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        // Each Column allocation describes exactly one leaf.
        let [piece] = run else { vortex_bail!("expected one IPC leaf") };
        let array = piece.opened.downcast_ref::<ArrayRef>().ok_or_else(|| vortex_err!("expected IPC array"))?;
        array.slice(piece.rows.start as usize..piece.rows.end as usize)?.filter(piece.mask.clone())
    }
}

fn unpack(bytes: &[u8], compression: Option<CompressionType>) -> VortexResult<Buffer> {
    let Some(codec) = compression else { return Ok(Buffer::from(bytes)) };
    let (size, payload) = bytes.split_first_chunk::<8>().ok_or_else(|| vortex_err!("short IPC compressed buffer"))?;
    let size = i64::from_le_bytes(*size);
    if size == -1 {
        return Ok(Buffer::from(payload));
    }
    vortex_ensure!(size >= 0, "negative IPC buffer length");
    let mut out = Vec::new();
    match codec {
        CompressionType::LZ4_FRAME => FrameDecoder::new(payload).take(size as u64 + 1).read_to_end(&mut out),
        CompressionType::ZSTD => zstd::stream::Decoder::new(payload)
            .and_then(|reader| reader.take(size as u64 + 1).read_to_end(&mut out)),
        _ => vortex_bail!("unsupported IPC compression"),
    }.map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(out.len() == size as usize, "IPC buffer length mismatch");
    Ok(Buffer::from(out))
}
