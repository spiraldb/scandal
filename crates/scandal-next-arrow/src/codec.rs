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
use scandal_next::plan::{Cell, Plan, Span, Sparse, Step};
use vortex_array::dtype::DType;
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
    pub buffers: Vec<Option<Span>>,
    pub dictionary: Option<Cell<ArrowArray>>,
    pub session: VortexSession,
}

impl Column {
    pub fn plan(mut self, dtype: DType) -> Plan {
        let inputs = (self.dictionary.take(), std::mem::take(&mut self.buffers));
        Plan::array(self.rows as u64, dtype, inputs, move |(values, buffers)| {
            self.session.arrow().from_arrow_array(self.array(buffers, values)?, self.nullable)
        })
    }

    pub fn dictionary(mut self, previous: Option<Cell<ArrowArray>>) -> Cell<ArrowArray> {
        let buffers = std::mem::take(&mut self.buffers);
        Cell::read((previous, buffers), move |(base, buffers)| {
            let mut array = self.array(buffers, None)?;
            if let Some(base) = base {
                array = arrow_select::concat::concat(&[base.as_ref().as_ref(), array.as_ref()])
                    .map_err(|e| vortex_err!("{e}"))?;
            }
            let weight = array.get_buffer_memory_size();
            Ok(Step::Ready(array, weight))
        })
    }

    fn array(&self, bytes: Sparse<'_>, values: Option<Arc<ArrowArray>>) -> VortexResult<ArrowArray> {
        if self.physical == DataType::Null {
            return Ok(Arc::new(NullArray::new(self.rows)));
        }
        let mut buffers = bytes.map(|input| match input {
            Some(data) => unpack(data, self.compression),
            None => Ok(Buffer::default()),
        }).collect::<VortexResult<Vec<_>>>()?;
        let validity = self.has_nulls.then(|| buffers.remove(0));
        let data = ArrayData::builder(self.physical.clone())
            .len(self.rows)
            .null_bit_buffer(validity)
            .buffers(buffers)
            .align_buffers(true)
            .build().map_err(|e| vortex_err!("{e}"))?;
        let array = make_array(data);
        if let Some(values) = values {
            return take(values.as_ref().as_ref(), array.as_ref(), Some(TakeOptions { check_bounds: true }))
                .map_err(|e| vortex_err!("{e}"));
        }
        Ok(array)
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
