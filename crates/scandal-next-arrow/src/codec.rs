use std::io::Read;
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArray, NullArray, make_array};
use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use arrow_ipc::CompressionType;
use arrow_schema::{DataType, FieldRef};
use lz4_flex::frame::FrameDecoder;
use scandal_next::plan::{Bound, Cell, Codec, Handles, ColumnPlan as Plan, Opening, Run, Span, Step};
use vortex_array::dtype::DType;
use vortex_array::arrays::{ChunkedArray, DictArray};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

pub(crate) struct Column {
    pub ty: DataType,
    pub rows: usize,
    pub compression: Option<CompressionType>,
    pub validity: Option<Span>,
    pub buffers: Vec<Option<Span>>,
}

impl Column {
    pub fn spans(&self) -> impl Iterator<Item = Span> + '_ {
        self.validity.into_iter().chain(self.buffers.iter().flatten().copied())
    }

    pub fn array(&self, bytes: &mut Handles<'_, Span>) -> VortexResult<ArrowArray> {
        if self.ty == DataType::Null { return Ok(Arc::new(NullArray::new(self.rows))) }
        let mut read = |_| unpack(bytes.next().expect("declared span"), self.compression);
        let validity = self.validity.map(&mut read).transpose()?;
        let buffers = self.buffers.iter().map(|b| b.map(&mut read).transpose().map(Option::unwrap_or_default))
            .collect::<VortexResult<_>>()?;
        let data = ArrayData::builder(self.ty.clone()).len(self.rows).null_bit_buffer(validity)
            .buffers(buffers).align_buffers(true).build()?;
        Ok(make_array(data))
    }

    pub fn plan(self, dtype: DType, field: FieldRef, session: VortexSession) -> Plan {
        let spans = self.spans().collect::<Vec<_>>();
        Plan::array(self.rows as u64, dtype, spans, move |mut bytes| session.arrow().from_arrow_array(self.array(&mut bytes)?, &field))
    }
}

pub(crate) struct Keys { pub session: VortexSession, pub dtype: DType }

impl Codec for Keys {
    type Inputs = (Cell<ArrayRef>, (Cell<Column>, Vec<Span>));
    type Opened = ArrayRef;

    fn dtype(&self) -> DType { self.dtype.clone() }

    fn open(&self, _: u32, (values, (column, mut bytes)): Bound<'_, Self::Inputs>) -> VortexResult<Opening<Self>> {
        let keys = self.session.arrow().from_arrow_array(column.array(&mut bytes)?, column.validity.is_some())?;
        let weight = keys.nbytes() as usize;
        Ok(Step::Ready(DictArray::try_new(keys, values.as_ref().clone())?.into_array(), weight))
    }

    fn decode(&self, run: Run<'_, ArrayRef>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut pieces = run.iter().map(|p| {
            let slice = p.opened.slice(p.rows.start as usize..p.rows.end as usize)?;
            if p.mask.all_true() { Ok(slice) } else { slice.filter(p.mask) }
        });
        let first = pieces.next().expect("nonempty run")?;
        if pieces.len() == 0 { return Ok(first) }
        let dtype = first.dtype().clone();
        let chunks = std::iter::once(Ok(first)).chain(pieces).collect::<VortexResult<Vec<_>>>()?;
        Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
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
