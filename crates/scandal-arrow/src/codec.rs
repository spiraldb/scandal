use std::sync::Arc;
use vortex_error::VortexExpect;

use arrow_array::{ArrayRef as ArrowArray, NullArray, make_array};
use arrow_buffer::Buffer;
use arrow_data::{ArrayData, BufferSpec, layout};
use arrow_ipc::CompressionType;
use arrow_schema::{DataType, Field, FieldRef};
use lz4_flex::frame::FrameDecoder;
use scandal::plan::{ColumnPlan as Plan, Handles, Span};
use scandal::session::{import_array, read_frame};
use vortex_array::dtype::DType;
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::{Alignment, BufferAllocatorRef, ByteBuffer};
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
        self.validity
            .into_iter()
            .chain(self.buffers.iter().flatten().copied())
    }

    pub fn array(
        &self,
        bytes: &mut Handles<'_, Span>,
        allocator: &BufferAllocatorRef,
        owned: bool,
    ) -> VortexResult<ArrowArray> {
        if self.ty == DataType::Null {
            return Ok(Arc::new(NullArray::new(self.rows)));
        }
        let mut read = |alignment| {
            unpack(
                bytes.next().vortex_expect("declared span"),
                self.compression,
                alignment,
                allocator,
                owned,
            )
        };
        let validity = self.validity.map(|_| read(Alignment::none())).transpose()?;
        let physical = layout(&self.ty);
        let buffers = self
            .buffers
            .iter()
            .enumerate()
            .map(|(i, b)| {
                let alignment = match physical.buffers.get(i) {
                    Some(BufferSpec::FixedWidth { alignment, .. }) => Alignment::new(*alignment),
                    _ => Alignment::none(),
                };
                b.map(|_| read(alignment))
                    .transpose()
                    .map(Option::unwrap_or_default)
            })
            .collect::<VortexResult<_>>()?;
        let data = ArrayData::builder(self.ty.clone())
            .len(self.rows)
            .null_bit_buffer(validity)
            .buffers(buffers)
            .build()?;
        Ok(make_array(data))
    }

    pub fn plan(self, dtype: DType, field: FieldRef, session: VortexSession) -> Plan {
        let spans = self.spans().collect::<Vec<_>>();
        Plan::array(self.rows as u64, dtype, spans, move |mut bytes| {
            self.values(&mut bytes, &field, &session, false)
        })
    }

    /// Import the column. Values that outlive the scan must be `owned`:
    /// a borrowed slice keeps the whole read it came from alive.
    pub fn values(
        &self,
        bytes: &mut Handles<'_, Span>,
        field: &Field,
        session: &VortexSession,
        owned: bool,
    ) -> VortexResult<ArrayRef> {
        self.import(
            self.array(bytes, &session.allocator(), owned)?,
            field,
            session,
        )
    }

    /// Hand the array built from this column to Vortex.
    pub fn import(
        &self,
        array: ArrowArray,
        field: &Field,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        let array = session.arrow().from_arrow_array(array, field)?;
        if self.ty.is_decimal() {
            // Vortex narrows these to the width of their precision.
            return import_array(array, &session.create_execution_ctx());
        }
        Ok(array)
    }
}

fn unpack(
    bytes: &ByteBuffer,
    compression: Option<CompressionType>,
    alignment: Alignment,
    allocator: &BufferAllocatorRef,
    owned: bool,
) -> VortexResult<Buffer> {
    // Arrow wants an aligned address even where there are no bytes.
    let finish = |bytes: ByteBuffer| {
        if bytes.is_empty() {
            Buffer::default()
        } else {
            bytes.into_arrow_buffer()
        }
    };
    let plain = |start| {
        let payload = bytes.slice_unaligned(start..);
        if !owned && payload.as_ptr().align_offset(alignment.as_usize()) == 0 {
            return Ok(finish(payload));
        }
        let len = payload.len();
        read_frame(payload.as_slice(), len, len, alignment, allocator).map(finish)
    };
    let Some(codec) = compression else {
        return plain(0);
    };
    let (size, payload) = bytes
        .split_first_chunk::<8>()
        .ok_or_else(|| vortex_err!("short IPC compressed buffer"))?;
    let size = i64::from_le_bytes(*size);
    if size == -1 {
        return plain(8);
    }
    vortex_ensure!(size >= 0, "negative IPC buffer length");
    let size = usize::try_from(size)?;
    let out = match codec {
        CompressionType::LZ4_FRAME => read_frame(
            FrameDecoder::new(payload),
            payload.len(),
            size,
            alignment,
            allocator,
        )?,
        CompressionType::ZSTD => read_frame(
            zstd::stream::Decoder::with_buffer(payload)?,
            payload.len(),
            size,
            alignment,
            allocator,
        )?,
        _ => vortex_bail!("unsupported IPC compression"),
    };
    Ok(finish(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use scandal::audit::Tracking;
    use std::sync::atomic::Ordering;

    #[test]
    fn plain_buffers_borrow_only_aligned_reads() -> VortexResult<()> {
        let tracker = Tracking(Default::default(), usize::MAX);
        let allocator = BufferAllocatorRef::new(tracker.clone());
        let aligned = ByteBuffer::from(vec![0u8; 24]);
        let alignment = Alignment::of::<u64>();
        let start = aligned.as_ptr().align_offset(8);
        let aligned = aligned.slice_unaligned(start..);
        let borrowed = unpack(&aligned, None, alignment, &allocator, false)?;
        assert_eq!(borrowed.as_ptr(), aligned.as_ptr());
        assert_eq!(tracker.0.load(Ordering::Relaxed), 0);
        let unaligned = aligned.slice_unaligned(1..9);
        let copied = unpack(&unaligned, None, alignment, &allocator, false)?;
        assert_eq!(copied.as_slice(), unaligned.as_slice());
        assert!(copied.as_ptr().align_offset(8) == 0);
        assert!(tracker.0.load(Ordering::Relaxed) >= 8);
        let owned = unpack(&aligned, None, alignment, &allocator, true)?;
        assert_ne!(owned.as_ptr(), aligned.as_ptr());
        let empty = unpack(
            &(-1i64).to_le_bytes().to_vec().into(),
            Some(CompressionType::ZSTD),
            alignment,
            &allocator,
            false,
        )?;
        assert!(empty.is_empty() && empty.as_ptr().align_offset(8) == 0);
        let refusing = BufferAllocatorRef::new(Tracking::default());
        assert!(unpack(&unaligned, None, alignment, &refusing, false).is_err());
        Ok(())
    }
}
