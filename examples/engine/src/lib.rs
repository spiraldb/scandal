mod filter;
mod serial;

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal::plan::Span;
use vortex_buffer::{BufferAllocatorRef, ByteBuffer, ByteBufferMut};
use vortex_error::{VortexResult, vortex_err};

pub use filter::{daily_refunds, refunds};
pub use serial::{count_rows, local_config, open_orders, run_serial};

pub fn now() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    u64::try_from(START.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub struct LocalFile {
    file: File,
    allocator: BufferAllocatorRef,
}

impl LocalFile {
    pub fn pread(&self, span: Span) -> VortexResult<ByteBuffer> {
        let mut buf = ByteBufferMut::zeroed_in(span.len as usize, self.allocator.clone());
        self.file.read_exact_at(&mut buf, span.offset)?;
        Ok(buf.freeze())
    }
}

pub fn orders() -> VortexResult<Vec<u8>> {
    write_orders().map_err(|e| vortex_err!("{e}"))
}

fn write_orders() -> parquet::errors::Result<Vec<u8>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("day", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("customer", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("note", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(5_000))
        .set_dictionary_enabled(true)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props))?;
    let note = "x".repeat(120);
    for g in 0..8 {
        let day = if g < 4 { "2026-03-13" } else { "2026-03-14" };
        let status = (0..5_000).map(|i| {
            if i % 20 == 0 {
                "refunded"
            } else if i % 3 == 0 {
                "shipped"
            } else {
                "paid"
            }
        });
        let ids = g * 5_000..(g + 1) * 5_000;
        writer.write(&RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![day; 5_000])),
                Arc::new(StringArray::from_iter_values(status)),
                Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|id| id % 2_000 + 1),
                )),
                Arc::new(Int64Array::from_iter_values(
                    ids.map(|id| id * 37 % 10_000 + 100),
                )),
                Arc::new(StringArray::from(vec![note.as_str(); 5_000])),
            ],
        )?)?;
    }
    writer.into_inner()
}
