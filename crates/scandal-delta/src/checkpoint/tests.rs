use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use parquet::arrow::ArrowWriter;
use scandal::format::Formats;
use scandal::plan::{Cell, Indexed, Span, Step};
use scandal::scan::LinkEstimate;
use scandal::seam::{Load, Object};
use scandal::session::new_scan_session;
use scandal::values::Store;
use vortex_buffer::ByteBuffer;

use super::{DECODES, Projection, read};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn checkpoint_bytes() -> Result<Vec<u8>> {
    let paths = Arc::new(StringArray::from(vec!["part.parquet"; 1024])) as ArrayRef;
    let add = StructArray::from(vec![(
        Arc::new(Field::new("path", DataType::Utf8, false)),
        paths,
    )]);
    let batch = RecordBatch::try_from_iter([("add", Arc::new(add) as ArrayRef)])?;
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(bytes)
}

#[test]
fn two_opens_decode_the_checkpoint_once() -> Result<()> {
    let bytes = checkpoint_bytes()?;

    let formats = Formats::new().file(scandal_parquet::Parquet);
    let store = Store::new(1 << 20);
    let objects = [Object {
        name: vec![1],
        revision: vec![1],
    }];
    DECODES.set(0);
    let mut reads = 0;
    for _ in 0..2 {
        let session = new_scan_session();
        let checkpoint = read(
            0,
            bytes.len() as u64,
            &formats,
            &session,
            Projection::Checkpoint,
        )?;
        let actions = Load::new(&checkpoint, &session, &objects)
            .with_store(
                Some(Arc::clone(&store)),
                LinkEstimate::LOCAL_DISK,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(
                |span| {
                    reads += 1;
                    let start = usize::try_from(span.offset)?;
                    Ok(ByteBuffer::copy_from(
                        &bytes[start..start + span.len as usize],
                    ))
                },
                || unreachable!(),
            )?;
        assert_eq!(actions.len(), 1024);
        assert_eq!(actions[0].value["add"]["path"], "part.parquet");
    }
    assert_eq!(reads, 1);
    assert_eq!(DECODES.get(), 1);
    Ok(())
}

#[test]
fn a_nested_dependency_cannot_escape_the_checkpoint_revision() -> Result<()> {
    let bytes = checkpoint_bytes()?;
    let session = new_scan_session();
    let file = Indexed::new(
        Span::trailer(0, bytes.len() as u64),
        Arc::new(scandal_parquet::Parquet),
        &session,
        (),
        |plan, _, _| plan,
    );
    let cell = file.read((), |_, _, mut pages, _| {
        if let Some(page) = pages.next() {
            return Ok(Step::Ready(*page, 1));
        }
        let other = Cell::bytes(Span::trailer(1, 1));
        Ok(Step::More(vec![Cell::read(other, |data| {
            Ok(Step::Ready(data[0], 1))
        })]))
    });
    let objects = [0, 1].map(|id| Object {
        name: vec![id],
        revision: vec![1],
    });
    let err = Load::new(&cell, &session, &objects)
        .with_store(
            Some(Store::new(1 << 20)),
            LinkEstimate::LOCAL_DISK,
            Arc::new(|| 0),
            Default::default(),
        )
        .run(
            |span| {
                assert_eq!(span.object, 0);
                Ok(ByteBuffer::copy_from(&bytes))
            },
            || unreachable!(),
        );
    assert!(err.is_err_and(|e| e.to_string().contains("indexed read outside its file")));
    Ok(())
}
