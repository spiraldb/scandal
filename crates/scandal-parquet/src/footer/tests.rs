use std::sync::{Arc, Barrier};
use std::thread;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StructArray};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use scandal::plan::Plan;
use scandal::seam::load;
use scandal::session::new_scan_session;
use vortex_buffer::ByteBuffer;
use vortex_session::{SessionExt, VortexSession};

use super::{Parsed, Peer, open};

fn read(session: &VortexSession, name: &str, annotation: &str, writer: &str) -> Arc<Parsed> {
    let file = write(&batch(name), annotation, writer);
    let _plan = plan(session, &file);
    session.get::<Peer>().borrow().unwrap()
}

fn batch(name: &str) -> RecordBatch {
    RecordBatch::try_from_iter([(name, Arc::new(Int32Array::from(vec![1])) as ArrayRef)]).unwrap()
}

fn write(batch: &RecordBatch, annotation: &str, writer: &str) -> Bytes {
    let props = WriterProperties::builder()
        .set_created_by(writer.to_owned())
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "tag".to_owned(),
            annotation.to_owned(),
        )]))
        .build();
    let mut bytes = Vec::new();
    let mut output = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
    output.write(batch).unwrap();
    output.close().unwrap();
    Bytes::from(bytes)
}

fn plan(session: &VortexSession, file: &Bytes) -> Arc<Plan> {
    let root = open(0, file.len() as u64, session);
    let loaded = load(&root, session, |span| {
        let start = usize::try_from(span.offset).unwrap();
        Ok(ByteBuffer::from(
            file.slice(start..start + span.len as usize),
        ))
    })
    .unwrap();
    Arc::clone(&loaded)
}

#[test]
fn live_peers_share_only_matching_schema_layers() {
    let session = new_scan_session();
    let first = read(&session, "x", "a", "parquet-cpp version 3.0.0");
    let second = read(&session, "x", "a", "other");
    assert!(!Arc::ptr_eq(&first.metadata, &second.metadata));
    assert!(first.schema.signed_decimal_bytes);
    assert!(!second.schema.signed_decimal_bytes);
    assert!(Arc::ptr_eq(
        first.schema.arrow_schema(),
        second.schema.arrow_schema()
    ));

    let annotated = read(&session, "x", "b", "other");
    assert!(Arc::ptr_eq(
        second.schema.parquet_schema(),
        annotated.schema.parquet_schema()
    ));
    assert!(!Arc::ptr_eq(
        second.schema.arrow_schema(),
        annotated.schema.arrow_schema()
    ));
    assert_eq!(annotated.schema.arrow_schema().metadata()["tag"], "b");

    let renamed = read(&session, "y", "b", "other");
    assert!(!Arc::ptr_eq(
        annotated.schema.parquet_schema(),
        renamed.schema.parquet_schema()
    ));
    assert_eq!(renamed.schema.arrow_schema().field(0).name(), "y");
}

#[test]
fn a_session_does_not_keep_a_footer_or_its_schema_alive() {
    let session = new_scan_session();
    let parsed = read(&session, "x", "a", "other");
    let physical = Arc::downgrade(parsed.schema.parquet_schema());
    let logical = Arc::downgrade(parsed.schema.arrow_schema());
    assert!(new_scan_session().get::<Peer>().borrow().is_none());
    drop(parsed);
    assert!(session.get::<Peer>().borrow().is_none());
    assert!(physical.upgrade().is_none());
    assert!(logical.upgrade().is_none());
    let fresh = read(&session, "x", "a", "other");
    assert_eq!(fresh.metadata.file_metadata().num_rows(), 1);
}

#[test]
fn nested_fields_keep_their_own_types_and_leave_the_plain_peer_in_place() {
    let session = new_scan_session();
    let plain = read(&session, "x", "a", "other");
    let child = StructArray::from(batch("child"));
    let nested = RecordBatch::try_from_iter([("x", Arc::new(child) as ArrayRef)]).unwrap();
    let opened = plan(&session, &write(&nested, "a", "other"));
    let x = opened.dtype().as_struct_fields().field("x").unwrap();
    assert!(x.as_struct_fields().field("child").is_some());
    assert!(Arc::ptr_eq(
        &plain,
        &session.get::<Peer>().borrow().unwrap()
    ));
}

#[test]
fn concurrent_opens_preserve_field_names_per_file() {
    let session = new_scan_session();
    let files = [
        ("x", write(&batch("x"), "a", "other")),
        ("y", write(&batch("y"), "a", "other")),
    ];
    let start = Barrier::new(2);
    thread::scope(|scope| {
        for worker in 0..2 {
            let (session, files, start) = (&session, &files, &start);
            scope.spawn(move || {
                start.wait();
                let mut _previous = None;
                for i in 0..16 {
                    let (name, file) = &files[(worker + i) % 2];
                    let current = plan(session, file);
                    let fields = current.dtype().as_struct_fields();
                    assert_eq!(fields.nfields(), 1);
                    assert!(fields.field(*name).is_some());
                    _previous = Some(current);
                }
            });
        }
    });
}
