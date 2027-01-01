use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use scandal::seam::load;
use scandal::session::new_scan_session;
use vortex_buffer::ByteBuffer;
use vortex_session::{SessionExt, VortexSession};

use super::{Parsed, Peer, open};

fn read(session: &VortexSession, name: &str, annotation: &str, writer: &str) -> Arc<Parsed> {
    let batch = RecordBatch::try_from_iter([(
        name,
        Arc::new(Int32Array::from(vec![1])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let props = WriterProperties::builder()
        .set_created_by(writer.to_owned())
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "tag".to_owned(),
            annotation.to_owned(),
        )]))
        .build();
    let mut bytes = Vec::new();
    let mut output = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
    output.write(&batch).unwrap();
    output.close().unwrap();
    let file = Bytes::from(bytes);
    let root = open(0, file.len() as u64, session);
    let _plan = load(&root, session, |span| {
        let start = usize::try_from(span.offset).unwrap();
        Ok(ByteBuffer::from(
            file.slice(start..start + span.len as usize),
        ))
    })
    .unwrap();
    session.get::<Peer>().borrow().unwrap()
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
