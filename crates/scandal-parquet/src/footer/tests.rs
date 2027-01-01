use std::sync::{Arc, Barrier, OnceLock};
use std::thread;

use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int32Array, RecordBatch, StructArray};
use arrow_schema::extension::Uuid;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use scandal::plan::{FieldOrdinal, Plan, Span};
use scandal::seam::{Load, Object, load};
use scandal::session::new_scan_session;
use scandal::values::Store;
use vortex_buffer::ByteBuffer;
use vortex_session::{SessionExt, VortexSession};

use super::compact::{Compact, LIST, STRUCT};
use super::{Parsed, Peer, groups, open_file};

fn read(session: &VortexSession, name: &str, annotation: &str, writer: &str) -> Arc<Parsed> {
    let file = write(&batch(name), annotation, writer);
    load_file(session, &file).1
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

fn load_file(session: &VortexSession, file: &Bytes) -> (Arc<Plan>, Arc<Parsed>) {
    let parsed = Arc::new(OnceLock::new());
    let capture = Arc::clone(&parsed);
    let root = open_file(
        Span::trailer(0, file.len() as u64),
        session,
        None,
        false,
        move |file| {
            capture.get_or_init(|| Arc::clone(file.parsed()));
            file.plan()
        },
    );
    let loaded = load(&root, session, |span| {
        let start = usize::try_from(span.offset).unwrap();
        Ok(ByteBuffer::from(
            file.slice(start..start + span.len as usize),
        ))
    })
    .unwrap();
    (Arc::clone(&loaded), Arc::clone(parsed.get().unwrap()))
}

#[test]
fn live_peers_share_only_matching_schema_layers() {
    let session = new_scan_session();
    let first = read(&session, "x", "a", "parquet-cpp version 3.0.0");
    let second = read(&session, "x", "a", "other");
    assert!(Arc::ptr_eq(
        &first,
        &session.get::<Peer>().borrow().unwrap()
    ));
    assert!(!Arc::ptr_eq(&first.metadata, &second.metadata));
    assert!(first.schema().signed_decimal_bytes);
    assert!(!second.schema().signed_decimal_bytes);
    assert!(Arc::ptr_eq(
        first.schema().arrow_schema(),
        second.schema().arrow_schema()
    ));

    let annotated = read(&session, "x", "b", "other");
    assert!(Arc::ptr_eq(
        second.schema().parquet_schema(),
        annotated.schema().parquet_schema()
    ));
    assert!(!Arc::ptr_eq(
        second.schema().arrow_schema(),
        annotated.schema().arrow_schema()
    ));
    assert_eq!(annotated.schema().arrow_schema().metadata()["tag"], "b");

    let renamed = read(&session, "y", "b", "other");
    assert!(!Arc::ptr_eq(
        annotated.schema().parquet_schema(),
        renamed.schema().parquet_schema()
    ));
    assert_eq!(renamed.schema().arrow_schema().field(0).name(), "y");
}

#[test]
fn a_session_does_not_keep_a_footer_or_its_schema_alive() {
    let session = new_scan_session();
    let parsed = read(&session, "x", "a", "other");
    let physical = Arc::downgrade(parsed.schema().parquet_schema());
    let logical = Arc::downgrade(parsed.schema().arrow_schema());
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
    let (opened, _) = load_file(&session, &write(&nested, "a", "other"));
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
                    let (current, _) = load_file(session, file);
                    let fields = current.dtype().as_struct_fields();
                    assert_eq!(fields.nfields(), 1);
                    assert!(fields.field(*name).is_some());
                    _previous = Some(current);
                }
            });
        }
    });
}

#[test]
fn repeated_footer_lists_defer_to_parquet_rs() {
    let file = write(&batch("x"), "a", "other");
    let end = file.len() - 8;
    let size = u32::from_le_bytes(file[end..end + 4].try_into().unwrap()) as usize;
    let footer = &file[end - size..end];
    let mut input = Compact(footer);
    let mut id = 0;
    while let Some((field, ty)) = input.field(&mut id).unwrap() {
        let start = input.0;
        input.skip(ty).unwrap();
        if field != 4 {
            continue;
        }
        let groups_list = &start[..start.len() - input.0.len()];
        // Explicit field IDs use zigzag encoding. A repeated schema is
        // ignored by parquet-rs, while the last row-group list wins.
        for (encoded_id, list, count) in [
            (8, &[STRUCT][..], 0),
            (8, groups_list, 1),
            (4, &[STRUCT][..], 1),
        ] {
            let mut repeated = footer[..footer.len() - 1].to_vec();
            repeated.extend([LIST, encoded_id]);
            repeated.extend_from_slice(list);
            repeated.push(0);
            let bytes = ByteBuffer::from(repeated);
            for full in [false, true] {
                assert!(
                    groups::decode(&bytes, full, &scandal::plan::Interner::default()).is_none()
                );
            }
            assert_eq!(groups::legacy(&bytes).unwrap().num_row_groups(), count);
        }
        return;
    }
    panic!("missing row groups");
}

#[test]
fn indexed_extension_fields_are_mapped_on_each_open() {
    let session = new_scan_session();
    let mut field = Field::new("id", DataType::FixedSizeBinary(16), false);
    field.try_with_extension_type(Uuid).unwrap();
    let values = FixedSizeBinaryArray::try_from_iter([[0_u8; 16]].into_iter()).unwrap();
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(values)]).unwrap();
    let file = write(&batch, "a", "other");
    let (_, first) = load_file(&session, &file);
    assert!(first.index.is_some());
    assert!(session.get::<Peer>().borrow().is_none());
    let (_, second) = load_file(&session, &file);
    assert!(!Arc::ptr_eq(
        first.schema().arrow_schema(),
        second.schema().arrow_schema()
    ));
}

#[test]
fn cached_footer_respects_the_current_extension_registry() {
    let field = Field::new("day", DataType::Int32, false).with_metadata([
        ("ARROW:extension:name", "vortex.date"),
        ("ARROW:extension:metadata", "\u{4}"),
    ]);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![field])),
        vec![Arc::new(Int32Array::from(vec![1]))],
    )
    .unwrap();
    let file = write(&batch, "a", "other");
    let store = Store::new(1 << 20);
    let read = |session: &VortexSession, store| {
        let root = super::open(0, file.len() as u64, session);
        Load::new(
            &root,
            session,
            &[Object {
                name: vec![1],
                revision: vec![1],
            }],
        )
        .with_store(
            store,
            scandal::scan::LinkEstimate::LOCAL_DISK,
            Arc::new(|| 0),
            Default::default(),
        )
        .run(|_| Ok(ByteBuffer::from(file.clone())), || unreachable!())
        .unwrap()
        .dtype()
        .clone()
    };
    let date = read(&new_scan_session(), Some(Arc::clone(&store)));
    let bare = VortexSession::empty();
    let cold = read(&bare, None);
    assert_ne!(cold, date);
    assert_eq!(read(&bare, Some(Arc::clone(&store))), cold);
    scandal::session::register_scan_plugins(&bare);
    assert_eq!(read(&bare, Some(store)), date);
}

#[test]
fn warm_scans_reuse_statistics_and_equal_schema_bytes() {
    let session = new_scan_session();
    let store = Store::new(1 << 20);
    let mut reads = 0;
    let mut scan = |id, bytes: &Bytes| {
        let root = super::open(0, bytes.len() as u64, &session);
        let plan = Load::new(
            &root,
            &session,
            &[Object {
                name: vec![id],
                revision: vec![1],
            }],
        )
        .with_store(
            Some(Arc::clone(&store)),
            scandal::scan::LinkEstimate::LOCAL_DISK,
            Arc::new(|| 0),
            Default::default(),
        )
        .run(
            |_| {
                reads += 1;
                Ok(ByteBuffer::from(bytes.clone()))
            },
            || unreachable!(),
        )
        .unwrap();
        plan.resident_zones(FieldOrdinal(0), &session).unwrap()
    };
    groups::FOOTERS.set(0);
    groups::SCHEMAS.set(0);
    let first = write(&batch("x"), "a", "other");
    let zones = scan(0, &first);
    assert!(Arc::ptr_eq(&zones, &scan(0, &first)));
    assert_eq!((groups::FOOTERS.get(), groups::SCHEMAS.get()), (1, 1));
    let second = write(&batch("x"), "b", "other");
    assert!(!Arc::ptr_eq(&zones, &scan(1, &second)));
    assert_eq!(
        (groups::FOOTERS.get(), groups::SCHEMAS.get(), reads),
        (2, 1, 2)
    );
}
