use super::*;
use arrow_array::{ArrayRef, Int32Array, StringArray, StructArray};
use arrow_schema::Field;
use scandal::plan::Object;
use scandal::seam::Load;
use scandal::values::Store;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::DeserializeStep;
use vortex_file::{WriteOptionsSessionExt, register_default_encodings};
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_session::SessionExt;

#[test]
fn projected_stats_match_the_file_reader() -> VortexResult<()> {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    register_default_encodings(&session);
    let middle = StructArray::from(
        ["a", "b"]
            .map(|name| {
                (
                    Arc::new(Field::new(name, arrow_schema::DataType::Int32, false)),
                    Arc::new(Int32Array::from(vec![4, 9, 2])) as ArrayRef,
                )
            })
            .to_vec(),
    );
    let batch = StructArray::from(vec![
        (
            Arc::new(Field::new("x", arrow_schema::DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
        (
            Arc::new(Field::new(
                "middle",
                arrow_schema::DataType::Struct(middle.fields().clone()),
                false,
            )),
            Arc::new(middle) as ArrayRef,
        ),
        (
            Arc::new(Field::new("s", arrow_schema::DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("zz"), None, Some("a")])) as ArrayRef,
        ),
    ]);
    let schema = Field::new(
        "",
        arrow_schema::DataType::Struct(batch.fields().clone()),
        false,
    );
    let array = session.arrow().from_arrow_array(Arc::new(batch), &schema)?;
    for nested in [false, true] {
        let mut out = ByteBufferMut::empty();
        block_on(|handle| async {
            let options = session
                .clone()
                .with_handle(handle)
                .write_options()
                .disable_editions()
                .with_metadata_segment("test", ByteBuffer::copy_from(b"example"));
            let options = if nested {
                options
                    .include_nested_statistics()
                    .exclude_legacy_statistics()
            } else {
                options
            };
            options.write(&mut out, array.to_array_stream()).await
        })?;
        let bytes = out.freeze();
        let len = bytes.len() as u64;
        let DeserializeStep::Done(full) = Footer::deserializer(bytes.clone(), session.clone())
            .with_size(len)
            .deserialize()?
        else {
            vortex_error::vortex_bail!("incomplete footer for complete fixture")
        };
        let Step::Ready(parsed, _) = read(bytes, len, Interner::default())? else {
            vortex_error::vortex_bail!("incomplete footer for complete fixture")
        };
        let (projected, Some(columns)) = parsed.bind(&session)? else {
            vortex_error::vortex_bail!("incomplete footer for complete fixture")
        };
        // Without the opener's kernels, every file would build the default set.
        let bound = parsed.binding(&session)?;
        assert!(bound.metadata.session.get_opt::<KernelSession>().is_some());
        assert!(columns.fields.iter().all(|f| f.get().is_none()));
        assert_eq!(full.dtype(), projected.dtype());
        let leaf = columns.nested(&[FieldOrdinal(1), FieldOrdinal(0)], full.dtype(), &session);
        if nested {
            let (values, ty) = leaf.ok_or_else(|| vortex_err!("missing middle.a"))?;
            let (expected, dtype) = full
                .statistics()
                .ok_or_else(|| vortex_err!("missing statistics"))?
                .get(1);
            assert_eq!(&ty, dtype);
            assert_eq!(values.iter().count(), expected.iter().count());
            for (a, b) in expected.iter().zip(values.iter()) {
                assert_eq!(a.aggregate_fn(), b.aggregate_fn());
                assert_eq!(a.value(), b.value());
            }
        } else {
            assert!(leaf.is_none());
        }
        for i in [2, 0] {
            let (expected, ty) = full
                .statistics()
                .ok_or_else(|| vortex_err!("missing fixture statistics"))?
                .get(if nested && i == 2 { 3 } else { i });
            let got = columns
                .get(i, ty, &session)
                .ok_or_else(|| vortex_err!("missing fixture statistics"))?;
            assert_eq!(expected.iter().count(), got.iter().count());
            for (a, b) in expected.iter().zip(got.iter()) {
                assert_eq!(a.aggregate_fn(), b.aggregate_fn());
                assert_eq!(a.value(), b.value());
            }
            if i == 2 {
                assert!(columns.fields[1].get().is_none());
                assert!(columns.fields[0].get().is_none());
            }
        }
    }
    Ok(())
}

#[test]
fn repeated_scans_bind_once_until_a_registry_changes() -> VortexResult<()> {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    register_default_encodings(&session);
    let batch = StructArray::from(vec![(
        Arc::new(Field::new("x", arrow_schema::DataType::Int32, false)),
        Arc::new(Int32Array::from(vec![4, 9, 2])) as ArrayRef,
    )]);
    let schema = Field::new(
        "",
        arrow_schema::DataType::Struct(batch.fields().clone()),
        false,
    );
    let array = session.arrow().from_arrow_array(Arc::new(batch), &schema)?;
    let mut out = ByteBufferMut::empty();
    block_on(|handle| async {
        session
            .clone()
            .with_handle(handle)
            .write_options()
            .disable_editions()
            .write(&mut out, array.to_array_stream())
            .await
    })?;
    let bytes = out.freeze();
    let store = Store::new(1 << 20);
    let mut reads = 0;
    let mut scan = |id| {
        let plan = crate::open(0, bytes.len() as u64, &session);
        let opened = Load::new(
            &plan,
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
                Ok(bytes.clone())
            },
            || unreachable!(),
        )?;
        opened
            .resident_zones(FieldOrdinal(0), &session)
            .ok_or_else(|| vortex_err!("missing zones"))
    };
    BINDS.set(0);
    SCHEMAS.set(0);
    let zones = scan(1)?;
    assert!(Arc::ptr_eq(&zones, &scan(1)?));
    assert_eq!((BINDS.get(), SCHEMAS.get()), (1, 1));
    assert!(!Arc::ptr_eq(&zones, &scan(2)?));
    assert_eq!((BINDS.get(), SCHEMAS.get()), (2, 1));
    scandal::session::register_scan_plugins(&session);
    assert!(!Arc::ptr_eq(&zones, &scan(1)?));
    assert_eq!((BINDS.get(), SCHEMAS.get(), reads), (3, 1, 2));
    Ok(())
}
