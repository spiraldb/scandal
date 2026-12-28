use super::*;
use arrow_array::{ArrayRef, Int32Array, StringArray, StructArray};
use arrow_schema::Field;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::{WriteOptionsSessionExt, register_default_encodings};
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};

#[test]
fn projected_stats_match_the_file_reader() -> VortexResult<()> {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    register_default_encodings(&session);
    let batch = StructArray::from(vec![
        (
            Arc::new(Field::new("x", arrow_schema::DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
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
                .disable_editions();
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
            panic!()
        };
        let (DeserializeStep::Done(projected), Some(columns), _) =
            read(&bytes, len, session.clone())?
        else {
            panic!()
        };
        assert!(columns.fields.iter().all(|f| f.get().is_none()));
        assert_eq!(full.dtype(), projected.dtype());
        for i in [1, 0] {
            let (expected, ty) = full.statistics().unwrap().get(i);
            let got = columns.get(i, ty, &session).unwrap();
            assert_eq!(expected.iter().count(), got.iter().count());
            for (a, b) in expected.iter().zip(got.iter()) {
                assert_eq!(a.aggregate_fn(), b.aggregate_fn());
                assert_eq!(a.value(), b.value());
            }
            if i == 1 {
                assert!(columns.fields[0].get().is_none());
            }
        }
    }
    Ok(())
}
