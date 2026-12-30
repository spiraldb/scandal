#[path = "../../../../../scandal/tests/support/image.rs"]
mod image;

use super::super::predicate::{CODES, PLAIN};
use super::*;
use scandal::plan::Emit;
use scandal::scan::{Query, Wanted};
use scandal::seam::load;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::ByteBuffer;
use vortex_expr::{col, gt, lit, root};

#[test]
fn scan_tests_the_page_once_before_projecting_small_batches() -> VortexResult<()> {
    let values = (0..4097)
        .map(|i| (i % 7 != 0).then_some(i % 19))
        .collect::<Vec<Option<i64>>>();
    let input = Arc::new(Int64Array::from(values.clone())) as ArrowArrayRef;
    let batch = RecordBatch::try_from_iter([("x", input)]).unwrap();
    let session = new_scan_session();
    for dictionary in [true, false] {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_encoding(Encoding::PLAIN)
            .set_compression(Compression::ZSTD(Default::default()))
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let cell = crate::open(0, bytes.len() as u64, &session);
        let plan = load(&cell, &session, |s| {
            let start = s.offset as usize;
            Ok(ByteBuffer::from(bytes.slice(start..start + s.len as usize)))
        })?;
        let setup = image::Setup {
            sources: image::one(b"filter"),
            batch: 31,
            ..Default::default()
        };
        let query = Query {
            rows: None,
            filter: Some(gt(col("x"), lit(3i64)).bind(plan.dtype())?),
            emit: Emit::Project(root().bind(plan.dtype())?),
            ordered: true,
            wanted: Wanted::All,
        };
        CODES.set(0);
        PLAIN.set(0);
        let out = image::scan(Arc::clone(&plan), query, &session, setup, |_, r| {
            Ok(ByteBuffer::from(
                bytes.slice(r.start as usize..r.end as usize),
            ))
        })?;
        assert!(out.batches.len() > 1);
        let mut ctx = session.create_execution_ctx();
        let mut got = vec![];
        for batch in out.batches {
            let rows = batch.array.execute::<StructArray>(&mut ctx)?;
            let x = rows
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            got.extend_from_slice(x.as_slice::<i64>());
        }
        assert!(
            got.into_iter()
                .eq(values.iter().flatten().copied().filter(|&v| v > 3))
        );
        let tested = if dictionary {
            CODES.take()
        } else {
            PLAIN.take()
        };
        assert_eq!(
            tested,
            values.iter().flatten().count(),
            "dictionary={dictionary}"
        );
    }
    Ok(())
}
