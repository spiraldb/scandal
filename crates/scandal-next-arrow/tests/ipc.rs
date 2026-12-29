#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
#[path = "../../scandal-next/tests/support/image.rs"]
mod image;
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{DictionaryArray, Int8Array, Int64Array, RecordBatch, StructArray};
use arrow_cast::cast;
use arrow_ipc::{root_as_footer, writer::FileWriter};
use arrow_schema::DataType;
use scandal_next::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::{Directory, Span};
use scandal_next::scan::{Query as ScanQuery, Wanted};
use scandal_next::seam::Object;
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_expr::{col, gt, lit};

#[test]
fn ipc_batches_with_a_filtered_limit() {
    run(Arc::new(Int64Array::from(vec![2, 5, 8])));
}

#[test]
fn dictionary_values_and_null_codes() {
    let keys = Int8Array::from(vec![None, Some(0), Some(1)]);
    let values = Arc::new(Int64Array::from(vec![5, 8]));
    run(Arc::new(
        DictionaryArray::<Int8Type>::try_new(keys, values).unwrap(),
    ));
}

fn run(column: arrow_array::ArrayRef) {
    let mut bytes = vec![];
    let batch = RecordBatch::try_from_iter([("x", column)]).unwrap();
    let mut writer = FileWriter::try_new(&mut bytes, &batch.schema()).unwrap();
    for _ in 0..3 {
        writer.write(&batch).unwrap()
    }
    writer.finish().unwrap();
    drop(writer);
    let trailer = bytes.len() - 10;
    let len = u32::from_le_bytes(bytes[trailer..trailer + 4].try_into().unwrap()) as usize;
    let footer = root_as_footer(&bytes[trailer - len..trailer]).unwrap();
    let header = footer.recordBatches().unwrap().get(1).offset() as usize;
    // Split the input inside the footer and inside a record header.
    for start in [trailer, trailer - len / 2, header + 1, 0] {
        scan_suffix(&bytes, &batch, start);
    }
}

fn scan_suffix(bytes: &[u8], batch: &RecordBatch, start: usize) {
    let session = scandal_next::session::new_scan_session();
    let dtype = session.arrow().from_arrow_schema(&batch.schema()).unwrap();
    let scan = ScanQuery {
        rows: None,
        filter: Some(gt(col("x"), lit(3i64)).bind(&dtype).unwrap()),
        emit: Path::project(&dtype, vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true,
        wanted: Wanted::First(3),
    };
    let tail = Span {
        object: 0,
        offset: start as u64,
        len: (bytes.len() - start) as u32,
    };
    let file = scandal_next::format::FileFormat::open(&scandal_next_arrow::Arrow, tail, &session);
    let plan = Arc::new(Directory::plan(dtype, vec![file]));
    let sources = vec![Object {
        name: b"file".to_vec(),
        revision: b"1".to_vec(),
    }];
    let setup = image::Setup {
        sources,
        pick: Some(&mut |n| n - 1),
        ..Default::default()
    };
    let mut first = true;
    let result = image::scan(plan, scan, &session, setup, |name, s| {
        if first {
            assert_eq!(s, tail.offset..bytes.len() as u64);
            first = false;
        } else {
            assert!(s.end <= tail.offset, "reread {s:?} of {tail:?}");
        }
        assert_eq!(
            (name.name.as_slice(), name.revision.as_slice()),
            (&b"file"[..], &b"1"[..])
        );
        Ok(bytes[s.start as usize..s.end as usize].to_vec().into())
    })
    .unwrap();
    let mut out = vec![];
    let mut ctx = session.create_execution_ctx();
    for batch in result.batches {
        let array = batch.array.execute_arrow(None, &mut ctx).unwrap();
        let root = array.as_any().downcast_ref::<StructArray>().unwrap();
        out.extend_from_slice(
            cast(root.column(0), &DataType::Int64)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    assert_eq!(out, [5, 8, 5]);
}
