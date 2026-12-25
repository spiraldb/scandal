#[allow(dead_code)]
mod common;
#[path = "nested/points.rs"]
mod points;
#[path = "nested/random.rs"]
mod random;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, Int32Array, ListArray, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use scandal::plan::FieldOrdinal;
use scandal_next::plan::{Plan, Span};
use scandal_next::scan::Stats;
use scandal_next_parquet::{open, open_projected};
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, lit, lt};
use vortex_session::VortexSession;

use common::{Rng, concat, expected, scan};

#[test]
fn list_states() {
    let session = scandal::session::new_scan_session();
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([
        None, Some(vec![]), Some(vec![None]), Some(vec![Some(4), None]),
    ]);
    let batch = RecordBatch::try_from_iter([("items", Arc::new(lists) as arrow_array::ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let file = writer.into_inner().unwrap().into();
    let (out, _) = scan(&mut Rng(0), open, &file, None, &[0], &session).unwrap();
    let want = expected(&batch, None, &[0], &session);
    assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
}

fn project(
    file: &Bytes, leaves: Vec<usize>, columns: Vec<usize>, filter: &Expression,
    session: &VortexSession, rng: &mut Rng,
) -> VortexResult<(Vec<vortex_array::ArrayRef>, Stats, Vec<Span>)> {
    let cell = open_projected(0, file.len() as u64, session, leaves);
    let resolved = common::resolve(cell.erase().as_ref(), file)?;
    let plan = resolved.downcast_ref::<Arc<Plan>>().unwrap().clone();
    let paths = columns.into_iter().map(|i| FieldOrdinal(i).into()).collect();
    let mut spans = vec![];
    let (batches, stats) = common::run(|span| spans.push(span), rng, plan, std::slice::from_ref(file),
        Some(filter), paths, None, session)?;
    Ok((batches.into_iter().map(|b| b.array).collect(), stats, spans))
}

#[test]
fn child_path_masks_null_ancestors() {
    let session = scandal::session::new_scan_session();
    let batch = random::table(&mut Rng(55), 200);
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let path = scandal_next::fields::Path::from(&[FieldOrdinal(1), FieldOrdinal(1)][..]);
    let (out, _) = common::scan_paths(&mut Rng(2), open, &file, None, vec![path], &session).unwrap();
    let pair = batch.column(1).as_struct();
    assert!((1..pair.len()).contains(&pair.null_count()));
    let y = pair.column(1).as_primitive::<Int32Type>();
    let masked = Int32Array::from_iter(y.iter().enumerate().map(|(i, v)| if pair.is_valid(i) { v } else { None }));
    let reference = RecordBatch::try_from_iter([("y", Arc::new(masked) as arrow_array::ArrayRef)]).unwrap();
    let want = expected(&reference, None, &[0], &session);
    assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
}

#[test]
fn validity_and_projected_child_share_one_chunk() {
    let session = scandal::session::new_scan_session();
    let batch = random::table(&mut Rng(55), 200);
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new("pad".into(), "x".repeat(65536))]))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let meta = ParquetMetaDataReader::new().parse_and_finish(&file).unwrap();
    let filter = lt(col("id"), lit(201_i32));
    let (out, stats, spans) = project(&file, vec![0, 2], vec![1], &filter, &session, &mut Rng(3)).unwrap();
    assert_eq!(out.iter().map(|a| a.len()).sum::<usize>(), 200);
    let hits = |i| {
        let (start, len) = meta.row_group(0).column(i).byte_range();
        spans.iter().filter(|s| s.offset < start + len && start < s.offset + u64::from(s.len)).count()
    };
    assert_eq!((hits(1), hits(2)), (0, 1));
    assert_eq!(stats.bytes_overlapping, 0);
}
