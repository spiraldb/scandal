use std::collections::BTreeSet;

use super::*;

fn sample(seed: u64) -> (RecordBatch, Bytes) {
    let mut rng = Rng(seed);
    let n = 300 + rng.below(800);
    let ids = Int32Array::from_iter_values((0..n).map(|_| rng.below(100) as i32));
    let mut columns = vec![("id".to_string(), Arc::new(ids) as ArrayRef)];
    let types = types();
    for (i, dtype) in [
        DataType::Int64,
        DataType::Utf8,
        DataType::Float64,
        types[seed as usize % types.len()].clone(),
    ]
    .iter()
    .enumerate()
    {
        columns.push((format!("c{i}"), column(&mut rng, dtype, n, true)));
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let (bytes, _) = write(&mut rng, &batch);
    (plain(&batch), bytes)
}

#[test]
fn encodings_and_types() {
    let session = scandal_next::session::new_scan_session();
    let mut total = readers::Totals::default();
    let mut seen = BTreeSet::new();
    let (mut unindexed, mut multiple, mut mixed) = (0, 0, 0);
    for seed in 0..100 {
        let (batch, file) = sample(seed);
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        let groups = reader.metadata().row_groups();
        multiple += usize::from(groups.len() > 1);
        let chunks = groups.iter().flat_map(|g| g.columns());
        unindexed += usize::from(
            chunks
                .clone()
                .all(|c| c.offset_index_range().is_none() && c.column_index_range().is_none()),
        );
        for chunk in chunks {
            let encodings = scandal_next_parquet::data_page_encodings(chunk).collect::<Vec<_>>();
            mixed += usize::from(
                encodings.contains(&Encoding::RLE_DICTIONARY)
                    && encodings.contains(&Encoding::PLAIN),
            );
            for encoding in encodings {
                seen.insert(format!("{encoding:?}"));
            }
        }
        let mut rng = Rng(seed ^ 53);
        let filter = gt(col("id"), lit(rng.below(95) as i32));
        let mut projection = [1, 2, 3, 4];
        projection.rotate_left(rng.below(4));
        let want = expected(&batch, Some(&filter), &projection, &session);
        total.check(&mut rng, open, &file, &filter, &projection, &session, &want);
    }
    println!(
        "{total:?} {unindexed} unindexed, {multiple} multi-group, {mixed} mixed chunks, {seen:?}"
    );
    assert!(unindexed > 0 && multiple > 0 && mixed > 0);
    for encoding in [
        "PLAIN",
        "DELTA_BINARY_PACKED",
        "DELTA_BYTE_ARRAY",
        "DELTA_LENGTH_BYTE_ARRAY",
        "BYTE_STREAM_SPLIT",
        "RLE_DICTIONARY",
    ] {
        assert!(seen.contains(encoding), "{encoding}");
    }
}
