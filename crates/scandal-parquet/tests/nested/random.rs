use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StructBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type};
use arrow_array::{Array, ArrayRef, BooleanArray, Int32Array, RecordBatch};
use arrow_array::{ListArray, StringArray, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use scandal::plan::FieldOrdinal;
use scandal::plan::{Children, Plan, Shape};
use scandal::scan::Wanted;
use scandal_parquet::open_projected;
use vortex_expr::{col, lit, lt};
use vortex_session::VortexSession;

use super::project;
use crate::common::{Rng, concat, expected, resolve, run};

fn pair() -> StructBuilder {
    StructBuilder::from_fields(
        vec![
            Field::new("x", DataType::Int32, true),
            Field::new("y", DataType::Int32, true),
        ],
        0,
    )
}

fn append(pair: &mut StructBuilder, rng: &mut Rng, valid: bool) {
    for i in 0..2 {
        let value = (rng.below(4) != 0).then(|| rng.next() as i32);
        pair.field_builder::<Int32Builder>(i)
            .unwrap()
            .append_option(value);
    }
    pair.append(valid);
}

// Physical leaves are id, s.x, s.y, pairs[].x, pairs[].y, deep[][], key, value.
pub(super) fn table(rng: &mut Rng, rows: usize) -> RecordBatch {
    let mut s = pair();
    let mut pairs = ListBuilder::new(pair());
    let mut deep = ListBuilder::new(ListBuilder::new(Int32Builder::new()));
    let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    let nulls = rng.pick(&[0, 1, 30, 99, 100]);
    let width = rng.pick(&[1, 3, 7]);
    for _ in 0..rows {
        let valid = rng.below(100) >= nulls;
        append(&mut s, rng, valid);
        let len = if valid { rng.below(width) } else { 0 };
        for key in 0..len {
            let present = rng.below(3) != 0;
            append(pairs.values(), rng, present);
            if present {
                for _ in 0..rng.below(4) {
                    deep.values()
                        .values()
                        .append_option((rng.below(3) != 0).then(|| rng.next() as i32));
                }
            }
            deep.values().append(present);
            map.keys().append_value(key as i32);
            map.values()
                .append_option(present.then(|| rng.next() as i32));
        }
        pairs.append(valid);
        deep.append(valid);
        map.append(valid).unwrap();
    }
    let sorted = rng.below(2) == 0;
    let ids = (0..rows).map(|i| {
        if sorted {
            i as i32
        } else {
            rng.below(rows) as i32
        }
    });
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(ids)) as ArrayRef,
        ),
        ("s", Arc::new(s.finish())),
        ("pairs", Arc::new(pairs.finish())),
        ("deep", Arc::new(deep.finish())),
        ("m", Arc::new(map.finish())),
    ])
    .unwrap()
}

#[test]
fn compacted_map_keeps_list_view_entries() {
    check_nested(2..3);
}

#[test]
fn random_nested() {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(500, |s| s.parse().unwrap());
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    assert!(check_nested(first..first + cases) > 0);
}

fn check_nested(seeds: std::ops::Range<u64>) -> usize {
    let session = scandal::session::new_scan_session();
    let mut indexed = 0;
    for seed in seeds {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 47, 193]);
        let batch = table(&mut rng, rows);
        // A nullable event owns a required vector and an optional map.
        // Locations have two independent lists beside a dictionary leaf.
        let extended = seed % 2 == 0;
        let batch = if extended {
            let text = StringArray::from_iter(
                (0..rows).map(|i| (i % 5 != 0).then(|| format!("event {i} λ").repeat(128))),
            );
            let record = |children: [(&str, ArrayRef, bool); 3]| {
                let (schema, arrays, len) = RecordBatch::try_from_iter_with_nullable(children)
                    .unwrap()
                    .into_parts();
                StructArray::new(
                    schema.fields().clone(),
                    arrays,
                    Some(NullBuffer::from_iter((0..len).map(|i| i % 7 != 0))),
                )
            };
            let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(
                (0..rows).map(|i| Some((0..128).map(move |j| Some((i + j) as f32)))),
            );
            let event = record([
                ("body", Arc::new(text), true),
                ("vector", Arc::new(vectors), false),
                ("tags", Arc::clone(batch.column(4)), true),
            ]);
            let deep = batch.column(3).as_list::<i32>();
            let lines = deep.values();
            let names = StringArray::from_iter_values(
                (0..lines.len()).map(|i| format!("location {}", i % 7)),
            );
            let addresses = ListArray::from_iter_primitive::<Int32Type, _, _>(
                (0..lines.len()).map(|i| (i % 3 != 0).then(|| (0..(i % 5) as i32).map(Some))),
            );
            let locations = record([
                ("name", Arc::new(names), false),
                ("lines", Arc::clone(lines), true),
                ("addresses", Arc::new(addresses), true),
            ]);
            let trace = ListArray::new(
                Arc::new(Field::new_list_field(locations.data_type().clone(), true)),
                deep.offsets().clone(),
                Arc::new(locations),
                deep.nulls().cloned(),
            );
            let (schema, arrays, _) = batch.into_parts();
            let fields = schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .zip(arrays);
            RecordBatch::try_from_iter(fields.chain([
                ("event", Arc::new(event) as ArrayRef),
                ("trace", Arc::new(trace)),
            ]))
            .unwrap()
        } else {
            batch
        };
        let mut layout = Rng(seed);
        let props = WriterProperties::builder()
            .set_dictionary_enabled(rng.below(2) == 0)
            .set_compression(rng.pick(&[Compression::SNAPPY, Compression::UNCOMPRESSED]))
            .set_writer_version(rng.pick(&[WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0]))
            .set_dictionary_page_size_limit(layout.pick(&[64, 1 << 20]))
            .set_statistics_enabled(
                layout.pick(&[EnabledStatistics::Page, EnabledStatistics::Chunk]),
            )
            .set_offset_index_disabled(rng.below(2) == 0)
            .set_max_row_group_row_count(Some(rng.pick(&[31, 250])))
            .set_data_page_row_count_limit(11)
            .set_write_batch_size(5)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let file = Bytes::from(writer.into_inner().unwrap());

        let mut leaves = vec![0];
        for base in [1, 3] {
            let mask = rng.below(4);
            leaves.extend((0..2).filter(|i| mask & (1 << i) != 0).map(|i| base + i));
        }
        leaves.extend((rng.below(2) == 0).then_some(5));
        if leaves.len() == 1 || rng.below(2) == 0 {
            leaves.extend([6, 7]);
        }
        if extended {
            leaves.extend(8..12);
            leaves.extend((layout.below(3) != 0).then_some(12));
            leaves.push(13);
            leaves.extend((layout.below(2) == 0).then_some(14));
        }
        let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        let mask = ProjectionMask::leaves(builder.parquet_schema(), leaves.iter().copied());
        let mut reader = builder
            .with_projection(mask)
            .with_batch_size(rows)
            .build()
            .unwrap();
        let reference = reader.next().unwrap().unwrap();
        assert_eq!(reference.num_rows(), rows);
        let cutoff = rng.below(rows + 1) as i32;
        let ids = reference.column(0).as_primitive::<Int32Type>();
        let keep = BooleanArray::from_iter(ids.iter().map(|id| id.map(|v| v < cutoff)));
        let filtered = filter_record_batch(&reference, &keep).unwrap();
        let columns: Vec<_> = (1..reference.num_columns()).collect();
        let want = expected(&filtered, None, &columns, &session);
        let predicate = lt(col("id"), lit(cutoff));
        let (out, _, _) = project(
            &file,
            leaves.clone(),
            columns.clone(),
            &predicate,
            &session,
            &mut rng,
        )
        .unwrap_or_else(|e| panic!("seed {seed}, leaves {leaves:?}: {e}"));
        let got = concat(out, &want, &session);
        assert_eq!(
            got.as_ref(),
            want.as_ref(),
            "seed {seed}, leaves {leaves:?}"
        );

        // Tiny files are resident in the footer, so the policy normally keeps
        // the coarse alternative. Also exercise the indexed one when offered.
        let cell = open_projected(0, file.len() as u64, &session, leaves.clone());
        let plan = resolve(&cell, &file, &mut rng, &session).unwrap();
        if let Some(paged) = refined(&plan, &file, &mut rng, &session) {
            indexed += 1;
            let paths = columns
                .into_iter()
                .map(|i| FieldOrdinal(i).into())
                .collect();
            let (out, _) = run(
                |_| {},
                &mut rng,
                paged,
                &[file],
                Some(&predicate),
                paths,
                Wanted::All,
                &session,
            )
            .unwrap_or_else(|e| panic!("refined seed {seed}, leaves {leaves:?}: {e}"));
            let got = concat(out.into_iter().map(|b| b.array).collect(), &want, &session);
            assert_eq!(
                got.as_ref(),
                want.as_ref(),
                "refined seed {seed}, leaves {leaves:?}"
            );
        }
    }
    indexed
}

fn refined(plan: &Plan, file: &Bytes, rng: &mut Rng, session: &VortexSession) -> Option<Arc<Plan>> {
    let Shape::Concat { row_ends, .. } = plan.shape() else {
        panic!("file")
    };
    let mut groups = vec![];
    let mut changed = false;
    for i in 0..row_ends.len() {
        let group = plan.get(i).unwrap();
        let mut columns = vec![];
        for j in 0..group.dtype().as_struct_fields().nfields() {
            let field = group.field(j).unwrap();
            if j != 0
                && let Some(index) = field.refinement()
            {
                columns.push(resolve(index, file, rng, session).unwrap());
                changed = true;
            } else {
                columns.push(field);
            }
        }
        groups.push(Arc::new(
            Plan::structure(
                group.rows(),
                group.dtype().clone(),
                Children::resident(columns),
                None,
            )
            .unwrap(),
        ));
    }
    changed.then(|| Arc::new(Plan::concat(plan.dtype().clone(), groups).unwrap()))
}
