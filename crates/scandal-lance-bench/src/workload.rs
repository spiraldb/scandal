//! A time-ordered event log with scattered tenant keys and a wide payload.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use arrow58::error::ArrowError;
use arrow58::record_batch::{RecordBatch, RecordBatchIterator};
use lance::Dataset;
use lance::dataset::WriteParams;
use lance_file::version::LanceFileVersion;

use crate::Result;

const COLUMNS: [&str; 23] = [
    "id", "tenant", "body", "value_0", "value_1", "value_2", "value_3", "value_4", "value_5",
    "value_6", "value_7", "value_8", "value_9", "value_10", "value_11", "value_12", "value_13",
    "value_14", "value_15", "i", "f", "fsl", "blob",
];

fn number(id: i64, column: usize) -> i64 {
    match column {
        0 => id,
        1 => (id * 619) % 1000,
        _ => {
            let x = id
                .wrapping_mul(0x517cc1b727220a95)
                .rotate_left(u32::try_from(column).unwrap_or_default());
            x.wrapping_mul(0x2545f4914f6cdd1d)
        }
    }
}

fn body(id: i64) -> String {
    format!("GET /tenant/{}/events/{id:016x} HTTP/1.1", number(id, 1))
}

// Generate the same logical values directly in each Arrow version. Rebuilding
// from the output IDs lets the oracle check arbitrary batch and row orders.
macro_rules! values {
    ($method:ident, $arrow:ident) => {
        fn $method(i: usize, ids: impl Iterator<Item = i64>) -> $arrow::array::ArrayRef {
            match i {
                2 => Arc::new($arrow::array::StringArray::from_iter_values(ids.map(body))),
                19 => Arc::new($arrow::array::Int32Array::from_iter_values(
                    ids.map(|id| i32::try_from(id % 1_000_000).unwrap_or_default()),
                )),
                20 => Arc::new($arrow::array::Float32Array::from_iter_values(
                    ids.map(|id| id as f32),
                )),
                21 => Arc::new($arrow::array::FixedSizeListArray::from_iter_primitive::<
                    $arrow::datatypes::Float32Type,
                    _,
                    _,
                >(
                    ids.map(|id| Some([Some(id as f32), Some(-(id as f32))])),
                    2,
                )),
                22 => Arc::new($arrow::array::BinaryArray::from_iter_values(
                    ids.map(|id| id.to_le_bytes()),
                )),
                _ => Arc::new($arrow::array::Int64Array::from_iter_values(
                    ids.map(|id| number(id, i)),
                )),
            }
        }
    };
}

values!(native_values, arrow58);
values!(scandal_values, arrow);

fn batch(start: i64, end: i64) -> std::result::Result<RecordBatch, ArrowError> {
    RecordBatch::try_from_iter(
        COLUMNS
            .iter()
            .enumerate()
            .map(|(i, name)| (*name, native_values(i, start..end))),
    )
}

pub async fn write(uri: &str, rows: i64, rows_per_file: usize) -> Result<()> {
    let batches = (0..rows)
        .step_by(8192)
        .map(move |i| batch(i, (i + 8192).min(rows)));
    let reader = RecordBatchIterator::new(batches, batch(0, 1)?.schema());
    Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_stable_row_ids: false,
            max_rows_per_file: rows_per_file,
            ..Default::default()
        }),
    )
    .await?;
    Ok(())
}

pub struct Query {
    pub name: &'static str,
    pub columns: &'static [usize],
    pub offsets: Option<Vec<u64>>,
    pub limit: Option<i64>,
    pub filter: Option<(usize, i64)>,
}

impl Query {
    pub fn sparse_offsets(rows: i64) -> Vec<u64> {
        // One deterministic pseudo-random position per 1K rows. Sorted,
        // distinct offsets have identical semantics for take and RowRestriction.
        (0..rows)
            .step_by(1024)
            .map(|base| {
                let offset = number(base + 1, 16).rem_euclid((rows - base).min(1024));
                (base + offset).unsigned_abs()
            })
            .collect()
    }

    pub fn output_field(&self) -> Field {
        let fields = self
            .columns
            .iter()
            .map(|&i| {
                let array = scandal_values(i, std::iter::empty());
                Field::new(COLUMNS[i], array.data_type().clone(), false)
            })
            .collect();
        Field::new("", DataType::Struct(fields), false)
    }

    pub fn cases(rows: i64, offsets: Vec<u64>) -> [Self; 8] {
        const WIDE: &[usize] = &[
            0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
        ];
        [
            Self {
                name: "sparse_take",
                columns: &[0, 2, 3],
                offsets: Some(offsets),
                limit: None,
                filter: None,
            },
            Self {
                offsets: None,
                limit: None,
                name: "narrow",
                columns: &[0, 3],
                filter: None,
            },
            Self {
                offsets: None,
                limit: None,
                name: "lance_mixed",
                columns: &[0, 2, 19, 20, 21, 22],
                filter: None,
            },
            Self {
                offsets: None,
                limit: None,
                name: "wide",
                columns: WIDE,
                filter: None,
            },
            Self {
                offsets: None,
                limit: None,
                name: "clustered_1pct",
                columns: WIDE,
                filter: Some((0, rows / 100)),
            },
            Self {
                offsets: None,
                limit: None,
                name: "scattered_0.1pct",
                columns: WIDE,
                filter: Some((1, 1)),
            },
            Self {
                offsets: None,
                limit: Some(100),
                name: "selective_limit",
                columns: WIDE,
                filter: Some((1, 100)),
            },
            Self {
                offsets: None,
                limit: None,
                name: "scattered_50pct",
                columns: &[0, 2, 3],
                filter: Some((1, 500)),
            },
        ]
    }

    pub fn names(&self) -> Vec<&'static str> {
        self.columns.iter().map(|&i| COLUMNS[i]).collect()
    }

    pub fn predicate(&self) -> Option<(&'static str, i64)> {
        self.filter.map(|(i, bound)| (COLUMNS[i], bound))
    }

    fn matches(&self, id: i64) -> bool {
        self.filter.is_none_or(|(i, bound)| number(id, i) < bound)
    }
}

// Both Arrow versions expose these methods. Validate values directly, with no
// FFI round trip or dependence on how each engine partitions or orders rows.
macro_rules! verify_batches {
    ($method:ident, $arrow:ident, $values:ident) => {
        impl Query {
            pub fn $method(
                &self,
                batches: &[$arrow::record_batch::RecordBatch],
                rows: i64,
            ) -> Result<()> {
                let mut seen = vec![false; usize::try_from(rows)?];
                let names = self.names();
                let mut position = 0;
                for batch in batches {
                    assert_eq!(batch.num_columns(), names.len());
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<$arrow::array::Int64Array>()
                        .ok_or("missing IDs")?;
                    for id in ids.values() {
                        if let Some(offsets) = &self.offsets {
                            assert_eq!(offsets[position], u64::try_from(*id)?);
                            position += 1;
                        }
                        let slot = &mut seen[usize::try_from(*id)?];
                        assert!(
                            !*slot && self.matches(*id),
                            "unexpected or duplicate row {id}"
                        );
                        *slot = true;
                    }
                    for (pos, &i) in self.columns.iter().enumerate() {
                        let array = batch.column(pos);
                        assert_eq!(batch.schema().field(pos).name(), names[pos]);
                        assert_eq!(array.null_count(), 0);
                        let expected = $values(i, ids.values().iter().copied());
                        assert_eq!(array.data_type(), expected.data_type(), "{}", names[pos]);
                        assert!(
                            array.as_ref() == expected.as_ref(),
                            "wrong values in {}",
                            names[pos]
                        );
                    }
                }
                let expected = self.offsets.as_ref().map_or_else(
                    || (0..rows).filter(|&id| self.matches(id)).count(),
                    Vec::len,
                );
                let limit = usize::try_from(self.limit.unwrap_or(rows))?;
                assert_eq!(seen.into_iter().filter(|&s| s).count(), expected.min(limit));
                Ok(())
            }
        }
    };
}

verify_batches!(verify_native, arrow58, native_values);
verify_batches!(verify_scandal, arrow, scandal_values);
