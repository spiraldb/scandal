//! Whether two arms gave the same, whatever the order and the cut of their batches.
use datafusion::arrow::array::{Array, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Float64Type, Int64Type, UInt64Type};
use datafusion::common::Result;
use datafusion::common::hash_utils::{RandomState, create_hashes};

use crate::advice::Tip;
use crate::cases::Check;

#[derive(Debug, Default, PartialEq)]
pub struct Answer {
    rows: u64,
    sums: Vec<i128>,
    pub(super) top: Vec<i64>,
}

impl Answer {
    pub fn of(batch: &RecordBatch, check: Check, last: &[Tip]) -> Result<Self> {
        let mut batch = batch.clone();
        // Recheck join filters. Top K ranks all candidates, including
        // rows handed over before the final strict cutoff.
        for tip in last.iter().filter(|_| !matches!(check, Check::Top(_))) {
            let hits = tip.expr.evaluate(&batch)?.into_array(batch.num_rows())?;
            batch = filter_record_batch(
                &batch,
                hits.as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("a filter"),
            )?;
        }
        let rows = batch.num_rows();
        let mut hashes = vec![0; rows];
        Ok(match check {
            Check::Limit(_) => {
                // The unordered URL scan can hand over any ten matches.
                let url = batch.column_by_name("URL").expect("V-limit projects URL");
                let strings = cast(url, &DataType::Utf8)?;
                assert!(
                    strings
                        .as_string::<i32>()
                        .iter()
                        .all(|s| s.is_some_and(|v| v.contains("google")))
                );
                Self {
                    rows: rows as u64,
                    ..Self::default()
                }
            }
            Check::Rows => {
                create_hashes(batch.columns(), &RandomState::with_seed(1), &mut hashes)?;
                Self {
                    rows: rows as u64,
                    sums: vec![hashes.iter().map(|hash| i128::from(*hash)).sum()],
                    top: vec![],
                }
            }
            Check::Sums(keys) => {
                create_hashes(
                    &batch.columns()[..keys],
                    &RandomState::with_seed(1),
                    &mut hashes,
                )?;
                let sums = batch.columns()[keys..]
                    .iter()
                    .map(|column| {
                        Ok(numbers(column)?.into_iter().zip(&hashes).fold(
                            0i128,
                            |sum, (value, hash)| {
                                sum.wrapping_add(value.wrapping_mul(i128::from(*hash) + 1))
                            },
                        ))
                    })
                    .collect::<Result<_>>()?;
                Self {
                    rows: 0,
                    sums,
                    top: vec![],
                }
            }
            Check::Top(_) => {
                let column = cast(
                    batch.column_by_name("EventTime").expect("top key"),
                    &DataType::Int64,
                )?;
                Self {
                    top: column
                        .as_primitive::<Int64Type>()
                        .iter()
                        .flatten()
                        .collect(),
                    ..Self::default()
                }
            }
        })
    }

    pub fn add(&mut self, part: Self, check: Check) {
        self.rows += part.rows;
        self.sums.resize(part.sums.len().max(self.sums.len()), 0);
        for (sum, more) in self.sums.iter_mut().zip(part.sums) {
            *sum = sum.wrapping_add(more)
        }
        self.top.extend(part.top);
        if let Check::Top(n) = check {
            self.top.sort_unstable();
            self.top.truncate(n)
        }
    }
}

fn numbers(column: &dyn Array) -> Result<Vec<i128>> {
    Ok(match column.data_type() {
        DataType::Decimal128(..) => column
            .as_primitive::<Decimal128Type>()
            .iter()
            .map(|v| v.unwrap_or(0))
            .collect(),
        DataType::Float64 => column
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.unwrap_or(0.0) as i128)
            .collect(),
        DataType::UInt64 => column
            .as_primitive::<UInt64Type>()
            .iter()
            .map(|v| v.unwrap_or(0).into())
            .collect(),
        _ => cast(column, &DataType::Int64)?
            .as_primitive::<Int64Type>()
            .iter()
            .map(|v| v.unwrap_or(0).into())
            .collect(),
    })
}
