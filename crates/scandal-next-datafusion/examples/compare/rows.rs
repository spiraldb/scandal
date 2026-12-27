//! Compare the same formatted cells without leaving millions of freed small
//! allocations for the next timed query to consolidate.
use std::io::Write;
use std::ops::Range;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::Result;

#[derive(Debug, Default)]
pub(super) struct Rows {
    bytes: Vec<u8>,
    order: Vec<Range<usize>>,
}

impl Rows {
    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn sort_unstable(&mut self) {
        self.order
            .sort_unstable_by(|a, b| self.bytes[a.clone()].cmp(&self.bytes[b.clone()]));
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.order.iter().map(|r| &self.bytes[r.clone()])
    }

    pub fn write(&self, path: std::ffi::OsString) -> std::io::Result<()> {
        let mut file = std::io::BufWriter::new(std::fs::File::create(path)?);
        for row in self.iter() {
            file.write_all(&(row.len() as u64).to_le_bytes())?;
            file.write_all(row)?;
        }
        file.flush()
    }

    pub fn first(&self) -> Option<Vec<Option<&str>>> {
        let mut row = self.iter().next()?;
        let mut cells = Vec::new();
        while !row.is_empty() {
            let (length, rest) = row.split_at(8);
            let n = u64::from_le_bytes(length.try_into().ok()?);
            row = rest;
            cells.push(if n == u64::MAX {
                None
            } else {
                let (cell, rest) = row.split_at(n as usize);
                row = rest;
                Some(std::str::from_utf8(cell).ok()?)
            });
        }
        Some(cells)
    }
}

impl PartialEq for Rows {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

/// Length prefixes preserve cell boundaries, empty values and nulls.
/// Sums of floats depend on input order, so retain the original rounding.
pub(super) fn rows(batches: &[RecordBatch]) -> Result<Rows> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = Rows::default();
    out.order
        .reserve(batches.iter().map(RecordBatch::num_rows).sum());
    let bytes = &mut out.bytes;
    for batch in batches {
        let formats = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            let start = bytes.len();
            for (column, format) in batch.columns().iter().zip(&formats) {
                let at = bytes.len();
                bytes.extend_from_slice(&u64::MAX.to_le_bytes());
                if column.is_null(row) {
                    continue;
                }
                let value = format.value(row);
                if column.data_type() == &DataType::Float64 {
                    write!(
                        bytes,
                        "{:.9e}",
                        value.to_string().parse::<f64>().expect("a float")
                    )?;
                } else {
                    write!(bytes, "{value}")?;
                }
                let n = (bytes.len() - at - 8) as u64;
                bytes[at..at + 8].copy_from_slice(&n.to_le_bytes());
            }
            out.order.push(start..bytes.len());
        }
    }
    Ok(out)
}
