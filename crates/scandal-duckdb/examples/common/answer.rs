#[cfg(not(feature = "upstream"))]
use scandal_duckdb::{ExtractedValue as Cell, QueryResult};
#[cfg(feature = "upstream")]
use vortex_duckdb::duckdb::{ExtractedValue as Cell, QueryResult};
use vortex_error::{VortexResult, vortex_bail};

pub struct Answer {
    columns: u64,
    #[allow(dead_code, reason = "Only the native suite reports batch counts.")]
    pub batches: u64,
    pub rows: u64,
    pub cells: Vec<Cell>,
}

impl Answer {
    pub fn collect(result: QueryResult, qid: &str, engine: &str) -> VortexResult<Self> {
        let columns = result.column_count();
        let mut cells = Vec::new();
        let mut rows = 0;
        let mut batches = 0;
        for chunk in result {
            batches += 1;
            if chunk.column_count() as u64 != columns {
                vortex_bail!("{qid} {engine} inconsistent column count at row {rows}");
            }
            for i in 0..chunk.len() {
                for col in 0..chunk.column_count() {
                    let Some(value) = chunk.get_vector(col).get_value(i, chunk.len()) else {
                        vortex_bail!("{qid} {engine} missing value at row {rows}, column {col}");
                    };
                    let cell = value.extract();
                    if matches!(cell, Cell::Unsupported(_) | Cell::List(_)) {
                        vortex_bail!(
                            "{qid} {engine} unsupported cell at row {rows}, column {col}: {cell:?}"
                        );
                    }
                    cells.push(cell);
                }
                rows += 1;
            }
        }
        Ok(Self {
            columns,
            batches,
            rows,
            cells,
        })
    }

    pub fn verify(&self, actual: &Self, qid: &str, engine: &str) -> VortexResult<()> {
        if (self.rows, self.columns) != (actual.rows, actual.columns) {
            vortex_bail!(
                "{qid} {engine} produced {}x{}, native DuckDB produced {}x{}",
                actual.rows,
                actual.columns,
                self.rows,
                self.columns
            );
        }
        for (i, (a, b)) in self.cells.iter().zip(&actual.cells).enumerate() {
            if !same_value(a, b) {
                let index = i as u64;
                vortex_bail!(
                    "{qid} {engine} row {}, column {}: got {b:?}, native DuckDB returned {a:?}",
                    index / self.columns,
                    index % self.columns
                );
            }
        }
        Ok(())
    }
}

fn same_value(expected: &Cell, actual: &Cell) -> bool {
    match (expected, actual) {
        (Cell::Null, Cell::Null) => true,
        (Cell::Decimal(_, scale, x), Cell::Decimal(_, actual_scale, y)) => {
            scale == actual_scale && x == y
        }
        (Cell::Float(x), Cell::Float(y)) => close(f64::from(*x), f64::from(*y), 1e-6),
        (Cell::Double(x), Cell::Double(y)) => close(*x, *y, 1e-10),
        (Cell::TinyInt(x), Cell::TinyInt(y)) => x == y,
        (Cell::SmallInt(x), Cell::SmallInt(y)) => x == y,
        (Cell::Integer(x), Cell::Integer(y)) => x == y,
        (Cell::BigInt(x), Cell::BigInt(y)) => x == y,
        (Cell::HugeInt(x), Cell::HugeInt(y)) => x == y,
        (Cell::UTinyInt(x), Cell::UTinyInt(y)) => x == y,
        (Cell::USmallInt(x), Cell::USmallInt(y)) => x == y,
        (Cell::UInteger(x), Cell::UInteger(y)) => x == y,
        (Cell::UBigInt(x), Cell::UBigInt(y)) => x == y,
        (Cell::UHugeInt(x), Cell::UHugeInt(y)) => x == y,
        (Cell::Boolean(x), Cell::Boolean(y)) => x == y,
        (Cell::Varchar(x), Cell::Varchar(y)) => x == y,
        (Cell::Blob(x), Cell::Blob(y)) => x == y,
        (Cell::Date(x), Cell::Date(y)) => x == y,
        (Cell::Time(x), Cell::Time(y)) => x == y,
        (Cell::TimeNs(x), Cell::TimeNs(y)) => x == y,
        (Cell::TimestampNs(x), Cell::TimestampNs(y)) => x == y,
        (Cell::Timestamp(x), Cell::Timestamp(y)) => x == y,
        (Cell::TimestampMs(x), Cell::TimestampMs(y)) => x == y,
        (Cell::TimestampS(x), Cell::TimestampS(y)) => x == y,
        (Cell::TimestampTz(x), Cell::TimestampTz(y)) => x == y,
        (Cell::TimestampTzNs(x), Cell::TimestampTzNs(y)) => x == y,
        _ => false,
    }
}

// Parallel reductions can change summation order. Never apply a relative tolerance to infinity.
fn close(a: f64, b: f64, tolerance: f64) -> bool {
    a == b
        || (a.is_nan() && b.is_nan())
        || (a.is_finite() && b.is_finite() && (a - b).abs() <= tolerance * a.abs().max(1.0))
}
