//! Registering a table's objects for I/O, and the helpers registration and scans share.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::common::stats::Precision;
use datafusion::common::{
    ColumnStatistics, DataFusionError, Result as DFResult, ScalarValue, Statistics,
};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use rustc_hash::FxHashMap;

use scandal::operator::scan::{Cardinality, ColumnFacts};
use scandal::plan::FieldOrdinal;
use scandal::plan::LazyNode;
use vortex_error::VortexError;

use super::ScandalObjectEntry;

pub async fn resolve_entry_size(
    store: &Arc<dyn ObjectStore>,
    entry: ScandalObjectEntry,
) -> DFResult<ScandalObjectEntry> {
    if entry.size().is_some() && entry.revision().is_pinned() {
        return Ok(entry);
    }
    let meta = store
        .head(entry.path())
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    entry.checked_metadata(&meta)
}

impl ScandalObjectEntry {
    pub(super) fn checked_metadata(self, meta: &object_store::ObjectMeta) -> DFResult<Self> {
        if let Some(expected) = self.size()
            && expected != meta.size
        {
            return Err(DataFusionError::Plan(format!(
                "object size changed for {} (expected {expected}, found {})",
                self.path(),
                meta.size
            )));
        }
        Ok(self.with_metadata(meta))
    }
}

/// Maps `VortexError` to `DataFusionError::External`.
pub(crate) fn vortex_to_df_err(err: VortexError) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

pub(super) fn normalize_exposed_schema(schema: &SchemaRef) -> SchemaRef {
    let mut changed = false;
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => {
                changed = true;
                Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View))
            }
            DataType::Binary | DataType::LargeBinary => {
                changed = true;
                Arc::new(f.as_ref().clone().with_data_type(DataType::BinaryView))
            }
            _ => Arc::clone(f),
        })
        .collect();
    if changed {
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    } else {
        Arc::clone(schema)
    }
}

/// Builds DataFusion [`Statistics`] with uncompressed Arrow primitive byte widths (leaving
/// `total_byte_size` `Precision::Absent` for variable-width schemas so `JoinSelection` falls back
/// to row counts, matching DataFusion's `ParquetSource` and avoiding pre-projection `FilterExec`
/// byte-size inflation on queries like TPC-H Q12) and exact file-level integer/date `[min, max]`
/// + `null_count = 0` bounds.
pub(crate) fn build_schema_statistics(
    schema: &Schema,
    projection: Option<&[usize]>,
    rows: Cardinality,
    column_facts: &FxHashMap<FieldOrdinal, ColumnFacts>,
    has_deletes: bool,
) -> Statistics {
    let rows_usize = usize::try_from(rows.rows()).unwrap_or(usize::MAX);
    let fixed_row_width: Option<usize> = schema.fields().iter().try_fold(0usize, |acc, f| {
        f.data_type().primitive_width().map(|w| acc + w)
    });
    let total_byte_size = match fixed_row_width {
        Some(w) => Precision::Exact(rows_usize.saturating_mul(w)),
        None => Precision::Absent,
    };

    let mut col_stats = Vec::with_capacity(schema.fields().len());
    for (slot, field) in schema.fields().iter().enumerate() {
        let tbl_idx = projection
            .and_then(|p| p.get(slot).copied())
            .unwrap_or(slot);
        if !has_deletes
            && let Some((lo, hi)) = column_facts
                .get(&FieldOrdinal(tbl_idx))
                .and_then(|f| f.non_null_extrema())
            && let (Some(lo_sv), Some(hi_sv)) = (
                i64_to_df_scalar(lo, field.data_type()),
                i64_to_df_scalar(hi, field.data_type()),
            )
        {
            col_stats.push(ColumnStatistics {
                null_count: Precision::Exact(0),
                max_value: Precision::Exact(hi_sv),
                min_value: Precision::Exact(lo_sv),
                sum_value: Precision::Absent,
                distinct_count: Precision::Absent,
                byte_size: Precision::Absent,
            });
        } else {
            col_stats.push(ColumnStatistics::new_unknown());
        }
    }

    let mut stats = Statistics {
        num_rows: Precision::Exact(rows_usize),
        total_byte_size,
        column_statistics: col_stats,
    };
    if matches!(rows, Cardinality::Estimate(_)) {
        stats = stats.to_inexact();
    }
    stats
}

pub(super) fn i64_to_df_scalar(val: i64, dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Int8 => i8::try_from(val).ok().map(|v| ScalarValue::Int8(Some(v))),
        DataType::Int16 => i16::try_from(val).ok().map(|v| ScalarValue::Int16(Some(v))),
        DataType::Int32 => i32::try_from(val).ok().map(|v| ScalarValue::Int32(Some(v))),
        DataType::Date32 => i32::try_from(val)
            .ok()
            .map(|v| ScalarValue::Date32(Some(v))),
        DataType::Int64 => Some(ScalarValue::Int64(Some(val))),
        DataType::Date64 => Some(ScalarValue::Date64(Some(val))),
        DataType::Timestamp(TimeUnit::Second, tz) => {
            Some(ScalarValue::TimestampSecond(Some(val), tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            Some(ScalarValue::TimestampMillisecond(Some(val), tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            Some(ScalarValue::TimestampMicrosecond(Some(val), tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            Some(ScalarValue::TimestampNanosecond(Some(val), tz.clone()))
        }
        DataType::UInt8 => u8::try_from(val).ok().map(|v| ScalarValue::UInt8(Some(v))),
        DataType::UInt16 => u16::try_from(val)
            .ok()
            .map(|v| ScalarValue::UInt16(Some(v))),
        DataType::UInt32 => u32::try_from(val)
            .ok()
            .map(|v| ScalarValue::UInt32(Some(v))),
        _ => None,
    }
}

/// Combine each column over the complete registered snapshot. A file
/// missing a statistic makes only that fact unavailable.
pub(super) fn extract_column_facts(
    schema: &Schema,
    files: &[Arc<dyn LazyNode>],
) -> Arc<FxHashMap<FieldOrdinal, ColumnFacts>> {
    let mut out = FxHashMap::default();
    for col in 0..schema.fields().len() {
        let field = FieldOrdinal(col);
        if let Some(facts) = files
            .iter()
            .map(|node| ColumnFacts::of_node(node.as_ref(), field))
            .reduce(ColumnFacts::concat)
        {
            out.insert(field, facts);
        }
    }
    Arc::new(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_scalar_conversion_preserves_unit_and_timezone() {
        for (dt, expected) in [
            (
                DataType::Timestamp(TimeUnit::Second, None),
                ScalarValue::TimestampSecond(Some(100), None),
            ),
            (
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                ScalarValue::TimestampMillisecond(Some(100), Some("UTC".into())),
            ),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                ScalarValue::TimestampMicrosecond(Some(100), None),
            ),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
                ScalarValue::TimestampNanosecond(Some(100), Some("+00:00".into())),
            ),
        ] {
            assert_eq!(i64_to_df_scalar(100, &dt), Some(expected));
        }
    }
}
