//! Parquet split-block Bloom filters and physical literal encodings.
use crate::metadata::{ParquetSchemaMap, pq_err};
use arrow_schema::DataType;
use parquet::DecodeResult;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::{Sbbf, SbbfPushDecoder};
use parquet::file::metadata::ColumnChunkMetaData;
use scandal::condition::MembershipClause;
use scandal::plan::FieldOrdinal;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
mod scalar;

/// A decoded split-block filter and the physical representation of its keys.
#[derive(Debug)]
pub struct ParquetBloom {
    filter: Sbbf,
    descriptor: parquet::schema::types::ColumnDescPtr,
}

impl ParquetBloom {
    pub(crate) fn leaf(schema: &ParquetSchemaMap, field: FieldOrdinal) -> Option<usize> {
        let leaves = schema.leaf_range(field)?;
        if leaves.len() != 1 {
            return None;
        }
        let arrow = schema.arrow_schema().fields().get(field.0)?;
        Self::supports(schema, arrow, leaves.start).then_some(leaves.start)
    }

    pub(crate) fn supports(
        schema: &ParquetSchemaMap,
        arrow: &arrow_schema::Field,
        leaf: usize,
    ) -> bool {
        let descriptor = schema
            .arrow_metadata()
            .metadata()
            .file_metadata()
            .schema_descr()
            .column(leaf);
        let mut ty = arrow.data_type();
        while let DataType::Dictionary(_, value) = ty {
            ty = value.as_ref();
        }
        if descriptor.max_rep_level() != 0
            || descriptor.name() != arrow.name().as_str()
            || matches!(
                (descriptor.physical_type(), ty),
                (PhysicalType::INT96, _)
                    | (PhysicalType::INT32, DataType::Date64)
                    | (
                        PhysicalType::BYTE_ARRAY,
                        DataType::Decimal32(..)
                            | DataType::Decimal64(..)
                            | DataType::Decimal128(..)
                            | DataType::Decimal256(..)
                    )
            )
        {
            return false;
        }
        true
    }

    pub fn decode(bytes: &ByteBuffer, column: &ColumnChunkMetaData) -> VortexResult<Option<Self>> {
        let filter = if column.bloom_filter_length().is_some() {
            Sbbf::from_bytes(bytes).map_err(pq_err)?
        } else {
            let Some(mut decoder) = SbbfPushDecoder::try_new(column).map_err(pq_err)? else {
                return Ok(None);
            };
            let start = u64::try_from(column.bloom_filter_offset().unwrap_or_default())?;
            decoder
                .push_range(
                    start..start + bytes.len() as u64,
                    bytes.clone().into_bytes(),
                )
                .map_err(pq_err)?;
            // Missing or unusable optional evidence never triggers a second read.
            let Ok(DecodeResult::Data(filter)) = decoder.try_decode() else {
                return Ok(None);
            };
            filter
        };
        Ok(Some(Self {
            filter,
            descriptor: column.column_descr_ptr(),
        }))
    }

    pub fn excludes(&self, clause: &MembershipClause) -> bool {
        Self::encode_literals_bytes(&self.descriptor, &clause.literals, clause.float_order)
            .is_some_and(|keys| Self::all_encoded_absent(&self.filter, &keys))
    }
}

#[cfg(test)]
mod tests;
