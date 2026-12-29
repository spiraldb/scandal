//! Parquet split-block Bloom filters and physical literal encodings.
use crate::metadata::{ParquetSchemaMap, pq_err};
use arrow_schema::DataType;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::Sbbf;
use scandal_next::compile::MembershipClause;
use scandal_next::plan::FieldOrdinal;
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
        let descriptor = schema
            .arrow_metadata()
            .metadata()
            .file_metadata()
            .schema_descr()
            .column(leaves.start);
        let mut ty = arrow.data_type();
        while let DataType::Dictionary(_, value) = ty {
            ty = value.as_ref();
        }
        if descriptor.max_rep_level() != 0
            || descriptor.path().parts().len() != 1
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
            return None;
        }
        Some(leaves.start)
    }

    pub fn decode(
        bytes: &[u8],
        descriptor: parquet::schema::types::ColumnDescPtr,
    ) -> VortexResult<Self> {
        Ok(Self {
            filter: Sbbf::from_bytes(bytes).map_err(pq_err)?,
            descriptor,
        })
    }

    pub fn excludes(&self, clause: &MembershipClause) -> bool {
        Self::encode_literals_bytes(&self.descriptor, &clause.literals, clause.float_order)
            .is_some_and(|keys| Self::all_encoded_absent(&self.filter, &keys))
    }
}

#[cfg(test)]
mod tests;
