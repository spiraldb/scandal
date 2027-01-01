//! Parquet split-block Bloom filters and physical literal encodings.
use crate::footer::compact::{Compact, I32};
use crate::metadata::{ParquetSchemaMap, pq_err};
use arrow_schema::DataType;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::Sbbf;
use scandal::condition::{Membership, MembershipClause};
use scandal::plan::FieldOrdinal;
use std::sync::Arc;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
mod scalar;

/// A decoded split-block filter and the physical representation of its keys.
#[derive(Debug)]
pub struct ParquetBloom {
    pub filter: Arc<Option<Sbbf>>,
    pub descriptor: parquet::schema::types::ColumnDescPtr,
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
        let descriptor = schema.parquet_schema().column(leaf);
        let mut ty = arrow.data_type();
        while let DataType::Dictionary(_, value) = ty {
            ty = value.as_ref();
        }
        !(descriptor.max_rep_level() != 0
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
            ))
    }

    pub fn decode(bytes: &ByteBuffer, exact: bool) -> VortexResult<Option<Sbbf>> {
        if exact {
            return Sbbf::from_bytes(bytes).map(Some).map_err(pq_err);
        }
        // Without a length the read extends to the next section. Trim padding
        // before parquet-rs validates the complete header and bitset.
        Ok(Self::payload(bytes).and_then(|payload| Sbbf::from_bytes(payload).ok()))
    }

    fn payload(bytes: &[u8]) -> Option<&[u8]> {
        let mut input = Compact(bytes);
        let mut id = 0;
        let mut size = None;
        while let Some((field, ty)) = input.field(&mut id)? {
            if (field, ty) == (1, I32) {
                size = Some(usize::try_from(input.int()?).ok()?);
            } else {
                input.skip(ty)?;
            }
        }
        let header = bytes.len() - input.0.len();
        bytes.get(..header.checked_add(size?)?)
    }
}

impl Membership for ParquetBloom {
    fn excludes(&self, clause: &MembershipClause) -> bool {
        let Some(filter) = self.filter.as_ref() else {
            return false;
        };
        Self::encode_literals_bytes(&self.descriptor, &clause.literals, clause.float_order)
            .is_some_and(|keys| Self::all_encoded_absent(filter, &keys))
    }
}

#[cfg(test)]
mod tests;
