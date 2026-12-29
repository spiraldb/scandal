//! One signed word per slot for all-valid inputs. A failed conversion or
//! prefix addition discards this attempt. The caller still has the input
//! and IDs and can run its normal reducer with the original semantics.

use super::*;
use crate::plan::SumKind;
use vortex_array::arrays::DecimalArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DecimalDType, DecimalType, i256};
use vortex_buffer::Buffer;

/// Every signed word fits a decimal of at least 19 digits. Write straight
/// into canonical storage for runs, singletons and indexed groups.
pub(super) fn wide_decimal(
    values: impl Iterator<Item = i64>,
    dt: DecimalDType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    debug_assert!(dt.precision() >= 19);
    let width = dt.canonical_values_type();
    let bytes = match width {
        DecimalType::I128 => values
            .map(i128::from)
            .collect::<Buffer<_>>()
            .into_byte_buffer(),
        DecimalType::I256 => values
            .map(|v| i256::from_i128(i128::from(v)))
            .collect::<Buffer<_>>()
            .into_byte_buffer(),
        _ => vortex_bail!("expected wide decimal partial"),
    };
    Ok(DecimalArray::try_new_handle_from_trusted_values(
        BufferHandle::new_host(bytes),
        width,
        dt,
        validity,
    )?
    .into_array())
}

impl SumKind {
    pub(super) fn nonempty_v2(sum: ArrayRef) -> VortexResult<ArrayRef> {
        let n = sum.len();
        let no = ConstantArray::new(Scalar::from(false), n).into_array();
        Ok(StructArray::try_new(
            FieldNames::from(["sum", "is_overflow", "is_empty"]),
            vec![sum, no.clone(), no],
            n,
            Validity::AllValid,
        )?
        .into_array())
    }
}

impl Slots<'_> {
    pub(super) fn try_narrow<T: Copy + Into<i128>>(
        &self,
        values: &[T],
        proven: bool,
        sums: &mut Vec<i64>,
    ) -> bool {
        sums.clear();
        sums.resize(self.counts.len(), 0);
        if proven {
            for (&id, &value) in self.rows.iter().zip(values) {
                let sum = &mut sums[id as usize];
                *sum = sum.wrapping_add(value.into() as i64);
            }
            return true;
        }
        for (&id, &value) in self.rows.iter().zip(values) {
            let sum = &mut sums[id as usize];
            let Some(next) = i64::try_from(value.into())
                .ok()
                .and_then(|v| sum.checked_add(v))
            else {
                sums.clear();
                return false;
            };
            *sum = next;
        }
        true
    }

    /// Only active slots are exported, and every row contributed. The count
    /// is therefore the population already computed while grouping.
    pub(super) fn finish_narrow(
        &self,
        kind: SumKind,
        sums: &[i64],
        decimal: Option<DecimalDType>,
    ) -> VortexResult<ArrayRef> {
        self.export_narrow(kind, |s| sums[s], decimal)
    }

    pub(super) fn export_narrow(
        &self,
        kind: SumKind,
        sum: impl Fn(usize) -> i64,
        decimal: Option<DecimalDType>,
    ) -> VortexResult<ArrayRef> {
        let values = self.active.iter().map(|&s| sum(s));
        let sum = match (decimal, kind) {
            (Some(dt), _) if dt.precision() >= 19 => wide_decimal(
                values,
                dt,
                if matches!(kind, SumKind::SumV2 { .. }) {
                    Validity::NonNullable
                } else {
                    Validity::AllValid
                },
            )?,
            (Some(dt), SumKind::SumV2 { .. }) => DecimalArray::from_iter(values, dt).into_array(),
            (Some(dt), _) => DecimalArray::from_option_iter(values.map(Some), dt).into_array(),
            (None, SumKind::SumV2 { .. }) => PrimitiveArray::from_iter(values).into_array(),
            (None, _) => PrimitiveArray::from_option_iter(values.map(Some)).into_array(),
        };
        self.populated(kind, sum)
    }

    pub(super) fn populated(&self, kind: SumKind, sum: ArrayRef) -> VortexResult<ArrayRef> {
        let n = self.active.len();
        let out = match kind {
            SumKind::Wide | SumKind::Legacy | SumKind::Nullable { .. } => return Ok(sum),
            SumKind::Mean { .. } => {
                let counts = PrimitiveArray::from_iter(self.active.iter().map(|&s| self.counts[s]));
                StructArray::try_new(
                    FieldNames::from(["sum", "count"]),
                    vec![sum, counts.into_array()],
                    n,
                    Validity::NonNullable,
                )?
            }
            SumKind::SumV2 { .. } => return SumKind::nonempty_v2(sum),
        };
        Ok(out.into_array())
    }
}
