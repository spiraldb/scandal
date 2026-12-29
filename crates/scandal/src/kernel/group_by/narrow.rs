//! One signed word per slot for all-valid inputs. A failed conversion or
//! prefix addition discards this attempt. The caller still has the input
//! and IDs and can run its normal reducer with the original semantics.

use super::*;
use crate::plan::SumKind;
use vortex_array::arrays::DecimalArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DecimalDType, DecimalType, i256};

/// Every signed word fits a decimal of at least 19 digits. Write straight
/// into canonical storage for runs, singletons and indexed groups.
pub(super) fn wide_decimal<T: Into<i64>>(
    alloc: &BufferAllocatorRef,
    values: impl Iterator<Item = T>,
    dt: DecimalDType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    debug_assert!(dt.precision() >= 19);
    let values = values.map(|v| i128::from(v.into()));
    let width = dt.canonical_values_type();
    let bytes = match width {
        DecimalType::I128 => output::buffer(alloc, values).into_byte_buffer(),
        DecimalType::I256 => output::buffer(alloc, values.map(i256::from_i128)).into_byte_buffer(),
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
    pub(super) fn sum_nullability(self) -> Nullability {
        if matches!(self, Self::SumV2 { .. }) {
            Nullability::NonNullable
        } else {
            Nullability::Nullable
        }
    }

    pub(super) fn nonempty_v2(sum: ArrayRef) -> VortexResult<ArrayRef> {
        let n = sum.len();
        let no = ConstantArray::new(Scalar::from(false), n).into_array();
        Self::v2(sum, no.clone(), no)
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
        let validity = Validity::from(kind.sum_nullability());
        let sum = match decimal {
            Some(dt) if dt.precision() >= 19 => wide_decimal(&self.alloc, values, dt, validity)?,
            Some(dt) => output::decimal(&self.alloc, values.map(Some), dt, kind.sum_nullability())
                .into_array(),
            None => PrimitiveArray::new(output::buffer(&self.alloc, values), validity).into_array(),
        };
        self.populated(kind, sum)
    }

    pub(super) fn populated(&self, kind: SumKind, sum: ArrayRef) -> VortexResult<ArrayRef> {
        match kind {
            SumKind::Mean { .. } => SumKind::mean(
                sum,
                output::primitive(&self.alloc, self.active.iter().map(|&s| self.counts[s]))
                    .into_array(),
            ),
            SumKind::SumV2 { .. } => SumKind::nonempty_v2(sum),
            _ => Ok(sum),
        }
    }
}
