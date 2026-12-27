//! One signed word per slot for all-valid inputs. A failed conversion or
//! prefix addition discards this attempt. The caller still has the input
//! and IDs and can run its normal reducer with the original semantics.

use super::sums::SlotSum;
use super::*;
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::DecimalDType;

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
        kind: SlotSum,
        sums: &[i64],
        decimal: Option<DecimalDType>,
    ) -> VortexResult<ArrayRef> {
        self.export_narrow(kind, |s| sums[s], decimal)
    }

    pub(super) fn export_narrow(
        &self,
        kind: SlotSum,
        sum: impl Fn(usize) -> i64,
        decimal: Option<DecimalDType>,
    ) -> VortexResult<ArrayRef> {
        let values = self.active.iter().map(|&s| sum(s));
        let sum = match (decimal, kind) {
            (Some(dt), SlotSum::SumV2 { .. }) => DecimalArray::from_iter(values, dt).into_array(),
            (Some(dt), _) => DecimalArray::from_option_iter(values.map(Some), dt).into_array(),
            (None, SlotSum::SumV2 { .. }) => PrimitiveArray::from_iter(values).into_array(),
            (None, _) => PrimitiveArray::from_option_iter(values.map(Some)).into_array(),
        };
        self.populated(kind, sum)
    }

    pub(super) fn populated(&self, kind: SlotSum, sum: ArrayRef) -> VortexResult<ArrayRef> {
        let n = self.active.len();
        let out = match kind {
            SlotSum::Wide | SlotSum::CheckedInteger | SlotSum::Nullable { .. } => return Ok(sum),
            SlotSum::Mean { .. } => {
                let counts = PrimitiveArray::from_iter(self.active.iter().map(|&s| self.counts[s]));
                StructArray::try_new(
                    FieldNames::from(["sum", "count"]),
                    vec![sum, counts.into_array()],
                    n,
                    Validity::NonNullable,
                )?
            }
            SlotSum::SumV2 { .. } => {
                let no = ConstantArray::new(Scalar::from(false), n).into_array();
                StructArray::try_new(
                    FieldNames::from(["sum", "is_overflow", "is_empty"]),
                    vec![sum, no.clone(), no],
                    n,
                    Validity::AllValid,
                )?
            }
        };
        Ok(out.into_array())
    }
}
