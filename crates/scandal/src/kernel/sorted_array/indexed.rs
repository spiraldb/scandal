//! Search sorted logical rows through run ends or unsorted dictionary storage.

use std::cell::Cell;
use std::ops::Range;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{
    Canonical, IntoArray, match_each_integer_ptype, match_each_unsigned_integer_ptype,
};
use vortex_error::{VortexResult, vortex_bail};
use vortex_mask::Mask;

use super::ParsedProbeKeys;
use crate::kernel::{CompressedProbe, ProbeKey, RowSet, SortOrder, SortedNullSpan};
use crate::plan::KeySlice;

impl KeySlice<'_> {
    /// Check only the outer keys before expanding an integer block. Request
    /// endpoint scalars lazily for supported types and well-formed key batches.
    pub fn disjoint_from_integer_endpoints(
        &self,
        dtype: &DType,
        order: SortOrder,
        endpoints: impl FnOnce() -> VortexResult<(Scalar, Scalar)>,
    ) -> VortexResult<bool> {
        match dtype {
            DType::Primitive(PType::I32, _) => self.disjoint(i32::from_le_bytes, order, endpoints),
            DType::Primitive(PType::I64, _) => self.disjoint(i64::from_le_bytes, order, endpoints),
            DType::Primitive(PType::U32, _) => self.disjoint(u32::from_le_bytes, order, endpoints),
            DType::Primitive(PType::U64, _) => self.disjoint(u64::from_le_bytes, order, endpoints),
            _ => Ok(false),
        }
    }

    fn disjoint<T: ProbeKey + Ord, const WIDTH: usize>(
        &self,
        decode: impl Fn([u8; WIDTH]) -> T,
        order: SortOrder,
        endpoints: impl FnOnce() -> VortexResult<(Scalar, Scalar)>,
    ) -> VortexResult<bool> {
        let keys = self.fixed_chunks()?;
        let (Some(&first), Some(&last)) = (keys.first(), keys.last()) else {
            return Ok(true);
        };
        let (start, end) = endpoints()?;
        let (Some(start), Some(end)) = (T::from_scalar(&start), T::from_scalar(&end)) else {
            return Ok(false);
        };
        Ok(order.cmp_ord(&decode(last), &start).is_lt()
            || order.cmp_ord(&decode(first), &end).is_gt())
    }
}

impl<'a> ParsedProbeKeys<'a> {
    /// Canonical children follow the same exact-width contract as plain columns.
    fn parse_exact(dtype: &DType, keys: &KeySlice<'a>) -> VortexResult<Self> {
        if let DType::Primitive(ptype, _) = dtype {
            keys.validate_width(ptype.byte_width())?;
        }
        Self::parse(dtype, keys)
    }
}

fn valid_code(code: impl TryInto<usize>, len: usize) -> Option<usize> {
    code.try_into().ok().filter(|&c| c < len)
}

// The first and last runs may extend past the window. All other
// boundaries must lie strictly inside it.
fn valid_run_ends<T: Copy + Ord + Into<u64>>(ends: &[T], window: &Range<u64>) -> bool {
    let Some((&last, interior)) = ends.split_last() else {
        return false;
    };
    ends[0].into() > window.start
        && last.into() >= window.end
        && interior.last().is_none_or(|&end| end.into() < window.end)
        && ends.is_sorted_by(|a, b| a < b)
}

impl CompressedProbe {
    /// Probe only non-null logical rows. The dictionary itself may have any
    /// order or duplicate entries. Check only visited codes to retain sparse seeks.
    pub fn probe_dict_array(
        codes: &PrimitiveArray,
        nulls: SortedNullSpan,
        values: Canonical,
        keys: &KeySlice<'_>,
        order: SortOrder,
    ) -> VortexResult<RowSet> {
        if codes.len() != nulls.row_count
            || nulls.null_count > nulls.row_count
            || !codes.ptype().is_int()
        {
            vortex_bail!("invalid dictionary codes for {nulls:?}");
        }
        let values = values.into_array();
        let parsed = ParsedProbeKeys::parse_exact(values.dtype(), keys)?;
        let (_, valid) = nulls.split_ranges(order.nulls);
        if valid.is_empty() || keys.len == 0 {
            return Ok(RowSet::empty());
        }
        if values.is_empty() {
            vortex_bail!("non-null dictionary rows without values");
        }

        // The gallop accessor is infallible. On corrupt input use a safe
        // placeholder and discard all matches before returning to the caller.
        let invalid = Cell::new(None);
        let matches = match_each_integer_ptype!(codes.ptype(), |T| {
            let codes = codes.as_slice::<T>();
            parsed.probe_range(
                &values,
                valid,
                |row| {
                    if let Some(code) = valid_code(codes[row], values.len()) {
                        return code;
                    }
                    invalid.set(Some(row));
                    0
                },
                order,
            )?
        });
        if let Some(row) = invalid.get() {
            vortex_bail!("invalid dictionary code at row {row}");
        }
        Ok(RowSet::from_ranges(matches))
    }

    /// Search one canonical value per physical run, then expand only the
    /// matched boundaries into row coordinates relative to the probe window.
    pub fn probe_run_array(
        ends: &PrimitiveArray,
        window: Range<u64>,
        values: Canonical,
        valid_runs: Option<&Mask>,
        keys: &KeySlice<'_>,
        order: SortOrder,
    ) -> VortexResult<RowSet> {
        if ends.len() != values.len()
            || !ends.ptype().is_unsigned_int()
            || window.start > window.end
            || window.is_empty() != ends.is_empty()
            || valid_runs.is_some_and(|mask| mask.len() != ends.len())
        {
            vortex_bail!("invalid probe run ends or validity");
        }
        let nulls = SortedNullSpan {
            row_count: ends.len(),
            null_count: valid_runs.map_or(0, Mask::false_count),
        };
        let (_, valid) = nulls.split_ranges(order.nulls);
        let values = values.into_array();
        let parsed = ParsedProbeKeys::parse_exact(values.dtype(), keys)?;
        if window.is_empty() {
            return Ok(RowSet::empty());
        }
        match_each_unsigned_integer_ptype!(ends.ptype(), |E| {
            let ends = ends.as_slice::<E>();
            if !valid_run_ends(ends, &window) {
                vortex_bail!("invalid run ends for probe window {window:?}");
            }
            let matches = parsed.probe_range(&values, valid, |i| i, order)?;
            Ok(Self::expand_runs(ends, window, matches))
        })
    }
}
