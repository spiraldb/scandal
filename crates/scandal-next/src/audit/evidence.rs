use rustc_hash::FxHashSet;
use scandal::FieldOrdinal;
use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_error::{VortexResult, vortex_ensure};

use super::{Audit, Rows};
use crate::condition::ZoneTable;
use crate::plan::{Evidence, Plan};

impl Audit<'_> {
    // Ask even about the empty path and intermediate structs. Statistics
    // can include hidden physical payloads, so don't mask by parent validity.
    pub(super) fn evidence<const R: bool>(&mut self, plan: &Plan<R>, rows: &Rows, array: &ArrayRef,
                          path: &mut Vec<FieldOrdinal>) -> VortexResult<()> {
        for source in plan.evidence() {
            match source {
                Evidence::Zones(get) => if let Some(cell) = get(path) {
                    let table = self.get(&cell)?;
                    self.zones(&table, array, rows, plan.rows())
                        .map_err(|e| e.with_context(format!("zones {path:?}")))?;
                },
                Evidence::Values(get) => if let Some(cell) = get(path) {
                    let values = self.get(&cell)?;
                    vortex_ensure!(array.dtype().eq_ignore_nullability(values.dtype()),
                        "dictionary {path:?} has type {} for {}", values.dtype(), array.dtype());
                    let mut dictionary = FxHashSet::default();
                    let mut entries = values.repeated_probe();
                    for i in 0..values.len() {
                        dictionary.insert(entries.execute_scalar(i, &mut self.ctx)?);
                    }
                    let mut data = array.repeated_probe();
                    for (i, row) in rows.addresses.iter().enumerate() {
                        let value = data.execute_scalar(i, &mut self.ctx)?;
                        vortex_ensure!(value.is_null() || dictionary.contains(&value),
                            "dictionary {path:?} misses {value:?} at row {row}");
                    }
                },
            }
        }
        if let Some(fields) = array.dtype().as_struct_fields_opt() {
            let columns = array.clone().execute::<StructArray>(&mut self.ctx)?;
            for i in 0..fields.names().len() {
                path.push(FieldOrdinal(i));
                self.evidence(plan, rows, columns.unmasked_field(i), path)?;
                path.pop();
            }
        }
        Ok(())
    }

    fn zones(&mut self, table: &ZoneTable, array: &ArrayRef, rows: &Rows, extent: u64) -> VortexResult<()> {
        vortex_ensure!(table.dtype() == array.dtype(), "zone type {} for {}", table.dtype(), array.dtype());
        vortex_ensure!(table.covers(extent), "zone extent mismatch");
        let mut data = array.repeated_probe();
        let mut i = 0;
        for (zone, &end) in table.row_ends().iter().enumerate() {
            let claim = table.claim(zone, &mut self.ctx)?;
            let (mut seen_min, mut seen_max) = (false, false);
            let mut sum = 0i128;
            let (mut nulls, mut nans) = (0, 0);
            while i < rows.addresses.len() && rows.addresses[i] < end {
                let row = rows.addresses[i];
                let value = data.execute_scalar(i, &mut self.ctx)?;
                i += 1;
                if value.is_null() {
                    nulls += 1;
                } else if value.dtype().is_float() && value.as_primitive().is_nan() {
                    nans += 1;
                } else {
                    seen_min |= claim.min.as_ref() == Some(&value);
                    seen_max |= claim.upper.as_ref().is_some_and(|hi| hi.0 == value);
                    if claim.sum.is_some() {
                        sum = unscaled(&value).and_then(|n| sum.checked_add(n))
                            .ok_or_else(|| vortex_error::vortex_err!("sum outside audit domain"))?;
                    }
                    vortex_ensure!(claim.min.as_ref().is_none_or(|lo| lo <= &value),
                        "zone {zone} row {row} {value:?} below minimum {:?}", claim.min);
                    vortex_ensure!(claim.upper.as_ref().is_none_or(|hi| value <= hi.0),
                        "zone {zone} row {row} {value:?} above maximum {:?}", claim.upper);
                }
            }
            vortex_ensure!(!claim.min_exact || seen_min, "zone {zone} unattained minimum");
            vortex_ensure!(!claim.max_exact || seen_max, "zone {zone} unattained maximum");
            if let Some(total) = &claim.sum {
                vortex_ensure!(unscaled(total) == Some(sum), "zone {zone} wrong sum {total}, decoded {sum}");
            }
            vortex_ensure!(claim.null_count.is_none_or(|n| n == nulls),
                "zone {zone} claims {:?} nulls, decoded {nulls}", claim.null_count);
            vortex_ensure!(claim.nan_count.is_none_or(|n| n == nans),
                "zone {zone} claims {:?} NaNs, decoded {nans}", claim.nan_count);
        }
        Ok(())
    }
}

fn unscaled(value: &Scalar) -> Option<i128> {
    if let Some(b) = value.as_bool_opt() { return Some(i128::from(b.value()?)) }
    if let Some(d) = value.as_decimal_opt() { return d.decimal_value()?.cast::<i128>() }
    let number = value.as_primitive_opt()?;
    if value.dtype().is_unsigned_int() { number.as_::<u64>().map(i128::from) }
    else { number.as_::<i64>().map(i128::from) }
}
