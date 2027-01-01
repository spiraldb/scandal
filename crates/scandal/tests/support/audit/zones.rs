use num_traits::CheckedAdd;
use rustc_hash::FxHashSet;
use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::i256;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_error::{VortexResult, vortex_ensure};

use super::{Audit, Rows};
use crate::FieldOrdinal;
use crate::condition::{ZoneTable, is_float};
use crate::plan::Plan;

impl Audit<'_> {
    // Keep the payload and ancestor validity separate. Different sources
    // on the same path can describe physical or logical values.
    pub(super) fn check_zones<const R: bool>(
        &mut self,
        plan: &Plan<R>,
        rows: &Rows,
        array: &ArrayRef,
        parents: &Validity,
        path: &mut Vec<FieldOrdinal>,
    ) -> VortexResult<()> {
        for get in plan.zone_sources() {
            if let Some(cell) = get(path) {
                let table = self.get(&cell)?;
                self.zones(&table, array, parents, rows, plan.rows())
                    .map_err(|e| e.with_context(format!("zones {path:?}")))?;
            }
        }
        if let Some(fields) = array.dtype().as_struct_fields_opt() {
            let columns = array.clone().execute::<StructArray>(&mut self.ctx)?;
            let valid = parents.clone().and(columns.validity()?)?;
            for i in 0..fields.names().len() {
                path.push(FieldOrdinal(i));
                self.check_zones(plan, rows, columns.unmasked_field(i), &valid, path)?;
                path.pop();
            }
        }
        Ok(())
    }

    fn zones(
        &mut self,
        table: &ZoneTable,
        array: &ArrayRef,
        parents: &Validity,
        rows: &Rows,
        extent: u64,
    ) -> VortexResult<()> {
        let logical = table.includes_parent_nulls && !matches!(parents, Validity::NonNullable);
        vortex_ensure!(
            table.dtype() == array.dtype()
                || logical && table.dtype() == &array.dtype().as_nullable(),
            "zone type {} for {}",
            table.dtype(),
            array.dtype()
        );
        vortex_ensure!(table.covers(extent), "zone extent mismatch");
        let visible = if logical {
            parents.execute_mask(array.len(), &mut self.ctx)?
        } else {
            vortex_mask::Mask::new_true(array.len())
        };
        let mut data = array.repeated_probe();
        let mut addresses = rows.addresses.iter().copied().enumerate().peekable();
        for (zone, &end) in table.row_ends().iter().enumerate() {
            let claim = table.stored_claim(zone, &mut self.ctx)?;
            let (mut seen_min, mut seen_max) = (false, false);
            let mut sum = i256::ZERO;
            let mut wraps = 0i128;
            let mut floats = FloatSum {
                scale: 1.0,
                sum: 0.0,
                roundoff: 0.0,
                terms: 0,
            };
            // estimated_distinct is a planning hint without an accuracy guarantee.
            let mut distinct = claim.distinct_count.map(|_| FxHashSet::default());
            let (mut nulls, mut nans) = (0, 0);
            while let Some((index, row)) = addresses.next_if(|&(_, row)| row < end) {
                if !visible.value(index) {
                    nulls += 1;
                    continue;
                }
                let value = data.execute_scalar(index, &mut self.ctx)?;
                if value.is_null() {
                    nulls += 1;
                    continue;
                }
                let nan = is_float(value.dtype())
                    && value.value().is_some_and(|v| v.as_primitive().is_nan());
                if claim.sum.is_some() {
                    if value.dtype().is_float() {
                        if !nan || !claim.sum_skips_nans {
                            floats.add(
                                value
                                    .as_primitive()
                                    .as_::<f64>()
                                    .ok_or_else(|| vortex_error::vortex_err!("missing float"))?,
                            );
                        }
                    } else {
                        let n = unscaled(&value)
                            .ok_or_else(|| vortex_error::vortex_err!("sum outside audit domain"))?;
                        // A prefix may need more than 256 bits. Keep the signed
                        // carry until the complete zone has been accounted for.
                        sum = sum.checked_add(&n).unwrap_or_else(|| {
                            wraps += if n < i256::ZERO { -1 } else { 1 };
                            sum.wrapping_add(n)
                        });
                    }
                }
                if nan {
                    nans += 1;
                } else {
                    seen_min |= claim.min.as_ref() == Some(&value);
                    seen_max |= claim.upper.as_ref().is_some_and(|hi| hi.0 == value);
                    vortex_ensure!(
                        claim.min.as_ref().is_none_or(|lo| lo <= &value),
                        "zone {zone} row {row} {value:?} below minimum {:?}",
                        claim.min
                    );
                    vortex_ensure!(
                        claim.upper.as_ref().is_none_or(|hi| value <= hi.0),
                        "zone {zone} row {row} {value:?} above maximum {:?}",
                        claim.upper
                    );
                }
                if let Some(values) = &mut distinct {
                    values.insert(value);
                }
            }
            if let (Some(expected), Some(values)) = (claim.distinct_count, distinct) {
                vortex_ensure!(
                    expected == values.len() as u64,
                    "zone {zone} claims {expected} distinct values, decoded {}",
                    values.len()
                );
            }
            vortex_ensure!(
                !claim.min_exact || seen_min,
                "zone {zone} unattained minimum"
            );
            vortex_ensure!(
                !claim.max_exact || seen_max,
                "zone {zone} unattained maximum"
            );
            if let Some(total) = &claim.sum {
                if total.dtype().is_float() {
                    vortex_ensure!(
                        total
                            .as_primitive()
                            .as_::<f64>()
                            .is_some_and(|n| floats.matches(n)),
                        "zone {zone} wrong sum {total}, decoded {}",
                        floats.sum / floats.scale
                    );
                } else {
                    vortex_ensure!(
                        wraps == 0 && unscaled(total) == Some(sum),
                        "zone {zone} wrong sum {total}, decoded {sum} with {wraps} wraps"
                    );
                }
            }
            vortex_ensure!(
                claim.null_count.is_none_or(|n| n == nulls),
                "zone {zone} claims {:?} nulls, decoded {nulls}",
                claim.null_count
            );
            vortex_ensure!(
                claim.nan_count.is_none_or(|n| n == nans),
                "zone {zone} claims {:?} NaNs, decoded {nans}",
                claim.nan_count
            );
        }
        Ok(())
    }
}

fn unscaled(value: &Scalar) -> Option<i256> {
    if let Some(b) = value.as_bool_opt() {
        return Some(i256::from(u64::from(b.value()?)));
    }
    if let Some(d) = value.as_decimal_opt() {
        return d.decimal_value()?.cast::<i256>();
    }
    let number = value.as_primitive_opt()?;
    if value.dtype().is_unsigned_int() {
        number.as_::<u64>().map(i256::from)
    } else {
        number.as_::<i64>().map(i256::from)
    }
}

struct FloatSum {
    sum: f64,
    scale: f64,
    roundoff: f64,
    terms: u64,
}

impl FloatSum {
    fn add(&mut self, x: f64) {
        let mut term = x * self.scale;
        // Make room for finite prefixes without confusing overflow with
        // an actual infinity in the data. Powers of two preserve rounding.
        if (self.sum + term).is_infinite() && self.sum.is_finite() && term.is_finite() {
            self.scale *= 0.5;
            self.sum *= 0.5;
            self.roundoff *= 0.5;
            term *= 0.5;
        }
        self.sum += term;
        self.roundoff += f64::EPSILON * term.abs();
        self.terms += 1;
    }

    fn matches(&self, total: f64) -> bool {
        // Both addition orders can round at each of n - 1 additions.
        let error = self.terms.saturating_sub(1) as f64 * self.roundoff;
        let total = total * self.scale;
        total == self.sum
            || total.is_nan() && self.sum.is_nan()
            || total.is_finite() && self.sum.is_finite() && (total - self.sum).abs() <= error
    }
}
