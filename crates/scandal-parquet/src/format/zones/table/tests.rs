//! The zone table's sanitizing against `ZoneStats::from_raw_bounds`, for statistics arrow-rs
//! writers never produce.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, Float64Array, StringArray};
use scandal::compile::ZoneStats;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;

use super::{RawZones, ZoneTable};

/// A truncated (inexact) string max equal to its min is no upper bound, as
/// `ZoneStats::upper_bound` rules; arrow-rs writers increment truncated maxes, so only
/// other writers' files reach this.
#[test]
fn inexact_string_max_equal_to_min_is_no_upper_bound() {
    let mins = ["abc", "abc", "abd"];
    let maxes = ["abc", "abd", "abd"];
    let exact = [false, false, true];
    let dtype = DType::Utf8(Nullability::Nullable);
    let raw = RawZones {
        rows: vec![4; 3],
        mins: Arc::new(StringArray::from_iter_values(mins)),
        maxes: Arc::new(StringArray::from_iter_values(maxes)),
        bounds_allowed: vec![true; 3],
        exact: exact.to_vec(),
        null_counts: vec![Some(0); 3],
        nan_counts: vec![Some(0); 3],
        sorted_descending: vec![None; 3],
    };
    let table = ZoneTable::new(raw, false, dtype.clone()).unwrap_or_else(|| unreachable!());
    for z in 0..3 {
        let stats = ZoneStats::from_raw_bounds(
            Some(Scalar::utf8(mins[z], Nullability::Nullable)),
            Some(Scalar::utf8(maxes[z], Nullability::Nullable)),
            Some(0),
            Some(0),
            exact[z],
            &dtype,
        );
        assert_eq!(
            table.upper.is_valid(z),
            stats.upper_bound().is_some(),
            "zone {z}"
        );
        assert_eq!(
            table.lower.is_valid(z),
            stats.lower_bound().is_some(),
            "zone {z}"
        );
    }
    assert!(!table.upper.is_valid(0));
}

/// Float bounds as `ZoneStats::from_raw_bounds` sanitizes them, for writers that store `+0.0`
/// mins, `-0.0` maxes or `NaN` bounds (arrow-rs normalizes all three, so the file-level
/// differential test cannot reach them).
#[test]
fn float_bounds_drop_nans_and_widen_zeros() {
    let mins = [0.0, -0.0, f64::NAN, 1.0, 1.0];
    let maxes = [2.0, -0.0, 3.0, 0.0, 4.0];
    let nans = [Some(0), Some(0), Some(0), Some(0), None];
    let dtype = DType::Primitive(vortex_array::dtype::PType::F64, Nullability::Nullable);
    let raw = RawZones {
        rows: vec![4; 5],
        mins: Arc::new(Float64Array::from_iter_values(mins)),
        maxes: Arc::new(Float64Array::from_iter_values(maxes)),
        bounds_allowed: vec![true; 5],
        exact: vec![true; 5],
        null_counts: vec![Some(0); 5],
        nan_counts: nans.to_vec(),
        sorted_descending: vec![None; 5],
    };
    let table = ZoneTable::new(raw, false, dtype.clone()).unwrap_or_else(|| unreachable!());
    let bits = |array: &arrow_array::ArrayRef, z: usize| {
        array
            .is_valid(z)
            .then(|| array.as_primitive::<Float64Type>().value(z).to_bits())
    };
    let scalar_bits = |s: Option<&Scalar>| {
        s.and_then(|s| s.as_primitive_opt()?.as_::<f64>())
            .map(f64::to_bits)
    };
    for z in 0..5 {
        // As the extractor: a `NaN` on either side drops both bounds.
        let nan = mins[z].is_nan() || maxes[z].is_nan();
        let bound = |v: f64| (!nan).then(|| Scalar::primitive(v, Nullability::Nullable));
        let stats = ZoneStats::from_raw_bounds(
            bound(mins[z]),
            bound(maxes[z]),
            Some(0),
            nans[z],
            true,
            &dtype,
        );
        assert_eq!(
            bits(&table.lower, z),
            scalar_bits(stats.min.as_ref()),
            "zone {z} min"
        );
        assert_eq!(
            bits(&table.upper, z),
            scalar_bits(stats.max.as_ref()),
            "zone {z} max"
        );
        assert_eq!(table.exact[z], stats.is_exact, "zone {z} exact");
    }
}
