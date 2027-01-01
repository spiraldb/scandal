use std::sync::Arc;

use vortex_array::arrays::{BoolArray, DecimalArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, DecimalDType, Nullability, StructFields, i256};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};

use super::super::{Audit, file};
use crate::FieldOrdinal;
use crate::condition::{InclusiveUpper, Zone, ZoneTable};
use crate::plan::{Cell, Children, ColumnPlan, Plan};

#[test]
fn unused_dictionary_entries_are_not_distinct_values() {
    let session = crate::session::new_scan_session();
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32, 0]).into_array());
    let entries = ColumnPlan::resident(PrimitiveArray::from_iter([7i32, 9]).into_array());
    let dict = ColumnPlan::dict(codes, entries).unwrap();
    let dtype = DType::Struct(
        StructFields::new(["key"].into(), vec![dict.dtype().clone()]),
        Nullability::NonNullable,
    );
    let zones = ZoneTable::from_zones(
        dict.dtype().clone(),
        [2].into(),
        &[Zone {
            null_count: Some(0),
            distinct_count: Some(2),
            ..Zone::default()
        }],
        &mut session.create_execution_ctx(),
    )
    .unwrap();
    let column = Arc::new(dict.with_zones(Cell::ready(zones)));
    let plan = Plan::group(2, dtype, Children::resident(vec![column])).unwrap();
    let error = file(Cell::ready(Arc::new(plan)), &[], &session).unwrap_err();
    assert!(
        error.to_string().contains("2 distinct values, decoded 1"),
        "{error}"
    );
}

fn check_claim(
    data: &ArrayRef,
    path: &[FieldOrdinal],
    dtype: DType,
    logical: bool,
    claim: Zone,
    error: Option<&str>,
) {
    let session = crate::session::new_scan_session();
    let rows = data.len() as u64;
    let table = ZoneTable::from_zones(
        dtype,
        [rows].into(),
        &[claim],
        &mut session.create_execution_ctx(),
    )
    .unwrap();
    let table = Cell::ready(if logical {
        table.including_parent_nulls()
    } else {
        table
    });
    let path = path.to_vec();
    let plan = Plan::array(rows, data.dtype().clone(), Cell::ready(data.clone()), |a| {
        Ok(a.as_ref().clone())
    })
    .with_field_zones(move |p| (p == path).then(|| table.clone()));
    let result = file(Cell::ready(Arc::new(plan)), &[], &session);
    if let Some(reason) = error {
        let err = result.unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
    } else {
        result.unwrap();
    }
}

#[test]
fn logical_statistics_hide_payloads_under_every_nullable_ancestor() {
    let leaf = PrimitiveArray::from_iter([42i32, -9, 7, 7]).into_array();
    let wrap = |values, valid: [bool; 4]| {
        StructArray::try_from_iter_with_validity([("x", values)], Validity::from_iter(valid))
            .unwrap()
            .into_array()
    };
    let inner = wrap(leaf.clone(), [true, false, true, true]);
    let data = wrap(inner, [false, true, true, true]);
    let path = [FieldOrdinal(0); 2];
    let physical = Zone {
        null_count: Some(0),
        distinct_count: Some(3),
        sum: Some(47i64.into()),
        ..Zone::default()
    };
    check_claim(&data, &path, leaf.dtype().clone(), false, physical, None);
    let logical = Zone {
        null_count: Some(2),
        distinct_count: Some(1),
        sum: Some(14i64.into()),
        min: Some(7i32.into()),
        min_exact: true,
        upper: Some(InclusiveUpper(7i32.into())),
        max_exact: true,
        ..Zone::default()
    };
    check_claim(
        &data,
        &path,
        leaf.dtype().as_nullable(),
        true,
        logical.clone(),
        None,
    );
    for (claim, reason) in [
        (
            Zone {
                null_count: Some(0),
                ..Zone::default()
            },
            "nulls, decoded 2",
        ),
        (
            Zone {
                sum: Some(47i64.into()),
                ..logical.clone()
            },
            "wrong sum",
        ),
        (
            Zone {
                distinct_count: Some(2),
                ..logical.clone()
            },
            "distinct values, decoded 1",
        ),
        (
            Zone {
                upper: Some(InclusiveUpper(42i32.into())),
                ..logical
            },
            "unattained maximum",
        ),
    ] {
        check_claim(
            &data,
            &path,
            leaf.dtype().clone(),
            true,
            claim,
            Some(reason),
        );
    }
}

#[test]
fn leaf_zones_inherit_parent_validity_in_page_coordinates() {
    let session = crate::session::new_scan_session();
    let page = |nulls| {
        let values = PrimitiveArray::from_iter([42i32, 7]).into_array();
        let dtype = values.dtype().clone();
        let zones = ZoneTable::from_zones(
            dtype.clone(),
            [2].into(),
            &[Zone {
                null_count: Some(nulls),
                ..Zone::default()
            }],
            &mut session.create_execution_ctx(),
        )
        .unwrap()
        .including_parent_nulls();
        Arc::new(
            ColumnPlan::array(2, dtype, Cell::ready(values), |a| Ok(a.as_ref().clone()))
                .with_zones(Cell::ready(zones)),
        )
    };
    for nulls in [0, 1] {
        let first = page(0);
        let leaf = ColumnPlan::concat(first.dtype().clone(), vec![first, page(nulls)]).unwrap();
        let dtype = DType::Struct(
            StructFields::new(["x"].into(), vec![leaf.dtype().clone()]),
            Nullability::Nullable,
        );
        let valid = BoolArray::from_iter([true, true, false, true]).into_array();
        let parent = ColumnPlan::structure(
            4,
            dtype,
            Children::resident(vec![Arc::new(leaf)]),
            Some(ColumnPlan::resident(valid)),
        )
        .unwrap();
        let result = Audit::new(&[], &session).walk(&parent);
        if nulls == 0 {
            let error = result.err().unwrap();
            assert!(error.to_string().contains("nulls, decoded 1"), "{error}");
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn floating_statistics_respect_nan_policy_and_rounding() {
    let data = PrimitiveArray::from_option_iter([
        Some(0.1f64),
        Some(0.2),
        None,
        Some(f64::NAN),
        Some(0.3),
    ])
    .into_array();
    let check = |zone, error| check_claim(&data, &[], data.dtype().clone(), false, zone, error);
    let skips = Zone {
        sum: Some(0.6f64.into()),
        sum_skips_nans: true,
        nan_count: Some(1),
        distinct_count: Some(4),
        estimated_distinct: Some(2),
        ..Zone::default()
    };
    check(skips.clone(), None);
    check(
        Zone {
            sum: Some(f64::NAN.into()),
            sum_skips_nans: false,
            ..skips.clone()
        },
        None,
    );
    for (claim, reason) in [
        (
            Zone {
                sum_skips_nans: false,
                ..skips.clone()
            },
            "wrong sum",
        ),
        (
            Zone {
                sum: Some(f64::NAN.into()),
                ..skips.clone()
            },
            "wrong sum",
        ),
        (
            Zone {
                sum: Some(0.7f64.into()),
                ..skips.clone()
            },
            "wrong sum",
        ),
        (
            Zone {
                nan_count: Some(0),
                ..skips.clone()
            },
            "NaNs, decoded 1",
        ),
        (
            Zone {
                min: Some(0.2f64.into()),
                ..skips.clone()
            },
            "below minimum",
        ),
        (
            Zone {
                min: Some(0.05f64.into()),
                min_exact: true,
                ..skips.clone()
            },
            "unattained minimum",
        ),
        (
            Zone {
                upper: Some(InclusiveUpper(0.4f64.into())),
                max_exact: true,
                ..skips
            },
            "unattained maximum",
        ),
    ] {
        check(claim, Some(reason));
    }
}

#[test]
fn cancellation_of_finite_extremes_keeps_a_finite_error_bound() {
    let data = PrimitiveArray::from_iter([f64::MAX, -f64::MAX]).into_array();
    let claim = Zone {
        sum: Some(f64::MAX.into()),
        ..Zone::default()
    };
    check_claim(
        &data,
        &[],
        data.dtype().clone(),
        false,
        claim,
        Some("wrong sum"),
    );
}

#[test]
fn decimal_totals_can_exceed_i128() {
    let dtype = DecimalDType::new(50, 2);
    let n = i256::from_i128(i128::MAX);
    let data = DecimalArray::from_iter([n, n], dtype).into_array();
    for (total, error) in [(n + n, None), (n, Some("wrong sum"))] {
        let sum = Scalar::decimal(DecimalValue::I256(total), dtype, Nullability::NonNullable);
        check_claim(
            &data,
            &[],
            data.dtype().clone(),
            false,
            Zone {
                sum: Some(sum),
                ..Zone::default()
            },
            error,
        );
    }
}

#[test]
fn audit_checks_the_complete_total_even_when_a_prefix_overflows() {
    let check = |data: &ArrayRef, sum, error| {
        check_claim(
            data,
            &[],
            data.dtype().clone(),
            false,
            Zone {
                sum: Some(sum),
                ..Default::default()
            },
            error,
        )
    };
    let wrong = Some("wrong sum");
    for m in [f64::MAX, -f64::MAX] {
        let data = PrimitiveArray::from_iter([m, m, -m]).into_array();
        check(&data, m.into(), None);
        check(&data, 0f64.into(), wrong);
        check(&data, (m + m).into(), wrong);
    }
    let dtype = DecimalDType::new(76, 0);
    let decimal = |n| Scalar::decimal(DecimalValue::I256(n), dtype, Nullability::NonNullable);
    let n = i256::from_i128(99 * 10i128.pow(36)) * i256::from_i128(10i128.pow(38));
    for m in [n, -n] {
        let data = DecimalArray::from_iter([m; 6].into_iter().chain([-m; 6]), dtype).into_array();
        check(&data, decimal(i256::ZERO), None);
        check(&data, decimal(m), wrong);
        // A genuinely overflowing sum can wrap back to a valid 76-digit value.
        let data = DecimalArray::from_iter([m; 12], dtype).into_array();
        check(&data, decimal(m.wrapping_mul(i256::from(12i64))), wrong);
    }
}
