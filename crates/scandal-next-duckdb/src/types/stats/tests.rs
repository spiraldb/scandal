use super::{DuckDbStatValue, DuckDbStats};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

fn make_float_seg(has_null: bool, has_no_null: bool, min: f64, max: f64) -> DuckDbStats {
    DuckDbStats {
        has_null,
        has_no_null,
        distinct_count: 0,
        min_val: Some(DuckDbStatValue::F64(min)),
        max_val: Some(DuckDbStatValue::F64(max)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    }
}

#[test]
fn duckdb_float_zone_stats_derives_zero_nan_count_and_suppresses_nan_bounds() -> VortexResult<()> {
    let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);

    let const_seg = make_float_seg(false, true, 12.5, 12.5);
    let const_zs = DuckDbStats::merge_row_group_zone_stats(&[const_seg], &[], 1024, &f64_dt, false)
        .ok_or_else(|| vortex_err!("constant float zone stats"))?;
    assert_eq!(const_zs.nan_count, Some(0));
    assert_eq!(const_zs.null_count, Some(0));
    assert!(const_zs.min_exact && const_zs.max_exact);
    assert_eq!(const_zs.min, const_zs.upper.map(|u| u.0));

    // 2. Segment containing `NaN` in `max_val` (DuckDB orders `NaN > +Inf`) -> bounds
    //    suppressed and `nan_count == None` so `NaN` rows are never dropped!
    let nan_seg = make_float_seg(false, true, 1.0, f64::NAN);
    let nan_zs = DuckDbStats::merge_row_group_zone_stats(&[nan_seg], &[], 1024, &f64_dt, false)
        .ok_or_else(|| vortex_err!("NaN float zone stats"))?;
    assert_eq!(nan_zs.min, None);
    assert_eq!(nan_zs.upper.map(|u| u.0), None);
    assert_eq!(nan_zs.nan_count, None);
    assert!(!(nan_zs.min_exact && nan_zs.max_exact));

    // ZoneTable normalizes zero bounds and clears attainment.
    let zero_seg = make_float_seg(false, true, 0.0, 0.0);
    let zero_zs = DuckDbStats::merge_row_group_zone_stats(&[zero_seg], &[], 1024, &f64_dt, false)
        .ok_or_else(|| vortex_err!("zero float zone stats"))?;
    assert_eq!(zero_zs.nan_count, Some(0));
    let mut ctx = vortex_array::ExecutionCtx::new(scandal_next::session::new_scan_session());
    let table = scandal_next::condition::ZoneTable::from_zones(
        f64_dt,
        [1024].into(),
        &[zero_zs],
        &mut ctx,
    )?;
    let zone = table.claim(0, &mut ctx)?;
    assert!(!zone.min_exact && !zone.max_exact);
    assert_eq!(
        f64::try_from(&zone.min.ok_or_else(|| vortex_err!("missing zero bound"))?)?.to_bits(),
        (-0.0_f64).to_bits()
    );
    Ok(())
}

#[test]
fn duckdb_uuid_zone_stats_preserve_rfc4122_ordering_across_sign_bit() -> VortexResult<()> {
    let bin_dt = DType::Binary(Nullability::Nullable);
    // Two RFC-4122 big-endian UUIDs spanning the sign-bit boundary (`0x7fff...` < `0x8000...`).
    let lo_uuid: u128 = 0x7fff_ffff_ffff_ffff_0000_0000_0000_0001;
    let hi_uuid: u128 = 0x8000_0000_0000_0000_0000_0000_0000_0002;
    // DuckDB stores UUIDs as signed `hugeint_t` with bit 127 flipped.
    let lo_raw = i128::from_ne_bytes((lo_uuid ^ (1u128 << 127)).to_ne_bytes());
    let hi_raw = i128::from_ne_bytes((hi_uuid ^ (1u128 << 127)).to_ne_bytes());
    assert!(lo_raw < hi_raw);

    let seg = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 2,
        min_val: Some(DuckDbStatValue::I128(lo_raw)),
        max_val: Some(DuckDbStatValue::I128(hi_raw)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    };
    let zs = DuckDbStats::merge_row_group_zone_stats(&[seg], &[], 2, &bin_dt, false)
        .ok_or_else(|| vortex_err!("uuid zone stats"))?;
    assert_eq!(zs.null_count, Some(0));
    assert_eq!(zs.nan_count, Some(0));
    assert!(zs.min_exact && zs.max_exact);
    assert_eq!(
        zs.min
            .as_ref()
            .and_then(|s| s.as_binary().value())
            .map(ByteBuffer::as_slice),
        Some(lo_uuid.to_be_bytes().as_slice())
    );
    assert_eq!(
        zs.upper
            .map(|u| u.0)
            .as_ref()
            .and_then(|s| s.as_binary().value())
            .map(ByteBuffer::as_slice),
        Some(hi_uuid.to_be_bytes().as_slice())
    );

    // `UHugeInt` (`U128`) is decoded little-endian so bounds remain suppressed.
    let u128_seg = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 1,
        min_val: Some(DuckDbStatValue::U128(42)),
        max_val: Some(DuckDbStatValue::U128(42)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    };
    let u128_zs = DuckDbStats::merge_row_group_zone_stats(&[u128_seg], &[], 1, &bin_dt, false)
        .ok_or_else(|| vortex_err!("uhugeint zone stats"))?;
    assert_eq!(u128_zs.min, None);
    assert_eq!(u128_zs.upper.map(|u| u.0), None);
    assert!(!(u128_zs.min_exact && u128_zs.max_exact));
    Ok(())
}

#[test]
fn duckdb_zone_stats_soundness_regressions_619() -> VortexResult<()> {
    // An unbounded maximum must not stop the fold over the remaining minima.
    let utf8_dt = DType::Utf8(Nullability::Nullable);
    let seg0 = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 10,
        min_val: Some(DuckDbStatValue::Bytes(b"mmm".to_vec())),
        max_val: Some(DuckDbStatValue::Bytes(b"zzz".to_vec())),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: Some(3),
    };
    let max_codepoint_bytes = "\u{10FFFF}\u{10FFFF}".as_bytes().to_vec();
    let seg1 = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 10,
        min_val: Some(DuckDbStatValue::Bytes(b"aaa".to_vec())),
        max_val: Some(DuckDbStatValue::Bytes(max_codepoint_bytes)),
        min_is_exact: true,
        max_is_exact: false, // truncated -> `increment_utf8_or_binary_upper_bound` returns `None`!
        max_string_length: Some(20),
    };
    let seg2 = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 5,
        min_val: Some(DuckDbStatValue::Bytes(b"000".to_vec())),
        max_val: Some(DuckDbStatValue::Bytes(b"bbb".to_vec())),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: Some(3),
    };
    let zs_str =
        DuckDbStats::merge_row_group_zone_stats(&[seg0, seg1, seg2], &[], 3_000, &utf8_dt, false)
            .ok_or_else(|| vortex_err!("Expected Some(Zone) for multi-segment UTF-8"))?;
    assert_eq!(
        zs_str.min,
        Some(Scalar::utf8("000", Nullability::Nullable)),
        "min MUST fold across all segments even after an unincrementable truncated max!"
    );
    assert_eq!(
        zs_str.upper.map(|u| u.0),
        None,
        "max MUST be None (unbounded) when any segment max cannot be incremented"
    );
    assert!(!(zs_str.min_exact && zs_str.max_exact));

    // Little-endian integer bytes do not preserve order.
    let bin_dt = DType::Binary(Nullability::Nullable);
    let u128_seg = DuckDbStats {
        has_null: false,
        has_no_null: true,
        distinct_count: 2,
        min_val: Some(DuckDbStatValue::U128(1)),
        max_val: Some(DuckDbStatValue::U128(256)),
        min_is_exact: true,
        max_is_exact: true,
        max_string_length: None,
    };
    let zs_u128 = DuckDbStats::merge_row_group_zone_stats(&[u128_seg], &[], 2, &bin_dt, false)
        .ok_or_else(|| vortex_err!("Expected Some(Zone) for UHugeInt"))?;
    assert_eq!(zs_u128.min, None);
    assert_eq!(zs_u128.upper.map(|u| u.0), None);
    assert_eq!(zs_u128.null_count, Some(0));

    Ok(())
}
