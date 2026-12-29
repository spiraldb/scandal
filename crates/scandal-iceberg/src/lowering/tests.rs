use std::collections::BTreeMap;
use std::error::Error;

use scandal::plan::{FieldIds, FieldMapping, FieldOrdinal, Names};
use scandal::session::new_scan_session;
use serde_json::json;
use vortex_array::scalar::{DecimalValue, Scalar};

use super::decode_bound;
use crate::metadata::{DataFile, Schema};

#[test]
fn added_struct_inherits_child_defaults_and_rejects_overrides() -> Result<(), Box<dyn Error>> {
    let mut schema: Schema = serde_json::from_value(json!({"schema-id":1,"fields":[
        {"id":1,"name":"added","required":false,"initial-default":{},"type":{"type":"struct","fields":[
            {"id":5,"name":"base","required":true,"type":"long","initial-default":42},
            {"id":9,"name":"renamed","required":true,"type":"long","initial-default":12},
            {"id":10,"name":"optional","required":false,"type":"long"},
            {"id":11,"name":"items","required":true,"initial-default":[],"type":{"type":"list","element-id":12,"element-required":false,"element":"long"}},
            {"id":13,"name":"counts","required":false,"initial-default":{"keys":[],"values":[]},"type":{"type":"map","key-id":14,"value-id":15,"key":"string","value":"long","value-required":true}}
        ]}}
    ]}))?;
    let session = &new_scan_session();
    let evolution = schema.evolution(session)?;
    let mappings = evolution.resolve_fields(
        evolution.table_dtype(),
        &[FieldIds {
            id: Some(99),
            children: vec![],
        }],
        Names::Exact,
    )?;
    let FieldMapping::Constant(default) = &mappings[0] else {
        return Err("expected missing field constant".into());
    };
    let fields = default.as_struct();
    assert_eq!(fields.field("base"), Some(Scalar::from(42_i64)));
    assert_eq!(fields.field("renamed"), Some(Scalar::from(12_i64)));
    assert!(fields.field("optional").is_some_and(|v| v.is_null()));
    assert!(
        fields
            .field("items")
            .is_some_and(|v| !v.is_null() && v.as_list().is_empty())
    );
    assert!(
        fields
            .field("counts")
            .is_some_and(|v| !v.is_null() && v.as_map().is_empty())
    );
    schema.fields[0].initial_default = Some(json!({"9": 13}));
    assert!(schema.evolution(session).is_err());
    Ok(())
}

#[test]
fn unknown_overrides_physical_values_and_special_defaults_are_rejected()
-> Result<(), Box<dyn Error>> {
    let mut schema: Schema = serde_json::from_value(json!({"schema-id":1,"fields":[
        {"id":1,"name":"ignored","required":false,"type":"unknown"}
    ]}))?;
    let session = &new_scan_session();
    let evolution = schema.evolution(session)?;
    schema.fields[0].field_type = json!("long");
    let physical = schema.evolution(session)?;
    let mappings = evolution.resolve_fields(
        physical.table_dtype(),
        &[FieldIds {
            id: Some(1),
            children: vec![],
        }],
        Names::Exact,
    )?;
    assert!(matches!(&mappings[0],FieldMapping::Constant(value) if value.is_null()));
    for t in ["unknown", "variant", "geometry", "geography(4326)"] {
        schema.fields[0].field_type = json!(t);
        schema.fields[0].initial_default = Some(json!("ABCD"));
        assert!(schema.evolution(session).is_err());
    }
    Ok(())
}

#[test]
fn column_bounds_decode_all_iceberg_appendix_d_types_and_validate_counts()
-> Result<(), Box<dyn Error>> {
    let schema: Schema = serde_json::from_value(json!({"schema-id": 1, "fields": [
        {"id": 1, "name": "bin", "required": false, "type": "binary"},
        {"id": 2, "name": "geom", "required": false, "type": "geometry"},
        {"id": 3, "name": "geog", "required": false, "type": "geography(4326)"},
        {"id": 4, "name": "dec", "required": false, "type": "decimal(10, 2)"},
        {"id": 5, "name": "day", "required": false, "type": "date"},
        {"id": 6, "name": "tm", "required": false, "type": "time"},
        {"id": 7, "name": "ts", "required": false, "type": "timestamp"},
        {"id": 8, "name": "tstz", "required": false, "type": "timestamptz"},
        {"id": 9, "name": "tsns", "required": false, "type": "timestamp_ns"},
        {"id": 10, "name": "flt_ok", "required": false, "type": "double"},
        {"id": 11, "name": "flt_bad_nan", "required": false, "type": "double"},
        {"id": 12, "name": "flt_contradictory", "required": false, "type": "double"},
        {"id": 13, "name": "int_with_nan", "required": false, "type": "int"}
    ]}))?;
    let session = &new_scan_session();
    let evolution = schema.evolution(session)?;

    let mut lower = BTreeMap::new();
    let mut upper = BTreeMap::new();
    let mut nulls = BTreeMap::new();
    let mut nans = BTreeMap::new();

    lower.insert(1, b"abc".to_vec());
    upper.insert(1, b"xyz".to_vec());
    // Spatial bounding-box corners (2x f64 LE = 16 bytes) must NEVER decode as Binary bounds.
    let mut bbox_lo = Vec::new();
    bbox_lo.extend_from_slice(&(-10.0_f64).to_le_bytes());
    bbox_lo.extend_from_slice(&(-20.0_f64).to_le_bytes());
    let mut bbox_hi = Vec::new();
    bbox_hi.extend_from_slice(&10.0_f64.to_le_bytes());
    bbox_hi.extend_from_slice(&20.0_f64.to_le_bytes());
    lower.insert(2, bbox_lo.clone());
    upper.insert(2, bbox_hi.clone());
    lower.insert(3, bbox_lo);
    upper.insert(3, bbox_hi);
    // Minimal-length signed BE decimal: 0xFF83 == -125, 0x01F4 == +500.
    lower.insert(4, vec![0xFF, 0x83]);
    upper.insert(4, vec![0x01, 0xF4]);
    lower.insert(5, 19_000_i32.to_le_bytes().to_vec());
    upper.insert(5, 19_500_i32.to_le_bytes().to_vec());
    lower.insert(6, 1_000_i64.to_le_bytes().to_vec());
    upper.insert(6, 2_000_i64.to_le_bytes().to_vec());
    lower.insert(7, 100_000_i64.to_le_bytes().to_vec());
    upper.insert(7, 200_000_i64.to_le_bytes().to_vec());
    lower.insert(8, 300_000_i64.to_le_bytes().to_vec());
    upper.insert(8, 400_000_i64.to_le_bytes().to_vec());
    lower.insert(9, 500_000_i64.to_le_bytes().to_vec());
    upper.insert(9, 600_000_i64.to_le_bytes().to_vec());
    // Field 10: only nan_count (no min/max/null_count) must still be emitted.
    nans.insert(10, 3);
    // Field 11: nan_count > row_count must be filtered out.
    nans.insert(11, 99);
    // Field 12: nulls (8) + nans (5) > row_count (10) -> both dropped.
    nulls.insert(12, 8);
    nans.insert(12, 5);
    // Field 13: nan_count on non-float int column must be ignored.
    nans.insert(13, 4);

    let file = DataFile {
        file_format: "parquet".into(),
        path: "f.parquet".into(),
        file_size: 100,
        row_count: 10,
        first_row_id: None,
        sequence_number: 1,
        file_sequence_number: 1,
        snapshot_id: 1,
        partition_spec_id: 0,
        partition: BTreeMap::new(),
        transforms: Default::default(),
        identity_partitions: BTreeMap::new(),
        lower_bounds: lower,
        upper_bounds: upper,
        null_counts: nulls,
        nan_counts: nans,
        value_counts: BTreeMap::new(),
        dv: None,
    };

    // Without Iceberg schema, Binary fails closed so spatial columns can never mis-decode.
    let without_schema = file.column_bounds(&evolution);
    assert!(!without_schema.contains_key(&FieldOrdinal(0)));
    assert!(!without_schema.contains_key(&FieldOrdinal(1)));
    assert!(!without_schema.contains_key(&FieldOrdinal(2)));

    // With Iceberg schema, genuine `binary` decodes while `geometry`/`geography` stay None.
    let bounds = file.column_bounds_for_schema(&evolution, &schema);
    assert!(
        bounds
            .get(&FieldOrdinal(0))
            .and_then(|s| s.min.as_ref())
            .is_some()
    );
    assert!(
        !bounds.contains_key(&FieldOrdinal(1)),
        "geometry bbox must not decode as lexicographic binary"
    );
    assert!(
        !bounds.contains_key(&FieldOrdinal(2)),
        "geography bbox must not decode as lexicographic binary"
    );

    let dec = bounds
        .get(&FieldOrdinal(3))
        .ok_or("missing decimal bounds")?;
    assert_eq!(
        dec.min
            .as_ref()
            .and_then(|s| s.as_decimal().decimal_value()),
        Some(DecimalValue::I128(-125))
    );
    assert_eq!(
        dec.upper
            .as_ref()
            .map(|u| &u.0)
            .and_then(|s| s.as_decimal().decimal_value()),
        Some(DecimalValue::I128(500))
    );

    let date_stats = bounds.get(&FieldOrdinal(4)).ok_or("missing date bounds")?;
    assert_eq!(
        date_stats.min.as_ref().and_then(|s| {
            s.as_extension()
                .to_storage_scalar()
                .as_primitive()
                .typed_value::<i32>()
        }),
        Some(19_000)
    );
    assert_eq!(
        date_stats.upper.as_ref().map(|u| &u.0).and_then(|s| {
            s.as_extension()
                .to_storage_scalar()
                .as_primitive()
                .typed_value::<i32>()
        }),
        Some(19_500)
    );

    let expected_i64 = [
        (5usize, 1_000_i64, 2_000_i64),
        (6, 100_000, 200_000),
        (7, 300_000, 400_000),
        (8, 500_000, 600_000),
    ];
    for (ord, lo, hi) in expected_i64 {
        let stats = bounds
            .get(&FieldOrdinal(ord))
            .ok_or_else(|| format!("missing temporal bounds for ordinal {ord}"))?;
        assert_eq!(
            stats.min.as_ref().and_then(|s| {
                s.as_extension()
                    .to_storage_scalar()
                    .as_primitive()
                    .typed_value::<i64>()
            }),
            Some(lo)
        );
        assert_eq!(
            stats.upper.as_ref().map(|u| &u.0).and_then(|s| {
                s.as_extension()
                    .to_storage_scalar()
                    .as_primitive()
                    .typed_value::<i64>()
            }),
            Some(hi)
        );
    }

    assert_eq!(
        bounds.get(&FieldOrdinal(9)).and_then(|s| s.nan_count),
        Some(3)
    );
    assert!(
        !bounds.contains_key(&FieldOrdinal(10)),
        "nan_count > row_count must be dropped"
    );
    assert!(
        !bounds.contains_key(&FieldOrdinal(11)),
        "contradictory nulls + nans > row_count must drop both counts"
    );
    assert!(
        !bounds.contains_key(&FieldOrdinal(12)),
        "nan_count on non-float int column must be ignored"
    );

    // Negative checks: 4-byte time/timestamp must NOT widen via `int -> long`.
    let time_dt = &evolution.fields()[5].dtype;
    let ts_dt = &evolution.fields()[6].dtype;
    assert!(decode_bound(time_dt, &1_000_i32.to_le_bytes(), false).is_none());
    assert!(decode_bound(ts_dt, &1_000_i32.to_le_bytes(), false).is_none());

    // Negative checks: empty, >16-byte, and out-of-precision decimal(10, 2) bounds.
    let dec_dt = &evolution.fields()[3].dtype;
    assert!(decode_bound(dec_dt, &[], false).is_none());
    assert!(decode_bound(dec_dt, &[0x01_u8; 17], false).is_none());
    assert!(decode_bound(dec_dt, &10_000_000_000_i128.to_be_bytes(), false).is_none());
    Ok(())
}
