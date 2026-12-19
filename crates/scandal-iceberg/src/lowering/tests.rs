use std::collections::BTreeMap;
use std::error::Error;

use scandal::compile::EvidenceEvaluator;
use scandal::plan::{FieldMapping, FieldOrdinal};
use serde_json::json;
use vortex_array::dtype::{DType, Nullability};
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
    let session = EvidenceEvaluator::default_session();
    let evolution = schema.evolution(session)?;
    let mappings = evolution.resolve_mappings(evolution.table_dtype(), Some(&[Some(99)]))?;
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
    let session = EvidenceEvaluator::default_session();
    let evolution = schema.evolution(session)?;
    schema.fields[0].field_type = json!("long");
    let physical = schema.evolution(session)?;
    let mappings = evolution.resolve_mappings(physical.table_dtype(), Some(&[Some(1)]))?;
    assert!(matches!(&mappings[0],FieldMapping::Constant(value) if value.is_null()));
    for t in ["unknown", "variant", "geometry", "geography(4326)"] {
        schema.fields[0].field_type = json!(t);
        schema.fields[0].initial_default = Some(json!("ABCD"));
        assert!(schema.evolution(session).is_err());
    }
    Ok(())
}

#[test]
fn column_bounds_decode_all_iceberg_appendix_d_types_and_validate_nan_counts()
-> Result<(), Box<dyn Error>> {
    let schema: Schema = serde_json::from_value(json!({"schema-id": 1, "fields": [
        {"id": 1, "name": "bin", "required": false, "type": "binary"},
        {"id": 2, "name": "dec", "required": false, "type": "decimal(10, 2)"},
        {"id": 3, "name": "day", "required": false, "type": "date"},
        {"id": 4, "name": "tm", "required": false, "type": "time"},
        {"id": 5, "name": "ts", "required": false, "type": "timestamp"},
        {"id": 6, "name": "tstz", "required": false, "type": "timestamptz"},
        {"id": 7, "name": "tsns", "required": false, "type": "timestamp_ns"},
        {"id": 8, "name": "flt_ok", "required": false, "type": "double"},
        {"id": 9, "name": "flt_bad_nan", "required": false, "type": "double"}
    ]}))?;
    let session = EvidenceEvaluator::default_session();
    let evolution = schema.evolution(session)?;

    let mut lower = BTreeMap::new();
    let mut upper = BTreeMap::new();
    let mut nans = BTreeMap::new();

    lower.insert(1, b"abc".to_vec());
    upper.insert(1, b"xyz".to_vec());
    // Minimal-length signed BE decimal: 0xFF83 == -125, 0x01F4 == +500.
    lower.insert(2, vec![0xFF, 0x83]);
    upper.insert(2, vec![0x01, 0xF4]);
    lower.insert(3, 19_000_i32.to_le_bytes().to_vec());
    upper.insert(3, 19_500_i32.to_le_bytes().to_vec());
    lower.insert(4, 1_000_i64.to_le_bytes().to_vec());
    upper.insert(4, 2_000_i64.to_le_bytes().to_vec());
    lower.insert(5, 100_000_i64.to_le_bytes().to_vec());
    upper.insert(5, 200_000_i64.to_le_bytes().to_vec());
    lower.insert(6, 300_000_i64.to_le_bytes().to_vec());
    upper.insert(6, 400_000_i64.to_le_bytes().to_vec());
    lower.insert(7, 500_000_i64.to_le_bytes().to_vec());
    upper.insert(7, 600_000_i64.to_le_bytes().to_vec());
    // Field 8: only nan_count (no min/max/null_count) must still be emitted.
    nans.insert(8, 3);
    // Field 9: nan_count > row_count must be filtered out.
    nans.insert(9, 99);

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
        identity_partitions: BTreeMap::new(),
        lower_bounds: lower,
        upper_bounds: upper,
        null_counts: BTreeMap::new(),
        nan_counts: nans,
        value_counts: BTreeMap::new(),
        dv: None,
    };

    let bounds = file.column_bounds(&evolution);

    assert!(
        bounds
            .get(&FieldOrdinal(0))
            .and_then(|s| s.min.as_ref())
            .is_some()
    );
    let dec = bounds
        .get(&FieldOrdinal(1))
        .ok_or("missing decimal bounds")?;
    assert_eq!(
        dec.min
            .as_ref()
            .and_then(|s| s.as_decimal().decimal_value()),
        Some(DecimalValue::I128(-125))
    );
    assert_eq!(
        dec.max
            .as_ref()
            .and_then(|s| s.as_decimal().decimal_value()),
        Some(DecimalValue::I128(500))
    );
    for ordinal in 2..=6 {
        let stats = bounds
            .get(&FieldOrdinal(ordinal))
            .ok_or_else(|| format!("missing temporal bounds for ordinal {ordinal}"))?;
        assert!(stats.min.is_some(), "missing min for ordinal {ordinal}");
        assert!(stats.max.is_some(), "missing max for ordinal {ordinal}");
    }
    assert_eq!(
        bounds.get(&FieldOrdinal(7)).and_then(|s| s.nan_count),
        Some(3)
    );
    assert!(
        !bounds.contains_key(&FieldOrdinal(8)),
        "nan_count > row_count must be dropped"
    );

    // FixedSizeBinary (e.g. UUID) bound decoding & wrong-length rejection.
    let fsb_dt = DType::FixedSizeBinary(16, Nullability::Nullable);
    assert!(decode_bound(&fsb_dt, &[0x01_u8; 16]).is_some());
    assert!(decode_bound(&fsb_dt, &[0x01_u8; 15]).is_none());
    Ok(())
}
