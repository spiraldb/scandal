use std::error::Error;

use scandal::compile::EvidenceEvaluator;
use scandal::plan::FieldMapping;
use serde_json::json;
use vortex_array::scalar::Scalar;

use crate::metadata::Schema;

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
