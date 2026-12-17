use std::error::Error;

use apache_avro::types::Value;
use serde_json::json;

use super::{DecodedManifest, ResolvedSnapshot, same_value};
use crate::metadata::manifest::Entry;
use crate::metadata::{SnapshotSelector, TableMetadata};

#[test]
fn deletion_vectors_match_transform_ids_and_logical_partition_values() -> Result<(), Box<dyn Error>>
{
    let table = json!({
        "format-version":3, "table-uuid":"test", "next-row-id":5,
        "current-schema-id":1, "schemas":[{"schema-id":1,"fields":[
            {"id":1,"name":"temperature","required":false,"type":"double"}
        ]}],
        "partition-specs":[{"spec-id":2,"fields":[
            {"field-id":1000,"source-id":1,"name":"temperature","transform":"identity"},
            {"field-id":1001,"source-id":1,"name":"bucket","transform":"bucket[8]"}
        ]}],
        "current-snapshot-id":1, "snapshots":[{"snapshot-id":1,"manifest-list":"list",
            "sequence-number":1,"first-row-id":0,"added-rows":5}]
    });
    let mut snapshot =
        TableMetadata::parse(&serde_json::to_vec(&table)?)?.select(SnapshotSelector::Current)?;
    let manifest = |delete: bool| -> Result<DecodedManifest, Box<dyn Error>> {
        let name = if delete { "renamed" } else { "temperature" };
        let content = i32::from(delete);
        let descriptor = serde_json::from_value(json!({
            "manifest_path": name, "manifest_length":100, "partition_spec_id":2,
            "sequence_number":1,"added_snapshot_id":1,"content":content,
            "first_row_id":(!delete).then_some(0)
        }))?;
        let mut entry: Entry = serde_json::from_value(json!({"status":1,"data_file":{
            "content":content,"file_path":name,"file_format":if delete {"PUFFIN"} else {"PARQUET"},
            "record_count":if delete {1} else {5},"file_size_in_bytes":100,
            "referenced_data_file":delete.then_some("temperature"),"content_offset":delete.then_some(4),
            "content_size_in_bytes":delete.then_some(32)
        }}))?;
        let nan = if delete { -f64::NAN } else { f64::NAN };
        entry.data_file.partition = [
            (
                name.to_owned(),
                Value::Union(u32::from(delete), Box::new(Value::Double(nan))),
            ),
            ("bucket".to_owned(), Value::Int(3)),
        ]
        .into();
        Ok(DecodedManifest {
            descriptor,
            entries: vec![entry],
            partition_ids: [(1000, name.to_owned()), (1001, "bucket".to_owned())].into(),
        })
    };
    let mut data = manifest(false)?;
    let mut deletes = manifest(true)?;
    snapshot.expected = Some(vec![data.descriptor.clone(), deletes.descriptor.clone()]);
    let resolve = |data: &DecodedManifest, deletes: &DecodedManifest| {
        ResolvedSnapshot::resolve(snapshot.clone(), vec![deletes.clone(), data.clone()])
    };
    let result = resolve(&data, &deletes)?;
    let file = &result.files[0];
    assert!(matches!(file.partition["temperature"], Value::Union(0, _)));
    let dv = file.dv.as_ref().ok_or("missing deletion vector")?;
    assert!(matches!(dv.partition["renamed"], Value::Union(1, _)));

    let mut wrong = deletes.clone();
    wrong.entries[0]
        .data_file
        .partition
        .insert("bucket".into(), Value::Int(4));
    assert!(resolve(&data, &wrong).is_err());
    for (a, b) in [
        (Value::Double(0.0), Value::Double(-0.0)),
        (Value::Float(-0.0), Value::Float(0.0)),
    ] {
        data.entries[0]
            .data_file
            .partition
            .insert("temperature".into(), a);
        deletes.entries[0]
            .data_file
            .partition
            .insert("renamed".into(), b);
        assert!(resolve(&data, &deletes).is_err());
    }
    Ok(())
}

#[test]
fn partition_promotions_are_symmetric_and_never_narrow() {
    for (narrow, wide, equal) in [
        (Value::Int(i32::MIN), Value::Long(i64::from(i32::MIN)), true),
        (Value::Int(-1), Value::Long(i64::from(u32::MAX)), false),
        (Value::Float(0.1), Value::Double(f64::from(0.1_f32)), true),
        (Value::Float(0.1), Value::Double(0.1), false),
        (Value::Float(f32::NAN), Value::Double(-f64::NAN), true),
        (Value::Float(-0.0), Value::Double(-0.0), true),
        (Value::Float(-0.0), Value::Double(0.0), false),
        (Value::Int(1), Value::Double(1.0), false),
    ] {
        let wrapped = Value::Union(1, Box::new(narrow));
        assert_eq!(same_value(&wrapped, &wide), equal);
        assert_eq!(same_value(&wide, &wrapped), equal);
    }
}
