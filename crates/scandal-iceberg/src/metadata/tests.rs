use super::*;
use apache_avro::{Schema as AvroSchema, Writer, types::Value as AvroValue};
use flate2::{Compression, write::GzEncoder};
#[cfg(feature = "lowering")]
use scandal::{
    compile::EvidenceEvaluator,
    plan::{FieldMapping, FieldOrdinal},
};
use serde_json::json;
#[cfg(feature = "lowering")]
use std::collections::BTreeMap;
use std::io::Write;
use vortex_array::dtype::{DType, Nullability};
#[cfg(feature = "lowering")]
use vortex_array::scalar::Scalar;

const TABLE: &[u8] = br#"{
    "format-version":3,"table-uuid":"12345678-1234-1234-1234-123456789abc","next-row-id":100,
    "schemas":[{"schema-id":0,"fields":[]},{"schema-id":1,"fields":[
        {"id":8,"name":"n","type":"long","required":true,"initial-default":13}]}],
    "current-schema-id":1,"current-snapshot-id":10,
    "refs":{"old":{"type":"tag","snapshot-id":10},"dev":{"type":"branch","snapshot-id":10}},
    "snapshots":[{"snapshot-id":10,"manifest-list":"list","schema-id":0,"sequence-number":3,
        "first-row-id":80,"added-rows":20}]
}"#;

#[test]
fn gzip_and_reference_schema_evolution() -> Result<(), Box<dyn std::error::Error>> {
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(TABLE)?;
    let table = TableMetadata::parse(&gzip.finish()?)?;
    for selector in [SnapshotSelector::Current, SnapshotSelector::Ref("dev")] {
        assert_eq!(
            table.select(selector)?.schema.fields[0].initial_default,
            Some(json!(13))
        );
    }
    for selector in [SnapshotSelector::Id(10), SnapshotSelector::Ref("old")] {
        assert_eq!(table.select(selector)?.schema.schema_id, 0);
    }
    assert!(table.select(SnapshotSelector::Ref("other")).is_err());
    assert!(table.select(SnapshotSelector::Id(9)).is_err());
    Ok(())
}

const LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[
    {"name":"manifest_path","type":"string"},{"name":"manifest_length","type":"long"},
    {"name":"partition_spec_id","type":"int"},{"name":"content","type":"int"},
    {"name":"sequence_number","type":"long"},{"name":"added_snapshot_id","type":"long"},
    {"name":"first_row_id","type":["null","long"]}]}"#;

const MANIFEST: &str = r#"{"type":"record","name":"manifest_entry","fields":[
    {"name":"status","type":"int"},
    {"name":"data_file","type":{"type":"record","name":"file","fields":[
        {"name":"content","type":"int"},{"name":"file_format","type":"string"},
        {"name":"file_path","type":"string"},{"name":"record_count","type":"long"},
        {"name":"file_size_in_bytes","type":"long"},{"name":"first_row_id","type":["null","long"]},
        {"name":"referenced_data_file","type":["null","string"]},
        {"name":"content_offset","type":["null","long"]},{"name":"content_size_in_bytes","type":["null","long"]},
        {"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"bound",
            "fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]}
    ]}}
]}"#;

fn avro(schema: &str, rows: Vec<Value>) -> Result<Vec<u8>, apache_avro::Error> {
    let schema = AvroSchema::parse_str(schema)?;
    let mut writer = Writer::new(&schema, Vec::new())?;
    for row in rows {
        writer.append_value(AvroValue::try_from(row)?.resolve(&schema)?)?;
    }
    writer.into_inner()
}

fn entry(path: &str, status: i32, first: Option<i64>) -> Value {
    json!({"status":status,"data_file":{"content":0,"file_format":"custom-Columnar",
        "file_path":path,"record_count":4,"file_size_in_bytes":100,"first_row_id":first,
        "referenced_data_file":null,"content_offset":null,"content_size_in_bytes":null,
        "lower_bounds":[{"key":8,"value":"ABCD"}]}})
}

#[test]
fn unordered_manifests_lineage_metrics_and_deletes() -> Result<(), Box<dyn std::error::Error>> {
    let data = avro(
        MANIFEST,
        vec![
            entry("a", 1, None),
            entry("gone", 2, None),
            entry("explicit", 1, Some(12)),
            entry("b", 1, None),
        ],
    )?;
    let deletes = avro(
        MANIFEST,
        vec![json!({"status":1,"data_file":{
        "content":1,"file_format":"PUFFIN","file_path":"dv","record_count":2,
        "file_size_in_bytes":120,"first_row_id":null,"referenced_data_file":"b",
        "content_offset":4,"content_size_in_bytes":50,"lower_bounds":null}})],
    )?;
    let list = avro(
        LIST,
        vec![
            json!({"manifest_path":"d","manifest_length":data.len(),"partition_spec_id":0,
            "content":0,"sequence_number":3,"added_snapshot_id":10,"first_row_id":80}),
            json!({"manifest_path":"p","manifest_length":deletes.len(),"partition_spec_id":0,
            "content":1,"sequence_number":3,"added_snapshot_id":10,"first_row_id":null}),
        ],
    )?;
    let mut snapshot = TableMetadata::parse(TABLE)?.select(SnapshotSelector::Current)?;
    let manifests = snapshot.manifests(&list)?;
    assert!(manifests[0].decode(&data[1..]).is_err());
    let data = manifests[0].decode(&data)?;
    // Deleted (`status == 2`) entries are skipped before `from_value`.
    assert_eq!(data.entries.len(), 3);
    let deletes = manifests[1].decode(&deletes)?;
    assert!(ResolvedSnapshot::resolve(snapshot.clone(), vec![data.clone()]).is_err());
    let resolved =
        ResolvedSnapshot::resolve(snapshot.clone(), vec![deletes.clone(), data.clone()])?;
    assert_eq!(resolved.files.len(), 3);
    assert_eq!(resolved.files[0].file_format, "custom-Columnar");
    assert_eq!(resolved.files[0].lower_bounds[&8], b"ABCD");
    assert_eq!(resolved.files[1].first_row_id, Some(12));
    assert_eq!(resolved.files[2].first_row_id, Some(84));
    assert_eq!(resolved.files[2].sequence_number, 3);
    assert_eq!(resolved.files[2].dv.as_ref().map(|dv| dv.offset), Some(4));
    for mutation in 0..5 {
        let mut bad = deletes.clone();
        let entry = &mut bad.entries[0];
        match mutation {
            0 => entry.data_file.content = 2,
            1 => entry.data_file.content_offset = Some(i64::MAX),
            2 => entry.sequence_number = Some(2),
            3 => entry.data_file.referenced_data_file = Some("missing".into()),
            _ => bad.entries.push(bad.entries[0].clone()),
        }
        assert!(ResolvedSnapshot::resolve(snapshot.clone(), vec![data.clone(), bad]).is_err());
    }
    Ok(())
}

#[test]
fn explicit_mapping_resolves_missing_ids_without_overriding_embedded_ids()
-> Result<(), Box<dyn std::error::Error>> {
    let mut json: Value = serde_json::from_slice(TABLE)?;
    let aliases = json!([
        {"field-id":8,"names":["legacy","n"]},
        {"field-id":9,"names":["old.name"],"fields":[{"field-id":10,"names":["legacy"]}]}
    ]);
    json["properties"] = json!({"schema.name-mapping.default":aliases.to_string()});
    let selected =
        TableMetadata::parse(&serde_json::to_vec(&json)?)?.select(SnapshotSelector::Current)?;
    let mapping = selected.name_mapping.as_deref().ok_or("missing mapping")?;
    let dtype = DType::Struct(
        [("legacy", DType::Null), ("n", DType::Null)]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    assert_eq!(
        mapping
            .children("old.name")
            .and_then(|m| m.field_id("legacy")),
        Some(10)
    );
    assert_eq!(
        NameMapping::physical_ids(Some(mapping), &dtype, Some(vec![None, Some(14)]), |_| false)?,
        [Some(8), Some(14)]
    );
    assert!(NameMapping::physical_ids(None, &dtype, None, |_| false).is_err());
    // A native zero-based ID sequence would shift every column by one.
    assert!(
        NameMapping::physical_ids(Some(mapping), &dtype, Some(vec![Some(0), Some(1)]), |_| {
            false
        })
        .is_err()
    );
    let mut changed = json.clone();
    let mut previous = changed["schemas"][1].clone();
    previous["schema-id"] = json!(124);
    previous["fields"][0]["type"] = json!({"type":"list","element":"int","element-id":10});
    changed["schemas"][1]["fields"][0]["type"] =
        json!({"type":"list","element":"int","element-id":11});
    changed["schemas"]
        .as_array_mut()
        .ok_or("missing schemas")?
        .push(previous);
    let snapshot =
        TableMetadata::parse(&serde_json::to_vec(&changed)?)?.select(SnapshotSelector::Current)?;
    let id = snapshot.schema.fields[0].id;
    assert!(
        NameMapping::physical_ids(
            Some(&snapshot.file_mapping),
            &dtype,
            Some(vec![Some(id), Some(14)]),
            |_| false
        )
        .is_err()
    );
    let ignored = NameMapping::parse(r#"[{"names":["legacy","n"]}]"#)?;
    assert_eq!(
        NameMapping::physical_ids(Some(&ignored), &dtype, None, |_| false)?,
        [None, None]
    );
    let missing = NameMapping::parse(r#"[{"field-id":8,"names":["legacy"]}]"#)?;
    assert!(NameMapping::physical_ids(Some(&missing), &dtype, None, |_| false).is_err());
    for invalid in [
        r#"[{"field-id":1,"names":["a"]},{"field-id":2,"names":["a"]}]"#,
        r#"[{"field-id":1,"names":["a"]},{"field-id":1,"names":["b"]}]"#,
    ] {
        json["properties"]["schema.name-mapping.default"] = json!(invalid);
        assert!(TableMetadata::parse(&serde_json::to_vec(&json)?).is_err());
    }
    Ok(())
}

#[cfg(feature = "lowering")]
#[test]
fn embedded_field_ids_precede_identity_partitions_then_aliases_then_defaults()
-> Result<(), Box<dyn std::error::Error>> {
    let mut table: Value = serde_json::from_slice(TABLE)?;
    table["partition-specs"] = json!([{"spec-id":5,"fields":[
        {"field-id":1001,"source-id":8,"name":"alias","transform":"identity"},
        {"field-id":1002,"source-id":8,"name":"hash","transform":"bucket[32]"}
    ]}]);
    let mut selected =
        TableMetadata::parse(&serde_json::to_vec(&table)?)?.select(SnapshotSelector::Current)?;
    let schema = MANIFEST.replace(
        r#"{"name":"content","type":"int"}"#,
        r#"{"name":"content","type":"int"},
        {"name":"partition","type":{"type":"record","name":"partition","fields":[
            {"name":"renamed","field-id":1001,"type":["null","long"]},
            {"name":"alias","field-id":1002,"type":"int"}]}}"#,
    );
    let mut row = entry("data", 1, None);
    row["data_file"]["partition"] = json!({"renamed":27,"alias":3});
    let bytes = avro(&schema, vec![row])?;
    let list = avro(
        LIST,
        vec![
            json!({"manifest_path":"m","manifest_length":bytes.len(),"content":0,
        "sequence_number":3,"added_snapshot_id":10,"partition_spec_id":5,"first_row_id":80}),
        ],
    )?;
    let m = selected.manifests(&list)?;
    let resolved = ResolvedSnapshot::resolve(selected, vec![m[0].decode(&bytes)?])?;
    let file = &resolved.files[0];
    let schema = &resolved.snapshot.schema;
    let session = EvidenceEvaluator::default_session();
    let mut evolution = schema.evolution(session)?;
    file.apply_identity_partitions(schema, &mut evolution, session)?;
    let dtype = evolution.table_dtype();
    assert_eq!(
        evolution.resolve_mappings(dtype, Some(&[Some(12)]))?,
        [FieldMapping::Constant(Scalar::from(27_i64))]
    );
    assert_eq!(
        evolution.resolve_mappings(dtype, Some(&[Some(8)]))?,
        [FieldMapping::Physical(FieldOrdinal(0))]
    );
    let mapping = NameMapping::parse(r#"[{"field-id":8,"names":["n"]}]"#)?;
    let has_identity = |id| evolution.missing_default(id).is_some();
    assert_eq!(
        NameMapping::physical_ids(Some(&mapping), dtype, None, has_identity)?,
        [None]
    );
    assert_eq!(
        NameMapping::physical_ids(Some(&mapping), dtype, Some(vec![Some(8)]), has_identity)?,
        [Some(8)]
    );
    assert!(file.column_bounds(&evolution).is_empty());
    Ok(())
}

#[cfg(feature = "lowering")]
#[test]
fn identity_partition_lowerer_handles_temporal_and_primitive_types() -> VortexResult<()> {
    let schema = crate::metadata::Schema {
        schema_id: 0,
        fields: vec![
            crate::metadata::Field {
                id: 1,
                name: "d".into(),
                required: false,
                field_type: json!("date"),
                initial_default: None,
            },
            crate::metadata::Field {
                id: 2,
                name: "t".into(),
                required: false,
                field_type: json!("time"),
                initial_default: None,
            },
            crate::metadata::Field {
                id: 3,
                name: "ts".into(),
                required: false,
                field_type: json!("timestamp"),
                initial_default: None,
            },
            crate::metadata::Field {
                id: 4,
                name: "tstz".into(),
                required: false,
                field_type: json!("timestamptz"),
                initial_default: None,
            },
            crate::metadata::Field {
                id: 5,
                name: "tsns".into(),
                required: false,
                field_type: json!("timestamp_ns"),
                initial_default: None,
            },
            crate::metadata::Field {
                id: 6,
                name: "label".into(),
                required: false,
                field_type: json!("string"),
                initial_default: None,
            },
            crate::metadata::Field {
                id: 7,
                name: "nullable_int".into(),
                required: false,
                field_type: json!("int"),
                initial_default: None,
            },
        ],
    };
    let session = EvidenceEvaluator::default_session();
    let base_evolution = schema.evolution(session)?;
    let lowerer = schema.identity_partition_lowerer(&base_evolution);

    let mut identity_partitions = BTreeMap::new();
    identity_partitions.insert(1, AvroValue::Date(19_000));
    identity_partitions.insert(2, AvroValue::TimeMicros(123_456));
    identity_partitions.insert(3, AvroValue::TimestampMicros(1_700_000_000_000_000));
    identity_partitions.insert(4, AvroValue::TimestampMicros(1_700_000_000_000_000));
    identity_partitions.insert(5, AvroValue::TimestampNanos(1_700_000_000_000_000_000));
    identity_partitions.insert(6, AvroValue::String("us-east".into()));
    identity_partitions.insert(7, AvroValue::Null);

    let file = crate::metadata::DataFile {
        file_format: "PARQUET".into(),
        path: "p.parquet".into(),
        file_size: 100,
        row_count: 10,
        first_row_id: None,
        sequence_number: 1,
        file_sequence_number: 1,
        snapshot_id: 1,
        partition_spec_id: 0,
        partition: BTreeMap::new(),
        transforms: Default::default(),
        identity_partitions,
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        null_counts: BTreeMap::new(),
        nan_counts: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        dv: None,
    };

    let mut evo_fast = base_evolution.clone();
    lowerer.apply(&file, &mut evo_fast)?;
    let mut evo_direct = base_evolution;
    file.apply_identity_partitions(&schema, &mut evo_direct, session)?;

    for id in 1..=7 {
        let fast = evo_fast
            .missing_default(id)
            .ok_or_else(|| vortex_error::vortex_err!("fast missing default for {id}"))?;
        let direct = evo_direct
            .missing_default(id)
            .ok_or_else(|| vortex_error::vortex_err!("direct missing default for {id}"))?;
        assert_eq!(fast, direct, "mismatch for field id {id}");
    }
    assert!(
        evo_fast
            .missing_default(7)
            .ok_or_else(|| vortex_error::vortex_err!("missing default for 7"))?
            .is_null()
    );
    assert!(
        !evo_fast
            .missing_default(1)
            .ok_or_else(|| vortex_error::vortex_err!("missing default for 1"))?
            .is_null()
    );
    assert_eq!(
        evo_fast
            .missing_default(6)
            .ok_or_else(|| vortex_error::vortex_err!("missing default for 6"))?,
        &Scalar::from("us-east").cast(&evo_fast.fields()[5].dtype)?
    );
    Ok(())
}

#[test]
fn multiple_source_partition_transforms_do_not_supply_identity_values()
-> Result<(), Box<dyn std::error::Error>> {
    let mut table: Value = serde_json::from_slice(TABLE)?;
    table["partition-specs"] = json!([{"spec-id":4,"fields":[{"field-id":1000,"source-ids":[8,9],"transform":"custom","name":"derived"}]}]);
    let select = |table: &Value| -> Result<SelectedSnapshot, Box<dyn std::error::Error>> {
        Ok(TableMetadata::parse(&serde_json::to_vec(table)?)?.select(SnapshotSelector::Current)?)
    };
    assert!(
        select(&table)?
            .identity_fields(4, &BTreeMap::new())?
            .is_empty()
    );
    table["partition-specs"][0]["fields"][0]["transform"] = json!("identity");
    assert!(
        select(&table)?
            .identity_fields(4, &BTreeMap::new())
            .is_err()
    );
    Ok(())
}

#[test]
fn v2_sequence_inheritance_and_deletes() -> Result<(), Box<dyn std::error::Error>> {
    let table = json!({
        "format-version":2,"table-uuid":"test","schemas":[{"schema-id":1,"fields":[]}],
        "current-schema-id":1,"current-snapshot-id":10,
        "snapshots":[{"snapshot-id":10,"manifest-list":"list","schema-id":1,"sequence-number":3}]
    });
    let table = TableMetadata::parse(&serde_json::to_vec(&table)?)?;
    let mut schema: Value = serde_json::from_str(MANIFEST)?;
    let fields = schema["fields"]
        .as_array_mut()
        .ok_or("missing fixture fields")?;
    fields[1]["type"]["fields"]
        .as_array_mut()
        .ok_or("missing fixture fields")?
        .retain(|f| {
            !matches!(
                f["name"].as_str(),
                Some(
                    "first_row_id"
                        | "referenced_data_file"
                        | "content_offset"
                        | "content_size_in_bytes"
                )
            )
        });
    for name in ["sequence_number", "file_sequence_number", "snapshot_id"] {
        fields.push(json!({"name":name,"type":["null","long"]}));
    }
    let mut list: Value = serde_json::from_str(LIST)?;
    list["fields"]
        .as_array_mut()
        .ok_or("missing fixture fields")?
        .pop();
    let file = |content, path, seq: Option<i64>| {
        json!({
            "status":if seq.is_some(){0}else{1},"snapshot_id":seq,"sequence_number":seq,"file_sequence_number":seq,
            "data_file":{"content":content,"file_format":"PARQUET","file_path":path,
            "record_count":4,"file_size_in_bytes":100,"lower_bounds":null}
        })
    };
    for content in [1, 2] {
        let data = avro(
            &schema.to_string(),
            vec![file(0, "prior", Some(1)), file(0, "new", None)],
        )?;
        let deletes = avro(&schema.to_string(), vec![file(content, "delete", None)])?;
        let bytes = avro(
            &list.to_string(),
            vec![
                json!({"manifest_path":"d","manifest_length":data.len(),"partition_spec_id":0,
                "content":0,"sequence_number":3,"added_snapshot_id":10}),
                json!({"manifest_path":"p","manifest_length":deletes.len(),"partition_spec_id":0,
                "content":1,"sequence_number":2,"added_snapshot_id":9}),
            ],
        )?;
        let mut selected = table.select(SnapshotSelector::Current)?;
        let manifests = selected.manifests(&bytes)?;
        let result = ResolvedSnapshot::resolve_with_positions(
            selected,
            vec![manifests[0].decode(&data)?, manifests[1].decode(&deletes)?],
        );
        if content == 2 {
            assert!(
                result
                    .err()
                    .ok_or("accepted equality deletes")?
                    .to_string()
                    .contains("equality deletes")
            );
            continue;
        }
        let (snapshot, positions) = result?;
        assert_eq!(positions[0].targets, vec![0]);
        let f = &snapshot.files[1];
        assert_eq!(
            (
                f.sequence_number,
                f.file_sequence_number,
                f.snapshot_id,
                f.first_row_id
            ),
            (3, 3, 10, None)
        );
    }
    Ok(())
}
