use std::fs;
use std::path::Path;

use serde_json::{Value, json};
use tempfile::tempdir;
use vortex_error::VortexResult;

use super::{count, open, scan};

const DATA: &[u8] = include_bytes!("../data/ids.parquet");

fn write(root: &Path, protocol: Value, mode: &str, fields: Value) -> VortexResult<()> {
    let log = root.join("_delta_log");
    fs::create_dir_all(&log)?;
    let schema = json!({"type":"struct", "fields":fields});
    let metadata = json!({"metaData":{
        "format":{"provider":"parquet"}, "schemaString":schema.to_string(),
        "partitionColumns":[], "configuration":{"delta.columnMapping.mode":mode}
    }});
    let add =
        json!({"add":{"path":"ids.parquet", "size":DATA.len(), "stats":"{\"numRecords\":4}"}});
    fs::write(
        log.join("00000000000000000000.json"),
        format!("{{\"protocol\":{protocol}}}\n{metadata}\n{add}\n"),
    )?;
    Ok(())
}

#[test]
fn only_the_selected_protocol_can_activate_mapping() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    fs::write(root.join("ids.parquet"), DATA)?;
    // The only Parquet column has name "old" and field ID 7. Make each
    // competing lookup resolve to the wrong column if it takes precedence.
    let field = |name: &str, physical: &str, id: i32| {
        json!({"name":name, "type":"long", "nullable":true, "metadata":{
            "delta.columnMapping.id":id, "delta.columnMapping.physicalName":physical,
            "delta.typeChanges":[{"fromType":"integer","toType":"long"}]
        }})
    };
    let stale = json!([field("old", "absent", 0), field("added", "old", 7)]);
    for (protocol, mode, fields) in [
        (json!({"minReaderVersion":1}), "name", stale.clone()),
        (
            json!({"minReaderVersion":3,"readerFeatures":[]}),
            "id",
            stale,
        ),
        (
            json!({"minReaderVersion":2}),
            "NaMe",
            json!([field("renamed", "old", 0), field("old", "absent", 7)]),
        ),
        (
            json!({"minReaderVersion":3, "readerFeatures":["columnMapping","typeWidening"]}),
            "ID",
            json!([field("renamed", "absent", 7), field("old", "old", 0)]),
        ),
    ] {
        write(root, protocol, mode, fields)?;
        let (rows, _) = scan(open(root, None)?, None)?;
        assert_eq!(
            rows,
            [(0, 11, None), (1, 12, None), (2, 13, None), (3, 14, None)]
        );
    }
    Ok(())
}

#[test]
fn declared_changes_are_checked_even_for_metadata_only_queries() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let field = |name: &str, from: &str, to: &str| {
        json!({"name":name,"type":to,"nullable":true,
            "metadata":{"delta.typeChanges":[{"fromType":from,"toType":to}]}})
    };
    let protocol = |feature: &str| json!({"minReaderVersion":3,"readerFeatures":[feature]});
    write(
        root,
        protocol("typeWidening-preview"),
        "none",
        json!([
            field("amount", "decimal(8,2)", "decimal(18,2)"),
            field("weight", "float", "double")
        ]),
    )?;
    count(open(root, None)?, 4);
    for (feature, from, to) in [
        ("typeWidening-preview", "integer", "double"),
        ("typeWidening", "long", "decimal(20,0)"),
        ("typeWidening", "decimal(8,2)", "decimal(10,4)"),
        ("typeWidening", "date", "timestamp_ntz"),
    ] {
        write(
            root,
            protocol(feature),
            "none",
            json!([field("measurement", from, to)]),
        )?;
        assert!(open(root, None).is_err_and(|e| {
            let message = e.to_string();
            message.contains(feature) && message.contains("measurement") && message.contains(from)
        }));
    }
    Ok(())
}
