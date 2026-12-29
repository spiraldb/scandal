use super::{count, open, scan};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use roaring::RoaringTreemap;
use scandal::kernel::RowSet;
use scandal_next::plan::Directory;
use serde_json::{Value, json};
use tempfile::tempdir;
use uuid::Uuid;
use vortex_error::VortexResult;
use vortex_expr::{col, lit, lt};

// PyArrow int32 "old", Parquet field ID 7, values 11..15 in two groups.
const DATA: &[u8] = include_bytes!("../data/ids.parquet");

fn write(root: &Path, mode: &str, entries: &[Value]) -> VortexResult<()> {
    let log = root.join("_delta_log");
    fs::create_dir_all(&log)?;
    let field = |name: &str, id: i32, physical: &str| {
        json!({
            "name":name,"type":"long","nullable":true,
            "metadata":{"delta.columnMapping.id":id,"delta.columnMapping.physicalName":physical}
        })
    };
    let physical = if mode == "name" { "old" } else { "renamed" };
    let schema =
        json!({"type":"struct","fields":[field("logical",7,physical),field("added",8,"absent")]});
    let metadata = json!({"metaData":{"schemaString":schema.to_string(),"partitionColumns":[],
         "format":{"provider":"parquet"},"configuration":{"delta.columnMapping.mode":mode}}});
    let protocol = json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
         "readerFeatures":["columnMapping","typeWidening","deletionVectors"]}});
    let mut actions = vec![protocol, metadata];
    actions.extend_from_slice(entries);
    fs::write(
        log.join("00000000000000000000.json"),
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )?;
    Ok(())
}

fn vector(root: &Path, kind: &str) -> VortexResult<Value> {
    let mut payload = RowSet::DV_MAGIC.to_vec();
    RoaringTreemap::from_iter([1, 3]).serialize_into(&mut payload)?;
    let id = Uuid::from_u128(83);
    let path = root
        .join("prefix")
        .join(format!("deletion_vector_{id}.bin"));
    let mut frame = vec![1, 0, 0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    frame.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());
    fs::create_dir_all(root.join("prefix"))?;
    fs::write(&path, frame)?;
    let value = match kind {
        "i" => z85::encode(&payload),
        "u" => format!("prefix{}", z85::encode(id.as_bytes())),
        _ => format!("file://{}", path.display()),
    };
    Ok(json!({"storageType":kind,"pathOrInlineDv":value,
              "offset":(kind!="i").then_some(3),"sizeInBytes":payload.len(),"cardinality":2}))
}

#[test]
fn mapping_widening_and_vector_coordinates() -> VortexResult<()> {
    for (mode, kind) in [("id", "u"), ("name", "i"), ("id", "p")] {
        let dir = tempdir()?;
        let root = dir.path();
        fs::write(root.join("a file"), DATA)?;
        fs::write(root.join("b"), DATA)?;
        let stats = json!({"numRecords":4,"tightBounds":false}).to_string();
        let dv = vector(root, kind)?;
        let a =
            json!({"add":{"path":"a%20file","size":DATA.len(),"stats":stats,"deletionVector":dv}});
        let b = json!({"add":{"path":"b","size":DATA.len(),"stats":stats}});
        write(root, mode, &[b, a])?;
        let plan = open(root, None)?;
        count(Arc::clone(&plan), 6);
        let (rows, _) = scan(plan, None)?;
        let s = Directory::STRIDE;
        assert_eq!(
            rows,
            [
                (0, 11, None),
                (2, 13, None),
                (s, 11, None),
                (s + 1, 12, None),
                (s + 2, 13, None),
                (s + 3, 14, None)
            ]
        );
    }
    Ok(())
}

#[test]
fn no_stats_and_pruning_before_open() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    fs::write(root.join("b"), DATA)?;
    let missing = json!({"add":{"path":"missing","size":DATA.len(),
        "stats":json!({"numRecords":4,"minValues":{"old":51}}).to_string(),
        "deletionVector": {"storageType":"p","pathOrInlineDv":"no.bin","offset":1,"sizeInBytes":100,"cardinality":1}}});
    let b = json!({"add":{"path":"b","size":DATA.len()}});
    write(root, "name", &[b, missing])?;
    let plan = open(root, None)?;
    let (rows, _) = scan(plan, Some(lt(col("logical"), lit(20i64))))?;
    assert_eq!(rows.len(), 4);
    Ok(())
}

#[test]
fn in_commit_time_and_protocol_at_the_requested_snapshot() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let log = root.join("_delta_log");
    let info = |ms| json!({"commitInfo":{"inCommitTimestamp":ms,"timestamp":999}});
    let file = json!({"add":{"path":"a","size":DATA.len(),"stats":"{\"numRecords\":4}"}});
    write(root, "name", &[info(100), file])?;
    for (version, actions) in [
        (1, vec![info(110), json!({"remove":{"path":"a"}})]),
        (
            2,
            vec![
                info(120),
                json!({"protocol":{"minReaderVersion":3,"readerFeatures":["variantType"]}}),
            ],
        ),
    ] {
        fs::write(
            log.join(format!("{version:020}.json")),
            actions
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )?;
    }
    let at = |ms: i64| open(root, Some(("timestamp", ms.to_string())));
    assert!(at(99).is_err());
    count(at(109)?, 4);
    count(at(110)?, 0);
    assert!(at(120).is_err_and(|e| e.to_string().contains("variantType")));
    assert!(open(root, None).is_err_and(|e| e.to_string().contains("variantType")));
    Ok(())
}
