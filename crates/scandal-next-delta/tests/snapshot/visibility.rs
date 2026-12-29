use super::{count, open, scan, values};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use roaring::RoaringTreemap;
use scandal_next::format::{Formats, Lookup, Options, TableFormat};
use scandal_next::kernel::RowSet;
use scandal_next::lookup::Entry;
use scandal_next::plan::Directory;
use scandal_next::seam::load;
use scandal_next::session::new_scan_session;
use scandal_next_delta::Delta;
use serde_json::{Value, json};
use tempfile::tempdir;
use uuid::Uuid;
use vortex_buffer::ByteBuffer;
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
    let mut metadata = json!({"metaData":{"schemaString":schema.to_string(),"partitionColumns":[],
         "format":{"provider":"parquet"},"configuration":{"delta.columnMapping.mode":mode}}});
    let mut protocol = json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
         "readerFeatures":["columnMapping","typeWidening","deletionVectors"]}});
    if entries
        .iter()
        .any(|a| a["commitInfo"]["inCommitTimestamp"].is_number())
    {
        metadata["metaData"]["configuration"]["delta.enableInCommitTimestamps"] = json!("true");
        protocol["protocol"]["writerFeatures"] = json!([
            "columnMapping",
            "typeWidening",
            "deletionVectors",
            "inCommitTimestamp"
        ]);
    }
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

pub(super) fn vector(root: &Path, kind: &str) -> VortexResult<Value> {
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

#[test]
fn timestamp_travel_across_ict_enablement() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let log = root.join("_delta_log");
    let commit = |v: u64| log.join(format!("{v:020}.json"));
    let file = |name| json!({"add":{"path":name,"size":DATA.len(),"stats":"{\"numRecords\":4}"}});
    write(root, "name", &[file("a")])?;
    let at = |ms: i64| open(root, Some(("timestamp", ms.to_string())));
    let mut initial = serde_json::Deserializer::from_slice(&fs::read(commit(0))?)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let mut metadata = initial.remove(1);
    let mut protocol = initial.remove(0);
    protocol["protocol"]["writerFeatures"] = json!([
        "columnMapping",
        "typeWidening",
        "deletionVectors",
        "inCommitTimestamp"
    ]);
    metadata["metaData"]["configuration"] = json!({
        "delta.columnMapping.mode":"name",
        "delta.enableInCommitTimestamps":"true",
        "delta.inCommitTimestampEnablementVersion":"2",
        "delta.inCommitTimestampEnablementTimestamp":"2000"
    });
    fs::write(commit(1), r#"{"remove":{"path":"a"}}"#)?;
    fs::write(
        commit(2),
        format!(
            "{}\n{protocol}\n{metadata}\n{}",
            json!({"commitInfo":{"inCommitTimestamp":2000}}),
            file("b")
        ),
    )?;
    fs::write(
        commit(3),
        format!(
            "{}\n{}",
            json!({"commitInfo":{"inCommitTimestamp":3000}}),
            file("c")
        ),
    )?;
    for (v, modified) in [(0, 1000), (1, 1000), (2, 5000), (3, 6000)] {
        fs::File::open(commit(v))?.set_modified(UNIX_EPOCH + Duration::from_millis(modified))?;
    }
    for (ms, rows) in [
        (1000, 4),
        (1001, 0),
        (1999, 0),
        (2000, 4),
        (2999, 4),
        (3000, 8),
    ] {
        count(at(ms)?, rows);
    }
    // A checkpoint can supply the boundary without reading its file actions.
    let checkpoint = log.join(format!("{:020}.checkpoint.{}.json", 2, Uuid::nil()));
    let sidecar = json!({"sidecar":{"path":"unavailable.parquet","sizeInBytes":1024}});
    fs::write(
        checkpoint,
        format!(
            "{}\n{protocol}\n{metadata}\n{sidecar}",
            json!({"checkpointMetadata":{"version":2}})
        ),
    )?;
    count(at(1000)?, 4);

    // ICT is disabled in the current snapshot. Even v2 now uses its mtime.
    metadata["metaData"]["configuration"] = json!({"delta.columnMapping.mode":"name"});
    fs::write(commit(4), metadata.to_string())?;
    count(at(2500)?, 0);
    Ok(())
}

#[test]
fn missing_mtime_cannot_use_writer_clock() -> VortexResult<()> {
    let session = new_scan_session();
    let formats = Formats::new().file(scandal_next_parquet::Parquet);
    let options = Options::from([("timestamp".into(), "1234".into())]);
    let Lookup::List(_, listing) =
        Delta.open("table", &options, &formats, &session, Default::default())?
    else {
        panic!("expected Delta listing");
    };
    let Lookup::Whole(_, parse, resume) = listing(vec![Entry {
        path: "table/_delta_log/00000000000000000000.json".into(),
        ..Entry::default()
    }])?
    else {
        panic!("expected latest commit probe");
    };
    let commit = br#"{"commitInfo":{"timestamp":1234}}"#;
    let batch = load(
        &parse(commit.len() as u64, Default::default())?,
        &session,
        |_| Ok(ByteBuffer::copy_from(commit)),
    )?;
    assert!(resume(batch).is_err_and(|e| e.to_string().contains("modification time")));
    Ok(())
}

#[test]
fn packed_vectors_share_the_file_header() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let first = vector(root, "p")?;
    let path = first["pathOrInlineDv"]
        .as_str()
        .unwrap()
        .strip_prefix("file://")
        .unwrap();
    let mut bytes = fs::read(path)?;
    let mut second = first.clone();
    second["offset"] = json!(bytes.len());
    bytes.extend_from_within(3..);
    fs::write(path, bytes)?;
    let mut entries = vec![];
    for (name, vector) in [("a", first.clone()), ("b", second)] {
        fs::write(root.join(name), DATA)?;
        entries.push(json!({"add":{"path":name,"size":DATA.len(),"deletionVector":vector,"stats":"{\"numRecords\":4}"}}));
    }
    write(root, "name", &entries)?;
    let (rows, reads) = values(open(root, None)?, None)?;
    let stride = Directory::STRIDE;
    assert_eq!(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        [0, 2, stride, stride + 2]
    );
    assert_eq!(
        reads
            .iter()
            .filter(|(p, offset)| p == path && *offset == 0)
            .count(),
        1,
        "{reads:?}"
    );
    Ok(())
}
