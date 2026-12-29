//! Cross-check the chosen snapshot, visible positions and typed constants
//! against a tiny row model. Each seed is independent and reproducible.
use std::fs;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use serde_json::json;
use tempfile::tempdir;
use vortex_error::VortexResult;
use vortex_expr::{col, is_not_null};

use super::{count, open, scan, visibility};

const DATA: &[u8] = include_bytes!("../data/ids.parquet");

#[test]
fn omitted_partition_key_is_a_null_constant() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    fs::write(root.join("ids.parquet"), DATA)?;
    let log = root.join("_delta_log");
    fs::create_dir(&log)?;
    let original = include_str!("../data/_delta_log/00000000000000000000.json");
    let commit = original
        .replace("integer", "long")
        .replace(r#""part":"7""#, "");
    fs::write(log.join("00000000000000000000.json"), commit)?;
    let plan = open(root, None)?;
    let (rows, _) = scan(Arc::clone(&plan), None)?;
    assert_eq!(
        rows,
        [(0, 11, None), (1, 12, None), (2, 13, None), (3, 14, None)]
    );
    let (rows, reads) = scan(plan, Some(is_not_null(col("part"))))?;
    assert!(rows.is_empty() && reads.is_empty());
    Ok(())
}

#[test]
#[ignore = "set SCANDAL_CASE_COUNT for generated snapshots"]
fn generated_delta() -> VortexResult<()> {
    let dir = tempdir()?;
    let root = dir.path();
    fs::write(root.join("ids.parquet"), DATA)?;
    let dv = visibility::vector(root, "i")?;
    let log = root.join("_delta_log");
    fs::create_dir(&log)?;
    let path = |v| log.join(format!("{v:020}.json"));
    let cases = std::env::var("SCANDAL_CASE_COUNT")
        .unwrap_or_else(|_| "2000".into())
        .parse::<u64>()
        .unwrap();
    for seed in 0..cases {
        let bits = seed.wrapping_mul(0x9e3779b97f4a7c15);
        let version = (bits >> 20) % 3;
        let (reader, features, mode, physical) = match bits & 3 {
            0 => (1, json!([]), "name", "absent"),
            1 => (2, json!([]), "NaMe", "old"),
            2 => (
                3,
                json!(["columnMapping", "typeWidening", "deletionVectors"]),
                "ID",
                "absent",
            ),
            _ => (
                3,
                json!(["typeWidening-preview", "deletionVectors"]),
                "id",
                "absent",
            ),
        };
        let partition = match (bits >> 8) % 3 {
            0 => json!({}),
            1 => json!({"part":null}),
            _ => json!({"part":seed.to_string()}),
        };
        let value = partition["part"]
            .as_str()
            .map(|_| i64::try_from(seed).unwrap());
        let has_dv = reader == 3 && bits & 16 != 0;
        let invalid = reader == 3 && bits & 128 != 0 && version == 2;
        let target = if invalid { "double" } else { "long" };
        let schema = json!({"type":"struct","fields":[
            {"name":"old","type":target,"metadata":{"delta.columnMapping.id":7,"delta.columnMapping.physicalName":physical,
                "delta.typeChanges":[{"fromType":"integer","toType":target}]}},
            {"name":"part","type":"long","metadata":{"delta.columnMapping.id":0,"delta.columnMapping.physicalName":"part"}}
        ]});
        let protocol = json!({"protocol":{"minReaderVersion":reader,"readerFeatures":features}});
        let mut metadata = json!({"metaData":{"format":{"provider":"parquet"},"schemaString":schema.to_string(),"partitionColumns":["part"],"configuration":{"delta.columnMapping.mode":mode}}});
        let mut stats = json!({"numRecords":4,"nullCount":{"old":0}});
        if bits & 4 != 0 {
            stats["tightBounds"] = json!(bits & 8 != 0);
        }
        let mut add = json!({"add":{"path":"ids.parquet","size":DATA.len(),"partitionValues":partition,"stats":stats.to_string()}});
        if has_dv {
            add["add"]["deletionVector"] = dv.clone();
        }
        let remove =
            json!({"remove":{"path":"ids.parquet","deletionVector":add["add"]["deletionVector"]}});
        fs::write(path(0), format!("{protocol}\n{metadata}\n{add}"))?;
        fs::write(path(1), remove.to_string())?;
        let config = &mut metadata["metaData"]["configuration"];
        config["delta.enableInCommitTimestamps"] = json!("true");
        config["delta.inCommitTimestampEnablementVersion"] = json!("2");
        config["delta.inCommitTimestampEnablementTimestamp"] = json!("2000");
        let mut ict = protocol;
        ict["protocol"]["minWriterVersion"] = json!(7);
        ict["protocol"]["writerFeatures"] = json!(["inCommitTimestamp"]);
        let info = json!({"commitInfo":{"inCommitTimestamp":2000}});
        fs::write(path(2), format!("{info}\n{ict}\n{metadata}\n{add}"))?;
        for v in 0..2 {
            fs::File::open(path(v))?.set_modified(UNIX_EPOCH + Duration::from_millis(1000))?;
        }
        let ms = [1000, 1001, 2000][usize::try_from(version).unwrap()];
        let result = open(root, Some(("timestamp", ms.to_string())));
        if invalid {
            assert!(
                result.is_err_and(|e| e.to_string().contains("typeWidening")),
                "seed {seed}"
            );
            continue;
        }
        let plan = result?;
        let visible = (0..4u64).filter(|i| version != 1 && (!has_dv || i % 2 == 0));
        count(Arc::clone(&plan), visible.clone().count() as u64);
        let filter = (bits & 64 != 0).then(|| is_not_null(col("part")));
        let expected = visible
            .filter(|_| filter.is_none() || value.is_some())
            .map(|i| (i, 11 + i64::try_from(i).unwrap(), value))
            .collect::<Vec<_>>();
        let (rows, _) = scan(plan, filter)?;
        assert_eq!(rows, expected, "seed {seed}");
    }
    Ok(())
}
