use serde_json::json;

use super::*;

fn entry(v: u64, suffix: &str) -> Entry {
    Entry {
        path: format!("{v:020}.{suffix}"),
        size: Some(1),
        actions: None,
        modified_ms: None,
    }
}

#[test]
fn newest_complete_set_and_contiguous_tail() -> VortexResult<()> {
    let mut files = vec![
        entry(2, "checkpoint.parquet"),
        entry(3, "checkpoint.0000000002.0000000002.parquet"),
        entry(3, "json"),
        entry(4, "json"),
    ];
    let hint = json!({"version":3,"parts":2});
    let r = Log::new(files.clone()).select(None, Some(&hint))?;
    assert_eq!(r.checkpoint, [files[0].clone()]);
    assert_eq!(r.commits, files[2..]);
    files.push(entry(3, "checkpoint.0000000001.0000000002.parquet"));
    let log = Log::new(files.clone());
    let r = log.select(None, None)?;
    assert_eq!(r.checkpoint, [files[4].clone(), files[1].clone()]);
    assert_eq!(r.commits, [files[3].clone()]);
    assert!(log.select(Some(2), None)?.commits.is_empty());
    assert!(log.select(Some(1), None).is_err());
    files.push(entry(6, "json"));
    assert!(Log::new(files).select(None, None).is_err());
    Ok(())
}

#[test]
fn tombstones_and_replaced_vectors() -> VortexResult<()> {
    let old = json!({"path":"x","deletionVector":{"storageType":"i","pathOrInlineDv":"old"}});
    let new = json!({"path":"x","deletionVector":{"storageType":"i","pathOrInlineDv":"new"}});
    let checkpoint = Arc::new(
        vec![
            json!({"protocol":{"minReaderVersion":3,"readerFeatures":["deletionVectors"]}}),
            json!({"metaData":{"format":{"provider":"parquet"}}}),
            json!({"add":old}),
            json!({"remove":{"path":"x"}}),
            json!({"add":{"path":"y"}}),
        ]
        .into_iter()
        .map(Action::from)
        .collect(),
    );
    let change = Arc::new(vec![
        json!({"add":new}),
        json!({"remove":old}),
        json!({"remove":{"path":"y"}}),
    ]);
    let state = Snapshot::replay(&[checkpoint], &[change])?;
    assert_eq!(state.files.len(), 1);
    assert_eq!(state.files["x"].0, new);
    Ok(())
}

#[test]
fn complete_intervals_skip_aborted_checkpoints_and_stop_at_target() -> VortexResult<()> {
    let mut aborted = entry(3, "checkpoint.parquet");
    aborted.size = Some(0);
    let whole = entry(0, "00000000000000000003.compacted.json");
    let half = entry(0, "00000000000000000001.compacted.json");
    let log = Log::new([
        aborted,
        whole.clone(),
        half.clone(),
        entry(2, "json"),
        entry(3, "json"),
    ]);
    let latest = log.select(None, None)?;
    assert!(latest.checkpoint.is_empty());
    assert_eq!(latest.commits, [whole]);
    assert_eq!(log.select(Some(2), None)?.commits, [half, entry(2, "json")]);
    assert!(log.select(Some(0), None).is_err());
    Ok(())
}

#[test]
fn timestamp_lookup_requires_original_commits_even_with_an_interval() -> VortexResult<()> {
    let log = Log::new([
        entry(0, "json"),
        entry(1, "00000000000000000002.compacted.json"),
    ]);
    assert_eq!(log.select(None, None)?.commits.len(), 2);
    assert!(log.check_history(0).is_err());
    Ok(())
}
