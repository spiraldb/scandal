#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        reason = "An integration test is a module of its own."
    )
)]

use scandal::format::{Formats, Lookup, TableFormat};
use scandal::session::new_scan_session;
use scandal_iceberg::Iceberg;
use scandal_iceberg::open::latest;
use vortex_error::VortexResult;

fn discover(names: &[&str], hint: Option<u64>) -> VortexResult<String> {
    latest(
        names.iter().map(|name| format!("{name}.metadata.json")),
        hint,
    )
}

#[test]
fn stale_hint_follows_only_consecutive_hadoop_versions() -> VortexResult<()> {
    let paths = [
        "v5.metadata.json",
        "v3.metadata.json.gz",
        "v1.metadata.json",
        "v2.gz.metadata.json",
    ];
    assert_eq!(latest(paths.map(String::from), Some(1))?, paths[1]);
    assert_eq!(latest(paths.map(String::from), None)?, paths[0]);
    assert!(discover(&["v2"], Some(1)).is_err());
    assert!(discover(&["v1", "v1.gz", "v2"], Some(1)).is_err());
    assert!(discover(&["v1", "v2", "v2.gz", "v3"], Some(1)).is_err());
    Ok(())
}

#[test]
fn malformed_gzip_suffixes_leave_a_gap() -> VortexResult<()> {
    for malformed in [
        "v2.metadata.json.gz.gz",
        "v2.gz.metadata.json.gz",
        "v2.gz.gz.metadata.json",
    ] {
        let paths = ["v1.metadata.json", malformed, "v3.metadata.json"];
        assert_eq!(latest(paths.map(String::from), Some(1))?, paths[0]);
    }
    Ok(())
}

#[test]
fn catalog_candidates_do_not_advance_a_hint() -> VortexResult<()> {
    let names = ["00001-a", "00002-b", "00002-c"];
    assert_eq!(discover(&names, Some(1))?, "00001-a.metadata.json");
    assert!(discover(&names, None).is_err());
    assert_eq!(
        discover(&["v1", "00002-b", "v3"], Some(1))?,
        "v1.metadata.json"
    );
    assert!(discover(&["v1", "00002-b", "v2"], Some(1)).is_err());
    Ok(())
}

#[test]
fn explicit_metadata_bypasses_discovery() -> VortexResult<()> {
    for path in ["metadata/v1.metadata.json", "metadata/v1.metadata.json.gz"] {
        let lookup = Iceberg.open(
            path,
            &Default::default(),
            &Formats::new(),
            &new_scan_session(),
            Default::default(),
        )?;
        assert!(matches!(lookup, Lookup::Whole(file, ..) if file == path));
    }
    Ok(())
}
