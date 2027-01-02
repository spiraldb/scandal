// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! VORTEX_DUCKDB_S3_URI names a file with the rows of
//! SELECT i AS id, i * 2 AS doubled FROM range(1000) t(i).

use crate::duckdb::Connection;
use crate::duckdb::Database;

fn s3_uri() -> String {
    std::env::var("VORTEX_DUCKDB_S3_URI").expect("VORTEX_DUCKDB_S3_URI must be set")
}

fn database_connection() -> Connection {
    let db = Database::open_in_memory().unwrap();
    crate::initialize(&db).unwrap();
    let conn = db.connect().unwrap();
    conn.query("LOAD httpfs").unwrap();
    conn
}

#[test]
#[ignore = "requires an S3 endpoint"]
fn s3_scan() {
    let uri = s3_uri();
    let reader = database_connection();
    let mut actual = Vec::new();
    for chunk in reader
        .query(&format!("SELECT id, doubled FROM scandal_vortex('{uri}')"))
        .unwrap()
    {
        let len = usize::try_from(chunk.len()).unwrap();
        let ids = chunk.get_vector(0);
        let doubled = chunk.get_vector(1);
        assert!((0..chunk.len()).all(|i| !ids.row_is_null(i) && !doubled.row_is_null(i)));
        actual.extend(
            ids.as_slice_with_len::<i64>(len)
                .iter()
                .copied()
                .zip(doubled.as_slice_with_len::<i64>(len).iter().copied()),
        );
    }
    actual.sort_unstable();
    assert_eq!(actual, (0..1000i64).map(|i| (i, i * 2)).collect::<Vec<_>>());
}

#[test]
#[ignore = "requires an S3 endpoint"]
fn s3_read_with_filter() {
    let uri = s3_uri();
    let conn = database_connection();
    let mut actual = Vec::new();
    for chunk in conn
        .query(&format!(
            "SELECT id FROM scandal_vortex('{uri}') WHERE id >= 250 AND doubled = id * 2"
        ))
        .unwrap()
    {
        let values = chunk.get_vector(0);
        assert!((0..chunk.len()).all(|i| !values.row_is_null(i)));
        actual.extend_from_slice(
            values.as_slice_with_len::<i64>(usize::try_from(chunk.len()).unwrap()),
        );
    }
    actual.sort_unstable();
    assert_eq!(actual, (250..1000i64).collect::<Vec<_>>());
}
