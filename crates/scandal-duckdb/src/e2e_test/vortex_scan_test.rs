// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! This module contains tests for the `vortex_scan` table function.

use std::env;
use std::process::Command;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::Result;
use geo_types::LineString;
use geo_types::Polygon;
use num_traits::AsPrimitive;
use parking_lot::Mutex;
use parking_lot::MutexGuard;
use rstest::rstest;
use scandal_duckdb_adapter::extension::native_io::NATIVE_IO_STATS;
use tempfile::NamedTempFile;
use vortex::array::IntoArray;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::BoolArray;
use vortex::array::arrays::ConstantArray;
use vortex::array::arrays::DictArray;
use vortex::array::arrays::FixedSizeListArray;
use vortex::array::arrays::ListArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::VarBinArray;
use vortex::array::validity::Validity;
use vortex::buffer::buffer;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::encodings::fastlanes::RLEData;
use vortex::file::WriteOptionsSessionExt;
use vortex::io::runtime::BlockingRuntime;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::scalar::PValue;
use vortex::scalar::Scalar;
use vortex_array::arrays::ExtensionArray;
use vortex_array::arrays::RunEnd;
use vortex_array::arrays::varbin::builder::VarBinBuilder;
use vortex_array::dtype::DType;
use vortex_array::dtype::extension::ExtDType;
use vortex_sequence::Sequence;
use vortex_spatial::extension::SpatialMetadata;
use vortex_spatial::extension::WellKnownBinary;
use wkb::writer::WriteOptions;

use super::load_spatial;
use crate::DatabaseExt;
use crate::RUNTIME;
use crate::SESSION;
use crate::cpp;
use crate::cpp::duckdb_string_t;
use crate::duckdb::Connection;
use crate::duckdb::Database;

fn database_connection() -> Connection {
    let db = Database::open_in_memory().unwrap();
    db.register_vortex_scan_replacement().unwrap();
    crate::initialize(&db).unwrap();
    db.connect().unwrap()
}

fn create_temp_file() -> NamedTempFile {
    NamedTempFile::with_suffix(".vortex").unwrap()
}

async fn write_single_column_vortex_file(field_name: &str, array: impl IntoArray) -> NamedTempFile {
    write_vortex_file([(field_name, array)].into_iter()).await
}

async fn write_vortex_file(
    iter: impl Iterator<Item = (impl AsRef<str>, impl IntoArray)>,
) -> NamedTempFile {
    let temp_file_path = create_temp_file();

    let struct_array = StructArray::try_from_iter(iter).unwrap();
    let mut file = async_fs::File::create(&temp_file_path).await.unwrap();
    SESSION
        .write_options()
        .write(&mut file, struct_array.into_array().to_array_stream())
        .await
        .unwrap();

    temp_file_path
}

trait FromDuckDBValue<T> {
    fn from_duckdb_value(value: &mut T) -> Self;
}

impl FromDuckDBValue<duckdb_string_t> for String {
    fn from_duckdb_value(value: &mut duckdb_string_t) -> Self {
        let slice: &[u8] = unsafe {
            slice::from_raw_parts(
                cpp::duckdb_string_t_data(&raw mut *value) as _,
                cpp::duckdb_string_t_length(*value) as usize,
            )
        };
        String::from_utf8_lossy(slice).to_string()
    }
}

impl FromDuckDBValue<i32> for i32 {
    fn from_duckdb_value(value: &mut i32) -> Self {
        *value
    }
}

fn scan_vortex_file<D, T: FromDuckDBValue<D>>(
    tmp_file: NamedTempFile,
    query: &str,
    col_idx: usize,
) -> Result<Vec<T>> {
    let conn = database_connection();
    let file_path = tmp_file.path().to_string_lossy();
    let formatted_query = query.replace('?', &format!("'{file_path}'"));

    let result = conn.query(&formatted_query)?;

    let mut values = Vec::new();
    for mut chunk in result {
        let len = chunk.len().as_();
        let vec = chunk.get_vector_mut(col_idx);
        assert!((0..len).all(|i| !vec.row_is_null(i as u64)));
        values.extend(
            unsafe { vec.as_slice_mut::<D>(len) }
                .iter_mut()
                .map(T::from_duckdb_value),
        );
    }

    Ok(values)
}

async fn write_vortex_file_with_encodings() -> NamedTempFile {
    let temp_file_path = create_temp_file();

    // 0. Primitive
    let primitive_i32 = buffer![1i32, 2, 3, 4, 5];
    let primitive_f64 = buffer![1.1f64, 2.2, 3.3, 4.4, 5.5];

    // 1. Constant
    let constant_str = ConstantArray::new(Scalar::from("constant_value"), 5);

    // 2. Boolean
    let bool_array = BoolArray::new(
        vec![true, false, true, false, true].into(),
        Validity::NonNullable,
    );

    // 3. Dictionary
    let keys = buffer![0u32, 1, 0, 2, 1];
    let values = VarBinArray::from(vec!["apple", "banana", "cherry"]);
    let dict_array = DictArray::try_new(keys.into_array(), values.into_array()).unwrap();

    // 4. Run-End
    let run_ends = buffer![3u32, 5];
    let run_values = buffer![100i32, 200];
    let mut rle_ctx = SESSION.create_execution_ctx();
    let rle_array =
        RunEnd::try_new(run_ends.into_array(), run_values.into_array(), &mut rle_ctx).unwrap();

    // 5. Sequence array
    let sequence_array = Sequence::try_new(
        PValue::I64(0),
        PValue::I64(10),
        PType::I64,
        Nullability::NonNullable,
        5,
    )
    .unwrap()
    .into_array();

    // 6. VarBin
    let varbin_array = VarBinArray::from(vec!["hello", "world", "vortex", "test", "data"]);

    // 7. List
    let list_values = PrimitiveArray::from_iter([1i32, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let list_offsets = buffer![0u32, 2, 5, 6, 10, 10]; // [1,2], [3,4,5], [6], [7,8,9,10], []
    let list_array = ListArray::try_new(
        list_values.into_array(),
        list_offsets.into_array(),
        Validity::NonNullable,
        &mut SESSION.create_execution_ctx(),
    )
    .unwrap();

    // 8. Fixed-size list
    let fixed_list_values = PrimitiveArray::from_iter([1i32, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    let fixed_list_array = FixedSizeListArray::try_new(
        fixed_list_values.into_array(),
        2, // 2 elements per list
        Validity::NonNullable,
        5, // 5 lists
    )
    .unwrap();

    // Struct array containing the different encodings.
    let struct_array = StructArray::try_from_iter([
        ("primitive_i32", primitive_i32.into_array()),
        ("primitive_f64", primitive_f64.into_array()),
        ("constant_str", constant_str.into_array()),
        ("bool_col", bool_array.into_array()),
        ("dict_col", dict_array.into_array()),
        ("rle_col", rle_array.into_array()),
        ("sequence_col", sequence_array),
        ("varbin_col", varbin_array.into_array()),
        ("list_col", list_array.into_array()),
        ("fixed_list_col", fixed_list_array.into_array()),
    ])
    .unwrap();

    // Write to file
    let mut file = async_fs::File::create(&temp_file_path).await.unwrap();
    SESSION
        .write_options()
        .write(&mut file, struct_array.into_array().to_array_stream())
        .await
        .unwrap();

    temp_file_path
}

#[expect(clippy::cognitive_complexity)]
#[test]
fn test_vortex_encodings_roundtrip() {
    let file = RUNTIME.block_on(write_vortex_file_with_encodings());
    let conn = database_connection();

    // Test reading back each column type
    let result = conn
        .query(&format!(
            "SELECT * FROM '{}'",
            file.path().to_string_lossy()
        ))
        .unwrap();

    let mut chunk = result.into_iter().next().unwrap();
    let len: usize = chunk.len().as_();
    assert_eq!(len, 5); // 5 rows
    assert_eq!(chunk.column_count(), 10); // 10 columns
    for col in 0..10 {
        assert!((0..len).all(|row| !chunk.get_vector(col).row_is_null(row as u64)));
    }

    // Verify primitive i32 (column 0)
    let primitive_i32_vec = chunk.get_vector(0);
    let primitive_i32_slice = primitive_i32_vec.as_slice_with_len::<i32>(len);
    assert_eq!(primitive_i32_slice, [1, 2, 3, 4, 5]);

    // Verify primitive f64 (column 1)
    let primitive_f64_vec = chunk.get_vector(1);
    let primitive_f64_slice = primitive_f64_vec.as_slice_with_len::<f64>(len);
    assert_eq!(primitive_f64_slice, [1.1, 2.2, 3.3, 4.4, 5.5]);

    // Verify constant string (column 2)
    let constant_vec = chunk.get_vector_mut(2);
    let constant_slice = unsafe { constant_vec.as_slice_mut::<duckdb_string_t>(len) };
    for idx in 0..5 {
        let string_val = String::from_duckdb_value(&mut constant_slice[idx]);
        assert_eq!(string_val, "constant_value");
    }

    // Verify boolean (column 3)
    let bool_vec = chunk.get_vector(3);
    let bool_slice = bool_vec.as_slice_with_len::<bool>(len);
    assert_eq!(bool_slice, [true, false, true, false, true]);

    // Verify dictionary (column 4)
    let dict_vec = chunk.get_vector_mut(4);
    let dict_slice = unsafe { dict_vec.as_slice_mut::<duckdb_string_t>(len) };
    // Keys were [0, 1, 0, 2, 1] and values were ["apple", "banana", "cherry"]
    let expected_dict_values = ["apple", "banana", "apple", "cherry", "banana"];
    for idx in 0..5 {
        let string_val = String::from_duckdb_value(&mut dict_slice[idx]);
        assert_eq!(string_val, expected_dict_values[idx]);
    }

    // Verify RLE (column 5)
    let rle_vec = chunk.get_vector(5);
    let rle_slice = rle_vec.as_slice_with_len::<i32>(len);
    assert_eq!(rle_slice, [100, 100, 100, 200, 200]);

    // Verify sequence (column 6)
    let seq_vec = chunk.get_vector(6);
    let seq_slice = seq_vec.as_slice_with_len::<i64>(len);
    assert_eq!(seq_slice, [0, 10, 20, 30, 40]);

    // Verify varbin (column 7)
    let varbin_vec = chunk.get_vector_mut(7);
    let varbin_slice = unsafe { varbin_vec.as_slice_mut::<duckdb_string_t>(len) };
    let expected_strings = ["hello", "world", "vortex", "test", "data"];
    for i in 0..5 {
        let string_val = String::from_duckdb_value(&mut varbin_slice[i]);
        assert_eq!(string_val, expected_strings[i]);
    }

    // Verify list (column 8)
    // Expected lists: [1,2], [3,4,5], [6], [7,8,9,10], []
    let list_vec = chunk.get_vector(8);
    let list_entries = list_vec.as_slice_with_len::<cpp::duckdb_list_entry>(len);

    // Verify list lengths
    assert_eq!(list_entries[0].length, 2); // [1,2]
    assert_eq!(list_entries[1].length, 3); // [3,4,5]
    assert_eq!(list_entries[2].length, 1); // [6]
    assert_eq!(list_entries[3].length, 4); // [7,8,9,10]
    assert_eq!(list_entries[4].length, 0); // []

    // Verify list offsets are sequential
    assert_eq!(list_entries[0].offset, 0);
    assert_eq!(list_entries[1].offset, 2);
    assert_eq!(list_entries[2].offset, 5);
    assert_eq!(list_entries[3].offset, 6);
    assert_eq!(list_entries[4].offset, 10);

    // Get child vector and verify actual values
    let list_child_len = list_vec.list_vector_get_size();
    assert_eq!(list_child_len, 10);
    let list_child = list_vec.list_vector_get_child();
    let child_values = list_child.as_slice_with_len::<i32>(list_child_len.as_());
    assert_eq!(child_values, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);

    // Verify fixed-size list column (column 9)
    // Expected fixed-size lists: [1,2], [3,4], [5,6], [7,8], [9,10]
    let fixed_list_vec = chunk.get_vector(9);
    let fixed_child = fixed_list_vec.array_vector_get_child();
    let fixed_child_values = fixed_child.as_slice_with_len::<i32>(10); // 10 total child elements
    assert_eq!(fixed_child_values, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
}

#[test]
fn test_fastlanes_rle_roundtrip() {
    let expected: Vec<i32> = (0i32..2048).map(|i| i / 256).collect();
    let file = RUNTIME.block_on(async {
        let mut ctx = SESSION.create_execution_ctx();
        let primitive = PrimitiveArray::from_iter(expected.clone());
        let rle = RLEData::encode(primitive.as_view(), &mut ctx).unwrap();
        write_single_column_vortex_file("rle_col", rle.into_array()).await
    });

    let values: Vec<i32> = scan_vortex_file::<i32, _>(file, "SELECT rle_col FROM ?", 0).unwrap();
    assert_eq!(values, expected);
}

// Spatial extension is not bundled with duckdb. If we're building from a
// commit, don't run this test, since bundling spatial requires openssl-dev
// which is an issue on macos runners.
#[cfg_attr(
    not(duckdb_release),
    ignore = "spatial extension requires a release DuckDB build"
)]
#[test]
fn test_geometry() {
    let file = RUNTIME.block_on(async {
        let rect10 = Polygon::new(
            LineString::from_iter([[0., 0.], [10., 0.], [10., 10.], [0., 10.], [0., 0.]]),
            vec![],
        );
        let mut wkb_binary: Vec<u8> = Vec::new();
        wkb::writer::write_polygon(&mut wkb_binary, &rect10, &WriteOptions::default())
            .expect("serializing WKB");
        let mut geometry = VarBinBuilder::<u32>::with_capacity_in(
            DType::Binary(Nullability::NonNullable),
            10,
            vortex::buffer::BufferAllocatorRef::static_ref(),
        );
        for _ in 0..10 {
            geometry.append_value(wkb_binary.as_slice());
        }
        let geometry = geometry.finish_into_varbin();

        let geometry = ExtensionArray::new(
            ExtDType::<WellKnownBinary>::try_new(
                SpatialMetadata::new(Some("EPSG:32600".to_string())),
                geometry.dtype().nullability(),
            )
            .expect("making extension array")
            .erased(),
            geometry.into_array(),
        )
        .into_array();

        write_single_column_vortex_file("geometry", geometry).await
    });

    let conn = database_connection();
    load_spatial(&conn).unwrap();
    let file_path = file.path().to_string_lossy();
    let result = conn
        .query(&format!("SELECT SUM(ST_Area(geometry)) FROM '{file_path}'"))
        .unwrap();
    let chunk = result.into_iter().next().unwrap();
    let vec = chunk.get_vector(0);
    let area = vec.as_slice_with_len::<f64>(chunk.len().as_())[0];
    assert_eq!(area, 1000.0);
}

/// Vortex allows duplicate struct names but duckdb doesn't. Ensure we can't
/// read a file if names are not unique
#[test]
fn test_duplicate_struct_fields() {
    let array = StructArray::try_from_iter([
        ("a", buffer![1i32, 2, 3].into_array()),
        ("a", buffer![10i64, 20, 30].into_array()),
    ])
    .unwrap();
    let array = StructArray::try_from_iter([("s", array)])
        .unwrap()
        .into_array();
    let path = create_temp_file();
    RUNTIME.block_on(async {
        let mut file = async_fs::File::create(&path).await.unwrap();
        SESSION
            .write_options()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()))
            .write(&mut file, array.to_array_stream())
            .await
            .unwrap()
    });
    let conn = database_connection();
    let path = path.path().to_string_lossy();

    assert!(conn.query(&format!("SELECT s FROM '{path}'")).is_err());
    assert!(
        conn.query(&format!("SELECT string_agg(s::VARCHAR, '') FROM '{path}'"))
            .is_err()
    );
}

/// Counts the rows of `query`, which returns one `BIGINT` count.
fn query_count(conn: &Connection, query: &str) -> Result<i64> {
    let result = conn.query(query)?;
    let mut chunk = result
        .into_iter()
        .next()
        .expect("count query returns a chunk");
    let vec = chunk.get_vector_mut(0);

    Ok(unsafe { vec.as_slice_mut::<i64>(1) }[0])
}

/// A pushed float filter gives the same rows as DuckDB gives for a native table. DuckDB makes
/// `-0.0` equal to `+0.0` and orders all `NaN` values as one value above `+inf`.
#[rstest]
#[case::eq_zero("value = 0.0")]
#[case::eq_neg_zero("value = -0.0")]
#[case::not_eq_zero("value <> 0.0")]
#[case::lt_zero("value < 0.0")]
#[case::lte_neg_zero("value <= -0.0")]
#[case::gt_zero("value > 0.0")]
#[case::gte_zero("value >= 0.0")]
#[case::eq_nan("value = 'NaN'::DOUBLE")]
#[case::gt_inf("value > 'inf'::DOUBLE")]
#[case::lt_nan("value < 'NaN'::DOUBLE")]
#[case::gte_nan("value >= 'NaN'::DOUBLE")]
#[case::in_list("value IN (0.0, 'NaN'::DOUBLE)")]
#[case::not_in_list("value NOT IN (0.0, 1.0)")]
#[case::between_zeros("value BETWEEN -0.0 AND 0.0")]
#[case::between_one_and_nan("value BETWEEN 1.0 AND 'NaN'::DOUBLE")]
fn test_vortex_scan_float_filters_match_duckdb(#[case] predicate: &str) -> Result<()> {
    let file = RUNTIME.block_on(async {
        let values = buffer![
            -0.0f64,
            0.0,
            f64::NAN,
            -f64::NAN,
            1.0,
            -1.0,
            f64::INFINITY,
            f64::NEG_INFINITY
        ];
        write_single_column_vortex_file("value", values).await
    });
    let path = file.path().to_string_lossy();
    let conn = database_connection();
    conn.query(&format!("CREATE TABLE native AS SELECT * FROM '{path}'"))?;

    let expected = query_count(
        &conn,
        &format!("SELECT COUNT(*) FROM native WHERE {predicate}"),
    )?;
    let actual = query_count(
        &conn,
        &format!("SELECT COUNT(*) FROM '{path}' WHERE {predicate}"),
    )?;

    assert_eq!(actual, expected, "{predicate}");
    Ok(())
}

/// A pushed filter on nested values gives the same rows as DuckDB gives for a native table.
/// DuckDB compares the floats in structs and lists with the same semantics as top-level floats.
#[rstest]
#[case::struct_eq_zero("s = {'a': 0.0, 'b': 1}")]
#[case::struct_eq_nan("s = {'a': 'NaN'::DOUBLE, 'b': 1}")]
#[case::struct_lt_nan("s < {'a': 'NaN'::DOUBLE, 'b': 2}")]
#[case::struct_gt_inf("s > {'a': 'inf'::DOUBLE, 'b': 1}")]
#[case::struct_in_list("s IN ({'a': -0.0, 'b': 1}, {'a': 'NaN'::DOUBLE, 'b': 1})")]
#[case::list_eq_zero("l = [0.0, 1.0]")]
#[case::list_eq_nan("l = ['NaN'::DOUBLE, 1.0]")]
#[case::list_gte_nan("l >= ['NaN'::DOUBLE]")]
#[case::list_not_eq_zero("l <> [-0.0, 1.0]")]
fn test_vortex_scan_nested_float_filters_match_duckdb(#[case] predicate: &str) -> Result<()> {
    let conn = database_connection();
    let tempdir = tempfile::tempdir()?;
    let path = format!("{}/nested.vortex", tempdir.path().to_string_lossy());

    conn.query(
        "CREATE TABLE native AS SELECT {'a': value, 'b': 1} AS s, [value, 1.0] AS l FROM \
         (VALUES (-0.0::DOUBLE), (0.0), ('NaN'::DOUBLE), (-'NaN'::DOUBLE), (1.0), ('inf'), \
         ('-inf')) t(value)",
    )?;
    conn.query(&format!("COPY native TO '{path}' (FORMAT VORTEX)"))?;

    let expected = query_count(
        &conn,
        &format!("SELECT COUNT(*) FROM native WHERE {predicate}"),
    )?;
    let actual = query_count(
        &conn,
        &format!("SELECT COUNT(*) FROM '{path}' WHERE {predicate}"),
    )?;

    assert_eq!(actual, expected, "{predicate}");
    Ok(())
}

/// A top-N dynamic filter keeps every `NaN`, because DuckDB orders all `NaN` values above `+inf`.
#[test]
fn test_vortex_scan_float_top_n_keeps_all_nans() -> Result<()> {
    let file = RUNTIME.block_on(async {
        let values = buffer![1.0f64, -f64::NAN, 2.0, f64::NAN, -0.0, 0.0];
        write_single_column_vortex_file("value", values).await
    });
    let path = file.path().to_string_lossy();
    let conn = database_connection();

    let nans = query_count(
        &conn,
        &format!(
            "SELECT COUNT(*) FROM (SELECT value FROM '{path}' ORDER BY value DESC LIMIT 2) \
             WHERE isnan(value)"
        ),
    )?;

    assert_eq!(nans, 2);
    Ok(())
}

/// Runs `query` on the file at `path` and collects its single BIGINT output column.
fn query_i64_column(path: &str, query: &str) -> Result<Vec<i64>> {
    query_i64_on(
        &database_connection(),
        &query.replace('?', &format!("'{path}'")),
    )
}

fn query_i64_on(conn: &Connection, sql: &str) -> Result<Vec<i64>> {
    let result = conn.query(sql)?;
    let mut values = Vec::new();
    for chunk in result {
        let vec = chunk.get_vector(0);
        values.extend_from_slice(vec.as_slice_with_len::<i64>(chunk.len().as_()));
    }
    Ok(values)
}

struct ScanV2Guard {
    previous: bool,
    _lock: MutexGuard<'static, ()>,
}

impl ScanV2Guard {
    fn acquire() -> Self {
        static LOCK: Mutex<()> = Mutex::new(());
        let lock = LOCK.lock();
        Self {
            previous: crate::scan_v2(),
            _lock: lock,
        }
    }
}

impl Drop for ScanV2Guard {
    fn drop(&mut self) {
        crate::set_scan_v2(self.previous);
    }
}

#[rstest]
#[case::filtered_count("SELECT count(*) FROM ? WHERE b < 100")]
#[case::empty_count("SELECT count(*) FROM ? WHERE b > 5000")]
#[case::constant_projection("SELECT 1::BIGINT FROM ? WHERE b = 42")]
#[case::filtered_max("SELECT max(a) FROM ? WHERE b BETWEEN 300 AND 310")]
#[case::filtered_projection("SELECT a FROM ? WHERE b = 42 ORDER BY a")]
#[case::expression("SELECT a + b FROM ? WHERE a >= 50000 ORDER BY 1")]
#[case::full_scan("SELECT a FROM ? ORDER BY a")]
#[case::empty("SELECT a FROM ? WHERE b > 5000")]
fn test_vortex_scan_v2_matches_v1(#[case] query: &str) -> Result<()> {
    // Many row blocks, so the file is cut into several V2 splits.
    let rows = 100_000i64;
    let file = RUNTIME.block_on(write_vortex_file(
        [
            ("a", (0..rows).collect::<PrimitiveArray>().into_array()),
            (
                "b",
                (0..rows)
                    .map(|i| (i * 37) % 1000)
                    .collect::<PrimitiveArray>()
                    .into_array(),
            ),
        ]
        .into_iter(),
    ));
    let path = file.path().to_string_lossy();

    let _scan_v2 = ScanV2Guard::acquire();
    crate::set_scan_v2(false);
    let v1 = query_i64_column(&path, query)?;
    crate::set_scan_v2(true);
    let v2 = query_i64_column(&path, query)?;

    assert_eq!(v2, v1);
    Ok(())
}

#[rstest]
#[case::filtered_count("SELECT count(*) FROM ? WHERE b < 100")]
#[case::empty_count("SELECT count(*) FROM ? WHERE b > 5000")]
#[case::constant_projection("SELECT 1::BIGINT FROM ? WHERE b = 42")]
#[case::filtered_max("SELECT max(a) FROM ? WHERE b BETWEEN 300 AND 310")]
#[case::filtered_projection("SELECT a FROM ? WHERE b = 42 ORDER BY a")]
#[case::expression("SELECT a + b FROM ? WHERE a >= 50000 ORDER BY 1")]
#[case::full_scan("SELECT a FROM ? ORDER BY a")]
#[case::empty("SELECT a FROM ? WHERE b > 5000")]
fn test_scandal_vortex_matches_v1(#[case] query: &str) -> Result<()> {
    let rows = 100_000i64;
    let file = RUNTIME.block_on(write_vortex_file(
        [
            ("a", (0..rows).collect::<PrimitiveArray>().into_array()),
            (
                "b",
                (0..rows)
                    .map(|i| (i * 37) % 1000)
                    .collect::<PrimitiveArray>()
                    .into_array(),
            ),
        ]
        .into_iter(),
    ));
    let path = file.path().to_string_lossy();

    let _scan_v2 = ScanV2Guard::acquire();
    crate::set_scan_v2(false);
    let v1 = query_i64_column(&path, query)?;
    let scandal_query = query.replace('?', &format!("scandal_vortex('{path}')"));
    let scandal = query_i64_column(&path, &scandal_query)?;

    assert_eq!(scandal, v1);
    Ok(())
}

// DuckDB workers share process-wide counters. Run just the counter tests in
// fresh processes so unrelated scans can continue in parallel.
fn isolated_native_io_test(name: &str, run: fn() -> Result<()>) -> Result<()> {
    const CHILD: &str = "SCANDAL_NATIVE_IO_TEST";
    const DONE: &str = "native I/O assertions passed";
    if env::var_os("NEXTEST").is_some() {
        return run();
    }
    if env::var(CHILD).as_deref() == Ok(name) {
        run()?;
        eprintln!("{DONE}");
        return Ok(());
    }

    let output = Command::new(env::current_exe()?)
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, name)
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    // An unmatched --exact filter also exits successfully.
    assert!(
        output.status.success() && stderr.lines().any(|line| line == DONE),
        "{name} ({})\n{}\n{stderr}",
        output.status,
        String::from_utf8_lossy(&output.stdout)
    );
    Ok(())
}

#[test]
fn test_scandal_vortex_uses_duckdb_filesystem_and_async_tasks() -> Result<()> {
    isolated_native_io_test(
        "e2e_test::vortex_scan_test::test_scandal_vortex_uses_duckdb_filesystem_and_async_tasks",
        check_native_io,
    )
}

fn check_native_io() -> Result<()> {
    let rows = 200_000i64;
    let file = RUNTIME.block_on(write_vortex_file(
        [
            ("a", (0..rows).collect::<PrimitiveArray>().into_array()),
            (
                "b",
                (0..rows)
                    .map(|i| (i * 17) % 1000)
                    .collect::<PrimitiveArray>()
                    .into_array(),
            ),
        ]
        .into_iter(),
    ));
    let path = file.path().to_string_lossy();

    let conn = database_connection();
    let counts = query_i64_on(
        &conn,
        &format!("SELECT count(*) FROM scandal_vortex('{path}') WHERE b < 50"),
    )?;
    assert_eq!(counts, vec![10_000]);
    assert_local_native_io();
    Ok(())
}

#[test]
fn test_scandal_vortex_multi_file_native_io() -> Result<()> {
    isolated_native_io_test(
        "e2e_test::vortex_scan_test::test_scandal_vortex_multi_file_native_io",
        check_multi_file_native_io,
    )
}

fn check_multi_file_native_io() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let rows_per_file = 50_000i64;
    let file_count = 4i64;
    let mut paths = Vec::new();
    for f in 0..file_count {
        let base = f * rows_per_file;
        let path = dir.path().join(format!("part_{f}.vortex"));
        let struct_array = StructArray::from_fields(&[
            (
                "id",
                (base..base + rows_per_file)
                    .collect::<PrimitiveArray>()
                    .into_array(),
            ),
            (
                "grp",
                (0..rows_per_file)
                    .map(|i| (i + f * 7) % 100)
                    .collect::<PrimitiveArray>()
                    .into_array(),
            ),
        ])?;
        RUNTIME.block_on(async {
            let mut file = async_fs::File::create(&path).await?;
            SESSION
                .write_options()
                .write(&mut file, struct_array.into_array().to_array_stream())
                .await?;
            Result::<()>::Ok(())
        })?;
        paths.push(path.to_string_lossy().into_owned());
    }

    let glob = dir.path().join("part_*.vortex");
    let glob_str = glob.to_string_lossy();
    let list_sql = paths
        .iter()
        .map(|p| format!("'{p}'"))
        .collect::<Vec<_>>()
        .join(", ");

    let conn = database_connection();
    let run_single_i64 = |sql: &str| -> Result<i64> {
        let result = conn.query(sql)?;
        let mut values = Vec::new();
        for chunk in result {
            let vec = chunk.get_vector(0);
            values.extend_from_slice(vec.as_slice_with_len::<i64>(chunk.len().as_()));
        }
        assert_eq!(values.len(), 1);
        Ok(values[0])
    };

    // 1. Glob multi-file table scan + aggregation
    let total = run_single_i64(&format!(
        "SELECT count(*)::BIGINT FROM scandal_vortex('{glob_str}')"
    ))?;
    assert_eq!(total, rows_per_file * file_count);

    // 2. Explicit file-list table scan + filter + projection pushdown
    let filtered_sum = run_single_i64(&format!(
        "SELECT sum(id)::BIGINT FROM scandal_vortex([{list_sql}]) WHERE grp < 5 AND id >= 25000"
    ))?;
    let expected_sum = run_single_i64(&format!(
        "SELECT sum(id)::BIGINT FROM read_vortex([{list_sql}]) WHERE grp < 5 AND id >= 25000"
    ))?;
    assert_eq!(filtered_sum, expected_sum);

    // 3. Empty result (filter prunes every row across all files)
    let empty_count = run_single_i64(&format!(
        "SELECT count(*)::BIGINT FROM scandal_vortex('{glob_str}') WHERE grp = 999"
    ))?;
    assert_eq!(empty_count, 0);

    assert_local_native_io();
    Ok(())
}

fn assert_local_native_io() {
    assert_eq!(
        NATIVE_IO_STATS.open_files.load(Ordering::Relaxed),
        0,
        "all pooled DuckDB file handles must close when the query ends"
    );
    assert!(
        NATIVE_IO_STATS.file_reads.load(Ordering::Relaxed) > 0,
        "scandal_vortex must read segments through DuckDB's FileSystem"
    );
    assert!(
        NATIVE_IO_STATS.inline_reads.load(Ordering::Relaxed) > 0,
        "local scandal_vortex must execute preads inline on the calling DuckDB worker thread"
    );
    assert_eq!(
        NATIVE_IO_STATS.reads_elsewhere.load(Ordering::Relaxed),
        0,
        "local scandal_vortex must not bounce local reads onto DuckDB TASK_EXECUTOR"
    );
}

#[test]
fn test_scandal_vortex_filtered_single_file_parallel_threads() -> Result<()> {
    let rows = 200_000i64;
    let file = RUNTIME.block_on(write_vortex_file(
        [
            ("a", (0..rows).collect::<PrimitiveArray>().into_array()),
            (
                "b",
                (0..rows)
                    .map(|i| (i * 19) % 1000)
                    .collect::<PrimitiveArray>()
                    .into_array(),
            ),
        ]
        .into_iter(),
    ));
    let path = file.path().to_string_lossy();

    let _guard = ScanV2Guard::acquire();
    crate::set_scan_v2(false);

    let expected_sum = query_i64_column(&path, "SELECT sum(a)::BIGINT FROM ? WHERE b < 250")?;
    let expected_agg = query_i64_column(&path, "SELECT max(a)::BIGINT FROM ? WHERE b < 250")?;

    let run_with_threads = |threads: usize, sql: &str| -> Result<Vec<i64>> {
        let conn = database_connection();
        conn.query(&format!("SET threads = {threads}"))?;
        let result = conn.query(&sql.replace('?', &format!("scandal_vortex('{path}')")))?;
        let mut out = Vec::new();
        for chunk in result {
            let vec = chunk.get_vector(0);
            out.extend_from_slice(vec.as_slice_with_len::<i64>(chunk.len().as_()));
        }
        Ok(out)
    };

    let sum_1 = run_with_threads(1, "SELECT sum(a)::BIGINT FROM ? WHERE b < 250")?;
    let sum_4 = run_with_threads(4, "SELECT sum(a)::BIGINT FROM ? WHERE b < 250")?;
    let agg_4 = run_with_threads(4, "SELECT max(a)::BIGINT FROM ? WHERE b < 250")?;

    assert_eq!(sum_1, expected_sum);
    assert_eq!(sum_4, expected_sum);
    assert_eq!(agg_4, expected_agg);
    Ok(())
}

struct ScanModeReset(crate::ScanEngineMode);

impl Drop for ScanModeReset {
    fn drop(&mut self) {
        crate::set_scan_mode(self.0);
    }
}

fn explain_in_mode(mode: crate::ScanEngineMode, sql: &str) -> Result<String> {
    crate::set_scan_mode(mode);
    explain_plan(&database_connection(), sql)
}

fn explain_plan(conn: &Connection, sql: &str) -> Result<String> {
    let result = conn.query(&format!("EXPLAIN {sql}"))?;
    let mut out = String::new();
    for mut chunk in result {
        let len = chunk.len().as_();
        let vec = chunk.get_vector_mut(1);
        let slice = unsafe { vec.as_slice_mut::<duckdb_string_t>(len) };
        for s in slice {
            out.push_str(&String::from_duckdb_value(s));
        }
    }
    Ok(out)
}

fn nullable_list_file() -> Result<NamedTempFile> {
    let ids = PrimitiveArray::from_iter([10i64, 20, 30, 40]);
    let elems = PrimitiveArray::from_option_iter([Some(1i64), Some(2), Some(3), None, Some(5)]);
    let offsets = PrimitiveArray::from_iter([0u32, 2, 2, 5, 5]);
    let mut ctx = SESSION.create_execution_ctx();
    let items = ListArray::try_new(
        elems.into_array(),
        offsets.into_array(),
        Validity::from_iter([true, true, true, false]),
        &mut ctx,
    )?;
    Ok(RUNTIME.block_on(write_vortex_file(
        [("id", ids.into_array()), ("items", items.into_array())].into_iter(),
    )))
}

#[test]
fn test_scandal_vortex_list_lengths() -> Result<()> {
    let file = nullable_list_file()?;
    let source = format!("scandal_vortex('{}')", file.path().display());
    let conn = database_connection();
    conn.query("SET debug_verify_serializer=true")?;
    for name in ["len", "length", "array_length"] {
        let plan = explain_plan(&conn, &format!("SELECT {name}(items) FROM {source}"))?;
        assert!(plan.contains("SELECT projections"), "{plan}");
        let sql = format!("SELECT coalesce({name}(items), -1) FROM {source} ORDER BY id");
        assert_eq!(query_i64_on(&conn, &sql)?, [2, 0, 3, -1]);
    }
    let sum = format!("SELECT sum(len(items))::BIGINT FROM {source}");
    assert_eq!(query_i64_on(&conn, &sum)?, [5]);

    let top = format!("SELECT id FROM {source} ORDER BY len(items) DESC NULLS LAST LIMIT 2");
    assert_eq!(query_i64_on(&conn, &top)?, [30, 10]);
    let join = format!(
        "SELECT id FROM {source} JOIN (VALUES (0::BIGINT), (3::BIGINT)) t(n) ON len(items) = n ORDER BY id"
    );
    assert_eq!(query_i64_on(&conn, &join)?, [20, 30]);

    let mixed = format!("SELECT coalesce(len(items) + items[1], -1) FROM {source} ORDER BY id");
    let plan = explain_plan(&conn, &mixed)?;
    assert!(!plan.contains("SELECT projections"), "{plan}");
    assert_eq!(query_i64_on(&conn, &mixed)?, [3, -1, 6, -1]);
    Ok(())
}

#[test]
fn test_scandal_vortex_unnest_matches_v1() -> Result<()> {
    let temp_file = nullable_list_file()?;
    let path_str = temp_file.path().to_string_lossy().to_string();

    let _v2_guard = ScanV2Guard::acquire();
    crate::set_scan_v2(false);
    let _mode_reset = ScanModeReset(crate::scan_mode());

    let sql = format!(
        "SELECT id, u FROM (SELECT id, UNNEST(items) AS u FROM '{path_str}') ORDER BY id, u NULLS FIRST"
    );
    let run_query = |mode: crate::ScanEngineMode| -> Result<Vec<(i64, Option<i64>)>> {
        crate::set_scan_mode(mode);
        let conn = database_connection();
        let result = conn.query(&sql)?;
        let mut rows = Vec::new();
        for chunk in result {
            let len = chunk.len().as_();
            let id_vec = chunk.get_vector(0);
            let u_vec = chunk.get_vector(1);
            let ids = id_vec.as_slice_with_len::<i64>(len);
            let us = u_vec.as_slice_with_len::<i64>(len);
            for i in 0..len {
                let u_val = (!u_vec.row_is_null(i as u64)).then_some(us[i]);
                rows.push((ids[i], u_val));
            }
        }
        Ok(rows)
    };

    let v1_rows = run_query(crate::ScanEngineMode::V1)?;
    let scandal_sql = format!(
        "SELECT id, UNNEST(items) AS elem FROM scandal_vortex('{path_str}') ORDER BY id, elem NULLS FIRST"
    );
    let scandal_rows = {
        let conn = database_connection();
        let result = conn.query(&scandal_sql)?;
        let mut out = Vec::new();
        for chunk in result {
            let ids = chunk.get_vector(0);
            let elems = chunk.get_vector(1);
            let id_slice = ids.as_slice_with_len::<i64>(chunk.len().as_());
            let elem_slice = elems.as_slice_with_len::<i64>(chunk.len().as_());
            for (row, (&id, &elem)) in id_slice.iter().zip(elem_slice.iter()).enumerate() {
                let elem = if elems.row_is_null(row as u64) {
                    None
                } else {
                    Some(elem)
                };
                out.push((id, elem));
            }
        }
        out
    };

    let explain_v1 = explain_in_mode(crate::ScanEngineMode::V1, &sql)?;
    let explain_v2 = explain_in_mode(crate::ScanEngineMode::V2, &sql)?;
    let explain_scandal = explain_in_mode(crate::ScanEngineMode::V1, &scandal_sql)?;

    assert!(
        explain_v1.contains("╭─ Unnest"),
        "read_vortex V1 should keep DuckDB Unnest operator: {explain_v1}"
    );
    assert!(
        explain_v2.contains("╭─ Unnest"),
        "read_vortex V2 should keep DuckDB Unnest operator: {explain_v2}"
    );
    assert!(
        !explain_scandal.contains("╭─ Unnest"),
        "scandal_vortex should eliminate DuckDB Unnest operator: {explain_scandal}"
    );
    assert!(
        explain_scandal.contains("Unnest: items"),
        "scandal_vortex EXPLAIN should display pushed Unnest metadata: {explain_scandal}"
    );

    let expected = vec![
        (10, Some(1)),
        (10, Some(2)),
        (30, None),
        (30, Some(3)),
        (30, Some(5)),
    ];
    assert_eq!(v1_rows, expected);
    assert_eq!(scandal_rows, expected);

    // COUNT(*) over UNNEST must count unnested elements (5), never parent file rows (4).
    let run_count = |source: &str| -> Result<i64> {
        let count_sql =
            format!("SELECT count(*)::BIGINT FROM (SELECT UNNEST(items) FROM {source})");
        let conn = database_connection();
        let result = conn.query(&count_sql)?;
        let mut out = Vec::new();
        for chunk in result {
            let vec = chunk.get_vector(0);
            out.extend_from_slice(vec.as_slice_with_len::<i64>(chunk.len().as_()));
        }
        assert_eq!(out.len(), 1);
        Ok(out[0])
    };
    crate::set_scan_mode(crate::ScanEngineMode::V1);
    assert_eq!(run_count(&format!("'{path_str}'"))?, 5);
    assert_eq!(run_count(&format!("scandal_vortex('{path_str}')"))?, 5);

    // Single-parent-row 5-element list + LIMIT regression check: `cardinality()` must never report
    // `Cardinality::Exact(1)` (`max_cardinality = 1`) on an unnest scan.
    let mut ctx = SESSION.create_execution_ctx();
    let one_row_items = ListArray::try_new(
        PrimitiveArray::from_iter([10i64, 20, 30, 40, 50]).into_array(),
        PrimitiveArray::from_iter([0u32, 5]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )?;
    let one_row_file = RUNTIME.block_on(write_single_column_vortex_file("items", one_row_items));
    let one_row_path = one_row_file.path().to_string_lossy().to_string();
    let run_one_row = |use_scandal: bool, limit: Option<usize>| -> Result<Vec<i64>> {
        crate::set_scan_mode(crate::ScanEngineMode::V1);
        let conn = database_connection();
        let lim = limit.map_or_else(String::new, |n| format!(" LIMIT {n}"));
        let source = if use_scandal {
            format!("scandal_vortex('{one_row_path}')")
        } else {
            format!("'{one_row_path}'")
        };
        let q = format!("SELECT u FROM (SELECT UNNEST(items) AS u FROM {source} ORDER BY u){lim}");
        let result = conn.query(&q)?;
        let mut vals = Vec::new();
        for chunk in result {
            let len = chunk.len().as_();
            vals.extend_from_slice(chunk.get_vector(0).as_slice_with_len::<i64>(len));
        }
        Ok(vals)
    };
    assert_eq!(run_one_row(false, None)?, vec![10, 20, 30, 40, 50]);
    assert_eq!(run_one_row(true, None)?, vec![10, 20, 30, 40, 50]);
    assert_eq!(run_one_row(false, Some(3))?, vec![10, 20, 30]);
    assert_eq!(run_one_row(true, Some(3))?, vec![10, 20, 30]);
    assert_eq!(run_one_row(false, Some(1))?, vec![10]);
    assert_eq!(run_one_row(true, Some(1))?, vec![10]);
    Ok(())
}

#[test]
fn test_scandal_vortex_unnest_struct_subfields_and_filters() -> Result<()> {
    let ids = PrimitiveArray::from_iter([100i64, 200, 300, 400]);
    let ship_years = PrimitiveArray::from_iter([1994i64, 1995, 1996, 1994]);
    let min_qtys = PrimitiveArray::from_iter([5i64, 15, 2, 10]);

    let qtys = PrimitiveArray::from_iter([10i64, 30, 8, 20, 1]);
    let prices = PrimitiveArray::from_iter([3i64, 2, 5, 4, 9]);
    let discounts = PrimitiveArray::from_iter([6i64, 6, 5, 7, 6]);
    let comments = VarBinArray::from_iter(
        [
            Some("ok-a"),
            Some("ok-b"),
            Some("no-c"),
            Some("ok-d"),
            Some("ok-e"),
        ],
        DType::Utf8(Nullability::Nullable),
    );
    let elem_struct = StructArray::try_from_iter([
        ("qty", qtys.into_array()),
        ("price", prices.into_array()),
        ("discount", discounts.into_array()),
        ("comment", comments.into_array()),
    ])?;
    let offsets = PrimitiveArray::from_iter([0u32, 2, 2, 5, 5]);
    let mut ctx = SESSION.create_execution_ctx();
    let items = ListArray::try_new(
        elem_struct.into_array(),
        offsets.into_array(),
        Validity::from_iter([true, true, true, false]),
        &mut ctx,
    )?;

    let temp_file = RUNTIME.block_on(write_vortex_file(
        [
            ("id", ids.into_array()),
            ("ship_year", ship_years.into_array()),
            ("min_qty", min_qtys.into_array()),
            ("items", items.into_array()),
        ]
        .into_iter(),
    ));
    let path_str = temp_file.path().to_string_lossy().to_string();

    let _v2_guard = ScanV2Guard::acquire();
    crate::set_scan_v2(false);
    let _mode_reset = ScanModeReset(crate::scan_mode());

    let run_pairs = |mode: crate::ScanEngineMode, sql: &str| -> Result<Vec<(i64, i64)>> {
        crate::set_scan_mode(mode);
        let conn = database_connection();
        let result = conn.query(sql)?;
        let mut rows = Vec::new();
        for chunk in result {
            let len = chunk.len().as_();
            let c0 = chunk.get_vector(0).as_slice_with_len::<i64>(len);
            let c1 = chunk.get_vector(1).as_slice_with_len::<i64>(len);
            for i in 0..len {
                rows.push((c0[i], c1[i]));
            }
        }
        Ok(rows)
    };

    let run_col = |mode: crate::ScanEngineMode, sql: &str| -> Result<Vec<i64>> {
        crate::set_scan_mode(mode);
        let conn = database_connection();
        let result = conn.query(sql)?;
        let mut out = Vec::new();
        for chunk in result {
            let len = chunk.len().as_();
            out.extend_from_slice(chunk.get_vector(0).as_slice_with_len::<i64>(len));
        }
        Ok(out)
    };

    let scandal_src = format!("scandal_vortex('{path_str}')");
    let v1_src = format!("'{path_str}'");

    // 1. Struct subfield pruning + filter-only parent column (`projection_ids` non-empty, like tpch-nested Q1/Q6).
    let subfield_sql = |src: &str| {
        format!(
            "SELECT id, (u.qty * u.price)::BIGINT AS rev \
             FROM (SELECT id, ship_year, unnest(items) AS u FROM {src}) \
             WHERE ship_year <= 1996 \
             ORDER BY id, rev"
        )
    };
    let expected_subfields = vec![(100, 30), (100, 60), (300, 9), (300, 40), (300, 80)];
    assert_eq!(
        run_pairs(crate::ScanEngineMode::V1, &subfield_sql(&v1_src))?,
        expected_subfields
    );
    assert_eq!(
        run_pairs(crate::ScanEngineMode::V1, &subfield_sql(&scandal_src))?,
        expected_subfields
    );
    let explain_subfields =
        explain_in_mode(crate::ScanEngineMode::V1, &subfield_sql(&scandal_src))?;
    assert!(
        !explain_subfields.contains("╭─ Unnest") && explain_subfields.contains("Unnest: items"),
        "expected pushed struct unnest in scandal_vortex EXPLAIN: {explain_subfields}"
    );

    // 2. Pure element filter pushed into `UnnestSpec::element_filter` (eliminating DuckDB Filter too).
    let elem_filter_sql = |src: &str| {
        format!(
            "SELECT (u.qty * u.discount)::BIGINT AS disc_qty \
             FROM (SELECT ship_year, unnest(items) AS u FROM {src}) \
             WHERE ship_year >= 1994 AND u.qty < 24 AND u.discount BETWEEN 5 AND 7 \
             ORDER BY disc_qty"
        )
    };
    let expected_elem = vec![6, 40, 60, 140];
    assert_eq!(
        run_col(crate::ScanEngineMode::V1, &elem_filter_sql(&v1_src))?,
        expected_elem
    );
    assert_eq!(
        run_col(crate::ScanEngineMode::V1, &elem_filter_sql(&scandal_src))?,
        expected_elem
    );
    let explain_elem = explain_in_mode(crate::ScanEngineMode::V1, &elem_filter_sql(&scandal_src))?;
    assert!(
        !explain_elem.contains("╭─ Unnest")
            && !explain_elem.contains("╭─ Filter")
            && explain_elem.contains("Unnest Element Filters"),
        "expected pure element filter pushed into scan without residual Filter: {explain_elem}"
    );

    // 3. Mixed parent + element filter (`UnnestSpec::post_filter`) + residual DuckDB filter (`substr`).
    let post_filter_sql = |src: &str| {
        format!(
            "SELECT id, u.qty \
             FROM (SELECT id, min_qty, unnest(items) AS u FROM {src}) \
             WHERE u.qty > min_qty AND substr(u.comment, 1, 2) = 'ok' \
             ORDER BY id, u.qty"
        )
    };
    let expected_post = vec![(100, 10), (100, 30), (300, 20)];
    assert_eq!(
        run_pairs(crate::ScanEngineMode::V1, &post_filter_sql(&v1_src))?,
        expected_post
    );
    assert_eq!(
        run_pairs(crate::ScanEngineMode::V1, &post_filter_sql(&scandal_src))?,
        expected_post
    );
    let explain_post = explain_in_mode(crate::ScanEngineMode::V1, &post_filter_sql(&scandal_src))?;
    assert!(
        !explain_post.contains("╭─ Unnest") && explain_post.contains("Unnest Post Filters"),
        "expected mixed parent+element filter in Unnest Post Filters: {explain_post}"
    );

    // 4. COUNT(*) over struct-list UNNEST (0 projected element subfields).
    let struct_count_sql = |src: &str| {
        format!("SELECT count(*)::BIGINT FROM {src}, UNNEST(items) AS t(u) WHERE ship_year <= 1996")
    };
    assert_eq!(
        run_col(crate::ScanEngineMode::V1, &struct_count_sql(&v1_src))?,
        vec![5]
    );
    assert_eq!(
        run_col(crate::ScanEngineMode::V1, &struct_count_sql(&scandal_src))?,
        vec![5]
    );

    Ok(())
}
