//! Link an independent C host to the bundle produced alongside this test.
#![allow(clippy::tests_outside_test_module, reason = "Integration test")]
use std::error::Error;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch};
use parquet::arrow::ArrowWriter;
use vortex_array::IntoArray;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_buffer::ByteBufferMut;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};

fn orders(path: &Path) -> Result<(), Box<dyn Error>> {
    let tags = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(11), Some(12)]),
        Some(vec![]),
        None,
        Some(vec![Some(41)]),
    ]);
    let batch = RecordBatch::try_from_iter([
        (
            "customer",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
        ),
        (
            "amount",
            Arc::new(Int64Array::from(vec![1000, 5000, 6000, 8000])) as ArrayRef,
        ),
        ("tags", Arc::new(tags) as ArrayRef),
    ])?;
    let mut writer = ArrowWriter::try_new(File::create(path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

// Vortex exposes the order of a field at the root of the file plan.
fn ordered(path: &Path) -> Result<(), Box<dyn Error>> {
    let session = engine::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    vortex_file::register_default_encodings(&session);
    let values = PrimitiveArray::from_iter(0..4i64);
    let table = StructArray::from_fields(&[("id", values.into_array())])?;
    let mut bytes = ByteBufferMut::empty();
    block_on(|handle| async {
        session
            .with_handle(handle)
            .write_options()
            .disable_editions()
            .include_nested_statistics()
            .with_file_statistics(vec![IsSorted.bind(IsSortedOptions { strict: false })])
            .write(&mut bytes, table.into_array().to_array_stream())
            .await
    })?;
    fs::write(path, bytes.freeze().as_slice())?;
    Ok(())
}

/// The library that Cargo built with this test. It is next to the test or on the
/// library path. A newer Cargo keeps one directory per unit of the package.
fn bundle() -> Result<PathBuf, Box<dyn Error>> {
    let name = format!("libscandal{}", std::env::consts::DLL_SUFFIX);
    let executable = std::env::current_exe()?;
    let paths = std::env::var_os("LD_LIBRARY_PATH").unwrap_or_default();
    let near = executable
        .parent()
        .into_iter()
        .map(Path::to_path_buf)
        .chain(std::env::split_paths(&paths))
        .map(|dir| dir.join(&name))
        .find(|path| path.is_file());
    if let Some(path) = near {
        return Ok(path);
    }
    let units = executable.ancestors().nth(3).ok_or("no build directory")?;
    fs::read_dir(units)?
        .filter_map(|unit| {
            let path = unit.ok()?.path().join("out").join(&name);
            let built = path.metadata().ok()?.modified().ok()?;
            Some((built, path))
        })
        .max()
        .map(|(_, path)| path)
        .ok_or_else(|| "build scandal-c-bundle before running the C link test".into())
}

#[test]
#[ignore = "Cargo doesn't build the C library for its tests; see the README"]
fn c_host() -> Result<(), Box<dyn Error>> {
    let tmp = tempfile::tempdir()?;
    let program = tmp.path().join("host");
    let parquet = tmp.path().join("orders.parquet");
    let vortex = tmp.path().join("ordered.vortex");
    let lib = bundle()?;
    let mut cc = Command::new("cc");
    if std::env::var_os("SCANDAL_ASAN").is_some() {
        cc.args(["-fsanitize=address", "-fno-omit-frame-pointer"]);
    }
    let linked = cc
        .args([
            "-std=c11",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-I.",
            "-I../scandal-c",
            "-I../scandal-c-arrow",
            "tests/api.c",
            "tests/catalog.c",
        ])
        .arg(lib)
        .arg("-o")
        .arg(&program)
        .status()?;
    assert!(linked.success(), "linking the C host");
    orders(&parquet)?;
    ordered(&vortex)?;
    let status = Command::new(program).arg(parquet).arg(vortex).status()?;
    assert!(status.success(), "C host exited with {status}");
    Ok(())
}
