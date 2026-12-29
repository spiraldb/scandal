// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::ffi::CString;
use std::path::Path;
use std::ptr;

use crate::registration::Source;
use cpp::duckdb_database;
use scandal_next::format::{Argument, Source as NextSource};
use vortex::error::VortexResult;
use vortex::error::vortex_err;

use crate::TableScan;
use crate::convert::join_filter;
use crate::cpp;
use crate::duckdb::Data;
use crate::duckdb::connection::Connection;
use crate::duckdb_try;
use crate::lifetime_wrapper;

lifetime_wrapper!(
    /// A DuckDB database instance.
    Database,
    duckdb_database,
    cpp::duckdb_close
);

#[cfg(feature = "_test-harness")]
lifetime_wrapper!(Config, cpp::duckdb_config, cpp::duckdb_destroy_config);

/// Static duckdb lib for Windows doesn't register builtin extensions. This
/// means you can't use INSTALL which we require in vortex-sqllogictest.
#[cfg(all(windows, feature = "static-extensions"))]
fn register_windows_builtin_extensions() {
    use std::ffi::c_void;
    use std::sync::Once;
    type Describe = unsafe extern "C" fn(*mut c_void) -> i32;
    unsafe extern "C" {
        fn duckdb_register_static_extension(describe: Describe) -> i32;
        fn duckdb_extension_core_functions_describe(descriptor: *mut c_void) -> i32;
        fn duckdb_extension_icu_describe(descriptor: *mut c_void) -> i32;
        fn duckdb_extension_httplib_describe(descriptor: *mut c_void) -> i32;
        fn duckdb_extension_loadable_extensions_describe(descriptor: *mut c_void) -> i32;
    }

    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let describes: [Describe; 4] = [
            duckdb_extension_core_functions_describe,
            duckdb_extension_icu_describe,
            duckdb_extension_httplib_describe,
            duckdb_extension_loadable_extensions_describe,
        ];
        for describe in describes {
            unsafe {
                duckdb_register_static_extension(describe);
            }
        }
    });
}

impl Database {
    /// Creates a new DuckDB database instance in memory.
    pub fn open_in_memory() -> VortexResult<Self> {
        #[cfg(all(windows, feature = "static-extensions"))]
        register_windows_builtin_extensions();
        let mut ptr: duckdb_database = ptr::null_mut();
        duckdb_try!(
            unsafe { cpp::duckdb_open(ptr::null(), &raw mut ptr) },
            "Failed to open in-memory DuckDB database"
        );
        Ok(unsafe { Self::own(ptr) })
    }

    #[cfg(feature = "_test-harness")]
    pub fn open_in_memory_with_config(options: &[(&str, &str)]) -> VortexResult<Self> {
        #[cfg(all(windows, feature = "static-extensions"))]
        register_windows_builtin_extensions();
        let mut config: cpp::duckdb_config = ptr::null_mut();
        duckdb_try!(
            unsafe { cpp::duckdb_create_config(&raw mut config) },
            "Failed to create DuckDB config"
        );
        let config = unsafe { Config::own(config) };
        for (name, value) in options {
            let name_cstr =
                CString::new(*name).map_err(|_| vortex_err!("Invalid option name: {name}"))?;
            let value_cstr =
                CString::new(*value).map_err(|_| vortex_err!("Invalid option value: {value}"))?;
            duckdb_try!(
                unsafe {
                    cpp::duckdb_set_config(config.as_ptr(), name_cstr.as_ptr(), value_cstr.as_ptr())
                },
                "Failed to set DuckDB option {} to {}",
                name,
                value
            );
        }
        let mut ptr: duckdb_database = ptr::null_mut();
        duckdb_try!(
            unsafe {
                cpp::duckdb_open_ext(ptr::null(), &raw mut ptr, config.as_ptr(), ptr::null_mut())
            },
            "Failed to open in-memory DuckDB database"
        );
        Ok(unsafe { Self::own(ptr) })
    }

    /// Opens a DuckDB database from a file path.
    ///
    /// Creates a new file in case the path does not exist.
    pub fn open<P: AsRef<Path>>(path: P) -> VortexResult<Self> {
        let path_str = path
            .as_ref()
            .to_str()
            .ok_or_else(|| vortex_err!("Invalid path: path contains non-UTF8 characters"))?;
        let path_cstr = CString::new(path_str)
            .map_err(|_| vortex_err!("Invalid path: path contains null bytes"))?;

        #[cfg(all(windows, feature = "static-extensions"))]
        register_windows_builtin_extensions();
        let mut ptr: duckdb_database = ptr::null_mut();
        duckdb_try!(
            unsafe { cpp::duckdb_open(path_cstr.as_ptr(), &raw mut ptr) },
            "Failed to open DuckDB database at path: {}",
            path_str
        );
        Ok(unsafe { Self::own(ptr) })
    }
}

impl DatabaseRef {
    /// Register a table function. The DuckDB catalog owns the supplied factory.
    pub fn register_table_scan(&self, name: &str, scan: TableScan) -> VortexResult<()> {
        join_filter::register(&scan.session);
        let c_name =
            CString::new(name).map_err(|_| vortex_err!("Invalid table function name: {name}"))?;
        let extension = scan
            .extension()
            .map(CString::new)
            .transpose()
            .map_err(|_| vortex_err!("Invalid extension for {name}"))?;
        let (positions, table) = match &scan.source {
            Source::Next {
                format: NextSource::File(_),
                ..
            } => (true, None),
            Source::Next {
                format: NextSource::Table(table),
                ..
            } => (table.positions(), Some(table)),
            _ => (false, None),
        };
        let options = table.map_or(&[][..], |t| t.options());
        let names = options
            .iter()
            .map(|spec| {
                CString::new(spec.name).map_err(|_| vortex_err!("Invalid option for {name}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let options = options
            .iter()
            .zip(&names)
            .map(|(spec, key)| cpp::duckdb_vx_table_option {
                name: key.as_ptr(),
                kind: match spec.kind {
                    Argument::String => cpp::duckdb_type::DUCKDB_TYPE_VARCHAR,
                    Argument::Integer => cpp::duckdb_type::DUCKDB_TYPE_BIGINT,
                    Argument::Unsigned => cpp::duckdb_type::DUCKDB_TYPE_UBIGINT,
                },
                required: spec.required,
            })
            .collect::<Vec<_>>();
        let table = table.is_some();
        let arguments = scan.arguments;
        let replayable = scan.replayable;
        let registration = Data::from(Box::new(scan));
        duckdb_try!(
            unsafe {
                cpp::duckdb_vx_register_table_scan(
                    self.as_ptr(),
                    c_name.as_ptr(),
                    extension.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                    registration.into_ptr(),
                    arguments as cpp::idx_t,
                    positions,
                    table,
                    options.as_ptr(),
                    options.len(),
                    replayable,
                )
            },
            "Failed to register {name}"
        );
        Ok(())
    }

    /// Connects to the DuckDB database.
    pub fn connect(&self) -> VortexResult<Connection> {
        Connection::connect(self)
    }
}
