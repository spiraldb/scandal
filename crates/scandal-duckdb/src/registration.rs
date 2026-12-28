// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use crate::DatabaseRef;
use crate::cpp;
use crate::formats::TABLE_SCAN_FUNCTIONS;
use scandal_duckdb_adapter::duckdb_try;
use std::ffi::CString;
use vortex::error::{VortexResult, vortex_err};

/// Registration hooks specific to the bundled DuckDB extension.
pub trait DatabaseExt {
    fn register_table_functions(&self) -> VortexResult<()>;
    fn register_version_function(&self, version: &str) -> VortexResult<()>;
    fn register_optimizer_extension(&self) -> VortexResult<()>;
    fn register_copy_function(&self) -> VortexResult<()>;
    fn register_vortex_scan_replacement(&self) -> VortexResult<()>;
    fn register_spatial_overrides(&self) -> VortexResult<()>;
}

impl DatabaseExt for DatabaseRef {
    fn register_table_functions(&self) -> VortexResult<()> {
        duckdb_try!(
            unsafe { cpp::duckdb_vx_register_table_functions(self.as_ptr()) },
            "Failed to register table functions"
        );
        let snapshot = |kind| {
            crate::TableScan::next(kind, 0, |_, _, _| {
                Err(vortex_err!("file plans come from the snapshot"))
            })
            .with_session(crate::SESSION.clone())
        };
        self.register_table_scan("next_iceberg", snapshot("iceberg"))?;
        // Immutable manifest names and the version argument suffice for replay.
        // DuckDB compares the serialized predicates when sharing subplans.
        self.register_table_scan("next_lance", snapshot("lance").with_file_replay())?;
        for (name, format) in TABLE_SCAN_FUNCTIONS {
            self.register_table_scan(name, format.registration())?;
            self.register_table_scan(&format!("next_{}", format.extension()), format.next())?;
        }
        Ok(())
    }

    fn register_version_function(&self, version: &str) -> VortexResult<()> {
        let version = CString::new(version)
            .map_err(|_| vortex_err!("Invalid version: string contains null bytes"))?;
        duckdb_try!(
            unsafe { cpp::duckdb_vx_register_version_function(self.as_ptr(), version.as_ptr()) },
            "Failed to register vortex_version function"
        );
        Ok(())
    }

    fn register_optimizer_extension(&self) -> VortexResult<()> {
        duckdb_try!(
            unsafe { cpp::duckdb_vx_optimizer_extension_register(self.as_ptr()) },
            "Failed to register optimizer extension"
        );
        Ok(())
    }

    fn register_copy_function(&self) -> VortexResult<()> {
        duckdb_try!(
            unsafe { cpp::duckdb_vx_register_copy_function(self.as_ptr()) },
            "Failed to register copy function"
        );
        Ok(())
    }

    fn register_vortex_scan_replacement(&self) -> VortexResult<()> {
        duckdb_try!(
            unsafe { cpp::duckdb_vx_register_scan_replacement(self.as_ptr()) },
            "Failed to register vortex scan replacement"
        );
        Ok(())
    }

    /// Shadow the spatial functions that block filter pushdown with pushable copies; see
    /// cpp/spatial_overrides.cpp for the list. Call after `LOAD spatial`; does nothing when
    /// spatial is not loaded.
    fn register_spatial_overrides(&self) -> VortexResult<()> {
        duckdb_try!(
            unsafe { cpp::duckdb_vx_register_spatial_overrides(self.as_ptr()) },
            "Failed to register the spatial function overrides"
        );
        Ok(())
    }
}
