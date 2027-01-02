// SPDX-License-Identifier: Apache-2.0

//! Registration of ScanDAL readers as DuckDB table functions.

use vortex::array::session::SessionRegisterExt;
use vortex::error::{VortexResult, vortex_ensure};
use vortex::session::VortexSession;

use crate::convert::opaque::DuckScalar;
use crate::{cpp, duckdb_try};
use scandal::format::{Formats, Source as FormatSource};

pub(crate) struct TableScan {
    pub(crate) format: FormatSource,
    pub(crate) formats: Formats,
    pub(crate) session: VortexSession,
}

impl TableScan {
    pub(crate) fn extension(&self) -> Option<&str> {
        match &self.format {
            FormatSource::File(file) => {
                Some(file.extensions().first().copied().unwrap_or_default())
            }
            FormatSource::Table(_) => None,
        }
    }
}

impl crate::DatabaseRef {
    /// Install all readers and their table functions in this database.
    pub fn register_formats(&self, session: VortexSession, formats: Formats) -> VortexResult<()> {
        session.register_scalar_fn(DuckScalar);
        let functions = formats.functions()?;
        for (stem, format) in &functions {
            vortex_ensure!(
                !stem.starts_with("take_") && !stem.starts_with("revision_"),
                "reserved DuckDB function scandal_{stem}"
            );
            for spec in format.options() {
                let key = spec.name.to_ascii_lowercase();
                let reserved = matches!(key.as_str(), "position" | "revision")
                    || (matches!(format, FormatSource::File(_))
                        && matches!(
                            key.as_str(),
                            "filename" | "hive_partitioning" | "allow_empty" | "union_by_name"
                        ));
                vortex_ensure!(!reserved, "reserved scandal_{stem} option {key}");
            }
        }
        duckdb_try!(
            unsafe { cpp::duckdb_vx_optimizer_extension_register(self.as_ptr()) },
            "Failed to register ScanDAL optimizer"
        );
        for (stem, format) in functions {
            let scan = TableScan {
                format,
                formats: formats.clone(),
                session: session.clone(),
            };
            self.register_table_scan(&stem, scan)?;
        }
        Ok(())
    }

    /// Call after `LOAD spatial` to enable spatial filter pushdown through views.
    pub fn register_spatial_overrides(&self) -> VortexResult<()> {
        duckdb_try!(
            unsafe { cpp::duckdb_vx_register_spatial_overrides(self.as_ptr()) },
            "Failed to register the spatial function overrides"
        );
        Ok(())
    }
}
