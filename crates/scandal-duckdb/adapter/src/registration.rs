// SPDX-License-Identifier: Apache-2.0

//! Registration of ScanDAL readers as DuckDB table functions.

use std::sync::{Arc, OnceLock};

use vortex::error::{VortexResult, vortex_ensure};
use vortex::session::VortexSession;

use scandal_next::format::{Formats, Source as NextSource};
use scandal_next::values::Store;

/// One DuckDB bind. Arguments exclude the leading file path or path list.
pub struct BindInput<'a> {
    pub args: &'a [String],
    pub session: &'a VortexSession,
    /// Native glob results in DuckDB order.
    pub paths: &'a [String],
    pub remote: bool,
}

pub(crate) struct Source {
    pub(crate) format: NextSource,
    pub(crate) formats: Formats,
    pub(crate) plans: Option<OnceLock<Arc<Store>>>,
}

/// Registration for [`crate::DatabaseRef::register_table_scan`]. A registration
/// may be bound concurrently.
pub struct TableScan {
    pub(crate) arguments: usize,
    pub(crate) session: VortexSession,
    pub(crate) source: Source,
    pub(crate) replayable: bool,
}

impl TableScan {
    fn new(arguments: usize, source: Source) -> Self {
        Self {
            arguments,
            session: crate::SESSION.clone(),
            source,
            replayable: false,
        }
    }

    fn next(format: NextSource, formats: &Formats) -> Self {
        let arguments = match &format {
            NextSource::File(_) => 0,
            NextSource::Table(table) => table.options().iter().filter(|spec| spec.required).count(),
        };
        Self::new(
            arguments,
            Source {
                format,
                formats: formats.clone(),
                plans: None,
            },
        )
    }

    /// Use this session for decoding and evaluation.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.session = session;
        self
    }

    /// Permit file scan serialization only when paths and arguments fully
    /// determine the reader.
    #[must_use]
    pub fn with_file_replay(mut self) -> Self {
        self.replayable = true;
        self
    }

    /// Share the validated metadata store across binds.
    #[must_use]
    pub fn with_remote_footer_reuse(mut self) -> Self {
        self.source.plans = Some(OnceLock::new());
        self
    }

    pub(crate) fn extension(&self) -> Option<&str> {
        match &self.source.format {
            NextSource::File(file) => Some(file.extensions().first().copied().unwrap_or_default()),
            NextSource::Table(table) => table.file_extension(),
        }
    }
}

impl crate::DatabaseRef {
    /// Install all readers and their table functions in this database.
    pub fn register_next_formats(
        &self,
        session: VortexSession,
        formats: Formats,
    ) -> VortexResult<()> {
        let functions = formats.functions()?;
        for (name, format) in &functions {
            vortex_ensure!(
                !name.starts_with("next_take_") && !name.starts_with("next_revision_"),
                "reserved DuckDB function {name}"
            );
            if let NextSource::Table(table) = format
                && table.positions()
            {
                for spec in table.options() {
                    let key = spec.name;
                    vortex_ensure!(
                        !matches!(key.to_ascii_lowercase().as_str(), "position" | "revision"),
                        "reserved {name} option {key}"
                    );
                }
            }
        }
        for (name, format) in functions {
            let scan = TableScan::next(format, &formats).with_session(session.clone());
            let scan = match &scan.source.format {
                NextSource::File(_) => scan.with_file_replay().with_remote_footer_reuse(),
                NextSource::Table(table) if table.replayable() => scan.with_file_replay(),
                _ => scan,
            };
            self.register_table_scan(&name, scan)?;
        }
        Ok(())
    }

    pub fn register_next_formats_with(
        &self,
        session: VortexSession,
        formats: Formats,
    ) -> VortexResult<()> {
        self.register_next_formats(session, formats)
    }
}
