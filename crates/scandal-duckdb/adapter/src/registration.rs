// SPDX-License-Identifier: Apache-2.0

//! Registration of ScanDAL readers as DuckDB table functions.

use vortex::error::{VortexResult, vortex_ensure};
use vortex::session::VortexSession;

use scandal_next::format::{Formats, Source as NextSource};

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
        let arguments = format.options().iter().filter(|spec| spec.required).count();
        Self::new(
            arguments,
            Source {
                format,
                formats: formats.clone(),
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

    pub(crate) fn extension(&self) -> Option<&str> {
        match &self.source.format {
            NextSource::File(file) => Some(file.extensions().first().copied().unwrap_or_default()),
            NextSource::Table(_) => None,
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
        for (stem, format) in &functions {
            vortex_ensure!(
                !stem.starts_with("take_") && !stem.starts_with("revision_"),
                "reserved DuckDB function next_{stem}"
            );
            for spec in format.options() {
                let key = spec.name.to_ascii_lowercase();
                let reserved = matches!(key.as_str(), "position" | "revision")
                    || (matches!(format, NextSource::File(_))
                        && matches!(
                            key.as_str(),
                            "filename" | "hive_partitioning" | "allow_empty" | "union_by_name"
                        ));
                vortex_ensure!(!reserved, "reserved next_{stem} option {key}");
            }
        }
        for (stem, format) in functions {
            let scan = TableScan::next(format, &formats)
                .with_session(session.clone())
                .with_file_replay();
            self.register_table_scan(&stem, scan)?;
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
