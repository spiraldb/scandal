//! [`ScandalFile`]: one file of a table, read through its own [`FileFormat`].

use std::sync::Arc;

use scandal::format::FileFormat;
use scandal::plan::AggRequest;
use scandal::source::ScanSource;

use super::builder::vx_scalar_u64;

/// One file of a [`ScandalTableProvider`](crate::ScandalTableProvider): the format that opens and
/// plans it and, when registration kept it, its opened metadata.
///
/// A table's files need not share a format. Everything the engine knows about a file comes from
/// these two through the declarative [`FileFormat`] and [`ScanSource`] API.
#[derive(Clone, Debug)]
pub struct ScandalFile {
    format: Arc<dyn FileFormat>,
    metadata: Option<Arc<dyn ScanSource>>,
    declared_deletes: bool,
}

impl ScandalFile {
    /// A file read through `format`, opened by each scan that reads it.
    #[must_use]
    pub fn new(format: Arc<dyn FileFormat>) -> Self {
        Self {
            format,
            metadata: None,
            declared_deletes: false,
        }
    }

    /// Keeps `metadata`, the file opened once, so scans plan from it without reading it again.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Arc<dyn ScanSource>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Declares that the file may delete rows, whatever its metadata says.
    #[must_use]
    pub const fn with_deletes(mut self, may_have_deletes: bool) -> Self {
        self.declared_deletes = may_have_deletes;
        self
    }

    /// The format that opens and plans the file.
    #[must_use]
    pub const fn format(&self) -> &Arc<dyn FileFormat> {
        &self.format
    }

    /// The file's metadata, when registration kept it.
    #[must_use]
    pub const fn metadata(&self) -> Option<&Arc<dyn ScanSource>> {
        self.metadata.as_ref()
    }

    /// The file's live rows, when registration kept its metadata and the metadata knows them
    /// exactly.
    #[must_use]
    pub fn live_row_count(&self) -> Option<u64> {
        self.metadata.as_ref()?.live_row_count()
    }

    /// Whether the file may hold rows its plans delete: declared so, or its metadata cannot
    /// confirm that every row it addresses is live. Without metadata only a declaration counts.
    #[must_use]
    pub fn may_have_deletes(&self) -> bool {
        self.declared_deletes
            || self
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.live_row_count() != Some(metadata.row_count()))
    }
}

/// Row counts of a [`ScanSource`] beyond the rows its plans address.
pub(crate) trait LiveRows {
    /// The file's live rows, when its metadata knows them exactly.
    fn live_row_count(&self) -> Option<u64>;
}

impl<M: ScanSource + ?Sized> LiveRows for M {
    fn live_row_count(&self) -> Option<u64> {
        self.summarize(&AggRequest::row_count())
            .as_ref()
            .and_then(vx_scalar_u64)
    }
}
