//! File readers selected by a host. A table uses the same list as its host.
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::plan::{Cell, Plan, Span, Step};

type Open = fn(Span, &VortexSession) -> Cell<Arc<Plan>>;

/// One single-table file reader. The engine supplies the initial suffix.
#[derive(Clone, Copy, Debug)]
pub struct Format {
    pub name: &'static str,
    pub extensions: &'static [&'static str],
    pub alignment: Alignment,
    pub dense: bool,
    open: Open,
}

impl Format {
    pub const fn new(name: &'static str, extensions: &'static [&'static str], open: Open) -> Self {
        Self {
            name,
            extensions,
            alignment: Alignment::none(),
            dense: false,
            open,
        }
    }

    #[must_use]
    pub const fn aligned(mut self, alignment: Alignment) -> Self {
        self.alignment = alignment;
        self
    }

    /// A manifest may count every physical position without reading the file.
    #[must_use]
    pub const fn dense(mut self) -> Self {
        self.dense = true;
        self
    }

    pub fn open(self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        let file = (self.open)(tail, session);
        if !self.dense {
            return file;
        }
        let name = self.name;
        Cell::read(file, move |plan| {
            vortex_ensure!(
                plan.is_dense(),
                "{name} promised dense rows but opened a sparse file"
            );
            Ok(Step::Ready(Arc::clone(plan.as_ref()), 0))
        })
    }
}

#[derive(Clone, Debug)]
pub struct Formats {
    readers: Arc<[Format]>,
    alignment: Alignment,
}

impl Formats {
    pub fn new(formats: impl IntoIterator<Item = Format>) -> VortexResult<Self> {
        let formats: Arc<[Format]> = formats.into_iter().collect();
        let mut alignment = Alignment::none();
        let mut names = BTreeSet::new();
        let mut extensions = BTreeSet::new();
        for format in &*formats {
            alignment = alignment.max(format.alignment);
            let name = format.name;
            vortex_ensure!(
                !name.is_empty() && !name.contains('\0') && names.insert(name.to_ascii_lowercase()),
                "invalid or duplicate file format {name:?}"
            );
            for &ext in format.extensions {
                vortex_ensure!(
                    !ext.is_empty()
                        && !ext.contains(['.', '/', '\\', '\0'])
                        && extensions.insert(ext.to_ascii_lowercase()),
                    "invalid or ambiguous file extension {ext:?}"
                );
            }
        }
        Ok(Self {
            readers: formats,
            alignment,
        })
    }

    pub fn with(&self, format: Format) -> VortexResult<Self> {
        Self::new(self.all().chain([format]))
    }

    pub fn all(&self) -> impl Iterator<Item = Format> + '_ {
        self.readers.iter().copied()
    }

    /// Manifests can name formats independently of path extensions.
    pub fn max_alignment(&self) -> Alignment {
        self.alignment
    }

    pub fn named(&self, name: &str) -> VortexResult<Format> {
        self.all()
            .find(|f| f.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| vortex_err!("unregistered file format {name}"))
    }

    pub fn of(&self, path: &Path) -> Option<Format> {
        let ext = path.extension()?.to_str()?;
        self.all()
            .find(|f| f.extensions.iter().any(|e| e.eq_ignore_ascii_case(ext)))
    }
}
