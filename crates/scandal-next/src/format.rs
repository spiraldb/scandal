//! File readers linked into this binary. Registration has no I/O or mutable session state.
use std::path::Path;
use std::sync::{Arc, LazyLock};

use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::plan::{Cell, Plan, Span};

pub use inventory::submit as register;

type Sidecars = (fn(&str) -> Vec<String>, fn(&str, u64) -> VortexResult<()>);
type Open = fn(Span, &VortexSession, &str) -> Cell<Arc<Plan>>;

/// One file reader. The engine supplies the initial suffix. The last argument
/// names a table inside a database file and is empty for ordinary files.
#[derive(Debug)]
pub struct Format {
    pub name: &'static str,
    pub extensions: &'static [&'static str],
    pub alignment: Alignment,
    pub open: Open,
    /// Every physical position names a visible row before any table deletes.
    pub dense: bool,
    /// Database files need a table name and may require absent or empty sidecars.
    pub database: Option<Sidecars>,
}

inventory::collect!(Format);

impl Format {
    pub const fn new(name: &'static str, extensions: &'static [&'static str], open: Open) -> Self {
        Self {
            name,
            extensions,
            alignment: Alignment::none(),
            open,
            dense: false,
            database: None,
        }
    }

    pub fn all() -> impl Iterator<Item = &'static Self> {
        inventory::iter::<Self>.into_iter()
    }

    /// A table may mix formats and its paths need not have extensions.
    pub fn max_alignment() -> Alignment {
        static ALIGNMENT: LazyLock<Alignment> = LazyLock::new(|| {
            Format::all()
                .map(|f| f.alignment)
                .max()
                .unwrap_or_else(Alignment::none)
        });
        *ALIGNMENT
    }

    /// Ambiguous registrations never depend on linker order.
    pub fn named(name: &str) -> VortexResult<&'static Self> {
        let mut found = Self::all().filter(|f| f.name.eq_ignore_ascii_case(name));
        let format = found
            .next()
            .ok_or_else(|| vortex_err!("unregistered file format {name}"))?;
        vortex_ensure!(found.next().is_none(), "duplicate file format {name}");
        Ok(format)
    }

    pub fn of(path: &Path) -> VortexResult<Option<&'static Self>> {
        let Some(ext) = path.extension().and_then(|s| s.to_str()) else {
            return Ok(None);
        };
        let mut found =
            Self::all().filter(|f| f.extensions.iter().any(|e| e.eq_ignore_ascii_case(ext)));
        let format = found.next();
        vortex_ensure!(found.next().is_none(), "ambiguous file extension .{ext}");
        Ok(format)
    }

    /// A manifest names the format, even for paths with no extension.
    pub fn data(name: &str) -> VortexResult<&'static Self> {
        let format = Self::named(name)?;
        vortex_ensure!(format.database.is_none(), "{name} needs a table name");
        Ok(format)
    }
}
