//! File readers selected by a host. A table uses the same list as its host.
pub use crate::lookup::Lookup;
use crate::scan::LinkEstimate;
pub use scandal::operator::scan::Cardinality;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::path::Path;
use std::sync::Arc;
use vortex_array::{dtype::DType, expr::BoundExpression};

use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::plan::{Cell, Plan, Span, Step};

/// Map one file to a plan. The tail ends at the object length.
pub trait FileFormat: Debug + Send + Sync + 'static {
    fn name(&self) -> &str;
    fn extensions(&self) -> &[&str];
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>>;
    fn alignment(&self) -> Alignment {
        Alignment::none()
    }
    fn dense(&self) -> bool {
        false
    }
}

// A manifest can count physical positions without opening a dense file.
#[derive(Debug)]
struct Checked<F>(F);

impl<F: FileFormat> FileFormat for Checked<F> {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn extensions(&self) -> &[&str] {
        self.0.extensions()
    }
    fn alignment(&self) -> Alignment {
        self.0.alignment()
    }
    fn dense(&self) -> bool {
        self.0.dense()
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        let file = self.0.open(tail, session);
        if !self.dense() {
            return file;
        }
        let name = self.name().to_owned();
        Cell::read(file, move |plan| {
            vortex_ensure!(
                plan.is_dense(),
                "{name} promised dense rows but opened a sparse file"
            );
            Ok(Step::Ready(Arc::clone(plan.as_ref()), 0))
        })
    }
}

pub type Options = BTreeMap<String, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Argument {
    String,
    Integer,
    Unsigned,
}

#[derive(Debug, Clone, Copy)]
pub struct OptionSpec {
    pub name: &'static str,
    pub kind: Argument,
    pub required: bool,
}

pub trait TableFormat: Debug + Send + Sync + 'static {
    fn name(&self) -> &str;
    fn options(&self) -> &[OptionSpec] {
        &[]
    }
    fn open(
        &self,
        at: &str,
        options: &Options,
        formats: &Formats,
        session: &VortexSession,
        link: LinkEstimate,
    ) -> VortexResult<Lookup<Arc<dyn Table>>>;
    /// A table contained in one file can also participate in a host listing.
    /// Each occurrence gets its own object number and the normal directory
    /// sampling and revision checks apply.
    fn file_extension(&self) -> Option<&str> {
        None
    }
    fn open_file(
        &self,
        _at: &str,
        _object: u32,
        _options: &Options,
        _session: &VortexSession,
    ) -> VortexResult<Lookup<Cell<Arc<Plan>>>> {
        Err(vortex_err!(
            "{} does not support file listings",
            self.name()
        ))
    }
    /// Can a saved path and options reproduce this binding on replay?
    fn replayable(&self) -> bool {
        false
    }
    /// Expose SQL revision and take functions only for stable physical addresses.
    fn positions(&self) -> bool {
        true
    }
}

pub trait Table: Send + Sync {
    fn dtype(&self) -> &DType;
    /// Only facts known before the filter and any scan-time lookups.
    fn count(&self) -> Option<Cardinality>;
    /// Ready for no filter means the complete plan is available at bind.
    /// Hosts leave any other request untouched until predicates are bound.
    fn plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>>;
}

#[derive(Clone, Debug, Default)]
pub struct Formats {
    readers: Arc<Vec<Arc<dyn FileFormat>>>,
    tables: Arc<Vec<Arc<dyn TableFormat>>>,
}

#[derive(Clone, Debug)]
pub enum Source {
    File(Arc<dyn FileFormat>),
    Table(Arc<dyn TableFormat>),
}

impl Formats {
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn file(mut self, reader: impl FileFormat) -> Self {
        Arc::make_mut(&mut self.readers).push(Arc::new(Checked(reader)));
        self
    }
    #[must_use]
    pub fn table(mut self, format: impl TableFormat) -> Self {
        Arc::make_mut(&mut self.tables).push(Arc::new(format));
        self
    }
    pub fn validate(&self) -> VortexResult<()> {
        let mut names = BTreeSet::new();
        let mut extensions = BTreeSet::new();
        for format in self.readers.iter() {
            let name = format.name();
            vortex_ensure!(
                !name.is_empty() && !name.contains('\0') && names.insert(name.to_ascii_lowercase()),
                "invalid or duplicate file format {name:?}"
            );
            for &ext in format.extensions() {
                vortex_ensure!(
                    !ext.is_empty()
                        && !ext.contains(['.', '/', '\\', '\0'])
                        && extensions.insert(ext.to_ascii_lowercase()),
                    "invalid or ambiguous file extension {ext:?}"
                );
            }
        }
        names.clear();
        for format in self.tables.iter() {
            let name = format.name();
            vortex_ensure!(
                !name.is_empty() && !name.contains('\0') && names.insert(name.to_ascii_lowercase()),
                "invalid or duplicate table format {name:?}"
            );
            let mut options = BTreeSet::new();
            for option in format.options() {
                let key = option.name;
                vortex_ensure!(
                    !key.is_empty()
                        && !key.contains('\0')
                        && options.insert(key.to_ascii_lowercase()),
                    "invalid or duplicate option {key:?}"
                );
            }
        }
        Ok(())
    }
    pub fn all(&self) -> impl Iterator<Item = Arc<dyn FileFormat>> + '_ {
        self.readers.iter().cloned()
    }
    pub fn tables(&self) -> impl Iterator<Item = Arc<dyn TableFormat>> + '_ {
        self.tables.iter().cloned()
    }
    pub fn max_alignment(&self) -> Alignment {
        self.readers
            .iter()
            .map(|f| f.alignment())
            .fold(Alignment::none(), Alignment::max)
    }
    pub fn named(&self, name: &str) -> VortexResult<Arc<dyn FileFormat>> {
        self.readers
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(name))
            .cloned()
            .ok_or_else(|| vortex_err!("unregistered file format {name}"))
    }
    pub fn of(&self, path: &Path) -> Option<Arc<dyn FileFormat>> {
        let ext = path.extension()?.to_str()?;
        self.readers
            .iter()
            .find(|f| f.extensions().iter().any(|e| e.eq_ignore_ascii_case(ext)))
            .cloned()
    }
    pub fn functions(&self) -> VortexResult<Vec<(String, Source)>> {
        self.validate()?;
        let mut names = BTreeSet::new();
        let mut functions = Vec::new();
        for table in self.tables() {
            let name = format!("next_{}", table.name().to_ascii_lowercase());
            names.insert(name.clone());
            functions.push((name, Source::Table(table)));
        }
        for file in self.all() {
            let mut name = format!("next_{}", file.name().to_ascii_lowercase());
            if self
                .tables
                .iter()
                .any(|t| t.name().eq_ignore_ascii_case(file.name()))
            {
                name.push_str("_file");
            }
            vortex_ensure!(names.insert(name.clone()), "ambiguous SQL function {name}");
            functions.push((name, Source::File(file)));
        }
        Ok(functions)
    }
}
