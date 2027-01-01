//! File readers selected by a host. A table uses the same list as its host.
pub use crate::lookup::Lookup;
pub use crate::operator::scan::Cardinality;
use crate::scan::LinkEstimate;
use std::any::{Any, TypeId};
use std::collections::BTreeSet;
#[path = "options.rs"]
mod options;
pub use options::*;
use std::fmt::Debug;
use std::path::Path;
use std::sync::Arc;
use vortex_array::{dtype::DType, expr::BoundExpression};

use vortex_buffer::Alignment;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::plan::{Cell, Plan, Span, Step};

/// Map one file to a plan. The tail ends at the object length.
pub trait FileFormat: Debug + Send + Sync + Any {
    fn name(&self) -> &str;
    fn extensions(&self) -> &[&str];
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>>;
    fn options(&self) -> &[OptionSpec] {
        &[]
    }
    /// None keeps this reader. A replacement holds the selected options.
    fn bind(&self, options: &Options) -> VortexResult<Option<Arc<dyn FileFormat>>> {
        vortex_ensure!(options.is_empty(), "{} takes no options", self.name());
        Ok(None)
    }
    /// Resolve any path prerequisites before sampling or opening the file.
    fn check(&self, _at: &str) -> VortexResult<Lookup<()>> {
        Ok(Lookup::Ready(()))
    }
    /// A header reader needs the length but no speculative suffix read.
    fn trailer(&self) -> bool {
        true
    }
    fn alignment(&self) -> Alignment {
        Alignment::none()
    }
    fn dense(&self) -> bool {
        false
    }
}

// A manifest can count physical positions without opening a dense file.
#[derive(Debug)]
struct Checked(Arc<dyn FileFormat>);

impl dyn FileFormat {
    // The checked wrapper owns a pointer even when its reader carries
    // no state. Keep the wrapper in the identity as it validates density.
    pub(crate) fn stateless(&self) -> Option<(TypeId, TypeId)> {
        let inner = (self as &dyn Any)
            .downcast_ref::<Checked>()
            .map_or(self, |checked| checked.0.as_ref());
        (size_of_val(inner) == 0).then(|| (self.type_id(), inner.type_id()))
    }
}

impl FileFormat for Checked {
    fn options(&self) -> &[OptionSpec] {
        self.0.options()
    }
    fn bind(&self, options: &Options) -> VortexResult<Option<Arc<dyn FileFormat>>> {
        Ok(self
            .0
            .bind(options)?
            .map(|r| Arc::new(Checked(r)) as Arc<dyn FileFormat>))
    }
    fn check(&self, at: &str) -> VortexResult<Lookup<()>> {
        self.0.check(at)
    }
    fn trailer(&self) -> bool {
        self.0.trailer()
    }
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
}

pub trait Table: Send + Sync {
    fn dtype(&self) -> &DType;
    /// Only facts known before the filter and any scan-time lookups.
    fn count(&self) -> Option<Cardinality>;
    /// Ready for no filter means the complete plan is available at bind.
    /// Hosts leave any other request untouched until predicates are bound.
    fn plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>>;
}

/// A complete plan and its cardinality before any filter is bound.
pub struct ReadyTable {
    pub plan: Arc<Plan>,
    pub count: Option<Cardinality>,
}

impl Table for ReadyTable {
    fn dtype(&self) -> &DType {
        self.plan.dtype()
    }
    fn count(&self) -> Option<Cardinality> {
        self.count
    }
    fn plan(&self, _: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>> {
        Ok(Lookup::Ready(Arc::clone(&self.plan)))
    }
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

impl dyn FileFormat {
    pub fn matches(&self, path: &Path) -> bool {
        path.extension().is_some_and(|ext| {
            self.extensions()
                .iter()
                .any(|e| ext.eq_ignore_ascii_case(e))
        })
    }
    pub fn requires_options(&self) -> bool {
        self.options().iter().any(|o| o.required)
    }
}

impl Formats {
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn file(mut self, reader: impl FileFormat) -> Self {
        Arc::make_mut(&mut self.readers).push(Arc::new(Checked(Arc::new(reader))));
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
            validate_specs(format.options())?;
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
            validate_specs(format.options())?;
        }
        Ok(())
    }
    /// Keep the selected sources in registration order, recomputing names
    /// because a file and table can share the same stem.
    pub fn select(&self, indices: &[usize]) -> VortexResult<Self> {
        let mut chosen = BTreeSet::new();
        for &index in indices {
            vortex_ensure!(chosen.insert(index), "duplicate source index {index}");
        }
        let sources = self.functions()?;
        let mut selected = Self::new();
        for index in chosen {
            match sources
                .get(index)
                .ok_or_else(|| vortex_err!("unknown source {index}"))?
                .1
            {
                Source::Table(ref t) => Arc::make_mut(&mut selected.tables).push(t.clone()),
                Source::File(ref f) => Arc::make_mut(&mut selected.readers).push(f.clone()),
            }
        }
        selected.functions()?;
        Ok(selected)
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
            .filter(|f| !f.requires_options())
            .find(|f| f.name().eq_ignore_ascii_case(name))
            .cloned()
            .ok_or_else(|| vortex_err!("unregistered file format {name}"))
    }
    pub fn of(&self, path: &Path) -> Option<Arc<dyn FileFormat>> {
        self.readers
            .iter()
            .filter(|f| !f.requires_options())
            .find(|f| f.matches(path))
            .cloned()
    }
    pub fn source(&self, stem: &str) -> VortexResult<Source> {
        self.functions()?
            .into_iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(stem))
            .map(|(_, source)| source)
            .ok_or_else(|| vortex_err!("unregistered format {stem}"))
    }
    pub fn functions(&self) -> VortexResult<Vec<(String, Source)>> {
        self.validate()?;
        let mut names = BTreeSet::new();
        let mut functions = Vec::new();
        for table in self.tables() {
            let name = table.name().to_ascii_lowercase();
            names.insert(name.clone());
            functions.push((name, Source::Table(table)));
        }
        for file in self.all() {
            let mut name = file.name().to_ascii_lowercase();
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
