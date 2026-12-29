//! File readers selected by a host. A table uses the same list as its host.
pub use crate::lookup::Lookup;
use crate::plan::Count;
use crate::scan::LinkEstimate;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::path::Path;
use std::sync::Arc;
use vortex_array::{dtype::DType, expr::BoundExpression};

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
        checked(&self, tail, session)
    }
}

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

impl FileFormat for Format {
    fn name(&self) -> &str {
        self.name
    }
    fn extensions(&self) -> &[&str] {
        self.extensions
    }
    fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        (self.open)(tail, session)
    }
    fn alignment(&self) -> Alignment {
        self.alignment
    }
    fn dense(&self) -> bool {
        self.dense
    }
}

fn checked(format: &dyn FileFormat, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
    let file = format.open(tail, session);
    if !format.dense() {
        return file;
    }
    let name = format.name().to_owned();
    Cell::read(file, move |plan| {
        vortex_ensure!(
            plan.is_dense(),
            "{name} promised dense rows but opened a sparse file"
        );
        Ok(Step::Ready(Arc::clone(plan.as_ref()), 0))
    })
}

/// A registered reader checks the physical row promise used by manifests.
#[derive(Clone, Debug)]
pub struct Reader(Arc<dyn FileFormat>);
impl Reader {
    pub fn name(&self) -> &str {
        self.0.name()
    }
    pub fn extensions(&self) -> &[&str] {
        self.0.extensions()
    }
    pub fn dense(&self) -> bool {
        self.0.dense()
    }
    pub fn alignment(&self) -> Alignment {
        self.0.alignment()
    }
    pub fn open(&self, tail: Span, session: &VortexSession) -> Cell<Arc<Plan>> {
        checked(&*self.0, tail, session)
    }
}

pub type Options = BTreeMap<String, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Argument {
    RequiredString,
    String,
    Integer,
    Unsigned,
}

pub trait TableFormat: Debug + Send + Sync + 'static {
    fn name(&self) -> &str;
    fn options(&self) -> &[(&str, Argument)] {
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
    fn positions(&self) -> bool {
        true
    }
}

pub trait Table: Send + Sync {
    fn dtype(&self) -> &DType;
    fn count(&self) -> Count;
    fn estimated_rows(&self) -> Option<u64> {
        self.count().exact()
    }
    /// A complete plan already available at bind, if independent of filters.
    fn resident(&self) -> Option<Arc<Plan>> {
        None
    }
    fn plan(&self, filter: Option<&BoundExpression>) -> VortexResult<Lookup<Arc<Plan>>>;
}

#[derive(Clone, Debug, Default)]
pub struct Formats {
    readers: Arc<Vec<Reader>>,
    tables: Arc<Vec<Arc<dyn TableFormat>>>,
}

#[derive(Clone, Debug)]
pub enum Source {
    File(Reader),
    Table(Arc<dyn TableFormat>),
}

impl Formats {
    pub fn new() -> Self {
        Self::default()
    }
    #[must_use]
    pub fn file(mut self, reader: impl FileFormat) -> Self {
        Arc::make_mut(&mut self.readers).push(Reader(Arc::new(reader)));
        self
    }
    #[must_use]
    pub fn table(mut self, format: impl TableFormat) -> Self {
        Arc::make_mut(&mut self.tables).push(Arc::new(format));
        self
    }
    pub fn from_files(formats: impl IntoIterator<Item = Format>) -> VortexResult<Self> {
        let list = formats.into_iter().fold(Self::new(), Self::file);
        list.validate()?;
        Ok(list)
    }
    pub fn with(&self, format: Format) -> VortexResult<Self> {
        let list = self.clone().file(format);
        list.validate()?;
        Ok(list)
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
            for &(key, _) in format.options() {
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
    pub fn all(&self) -> impl Iterator<Item = Reader> + '_ {
        self.readers.iter().cloned()
    }
    pub fn tables(&self) -> impl Iterator<Item = Arc<dyn TableFormat>> + '_ {
        self.tables.iter().cloned()
    }
    pub fn max_alignment(&self) -> Alignment {
        self.readers
            .iter()
            .map(Reader::alignment)
            .fold(Alignment::none(), Alignment::max)
    }
    pub fn named(&self, name: &str) -> VortexResult<Reader> {
        self.readers
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(name))
            .cloned()
            .ok_or_else(|| vortex_err!("unregistered file format {name}"))
    }
    pub fn of(&self, path: &Path) -> Option<Reader> {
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
