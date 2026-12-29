// SPDX-License-Identifier: Apache-2.0

//! The application owns the SQL signature, argument interpretation and reader choice.
use std::sync::Arc;

use scandal::format::FileFormat;
use scandal::io::{IoScheduler, ObjectBinding, ObjectSpec};
use scandal::plan::Plan;
use vortex::dtype::DType;
use vortex::error::{VortexResult, vortex_ensure};
use vortex::session::VortexSession;

use crate::ObjectReader;
use crate::table_scan::LastFooter;
use scandal_next::format::{Formats, Source as NextSource};
use scandal_next::values::Store;
use std::sync::OnceLock;

/// One DuckDB bind. Arguments exclude the leading file path or path list.
pub struct BindInput<'a> {
    pub args: &'a [String],
    pub session: &'a VortexSession,
    /// Native glob results in DuckDB order. Empty for a direct plan.
    pub paths: &'a [String],
    pub remote: bool,
}

type ExecutionFactory = dyn Fn(&Arc<IoScheduler>) -> VortexResult<Arc<Plan>> + Send + Sync;

pub(crate) enum Root {
    Snapshot(Arc<Plan>),
    Execution {
        dtype: DType,
        create: Box<ExecutionFactory>,
    },
}

/// A snapshot or a per-execution plan. By default objects
/// resolve through the current execution's DuckDB filesystem.
pub struct PlanBinding {
    pub(crate) root: Root,
    pub(crate) binding: Option<Arc<dyn ObjectBinding>>,
    pub(crate) objects: Vec<ObjectSpec>,
    pub(crate) reader: Option<Arc<dyn ObjectReader>>,
}

impl From<Arc<Plan>> for PlanBinding {
    fn from(root: Arc<Plan>) -> Self {
        Self {
            root: Root::Snapshot(root),
            binding: None,
            objects: Vec::new(),
            reader: None,
        }
    }
}

impl PlanBinding {
    /// Construct execution-bound leaves and callbacks only after DuckDB
    /// provides the execution resources. Each plan must match the bind schema.
    pub fn for_execution(
        dtype: DType,
        create: impl Fn(&Arc<IoScheduler>) -> VortexResult<Arc<Plan>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            root: Root::Execution {
                dtype,
                create: Box::new(create),
            },
            objects: Vec::new(),
            reader: None,
            binding: None,
        }
    }

    /// Bind objects discovered during execution against the host catalog.
    #[must_use]
    pub fn with_object_binding(mut self, binding: Arc<dyn ObjectBinding>) -> Self {
        self.binding = Some(binding);
        self
    }

    /// Register these storage identities on each execution's fresh scheduler.
    #[must_use]
    pub fn with_objects(mut self, objects: Vec<ObjectSpec>) -> Self {
        self.objects = objects;
        self
    }

    /// Resolve physical reads against the snapshot's own storage.
    #[must_use]
    pub fn with_reader(mut self, reader: Arc<dyn ObjectReader>) -> Self {
        self.reader = Some(reader);
        self
    }
}

type Factory<T> = Box<dyn Fn(BindInput<'_>) -> VortexResult<T> + Send + Sync>;

pub(crate) enum Source {
    Next {
        format: NextSource,
        formats: Formats,
        plans: Option<OnceLock<Arc<Store>>>,
    },
    Files {
        extension: String,
        bind: Factory<Arc<dyn FileFormat>>,
    },
    Plan(Factory<PlanBinding>),
}

/// Registration for [`crate::DatabaseRef::register_table_scan`]. A registration
/// may be bound concurrently.
pub struct TableScan {
    pub(crate) arguments: usize,
    pub(crate) session: VortexSession,
    pub(crate) source: Source,
    pub(crate) replayable: bool,
    pub(crate) footer: Option<Arc<LastFooter>>,
    pub(crate) remote_footer_reuse: bool,
    pub(crate) cleanup: Option<fn()>,
}

impl TableScan {
    fn new(arguments: usize, source: Source) -> Self {
        let footer =
            matches!(source, Source::Files { .. }).then(|| Arc::new(LastFooter::default()));
        Self {
            arguments,
            session: crate::SESSION.clone(),
            source,
            replayable: false,
            footer,
            remote_footer_reuse: false,
            cleanup: None,
        }
    }

    /// Bind a plan without a file list. A zero-argument function may capture
    /// a snapshot and return `Ok(Arc::clone(&root).into())`.
    pub fn plan(
        arguments: usize,
        bind: impl Fn(BindInput<'_>) -> VortexResult<PlanBinding> + Send + Sync + 'static,
    ) -> Self {
        Self::new(arguments, Source::Plan(Box::new(bind)))
    }

    fn next(format: NextSource, formats: &Formats) -> Self {
        let arguments = match &format {
            NextSource::File(_) => 0,
            NextSource::Table(table) => table.options().iter().filter(|spec| spec.required).count(),
        };
        Self::new(
            arguments,
            Source::Next {
                format,
                formats: formats.clone(),
                plans: None,
            },
        )
    }

    /// Register a configured reader with a path or list of paths.
    pub fn reader(extension: impl Into<String>, reader: Arc<dyn FileFormat>) -> Self {
        Self::files(extension, 0, move |_| Ok(Arc::clone(&reader)))
    }

    /// Interpret bind options after DuckDB resolves a path or list. The
    /// extension is a glob hint and can be empty for explicit paths.
    pub fn files(
        extension: impl Into<String>,
        arguments: usize,
        bind: impl Fn(BindInput<'_>) -> VortexResult<Arc<dyn FileFormat>> + Send + Sync + 'static,
    ) -> Self {
        Self::new(
            arguments,
            Source::Files {
                extension: extension.into(),
                bind: Box::new(bind),
            },
        )
    }

    /// Use this session's execution resources and IO limits.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.session = session;
        self
    }

    /// Permit file scan serialization only when paths and arguments fully
    /// determine the reader. Direct plan bindings never replay.
    #[must_use]
    pub fn with_file_replay(mut self) -> Self {
        self.replayable = !matches!(self.source, Source::Plan(_));
        self
    }

    /// Reuse parsed footers across binds on the same connection when the
    /// primary object's validator (remote revision/length or aged local
    /// `(dev, ino, len, mtime)`) matches. Opt in only when the primary
    /// object's bytes, path and SQL arguments determine all reusable metadata.
    /// A reader with mutable sidecars must validate those separately and leave
    /// this disabled.
    #[must_use]
    pub fn with_remote_footer_reuse(mut self) -> Self {
        if let Source::Next { plans, .. } = &mut self.source {
            *plans = Some(OnceLock::new());
        } else if self.extension().is_some() {
            self.remote_footer_reuse = true;
            self.footer
                .get_or_insert_with(|| Arc::new(LastFooter::default()));
        }
        self
    }

    /// Release reader-specific thread caches when a worker finishes.
    #[must_use]
    pub fn with_worker_cleanup(mut self, cleanup: fn()) -> Self {
        self.cleanup = Some(cleanup);
        self
    }

    pub(crate) fn extension(&self) -> Option<&str> {
        match &self.source {
            Source::Next { format, .. } => match format {
                NextSource::File(file) => {
                    Some(file.extensions().first().copied().unwrap_or_default())
                }
                NextSource::Table(table) => table.file_extension(),
            },
            Source::Files { extension, .. } => Some(extension),
            Source::Plan(_) => None,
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
            let scan = match &scan.source {
                Source::Next {
                    format: NextSource::File(_),
                    ..
                } => scan.with_file_replay().with_remote_footer_reuse(),
                Source::Next {
                    format: NextSource::Table(table),
                    ..
                } if table.replayable() => scan.with_file_replay(),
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
