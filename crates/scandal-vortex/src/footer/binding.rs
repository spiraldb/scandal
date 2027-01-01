//! One interpretation per resident footer. A registry write publishes a fresh
//! snapshot. Pin the snapshots so a later allocation cannot reuse their addresses.
use std::any::Any;
use std::sync::{Arc, OnceLock};

use scandal::condition::ZoneTable;
use scandal::plan::Cell;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::aggregate_fn::{AggregateFnId, AggregateFnPluginRef};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySessionExt;
use vortex_array::session::ArraySession;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::session::LayoutSession;
use vortex_session::{SessionExt, VortexSession};

use super::{Columns, Parsed, fb};

pub(crate) struct Metadata {
    pub footer: Footer,
    pub columns: Option<Columns>,
    pub session: VortexSession,
}

type Snapshot = Arc<dyn Any + Send + Sync>;

pub(crate) struct Binding {
    layouts: Snapshot,
    types: Snapshot,
    arrays: Snapshot,
    aggregates: Vec<(AggregateFnId, Option<AggregateFnPluginRef>)>,
    unknown: bool,
    pub metadata: Arc<Metadata>,
    pub zones: OnceLock<Vec<OnceLock<Cell<ZoneTable>>>>,
}

impl Parsed {
    pub(crate) fn binding(&self, source: &VortexSession) -> VortexResult<Arc<Binding>> {
        let layouts = source.get::<LayoutSession>();
        let types = source.get::<DTypeSession>();
        let arrays = source.get::<ArraySession>();
        let functions = source.get::<AggregateFnSession>();
        let unknown = source.allows_unknown();
        let layouts_key = layouts.registry().snapshot() as Snapshot;
        let types_key = types.registry().snapshot() as Snapshot;
        let arrays_key = arrays.registry().snapshot() as Snapshot;
        if let Some(bound) = self.binding.load().as_ref()
            && bound.unknown == unknown
            && Arc::ptr_eq(&bound.layouts, &layouts_key)
            && Arc::ptr_eq(&bound.types, &types_key)
            && Arc::ptr_eq(&bound.arrays, &arrays_key)
            && bound
                .aggregates
                .iter()
                .all(|(id, old)| match (old, functions.find_plugin(id)) {
                    (Some(a), Some(b)) => Arc::ptr_eq(a, &b),
                    (None, None) => true,
                    _ => false,
                })
        {
            return Ok(Arc::clone(bound));
        }
        // Only the aggregate IDs named in this footer participate. A missing
        // plugin also counts, since a later registration can make it usable.
        let mut aggregates = vec![];
        if let Some(data) = &self.statistics
            && let Ok(table) = flatbuffers::root::<fb::FileStatistics>(data)
            && let Some(specs) = table.aggregate_specs()
        {
            for spec in specs {
                let id = AggregateFnId::new(spec.id());
                aggregates.push((id, functions.find_plugin(&id)));
            }
        }
        // Lazy children keep their decoder. Never carry the host session,
        // which may itself own the store, into a cached layout.
        let session = VortexSession::empty().with_allocator(source.allocator());
        session.register((*layouts).clone());
        session.register((*types).clone());
        session.register((*arrays).clone());
        session.register((*functions).clone());
        if unknown {
            session.allow_unknown();
        }
        let (footer, columns) = self.bind(&session)?;
        let bound = Arc::new(Binding {
            layouts: layouts_key,
            types: types_key,
            arrays: arrays_key,
            aggregates,
            unknown,
            metadata: Arc::new(Metadata {
                footer,
                columns,
                session,
            }),
            zones: OnceLock::new(),
        });
        self.binding.store(Some(Arc::clone(&bound)));
        Ok(bound)
    }
}
