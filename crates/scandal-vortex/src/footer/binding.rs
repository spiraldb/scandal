//! One interpretation per resident footer. A registry write publishes a fresh
//! snapshot. Pin the snapshots so a later allocation cannot reuse their addresses.
use std::any::Any;
use std::sync::{Arc, OnceLock};

use prost::Message;
use scandal::condition::ZoneTable;
use scandal::plan::Cell;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::aggregate_fn::{AggregateFnId, AggregateFnPluginRef};
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySessionExt;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::flatbuffers::layout::Layout;
use vortex_layout::session::LayoutSession;
use vortex_session::{SessionExt, VortexSession};

use super::{ByteBuffer, Columns, DType, FlatBuffer, Parsed, fb};

pub(crate) struct Metadata {
    pub footer: Footer,
    pub columns: Option<Columns>,
    pub session: VortexSession,
}

type Snapshot = Arc<dyn Any + Send + Sync>;

pub(super) struct Schema {
    pub bytes: FlatBuffer,
    plain: Option<DType>,
    resolved: arc_swap::ArcSwapOption<Resolved>,
}

struct Resolved {
    types: Snapshot,
    unknown: bool,
    dtype: DType,
}

impl Schema {
    pub(super) fn parse(bytes: &[u8]) -> Option<Arc<Self>> {
        let bytes = FlatBuffer::align_from(ByteBuffer::copy_from(bytes));
        // Verification checks nested extensions too. A schema that resolves
        // without plugins has one interpretation across sessions.
        let plain = DType::from_flatbuffer(bytes.clone(), &VortexSession::empty()).ok();
        #[cfg(test)]
        if plain.is_some() {
            super::SCHEMAS.set(super::SCHEMAS.get() + 1);
        }
        Some(Arc::new(Self {
            bytes,
            plain,
            resolved: Default::default(),
        }))
    }

    // Viewed fields deserialize lazily. Give them an immutable copy of the
    // type registry so an open file cannot switch interpretations mid-scan.
    pub(super) fn dtype(&self, source: &VortexSession) -> VortexResult<DType> {
        if let Some(plain) = &self.plain {
            return Ok(plain.clone());
        }
        let types = source.get::<DTypeSession>().registry().snapshot();
        let unknown = source.allows_unknown();
        if let Some(found) = self.resolved.load().as_ref()
            && unknown == found.unknown
            && std::ptr::addr_eq(Arc::as_ptr(&types), Arc::as_ptr(&found.types))
        {
            return Ok(found.dtype.clone());
        }
        let frozen = DTypeSession::default();
        for (id, plugin) in types.iter() {
            frozen.registry().insert(*id, Arc::clone(plugin));
        }
        let session = VortexSession::empty().with_some(frozen);
        if unknown {
            session.allow_unknown();
        }
        #[cfg(test)]
        super::SCHEMAS.set(super::SCHEMAS.get() + 1);
        let dtype = DType::from_flatbuffer(self.bytes.clone(), &session)?;
        self.resolved.store(Some(Arc::new(Resolved {
            types,
            unknown,
            dtype: dtype.clone(),
        })));
        Ok(dtype)
    }
}

pub(crate) struct Binding {
    layouts: Snapshot,
    types: Snapshot,
    arrays: Snapshot,
    aggregates: Vec<(AggregateFnId, Option<AggregateFnPluginRef>)>,
    unknown: bool,
    pub metadata: Arc<Metadata>,
    pub zones: OnceLock<Vec<OnceLock<Cell<ZoneTable>>>>,
}

// The aggregate registry has no public snapshot. Record the plugins named
// by both statistics formats, including absent plugins. A zoned layout can
// use an aggregate even when the file has no statistics of its own.
#[derive(Message)]
struct Zoned {
    #[prost(message, repeated, tag = "2")]
    specs: Vec<vortex_array::proto::expr::AggregateFn>,
}

impl Parsed {
    // Columns of one file mostly repeat the same zone description. Decode
    // each run of equal ones once.
    fn zone_aggregates<'a>(
        node: Layout<'a>,
        zoned: u16,
        last: &mut &'a [u8],
        ids: &mut Vec<AggregateFnId>,
    ) -> Option<()> {
        if node.encoding() == zoned {
            let [1, data @ ..] = node.metadata()?.bytes() else {
                return None;
            };
            if data != *last {
                for spec in Zoned::decode(data).ok()?.specs {
                    let id = AggregateFnId::new(&spec.id);
                    if !ids.contains(&id) {
                        ids.push(id);
                    }
                }
                *last = data;
            }
        }
        for child in node.children().into_iter().flat_map(|v| v.iter()) {
            Self::zone_aggregates(child, zoned, last, ids)?;
        }
        Some(())
    }

    pub(crate) fn binding(&self, source: &VortexSession) -> VortexResult<Arc<Binding>> {
        let layouts = source.get::<LayoutSession>();
        let types = source.get::<DTypeSession>();
        let arrays = source.get::<ArraySession>();
        let functions = source.get::<AggregateFnSession>();
        let unknown = source.allows_unknown();
        if let Some(bound) = self.binding.load().as_ref()
            && bound.unknown == unknown
            && layouts
                .registry()
                .read(|map| std::ptr::addr_eq(map, Arc::as_ptr(&bound.layouts)))
            && types
                .registry()
                .read(|map| std::ptr::addr_eq(map, Arc::as_ptr(&bound.types)))
            && arrays
                .registry()
                .read(|map| std::ptr::addr_eq(map, Arc::as_ptr(&bound.arrays)))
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
        let layouts_key = layouts.registry().snapshot() as Snapshot;
        let types_key = types.registry().snapshot() as Snapshot;
        let arrays_key = arrays.registry().snapshot() as Snapshot;
        // Lazy children keep their decoder. Never carry the host session,
        // which may itself own the store, into a cached layout.
        let session = VortexSession::empty().with_allocator(source.allocator());
        session.register((*layouts).clone());
        session.register((*types).clone());
        session.register((*arrays).clone());
        session.register((*functions).clone());
        // Statistics run here too. A session without these builds the
        // whole default set again for every file.
        session.register((*source.get::<KernelSession>()).clone());
        session.register((*source.get::<ScalarFnSession>()).clone());
        if unknown {
            session.allow_unknown();
        }
        let (footer, columns) = self.bind(&session)?;
        let mut ids = vec![];
        if let Some(data) = &self.statistics
            && let Ok(table) = flatbuffers::root::<fb::FileStatistics>(data)
            && let Some(specs) = table.aggregate_specs()
        {
            ids.extend(specs.iter().map(|spec| AggregateFnId::new(spec.id())));
        }
        let zoned = self
            .layouts
            .ids()
            .iter()
            .position(|id| id.as_str() == "vortex.zoned");
        let reusable = zoned.is_none_or(|zoned| {
            // SAFETY: binding just verified this same immutable layout.
            let root = unsafe { flatbuffers::root_unchecked::<Layout>(&self.layout) };
            u16::try_from(zoned)
                .ok()
                .and_then(|zoned| Self::zone_aggregates(root, zoned, &mut &[][..], &mut ids))
                .is_some()
        });
        let aggregates = ids
            .into_iter()
            .map(|id| (id, functions.find_plugin(&id)))
            .collect();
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
        if reusable {
            self.binding.store(Some(Arc::clone(&bound)));
        }
        Ok(bound)
    }
}
