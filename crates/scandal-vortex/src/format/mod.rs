//! Vortex as a [`FileFormat`]. Open the footer once and read zone maps on demand.

mod plan;
mod summary;
mod zone_maps;
#[cfg(any(feature = "probe", feature = "merge"))]
mod zone_table;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::format::{ExpandedFile, ExpansionRequest, FileFormat, FooterLayout};
use scandal::io::ObjectSpec;
use scandal::kernel::{NullsOrder, SortDirection};
use scandal::plan::{AggRequest, ColumnOrdering, IoContext, LazyNode, SortOrder, ValueBound};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_layout::segments::SegmentSource;
use vortex_session::VortexSession;

#[cfg(any(feature = "probe", feature = "merge"))]
pub(crate) use self::zone_table::VortexZoneTable;
use crate::DecodedZoneStatsCache;
use crate::builder::read_footer;

/// The Vortex file format.
#[derive(Clone, Debug)]
pub struct VortexFormat {
    session: VortexSession,
    target_schema: Option<scandal::plan::SchemaEvolution>,
}

impl VortexFormat {
    /// A format that decodes with `session`'s encodings.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self {
            session,
            target_schema: None,
        }
    }

    /// Configures a target logical [`scandal::plan::SchemaEvolution`] for opened files.
    #[must_use]
    pub fn with_target_schema(mut self, schema: scandal::plan::SchemaEvolution) -> Self {
        self.target_schema = Some(schema);
        self
    }
}

impl FileFormat for VortexFormat {
    fn name(&self) -> &'static str {
        "vortex"
    }

    fn extension(&self) -> &'static str {
        "vortex"
    }

    fn footer_layout(&self) -> Option<FooterLayout> {
        Some(crate::builder::footer_layout())
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        async move {
            let mut file = VortexFileNode::open(object, self.session.clone(), io).await?;
            if let Some(schema) = &self.target_schema {
                file = file.with_target_schema(schema.clone());
            }
            Ok(Arc::new(file) as Arc<dyn LazyNode>)
        }
        .boxed()
    }
}

/// A Vortex footer and any resident zone maps. Decode per-column
/// statistics on demand within the lifetime allowed by the host budget.
#[derive(Clone)]
pub struct VortexFileNode {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    footer: Footer,
    zone_segments: Arc<FxHashMap<u32, BufferHandle>>,
    zone_stats: Arc<DecodedZoneStatsCache>,
    session: VortexSession,
    target_schema: Option<scandal::plan::SchemaEvolution>,
}

impl fmt::Debug for VortexFileNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileNode")
            .field("row_count", &self.footer.layout().row_count())
            .field("zone_segments", &self.zone_segments.len())
            .finish_non_exhaustive()
    }
}

impl VortexFileNode {
    /// Read the footer and retain only zone maps covered by the same read.
    pub async fn open(
        object: &ObjectSpec,
        session: VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let id = io.bind_object(object)?;
        let size = io.scheduler().object_len(id);
        let (footer, tail) = read_footer(id, size, None, &session, io).await?;
        let zone_segments = Self::resident_zone_segments(&footer, tail, io).await?;
        Ok(Self::new(object.clone(), footer, zone_segments, session))
    }

    /// The metadata of the file `object`, which a host already opened through its own Vortex
    /// reader, from the reader's `footer`, without issuing additional I/O for zone maps.
    pub async fn from_reader(
        object: ObjectSpec,
        footer: Footer,
        _segments: &dyn SegmentSource,
        session: VortexSession,
    ) -> VortexResult<Self> {
        Ok(Self::new(object, footer, FxHashMap::default(), session))
    }

    fn new(
        object: ObjectSpec,
        footer: Footer,
        zone_segments: FxHashMap<u32, BufferHandle>,
        session: VortexSession,
    ) -> Self {
        Self {
            object,
            footer,
            zone_segments: Arc::new(zone_segments),
            zone_stats: Arc::new(DecodedZoneStatsCache::new()),
            session,
            target_schema: None,
        }
    }

    /// Configures a target logical [`scandal::plan::SchemaEvolution`] on this file.
    #[must_use]
    pub fn with_target_schema(mut self, schema: scandal::plan::SchemaEvolution) -> Self {
        self.target_schema = Some(schema);
        self
    }

    /// The file's footer.
    #[must_use]
    pub const fn footer(&self) -> &Footer {
        &self.footer
    }

    /// Prefetched zone-map segments, keyed by segment id.
    #[must_use]
    pub fn zone_segments(&self) -> &Arc<FxHashMap<u32, BufferHandle>> {
        &self.zone_segments
    }

    /// Reusable decoded zone maps. Host-accounted plans use a private cache.
    #[must_use]
    pub const fn zone_stats_cache(&self) -> &Arc<DecodedZoneStatsCache> {
        &self.zone_stats
    }
}

impl LazyNode for VortexFileNode {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn dtype(&self) -> &DType {
        self.target_schema
            .as_ref()
            .map_or_else(|| self.footer.layout().dtype(), |s| s.table_dtype())
    }

    fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
        let file_stats = self.footer.statistics()?;
        let DType::Struct(fields, vortex_array::dtype::Nullability::NonNullable) = self.dtype()
        else {
            return None;
        };
        for (name, col_dtype) in fields.names().iter().zip(fields.fields()) {
            if col_dtype.is_float() {
                continue;
            }
            let path = vortex_array::dtype::FieldPath::from_name(name.clone());
            let Some((stats, stat_dtype)) = file_stats.get_by_path(&path) else {
                continue;
            };
            if stat_dtype != &col_dtype {
                continue;
            }
            let is_sorted = [
                vortex_array::stats::Stat::IsStrictSorted,
                vortex_array::stats::Stat::IsSorted,
            ]
            .into_iter()
            .filter_map(|stat| stat.aggregate_fn())
            .any(|agg_fn| {
                stats
                    .get(&agg_fn)
                    .as_exact()
                    .and_then(|s| s.as_bool_opt().and_then(|b| b.value()))
                    == Some(true)
            });
            if is_sorted {
                return Some(vec![ColumnOrdering {
                    column: name.to_string(),
                    order: SortOrder {
                        direction: SortDirection::Ascending,
                        nulls: NullsOrder::First,
                        null_eq: true,
                        nan_eq: true,
                    },
                }]);
            }
        }
        None
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.footer.layout().row_count())
    }

    fn split_descriptor(&self) -> Option<scandal::SplitDescriptor> {
        let row_count = self.footer.layout().row_count();
        Some(scandal::SplitDescriptor::new(
            0..row_count,
            row_count,
            vec![scandal::SplitObjectDescriptor {
                format: "vortex".to_owned(),
                uri: self.object.identity.location.as_ref().to_owned(),
                size_bytes: self.object.object_len_bytes,
                row_count: Some(row_count),
                metadata: std::collections::BTreeMap::new(),
            }],
            Vec::new(),
        ))
    }

    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if self.target_schema.is_some() || max_summaries == 0 {
            return None;
        }
        self.exact_summary(request)
    }

    fn value_bound_with_budget(
        &self,
        request: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        if max_summaries == 0 {
            return None;
        }
        self.value_bound(request)
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        if self.target_schema.is_some() {
            return None;
        }
        self.exact_from_footer(request)
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        if self.target_schema.is_some() {
            return None;
        }
        self.bound_from_footer(request)
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<scandal::plan::Plan>>> {
        async move {
            if let Some(evol) = &self.target_schema {
                let mut scan_req = scandal::operator::scan::ScanRequest::new(
                    None,
                    scandal::plan::Emit::project_all(self.footer.layout().dtype()),
                );
                if let Some(deletes) = request.deletes() {
                    scan_req = scan_req.with_deletes(Arc::clone(deletes));
                }
                let phys_req = scan_req.for_expansion(&self.session);
                let plan = self.plan_for(&phys_req, io).await?.into_plan(&phys_req);
                return evol.evolve_plan(plan, None);
            }
            Ok(self.plan_for(request, io).await?.into_plan(request))
        }
        .boxed()
    }
}

impl VortexFileNode {
    /// Plans the file for `request`, with what planning learned.
    fn plan_for<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ExpandedFile>> {
        async move {
            let object = io.bind_object(&self.object)?;
            self.plan_scan(object, request, io).await
        }
        .boxed()
    }
}
