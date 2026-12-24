//! Vortex as a [`FileFormat`]. Open the footer once and read zone maps on demand.

mod plan;
mod summary;
mod zone_maps;
mod zone_table;
mod zones;

use std::fmt;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::cache::PlanCacheIdentity;
use scandal::format::{ExpandedFile, ExpansionRequest, FileFormat, FooterLayout, OpenedFile};
use scandal::io::{ObjectId, ObjectSpec};
use scandal::kernel::{NullsOrder, RowSet, SortDirection};
use scandal::plan::{
    ColumnOrdering, FieldOrdinal, IoContext, LazyNode, MetadataRequest, ReadPreview, SortOrder,
};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_file::Footer;
use vortex_session::VortexSession;

pub(crate) use self::zone_table::VortexZoneTable;
use crate::DecodedZoneStatsCache;
use crate::builder::open_footer_sans_io;

/// The Vortex file format.
#[derive(Clone, Debug)]
pub struct VortexFormat {
    session: VortexSession,
}

impl VortexFormat {
    /// A format that decodes with `session`'s encodings.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self { session }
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

    fn supports_primary_object_footer_reuse(&self) -> bool {
        true
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        async move {
            let file = VortexFileNode::open(object, self.session.clone(), io).await?;
            OpenedFile::reusable(Arc::new(file))
        }
        .boxed()
    }
}

/// A Vortex footer and any resident segments. Decode per-column
/// statistics on demand within the lifetime allowed by the host budget.
#[derive(Clone)]
pub struct VortexFileNode {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    footer: Footer,
    resident_segments: Arc<FxHashMap<u32, BufferHandle>>,
    zone_stats: Arc<DecodedZoneStatsCache>,
    session: VortexSession,
}

impl fmt::Debug for VortexFileNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileNode")
            .field("row_count", &self.footer.layout().row_count())
            .field("resident_segments", &self.resident_segments.len())
            .finish_non_exhaustive()
    }
}

impl VortexFileNode {
    /// Read the footer and retain eligible segments covered by the same read.
    pub async fn open(
        object: &ObjectSpec,
        session: VortexSession,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let id = io.bind_object(object)?;
        let size = io.scheduler().object_len(id);
        let (footer, segments) = open_footer_sans_io(id, size, None, &session, io).await?;
        Ok(Self::new(object.clone(), footer, segments, session))
    }

    /// Wrap a host-provided footer. No optional metadata is fetched.
    pub fn from_footer(object: ObjectSpec, footer: Footer, session: VortexSession) -> Self {
        Self::new(object, footer, FxHashMap::default(), session)
    }

    fn new(
        object: ObjectSpec,
        footer: Footer,
        resident_segments: FxHashMap<u32, BufferHandle>,
        session: VortexSession,
    ) -> Self {
        Self {
            object,
            footer,
            resident_segments: Arc::new(resident_segments),
            zone_stats: Arc::new(DecodedZoneStatsCache::for_file()),
            session,
        }
    }

    /// The file's footer.
    #[must_use]
    pub const fn footer(&self) -> &Footer {
        &self.footer
    }

    /// Segments covered by the footer transfer, keyed by segment id.
    #[must_use]
    pub fn resident_segments(&self) -> &Arc<FxHashMap<u32, BufferHandle>> {
        &self.resident_segments
    }
}

impl LazyNode for VortexFileNode {
    fn accepts_root_deletes(&self) -> bool {
        true
    }

    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn proves_all_rows_visible(&self) -> bool {
        true
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        let root = self.footer.layout();
        if row_count != root.row_count() {
            return None;
        }
        // `VortexFileNode` is reusable metadata unbound to a scan-local `ObjectId`.
        // Only advertise a preview when every segment for `field` is already resident
        // in `self.resident_segments` (0 physical reads, no `ObjectId` emitted).
        let preview = crate::field_source::preview_struct_field_reads(
            root,
            self.footer.segment_map(),
            ObjectId(0),
            &(0..row_count),
            Some(&self.resident_segments),
            None,
            None,
            field,
            rows,
        )?;
        match preview {
            ReadPreview::Exact(reads) | ReadPreview::Estimate(reads) if reads.is_empty() => {
                Some(ReadPreview::Estimate(Vec::new()))
            }
            _ => None,
        }
    }

    fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
        let file_stats = self.footer.statistics()?;
        let DType::Struct(fields, vortex_array::dtype::Nullability::NonNullable) = self.dtype()
        else {
            return None;
        };
        for (name, col_dtype) in fields.names().iter().zip(fields.fields()) {
            if col_dtype.is_float() || col_dtype.is_nested() {
                continue;
            }
            let path = vortex_array::dtype::FieldPath::from_name(name.clone());
            let Some((stats, stat_dtype)) = file_stats.get_by_path(&path) else {
                continue;
            };
            if stat_dtype != &col_dtype {
                continue;
            }
            if col_dtype.is_nullable() {
                let zero_nulls = vortex_array::stats::Stat::NullCount
                    .aggregate_fn()
                    .and_then(|agg_fn| {
                        stats
                            .get(&agg_fn)
                            .as_exact()
                            .and_then(|s| crate::stats::extract::scalar_as_u64(&s))
                    })
                    == Some(0);
                if !zero_nulls {
                    continue;
                }
            }
            let is_sorted = [
                IsSorted.bind(IsSortedOptions { strict: true }),
                IsSorted.bind(IsSortedOptions { strict: false }),
            ]
            .into_iter()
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

    fn dtype(&self) -> &DType {
        self.footer.layout().dtype()
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.footer.layout().row_count())
    }

    fn metadata_query(
        &self,
        request: &MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        if max_summaries == Some(0) {
            return None;
        }
        match request {
            MetadataRequest::Exact(req) => self.exact_from_footer(req),
            MetadataRequest::Bound(req) => self.bound_from_footer(req),
        }
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<scandal::plan::Plan>>> {
        let planned = self.plan_for(request, io);
        async move { Ok(planned.await?.into_plan(request)) }.boxed()
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if !self.object.identity.revision.is_pinned() {
            return None;
        }
        Some(
            PlanCacheIdentity::new(
                "vortex",
                self.object.identity.clone(),
                0..self.footer.layout().row_count(),
            )
            .with_extra(b"lazy_whole_file".to_vec()),
        )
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
