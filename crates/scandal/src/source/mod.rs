//! [`ScanSource`]: anything a host scans, from one file to a whole table.
//!
//! A table is a declarative lazy plan, expanded level by level with one recursion: an Iceberg
//! table expands to data files, then row groups, then pages; a directory to files, then row
//! groups; a Parquet file to row groups, then pages. Every level is a [`ScanSource`]: it answers
//! plan-time questions from metadata in memory (whole-source aggregates through
//! [`ScanSource::summarize`], per-zone aggregates through [`ScanSource::zone_aggregates`], all
//! posed as Vortex aggregate functions), and plans a scan of itself for a [`FileScanRequest`].
//! Pruning at every level is zone pruning: an Iceberg manifest entry's column bounds answer the
//! same zone questions a file's statistics do.
//!
//! A host holds one source per table and never a list of files. Engine-specific optimizer rules
//! never inspect a footer or a manifest: they ask the source, and express what they decided as a
//! [`FileScanRequest`], which the source turns into a [`Plan`].
//!
//! Every method answers from metadata already in memory except [`ScanSource::plan`], which takes
//! an [`IoCx`]; the sync ones run inside engine optimizer rules, which cannot wait for I/O.
//! Planning may read metadata (Parquet page indexes, an unopened file's footer), but never keeps
//! it: what the sync methods answer depends only on how the source was built.

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::format::{FileScanRequest, ZoneAnswers, ZoneGrain};
use crate::plan::{AggRequest, FieldId, IoCx, Plan};

/// Something a host scans: a file, a directory of files, or a table format's table.
///
/// A source is cached across queries, so it holds no [`crate::io::ObjectId`]: object ids belong
/// to one query's scheduler. A file source resolves its object on the scheduler of each `plan`.
pub trait ScanSource: Send + Sync + fmt::Debug + 'static {
    /// The source's rows, a struct.
    fn dtype(&self) -> &DType;

    /// The rows the source's plans address, before any deletes: the row space that row
    /// addresses, [`FileScanRequest::deletes`] and an unpruned plan's [`Plan::row_count`] all
    /// count in.
    ///
    /// A source that deletes some of its own rows (a DuckDB table's deleted tuples, say) counts
    /// them here too. Its live rows are what [`Self::summarize`] answers for a `count` request,
    /// and only when it knows them exactly; an engine that finds the two differ, or gets no
    /// answer, must treat the source as possibly holding deleted rows. A source that cannot know
    /// its rows without reading (a directory with files not yet opened) answers an estimate here
    /// and no `count` from [`Self::summarize`].
    fn row_count(&self) -> u64;

    /// Answers an aggregate over the whole source (`min`, `max`, `null_count`, `count`, ...) over
    /// its live rows from metadata, or `None` when the metadata cannot answer it exactly.
    fn summarize(&self, request: &AggRequest) -> Option<Scalar>;

    /// Whether the source keeps a membership index (such as a bloom filter) on top-level column
    /// `column` that [`FileScanRequest::index_probes`] would attach.
    fn has_membership_index(&self, column: FieldId) -> bool {
        let _ = column;
        false
    }

    /// Answers `requests` zone by zone at `grain` as a zone table: one array per request, one
    /// row per zone, or `None` when the metadata cannot describe every zone.
    ///
    /// Consumers evaluate every zone at once, so formats with many zones should build each
    /// column straight from their stored statistics (no per-zone scalars) and memoize answers
    /// in a [`crate::format::ZoneAnswerCache`].
    ///
    /// Every request must aggregate the same top-level column (see
    /// [`AggRequest::shared_top_field`]); the zones partition that column's rows, and a source
    /// may partition different columns differently.
    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        let _ = (requests, grain);
        None
    }

    /// Plans this query's scan of the source, registering the objects it reads on `io`'s
    /// scheduler.
    fn plan<'a>(
        &'a self,
        request: &'a FileScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<FilePlan>>;
}

/// A source's scan plan and what planning it learned.
#[derive(Clone, Debug)]
pub struct FilePlan {
    /// The plan to scan.
    pub plan: Arc<Plan>,
    /// Zones the request's static conjuncts pruned while planning, for scan telemetry.
    pub static_zones_pruned: u64,
    /// Zones the request's dynamic conjuncts pruned while planning, beyond what the static
    /// ones pruned, for scan telemetry.
    pub dynamic_zones_pruned: u64,
    /// The source as planning saw it, when planning read zone metadata the source does not keep
    /// ([`crate::format::ScanHints::finest_zones`] of a file opened without them): it answers
    /// [`ScanSource::zone_aggregates`] over the planned rows with that metadata too. `None` when
    /// the source itself answers as well.
    pub zones: Option<Arc<dyn ScanSource>>,
}

impl FilePlan {
    /// A plan that pruned nothing.
    #[must_use]
    pub const fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            static_zones_pruned: 0,
            dynamic_zones_pruned: 0,
            zones: None,
        }
    }

    /// Answers `requests` zone by zone at `grain` over `source`, planned as `self`: with what
    /// planning read when it read zone metadata, otherwise from `source` itself.
    #[must_use]
    pub fn zone_aggregates(
        &self,
        source: &dyn ScanSource,
        requests: &[AggRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        match &self.zones {
            Some(zones) => zones.zone_aggregates(requests, grain),
            None => source.zone_aggregates(requests, grain),
        }
    }
}
